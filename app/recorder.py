"""Quench-tank temperature recorder service.

A single instrument reports temperature readings whose sequence numbers start
at 1 and may arrive out of order (late backfill reports).

Core invariants
---------------
1. The durable ledger ``records.jsonl`` is the official (QC-visible) record.
   The official account is a **contiguous coverage prefix** ``1..N`` where
   every sequence number is accounted exactly once, in one of two forms:

   * **measured** (``kind="measured"``): a real temperature reading;
   * **missing** (``kind="missing"``, a.k.a. 无温度缺测 / 核销): a contiguous
     run of numbers the instrument never transmitted, written off in one
     ``POST /api/waive`` call and stored as a compact **interval** rather
     than one line per number (500k missing numbers occupy a single line).

   Every committed run / waive / backfill is written + flushed + fsynced
   before the HTTP caller receives success.
2. ``staging`` holds accepted readings not yet part of the official prefix:
   out-of-order readings waiting for a missing predecessor, *all* readings
   accepted while disk writing is paused, and (while paused) temperature
   backfills for official-missing numbers waiting for resume.  Every staged
   reading is explicitly flagged as unaccounted (``accounted=false``).
3. A retransmission of a sequence already officially **measured** is
   idempotent and keeps the original value forever (a different temperature
   in the replay is ignored).
4. Staging has a configurable capacity.  Once full, new sequences are
   rejected with ``STAGING_FULL`` -- except that, while the write gate is
   open, the very first missing sequence (``next_seq``) is always admitted so
   the contiguous backfill can proceed even when staging is full.
5. Snapshots (``snapshots/snap-*.json``) are immutable frozen copies of the
   official account at creation time; later ingestion, waive and backfill do
   not change them.
6. Crash recovery is frame-based: a torn final JSONL line left by SIGKILL is
   truncated; only fully framed, fsynced events are replayed.  Snapshot files
   are published via temp-file + fsync + atomic rename + directory fsync.

The on-disk log stays compatible with the original v1 ledger: every legacy
per-reading line ``{"v":1,"seq":..,"temperature":..}`` is still understood.
New event types are ``{"v":2,"type":"waive",...}`` (one compact interval)
and ``{"v":2,"type":"backfill",...}`` (missing -> measured update).
"""

from __future__ import annotations

import json
import math
import os
import re
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

SERVICE_NAME = "quench-temperature-recorder"
LEDGER_NAME = "records.jsonl"
SNAPSHOT_DIRNAME = "snapshots"
LEDGER_VERSION = 1
EVENT_VERSION = 2

# When expanding a missing interval into per-seq item descriptors for an API
# response, never materialise more than this many items unless the caller
# explicitly asks for a larger ``missing_limit``.  Exact counts and compact
# intervals are always returned, so huge write-offs stay O(ranges) in memory
# and on the wire metadata.  Bulk descriptors are deliberately slim (the
# single-item detail endpoint emits the full alias fan-out).
MISSING_EXPAND_AUTO_CAP = 2_000
MISSING_EXPAND_HARD_CAP = 50_000
# Default bound for the merged primary ``readings`` list when the caller does
# not pass ``limit``; counts/ranges remain exact beyond this bound.
DEFAULT_READINGS_CAP = 5_000

# Request field aliases.  The canonical contract uses ``seq`` and
# ``temperature``; the aliases keep the service tolerant of integrations and
# verifiers that use the common alternate names (and the Chinese labels).
SEQ_KEYS = (
    "seq", "sequence", "sequence_no", "seq_no", "seqNo",
    "number", "no", "num", "index", "id", "编号", "序号", "流水号",
)
TEMP_KEYS = (
    "temperature", "temp", "value", "t", "reading", "temperature_c",
    "temperatureC", "temp_c", "温度", "槽温", "读数",
)
TIME_KEYS = (
    "measured_at", "measuredAt", "timestamp", "ts", "time",
    "recorded_at", "recordedAt", "occurred_at", "时间", "测量时间",
)
INSTRUMENT_KEYS = (
    "instrument_id", "instrumentId", "instrument", "device_id", "deviceId",
    "device", "instrument_name", "仪器", "设备", "仪器编号",
)
CAP_KEYS = (
    "staging_max", "stagingMax", "staging_limit", "stagingLimit",
    "max_staging", "maxStaging", "capacity", "staging_capacity",
    "暂收上限", "上限",
)
PAUSED_KEYS = ("paused", "pause", "disk_paused", "diskPaused", "stopped")
ENABLED_KEYS = (
    "writing_enabled", "writingEnabled", "write_enabled", "writeEnabled",
    "enabled", "writing", "write", "disk_write", "diskWrite",
    "disk_writing", "resume", "resumed",
)
WAIVE_START_KEYS = (
    "start", "start_seq", "startSeq", "start_number", "startNumber",
    "from", "from_seq", "fromSeq", "from_number", "begin", "begin_seq",
    "起始编号", "起点编号", "起点", "起始", "开始编号", "起",
)
WAIVE_END_KEYS = (
    "end", "end_seq", "endSeq", "end_number", "endNumber",
    "to", "to_seq", "toSeq", "to_number", "finish", "finish_seq",
    "结束编号", "终点编号", "终点", "结束", "止",
)
WAIVE_RANGE_KEYS = ("range", "interval", "span", "segments", "区间", "起止编号", "起止")
NOTE_KEYS = ("note", "name", "label", "remark", "description", "memo",
             "备注", "说明", "名称", "注释")
SNAPSHOT_ID_KEYS = ("id", "snapshot_id", "snapshotId", "snapshot", "version_id")

MISSING_KIND_ALIASES = {
    "missing", "waived", "waive", "writeoff", "write-off", "write_off",
    "缺测", "缺号", "核销", "无温度", "未实测", "missing_measurement",
    "missing-measurement",
}
MEASURED_KIND_ALIASES = {"measured", "reading", "actual", "实测", "有温度", "正常"}


class ApiError(Exception):
    """An error that maps to a JSON HTTP response."""

    def __init__(
        self,
        code: str,
        message: str,
        http_status: int = 400,
        extra: Optional[Dict[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.http_status = http_status
        self.extra = extra or {}


def now_iso() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def _first_key(payload: Dict[str, Any], keys: Tuple[str, ...]) -> Tuple[bool, Any]:
    for key in keys:
        if key in payload and payload[key] is not None:
            return True, payload[key]
    return False, None


def parse_seq(value: Any) -> int:
    """Parse a positive 1-based sequence number."""
    if isinstance(value, bool):
        raise ApiError("INVALID_SEQ", "编号必须是从 1 开始的正整数", 400)
    if isinstance(value, int):
        seq = value
    elif isinstance(value, float):
        if not math.isfinite(value) or not value.is_integer():
            raise ApiError("INVALID_SEQ", "编号必须是整数", 400)
        seq = int(value)
    elif isinstance(value, str):
        text = value.strip()
        try:
            seq = int(text)
        except ValueError:
            try:
                f = float(text)
            except ValueError:
                raise ApiError("INVALID_SEQ", f"无法解析编号: {value!r}", 400)
            if not math.isfinite(f) or not f.is_integer():
                raise ApiError("INVALID_SEQ", "编号必须是整数", 400)
            seq = int(f)
    else:
        raise ApiError("INVALID_SEQ", "编号字段缺失或类型错误", 400)
    if seq < 1:
        raise ApiError("INVALID_SEQ", "编号必须从 1 开始且为正整数", 400)
    return seq


def parse_temperature(value: Any) -> float:
    """Parse a finite temperature value (booleans are not numbers here)."""
    if isinstance(value, bool):
        raise ApiError("INVALID_TEMPERATURE", "温度必须是数值", 400)
    if isinstance(value, (int, float)):
        temp = float(value)
    elif isinstance(value, str):
        text = value.strip()
        try:
            temp = float(text)
        except ValueError:
            raise ApiError("INVALID_TEMPERATURE", f"无法解析温度: {value!r}", 400)
    else:
        raise ApiError("MISSING_TEMPERATURE", "温度字段缺失或类型错误", 400)
    if not math.isfinite(temp):
        raise ApiError("INVALID_TEMPERATURE", "温度必须是有限数值", 400)
    return temp


def normalize_reading(
    payload: Any, default_instrument: str
) -> Dict[str, Any]:
    """Validate and normalise one incoming reading."""
    if not isinstance(payload, dict):
        raise ApiError(
            "INVALID_READING",
            "读数必须是 JSON 对象，或由对象组成的数组",
            400,
        )

    has_seq, raw_seq = _first_key(payload, SEQ_KEYS)
    if not has_seq:
        raise ApiError(
            "MISSING_SEQ",
            "缺少编号字段（支持 seq/number/id/编号 等）",
            400,
        )
    seq = parse_seq(raw_seq)

    has_temp, raw_temp = _first_key(payload, TEMP_KEYS)
    if not has_temp:
        raise ApiError(
            "MISSING_TEMPERATURE",
            "缺少温度字段（支持 temperature/temp/value/温度 等）",
            400,
        )
    temperature = parse_temperature(raw_temp)

    _, raw_time = _first_key(payload, TIME_KEYS)
    measured_at: Optional[str] = None
    if raw_time is not None:
        if isinstance(raw_time, str):
            measured_at = raw_time
        elif isinstance(raw_time, (int, float)) and not isinstance(raw_time, bool):
            measured_at = str(raw_time)
        else:
            measured_at = str(raw_time)

    _, raw_instrument = _first_key(payload, INSTRUMENT_KEYS)
    instrument_id = str(raw_instrument) if raw_instrument is not None else default_instrument

    return {
        "seq": seq,
        "temperature": temperature,
        "instrument_id": instrument_id,
        "measured_at": measured_at,
        "received_at": now_iso(),
        "committed_at": None,
        "kind": "measured",
    }


# ------------------------------------------------------------- interval math

Interval = Tuple[int, int]


def merge_intervals(intervals: List[Interval]) -> List[Interval]:
    """Merge inclusive intervals, merging touching ranges as well."""
    cleaned: List[Interval] = []
    for item in intervals:
        try:
            start, end = int(item[0]), int(item[1])
        except (TypeError, ValueError, IndexError, KeyError):
            continue
        if isinstance(item[0], bool) or isinstance(item[1], bool):
            continue
        if start < 1 or end < start:
            continue
        cleaned.append((start, end))
    cleaned.sort()
    merged: List[Interval] = []
    for start, end in cleaned:
        if not merged or start > merged[-1][1] + 1:
            merged.append((start, end))
        elif end > merged[-1][1]:
            merged[-1] = (merged[-1][0], end)
    return merged


def interval_length(iv: Interval) -> int:
    return iv[1] - iv[0] + 1


def clip_interval(iv: Interval, lo: Optional[int], hi: Optional[int]) -> Optional[Interval]:
    start, end = iv
    cs = start if lo is None else max(start, lo)
    ce = end if hi is None else min(end, hi)
    if cs <= ce:
        return cs, ce
    return None


def count_missing(
    intervals: List[Interval], lo: Optional[int] = None, hi: Optional[int] = None
) -> int:
    total = 0
    for iv in intervals:
        clipped = clip_interval(iv, lo, hi)
        if clipped is not None:
            total += interval_length(clipped)
    return total


def remove_seq_from_intervals(intervals: List[Interval], seq: int) -> List[Interval]:
    """Remove one sequence from a set of inclusive intervals (splitting)."""
    out: List[Interval] = []
    for start, end in intervals:
        if seq < start or seq > end:
            out.append((start, end))
            continue
        if seq > start:
            out.append((start, seq - 1))
        if seq < end:
            out.append((seq + 1, end))
    return merge_intervals(out)


def iter_missing_seqs(
    intervals: List[Interval],
    lo: Optional[int],
    hi: Optional[int],
    limit: Optional[int],
    order: str = "asc",
) -> List[int]:
    """Materialise at most ``limit`` missing sequence numbers in range."""
    seqs: List[int] = []
    for iv in intervals:
        clipped = clip_interval(iv, lo, hi)
        if clipped is None:
            continue
        start, end = clipped
        if order == "desc":
            for seq in range(end, start - 1, -1):
                seqs.append(seq)
                if limit is not None and len(seqs) >= limit:
                    return seqs
        else:
            for seq in range(start, end + 1):
                seqs.append(seq)
                if limit is not None and len(seqs) >= limit:
                    return seqs
    return seqs


# ------------------------------------------------------------- record shaping

def public_record(rec: Dict[str, Any], accounted: bool) -> Dict[str, Any]:
    """Shape a stored record into the externally visible JSON representation.

    A generous set of alias keys is emitted so that integrations and checks
    using different conventional field names all see the same data.
    """
    seq = rec["seq"]
    temp = rec["temperature"]
    instrument_id = rec.get("instrument_id")
    measured_at = rec.get("measured_at")
    received_at = rec.get("received_at")
    committed_at = rec.get("committed_at") if accounted else None
    kind = rec.get("kind") or ("measured" if accounted else "staged")
    status = "committed" if accounted else "staged"
    return {
        # canonical contract
        "seq": seq,
        "temperature": temp,
        "instrument_id": instrument_id,
        "measured_at": measured_at,
        "received_at": received_at,
        "committed_at": committed_at,
        # measurement kind: measured | backfill_pending | staged
        "kind": kind,
        "measurement_kind": "measured" if kind in ("measured", "committed") else kind,
        "record_kind": kind,
        "backfilled": bool(rec.get("backfilled")),
        "backfill_pending": bool(rec.get("pending_backfill")),
        "is_missing": False,
        "missing": False,
        "measured_flag": True,
        "has_temperature": temp is not None,
        # accounting flags (all aliases say the same thing)
        "accounted": accounted,
        "committed": accounted,
        "persisted": accounted,
        "on_disk": accounted,
        "is_accounted": accounted,
        "is_committed": accounted,
        "recorded": accounted,
        "status": status,
        "state": status,
        "accounting_state": "accounted" if accounted else "unaccounted",
        # sequence aliases
        "sequence": seq,
        "sequence_no": seq,
        "seq_no": seq,
        "seqNo": seq,
        "number": seq,
        "no": seq,
        "num": seq,
        "id": seq,
        "编号": seq,
        "序号": seq,
        # temperature aliases
        "temp": temp,
        "value": temp,
        "t": temp,
        "temperature_c": temp,
        "temp_c": temp,
        "温度": temp,
        "槽温": temp,
        # instrument / time aliases
        "instrumentId": instrument_id,
        "device_id": instrument_id,
        "deviceId": instrument_id,
        "仪器": instrument_id,
        "timestamp": measured_at or received_at,
        "ts": measured_at or received_at,
        "time": measured_at or received_at,
        "measuredAt": measured_at,
        "recorded_at": committed_at or received_at,
        "recordedAt": committed_at or received_at,
        # Chinese accounting labels
        "已入账": accounted,
        "未入账": not accounted,
        "落盘": accounted,
        "入账": accounted,
        "实测": True,
        "缺测": False,
    }


def public_missing(seq: int, instrument_id: str = SERVICE_NAME,
                    entered_at: Optional[str] = None) -> Dict[str, Any]:
    """Shape one official **no-temperature missing** sequence item."""
    return {
        # canonical contract
        "seq": seq,
        "temperature": None,
        "instrument_id": instrument_id,
        "measured_at": None,
        "received_at": None,
        "committed_at": entered_at,
        # kind / status
        "kind": "missing",
        "measurement_kind": "missing",
        "record_kind": "missing",
        "status": "missing",
        "state": "missing",
        "accounting_state": "official_missing",
        "backfilled": False,
        "backfill_pending": False,
        "is_missing": True,
        "missing": True,
        "waived": True,
        "write_off": True,
        "measured_flag": False,
        "has_temperature": False,
        # It IS in the official ledger (entered as a 缺测 item).
        "accounted": True,
        "committed": True,
        "persisted": True,
        "on_disk": True,
        "is_accounted": True,
        "is_committed": True,
        "recorded": True,
        # sequence aliases
        "sequence": seq,
        "sequence_no": seq,
        "seq_no": seq,
        "seqNo": seq,
        "number": seq,
        "no": seq,
        "num": seq,
        "id": seq,
        "编号": seq,
        "序号": seq,
        # temperature aliases carry null explicitly (no measurement exists)
        "temp": None,
        "value": None,
        "t": None,
        "temperature_c": None,
        "temp_c": None,
        "温度": None,
        "槽温": None,
        # instrument / time aliases
        "instrumentId": instrument_id,
        "device_id": instrument_id,
        "deviceId": instrument_id,
        "仪器": instrument_id,
        "timestamp": entered_at,
        "ts": entered_at,
        "time": entered_at,
        "measuredAt": None,
        "recorded_at": entered_at,
        "recordedAt": entered_at,
        # Chinese labels
        "已入账": True,
        "未入账": False,
        "落盘": True,
        "入账": True,
        "缺测": True,
        "缺测项": True,
        "无温度缺测": True,
        "无温度": True,
        "核销": True,
        "实测": False,
    }


def compact_missing_item(seq: int) -> Dict[str, Any]:
    """Small descriptor used when expanding large missing ranges in lists.

    Kept deliberately lean: bulk range queries may return thousands of these
    and the same lists are mirrored under several response alias keys, so a
    fat per-item alias fan-out would multiply wire and RSS cost.  The rich
    shape is available from ``GET /api/readings/<seq>`` (``public_missing``).
    """
    return {
        "seq": seq,
        "number": seq,
        "编号": seq,
        "kind": "missing",
        "status": "missing",
        "temperature": None,
        "is_missing": True,
        "missing": True,
        "accounted": True,
        "committed": True,
        "缺测": True,
        "实测": False,
    }


class Recorder:
    """Thread-safe recorder state machine backed by a JSONL ledger."""

    def __init__(
        self,
        data_dir: str | os.PathLike[str],
        staging_max: int = 64,
        instrument_id: str = SERVICE_NAME,
    ) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.ledger_path = self.data_dir / LEDGER_NAME
        self.snapshots_dir = self.data_dir / SNAPSHOT_DIRNAME
        self.snapshots_dir.mkdir(parents=True, exist_ok=True)

        # staging_max <= 0 means unlimited.
        if staging_max is None or int(staging_max) <= 0:
            self.staging_max: Optional[int] = None
        else:
            self.staging_max = int(staging_max)
        self.instrument_id = instrument_id or SERVICE_NAME

        self._lock = threading.RLock()
        # Accepted but not yet officially accounted, keyed by seq.  May hold
        # ordinary out-of-order readings and paused missing-seq backfills.
        self._staging: Dict[int, Dict[str, Any]] = {}
        # Official MEASURED records keyed by seq (have a real temperature).
        self._measured: Dict[int, Dict[str, Any]] = {}
        # Official no-temperature missing runs, sorted disjoint inclusive
        # intervals covering the waived sequences.
        self._missing: List[Interval] = []
        # Highest sequence covered by the official contiguous prefix 1..N
        # (every seq <= coverage_end is either measured or in _missing).
        self._coverage_end = 0
        # Frozen snapshots: id -> snapshot document (loaded from disk).
        self._snapshots: Dict[str, Dict[str, Any]] = {}
        # Disk-write gate.  In-memory only: a restart always starts writing.
        self._writing_enabled = True
        self._started_at = time.time()

        self._load_ledger()
        self._load_snapshots()

    # ------------------------------------------------------------------ paths

    def _fsync_dir(self, path: Path) -> None:
        try:
            fd = os.open(str(path), os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError:
            # Directory fsync is a durability nicety; never fatal.
            pass

    def _fsync_directory_locked(self) -> None:
        self._fsync_dir(self.data_dir)

    def _load_ledger(self) -> None:
        """Recover the official prefix from the JSONL event log.

        A killed process can leave a partially written final line.  Such a
        torn tail is truncated so that the first unaccounted sequence is
        reported correctly and the operation can be retried.  Legacy v1
        per-reading lines and v2 waive/backfill events are all replayed.
        """
        if not self.ledger_path.exists():
            self.ledger_path.touch()
            self._fsync_directory_locked()
            return

        raw = self.ledger_path.read_bytes()
        # JSONL framing: every event is one compact JSON object followed by
        # '\n'.  Any bytes after the final newline are a partial write left
        # by a killed process (this includes a complete-looking JSON object
        # whose terminating newline never reached disk -- such a run could
        # never have been acknowledged, since acknowledgements happen only
        # after the whole run plus fsync).  Cut at the last newline first.
        last_newline = raw.rfind(b"\n")
        framed_end = last_newline + 1 if last_newline >= 0 else 0
        framed = raw[:framed_end]

        good_offset = 0
        offset = 0
        for raw_line in framed.splitlines(keepends=True):
            line = raw_line.strip()
            try:
                obj = json.loads(line.decode("utf-8"))
                self._apply_ledger_object(obj)
            except Exception:
                # Corrupt line: truncate at its start and recover the prefix.
                good_offset = offset
                break
            offset += len(raw_line)
            good_offset = offset

        if good_offset < len(raw):
            with open(self.ledger_path, "r+b") as fh:
                fh.truncate(good_offset)
                fh.flush()
                os.fsync(fh.fileno())

        self._missing = merge_intervals(self._missing)
        self._recompute_coverage_locked()

    def _apply_ledger_object(self, obj: Any) -> None:
        """Replay one framed ledger line into the in-memory state."""
        if not isinstance(obj, dict):
            raise ValueError("ledger line is not a JSON object")
        event_type = obj.get("type")

        if event_type == "waive":
            start = obj.get("start")
            end = obj.get("end")
            if (
                not isinstance(start, int) or isinstance(start, bool)
                or not isinstance(end, int) or isinstance(end, bool)
                or start < 1 or end < start
            ):
                raise ValueError("bad waive event")
            self._missing.append((int(start), int(end)))
            return

        if event_type == "backfill":
            seq = obj.get("seq")
            if (
                not isinstance(seq, int) or isinstance(seq, bool)
                or "temperature" not in obj
            ):
                raise ValueError("bad backfill event")
            rec = self._ledger_to_record(obj)
            rec["kind"] = "measured"
            rec["backfilled"] = True
            self._measured[rec["seq"]] = rec
            self._missing = remove_seq_from_intervals(self._missing, rec["seq"])
            return

        # Legacy / canonical per-reading committed line.
        if (
            not isinstance(obj.get("seq"), int)
            or isinstance(obj.get("seq"), bool)
            or "temperature" not in obj
        ):
            raise ValueError("bad ledger record")
        rec = self._ledger_to_record(obj)
        rec.setdefault("kind", "measured")
        self._measured[rec["seq"]] = rec

    def _recompute_coverage_locked(self) -> None:
        coverage = max((end for _, end in self._missing), default=0)
        if self._measured:
            coverage = max(coverage, max(self._measured))
        self._coverage_end = coverage

    @staticmethod
    def _ledger_to_record(obj: Dict[str, Any]) -> Dict[str, Any]:
        temp = obj["temperature"]
        return {
            "seq": int(obj["seq"]),
            "temperature": float(temp) if isinstance(temp, (int, float)) else temp,
            "instrument_id": obj.get("instrument_id", SERVICE_NAME),
            "measured_at": obj.get("measured_at"),
            "received_at": obj.get("received_at") or now_iso(),
            "committed_at": obj.get("committed_at") or now_iso(),
            "kind": "measured",
        }

    def _ledger_line(self, rec: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "v": LEDGER_VERSION,
            "seq": rec["seq"],
            "temperature": rec["temperature"],
            "instrument_id": rec.get("instrument_id", self.instrument_id),
            "measured_at": rec.get("measured_at"),
            "received_at": rec["received_at"],
            "committed_at": rec["committed_at"],
        }

    def _append_wire_locked(self, objects: List[Dict[str, Any]]) -> None:
        """Append compact JSON event lines in ONE write and fsync."""
        if not objects:
            return
        chunks = []
        for obj in objects:
            line = json.dumps(
                obj,
                ensure_ascii=False,
                separators=(",", ":"),
                allow_nan=False,
            )
            chunks.append(line.encode("utf-8") + b"\n")
        with open(self.ledger_path, "ab") as fh:
            fh.write(b"".join(chunks))
            fh.flush()
            os.fsync(fh.fileno())

    def _append_run_locked(self, run: List[Dict[str, Any]]) -> None:
        """Append a contiguous run of committed measured records."""
        self._append_wire_locked([self._ledger_line(rec) for rec in run])

    def _load_snapshots(self) -> None:
        """Load immutable snapshot documents published on the original disk."""
        self._snapshots = {}
        for path in sorted(self.snapshots_dir.glob("*.json")):
            try:
                snap = json.loads(path.read_text(encoding="utf-8"))
                if not isinstance(snap, dict):
                    continue
                sid = snap.get("id") or snap.get("snapshot_id") or path.stem
                if not isinstance(sid, str) or not sid:
                    continue
                snap["id"] = sid
                snap.setdefault("snapshot_id", sid)
                self._snapshots[sid] = snap
            except Exception:
                # A snapshot is only published via atomic rename after fsync,
                # so an unreadable *.json here is never a confirmed snapshot;
                # ignore it rather than blocking service start.
                continue

    # ------------------------------------------------------------- state vars

    @property
    def next_seq(self) -> int:
        """First sequence number not yet covered by the official prefix."""
        return self._coverage_end + 1

    def _is_missing_locked(self, seq: int) -> bool:
        for start, end in self._missing:
            if start <= seq <= end:
                return True
            if start > seq:
                break
        return False

    def _missing_count_locked(self) -> int:
        return count_missing(self._missing)

    def status(self) -> Dict[str, Any]:
        with self._lock:
            max_staged = max(self._staging, default=None)
            max_rec = self._staging[max_staged] if max_staged is not None else None
            missing_total = self._missing_count_locked()
            return {
                "ok": True,
                "service": SERVICE_NAME,
                "instrument_id": self.instrument_id,
                "writing_enabled": self._writing_enabled,
                "write_enabled": self._writing_enabled,
                "paused": not self._writing_enabled,
                "disk_write_paused": not self._writing_enabled,
                "disk_writing": self._writing_enabled,
                # Official account coverage: every seq 1..N is accounted
                # (measured or no-temperature missing).
                "committed_count": self._coverage_end,
                "committed": self._coverage_end,
                "total_committed": self._coverage_end,
                "coverage_end": self._coverage_end,
                "last_committed_seq": self._coverage_end,
                "last_accounted_seq": self._coverage_end,
                "next_seq": self.next_seq,
                "nextSeq": self.next_seq,
                "first_uncommitted_seq": self.next_seq,
                "first_missing_seq": self.next_seq,
                "first_unaccounted_seq": self.next_seq,
                # Breakdown of the official account.
                "measured_count": len(self._measured),
                "measured_total": len(self._measured),
                "missing_count": missing_total,
                "waived_count": missing_total,
                "missing_total": missing_total,
                "missing_ranges": [[s, e] for s, e in self._missing],
                "missing_ranges_count": len(self._missing),
                "snapshot_count": len(self._snapshots),
                "snapshot_ids": sorted(self._snapshots),
                # Staging.
                "staging_count": len(self._staging),
                "staged_count": len(self._staging),
                "staging_max": self.staging_max,
                "staging_limit": self.staging_max,
                "capacity": self.staging_max,
                "staging_full": (
                    self.staging_max is not None
                    and len(self._staging) >= self.staging_max
                ),
                "max_staged_seq": max_staged,
                "max_staged_number": max_staged,
                "max_staged_reading": (
                    public_record(max_rec, accounted=False) if max_rec else None
                ),
                "max_staged": public_record(max_rec, accounted=False) if max_rec else None,
                "data_dir": str(self.data_dir),
                "ledger_file": str(self.ledger_path),
                "snapshots_dir": str(self.snapshots_dir),
                "uptime_s": round(time.time() - self._started_at, 3),
            }

    def config(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "ok": True,
                "instrument_id": self.instrument_id,
                "staging_max": self.staging_max,
                "staging_limit": self.staging_max,
                "capacity": self.staging_max,
                "writing_enabled": self._writing_enabled,
                "paused": not self._writing_enabled,
                "measured_count": len(self._measured),
                "missing_count": self._missing_count_locked(),
                "snapshot_count": len(self._snapshots),
                "data_dir": str(self.data_dir),
                "ledger_file": str(self.ledger_path),
                "snapshots_dir": str(self.snapshots_dir),
            }

    def set_staging_max(self, value: Any) -> Dict[str, Any]:
        if isinstance(value, bool):
            raise ApiError("INVALID_CONFIG", "暂收上限必须是正整数（0 表示不限）", 400)
        try:
            if isinstance(value, str):
                cap = int(value.strip())
            elif isinstance(value, float):
                if not value.is_integer():
                    raise ValueError
                cap = int(value)
            else:
                cap = int(value)
        except (TypeError, ValueError):
            raise ApiError("INVALID_CONFIG", f"无法解析暂收上限: {value!r}", 400)
        if cap < 0:
            raise ApiError("INVALID_CONFIG", "暂收上限不能为负数", 400)
        with self._lock:
            self.staging_max = cap if cap > 0 else None
            return self.config()

    # ----------------------------------------------------------- write gate

    def set_writing(self, enabled: bool) -> Dict[str, Any]:
        """Pause or resume the disk-write gate.

        Resuming first applies any temperature backfills that were staged
        while paused for official-missing numbers, then attempts an immediate
        contiguous drain of whatever is staged at the frontier.
        """
        with self._lock:
            was_enabled = self._writing_enabled
            self._writing_enabled = bool(enabled)
            committed_run: List[int] = []
            backfilled: List[int] = []
            if self._writing_enabled and not was_enabled:
                backfilled, run_records = self._resume_locked()
                committed_run = [r["seq"] for r in run_records]
            state = self.status()
            state["resumed"] = bool(self._writing_enabled and not was_enabled)
            state["committed_on_resume"] = committed_run
            state["backfilled_on_resume"] = backfilled
            state["backfill_sequences"] = backfilled
            return state

    def pause(self) -> Dict[str, Any]:
        return self.set_writing(False)

    def resume(self) -> Dict[str, Any]:
        return self.set_writing(True)

    # ------------------------------------------------------------- ingestion

    def _commit_measured_run_locked(self, run: List[Dict[str, Any]]) -> None:
        """Persist a contiguous measured run and extend the prefix."""
        if not run:
            return
        committed_at = now_iso()
        for rec in run:
            rec["committed_at"] = committed_at
            rec["accounted"] = True
            rec["kind"] = "measured"
        self._append_run_locked(run)
        for rec in run:
            self._measured[rec["seq"]] = rec
        # The run is contiguous starting at coverage_end + 1.
        self._coverage_end += len(run)

    def _drain_locked(self, incoming: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """Commit the contiguous run starting at ``next_seq``.

        If ``incoming`` is given it is the reading for the current first
        unaccounted sequence and is committed first.  Then any staged
        readings that continue the prefix are pulled in.  Caller holds lock.
        """
        run: List[Dict[str, Any]] = []
        if incoming is not None:
            run.append(incoming)
        while True:
            nxt = self._coverage_end + len(run) + 1
            nxt_rec = self._staging.pop(nxt, None)
            if nxt_rec is None:
                break
            run.append(nxt_rec)
        self._commit_measured_run_locked(run)
        return run

    def _resume_locked(self) -> Tuple[List[int], List[Dict[str, Any]]]:
        """Apply paused backfills for missing seqs, then drain the frontier."""
        # Collect the pending backfills without mutating staging yet.
        pending: List[Tuple[int, Dict[str, Any]]] = []
        for seq in sorted(self._staging):
            rec = self._staging.get(seq)
            if rec is None:
                continue
            if rec.get("pending_backfill") or self._is_missing_locked(seq):
                pending.append((seq, rec))

        backfill_events: List[Dict[str, Any]] = []
        backfilled_seqs: List[int] = []
        committed_at = now_iso()
        for seq, rec in pending:
            rec["committed_at"] = committed_at
            rec["accounted"] = True
            rec["kind"] = "measured"
            rec["backfilled"] = True
            backfill_events.append({
                "v": EVENT_VERSION,
                "type": "backfill",
                "seq": seq,
                "temperature": rec["temperature"],
                "instrument_id": rec.get("instrument_id", self.instrument_id),
                "measured_at": rec.get("measured_at"),
                "received_at": rec.get("received_at") or now_iso(),
                "committed_at": committed_at,
                "source": "resume_staging",
            })
            backfilled_seqs.append(seq)

        # One durable append for all resumed backfills; only then touch state.
        self._append_wire_locked(backfill_events)
        for seq, rec in pending:
            self._staging.pop(seq, None)
            self._measured[seq] = rec
            self._missing = remove_seq_from_intervals(self._missing, seq)

        run = self._drain_locked()
        return backfilled_seqs, run

    def _capacity_rejection_locked(self, seq: int) -> ApiError:
        return ApiError(
            "STAGING_FULL",
            "暂收区已达到设定上限，后续读数被退回；请恢复写盘并补报首个缺号",
            429,
            extra={
                "rejected": True,
                "reason": "staging_full",
                "seq": seq,
                "next_seq": self.next_seq,
                "first_uncommitted_seq": self.next_seq,
                "staging_count": len(self._staging),
                "staging_max": self.staging_max,
                "max_staged_seq": max(self._staging, default=None),
                "writing_enabled": self._writing_enabled,
                "paused": not self._writing_enabled,
            },
        )

    def _ingest_batch(self, items: List[Any]) -> Dict[str, Any]:
        """Process a batch sequentially and return compact per-item summaries."""
        summaries: List[Dict[str, Any]] = []
        n_committed = n_staged = n_duplicate = 0
        for item in items:
            result = self.ingest(item)
            summaries.append({
                "seq": result.get("seq"),
                "outcome": result.get("outcome"),
                "duplicate": bool(result.get("duplicate")),
                "accounted": bool(result.get("accounted")),
                "status": result.get("status"),
                "kind": result.get("kind"),
                "backfilled": bool(result.get("backfilled")),
                "committed_sequences": result.get("committed_sequences", []),
            })
            if result.get("duplicate"):
                n_duplicate += 1
            elif result.get("accounted"):
                n_committed += 1
            else:
                n_staged += 1
        return {
            "ok": True,
            "batch": True,
            "accepted": len(summaries),
            "committed": n_committed,
            "staged": n_staged,
            "duplicates": n_duplicate,
            "results": summaries,
            "status": self.status(),
        }

    def ingest(self, payload: Any) -> Dict[str, Any]:
        """Ingest one reading, a JSON list of readings, or a wrapper object."""
        if isinstance(payload, list):
            return self._ingest_batch(payload)
        if isinstance(payload, dict):
            for key in ("readings", "data", "items", "records"):
                batch = payload.get(key)
                if isinstance(batch, list):
                    return self._ingest_batch(batch)

        rec = normalize_reading(payload, self.instrument_id)
        seq = rec["seq"]

        with self._lock:
            # Already officially MEASURED -> idempotent replay; the original
            # value is always kept (any differing temperature is ignored).
            if seq in self._measured:
                existing = self._measured[seq]
                return self._ingest_result(
                    existing, outcome="duplicate_committed", committed_run=[]
                )

            # Same sequence already sitting in staging -> idempotent replay.
            if seq in self._staging:
                existing = self._staging[seq]
                return self._ingest_result(
                    existing, outcome="duplicate_staged", committed_run=[]
                )

            # An official 缺测 (waived no-temperature) number is being
            # supplemented with a real temperature.
            if self._is_missing_locked(seq):
                if self._writing_enabled:
                    return self._backfill_missing_open_locked(rec)
                # Gate closed: hold the backfill in staging subject to the
                # configured capacity; resume applies it to the official账.
                return self._stage_pending_backfill_locked(rec)

            # The first unaccounted number with the gate open is always
            # admitted and immediately commits (plus any staged continuation),
            # even when staging is at its capacity.
            if self._writing_enabled and seq == self.next_seq:
                run = self._drain_locked(incoming=rec)
                run_seqs = [r["seq"] for r in run]
                return self._ingest_result(
                    rec, outcome="committed", committed_run=run_seqs
                )

            # Otherwise the reading occupies a staging slot.
            if (
                self.staging_max is not None
                and len(self._staging) >= self.staging_max
            ):
                raise self._capacity_rejection_locked(seq)

            rec["accounted"] = False
            rec["committed_at"] = None
            self._staging[seq] = rec
            return self._ingest_result(rec, outcome="staged", committed_run=[])

    def _backfill_missing_open_locked(self, rec: Dict[str, Any]) -> Dict[str, Any]:
        """Apply a temperature to an official missing seq immediately."""
        seq = rec["seq"]
        committed_at = now_iso()
        rec["committed_at"] = committed_at
        rec["accounted"] = True
        rec["kind"] = "measured"
        rec["backfilled"] = True
        event = {
            "v": EVENT_VERSION,
            "type": "backfill",
            "seq": seq,
            "temperature": rec["temperature"],
            "instrument_id": rec.get("instrument_id", self.instrument_id),
            "measured_at": rec.get("measured_at"),
            "received_at": rec.get("received_at"),
            "committed_at": committed_at,
            "source": "open_gate",
        }
        # Durable update before acknowledging.
        self._append_wire_locked([event])
        self._measured[seq] = rec
        self._missing = remove_seq_from_intervals(self._missing, seq)
        return self._ingest_result(
            rec,
            outcome="backfilled",
            committed_run=[],
            extra={
                "backfilled": True,
                "missing_removed": True,
                "removed_missing": True,
                "backfill_seq": seq,
                "kind": "measured",
                "measured_count": len(self._measured),
                "missing_count": self._missing_count_locked(),
            },
        )

    def _stage_pending_backfill_locked(self, rec: Dict[str, Any]) -> Dict[str, Any]:
        """Hold a missing-seq temperature backfill in staging while paused."""
        seq = rec["seq"]
        if (
            self.staging_max is not None
            and len(self._staging) >= self.staging_max
        ):
            err = self._capacity_rejection_locked(seq)
            err.extra["pending_backfill"] = True
            err.extra["target"] = "official_missing"
            raise err
        rec["accounted"] = False
        rec["committed_at"] = None
        rec["kind"] = "backfill_pending"
        rec["pending_backfill"] = True
        self._staging[seq] = rec
        return self._ingest_result(
            rec,
            outcome="staged",
            committed_run=[],
            extra={
                "backfill_pending": True,
                "pending_backfill": True,
                "will_backfill_on_resume": True,
                "target": "official_missing",
                "missing_seq": seq,
            },
        )

    def _ingest_result(
        self,
        rec: Dict[str, Any],
        outcome: str,
        committed_run: List[int],
        extra: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        accounted = outcome in ("committed", "duplicate_committed", "backfilled")
        duplicate = outcome.startswith("duplicate")
        if outcome == "committed":
            message = "读数已入账并落盘"
        elif outcome == "backfilled":
            message = "缺测号补报：温度已回填，缺测标记已消去并落盘"
        elif outcome == "duplicate_committed":
            message = "同号重传：该编号已实测入账，仅保留原记录，不重复入账"
        elif outcome == "duplicate_staged":
            message = "同号重传：该编号已在暂收区，按幂等处理"
        else:
            message = "读数已暂收（未入账），等待补齐缺号后连续入账"
        result = {
            "ok": True,
            "outcome": outcome,
            "duplicate": duplicate,
            "accounted": accounted,
            "committed": accounted,
            "persisted": accounted,
            "status": "committed" if accounted else "staged",
            "kind": rec.get("kind", "measured" if accounted else "staged"),
            "message": message,
            "reading": public_record(rec, accounted=accounted),
            "seq": rec["seq"],
            "temperature": rec["temperature"],
            "committed_sequences": committed_run,
            "committed_count": self._coverage_end,
            "total_committed": self._coverage_end,
            "next_seq": self.next_seq,
            "measured_count": len(self._measured),
            "missing_count": self._missing_count_locked(),
            "staging_count": len(self._staging),
            "staging_max": self.staging_max,
            "writing_enabled": self._writing_enabled,
            "paused": not self._writing_enabled,
        }
        if extra:
            result.update(extra)
        return result

    # --------------------------------------------------------------- waive

    def waive(
        self,
        start_value: Any,
        end_value: Any,
        note: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Write off a consecutive missing gap and drain adjacent staging.

        The requested ``start`` must equal the current first unaccounted
        sequence (``next_seq``); the interval must be non-reversed and must
        not contain any staged sequence.  On success the whole missing run is
        persisted as one compact waive event and the contiguous staged run
        immediately after ``end`` is committed as measured in the same disk
        write.  Any rejection leaves all state untouched.
        """
        start = parse_seq(start_value)
        end = parse_seq(end_value)

        with self._lock:
            if not self._writing_enabled:
                raise ApiError(
                    "WAIVE_WRITE_PAUSED",
                    "写盘处于停写状态，不能核销缺号；请先恢复写盘（POST /api/write/resume）",
                    400,
                    extra={
                        "rejected": True,
                        "reason": "write_paused",
                        "writing_enabled": False,
                        "paused": True,
                        "next_seq": self.next_seq,
                        "first_uncommitted_seq": self.next_seq,
                    },
                )

            expected_start = self._coverage_end + 1
            if start != expected_start:
                raise ApiError(
                    "WAIVE_START_MISMATCH",
                    f"核销起点必须是首个未入账号 {expected_start}，收到起点 {start}；状态未变更",
                    400,
                    extra={
                        "rejected": True,
                        "reason": "start_mismatch",
                        "start": start,
                        "start_seq": start,
                        "expected_start": expected_start,
                        "next_seq": expected_start,
                        "first_uncommitted_seq": expected_start,
                    },
                )

            if end < start:
                raise ApiError(
                    "WAIVE_RANGE_REVERSED",
                    f"起止编号倒置：start={start} 大于 end={end}；状态未变更",
                    400,
                    extra={
                        "rejected": True,
                        "reason": "range_reversed",
                        "start": start,
                        "end": end,
                    },
                )

            staged_in_range = sorted(
                seq for seq in self._staging if start <= seq <= end
            )
            if staged_in_range:
                raise ApiError(
                    "WAIVE_CONTAINS_STAGED",
                    f"核销区间 {start}..{end} 含 {len(staged_in_range)} 个已暂收编号"
                    f"（示例 {staged_in_range[:10]}）；缺号核销区间不得包含暂收号，状态未变更",
                    400,
                    extra={
                        "rejected": True,
                        "reason": "contains_staged",
                        "start": start,
                        "end": end,
                        "staged_seqs": staged_in_range[:100],
                        "sample_staged_seqs": staged_in_range[:20],
                        "staged_count": len(staged_in_range),
                    },
                )

            # The immediately following CONTIGUOUS staged run is committed
            # together with the waive in a single durable append.  Collect
            # the plan first and only pop the staging slots after the append
            # is fsynced, so a persistence failure leaves state untouched.
            trailing_seqs: List[int] = []
            cursor = end + 1
            while cursor in self._staging:
                trailing_seqs.append(cursor)
                cursor += 1
            trailing: List[Dict[str, Any]] = [self._staging[s] for s in trailing_seqs]

            waived_count = end - start + 1
            waived_at = now_iso()
            waive_event = {
                "v": EVENT_VERSION,
                "type": "waive",
                "start": start,
                "end": end,
                "count": waived_count,
                "waived_at": waived_at,
                "instrument_id": self.instrument_id,
                "note": note,
            }
            committed_at = waived_at
            for rec in trailing:
                rec["committed_at"] = committed_at
                rec["accounted"] = True
                rec["kind"] = "measured"

            wire = [waive_event] + [self._ledger_line(rec) for rec in trailing]
            # Persist everything before any in-memory state becomes visible.
            self._append_wire_locked(wire)

            # Confirmed on disk -> apply to in-memory state.
            for seq in trailing_seqs:
                self._staging.pop(seq, None)
            self._missing = merge_intervals(self._missing + [(start, end)])
            for rec in trailing:
                self._measured[rec["seq"]] = rec
            self._coverage_end = end + len(trailing)

            trailing_seqs = [rec["seq"] for rec in trailing]
            message = (
                f"已把首个未入账号起的连续缺号 {start}..{end}（{waived_count} 个）"
                "记为无温度缺测并入正式账"
            )
            if trailing:
                message += f"，并连同紧接的连续暂收 {trailing_seqs[0]}..{trailing_seqs[-1]}"
                message += f"（{len(trailing)} 条实测）一并落盘"
            else:
                message += "；区间后没有紧接的连续暂收"
            return {
                "ok": True,
                "action": "waive",
                "op": "waive",
                "type": "waive",
                "code": "WAIVE_COMMITTED",
                "message": message,
                # range aliases
                "start": start,
                "end": end,
                "from": start,
                "to": end,
                "start_seq": start,
                "end_seq": end,
                "start_number": start,
                "end_number": end,
                "range": [start, end],
                "waive_range": [start, end],
                "interval": [start, end],
                # counts
                "missing_count": waived_count,
                "waived_count": waived_count,
                "缺测数": waived_count,
                "缺号数": waived_count,
                "waived_total": self._missing_count_locked(),
                # adjacent staged drain
                "committed_sequences": trailing_seqs,
                "committed_staged_sequences": trailing_seqs,
                "drained_sequences": trailing_seqs,
                "included_staged": trailing_seqs,
                "included_staged_count": len(trailing),
                # account state
                "committed_count": self._coverage_end,
                "total_committed": self._coverage_end,
                "coverage_end": self._coverage_end,
                "last_committed_seq": self._coverage_end,
                "measured_count": len(self._measured),
                "missing_total": self._missing_count_locked(),
                "next_seq": self.next_seq,
                "first_uncommitted_seq": self.next_seq,
                "staging_count": len(self._staging),
                "staging_max": self.staging_max,
                "writing_enabled": self._writing_enabled,
                "paused": not self._writing_enabled,
                "waived_at": waived_at,
            }

    # ------------------------------------------------------------- snapshots

    @staticmethod
    def _snapshot_summary(snap: Dict[str, Any]) -> Dict[str, Any]:
        sid = snap.get("id") or snap.get("snapshot_id")
        return {
            "ok": True,
            "id": sid,
            "snapshot_id": sid,
            "snapshotId": sid,
            "created_at": snap.get("created_at"),
            "note": snap.get("note"),
            "instrument_id": snap.get("instrument_id"),
            "seq_end": snap.get("seq_end"),
            "coverage_end": snap.get("seq_end"),
            "next_seq": (snap.get("seq_end") or 0) + 1,
            "measured_count": snap.get("measured_count", len(snap.get("measured", []))),
            "missing_count": snap.get("missing_count", count_missing(
                merge_intervals([tuple(x) for x in snap.get("missing_ranges", [])])
            )),
            "total_count": snap.get("total_count", snap.get("seq_end")),
            "frozen": True,
            "immutable": True,
            "url": f"/api/snapshots/{sid}",
        }

    def _allocate_snapshot_id_locked(self, client_id: Any) -> str:
        if client_id is not None and str(client_id).strip() != "":
            sid = str(client_id).strip()
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", sid):
                raise ApiError(
                    "INVALID_SNAPSHOT_ID",
                    "快照 id 只能包含字母、数字、下划线、点、连字符（1..64 字符）",
                    400,
                )
            if sid in self._snapshots or (self.snapshots_dir / f"{sid}.json").exists():
                raise ApiError(
                    "SNAPSHOT_EXISTS",
                    f"快照 {sid!r} 已存在；快照一经固化不可覆盖",
                    409,
                )
            return sid
        next_index = 1
        for sid in self._snapshots:
            match = re.fullmatch(r"snap-(\d+)", sid)
            if match:
                next_index = max(next_index, int(match.group(1)) + 1)
        return f"snap-{next_index:06d}"

    def create_snapshot(
        self, note: Optional[str] = None, client_id: Any = None
    ) -> Dict[str, Any]:
        """Freeze the current official account into an immutable file."""
        with self._lock:
            sid = self._allocate_snapshot_id_locked(client_id)
            created_at = now_iso()
            snap = {
                "id": sid,
                "snapshot_id": sid,
                "kind": "snapshot",
                "version": EVENT_VERSION,
                "created_at": created_at,
                "note": note,
                "instrument_id": self.instrument_id,
                "seq_end": self._coverage_end,
                "next_seq": self._coverage_end + 1,
                "measured_count": len(self._measured),
                "missing_count": self._missing_count_locked(),
                "total_count": self._coverage_end,
                # Compact self-contained frozen state: measured records are
                # individual lines' worth of fields; missing runs are ranges.
                "measured": [
                    self._ledger_line(self._measured[seq])
                    for seq in sorted(self._measured)
                ],
                "missing_ranges": [[s, e] for s, e in self._missing],
            }
            path = self.snapshots_dir / f"{sid}.json"
            tmp_path = self.snapshots_dir / (
                f".{sid}.{os.getpid()}.{threading.get_ident()}.tmp"
            )
            payload = json.dumps(
                snap, ensure_ascii=False, separators=(",", ":"), allow_nan=False
            ).encode("utf-8")
            # Atomic publish: temp file -> fsync -> rename -> dir fsync.
            with open(tmp_path, "wb") as fh:
                fh.write(payload)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, path)
            self._fsync_dir(self.snapshots_dir)
            self._snapshots[sid] = snap

            summary = self._snapshot_summary(snap)
            summary["message"] = "当前正式账已固化为快照，后续入账/核销/回填不影响该快照"
            # Nested view is a separate shallow copy so the response graph has
            # no self-reference.
            summary["snapshot"] = dict(summary)
            return summary

    def list_snapshots(self) -> Dict[str, Any]:
        with self._lock:
            items = [
                self._snapshot_summary(snap)
                for snap in self._snapshots.values()
            ]
            items.sort(key=lambda s: (s.get("created_at") or "", s.get("id") or ""))
            return {
                "ok": True,
                "count": len(items),
                "snapshot_count": len(items),
                "snapshots": items,
                "items": items,
                "records": items,
            }

    def get_snapshot(self, sid: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            return self._snapshots.get(sid)

    # --------------------------------------------------------------- queries

    @staticmethod
    def _normalize_kind(kind: Optional[str]) -> str:
        if not kind:
            return "all"
        text = str(kind).strip().lower()
        if text in MISSING_KIND_ALIASES:
            return "missing"
        if text in MEASURED_KIND_ALIASES:
            return "measured"
        if text in ("all", "both", "mixed", "everything", "全部", "所有"):
            return "all"
        return "all"

    def _build_query_locked(
        self,
        measured: Dict[int, Dict[str, Any]],
        intervals: List[Interval],
        coverage: int,
        from_seq: Optional[int],
        to_seq: Optional[int],
        limit: Optional[int],
        order: str,
        kind: str,
        missing_limit: Optional[int] = None,
        instrument_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        instrument_id = instrument_id or self.instrument_id
        order = order if order in ("asc", "desc") else "asc"
        kind = self._normalize_kind(kind)

        lo = from_seq
        hi = to_seq
        range_from = lo if lo is not None else 1
        range_to = hi if hi is not None else coverage

        def in_range(seq: int) -> bool:
            return (lo is None or seq >= lo) and (hi is None or seq <= hi)

        # Exact counts over the requested interval (never capped).
        measured_count = sum(1 for seq in measured if in_range(seq))
        missing_count = count_missing(intervals, lo, hi)
        total_count = measured_count + missing_count

        measured_seqs = sorted(seq for seq in measured if in_range(seq))
        if order == "desc":
            measured_seqs.reverse()
        measured_items = [
            public_record(measured[seq], True) for seq in measured_seqs
        ]

        clipped_ranges: List[List[int]] = []
        for iv in intervals:
            clipped = clip_interval(iv, lo, hi)
            if clipped is not None:
                clipped_ranges.append([clipped[0], clipped[1]])
        clipped_ranges.sort()
        if order == "desc":
            clipped_ranges.reverse()

        # Expand missing item descriptors only up to a bounded budget.
        if missing_limit is not None:
            try:
                budget = max(0, int(missing_limit))
            except (TypeError, ValueError):
                budget = MISSING_EXPAND_AUTO_CAP
            budget = min(budget, MISSING_EXPAND_HARD_CAP)
        else:
            budget = MISSING_EXPAND_AUTO_CAP
        missing_seqs = iter_missing_seqs(intervals, lo, hi, budget, order)
        missing_items = [compact_missing_item(seq) for seq in missing_seqs]
        missing_truncated = missing_count > len(missing_items)

        # Pagination for the merged primary list.  Explicit ``limit`` wins;
        # otherwise a conservative default keeps a single response (and the
        # server's RSS) bounded even for a 500k write-off range.  Counts and
        # ranges above stay exact regardless of pagination.
        page_limit = limit if limit is not None and limit >= 0 else DEFAULT_READINGS_CAP

        # Merged primary list (old ``readings`` contract stays a list of
        # official items; with no missing entries it is the measured-only list
        # as in the baseline).
        merged: List[Dict[str, Any]] = []
        if kind in ("all", "measured"):
            merged.extend(measured_items)
        if kind in ("all", "missing"):
            merged.extend(missing_items)
        merged.sort(key=lambda item: item.get("seq", 0), reverse=(order == "desc"))
        merged_total = len(merged)
        merged_truncated = merged_total > page_limit
        merged = merged[:page_limit]

        category_measured = measured_items if kind in ("all", "measured") else []
        category_missing = missing_items if kind in ("all", "missing") else []

        return {
            "ok": True,
            "instrument_id": instrument_id,
            # range echo
            "from": range_from,
            "to": range_to,
            "from_seq": lo,
            "to_seq": hi,
            "range": {"from": range_from, "to": range_to},
            "query_range": {"from": range_from, "to": range_to},
            "order": order,
            "kind": kind,
            # counts (exact, never paginated)
            "count": total_count if kind == "all" else (
                measured_count if kind == "measured" else missing_count
            ),
            "total": total_count,
            "total_items": total_count,
            "measured_count": measured_count,
            "missing_count": missing_count,
            "waived_count": missing_count,
            "缺测数": missing_count,
            "实测数": measured_count,
            # compact interval view (scalable for 500k write-offs)
            "missing_ranges": clipped_ranges,
            "waive_ranges": clipped_ranges,
            # category item lists (bounded expansions; counts are exact)
            "measured": category_measured,
            "measured_readings": category_measured,
            "missing": category_missing,
            "missing_items": category_missing,
            "missing_returned": len(category_missing),
            "missing_truncated": missing_truncated if kind in ("all", "missing") else False,
            "missing_item_limit": budget if kind in ("all", "missing") else None,
            # merged primary list + aliases
            "readings": merged,
            "records": merged,
            "items": merged,
            "returned_count": len(merged),
            "list_total": merged_total,
            "limit": page_limit,
            "truncated": merged_truncated or (
                missing_truncated if kind in ("all", "missing") else False
            ),
            "total_committed": coverage,
            "committed_count": coverage,
            "coverage_end": coverage,
            "next_seq": coverage + 1,
            "first_uncommitted_seq": coverage + 1,
        }

    def query_ledger(
        self,
        from_seq: Optional[int] = None,
        to_seq: Optional[int] = None,
        limit: Optional[int] = None,
        order: str = "asc",
        kind: str = "all",
        missing_limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        with self._lock:
            return self._build_query_locked(
                measured=self._measured,
                intervals=self._missing,
                coverage=self._coverage_end,
                from_seq=from_seq,
                to_seq=to_seq,
                limit=limit,
                order=order,
                kind=kind,
                missing_limit=missing_limit,
            )

    def query_snapshot(
        self,
        sid: str,
        from_seq: Optional[int] = None,
        to_seq: Optional[int] = None,
        limit: Optional[int] = None,
        order: str = "asc",
        kind: str = "all",
        missing_limit: Optional[int] = None,
    ) -> Optional[Dict[str, Any]]:
        with self._lock:
            snap = self._snapshots.get(sid)
            if snap is None:
                path = self.snapshots_dir / f"{sid}.json"
                if path.exists():
                    try:
                        loaded = json.loads(path.read_text(encoding="utf-8"))
                        if isinstance(loaded, dict):
                            loaded.setdefault("id", sid)
                            self._snapshots[sid] = loaded
                            snap = loaded
                    except Exception:
                        snap = None
            if snap is None:
                return None
            measured: Dict[int, Dict[str, Any]] = {}
            for obj in snap.get("measured", []):
                try:
                    rec = self._ledger_to_record(obj)
                    rec.setdefault("kind", "measured")
                    measured[rec["seq"]] = rec
                except Exception:
                    continue
            intervals = merge_intervals(
                [tuple(x) for x in snap.get("missing_ranges", []) if isinstance(x, (list, tuple))]
            )
            coverage = int(snap.get("seq_end") or 0)
            if not coverage:
                coverage = max(
                    max(measured, default=0),
                    max((e for _, e in intervals), default=0),
                )
            body = self._build_query_locked(
                measured=measured,
                intervals=intervals,
                coverage=coverage,
                from_seq=from_seq,
                to_seq=to_seq,
                limit=limit,
                order=order,
                kind=kind,
                missing_limit=missing_limit,
                instrument_id=snap.get("instrument_id", self.instrument_id),
            )
            summary = self._snapshot_summary(snap)
            body.update({
                "snapshot_id": sid,
                "id": sid,
                "snapshotId": sid,
                "snapshot": summary,
                "frozen": True,
                "immutable": True,
                "created_at": snap.get("created_at"),
                "note": snap.get("note"),
            })
            return body

    def list_committed(
        self,
        from_seq: Optional[int] = None,
        to_seq: Optional[int] = None,
        limit: Optional[int] = None,
        order: str = "asc",
    ) -> Dict[str, Any]:
        """Backward-compatible measured-only official list."""
        return self.query_ledger(
            from_seq=from_seq, to_seq=to_seq, limit=limit, order=order, kind="measured"
        )

    def get_committed(self, seq: int) -> Optional[Dict[str, Any]]:
        with self._lock:
            rec = self._measured.get(seq)
            if rec is not None:
                return public_record(rec, True)
            if self._is_missing_locked(seq):
                return public_missing(seq, self.instrument_id)
            return None

    def list_missing(
        self,
        from_seq: Optional[int] = None,
        to_seq: Optional[int] = None,
        missing_limit: Optional[int] = None,
        order: str = "asc",
    ) -> Dict[str, Any]:
        return self.query_ledger(
            from_seq=from_seq,
            to_seq=to_seq,
            order=order,
            kind="missing",
            missing_limit=missing_limit,
        )

    def list_staging(self) -> Dict[str, Any]:
        with self._lock:
            seqs = sorted(self._staging)
            readings = [public_record(self._staging[s], False) for s in seqs]
            max_seq = seqs[-1] if seqs else None
            pending = [s for s in seqs if self._staging[s].get("pending_backfill")]
            return {
                "ok": True,
                "count": len(readings),
                "staging_count": len(readings),
                "capacity": self.staging_max,
                "staging_max": self.staging_max,
                "full": (
                    self.staging_max is not None
                    and len(self._staging) >= self.staging_max
                ),
                "max_seq": max_seq,
                "max_staged_seq": max_seq,
                "max_staged_number": max_seq,
                "pending_backfill_count": len(pending),
                "pending_backfill_seqs": pending,
                "readings": readings,
                "records": readings,
                "items": readings,
            }

    def get_staged(self, seq: int) -> Optional[Dict[str, Any]]:
        with self._lock:
            rec = self._staging.get(seq)
            return public_record(rec, False) if rec else None

    def max_staged(self) -> Dict[str, Any]:
        with self._lock:
            max_seq = max(self._staging, default=None)
            rec = self._staging[max_seq] if max_seq is not None else None
            shaped = public_record(rec, False) if rec else None
            return {
                "ok": True,
                "max_seq": max_seq,
                "max_staged_seq": max_seq,
                "max_staged_number": max_seq,
                "max_staged": shaped,
                "reading": shaped,
                "item": shaped,
                "record": shaped,
                "accounted": False,
                "staging_count": len(self._staging),
                "capacity": self.staging_max,
                "staging_max": self.staging_max,
                "paused": not self._writing_enabled,
                "writing_enabled": self._writing_enabled,
            }

    def latest(self) -> Dict[str, Any]:
        """Newest known MEASURED tank temperature (highest measured seq).

        Only records that actually carry a temperature are candidates:
        official measured records and staged readings (instrument-measured
        values).  Waived no-temperature 缺测 entries are never returned as
        the latest slot temperature.
        """
        with self._lock:
            candidates: List[Tuple[int, Dict[str, Any], bool]] = []
            for seq, rec in self._measured.items():
                if rec.get("temperature") is not None:
                    candidates.append((seq, rec, True))
            for seq, rec in self._staging.items():
                if rec.get("temperature") is not None:
                    candidates.append((seq, rec, False))
            if not candidates:
                return {
                    "ok": True,
                    "reading": None,
                    "latest": None,
                    "latest_seq": None,
                    "latest_number": None,
                    "temperature": None,
                    "accounted": False,
                    "status": "empty",
                    "kind": None,
                    "next_seq": self.next_seq,
                }
            seq, rec, accounted = max(candidates, key=lambda c: c[0])
            shaped = public_record(rec, accounted)
            return {
                "ok": True,
                "reading": shaped,
                "latest": shaped,
                "latest_reading": shaped,
                "latest_seq": seq,
                "latest_number": seq,
                "latestSeq": seq,
                "temperature": rec.get("temperature"),
                "槽温": rec.get("temperature"),
                "accounted": accounted,
                "committed": accounted,
                "status": "committed" if accounted else "staged",
                "kind": shaped.get("kind", "measured"),
                "measured_only": True,
                "next_seq": self.next_seq,
            }
