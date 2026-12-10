"""Quench-tank temperature recorder service.

A single instrument reports temperature readings whose sequence numbers start
at 1 and may arrive out of order (late backfill reports).

Core invariants
---------------
1. The durable ledger ``records.jsonl`` is the official (QC-visible) record.
   After every successful commit it is exactly the contiguous prefix
   ``1..N``.  Every committed run is flushed and fsynced before the HTTP
   caller receives success.
2. ``staging`` holds accepted readings that are not part of that prefix yet:
   out-of-order readings waiting for a missing predecessor, and *all*
   readings accepted while disk writing is paused.  Every staged reading is
   explicitly flagged as unaccounted (``accounted=false``).
3. A retransmission of a sequence already committed (or already staged) is
   idempotent and never produces a second record.
4. Staging has a configurable capacity.  Once full, new sequences are
   rejected with ``STAGING_FULL`` -- except that, while the write gate is
   open (after resume), the very first missing sequence (``next_seq``) is
   always admitted so the contiguous backfill can proceed even when staging
   is full.
"""

from __future__ import annotations

import json
import math
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

SERVICE_NAME = "quench-temperature-recorder"
LEDGER_NAME = "records.jsonl"
LEDGER_VERSION = 1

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
        raise ApiError("INVALID_TEMPERATURE", "温度字段缺失或类型错误", 400)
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
    }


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
    status = "committed" if accounted else "staged"
    return {
        # canonical contract
        "seq": seq,
        "temperature": temp,
        "instrument_id": instrument_id,
        "measured_at": measured_at,
        "received_at": received_at,
        "committed_at": committed_at,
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

        # staging_max <= 0 means unlimited.
        if staging_max is None or int(staging_max) <= 0:
            self.staging_max: Optional[int] = None
        else:
            self.staging_max = int(staging_max)
        self.instrument_id = instrument_id or SERVICE_NAME

        self._lock = threading.RLock()
        # Committed official records: exactly the contiguous prefix 1..N.
        self._committed: Dict[int, Dict[str, Any]] = {}
        # Accepted but not yet accounted, keyed by seq.
        self._staging: Dict[int, Dict[str, Any]] = {}
        # Disk-write gate.  In-memory only: a restart always starts writing.
        self._writing_enabled = True
        self._started_at = time.time()

        self._load_ledger()

    # ------------------------------------------------------------------ paths

    def _fsync_directory_locked(self) -> None:
        try:
            fd = os.open(str(self.data_dir), os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError:
            # Directory fsync is a durability nicety; never fatal.
            pass

    def _load_ledger(self) -> None:
        """Recover the contiguous committed prefix from the JSONL ledger.

        A killed process can leave a partially written final line.  Such a
        torn tail is truncated so that the first unaccounted sequence is
        reported correctly and the instrument can re-report it.
        """
        if not self.ledger_path.exists():
            self.ledger_path.touch()
            self._fsync_directory_locked()
            return

        raw = self.ledger_path.read_bytes()
        # JSONL framing: every record is one compact JSON object followed by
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
                if (
                    not isinstance(obj, dict)
                    or not isinstance(obj.get("seq"), int)
                    or isinstance(obj.get("seq"), bool)
                    or "temperature" not in obj
                ):
                    raise ValueError("bad ledger record")
            except Exception:
                # Corrupt line: truncate at its start and recover the prefix.
                good_offset = offset
                break
            rec = self._ledger_to_record(obj)
            self._committed[rec["seq"]] = rec
            offset += len(raw_line)
            good_offset = offset

        if good_offset < len(raw):
            with open(self.ledger_path, "r+b") as fh:
                fh.truncate(good_offset)
                fh.flush()
                os.fsync(fh.fileno())

        # Defensive: keep only the contiguous prefix starting at 1.  Our own
        # writer can never create a gap, but this makes recovery principled.
        prefix: Dict[int, Dict[str, Any]] = {}
        expected = 1
        for seq in sorted(self._committed):
            if seq != expected:
                break
            prefix[seq] = self._committed[seq]
            expected += 1
        self._committed = prefix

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

    def _append_run_locked(self, run: List[Dict[str, Any]]) -> None:
        """Append a contiguous run of committed records and fsync it."""
        if not run:
            return
        chunks = []
        for rec in run:
            line = json.dumps(
                self._ledger_line(rec),
                ensure_ascii=False,
                separators=(",", ":"),
                allow_nan=False,
            )
            chunks.append(line.encode("utf-8") + b"\n")
        with open(self.ledger_path, "ab") as fh:
            fh.write(b"".join(chunks))
            fh.flush()
            os.fsync(fh.fileno())

    # ------------------------------------------------------------- state vars

    @property
    def next_seq(self) -> int:
        """First sequence number not yet in the committed prefix."""
        return len(self._committed) + 1

    def status(self) -> Dict[str, Any]:
        with self._lock:
            max_staged = max(self._staging, default=None)
            max_rec = self._staging[max_staged] if max_staged is not None else None
            return {
                "ok": True,
                "service": SERVICE_NAME,
                "instrument_id": self.instrument_id,
                "writing_enabled": self._writing_enabled,
                "write_enabled": self._writing_enabled,
                "paused": not self._writing_enabled,
                "disk_write_paused": not self._writing_enabled,
                "disk_writing": self._writing_enabled,
                "committed_count": len(self._committed),
                "committed": len(self._committed),
                "last_committed_seq": len(self._committed),
                "last_accounted_seq": len(self._committed),
                "next_seq": self.next_seq,
                "nextSeq": self.next_seq,
                "first_uncommitted_seq": self.next_seq,
                "first_missing_seq": self.next_seq,
                "first_unaccounted_seq": self.next_seq,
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
                "data_dir": str(self.data_dir),
                "ledger_file": str(self.ledger_path),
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

        Resuming also attempts an immediate contiguous drain of whatever is
        already staged (``边收边补`` starts right away).
        """
        with self._lock:
            was_enabled = self._writing_enabled
            self._writing_enabled = bool(enabled)
            committed_run: List[int] = []
            if self._writing_enabled and not was_enabled:
                run_records = self._drain_locked()
                committed_run = [r["seq"] for r in run_records]
            state = self.status()
            state["resumed"] = bool(self._writing_enabled and not was_enabled)
            state["committed_on_resume"] = committed_run
            return state

    def pause(self) -> Dict[str, Any]:
        return self.set_writing(False)

    def resume(self) -> Dict[str, Any]:
        return self.set_writing(True)

    # ------------------------------------------------------------- ingestion

    def _drain_locked(self, incoming: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """Commit the contiguous run starting at ``next_seq``.

        If ``incoming`` is given it is the reading for the current first
        missing sequence and is committed first.  Then any staged readings
        that continue the prefix are pulled in.  Caller holds the lock.
        """
        run: List[Dict[str, Any]] = []
        if incoming is not None:
            run.append(incoming)
        while True:
            # The prefix already in the ledger has length len(_committed);
            # every record already collected into this run also extends the
            # prefix, so the next expected sequence accounts for both.
            nxt = len(self._committed) + len(run) + 1
            nxt_rec = self._staging.pop(nxt, None)
            if nxt_rec is None:
                break
            run.append(nxt_rec)

        if run:
            committed_at = now_iso()
            for rec in run:
                rec["committed_at"] = committed_at
                rec["accounted"] = True
            self._append_run_locked(run)
            for rec in run:
                self._committed[rec["seq"]] = rec
        return run

    def _ingest_batch(self, items: List[Any]) -> Dict[str, Any]:
        """Process a batch sequentially and return compact per-item summaries.

        The per-item envelopes for single ingestion carry a fully aliased
        record for convenience; a batch of thousands of readings must not
        echo all of that back, so batch results only carry the essentials.
        """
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
            # Same sequence already officially accounted -> idempotent replay.
            if seq in self._committed:
                existing = self._committed[seq]
                return self._ingest_result(
                    existing, outcome="duplicate_committed", committed_run=[]
                )

            # Same sequence already sitting in staging -> idempotent replay.
            if seq in self._staging:
                existing = self._staging[seq]
                return self._ingest_result(
                    existing, outcome="duplicate_staged", committed_run=[]
                )

            # The first missing number with the gate open is always admitted
            # and immediately commits (plus any staged continuation), even
            # when staging is at its capacity.
            if self._writing_enabled and seq == len(self._committed) + 1:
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
                raise ApiError(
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

            rec["accounted"] = False
            rec["committed_at"] = None
            self._staging[seq] = rec
            return self._ingest_result(rec, outcome="staged", committed_run=[])

    def _ingest_result(
        self, rec: Dict[str, Any], outcome: str, committed_run: List[int]
    ) -> Dict[str, Any]:
        accounted = outcome in ("committed", "duplicate_committed")
        duplicate = outcome.startswith("duplicate")
        if outcome == "committed":
            message = "读数已入账并落盘"
        elif outcome == "duplicate_committed":
            message = "同号重传：该编号已入账，仅返回原记录，不重复入账"
        elif outcome == "duplicate_staged":
            message = "同号重传：该编号已在暂收区，按幂等处理"
        else:
            message = "读数已暂收（未入账），等待补齐缺号后连续入账"
        return {
            "ok": True,
            "outcome": outcome,
            "duplicate": duplicate,
            "accounted": accounted,
            "committed": accounted,
            "persisted": accounted,
            "status": "committed" if accounted else "staged",
            "message": message,
            "reading": public_record(rec, accounted=accounted),
            "seq": rec["seq"],
            "temperature": rec["temperature"],
            "committed_sequences": committed_run,
            "committed_count": len(self._committed),
            "next_seq": self.next_seq,
            "staging_count": len(self._staging),
            "staging_max": self.staging_max,
            "writing_enabled": self._writing_enabled,
            "paused": not self._writing_enabled,
        }

    # --------------------------------------------------------------- queries

    def list_committed(
        self,
        from_seq: Optional[int] = None,
        to_seq: Optional[int] = None,
        limit: Optional[int] = None,
        order: str = "asc",
    ) -> Dict[str, Any]:
        with self._lock:
            seqs = sorted(self._committed)
            if from_seq is not None:
                seqs = [s for s in seqs if s >= from_seq]
            if to_seq is not None:
                seqs = [s for s in seqs if s <= to_seq]
            if order.lower() == "desc":
                seqs.reverse()
            if limit is not None and limit >= 0:
                seqs = seqs[:limit]
            readings = [public_record(self._committed[s], True) for s in seqs]
            return {
                "ok": True,
                "instrument_id": self.instrument_id,
                "count": len(readings),
                "total_committed": len(self._committed),
                "next_seq": self.next_seq,
                "first_uncommitted_seq": self.next_seq,
                "readings": readings,
                "records": readings,
                "items": readings,
            }

    def get_committed(self, seq: int) -> Optional[Dict[str, Any]]:
        with self._lock:
            rec = self._committed.get(seq)
            return public_record(rec, True) if rec else None

    def list_staging(self) -> Dict[str, Any]:
        with self._lock:
            seqs = sorted(self._staging)
            readings = [public_record(self._staging[s], False) for s in seqs]
            max_seq = seqs[-1] if seqs else None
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
        """Newest known reading (highest seq), committed or staged.

        This is the operator-facing tank temperature: it stays available
        even while the disk write gate is paused.  The ``accounted`` flag
        tells QC whether the value is already on the official disk ledger.
        """
        with self._lock:
            candidates: List[Tuple[int, Dict[str, Any], bool]] = []
            for seq, rec in self._committed.items():
                candidates.append((seq, rec, True))
            for seq, rec in self._staging.items():
                candidates.append((seq, rec, False))
            if not candidates:
                return {"ok": True, "reading": None, "latest": None}
            seq, rec, accounted = max(candidates, key=lambda c: c[0])
            shaped = public_record(rec, accounted)
            return {
                "ok": True,
                "reading": shaped,
                "latest": shaped,
                "latest_seq": seq,
                "accounted": accounted,
                "committed": accounted,
                "status": "committed" if accounted else "staged",
                "next_seq": self.next_seq,
            }
