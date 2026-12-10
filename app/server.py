"""HTTP API for the quench-tank temperature recorder.

Pure Python 3.11 standard library (no third-party dependencies).

Canonical endpoints (see README.md for the full contract):

* ``GET  /healthz``                  - liveness probe
* ``GET  /api/status``               - gate state, contiguous prefix, next seq
* ``GET  /api/config`` / ``PUT``     - read / change staging capacity
* ``POST /api/readings``             - ingest one reading or a batch
* ``GET  /api/readings``             - official contiguous ledger (QC view)
* ``GET  /api/readings/<seq>``       - one official record
* ``GET  /api/readings/latest``      - newest known temperature (operator view)
* ``GET  /api/staging``              - all unaccounted staged readings
* ``GET  /api/staging/max``          - highest-numbered staged reading
* ``GET  /api/staging/<seq>``        - one staged reading
* ``POST /api/write/pause``          - pause disk writing
* ``POST /api/write/resume``         - resume disk writing + immediate drain
* ``POST /api/write``                - set gate via {"paused": true/false}
* ``POST /api/waive``                - write off a consecutive missing gap as
                                       no-temperature 缺测 + adjacent staging
* ``POST /api/snapshots``            - freeze the current official ledger
* ``GET  /api/snapshots``            - list frozen snapshots
* ``GET  /api/snapshots/<id>``       - frozen ledger view, range queries

Many path aliases are accepted (``/readings``, ``/records``, ``/pending``,
``/api/pause`` ...) so the service is tolerant of different client contracts.
"""

from __future__ import annotations

import json
import os
import re
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Optional, Tuple

from .recorder import (
    SERVICE_NAME,
    ApiError,
    Recorder,
    PAUSED_KEYS,
    ENABLED_KEYS,
    CAP_KEYS,
    WAIVE_START_KEYS,
    WAIVE_END_KEYS,
    WAIVE_RANGE_KEYS,
    NOTE_KEYS,
    SNAPSHOT_ID_KEYS,
)

HOST_DEFAULT = "0.0.0.0"
PORTS_DEFAULT = "8080,8000"

# Path aliases -------------------------------------------------------------

HEALTH_PATHS = {"/healthz", "/health", "/api/health", "/api/healthz", "/ping"}
INDEX_PATHS = {"/", "/api", "/api/", "/index", "/api/index"}

STATUS_PATHS = {
    "/api/status", "/api/state", "/api/overview", "/api/info",
    "/status", "/state", "/api/system/status",
}
CONFIG_PATHS = {"/api/config", "/api/configuration", "/config", "/api/settings"}
NEXT_PATHS = {
    "/api/next-seq", "/api/next_seq", "/api/next", "/api/next-number",
    "/api/first-uncommitted", "/api/first-missing",
    "/api/first-unaccounted", "/next-seq", "/next",
}

READINGS_LIST_PATHS = {
    "/api/readings", "/readings",
    "/api/reading", "/reading",
    "/api/records", "/records",
    "/api/ledger", "/ledger",
    "/api/official-records", "/api/formal-records",
    "/api/measurements", "/measurements",
    "/api/temperatures", "/temperatures",
    "/api/temperature", "/temperature",
}
READINGS_LATEST_PATHS = {
    "/api/readings/latest", "/readings/latest",
    "/api/records/latest", "/records/latest",
    "/api/measurements/latest",
    "/api/latest", "/latest",
    "/api/latest-reading", "/latest-reading",
    "/api/current", "/current",
    "/api/temperature/latest", "/api/current-temperature",
}
STAGING_LIST_PATHS = {
    "/api/staging", "/staging",
    "/api/staged", "/staged",
    "/api/pending", "/pending",
    "/api/holding", "/holding",
    "/api/temp-buffer", "/temp-buffer",
    "/api/unaccounted", "/unaccounted",
}
STAGING_MAX_PATHS = {
    "/api/staging/max", "/staging/max",
    "/api/staged/max", "/staged/max",
    "/api/pending/max", "/pending/max",
    "/api/staging-max", "/staging-max",
    "/api/max-staged", "/max-staged",
    "/api/max-staged-reading",
}

INGEST_PATHS = READINGS_LIST_PATHS | {
    "/api/ingest", "/ingest",
    "/api/report", "/report",
    "/api/reports", "/reports",
    "/api/readings/batch", "/readings/batch",
    "/api/batch", "/batch",
}

PAUSE_PATHS = {
    "/api/write/pause", "/write/pause",
    "/api/writing/pause", "/writing/pause",
    "/api/disk/pause", "/disk/pause",
    "/api/recorder/pause", "/recorder/pause",
    "/api/control/pause", "/control/pause",
    "/api/pause", "/pause",
    "/api/stop-write", "/stop-write",
    "/api/write/stop", "/write/stop",
}
RESUME_PATHS = {
    "/api/write/resume", "/write/resume",
    "/api/writing/resume", "/writing/resume",
    "/api/disk/resume", "/disk/resume",
    "/api/recorder/resume", "/recorder/resume",
    "/api/control/resume", "/control/resume",
    "/api/resume", "/resume",
    "/api/start-write", "/start-write",
    "/api/write/start", "/write/start",
}
GATE_STATE_PATHS = {
    "/api/write", "/write",
    "/api/writing", "/writing",
    "/api/disk", "/disk",
    "/api/control", "/control",
    "/api/control/write", "/control/write",
    "/api/write/state", "/write/state",
    "/api/writing/state", "/writing/state",
}

WAIVE_PATHS = {
    "/api/waive", "/waive",
    "/api/waives", "/waives",
    "/api/write-off", "/write-off",
    "/api/writeoff", "/writeoff",
    "/api/missing/waive", "/missing/waive",
    "/api/缺测", "/api/核销", "/api/缺口核销",
}
MISSING_LIST_PATHS = {
    "/api/missing", "/missing",
    "/api/missing-ranges", "/missing-ranges",
    "/api/missing_items", "/missing-items",
    "/api/waive-ranges", "/waive-ranges",
    "/api/waives/list", "/waives/list",
    "/api/缺测项", "/api/缺号",
}
SNAPSHOTS_PATHS = {
    "/api/snapshots", "/snapshots",
    "/api/snapshot", "/snapshot",
    "/api/versions", "/versions",
    "/api/final-accounts", "/final-accounts",
    "/api/定版", "/api/快照",
}

RECORD_DETAIL_RE = re.compile(r"^/(?:api/)?(?:readings|records|ledger)/(\d+)$")
STAGED_DETAIL_RE = re.compile(
    r"^/(?:api/)?(?:staging|staged|pending|holding|unaccounted)/(\d+)$"
)
SNAPSHOT_DETAIL_RE = re.compile(r"^/(?:api/)?snapshots?/([^/]+)$")


def _parse_int_query(value: Optional[str], name: str) -> Optional[int]:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except ValueError:
        raise ApiError("INVALID_QUERY", f"查询参数 {name} 必须是整数", 400)


def _parse_range_query(q: Any) -> Dict[str, Any]:
    """Parse the common from/to + pagination + kind query parameters."""
    def qval(*names: str) -> Optional[str]:
        for name in names:
            vals = q.get(name)
            if vals:
                return vals[0]
        return None

    frm = _parse_int_query(
        qval("from", "start", "after", "from_seq", "start_seq", "fromNumber", "起"),
        "from",
    )
    to = _parse_int_query(
        qval("to", "end", "until", "before", "to_seq", "end_seq", "toNumber", "止"),
        "to",
    )
    limit_raw = qval("limit", "page_size", "pageSize")
    limit = _parse_int_query(limit_raw, "limit") if limit_raw else None
    if limit is not None and limit < 0:
        raise ApiError("INVALID_QUERY", "limit 不能为负数", 400)
    order = (qval("order", "sort") or "asc").strip().lower()
    if order not in ("asc", "desc"):
        raise ApiError("INVALID_QUERY", "order 只能是 asc 或 desc", 400)
    kind = (qval("type", "kind", "category", "mode") or "").strip().lower()
    status = (qval("status", "state") or "").strip().lower()
    missing_limit_raw = qval("missing_limit", "missing-limit", "missingItemsLimit")
    missing_limit = (
        _parse_int_query(missing_limit_raw, "missing_limit")
        if missing_limit_raw else None
    )
    return {
        "from": frm,
        "to": to,
        "limit": limit,
        "order": order,
        "kind": kind,
        "status": status,
        "missing_limit": missing_limit,
    }


def _kind_from_query(parsed: Dict[str, Any]) -> str:
    kind = parsed["kind"]
    if kind:
        return kind
    status = parsed["status"]
    if status in (
        "missing", "waived", "waive", "writeoff", "write-off", "write_off",
        "缺测", "缺号", "核销", "无温度", "未实测",
    ):
        return "missing"
    if status in ("measured", "actual", "实测", "正常"):
        return "measured"
    return "all"


def normalize_path(path: str) -> str:
    """Normalise version-prefixed aliases onto the canonical /api/... tree."""
    if path in ("/api/v1", "/v1", "/api/v2", "/v2"):
        return "/api"
    for prefix, target in (("/api/v1/", "/api/"), ("/v1/", "/api/"),
                           ("/api/v2/", "/api/"), ("/v2/", "/api/")):
        if path.startswith(prefix):
            return target + path[len(prefix):]
    return path


class RecorderHandler(BaseHTTPRequestHandler):
    recorder: Recorder  # injected by main()

    server_version = "QuenchRecorder/1.0"
    protocol_version = "HTTP/1.1"

    # quieter, single-line access logs
    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A003
        sys.stderr.write(
            f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {self.address_string()} "
            f"{fmt % args}\n"
        )

    # ------------------------------------------------------------ response IO

    def _send_json(
        self,
        status: int,
        body: Dict[str, Any],
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> None:
        data = json.dumps(
            body, ensure_ascii=False, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        if extra_headers:
            for key, value in extra_headers.items():
                self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def _send_error(self, err: ApiError) -> None:
        body: Dict[str, Any] = {
            "ok": False,
            "error": {
                "code": err.code,
                "message": err.message,
                **(err.extra or {}),
            },
            "code": err.code,
            "message": err.message,
        }
        body.update(err.extra or {})
        headers = {}
        if err.code == "STAGING_FULL":
            headers["Retry-After"] = "0"
        self._send_json(err.http_status, body, headers)

    def _read_json_body(self) -> Any:
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length > 0 else b""
        if not raw:
            return {}
        ctype = (self.headers.get("Content-Type") or "").lower()
        if "application/json" in ctype or raw[:1] in (b"{", b"["):
            try:
                return json.loads(
                    raw.decode("utf-8"),
                    parse_constant=lambda c: (_ for _ in ()).throw(
                        ApiError("BAD_JSON", f"非法的 JSON 常量: {c}", 400)
                    ),
                )
            except ApiError:
                raise
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ApiError("BAD_JSON", f"请求体不是合法 JSON: {exc}", 400)
        if "application/x-www-form-urlencoded" in ctype:
            parsed = urllib.parse.parse_qs(raw.decode("utf-8", "replace"))
            return {k: v[0] if len(v) == 1 else v for k, v in parsed.items()}
        # Fall back to lenient JSON attempt.
        try:
            return json.loads(raw.decode("utf-8"))
        except Exception:
            raise ApiError("BAD_REQUEST", "无法解析请求体，请使用 JSON", 400)

    # ----------------------------------------------------------------- GET

    def do_HEAD(self) -> None:  # noqa: N802
        self._route_get(head=True)

    def do_GET(self) -> None:  # noqa: N802
        self._route_get(head=False)

    def _route_get(self, head: bool) -> None:
        try:
            parsed = urllib.parse.urlsplit(self.path)
            path = normalize_path(
                urllib.parse.unquote(parsed.path.rstrip("/")) or "/"
            )
            query = urllib.parse.parse_qs(parsed.query)

            def q(name: str) -> Optional[str]:
                vals = query.get(name)
                return vals[0] if vals else None

            rec = self.recorder

            if path in INDEX_PATHS:
                self._send_json(200, self._index_body())
                return
            if path in HEALTH_PATHS:
                st = rec.status()
                self._send_json(200, {
                    "ok": True,
                    "status": "ok",
                    "service": SERVICE_NAME,
                    "time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    "writing_enabled": st["writing_enabled"],
                    "committed_count": st["committed_count"],
                    "next_seq": st["next_seq"],
                })
                return
            if path in STATUS_PATHS:
                self._send_json(200, rec.status())
                return
            if path in CONFIG_PATHS:
                self._send_json(200, rec.config())
                return
            if path in NEXT_PATHS:
                st = rec.status()
                self._send_json(200, {
                    "ok": True,
                    "next_seq": st["next_seq"],
                    "nextSeq": st["next_seq"],
                    "first_uncommitted_seq": st["next_seq"],
                    "first_missing_seq": st["next_seq"],
                    "first_unaccounted_seq": st["next_seq"],
                    "committed_count": st["committed_count"],
                    "paused": st["paused"],
                    "writing_enabled": st["writing_enabled"],
                })
                return
            if path in READINGS_LATEST_PATHS:
                self._send_json(200, rec.latest())
                return
            if path in STAGING_MAX_PATHS:
                self._send_json(200, rec.max_staged())
                return
            if path in STAGING_LIST_PATHS:
                frm = _parse_int_query(q("from") or q("start") or q("after"), "from")
                to = _parse_int_query(q("to") or q("until") or q("before"), "to")
                # Staging list does not paginate by seq range in the canonical
                # contract, but accept the filters harmlessly.
                body = rec.list_staging()
                if frm is not None or to is not None:
                    body["readings"] = [
                        r for r in body["readings"]
                        if (frm is None or r["seq"] >= frm)
                        and (to is None or r["seq"] <= to)
                    ]
                    body["records"] = body["readings"]
                    body["count"] = len(body["readings"])
                self._send_json(200, body)
                return
            if path in READINGS_LIST_PATHS:
                status_filter = (q("status") or q("state") or "").strip().lower()
                accounted_param = (q("accounted") or q("committed") or "").strip().lower()
                staged_wanted = status_filter in (
                    "staged", "pending", "unaccounted", "temp", "暂收", "未入账"
                ) or accounted_param in ("false", "0", "no")
                if staged_wanted:
                    self._send_json(200, rec.list_staging())
                    return
                pq = _parse_range_query(query)
                kind = _kind_from_query(pq)
                self._send_json(
                    200,
                    rec.query_ledger(
                        pq["from"], pq["to"], pq["limit"],
                        pq["order"], kind, pq["missing_limit"],
                    ),
                )
                return

            if path in MISSING_LIST_PATHS:
                pq = _parse_range_query(query)
                self._send_json(
                    200,
                    rec.list_missing(
                        pq["from"], pq["to"], pq["missing_limit"], pq["order"]
                    ),
                )
                return

            if path in SNAPSHOTS_PATHS:
                self._send_json(200, rec.list_snapshots())
                return

            m = RECORD_DETAIL_RE.match(path)
            if m:
                seq = int(m.group(1))
                record = rec.get_committed(seq)
                if record is None:
                    raise ApiError(
                        "RECORD_NOT_FOUND",
                        f"编号 {seq} 尚未正式入账（当前首个未入账号为 {rec.next_seq}）",
                        404,
                        extra={"seq": seq, "next_seq": rec.next_seq},
                    )
                self._send_json(200, {"ok": True, "reading": record, "record": record})
                return

            m = SNAPSHOT_DETAIL_RE.match(path)
            if m:
                sid = m.group(1)
                pq = _parse_range_query(query)
                kind = _kind_from_query(pq)
                body = rec.query_snapshot(
                    sid, pq["from"], pq["to"], pq["limit"],
                    pq["order"], kind, pq["missing_limit"],
                )
                if body is None:
                    raise ApiError(
                        "SNAPSHOT_NOT_FOUND",
                        f"快照 {sid!r} 不存在",
                        404,
                        extra={"snapshot_id": sid, "available": [
                            s["id"] for s in rec.list_snapshots()["snapshots"]
                        ]},
                    )
                self._send_json(200, body)
                return

            m = STAGED_DETAIL_RE.match(path)
            if m:
                seq = int(m.group(1))
                record = rec.get_staged(seq)
                if record is None:
                    committed = rec.get_committed(seq)
                    if committed is not None:
                        self._send_json(200, {
                            "ok": True,
                            "reading": committed,
                            "record": committed,
                            "accounted": True,
                        })
                    else:
                        raise ApiError(
                            "STAGED_NOT_FOUND",
                            f"暂收区中没有编号 {seq} 的读数",
                            404,
                            extra={"seq": seq},
                        )
                else:
                    self._send_json(200, {"ok": True, "reading": record, "record": record})
                return

            self._send_json(404, {
                "ok": False,
                "code": "NOT_FOUND",
                "message": f"未知路径: {self.path}",
                "help": "GET /api 查看接口索引",
            })
        except ApiError as err:
            self._send_error(err)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as exc:  # pragma: no cover - defensive
            sys.stderr.write(f"[error] GET {self.path}: {exc!r}\n")
            self._send_json(500, {"ok": False, "code": "INTERNAL", "message": str(exc)})

    # ---------------------------------------------------------------- POST/PUT

    def do_POST(self) -> None:  # noqa: N802
        self._route_write()

    def do_PUT(self) -> None:  # noqa: N802
        self._route_write()

    def do_PATCH(self) -> None:  # noqa: N802
        self._route_write()

    def do_DELETE(self) -> None:  # noqa: N802
        self._send_json(405, {
            "ok": False,
            "code": "METHOD_NOT_ALLOWED",
            "message": "该服务不提供删除接口：正式记录只追加、不可变",
        }, {"Allow": "GET, POST, PUT"})

    def _route_write(self) -> None:
        try:
            parsed = urllib.parse.urlsplit(self.path)
            path = normalize_path(
                urllib.parse.unquote(parsed.path.rstrip("/")) or "/"
            )
            rec = self.recorder
            body = self._read_json_body()

            if path in INGEST_PATHS:
                result = rec.ingest(body)
                # Capacity rejection is raised inside ingest and mapped below.
                self._send_json(200, result)
                return

            if path in PAUSE_PATHS:
                state = rec.pause()
                self._send_json(200, {
                    "ok": True,
                    "action": "pause",
                    "message": "已暂停写盘：新读数进入暂收区并标记为未入账",
                    **state,
                })
                return

            if path in RESUME_PATHS:
                state = rec.resume()
                self._send_json(200, {
                    "ok": True,
                    "action": "resume",
                    "message": "已恢复写盘：边收边补，连续编号将立即入账",
                    **state,
                })
                return

            if path in GATE_STATE_PATHS:
                enabled = self._extract_gate_state(body)
                state = rec.set_writing(enabled)
                self._send_json(200, {
                    "ok": True,
                    "action": "resume" if enabled else "pause",
                    "message": "写盘已恢复" if enabled else "写盘已暂停",
                    **state,
                })
                return

            if path in CONFIG_PATHS:
                cap = self._extract_capacity(body)
                if cap is None:
                    self._send_json(200, rec.config())
                else:
                    self._send_json(200, {
                        "ok": True,
                        "action": "config",
                        "message": f"暂收上限已设置为 {cap if cap > 0 else '不限'}",
                        **rec.set_staging_max(cap),
                    })
                return

            if path in WAIVE_PATHS:
                start, end, note = self._extract_waive_range(body)
                result = rec.waive(start, end, note=note)
                self._send_json(200, result)
                return

            if path in SNAPSHOTS_PATHS:
                client_id, note = self._extract_snapshot_request(body)
                result = rec.create_snapshot(note=note, client_id=client_id)
                self._send_json(200, result)
                return

            # Some clients POST control commands to the ingest endpoint with
            # a {"action": "pause"/"resume"} body.
            if isinstance(body, dict) and str(body.get("action", "")).lower() in (
                "pause", "resume", "paused", "resumed"
            ):
                action = str(body["action"]).lower()
                if action in ("pause", "paused"):
                    state = rec.pause()
                else:
                    state = rec.resume()
                self._send_json(200, {"ok": True, "action": action, **state})
                return

            self._send_json(404, {
                "ok": False,
                "code": "NOT_FOUND",
                "message": f"未知路径: {self.path}",
                "help": "POST /api/readings 上报读数；POST /api/write/pause|resume 控制写盘",
            })
        except ApiError as err:
            self._send_error(err)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as exc:  # pragma: no cover - defensive
            sys.stderr.write(f"[error] {self.command} {self.path}: {exc!r}\n")
            try:
                self._send_json(500, {"ok": False, "code": "INTERNAL", "message": str(exc)})
            except Exception:
                pass

    @staticmethod
    def _extract_gate_state(body: Any) -> bool:
        if not isinstance(body, dict):
            raise ApiError("BAD_REQUEST", "控制请求体必须是 JSON 对象", 400)
        for key in PAUSED_KEYS:
            if key in body and body[key] is not None:
                value = body[key]
                if isinstance(value, bool):
                    return not value  # paused=true -> writing disabled
                if isinstance(value, str):
                    if value.strip().lower() in ("true", "1", "yes", "暂停", "停写"):
                        return False
                    if value.strip().lower() in ("false", "0", "no", "恢复", "继续"):
                        return True
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    return not bool(value)
        for key in ENABLED_KEYS:
            if key in body and body[key] is not None:
                value = body[key]
                if isinstance(value, bool):
                    return value
                if isinstance(value, str):
                    low = value.strip().lower()
                    if low in ("true", "1", "yes", "resume", "resumed", "恢复", "继续", "写"):
                        return True
                    if low in ("false", "0", "no", "pause", "paused", "暂停", "停写"):
                        return False
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    return bool(value)
        raise ApiError(
            "BAD_REQUEST",
            "无法识别写盘状态：请发送 {\"paused\": true/false} 或 {\"writing_enabled\": true/false}",
            400,
        )

    @staticmethod
    def _extract_capacity(body: Any) -> Optional[int]:
        if not isinstance(body, dict):
            return None
        for key in CAP_KEYS:
            if key in body and body[key] is not None:
                return body[key]
        return None

    @staticmethod
    def _pick_keys(body: Dict[str, Any], keys: Tuple[str, ...]) -> Tuple[bool, Any]:
        for key in keys:
            if key in body and body[key] is not None:
                return True, body[key]
        return False, None

    @classmethod
    def _extract_waive_range(cls, body: Any) -> Tuple[Any, Any, Optional[str]]:
        """Extract (start, end, note) from a /api/waive request body.

        Accepts canonical ``{"start":51,"end":500050}`` plus the full set of
        from/to and Chinese 起止编号 aliases, and nested range objects.
        """
        if not isinstance(body, dict):
            raise ApiError(
                "BAD_REQUEST",
                "/api/waive 请求体必须是 JSON 对象，包含起止编号，例如 "
                '{"start": 51, "end": 500050}',
                400,
            )

        start_present, start = cls._pick_keys(body, WAIVE_START_KEYS)
        end_present, end = cls._pick_keys(body, WAIVE_END_KEYS)

        if not start_present or not end_present:
            # Nested forms: {"range": [s, e]} / {"interval": {"start":..,"end":..}}
            for key in WAIVE_RANGE_KEYS:
                container = body.get(key)
                if isinstance(container, (list, tuple)) and len(container) >= 2:
                    if not start_present:
                        start = container[0]
                        start_present = True
                    if not end_present:
                        end = container[1]
                        end_present = True
                    break
                if isinstance(container, dict):
                    if not start_present:
                        ok, val = cls._pick_keys(container, WAIVE_START_KEYS)
                        if ok:
                            start, start_present = val, True
                    if not end_present:
                        ok, val = cls._pick_keys(container, WAIVE_END_KEYS)
                        if ok:
                            end, end_present = val, True
                    if start_present and end_present:
                        break

        if not start_present or not end_present:
            raise ApiError(
                "MISSING_RANGE",
                "缺少起止编号：请提供 {\"start\": 首个未入账号, \"end\": 结束编号}"
                "（亦接受 from/to、start_seq/end_seq、起始编号/结束编号 或 range:[s,e]）",
                400,
                extra={"next_seq": None},
            )

        _, note_raw = cls._pick_keys(body, NOTE_KEYS)
        note = str(note_raw) if note_raw is not None else None
        return start, end, note

    @classmethod
    def _extract_snapshot_request(cls, body: Any) -> Tuple[Optional[Any], Optional[str]]:
        if body is None or body == {}:
            return None, None
        if not isinstance(body, dict):
            raise ApiError("BAD_REQUEST", "快照请求体必须是 JSON 对象（可为空 {}）", 400)
        client_id: Optional[Any] = None
        for key in SNAPSHOT_ID_KEYS:
            value = body.get(key)
            if isinstance(value, (str, int)) and not isinstance(value, bool):
                text = str(value).strip()
                if text and text != "snapshot":
                    client_id = value
                    break
        _, note_raw = cls._pick_keys(body, NOTE_KEYS)
        note = str(note_raw) if note_raw is not None else None
        return client_id, note

    # ---------------------------------------------------------------- index

    def _index_body(self) -> Dict[str, Any]:
        st = self.recorder.status()
        return {
            "ok": True,
            "service": SERVICE_NAME,
            "description": "淬火槽温度记录 API：单仪器、编号从 1 连续入账、乱序暂收补齐、可暂停/恢复写盘、缺号核销(/api/waive)、正式账快照定版(/api/snapshots)、崩溃后按原盘恢复",
            "port_hint": "默认监听 8080（另监听 8000 作为兼容端口）",
            "endpoints": {
                "health": ["GET /healthz"],
                "status": ["GET /api/status", "GET /api/next-seq"],
                "ingest": ["POST /api/readings", "POST /readings"],
                "official_records": ["GET /api/readings?from=&to=", "GET /api/readings/<seq>"],
                "range_breakdown": [
                    "GET /api/readings?from=1&to=500050  (measured_count/missing_count/missing_ranges)"
                ],
                "missing_items": ["GET /api/missing?from=&to="],
                "latest_temperature": ["GET /api/latest", "GET /api/readings/latest"],
                "staging_list": ["GET /api/staging"],
                "staging_max": ["GET /api/staging/max"],
                "pause_writing": ["POST /api/write/pause", "POST /api/pause"],
                "resume_writing": ["POST /api/write/resume", "POST /api/resume"],
                "gate_state": ["POST /api/write", "PUT /api/write"],
                "waive_gap": ["POST /api/waive  {\"start\":N,\"end\":M}"],
                "snapshots": [
                    "POST /api/snapshots",
                    "GET /api/snapshots",
                    "GET /api/snapshots/<id>?from=&to=",
                ],
                "config": ["GET/PUT /api/config"],
            },
            "canonical_reading": {
                "seq": 1,
                "temperature": 820.5,
                "instrument_id": "quench-tank-1",
                "ts": "2026-12-09T10:00:00Z",
            },
            "current": {
                "writing_enabled": st["writing_enabled"],
                "committed_count": st["committed_count"],
                "measured_count": st["measured_count"],
                "missing_count": st["missing_count"],
                "missing_ranges": st["missing_ranges"],
                "snapshot_count": st["snapshot_count"],
                "next_seq": st["next_seq"],
                "staging_count": st["staging_count"],
                "staging_max": st["staging_max"],
                "max_staged_seq": st["max_staged_seq"],
            },
        }


def _parse_ports() -> list[int]:
    raw = os.environ.get("LISTEN_PORTS")
    if not raw:
        raw = os.environ.get("PORT")
    if not raw:
        raw = PORTS_DEFAULT
    ports: list[int] = []
    for part in str(raw).split(","):
        part = part.strip()
        if not part:
            continue
        try:
            port = int(part)
        except ValueError:
            print(f"[warn] 忽略非法端口配置: {part!r}", file=sys.stderr)
            continue
        if 0 <= port <= 65535 and port not in ports:
            ports.append(port)
    return ports or [8080]


def build_server(host: str, port: int, recorder: Recorder) -> ThreadingHTTPServer:
    RecorderHandler.recorder = recorder  # type: ignore[attr-defined]
    httpd = ThreadingHTTPServer((host, port), RecorderHandler)
    httpd.daemon_threads = True
    return httpd


def main(argv: Optional[list[str]] = None) -> int:
    data_dir = os.environ.get("DATA_DIR", "./data")
    instrument_id = os.environ.get("INSTRUMENT_ID", "quench-tank-1")
    cap_raw = os.environ.get("STAGING_MAX", "64")
    try:
        staging_max = int(str(cap_raw).strip())
    except ValueError:
        print(f"[warn] STAGING_MAX={cap_raw!r} 非法，回退为 64", file=sys.stderr)
        staging_max = 64

    host = os.environ.get("HOST", HOST_DEFAULT)
    ports = _parse_ports()

    recorder = Recorder(
        data_dir=data_dir,
        staging_max=staging_max,
        instrument_id=instrument_id,
    )

    servers: list[ThreadingHTTPServer] = []
    for index, port in enumerate(ports):
        try:
            httpd = build_server(host, port, recorder)
        except OSError as exc:
            if index == 0:
                print(
                    f"[fatal] 主端口 {host}:{port} 无法监听: {exc}",
                    file=sys.stderr,
                )
                return 1
            print(f"[warn] 兼容端口 {port} 监听失败，已跳过: {exc}", file=sys.stderr)
            continue
        thread = threading.Thread(
            target=httpd.serve_forever,
            name=f"http-{port}",
            daemon=True,
        )
        thread.start()
        servers.append(httpd)
        print(
            f"[quench-recorder] listening on http://{host}:{port} "
            f"(data_dir={recorder.data_dir}, staging_max={recorder.staging_max}, "
            f"coverage={recorder._coverage_end}, measured={len(recorder._measured)}, "
            f"missing={recorder._missing_count_locked()}, next_seq={recorder.next_seq})",
            flush=True,
        )

    if not servers:
        print("[fatal] 没有可用的监听端口", file=sys.stderr)
        return 1

    print(
        "[quench-recorder] API index: GET / ; health: GET /healthz ; "
        "pause: POST /api/write/pause ; resume: POST /api/write/resume",
        flush=True,
    )

    stop_event = threading.Event()

    def _handle_signal(signum: int, frame: Any) -> None:  # pragma: no cover
        stop_event.set()

    import signal

    try:
        signal.signal(signal.SIGTERM, _handle_signal)
        signal.signal(signal.SIGINT, _handle_signal)
    except (ValueError, OSError):
        # Not the main thread (e.g. embedded); just wait forever.
        pass

    try:
        while not stop_event.wait(timeout=3600):
            pass
    except KeyboardInterrupt:
        pass
    finally:
        for httpd in servers:
            httpd.shutdown()
            httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
