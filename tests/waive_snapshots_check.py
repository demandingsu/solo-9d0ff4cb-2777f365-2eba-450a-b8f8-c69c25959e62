#!/usr/bin/env python3
"""End-to-end acceptance checks for the waive / snapshot / backfill increment.

Runs the real ``python -m app.server`` process against temporary data dirs and
exercises the new task clauses:

  A. /api/waive rules: open-gate success, start mismatch / reversed /
     contains-staged / paused rejections leave state unchanged; compact
     无温度缺测入账 together with the adjacent contiguous staging commit;
     range queries return measured + missing items and exact counts;
     /api/latest only takes measured values; snapshots freeze the official
     account and stay immutable after open-gate backfill; paused backfill is
     staged per capacity and applied on resume; measured retransmission keeps
     the original value.
  B. Torn / truncated waive event recovery + SIGKILL restart with snapshots.
  C. Compatibility with a hand-written v1-only records.jsonl (old ledger).
  D. Scale / resource acceptance: 50 readings -> waive 500,000 missing ->
     8 snapshots -> backfill 100; DATA_DIR <= 8 MiB and server peak RSS
     growth vs idle <= 32 MiB; counts and snapshot immutability hold;
     SIGKILL + original-disk restart recovers everything.

Exit code 0 means all checks passed.  Standard library only.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

REPO_ROOT = Path(__file__).resolve().parent.parent
PY = sys.executable

PASS_COUNT = 0
FAIL_COUNT = 0


def check(condition: bool, label: str, detail: str = "") -> None:
    global PASS_COUNT, FAIL_COUNT
    if condition:
        PASS_COUNT += 1
        print(f"  PASS  {label}")
    else:
        FAIL_COUNT += 1
        print(f"  FAIL  {label}" + (f"\n        detail: {detail}" if detail else ""))


def request(
    method: str,
    base: str,
    path: str,
    body: Any = None,
    timeout: float = 60.0,
) -> Tuple[int, Any]:
    url = f"{base}{path}"
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        try:
            return exc.code, json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            return exc.code, {"_raw": raw}
    except (ConnectionError, urllib.error.URLError, TimeoutError) as exc:
        return 0, {"_connection_error": repr(exc)}


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


def start_server(
    work: Path,
    port: int,
    staging_max: Optional[int] = None,
    log_name: str = "server.log",
    data_subdir: str = "data",
) -> Tuple[subprocess.Popen, Path, Path]:
    """Start the service; DATA_DIR is ``work/data`` (log lives in ``work``)."""
    data_dir = work / data_subdir
    data_dir.mkdir(parents=True, exist_ok=True)
    log_path = work / log_name
    log_fh = log_path.open("wb")
    env = os.environ.copy()
    env.update({
        "HOST": "127.0.0.1",
        "LISTEN_PORTS": str(port),
        "DATA_DIR": str(data_dir),
        "INSTRUMENT_ID": "quench-tank-1",
        "PYTHONUNBUFFERED": "1",
    })
    if staging_max is not None:
        env["STAGING_MAX"] = str(staging_max)
    proc = subprocess.Popen(
        [PY, "-m", "app.server"],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=log_fh,
        stderr=subprocess.STDOUT,
        stdin=subprocess.DEVNULL,
        start_new_session=True,
    )
    base = f"http://127.0.0.1:{port}"
    deadline = time.time() + 25
    while time.time() < deadline:
        if proc.poll() is not None:
            log_fh.close()
            raise RuntimeError(
                f"server exited early; log:\n{log_path.read_text(errors='replace')[-4000:]}"
            )
        code, payload = request("GET", base, "/healthz", timeout=2)
        if code == 200 and payload.get("status") == "ok":
            return proc, data_dir, log_path
        time.sleep(0.2)
    proc.kill()
    log_fh.close()
    raise RuntimeError(
        f"server did not become healthy; log:\n{log_path.read_text(errors='replace')[-4000:]}"
    )


def stop_server(proc: subprocess.Popen) -> None:
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        proc.wait(timeout=8)
    except subprocess.TimeoutExpired:
        kill9_server(proc)


def kill9_server(proc: subprocess.Popen) -> None:
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait()


def proc_rss_kb(pid: int) -> Tuple[int, int]:
    """Return (VmRSS, VmHWM) in KiB from /proc/<pid>/status."""
    rss = hwm = 0
    try:
        text = Path(f"/proc/{pid}/status").read_text()
        for line in text.splitlines():
            if line.startswith("VmRSS:"):
                rss = int(line.split()[1])
            elif line.startswith("VmHWM:"):
                hwm = int(line.split()[1])
    except Exception:
        pass
    return rss, hwm


def temp_work(prefix: str) -> Path:
    return Path(tempfile.mkdtemp(prefix=f"quench-waive-{prefix}-"))


# ------------------------------------------------------------- scenario A

def scenario_functional() -> None:
    print("\n=== 场景 A：waive 拒收规则 / 核销落盘 / 区间查询 / 快照 / 回填 ===")
    work = temp_work("func")
    port = free_port()
    proc, data_dir, _ = start_server(work, port, staging_max=6)
    base = f"http://127.0.0.1:{port}"
    sids: list[str] = []
    try:
        for seq in range(1, 6):
            code, r = request("POST", base, "/api/readings",
                              {"seq": seq, "temperature": 800.0 + seq})
            check(code == 200 and r.get("accounted") is True,
                  f"预置实测 seq={seq} 入账", f"{code} {r}")

        for seq, temp in ((10, 910.0), (11, 911.0), (12, 912.0)):
            code, r = request("POST", base, "/api/readings",
                              {"seq": seq, "temperature": temp})
            check(code == 200 and r.get("outcome") == "staged",
                  f"缺口后的连续超前读数 seq={seq} 卡入暂收", f"{code} {r}")

        # --- rejection: paused -------------------------------------------
        code, r = request("POST", base, "/api/write/pause")
        check(code == 200 and r.get("paused") is True, "暂停写盘")
        code, r = request("POST", base, "/api/waive", {"start": 6, "end": 9})
        check(code >= 400 and r.get("code") == "WAIVE_WRITE_PAUSED",
              "停写时 waive 拒收", f"{code} {r}")
        code, st = request("GET", base, "/api/status")
        check(st.get("next_seq") == 6 and st.get("committed_count") == 5
              and st.get("missing_count") == 0 and st.get("staging_count") == 3,
              "停写拒收后状态不变（coverage=5, missing=0, staging=3）",
              json.dumps(st, ensure_ascii=False)[:500])
        code, _ = request("POST", base, "/api/write/resume")
        check(code == 200, "恢复写盘")

        # --- rejection: start mismatch -----------------------------------
        code, r = request("POST", base, "/api/waive", {"start": 7, "end": 9})
        check(code == 400 and r.get("code") == "WAIVE_START_MISMATCH",
              "起点不符（start=7 != 首个未入账号 6）拒收", f"{code} {r}")
        check(r.get("expected_start") == 6, "拒收响应带回期望起点 6", str(r)[:300])

        # --- rejection: reversed -----------------------------------------
        code, r = request("POST", base, "/api/waive", {"start": 6, "end": 5})
        check(code == 400 and r.get("code") == "WAIVE_RANGE_REVERSED",
              "起止倒置（起点合法但 end<start）拒收", f"{code} {r}")
        code, r = request("POST", base, "/api/waive", {"start": 9, "end": 6})
        check(code >= 400 and r.get("code") in
              ("WAIVE_RANGE_REVERSED", "WAIVE_START_MISMATCH"),
              "倒置且起点不符的请求同样拒收（任一校验原因）", f"{code} {r}")

        # --- rejection: contains staged ----------------------------------
        code, r = request("POST", base, "/api/waive", {"start": 6, "end": 10})
        check(code == 400 and r.get("code") == "WAIVE_CONTAINS_STAGED",
              "区间含已暂收号 seq=10 拒收", f"{code} {r}")
        code, r2 = request("POST", base, "/api/waive", {"from": 6, "to": 12})
        check(code == 400 and r2.get("code") == "WAIVE_CONTAINS_STAGED",
              "from/to 别名 + 含全部暂收号同样拒收", f"{code} {r2}")

        # --- malformed requests ------------------------------------------
        code, r = request("POST", base, "/api/waive", {})
        check(code == 400 and r.get("code") == "MISSING_RANGE",
              "缺少起止编号 -> 400 MISSING_RANGE", f"{code} {r}")
        code, r = request("POST", base, "/api/waive", {"start": "x", "end": 9})
        check(code == 400 and r.get("code") == "INVALID_SEQ",
              "非法编号 -> 400 INVALID_SEQ", f"{code} {r}")

        # State still untouched after every rejection.
        code, st = request("GET", base, "/api/status")
        check(st.get("next_seq") == 6 and st.get("missing_count") == 0
              and st.get("staging_count") == 3 and st.get("committed_count") == 5,
              "全部拒收后状态严格不变", json.dumps(st, ensure_ascii=False)[:500])
        code, sg = request("GET", base, "/api/staging")
        check([x["seq"] for x in sg.get("readings", [])] == [10, 11, 12],
              "暂收区仍是 [10,11,12]", str([x["seq"] for x in sg.get("readings", [])]))

        # --- successful waive ---------------------------------------------
        t0 = time.time()
        code, w = request("POST", base, "/api/waive", {"start": 6, "end": 9},
                          timeout=30)
        dt = time.time() - t0
        check(code == 200 and w.get("ok") is True, "waive 成功返回 200", f"{code} {w}")
        check(w.get("missing_count") == 4 and w.get("waived_count") == 4,
              "核销缺号计数 = 4（6..9 无温度缺测）", str(w))
        check(w.get("committed_sequences") == [10, 11, 12],
              "紧接的连续暂收 [10,11,12] 一并落盘", str(w.get("committed_sequences")))
        check(w.get("committed_count") == 12 and w.get("measured_count") == 8
              and w.get("next_seq") == 13 and w.get("paused") is False,
              "核销后正式账覆盖 1..12（实测 8 + 缺测 4），next=13",
              f"committed={w.get('committed_count')} measured={w.get('measured_count')} next={w.get('next_seq')}")
        check(dt < 5, f"waive 响应快速（{dt:.3f}s）")

        # --- range query: measured + missing + counts --------------------
        code, led = request("GET", base, "/api/readings?from=1&to=12")
        check(code == 200 and led.get("measured_count") == 8
              and led.get("missing_count") == 4 and led.get("count") == 12,
              "区间 1..12 计数：实测 8 / 缺测 4 / 总计 12",
              f"{code} mc={led.get('measured_count')} nc={led.get('missing_count')}")
        check([x["seq"] for x in led.get("missing", [])] == [6, 7, 8, 9],
              "缺测项明细为 [6,7,8,9]", str([x["seq"] for x in led.get("missing", [])]))
        check(led.get("missing_ranges") == [[6, 9]],
              "缺测区间紧凑表示 [[6,9]]", str(led.get("missing_ranges")))
        by_seq = {x["seq"]: x for x in led.get("readings", [])}
        check(set(by_seq) == set(range(1, 13)),
              "合并正式账列表覆盖全部 1..12", str(sorted(by_seq)))
        check(by_seq[10]["temperature"] == 910.0 and by_seq[12]["temperature"] == 912.0
              and by_seq[1]["temperature"] == 801.0,
              "实测项温度原样", json.dumps({k: by_seq[k]["temperature"] for k in (1, 10, 12)}, ensure_ascii=False))
        check(all(by_seq[s].get("kind") == "missing" and by_seq[s].get("temperature") is None
                  for s in (6, 7, 8, 9)),
              "缺测项 kind=missing 且温度为 null")

        code, m6 = request("GET", base, "/api/readings/6")
        check(code == 200 and m6["reading"].get("kind") == "missing"
              and m6["reading"].get("temperature") is None
              and m6["reading"].get("缺测") is True,
              "GET /api/readings/6 返回正式缺测项", f"{code} {m6}")
        code, m10 = request("GET", base, "/api/readings/10")
        check(code == 200 and m10["reading"].get("kind") == "measured"
              and m10["reading"]["temperature"] == 910.0,
              "GET /api/readings/10 返回实测原值", f"{code} {m10}")
        code, _ = request("GET", base, "/api/readings/13")
        check(code == 404, "尚未覆盖的 seq=13 仍 404", f"{code}")

        # --- latest only measured ----------------------------------------
        code, lat = request("GET", base, "/api/latest")
        check(code == 200 and lat.get("latest_seq") == 12
              and lat.get("temperature") == 912.0 and lat.get("kind") == "measured",
              "最新槽温取最高实测值 seq=12/912", f"{code} {lat.get('latest_seq')} {lat.get('temperature')}")

        # --- second waive ending in a pure missing tail ------------------
        code, w2 = request("POST", base, "/api/waive",
                           {"start": 13, "end": 20, "note": "仪器漏传第二段"})
        check(code == 200 and w2.get("missing_count") == 8
              and w2.get("committed_sequences") == []
              and w2.get("committed_count") == 20,
              "无紧接暂收时 waive 13..20 仅记缺测", f"{code} {w2}")
        code, lat = request("GET", base, "/api/latest")
        check(lat.get("latest_seq") == 12 and lat.get("temperature") == 912.0,
              "末尾 13..20 全为缺测时最新槽温仍是 seq=12 实测",
              f"latest={lat.get('latest_seq')}/{lat.get('temperature')}")
        code, led2 = request("GET", base, "/api/readings?from=13&to=20&type=missing")
        check(led2.get("missing_count") == 8
              and [x["seq"] for x in led2.get("missing", [])] == list(range(13, 21)),
              "按区间查第二段缺测项 13..20", f"{code} {led2.get('missing_count')}")

        # --- snapshot s1 freezes current account -------------------------
        code, s1 = request("POST", base, "/api/snapshots", {"note": "定版复核-1"})
        check(code == 200 and bool(s1.get("id")) and s1.get("missing_count") == 12
              and s1.get("measured_count") == 8 and s1.get("total_count") == 20,
              "创建快照 s1：固化 实测8/缺测12/共20", f"{code} {s1}")
        sid1 = s1["id"]
        sids.append(sid1)
        code, lst = request("GET", base, "/api/snapshots")
        check(code == 200 and lst.get("count") == 1
              and any(x.get("id") == sid1 for x in lst.get("snapshots", [])),
              "GET /api/snapshots 列出 s1", f"{code} {str(lst)[:300]}")
        code, snap1 = request("GET", base, f"/api/snapshots/{sid1}?from=1&to=20")
        check(code == 200 and snap1.get("frozen") is True
              and snap1.get("missing_count") == 12 and snap1.get("measured_count") == 8
              and snap1.get("missing_ranges") == [[6, 9], [13, 20]],
              "s1 区间查询为冻结时的 8 实测 / 12 缺测", f"{code} counts={snap1.get('measured_count')}/{snap1.get('missing_count')}")

        # --- open-gate backfill removes the missing mark -----------------
        code, bf = request("POST", base, "/api/readings",
                           {"seq": 7, "temperature": 777.7})
        check(code == 200 and bf.get("outcome") == "backfilled"
              and bf.get("backfilled") is True and bf.get("missing_removed") is True
              and bf.get("reading", {}).get("temperature") == 777.7,
              "写盘开启补报缺测号 seq=7：即回填温度并消去缺测", f"{code} {bf}")
        code, m7 = request("GET", base, "/api/readings/7")
        check(m7["reading"].get("kind") == "measured"
              and m7["reading"]["temperature"] == 777.7,
              "seq=7 正式账已变为实测 777.7", f"{code} {m7}")
        code, r69 = request("GET", base, "/api/readings?from=6&to=9")
        check(r69.get("measured_count") == 1 and r69.get("missing_count") == 3
              and r69.get("missing_ranges") == [[6, 6], [8, 9]],
              "回填后区间 6..9 分裂为 实测7 / 缺测[6],[8,9]",
              f"mc={r69.get('measured_count')} nc={r69.get('missing_count')} ranges={r69.get('missing_ranges')}")
        code, snap1b = request("GET", base, f"/api/snapshots/{sid1}?from=6&to=9")
        check(snap1b.get("measured_count") == 0 and snap1b.get("missing_count") == 4
              and snap1b.get("missing_ranges") == [[6, 9]],
              "快照 s1 不受后续回填影响：6..9 仍为 4 个缺测",
              f"mc={snap1b.get('measured_count')} nc={snap1b.get('missing_count')}")
        code, snap1all = request("GET", base, f"/api/snapshots/{sid1}")
        check(snap1all.get("missing_count") == 12 and snap1all.get("measured_count") == 8,
              "快照 s1 全量计数仍为 12 缺测 / 8 实测",
              f"mc={snap1all.get('measured_count')} nc={snap1all.get('missing_count')}")

        code, s2 = request("POST", base, "/api/snapshots", {"note": "定版复核-2"})
        check(code == 200 and s2.get("missing_count") == 11
              and s2.get("measured_count") == 9,
              "回填后新建 s2：实测9 / 缺测11", f"{code} {s2}")
        sid2 = s2["id"]
        sids.append(sid2)
        code, snap2 = request("GET", base, f"/api/snapshots/{sid2}?from=6&to=9")
        check(snap2.get("measured_count") == 1 and snap2.get("missing_count") == 3,
              "s2 反映回填后的 6..9（实测 7，缺测 6/8/9）", f"{code} {snap2.get('measured_count')}/{snap2.get('missing_count')}")

        # --- paused backfill: stage per cap, apply on resume -------------
        code, _ = request("POST", base, "/api/write/pause")
        check(code == 200, "再次停写")
        for seq in range(21, 26):
            code, r = request("POST", base, "/api/readings",
                              {"seq": seq, "temperature": 900.0 + seq})
            check(code == 200 and r.get("accounted") is False,
                  f"停写期间前沿 seq={seq} 暂收", f"{code} {r}")

        code, pb = request("POST", base, "/api/readings",
                           {"seq": 8, "temperature": 888.8})
        check(code == 200 and pb.get("outcome") == "staged"
              and pb.get("backfill_pending") is True
              and pb.get("will_backfill_on_resume") is True,
              "停写时补报缺测号 seq=8 -> 按上限先暂收（待恢复回填）", f"{code} {pb}")
        code, st8 = request("GET", base, "/api/staging/8")
        check(code == 200 and st8["reading"]["temperature"] == 888.8
              and st8["reading"].get("backfill_pending") is True,
              "暂收区可查 seq=8 待回填温度 888.8", f"{code} {st8}")
        code, off8 = request("GET", base, "/api/readings/8")
        check(off8["reading"].get("kind") == "missing",
              "停写期间正式账 seq=8 仍是缺测（未提前回填）", f"{code} {off8}")

        code, st = request("GET", base, "/api/status")
        check(st.get("staging_count") == 6 and st.get("staging_max") == 6,
              "暂收已满 6/6（21..25 + 待回填 8）", f"count={st.get('staging_count')}")
        code, full = request("POST", base, "/api/readings",
                             {"seq": 26, "temperature": 926.0})
        check(code == 429 and full.get("code") == "STAGING_FULL",
              "暂收满后普通新号 seq=26 被 429 退回", f"{code} {full}")
        code, fullbf = request("POST", base, "/api/readings",
                               {"seq": 9, "temperature": 999.0})
        check(code == 429 and fullbf.get("code") == "STAGING_FULL",
              "停写满额时另一个缺测补报 seq=9 同样按上限退回", f"{code} {fullbf}")

        code, rs = request("POST", base, "/api/write/resume")
        check(code == 200 and rs.get("paused") is False, "恢复写盘")
        check(rs.get("backfilled_on_resume") == [8],
              "恢复时先把暂存的缺测回填 seq=[8] 写入正式账",
              str(rs.get("backfilled_on_resume")))
        check(rs.get("committed_on_resume") == [21, 22, 23, 24, 25],
              "恢复时前沿连续暂收 [21..25] 连续入账",
              str(rs.get("committed_on_resume")))

        code, m8 = request("GET", base, "/api/readings/8")
        check(m8["reading"].get("kind") == "measured"
              and m8["reading"]["temperature"] == 888.8,
              "恢复后 seq=8 正式回填为实测 888.8", f"{code} {m8}")
        for seq in range(21, 26):
            code, rr = request("GET", base, f"/api/readings/{seq}")
            check(code == 200 and rr["reading"]["temperature"] == 900.0 + seq,
                  f"恢复后 seq={seq} 实测温度原样", f"{code} {rr}")
        code, st = request("GET", base, "/api/status")
        check(st.get("next_seq") == 26 and st.get("staging_count") == 0
              and st.get("measured_count") == 15 and st.get("missing_count") == 10,
              "恢复后总账：覆盖 25，实测 15，缺测 10，暂收清空",
              json.dumps({k: st.get(k) for k in
                          ("next_seq", "staging_count", "measured_count", "missing_count", "missing_ranges")}, ensure_ascii=False))
        code, q = request("GET", base, "/api/readings?from=1&to=25")
        check(q.get("measured_count") == 15 and q.get("missing_count") == 10
              and q.get("missing_ranges") == [[6, 6], [9, 9], [13, 20]],
              "最终缺测区间收敛为 [6],[9],[13,20]（共 10）",
              str(q.get("missing_ranges")))

        # --- measured retransmission keeps original value ----------------
        code, dup7 = request("POST", base, "/api/readings",
                             {"seq": 7, "temperature": 1.0})
        check(code == 200 and dup7.get("duplicate") is True,
              "已实测号 seq=7 不同温度重传 -> duplicate", f"{code} {dup7}")
        code, m7b = request("GET", base, "/api/readings/7")
        check(m7b["reading"]["temperature"] == 777.7,
              "seq=7 只留原值 777.7（重传的 1.0 被忽略）", f"{code} {m7b}")
        code, dup1 = request("POST", base, "/api/readings",
                             {"编号": 1, "温度": 1.0})
        check(code == 200 and dup1.get("duplicate") is True,
              "中文键重传 seq=1 幂等", f"{code} {dup1}")
        code, m1 = request("GET", base, "/api/readings/1")
        check(m1["reading"]["temperature"] == 801.0, "seq=1 原值 801 不变", f"{code} {m1}")

        code, lat = request("GET", base, "/api/latest")
        check(lat.get("latest_seq") == 25 and lat.get("temperature") == 925.0,
              "最终最新槽温为最高实测 seq=25/925", f"{code} {lat.get('latest_seq')} {lat.get('temperature')}")

        # --- graceful restart with the same original disk ----------------
        stop_server(proc)
        port2 = free_port()
        proc2, data_dir2, _ = start_server(work, port2, staging_max=6,
                                           log_name="server-restart.log")
        base2 = f"http://127.0.0.1:{port2}"
        try:
            code, st = request("GET", base2, "/api/status")
            check(code == 200 and st.get("paused") is False
                  and st.get("committed_count") == 25
                  and st.get("measured_count") == 15 and st.get("missing_count") == 10
                  and st.get("missing_ranges") == [[6, 6], [9, 9], [13, 20]]
                  and st.get("snapshot_count") == 2,
              "原盘重启后总账与 2 个快照全部恢复",
              json.dumps({k: st.get(k) for k in
                          ("committed_count", "measured_count", "missing_count", "missing_ranges", "snapshot_count")}, ensure_ascii=False))
            code, m7 = request("GET", base2, "/api/readings/7")
            check(m7["reading"]["temperature"] == 777.7 and m7["reading"].get("kind") == "measured",
                  "重启后回填值 seq=7 仍为 777.7", f"{code} {m7}")
            code, s1r = request("GET", base2, f"/api/snapshots/{sid1}?from=6&to=9")
            check(s1r.get("missing_count") == 4 and s1r.get("measured_count") == 0,
                  "重启后快照 s1 依旧冻结在回填前状态", f"{code} {s1r.get('missing_count')}")
            code, s2r = request("GET", base2, f"/api/snapshots/{sid2}?from=6&to=9")
            check(s2r.get("missing_count") == 3 and s2r.get("measured_count") == 1,
                  "重启后快照 s2 冻结在 seq=7 回填后状态", f"{code}")
            # Ledger file is valid JSONL with typed events.
            lines = [ln for ln in (data_dir2 / "records.jsonl").read_text(
                encoding="utf-8").splitlines() if ln.strip()]
            parsed = [json.loads(ln) for ln in lines]
            check(all(isinstance(o, dict) for o in parsed)
                  and any(o.get("type") == "waive" for o in parsed)
                  and any(o.get("type") == "backfill" for o in parsed),
                  "records.jsonl 为合法 JSONL 且含 waive/backfill 事件",
                  f"lines={len(lines)} types={sorted({o.get('type','reading') for o in parsed})}")
        finally:
            stop_server(proc2)
    finally:
        shutil.rmtree(work, ignore_errors=True)


# ------------------------------------------------------------- scenario B

def scenario_crash_torn() -> None:
    print("\n=== 场景 B：半截 waive 事件截断恢复 + SIGKILL 原盘重启 + 快照不变 ===")
    work = temp_work("crash")
    port = free_port()
    proc, data_dir, _ = start_server(work, port, staging_max=100)
    base = f"http://127.0.0.1:{port}"
    sid = None
    try:
        for seq in range(1, 6):
            code, r = request("POST", base, "/api/readings",
                              {"seq": seq, "temperature": 100.0 + seq})
            assert code == 200 and r.get("accounted")
        code, s = request("POST", base, "/api/snapshots", {"note": "kill 前快照"})
        assert code == 200
        sid = s["id"]
    finally:
        stop_server(proc)

    # Append a truncated waive event (no newline, mid-JSON) like a kill
    # landing inside the append.
    ledger = data_dir / "records.jsonl"
    with ledger.open("ab") as fh:
        fh.write(b'{"v":2,"type":"waive","start":6,"end":100,"count":95,"waived_at":"2026-12-10T')
        fh.flush()
        os.fsync(fh.fileno())

    port2 = free_port()
    proc2, data_dir2, _ = start_server(work, port2, staging_max=100,
                                       log_name="server-recover.log")
    base2 = f"http://127.0.0.1:{port2}"
    try:
        code, st = request("GET", base2, "/api/status")
        check(code == 200 and st.get("next_seq") == 6 and st.get("missing_count") == 0
              and st.get("committed_count") == 5,
              "半截 waive 行被截断丢弃，状态回到 1..5 / next=6",
              json.dumps(st, ensure_ascii=False)[:400])
        lines = [ln for ln in ledger.read_text(encoding="utf-8").splitlines() if ln.strip()]
        check(len(lines) == 5 and all(json.loads(ln)["seq"] == i + 1
                                     for i, ln in enumerate(lines)),
              "截断后账本恢复为 5 条完整 v1 行", f"lines={len(lines)}")

        code, w = request("POST", base2, "/api/waive", {"start": 6, "end": 100})
        check(code == 200 and w.get("missing_count") == 95,
              "截断恢复后重新 waive 6..100 成功", f"{code} {w}")
        code, sb = request("POST", base2, "/api/snapshots", {"note": "waive 后快照"})
        check(code == 200 and sb.get("missing_count") == 95, "waive 后建快照", f"{code} {sb}")
        sid_b = sb["id"]
    finally:
        kill9_server(proc2)

    # SIGKILL with confirmed data + snapshots on disk; restart on the same disk.
    port3 = free_port()
    proc3, data_dir3, _ = start_server(work, port3, staging_max=100,
                                       log_name="server-kill-restart.log")
    base3 = f"http://127.0.0.1:{port3}"
    try:
        code, st = request("GET", base3, "/api/status")
        check(code == 200 and st.get("committed_count") == 100
              and st.get("missing_count") == 95
              and st.get("missing_ranges") == [[6, 100]]
              and st.get("snapshot_count") == 2,
              "SIGKILL 后原盘重启：waive 区间与 2 个快照均在",
              json.dumps({k: st.get(k) for k in
                          ("committed_count", "missing_count", "missing_ranges", "snapshot_count")}, ensure_ascii=False))
        code, snap_old = request("GET", base3, f"/api/snapshots/{sid}")
        check(code == 200 and snap_old.get("missing_count") == 0
              and snap_old.get("measured_count") == 5,
              "强杀前的旧快照内容不变（1..5 实测）", f"{code}")
        code, snap_b = request("GET", base3, f"/api/snapshots/{sid_b}")
        check(code == 200 and snap_b.get("missing_count") == 95
              and snap_b.get("measured_count") == 5,
              "强杀前的 waive 后快照不变（95 缺测）", f"{code}")
        code, q = request("GET", base3, "/api/readings?from=6&to=10")
        check(q.get("missing_count") == 5 and [x["seq"] for x in q.get("missing", [])] == [6, 7, 8, 9, 10],
              "重启后区间查询缺测明细正确", f"{code} {q.get('missing_count')}")
        stop_server(proc3)
    finally:
        shutil.rmtree(work, ignore_errors=True)


# ------------------------------------------------------------- scenario C

def scenario_old_ledger() -> None:
    print("\n=== 场景 C：兼容旧版 v1 账本（逐行温度记录） ===")
    work = temp_work("oldledger")
    data_dir = work / "data"
    data_dir.mkdir(parents=True)
    # Hand-craft an old-format ledger: 10 compact v1 lines, no events,
    # no snapshots directory initially.
    ledger = data_dir / "records.jsonl"
    with ledger.open("w", encoding="utf-8") as fh:
        for seq in range(1, 11):
            obj = {"v": 1, "seq": seq, "temperature": 800.0 + seq * 1.5,
                   "instrument_id": "old-instrument",
                   "measured_at": None,
                   "received_at": f"2026-12-09T00:00:{seq:02d}.000Z",
                   "committed_at": f"2026-12-09T00:00:{seq:02d}.000Z"}
            fh.write(json.dumps(obj, separators=(",", ":")) + "\n")
        fh.flush()
        os.fsync(fh.fileno())

    port = free_port()
    proc, _, _ = start_server(work, port, staging_max=100)
    base = f"http://127.0.0.1:{port}"
    try:
        code, st = request("GET", base, "/api/status")
        check(code == 200 and st.get("committed_count") == 10
              and st.get("measured_count") == 10 and st.get("missing_count") == 0
              and st.get("next_seq") == 11,
              "旧账本恢复为 1..10 全实测前缀", json.dumps(st, ensure_ascii=False)[:400])
        code, led = request("GET", base, "/api/readings?from=1&to=10")
        temps = {x["seq"]: x["temperature"] for x in led.get("readings", [])}
        check(temps == {s: 800.0 + s * 1.5 for s in range(1, 11)}
              and all(x.get("instrument_id") == "old-instrument"
                      for x in led.get("readings", [])),
              "旧账本温度与仪器字段原样可读", str(temps))
        code, w = request("POST", base, "/api/waive", {"start": 11, "end": 30})
        check(code == 200 and w.get("missing_count") == 20
              and w.get("committed_count") == 30,
              "旧账本之上新增 v2 waive 事件成功", f"{code} {w}")
        code, st = request("GET", base, "/api/status")
        check(st.get("missing_ranges") == [[11, 30]] and st.get("measured_count") == 10,
              "新旧事件共存：旧 10 实测 + 新区间 11..30 缺测", str(st.get("missing_ranges")))
        code, snap = request("POST", base, "/api/snapshots", {})
        check(code == 200 and snap.get("missing_count") == 20
              and snap.get("measured_count") == 10,
              "旧账本数据可直接固化为快照", f"{code} {snap}")
        stop_server(proc)
    finally:
        shutil.rmtree(work, ignore_errors=True)


# ------------------------------------------------------------- scenario D

def scenario_scale_resources() -> None:
    print("\n=== 场景 D：50 入账 + 核销 50 万缺号 + 8 快照 + 回填 100（磁盘/RSS 限额） ===")
    work = temp_work("scale")
    port = free_port()
    proc, data_dir, _ = start_server(work, port, staging_max=0,
                                     log_name="scale-server.log")
    base = f"http://127.0.0.1:{port}"
    proc2: Optional[subprocess.Popen] = None
    try:
        # Idle RSS baseline (server has only answered health checks).
        time.sleep(0.5)
        idle_rss, idle_hwm = proc_rss_kb(proc.pid)
        print(f"  INFO  idle RSS={idle_rss} KiB  HWM={idle_hwm} KiB  pid={proc.pid}")
        check(idle_rss > 0, "读取到空闲服务 RSS")

        # 1) 50 measured records.
        for seq in range(1, 51):
            temp = round(800.0 + seq * 0.25, 3)
            code, r = request("POST", base, "/api/readings",
                              {"seq": seq, "temperature": temp}, timeout=30)
            if code != 200 or not r.get("accounted"):
                check(False, f"50 条入账 seq={seq}", f"{code} {r}")
                return
        code, st = request("GET", base, "/api/status")
        check(st.get("committed_count") == 50 and st.get("measured_count") == 50
              and st.get("next_seq") == 51, "50 条实测入账，next_seq=51",
              json.dumps({k: st.get(k) for k in ("committed_count", "measured_count", "next_seq")}))

        # 2) Waive 500,000 consecutive missing numbers in ONE compact event.
        t0 = time.time()
        code, w = request("POST", base, "/api/waive",
                          {"start": 51, "end": 500050, "note": "50 万缺号核销"},
                          timeout=120)
        waive_dt = time.time() - t0
        check(code == 200 and w.get("missing_count") == 500_000
              and w.get("committed_count") == 500_050
              and w.get("measured_count") == 50
              and w.get("committed_sequences") == [],
              "一次 waive 核销 500,000 缺号（区间紧凑存储）",
              f"{code} {json.dumps(w, ensure_ascii=False)[:400]}")
        print(f"  INFO  waive 500k 耗时 {waive_dt:.3f}s")
        check(waive_dt < 10, f"50 万核销响应 < 10s（实际 {waive_dt:.2f}s）")

        # 3) Eight snapshots.
        sids = []
        t0 = time.time()
        for i in range(1, 9):
            code, s = request("POST", base, "/api/snapshots",
                              {"note": f"规模定版 {i}"}, timeout=30)
            check(code == 200 and s.get("missing_count") == 500_000
                  and s.get("measured_count") == 50,
                  f"快照 #{i} 固化 50 实测 / 500000 缺测", f"{code} {str(s)[:200]}")
            if code == 200:
                sids.append(s["id"])
        snap_dt = time.time() - t0
        check(len(sids) == 8, "成功创建 8 个快照", str(sids))
        print(f"  INFO  8 快照耗时 {snap_dt:.3f}s")

        # 4) Backfill 100 missing numbers (51..150) with real temperatures.
        t0 = time.time()
        bf_ok = 0
        for seq in range(51, 151):
            temp = round(850.0 + seq * 0.1, 3)
            code, r = request("POST", base, "/api/readings",
                              {"seq": seq, "temperature": temp}, timeout=30)
            if code == 200 and r.get("outcome") == "backfilled" and r.get("backfilled"):
                bf_ok += 1
            else:
                check(False, f"回填缺测号 seq={seq}", f"{code} {r}")
                break
        bf_dt = time.time() - t0
        check(bf_ok == 100, "100 条缺测号全部开写即回填并消去缺测", f"ok={bf_ok}")
        print(f"  INFO  100 条回填耗时 {bf_dt:.3f}s")

        # 5) Functional counts after the workload.
        code, st = request("GET", base, "/api/status")
        check(st.get("measured_count") == 150 and st.get("missing_count") == 499_900
              and st.get("missing_ranges") == [[151, 500050]]
              and st.get("snapshot_count") == 8,
              "回填后总账：实测 150 / 缺测 499900 / 区间 [151,500050] / 快照 8",
              json.dumps({k: st.get(k) for k in
                          ("measured_count", "missing_count", "missing_ranges", "snapshot_count")}, ensure_ascii=False))
        code, qbig = request("GET", base, "/api/readings?from=51&to=500050", timeout=60)
        check(qbig.get("measured_count") == 100 and qbig.get("missing_count") == 499_900,
              "大区间计数精确（51..500050：实测 100 / 缺测 499900）",
              f"mc={qbig.get('measured_count')} nc={qbig.get('missing_count')}")
        code, qbf = request("GET", base, "/api/readings?from=51&to=150")
        check(qbf.get("measured_count") == 100 and qbf.get("missing_count") == 0
              and len(qbf.get("readings", [])) == 100,
              "回填区间 51..150 全部为实测且明细 100 条",
              f"mc={qbf.get('measured_count')} nc={qbf.get('missing_count')} n={len(qbf.get('readings', []))}")
        code, qfar = request("GET", base, "/api/readings?from=400000&to=400010")
        check(qfar.get("missing_count") == 11
              and [x["seq"] for x in qfar.get("missing", [])] == list(range(400000, 400011)),
              "远端窄区间缺测明细正确（400000..400010）", f"{code}")
        code, lat = request("GET", base, "/api/latest")
        expected_last_temp = round(850.0 + 150 * 0.1, 3)
        check(lat.get("latest_seq") == 150 and abs(float(lat.get("temperature")) - expected_last_temp) < 1e-9,
              f"最新槽温只取实测：seq=150 temp={expected_last_temp}",
              f"latest={lat.get('latest_seq')}/{lat.get('temperature')}")

        # 6) Snapshots are frozen at the pre-backfill state.
        frozen_ok = True
        detail = ""
        for sid in sids:
            code, s = request("GET", base, f"/api/snapshots/{sid}?from=1&to=500050", timeout=60)
            if not (code == 200 and s.get("missing_count") == 500_000
                    and s.get("measured_count") == 50):
                frozen_ok = False
                detail = f"{sid}: code={code} mc={s.get('measured_count')} nc={s.get('missing_count')}"
                break
            code, sr = request("GET", base, f"/api/snapshots/{sid}?from=51&to=150")
            if not (sr.get("measured_count") == 0 and sr.get("missing_count") == 100):
                frozen_ok = False
                detail = f"{sid} range51-150: mc={sr.get('measured_count')} nc={sr.get('missing_count')}"
                break
        check(frozen_ok, "8 个快照均不受 100 条回填影响（仍为 50 实测/50 万缺测）", detail)

        # 7) Resource limits: data directory size.
        size_bytes = sum(
            p.stat().st_size for p in data_dir.rglob("*") if p.is_file()
        )
        size_mib = size_bytes / (1024 * 1024)
        print(f"  INFO  DATA_DIR={data_dir}  apparent size={size_bytes} bytes "
              f"({size_mib:.3f} MiB); files={sum(1 for p in data_dir.rglob('*') if p.is_file())}")
        for p in sorted(data_dir.rglob("*")):
            if p.is_file():
                print(f"        {p.relative_to(data_dir)}  {p.stat().st_size} B")
        check(size_bytes <= 8 * 1024 * 1024,
              f"数据目录不超过 8 MiB（实际 {size_mib:.3f} MiB）",
              f"size={size_bytes}")

        # 8) Resource limits: peak RSS growth vs idle.
        time.sleep(0.3)
        final_rss, final_hwm = proc_rss_kb(proc.pid)
        rss_growth = final_rss - idle_rss
        hwm_growth = final_hwm - idle_hwm
        print(f"  INFO  final RSS={final_rss} KiB HWM={final_hwm} KiB; "
              f"RSS growth={rss_growth} KiB ({rss_growth/1024:.2f} MiB); "
              f"HWM growth vs idle HWM={hwm_growth} KiB ({hwm_growth/1024:.2f} MiB)")
        check(rss_growth <= 32 * 1024,
              f"当前 RSS 较空闲最多增 32 MiB（实际 +{rss_growth/1024:.2f} MiB）",
              f"idle={idle_rss} final={final_rss}")
        check(hwm_growth <= 32 * 1024,
              f"峰值 RSS(HWM) 较空闲峰值最多增 32 MiB（实际 +{hwm_growth/1024:.2f} MiB）",
              f"idle_hwm={idle_hwm} final_hwm={final_hwm}")

        # 9) SIGKILL + original-disk restart preserves confirmed state + snaps.
        kill9_server(proc)
        port2 = free_port()
        proc2, data_dir2, _ = start_server(work, port2, staging_max=0,
                                           log_name="scale-restart.log")
        base2 = f"http://127.0.0.1:{port2}"
        try:
            code, st = request("GET", base2, "/api/status")
            check(code == 200 and st.get("measured_count") == 150
                  and st.get("missing_count") == 499_900
                  and st.get("snapshot_count") == 8,
                  "规模场景 SIGKILL 原盘重启：账目与 8 快照完整",
                  json.dumps({k: st.get(k) for k in
                              ("measured_count", "missing_count", "snapshot_count")}, ensure_ascii=False))
            code, s0 = request("GET", base2, f"/api/snapshots/{sids[0]}")
            check(s0.get("missing_count") == 500_000 and s0.get("measured_count") == 50,
                  "重启后首个快照内容不变", f"{code}")
            code, m150 = request("GET", base2, "/api/readings/150")
            check(m150["reading"]["temperature"] == round(850.0 + 150 * 0.1, 3),
                  "重启后回填值 seq=150 原样", f"{code} {m150}")
            size2 = sum(p.stat().st_size for p in data_dir2.rglob("*") if p.is_file())
            check(size2 <= 8 * 1024 * 1024,
                  f"重启后数据目录仍 ≤ 8 MiB（{size2/1024/1024:.3f} MiB）")
            stop_server(proc2)
        finally:
            pass
    finally:
        for p in (proc, proc2):
            if p is not None and p.poll() is None:
                stop_server(p)
        shutil.rmtree(work, ignore_errors=True)


# --------------------------------------------------------------------- main

def main() -> int:
    global FAIL_COUNT
    print(f"Python: {sys.version.split()[0]}  repo: {REPO_ROOT}")
    for name, fn in (
        ("functional", scenario_functional),
        ("crash_torn", scenario_crash_torn),
        ("old_ledger", scenario_old_ledger),
        ("scale_resources", scenario_scale_resources),
    ):
        try:
            fn()
        except Exception as exc:  # noqa: BLE001
            FAIL_COUNT += 1
            print(f"\n  !! 场景 {name} 抛出未捕获异常: {exc!r}")
            import traceback
            traceback.print_exc()
    print(f"\n================ WAIVE/SNAPSHOT 结果：{PASS_COUNT} passed, {FAIL_COUNT} failed ================")
    return 1 if FAIL_COUNT else 0


if __name__ == "__main__":
    raise SystemExit(main())
