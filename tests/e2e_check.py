#!/usr/bin/env python3
"""End-to-end acceptance checks for the quench temperature recorder.

Runs the real ``python -m app.server`` process against temporary data dirs
and exercises every clause of the task:

  1. 1-based readings, out-of-order backfill -> contiguous official ledger
  2. duplicate retransmission accounted exactly once
  3. pause disk writing -> max staged reading is visible and flagged
     unaccounted; staging cap rejects further readings
  4. resume -> gap fill accepted even when staging is full; contiguous drain
  5. SIGKILL during a large backfill -> restart with the SAME data dir:
     accounted readings are intact (values unchanged) and the first
     unaccounted sequence is reported for re-report
  6. torn final JSONL line (kill mid-write) is truncated on recovery,
     including a complete JSON object whose terminating newline was lost

Exit code 0 means all checks passed.  Uses only the standard library.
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
import threading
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
    timeout: float = 30.0,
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
    data_dir: Path,
    port: int,
    staging_max: Optional[int] = None,
    log_name: str = "server.log",
) -> Tuple[subprocess.Popen, Path]:
    log_path = data_dir / log_name
    log_fh = log_path.open("wb")
    env = os.environ.copy()
    env.update(
        {
            "HOST": "127.0.0.1",
            "LISTEN_PORTS": str(port),
            "DATA_DIR": str(data_dir),
            "INSTRUMENT_ID": "quench-tank-1",
            "PYTHONUNBUFFERED": "1",
        }
    )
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
    deadline = time.time() + 25
    base = f"http://127.0.0.1:{port}"
    while time.time() < deadline:
        if proc.poll() is not None:
            log_fh.close()
            raise RuntimeError(f"server exited early; log:\n{log_path.read_text(errors='replace')[-4000:]}")
        code, payload = request("GET", base, "/healthz", timeout=2)
        if code == 200 and payload.get("status") == "ok":
            return proc, log_path
        time.sleep(0.2)
    proc.kill()
    log_fh.close()
    raise RuntimeError(f"server did not become healthy; log:\n{log_path.read_text(errors='replace')[-4000:]}")


def stop_server(proc: subprocess.Popen) -> None:
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        proc.wait(timeout=8)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc.wait()


def kill9_server(proc: subprocess.Popen) -> None:
    """Hard kill (SIGKILL) of the whole process group, like ``docker kill``."""
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait()


def temp_dir(prefix: str) -> Path:
    return Path(tempfile.mkdtemp(prefix=f"quench-e2e-{prefix}-"))


# ----------------------------------------------------------------- scenario 1

def scenario_full_flow() -> None:
    print("\n=== 场景 1：乱序、暂停、上限退回、恢复补缺、重传幂等 ===")
    data_dir = temp_dir("flow")
    port = free_port()
    proc, log_path = start_server(data_dir, port, staging_max=4)
    base = f"http://127.0.0.1:{port}"
    try:
        code, r = request("POST", base, "/api/readings", {"seq": 1, "temperature": 810.0})
        check(code == 200 and r.get("accounted") is True and r.get("next_seq") == 2,
              "seq=1 顺序上报即入账", f"{code} {r}")

        code, r = request("POST", base, "/api/readings", {"seq": 3, "temperature": 830.0})
        check(code == 200 and r.get("accounted") is False and r.get("outcome") == "staged",
              "seq=3 超前乱序 -> 暂收未入账", f"{code} {r}")

        code, r = request("POST", base, "/api/readings", {"seq": 2, "temperature": 820.0})
        check(code == 200 and r.get("accounted") is True
              and r.get("committed_sequences") == [2, 3],
              "seq=2 补齐缺号 -> 连续入账 [2,3]", f"{code} {r}")

        code, ledger = request("GET", base, "/api/readings?limit=100")
        seqs = [x["seq"] for x in ledger.get("readings", [])]
        temps = {x["seq"]: x["temperature"] for x in ledger.get("readings", [])}
        check(seqs == [1, 2, 3], "正式记录连续为 [1,2,3]", str(seqs))
        check(temps == {1: 810.0, 2: 820.0, 3: 830.0}, "入账温度原样保存", str(temps))

        code, r = request("POST", base, "/api/readings", {"seq": 2, "temperature": 820.0})
        check(code == 200 and r.get("duplicate") is True, "同号 seq=2 重传幂等", f"{code} {r}")
        code, ledger = request("GET", base, "/api/readings?limit=100")
        check(len(ledger.get("readings", [])) == 3, "重传后正式记录仍为 3 条",
              str(len(ledger.get("readings", []))))

        code, r = request("POST", base, "/api/write/pause")
        check(code == 200 and r.get("paused") is True, "暂停写盘", f"{code} {r}")

        for seq in (5, 6, 7, 8):
            code, r = request("POST", base, "/api/readings",
                              {"seq": seq, "temperature": 800.0 + 10 * seq})
            check(code == 200 and r.get("accounted") is False,
                  f"停写期间 seq={seq} 进入暂收且未入账", f"{code} {r}")

        code, mx = request("GET", base, "/api/staging/max")
        check(code == 200 and mx.get("max_staged_seq") == 8,
              "可查编号最大的暂收读数 seq=8", f"{code} {mx}")
        mr = mx.get("reading", {})
        check(mr.get("accounted") is False and mr.get("committed") is False
              and mr.get("未入账") is True and mr.get("temperature") == 880.0,
              "最大暂收读数明确标明未入账且温度原样", json.dumps(mr, ensure_ascii=False))

        code, staging = request("GET", base, "/api/staging")
        check(code == 200 and staging.get("count") == 4
              and all(x.get("accounted") is False for x in staging.get("readings", [])),
              "暂收列表共 4 条且全部未入账", f"{code} {staging.get('count')}")

        code, r = request("POST", base, "/api/readings", {"seq": 9, "temperature": 890.0})
        check(code == 429 and r.get("code") == "STAGING_FULL",
              "暂收达上限后退回 seq=9（429 STAGING_FULL）", f"{code} {r}")
        check(r.get("staging_max") == 4 and r.get("staging_count") == 4
              and r.get("next_seq") == 4,
              "退回响应携带上限/当前数/首个缺号", json.dumps(r, ensure_ascii=False))

        code, r = request("POST", base, "/api/readings", {"seq": 4, "temperature": 840.0})
        check(code == 429 and r.get("code") == "STAGING_FULL",
              "停写且满额时首个缺号 seq=4 同样被上限规则退回", f"{code} {r}")

        # Alternative control shape + alias path for pause already covered;
        # exercise the generic gate endpoint with camelCase body.
        code, r = request("POST", base, "/api/write", {"writing_enabled": True})
        check(code == 200 and r.get("paused") is False,
              "通过 POST /api/write {writing_enabled:true} 恢复", f"{code} {r}")

        code, r = request("POST", base, "/api/readings", {"seq": 4, "temperature": 840.0})
        check(code == 200 and r.get("accounted") is True
              and r.get("committed_sequences") == [4, 5, 6, 7, 8],
              "暂收已满仍补入首个缺号 seq=4 并连续补入 4..8", f"{code} {r}")

        code, ledger = request("GET", base, "/api/records?limit=100")
        recs = ledger.get("readings", [])
        check([x["seq"] for x in recs] == list(range(1, 9)),
              "恢复后正式记录连续增长为 1..8", str([x["seq"] for x in recs]))
        temps = {x["seq"]: x["temperature"] for x in recs}
        check(all(temps[s] == 800.0 + 10 * s for s in range(1, 9)),
              "1..8 温度全部与上报一致", str(temps))

        code, r = request("POST", base, "/readings", {"编号": 9, "温度": 895.5})
        check(code == 200 and r.get("accounted") is True and r.get("seq") == 9
              and r.get("temperature") == 895.5,
              "中文键别名 + /readings 路径可用", f"{code} {r}")
        code, rec = request("GET", base, "/api/readings/9")
        check(code == 200 and rec.get("reading", {}).get("temperature") == 895.5,
              "GET /api/readings/9 可查正式记录", f"{code} {rec}")

        code, r = request("POST", base, "/api/readings", {"seq": 6, "temperature": 860.0})
        check(code == 200 and r.get("duplicate") is True, "补报重传 seq=6 幂等", f"{code} {r}")
        code, ledger = request("GET", base, "/api/readings?limit=100")
        check(len(ledger.get("readings", [])) == 9, "重传后总数仍为 9",
              str(len(ledger.get("readings", []))))

        code, st = request("GET", base, "/api/status")
        check(st.get("next_seq") == 10 and st.get("first_uncommitted_seq") == 10
              and st.get("staging_count") == 0 and st.get("paused") is False,
              "状态给出首个未入账号 10 且暂收清空", json.dumps(st, ensure_ascii=False)[:600])
        code, nxt = request("GET", base, "/api/next-seq")
        check(nxt.get("next_seq") == 10, "/api/next-seq 一致", f"{code} {nxt}")

        # 404 for a never-committed seq on the official endpoint.
        code, r = request("GET", base, "/api/readings/999")
        check(code == 404 and r.get("code") == "RECORD_NOT_FOUND",
              "查询未入账编号返回 404 并提示首个缺号", f"{code} {r}")
    finally:
        stop_server(proc)
        shutil.rmtree(data_dir, ignore_errors=True)


# ----------------------------------------------------------------- scenario 2

def scenario_kill_recovery() -> None:
    print("\n=== 场景 2：回补中 SIGKILL 强杀，原盘重启后恢复 ===")
    data_dir = temp_dir("kill")
    port = free_port()
    proc, log_path = start_server(data_dir, port, staging_max=100_000)
    base = f"http://127.0.0.1:{port}"

    sent: Dict[int, float] = {i: round(700.0 + i * 0.5, 3) for i in range(1, 6001)}
    try:
        # Prefix 1..60 committed and fsynced before the backfill.
        for seq in range(1, 61):
            code, r = request("POST", base, "/api/readings",
                              {"seq": seq, "temperature": sent[seq]})
            if code != 200 or not r.get("accounted"):
                check(False, f"预置 seq={seq} 入账", f"{code} {r}")
                return
        check(True, "预置正式记录 1..60 已落盘")

        code, _ = request("POST", base, "/api/write/pause")
        check(code == 200, "暂停写盘准备制造回补积压")

        # Stage a large out-of-order block 62..5000 in ONE batch request.
        batch = [{"seq": s, "temperature": sent[s]} for s in range(62, 5001)]
        code, r = request("POST", base, "/api/readings", batch, timeout=60)
        check(code == 200 and r.get("batch") is True and r.get("accepted") == len(batch),
              f"批量暂收 {len(batch)} 条乱序读数", f"{code} keys={list(r)[:8] if isinstance(r, dict) else r}")

        code, st = request("GET", base, "/api/status")
        check(st.get("staging_count") == len(batch) and st.get("next_seq") == 61,
              "积压就位：暂收 4939 条，首个缺号 61",
              f"staging={st.get('staging_count')} next={st.get('next_seq')}")

        code, _ = request("POST", base, "/api/write/resume")
        check(code == 200, "恢复写盘，准备触发 61..5000 连续回补")

        # Trigger the gap fill in a background thread, then SIGKILL the whole
        # server process group shortly after the commit run starts.
        gap_result: Dict[str, Any] = {}

        def fire_gap() -> None:
            gap_result["code"], gap_result["body"] = request(
                "POST", base, "/api/readings",
                {"seq": 61, "temperature": sent[61]}, timeout=60,
            )

        worker = threading.Thread(target=fire_gap, daemon=True)
        worker.start()
        time.sleep(0.12)
        kill9_server(proc)
        worker.join(timeout=5)
        check(True, "已对服务进程组发送 SIGKILL（强杀）")
        if gap_result:
            print(f"  INFO  补缺请求在强杀时的结果: code={gap_result.get('code')}")

        # Restart with the ORIGINAL data directory (the "original disk").
        port2 = free_port()
        proc2, log_path2 = start_server(data_dir, port2, staging_max=100_000,
                                        log_name="server-restart.log")
        base2 = f"http://127.0.0.1:{port2}"
        try:
            code, st = request("GET", base2, "/api/status")
            check(code == 200 and st.get("paused") is False,
                  "原盘重启成功，写盘闸门默认恢复为开启", f"{code} {st}")

            code, ledger = request("GET", base2, "/api/readings?limit=100000")
            recs = ledger.get("readings", [])
            seqs = [x["seq"] for x in recs]
            k = len(seqs)
            check(seqs == list(range(1, k + 1)),
                  f"重启后已入账记录仍是连续前缀 1..{k}",
                  f"first_gap={next((s for i, s in enumerate(seqs) if s != i + 1), None)}")
            check(k >= 60, f"强杀前已落盘的 1..60 全部可查（实际前缀长度 {k}）", f"k={k}")

            mismatches = [
                (x["seq"], x["temperature"], sent.get(x["seq"]))
                for x in recs
                if x["seq"] in sent and float(x["temperature"]) != float(sent[x["seq"]])
            ]
            check(not mismatches, "所有已入账读数温度原样可查",
                  f"mismatches={mismatches[:5]}")

            code, nxt = request("GET", base2, "/api/next-seq")
            check(nxt.get("next_seq") == k + 1
                  and st.get("next_seq") == k + 1,
                  f"给出首个未入账号 {k + 1} 供仪器补报",
                  f"status_next={st.get('next_seq')} next_endpoint={nxt.get('next_seq')}")

            # The ledger file on the original disk must itself be valid JSONL
            # with exactly the recovered prefix.
            ledger_file = data_dir / "records.jsonl"
            lines = [ln for ln in ledger_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
            file_seqs = [json.loads(ln)["seq"] for ln in lines]
            check(file_seqs == list(range(1, len(file_seqs) + 1))
                  and set(file_seqs) == set(seqs),
                  "原盘 records.jsonl 内容与 API 所见一致且连续",
                  f"file_lines={len(lines)} api_count={k}")

            # Instrument re-reports the first unaccounted number.
            re_seq = k + 1
            re_temp = sent.get(re_seq, 999.25)
            code, r = request("POST", base2, "/api/readings",
                              {"seq": re_seq, "temperature": re_temp})
            check(code == 200 and r.get("accounted") is True and r.get("seq") == re_seq,
                  f"仪器按首个未入账号补报 seq={re_seq} 后正常入账", f"{code} {r}")
            code, ledger2 = request("GET", base2, "/api/readings?limit=100000")
            seqs2 = [x["seq"] for x in ledger2.get("readings", [])]
            check(seqs2 == list(range(1, re_seq + 1)),
                  f"补报后正式记录继续连续增长到 {re_seq}", f"last={seqs2[-3:]}")
        finally:
            stop_server(proc2)
    finally:
        shutil.rmtree(data_dir, ignore_errors=True)


# ----------------------------------------------------------------- scenario 3

def scenario_torn_tail() -> None:
    print("\n=== 场景 3：账本末尾半截写入（强杀落在写途中）的恢复 ===")
    data_dir = temp_dir("torn")
    port = free_port()
    proc, _ = start_server(data_dir, port, staging_max=100)
    base = f"http://127.0.0.1:{port}"
    try:
        for seq in range(1, 6):
            code, r = request("POST", base, "/api/readings",
                              {"seq": seq, "temperature": 100.0 + seq})
            assert code == 200 and r.get("accounted")
    finally:
        stop_server(proc)

    ledger_file = data_dir / "records.jsonl"
    with ledger_file.open("ab") as fh:
        fh.write(b'{"v":1,"seq":6,"temperature":850.0,"committed_at":"2026-')
        fh.flush()
        os.fsync(fh.fileno())

    port2 = free_port()
    proc2, _ = start_server(data_dir, port2, staging_max=100, log_name="server-recover.log")
    base2 = f"http://127.0.0.1:{port2}"
    try:
        code, ledger = request("GET", base2, "/api/readings?limit=100")
        seqs = [x["seq"] for x in ledger.get("readings", [])]
        check(seqs == [1, 2, 3, 4, 5], "半截行被丢弃，已入账 1..5 原样可查", str(seqs))
        code, nxt = request("GET", base2, "/api/next-seq")
        check(nxt.get("next_seq") == 6, "恢复后首个未入账号仍为 6", f"{code} {nxt}")

        code, r = request("POST", base2, "/api/readings",
                          {"seq": 6, "temperature": 850.0})
        check(code == 200 and r.get("accounted") is True, "重新补报 seq=6 成功入账", f"{code} {r}")
        code, ledger2 = request("GET", base2, "/api/readings?limit=100")
        rec6 = [x for x in ledger2.get("readings", []) if x["seq"] == 6]
        check(len(rec6) == 1 and rec6[0]["temperature"] == 850.0,
              "seq=6 仅入账一次且值正确", json.dumps(rec6, ensure_ascii=False))

        # The truncated file must now be clean JSONL.
        lines = [ln for ln in ledger_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
        ok_lines = all(json.loads(ln) for ln in lines)
        check(ok_lines and len(lines) == 6, "恢复后账本为 6 行完整 JSONL", f"lines={len(lines)}")
    finally:
        stop_server(proc2)

    # Phase B: a COMPLETE JSON object for seq=7 whose terminating '\n' was
    # lost in a kill (cut exactly between '}' and '\n').  Framing-based
    # recovery must conservatively drop that unterminated tail so later
    # appends never merge two JSON objects on one physical line.
    with ledger_file.open("ab") as fh:
        fh.write(b'{"v":1,"seq":7,"temperature":870.0,"committed_at":"2026-12-09T00:00:00.000Z"}')
        fh.flush()
        os.fsync(fh.fileno())
    raw_after = ledger_file.read_bytes()
    check(not raw_after.endswith(b"\n"), "phase B 现场：末行是无换行的完整 JSON",
          f"tail={raw_after[-40:]!r}")

    port3 = free_port()
    proc3, _ = start_server(data_dir, port3, staging_max=100, log_name="server-recover2.log")
    base3 = f"http://127.0.0.1:{port3}"
    try:
        code, ledger3 = request("GET", base3, "/api/readings?limit=100")
        seqs3 = [x["seq"] for x in ledger3.get("readings", [])]
        check(seqs3 == [1, 2, 3, 4, 5, 6],
              "无换行的末条 seq=7 按未帧化尾行保守丢弃，1..6 可查", str(seqs3))
        code, nxt3 = request("GET", base3, "/api/next-seq")
        check(nxt3.get("next_seq") == 7, "phase B 首个未入账号为 7", f"{code} {nxt3}")

        code, r = request("POST", base3, "/api/readings",
                          {"seq": 7, "temperature": 870.0})
        check(code == 200 and r.get("accounted") is True, "重新补报 seq=7 入账", f"{code} {r}")

        raw_final = ledger_file.read_bytes()
        physical_lines = raw_final.split(b"\n")
        # Every physical line except the trailing empty segment must parse,
        # and the file must end with exactly one newline after seq=7.
        parsed = []
        framing_ok = raw_final.endswith(b"\n")
        for ln in physical_lines:
            if not ln:
                continue
            try:
                parsed.append(json.loads(ln)["seq"])
            except Exception:
                framing_ok = False
        ends_nl = raw_final.endswith(b"\n")
        check(framing_ok and parsed == list(range(1, 8)),
              "补写后 JSONL 帧完整：7 条各占一行、无粘连、文件以换行结尾",
              f"parsed={parsed} ends_nl={ends_nl}")
        code, ledger4 = request("GET", base3, "/api/readings?limit=100")
        check([x["seq"] for x in ledger4.get("readings", [])] == list(range(1, 8)),
              "API 最终连续记录 1..7", str([x["seq"] for x in ledger4.get("readings", [])]))
    finally:
        stop_server(proc3)
        shutil.rmtree(data_dir, ignore_errors=True)


# --------------------------------------------------------------------- main

def main() -> int:
    print(f"Python: {sys.version.split()[0]}  repo: {REPO_ROOT}")
    scenario_full_flow()
    scenario_kill_recovery()
    scenario_torn_tail()
    print(f"\n================ 结果：{PASS_COUNT} passed, {FAIL_COUNT} failed ================")
    return 1 if FAIL_COUNT else 0


if __name__ == "__main__":
    raise SystemExit(main())
