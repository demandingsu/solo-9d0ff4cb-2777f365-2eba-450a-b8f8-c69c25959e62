#!/usr/bin/env python3
"""本地样例：淬火槽温度记录服务的「暂停写盘 / 恢复写盘」完整演示。

只使用 Python 标准库，无需安装依赖。

两种运行方式
------------
1. 自包含演示（默认）：自动在临时目录启动一个隔离的服务实例，
   用很小的暂收上限（6）走完全部场景，结束后自动清理。

       python3 samples/pause_resume_demo.py

2. 对接已经启动的服务（例如 Docker Compose 起的服务）：

       python3 samples/pause_resume_demo.py --url http://127.0.0.1:8080
       BASE_URL=http://127.0.0.1:8080 python3 samples/pause_resume_demo.py

演示的场景与需求逐条对应：
  * 暂停写盘后，读数只进暂收区，可查编号最大的暂收读数且标明未入账；
  * 暂收达到设定上限后，后续读数被退回（STAGING_FULL / HTTP 429）；
  * 恢复写盘后，即使暂收仍满，首个缺号也能补入，并把连续段一次性入账；
  * 正式记录按编号连续增长；同号重传只入账一次。

脚本任何一步断言失败都会以非零退出码结束。
"""

from __future__ import annotations

import argparse
import json
import os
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
SAMPLE_CAP = 6


class DemoFailure(RuntimeError):
    pass


def log(step: str, message: str) -> None:
    print(f"\n== [{step}] {message}", flush=True)


def ok(message: str) -> None:
    print(f"   ✔ {message}", flush=True)


def fail(message: str) -> None:
    print(f"   ✘ {message}", file=sys.stderr, flush=True)
    raise DemoFailure(message)


def request(
    method: str,
    url: str,
    body: Optional[Dict[str, Any]] = None,
    timeout: float = 15.0,
) -> Tuple[int, Dict[str, Any]]:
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


def wait_healthy(base: str, deadline_s: float = 20.0) -> None:
    deadline = time.time() + deadline_s
    last_err: Optional[Exception] = None
    while time.time() < deadline:
        try:
            status, payload = request("GET", f"{base}/healthz", timeout=2)
            if status == 200 and payload.get("status") == "ok":
                return
        except Exception as exc:  # noqa: BLE001
            last_err = exc
        time.sleep(0.25)
    raise DemoFailure(f"服务在 {deadline_s}s 内未就绪: {last_err!r}")


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


def start_isolated_server() -> Tuple[subprocess.Popen, str, Path, Path]:
    port = free_port()
    data_dir = Path(tempfile.mkdtemp(prefix="quench-demo-data-"))
    log_path = data_dir / "server.log"
    log_fh = log_path.open("wb")
    env = os.environ.copy()
    env.update(
        {
            "HOST": "127.0.0.1",
            "LISTEN_PORTS": str(port),
            "DATA_DIR": str(data_dir),
            "STAGING_MAX": str(SAMPLE_CAP),
            "INSTRUMENT_ID": "quench-tank-1-demo",
            "PYTHONUNBUFFERED": "1",
        }
    )
    proc = subprocess.Popen(
        [sys.executable, "-m", "app.server"],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=log_fh,
        stderr=subprocess.STDOUT,
        # stdin inherited? Keep DEVNULL so the server never reads the demo's stdin.
        stdin=subprocess.DEVNULL,
    )
    base = f"http://127.0.0.1:{port}"
    try:
        wait_healthy(base)
    except Exception:
        proc.kill()
        proc.wait()
        log_fh.close()
        tail = log_path.read_text(errors="replace")[-4000:] if log_path.exists() else ""
        print(tail, file=sys.stderr)
        raise
    return proc, base, data_dir, log_path


def temp_for(seq: int) -> float:
    """Deterministic temperature curve used by the demo."""
    return round(800.0 + seq * 5.25, 2)


def run_scenario(base: str) -> None:
    log("0/6", f"连接服务 {base}")
    status0_code, status0 = request("GET", f"{base}/api/status")
    assert status0_code == 200, f"status 返回 {status0_code}"
    cap = status0.get("staging_max")
    if not isinstance(cap, int) or cap <= 0:
        # Against a server with unlimited staging, pin a small demo cap.
        code, cfg = request("PUT", f"{base}/api/config", {"staging_max": SAMPLE_CAP})
        assert code == 200, f"设置暂收上限失败: {code} {cfg}"
        cap = SAMPLE_CAP
    next_seq = int(status0["next_seq"])
    print(f"   服务当前已入账 {status0['committed_count']} 条，"
          f"首个未入账号 = {next_seq}，暂收上限 = {cap}")

    log("1/6", "暂停写盘（POST /api/write/pause）")
    code, paused = request("POST", f"{base}/api/write/pause")
    assert code == 200, f"pause 返回 {code}: {paused}"
    assert paused.get("paused") is True, f"暂停状态不正确: {paused}"
    assert paused.get("writing_enabled") is False
    ok("写盘闸门已关闭，服务仍在接收读数")

    log("2/6", f"暂停期间按乱序上报 {cap} 个编号（跳过首个缺号 {next_seq}）")
    staged_seqs = [next_seq + 1 + i for i in range(cap)]
    for seq in staged_seqs:
        code, resp = request(
            "POST", f"{base}/api/readings",
            {"seq": seq, "temperature": temp_for(seq),
             "instrument_id": "quench-tank-1-demo"},
        )
        assert code == 200, f"上报 seq={seq} 失败: {code} {resp}"
        assert resp.get("accounted") is False, f"暂停期间 seq={seq} 不应入账: {resp}"
        assert resp.get("status") == "staged"
    ok(f"{cap} 条读数全部进入暂收区并标记为未入账")

    log("3/6", "查询编号最大的暂收读数（GET /api/staging/max）")
    code, mx = request("GET", f"{base}/api/staging/max")
    assert code == 200, f"staging/max 返回 {code}"
    assert mx.get("max_staged_seq") == staged_seqs[-1], (
        f"最大暂收编号应为 {staged_seqs[-1]}，实际 {mx.get('max_staged_seq')}"
    )
    max_reading = mx.get("reading") or {}
    assert max_reading.get("accounted") is False, "最大暂收读数必须标明未入账"
    assert max_reading.get("未入账") is True
    assert float(max_reading.get("temperature")) == temp_for(staged_seqs[-1])
    ok(f"最大暂收读数 seq={mx['max_staged_seq']} "
       f"温度={max_reading['temperature']}℃，accounted=false（未入账）")

    log("4/6", f"暂收已满（{cap}/{cap}），继续上报应被退回")
    overflow_seq = staged_seqs[-1] + 1
    code, rejected = request(
        "POST", f"{base}/api/readings",
        {"seq": overflow_seq, "temperature": temp_for(overflow_seq)},
    )
    assert code == 429, f"暂收满时应返回 429，实际 {code}: {rejected}"
    assert rejected.get("code") == "STAGING_FULL", f"错误码应为 STAGING_FULL: {rejected}"
    assert rejected.get("staging_count") == cap
    ok(f"后续读数 seq={overflow_seq} 被退回：HTTP 429 STAGING_FULL")

    # While the gate is still closed the first missing number is also held
    # out by the capacity rule; the special exemption only applies after
    # resume (the exact clause in the requirement).
    code, gap_while_paused = request(
        "POST", f"{base}/api/readings",
        {"seq": next_seq, "temperature": temp_for(next_seq)},
    )
    assert code == 429 and gap_while_paused.get("code") == "STAGING_FULL", (
        f"停写且暂收满时首个缺号也应被容量规则退回，实际 {code} {gap_while_paused}"
    )
    ok("停写期间首个缺号同样受上限保护（未提前入账）")

    log("5/6", "恢复写盘（POST /api/write/resume）")
    code, resumed = request("POST", f"{base}/api/write/resume")
    assert code == 200, f"resume 返回 {code}: {resumed}"
    assert resumed.get("paused") is False
    ok("写盘闸门已打开")

    log("6/6", "暂收仍满时补入首个缺号，服务应边收边补、连续入账")
    code, gap_resp = request(
        "POST", f"{base}/api/readings",
        {"seq": next_seq, "temperature": temp_for(next_seq)},
    )
    assert code == 200, f"补首个缺号应被接受，实际 {code}: {gap_resp}"
    assert gap_resp.get("accounted") is True, f"首个缺号补入后应立即入账: {gap_resp}"
    expected_run = list(range(next_seq, staged_seqs[-1] + 1))
    assert gap_resp.get("committed_sequences") == expected_run, (
        f"应一次性连续入账 {expected_run}，实际 {gap_resp.get('committed_sequences')}"
    )
    ok(f"首个缺号 seq={next_seq} 被接受，并连续补入 {len(expected_run)} 条："
       f"{expected_run[0]}..{expected_run[-1]}")

    # Verify the official contiguous ledger and exact values.
    code, ledger = request("GET", f"{base}/api/readings?limit=100000")
    assert code == 200
    records = ledger.get("readings") or []
    expected_last = staged_seqs[-1]
    assert len(records) == expected_last, (
        f"正式记录应有 {expected_last} 条（编号 1..{expected_last}），实际 {len(records)}"
    )
    assert [r["seq"] for r in records] == list(range(1, expected_last + 1)), \
        "正式记录必须按编号连续增长"
    by_seq = {r["seq"]: r for r in records}
    for seq in expected_run:
        assert float(by_seq[seq]["temperature"]) == temp_for(seq), (
            f"seq={seq} 温度与上报不一致"
        )
    assert all(r.get("accounted") is True for r in records)
    ok(f"正式记录连续覆盖 1..{expected_last}，温度值与上报原样一致，全部已落盘")

    # Duplicate retransmission must be accounted exactly once.
    dup_seq = next_seq + 2
    before = len(records)
    code, dup = request(
        "POST", f"{base}/api/readings",
        {"seq": dup_seq, "temperature": temp_for(dup_seq)},
    )
    assert code == 200, f"重传返回 {code}: {dup}"
    assert dup.get("duplicate") is True, f"同号重传应标记 duplicate: {dup}"
    code, ledger2 = request("GET", f"{base}/api/readings?limit=100000")
    assert len(ledger2.get("readings") or []) == before, "同号重传不得新增记录"
    ok(f"同号重传 seq={dup_seq} 幂等返回，正式记录仍为 {before} 条（只入账一次）")

    code, st = request("GET", f"{base}/api/status")
    assert st.get("next_seq") == expected_last + 1
    assert st.get("staging_count") == 0
    assert st.get("paused") is False
    ok(f"状态核对通过：首个未入账号 = {st['next_seq']}，暂收区已清空")

    print("\n🎉 本地样例全部场景通过：暂停/未入账查询/上限退回/恢复补缺/连续入账/重传幂等")


def main() -> int:
    parser = argparse.ArgumentParser(description="暂停/恢复写盘本地样例")
    parser.add_argument(
        "--url",
        default=os.environ.get("BASE_URL"),
        help="已运行服务的基础地址（默认：自启一个隔离服务）",
    )
    args = parser.parse_args()

    proc: Optional[subprocess.Popen] = None
    data_dir: Optional[Path] = None
    log_path: Optional[Path] = None
    spawned = False
    try:
        if args.url:
            base = args.url.rstrip("/")
            wait_healthy(base)
        else:
            proc, base, data_dir, log_path = start_isolated_server()
            spawned = True
            print(f"   已启动隔离演示服务：{base}（数据目录 {data_dir}）")
        run_scenario(base)
        return 0
    except DemoFailure as exc:
        print(f"\n❌ 样例失败: {exc}", file=sys.stderr)
        if spawned and log_path is not None and log_path.exists():
            tail = log_path.read_text(errors="replace")[-3000:]
            print("\n--- 服务日志末尾 ---\n" + tail, file=sys.stderr)
        return 1
    except Exception as exc:  # noqa: BLE001
        print(f"\n❌ 样例异常: {exc!r}", file=sys.stderr)
        return 2
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        if spawned and data_dir is not None:
            # Keep the directory on failure for inspection; remove on success
            # is handled by caller return path is hard here, so always leave a
            # hint path and let OS temp cleanup handle it.
            print(f"   演示数据保留在: {data_dir}", flush=True)


if __name__ == "__main__":
    raise SystemExit(main())
