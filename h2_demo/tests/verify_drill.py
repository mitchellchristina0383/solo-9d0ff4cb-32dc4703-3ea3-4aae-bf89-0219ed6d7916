#!/usr/bin/env python3
"""End-to-end drill verification through the Flask control API.

Checks:
  1. both files download over one h2 connection and match samples byte-for-byte;
  2. pausing one write does not stop the other stream;
  3. health checks return while a download is paused (and while both are paused);
  4. received-but-unwritten file body never exceeds 64 KiB, peak is reported;
  5. step mode can release receives one read at a time;
  6. resume flushes the remainder and sha256 still matches.

Usage: verify_drill.py [base_url] [sample_dir] [download_dir]
"""
import hashlib
import json
import os
import sys
import time
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
SAMPLES = sys.argv[2] if len(sys.argv) > 2 else os.environ.get("H2_SAMPLE_DIR", "/data/samples")
DOWNLOADS = sys.argv[3] if len(sys.argv) > 3 else os.environ.get("H2_DOWNLOAD_DIR", "/data/downloads")
LIMIT = 64 * 1024
FILE_SIZE = 128 * 1024

failures = []


def check(name, ok, detail=""):
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if detail else ""))
    if not ok:
        failures.append(name)


def call(path, method="POST", body=None):
    req = urllib.request.Request(
        BASE + path, method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"} if body is not None else {},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def wait_until(predicate, timeout=15, interval=0.1):
    deadline = time.monotonic() + timeout
    last = call("/api/state", method="GET")
    while time.monotonic() < deadline:
        last = call("/api/state", method="GET")
        if predicate(last):
            return True, last
        time.sleep(interval)
    return False, last


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(65536), b""):
            h.update(block)
    return h.hexdigest()


def assert_invariant(state, tag):
    check(
        f"[{tag}] 已收未写文件正文 {state['pending_file_bytes']} B <= 64 KiB",
        state["pending_file_bytes"] <= LIMIT and not state["violations"],
        f"violations={state['violations']}",
    )


def main():
    print(f"== target {BASE}; samples={SAMPLES}; downloads={DOWNLOADS}")
    call("/api/reset")
    state = call("/api/start")
    check("双路下载在同一条 h2 连接上发起", state["connected"] and len(state["files"]) == 2)

    # --- 1. pause stream 0 early, let stream 1 finish on its own ------------
    time.sleep(0.05)
    call("/api/pause/0")
    time.sleep(0.3)
    state = call("/api/state", method="GET")
    check("暂停生效：stream0 状态为 paused", state["files"][0]["paused"] is True)
    assert_invariant(state, "暂停 stream0 后")
    recv_frozen = state["files"][0]["received"]
    pending_frozen = state["files"][0]["pending"]
    time.sleep(1.2)
    state = call("/api/state", method="GET")
    check(
        "stream0 暂停后接收量被流控冻结（持续 1.2s 无新增 DATA）",
        state["files"][0]["received"] == recv_frozen,
        f"{recv_frozen} -> {state['files'][0]['received']}",
    )
    check("stream0 暂停后已收未写正文保留在内存（背压而非丢流）",
          state["files"][0]["pending"] == pending_frozen and pending_frozen > 0,
          f"pending={state['files'][0]['pending']}")
    assert_invariant(state, "冻结观测后")

    ok, state = wait_until(lambda s: s["files"][1]["status"] == "done")
    check("stream0 暂停期间 stream1 照常收完", ok,
          f"status={state['files'][1]['status']} received={state['files'][1]['received']}")
    check("stream1 收满 128 KiB", state["files"][1]["received"] == FILE_SIZE)
    check("stream1 sha256 与样例一致", state["files"][1]["sha_ok"] is True)
    assert_invariant(state, "stream1 完成时")

    # --- 2. health check while one stream is paused -------------------------
    res = call("/api/health")
    body = res["result"].get("body", "")
    check("暂停期间健康检查正常返回", '"ok"' in body and "error" not in res["result"], body.strip())
    assert_invariant(res["state"], "健康检查后")

    # --- 3. pause the second stream too, health still answers ---------------
    call("/api/pause/1")
    res = call("/api/health")
    body = res["result"].get("body", "")
    check("两路均暂停时健康检查仍正常返回（连接窗口预留）",
          '"ok"' in body and "error" not in res["result"], body.strip())
    assert_invariant(res["state"], "双暂停健康检查后")

    # --- 4. resume both, everything flushes and verifies --------------------
    call("/api/resume/0")
    call("/api/resume/1")
    ok, state = wait_until(lambda s: all(f["status"] == "done" for f in s["files"]))
    check("恢复后两份文件均写盘完成", ok, str([f["status"] for f in state["files"]]))
    check("两份文件 sha256 均与样例一致", all(f["sha_ok"] for f in state["files"]))
    assert_invariant(state, "全部完成时")

    for name in ("sample1.bin", "sample2.bin"):
        a, b = os.path.join(SAMPLES, name), os.path.join(DOWNLOADS, name)
        check(
            f"{name} 与样例逐字节一致",
            os.path.getsize(b) == FILE_SIZE and sha256(a) == sha256(b),
        )

    # --- 5. fresh run: step mode --------------------------------------------
    call("/api/reset")
    call("/api/mode", body={"step": True})
    call("/api/start")
    progressed = 0
    prev_total = -1
    for _ in range(60):
        call("/api/step")
        time.sleep(0.05)  # let the released read + drain complete
        state = call("/api/state", method="GET")
        total = sum(f["received"] for f in state["files"])
        if total > prev_total:
            progressed += 1
            prev_total = total
        assert_invariant(state, "分步收包")
        if all(f["status"] == "done" for f in state["files"]):
            break
    check("分步模式可逐步推进收包（至少观察到 5 次推进）", progressed >= 5, f"steps={progressed}")
    ok, state = wait_until(lambda s: all(f["status"] == "done" for f in s["files"]))
    check("分步模式下两份文件最终完成且校验一致",
          ok and all(f["sha_ok"] for f in state["files"]))

    # --- 6. pause/resume inside step mode, byte identity preserved ----------
    call("/api/reset")
    call("/api/mode", body={"step": True})
    call("/api/start")
    for _ in range(6):
        call("/api/step")
    call("/api/pause/0")
    for _ in range(6):
        call("/api/step")
    state = call("/api/state", method="GET")
    check("分步+暂停：stream0 停止写盘且 stream1 继续",
          state["files"][0]["paused"] and state["files"][1]["written"] > state["files"][0]["written"],
          f"w0={state['files'][0]['written']} w1={state['files'][1]['written']}")
    call("/api/mode", body={"step": False})
    call("/api/resume/0")
    # Give the reader loop one read cycle to leave its step-mode parking spot.
    time.sleep(0.5)
    ok, state = wait_until(lambda s: all(f["status"] == "done" for f in s["files"]),
                           timeout=30)
    check("恢复后全部完成，文件仍逐字节一致",
          ok and all(f["sha_ok"] for f in state["files"]),
          str([(f["status"], f["sha_ok"]) for f in state["files"]]))
    for name in ("sample1.bin", "sample2.bin"):
        a, b = os.path.join(SAMPLES, name), os.path.join(DOWNLOADS, name)
        check(f"二次演练 {name} 逐字节一致", sha256(a) == sha256(b))

    state = call("/api/state", method="GET")
    print(f"\n待写正文峰值（文件流）: {state['peak_pending']} B；含健康流: {state['peak_pending_total']} B；上限 65536 B")
    check("待写正文峰值未超 64 KiB", state["peak_pending"] <= LIMIT)

    print("\n" + ("全部通过 ✔" if not failures else f"{len(failures)} 项失败: {failures}"))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
