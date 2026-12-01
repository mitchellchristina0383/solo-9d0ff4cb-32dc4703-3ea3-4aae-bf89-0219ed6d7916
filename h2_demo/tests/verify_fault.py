#!/usr/bin/env python3
"""End-to-end verification for dual-download FAULT HANDLING via the Flask API.

Mirrors the web-page flows:

  Scenario A — single-path write fault (the "🧪 单路写盘故障演练" button
  sequence): reset -> arm one-shot write fault on file 0 -> start.
  Expects:
    * the faulted stream is marked ``error`` immediately with the write reason
      (the UI must not keep showing "downloading");
    * the same-name partial file written this attempt is removed;
    * its queued + later body bytes are discarded and window quota returned
      (pending back to 0, discarded counter > 0);
    * the OTHER file finishes on the same h2 connection and matches sha256;
    * a health check on the same connection returns {"status":"ok"};
    * received-but-unwritten file body never exceeds 64 KiB and no invariant
      violation is recorded.

  Scenario B — plain dual download after reset (no fault): both files complete
  and verify byte-for-byte, health works, peak <= 64 KiB.

Usage: verify_fault.py [base_url] [sample_dir] [download_dir]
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


def get_state():
    return call("/api/state", method="GET")


def wait_state(predicate, timeout=20, interval=0.05):
    deadline = time.monotonic() + timeout
    last = get_state()
    while time.monotonic() < deadline:
        last = get_state()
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


def watch_invariant(tag, sampled_max):
    s = get_state()
    sampled_max[0] = max(sampled_max[0], s["pending_file_bytes"])
    check(
        f"[{tag}] 已收未写文件正文 {s['pending_file_bytes']} B <= 64 KiB",
        s["pending_file_bytes"] <= LIMIT and not s["violations"],
        f"violations={s['violations']}",
    )
    return s


def scenario_a():
    print("\n== Scenario A: 单路写盘报错（故障注入，与网页一键演练同序列） ==")
    call("/api/reset")
    page = urllib.request.urlopen(BASE + "/", timeout=10).read().decode("utf-8", "replace")
    check("页面包含故障演练入口与故障注入 API 控件",
          "btn-fault-demo" in page and "/api/fault/" in page and "toggleFault" in page)

    armed = call("/api/fault/0", body={"armed": True})
    check("故障可在开始前武装（卡片显示 fault_armed）",
          armed["files"][0]["fault_armed"] is True and 0 in armed["faults_armed"])

    t0 = time.monotonic()
    started = call("/api/start")
    check("双路下载在同一 h2 连接上发起", started["connected"] and len(started["files"]) == 2)

    sampled_max = [0]
    err_state = None
    ok, state = wait_state(lambda s: s["files"][0]["status"] == "error", timeout=15)
    t_err = time.monotonic() - t0
    check("出错一路当场标记为 error（不再显示下载中）", ok,
          f"status={state['files'][0]['status']} after {t_err:.2f}s")
    if ok:
        err_state = state
        f0 = state["files"][0]
        check("错误信息包含写盘失败原因", "写盘失败" in f0["error"] and "injected disk write failure" in f0["error"],
              f0["error"])
        check("故障为一次性（触发后自动解除武装）", f0["fault_armed"] is False)
        check("失败流待写归零、丢弃计数 > 0（正文已丢弃并记账）",
              f0["pending"] == 0 and f0["discarded"] > 0,
              f"pending={f0['pending']} discarded={f0['discarded']}")
        check("出错路同名残件已删除（downloads/sample1.bin 不存在）",
              not os.path.exists(os.path.join(DOWNLOADS, "sample1.bin")))

    # The failure is marked instantly; the server then keeps pushing the dead
    # stream's body because its window was returned.  Wait for those bytes to be
    # discarded to the end of the stream.
    ok_drain, drain_state = wait_state(
        lambda s: s["files"][0]["received"] == FILE_SIZE or s["files"][0].get("ended"),
        timeout=15,
    )
    f0d = drain_state["files"][0]
    check("失败流随后收到的正文被丢弃式收完（received=128KiB 且 pending 仍为 0）",
          ok_drain and f0d["received"] == FILE_SIZE and f0d["pending"] == 0,
          f"received={f0d['received']} pending={f0d['pending']} ended={f0d.get('ended')}")

    # Keep sampling while the healthy stream finishes.
    ok1, state = wait_state(lambda s: s["files"][1]["status"] == "done", timeout=20)
    check("另一路在原连接上收完并完成", ok1,
          f"status={state['files'][1]['status']} received={state['files'][1]['received']}")
    f1 = state["files"][1]
    check("健康路收满 128 KiB", f1["received"] == FILE_SIZE, str(f1["received"]))
    check("健康路 sha256 与服务端校验一致", f1["sha_ok"] is True, f"sha_ok={f1['sha_ok']} error={f1['error']}")
    check("连接仍保持（未因单路故障断开）", state["connected"] is True)
    watch_invariant("A 健康路完成时", sampled_max)

    # Poll a little to catch any late invariant breach / writer death symptoms.
    for _ in range(10):
        time.sleep(0.1)
        s = get_state()
        sampled_max[0] = max(sampled_max[0], s["pending_file_bytes"])
        if s["violations"]:
            break
    check("故障全过程无 64 KiB 不变量违反", not state["violations"] and not get_state()["violations"],
          str(get_state()["violations"]))
    check(f"轮询采样待写峰值 {sampled_max[0]} B <= 64 KiB", sampled_max[0] <= LIMIT)
    check("引擎记录的待写峰值 <= 64 KiB", get_state()["peak_pending"] <= LIMIT,
          f"peak={get_state()['peak_pending']}")

    disk2 = os.path.join(DOWNLOADS, "sample2.bin")
    src2 = os.path.join(SAMPLES, "sample2.bin")
    check("另一路落盘文件与样例逐字节一致",
          os.path.isfile(disk2) and os.path.getsize(disk2) == FILE_SIZE
          and sha256(disk2) == sha256(src2))

    hc = call("/api/health")
    body = hc.get("result", {}).get("body", "")
    check("故障后健康检查从同一条连接正常返回",
          '"ok"' in body and "error" not in hc.get("result", {}), body.strip())
    check("健康检查后状态接口仍显示连接正常", hc.get("state", {}).get("connected") is True)

    return state


def scenario_b():
    print("\n== Scenario B: 重置后两路正常下载 ==")
    call("/api/reset")
    s = get_state()
    check("重置后故障武装清空、两路回到 idle",
          s["faults_armed"] == [] and all(f["status"] == "idle" for f in s["files"]),
          f"faults={s['faults_armed']} statuses={[f['status'] for f in s['files']]}")

    call("/api/start")
    ok, state = wait_state(lambda s: all(f["status"] == "done" for f in s["files"]), timeout=30)
    check("两路均在同一连接上收完", ok, str([(f["name"], f["status"]) for f in state["files"]]))
    check("两路 sha256 均与样例一致", all(f["sha_ok"] is True for f in state["files"]),
          str([(f["name"], f["sha_ok"], f["error"]) for f in state["files"]]))
    check("无 64 KiB 不变量违反", not state["violations"], str(state["violations"]))
    check(f"待写峰值 {state['peak_pending']} B <= 64 KiB", state["peak_pending"] <= LIMIT)
    check("合计已收未写最终归零", state["pending_file_bytes"] == 0)

    for name in ("sample1.bin", "sample2.bin"):
        a, b = os.path.join(SAMPLES, name), os.path.join(DOWNLOADS, name)
        check(f"正常下载 {name} 与样例逐字节一致",
              os.path.isfile(b) and os.path.getsize(b) == FILE_SIZE and sha256(a) == sha256(b))

    hc = call("/api/health")
    body = hc.get("result", {}).get("body", "")
    check("正常下载后健康检查正常返回", '"ok"' in body and "error" not in hc.get("result", {}), body.strip())


def main():
    print(f"== target {BASE}; samples={SAMPLES}; downloads={DOWNLOADS}")
    os.makedirs(DOWNLOADS, exist_ok=True)
    try:
        scenario_a()
        scenario_b()
    except Exception as exc:  # noqa: BLE001
        check("测试执行未抛异常", False, f"{type(exc).__name__}: {exc}")
        raise
    print("\n" + ("故障处理验证全部通过 ✔" if not failures else f"{len(failures)} 项失败: {failures}"))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
