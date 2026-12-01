"""HTTP/2 client engine for the slow-disk multiplexing drill.

A single h2c connection carries two 128 KiB file downloads plus on-demand
health-check streams.  The browser only talks to the Flask control API; this
engine is the thing that actually speaks HTTP/2.

Back-pressure model
-------------------
* The client advertises a per-stream initial window of 28672 bytes and leaves
  the connection window at the h2 default of 65535.  Two file streams can
  therefore have at most 28672 + 28672 = 57344 bytes of file body in flight,
  leaving >= 8191 bytes of connection window for health responses.
* DATA frames are buffered per stream in memory ("received, not written").
  h2's ``acknowledge_received_data`` (which emits WINDOW_UPDATE) is only called
  once the bytes have actually been flushed to disk.  A paused stream thus
  stops earning more window and the server stalls on that stream alone while
  the other stream and health checks keep flowing.
* The hard invariant -- total received-but-unwritten *file* body <= 64 KiB --
  is asserted on every DATA event and exposed in the UI together with the
  observed peak.
"""
from __future__ import annotations

import asyncio
import hashlib
import os
import time
from collections import deque
from dataclasses import dataclass, field
from threading import Thread
from typing import Optional

import h2.config
import h2.connection
import h2.events
import h2.exceptions

LIMIT = 64 * 1024                 # hard invariant: unwritten file body cap
STREAM_WINDOW = 28 * 1024        # per-stream initial window (2 streams <= 56 KiB)
READ_CHUNK = 65535
FILES = (
    ("/file/1", "sample1.bin"),
    ("/file/2", "sample2.bin"),
)


@dataclass
class Stream:
    sid: int
    kind: str                     # "file" | "health"
    name: str = ""
    path: str = ""
    queue: deque = field(default_factory=deque)
    paused: bool = False
    ended: bool = False
    received: int = 0
    written: int = 0
    content_length: Optional[int] = None
    want_sha: Optional[str] = None
    got_sha: Optional[str] = None
    status: str = "idle"         # idle|running|paused|done|error
    error: str = ""
    fh = None
    done_at: Optional[float] = None

    @property
    def pending(self) -> int:
        return self.received - self.written


class H2Engine:
    def __init__(self, host: str, port: int, download_dir: str) -> None:
        self.host, self.port = host, port
        self.download_dir = download_dir
        os.makedirs(download_dir, exist_ok=True)
        self._loop = asyncio.new_event_loop()
        self._thread = Thread(target=self._run_loop, name="h2-engine", daemon=True)
        self._thread.start()
        self._submit(self._init()).result(timeout=10)

    # ---- threading helpers ------------------------------------------------
    def _run_loop(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.run_forever()

    def _submit(self, coro) -> asyncio.Future:
        return asyncio.run_coroutine_threadsafe(coro, self._loop)

    def call(self, coro, timeout: float = 15):
        return self._submit(coro).result(timeout=timeout)

    # ---- engine state (only touched on the engine loop) -------------------
    async def _init(self) -> None:
        self.alive = True
        self.conn: Optional[h2.connection.H2Connection] = None
        self.reader = None
        self.writer = None
        self.streams: dict[int, Stream] = {}
        self.file_ids: list[int] = []
        self.started = False
        self.step_mode = False
        self.step_gate = asyncio.Event()
        self.wake = asyncio.Event()
        self.peak_pending = 0                 # file bodies only
        self.peak_pending_total = 0           # incl. health bodies
        self.violations: list[str] = []
        self.events_log: list[str] = []
        self.reader_task = None
        self.writer_task = self._loop.create_task(self._writer_loop())
        self.connected = False

    def _log(self, msg: str) -> None:
        self.events_log.append(f"{time.strftime('%H:%M:%S')} {msg}")
        self.events_log = self.events_log[-40:]

    # ---- connection --------------------------------------------------------
    async def _connect(self) -> None:
        if self.connected:
            return
        try:
            self.reader, self.writer = await asyncio.open_connection(self.host, self.port)
        except OSError:
            # Do not leave half-initialised state behind; the next control
            # request will retry the connection from scratch.
            self.reader = self.writer = None
            raise
        config = h2.config.H2Configuration(
            client_side=True, header_encoding="utf-8"
        )
        self.conn = h2.connection.H2Connection(config=config)
        self.conn.initiate_connection()
        # h2 emits WINDOW_UPDATE automatically by default, which would defeat
        # the disk-write back-pressure. Take manual control: window is returned
        # only from _drain() after data has been fsync'ed (health streams ack
        # immediately in _dispatch, their payloads stay out of the 64 KiB cap).
        self.conn.auto_flow_control = False
        self.conn.update_settings(
            {h2.settings.SettingCodes.INITIAL_WINDOW_SIZE: STREAM_WINDOW}
        )
        await self._flush()
        self.connected = True
        self.reader_task = self._loop.create_task(self._reader_loop())
        self._log(f"HTTP/2 连接已建立 {self.host}:{self.port}，流初始窗口 {STREAM_WINDOW}")

    async def _flush(self) -> None:
        if self.writer is None:
            return
        data = self.conn.data_to_send()
        if data:
            self.writer.write(data)
            await self.writer.drain()

    # ---- public control API ------------------------------------------------
    async def start_downloads(self) -> None:
        await self._connect()
        if self.started:
            return
        for path, name in FILES:
            sid = self.conn.get_next_available_stream_id()
            st = Stream(sid=sid, kind="file", name=name, path=path, status="running")
            self.streams[sid] = st
            self.file_ids.append(sid)
            self.conn.send_headers(
                sid,
                [
                    (":method", "GET"),
                    (":path", path),
                    (":scheme", "http"),
                    (":authority", f"{self.host}:{self.port}"),
                ],
            )
        await self._flush()
        self.started = True
        self._log("已在同一连接上发起两份 128 KiB 下载")

    async def set_paused(self, index: int, paused: bool) -> None:
        sid = self.file_ids[index]
        st = self.streams[sid]
        st.paused = paused
        st.status = "paused" if paused else ("done" if st.ended and st.pending == 0 else "running")
        self._log(f"{st.name} {'暂停写盘' if paused else '恢复写盘'}（流 {sid}）")
        self.wake.set()

    async def health_check(self) -> dict:
        await self._connect()
        sid = self.conn.get_next_available_stream_id()
        st = Stream(sid=sid, kind="health", name=f"health-{sid}", path="/healthz",
                    status="running")
        self.streams[sid] = st
        fut = self._loop.create_future()
        st.future = fut  # type: ignore[attr-defined]
        self.conn.send_headers(
            sid,
            [
                (":method", "GET"),
                (":path", "/healthz"),
                (":scheme", "http"),
                (":authority", f"{self.host}:{self.port}"),
            ],
        )
        await self._flush()
        self._log(f"下载途中发送健康检查（流 {sid}）")
        try:
            body = await asyncio.wait_for(fut, timeout=5)
            return {"stream": sid, "body": body.decode("utf-8", "replace")}
        except asyncio.TimeoutError:
            return {"stream": sid, "body": "", "error": "timeout"}

    async def set_mode(self, step: bool) -> None:
        self.step_mode = step
        if step:
            # Start parked; each /api/step releases exactly one read.
            self.step_gate.clear()
        else:
            self.step_gate.set()
        self._log("收包模式：分步" if step else "收包模式：连续")

    async def step_once(self) -> None:
        if not self.step_mode:
            return
        self.step_gate.set()  # reader performs exactly one read then parks

    async def reset(self) -> None:
        if self.reader_task:
            self.reader_task.cancel()
        self.writer_task.cancel()
        if self.writer:
            try:
                self.conn.close_connection()
                await self._flush()
            except Exception:
                pass
            self.writer.close()
            try:
                await self.writer.wait_closed()
            except Exception:
                pass
            self.writer = None
            self.reader = None
        for st in self.streams.values():
            if st.fh:
                st.fh.close()
        for _, name in FILES:
            try:
                os.remove(os.path.join(self.download_dir, name))
            except FileNotFoundError:
                pass
        await self._init()
        self._log("已重置：连接关闭、下载文件删除、计数清零")

    # ---- reader ------------------------------------------------------------
    async def _reader_loop(self) -> None:
        while self.alive and self.connected:
            if self.step_mode:
                # Park until the web UI releases exactly one read.
                self.step_gate.clear()
                await self.step_gate.wait()
            try:
                data = await asyncio.wait_for(
                    self.reader.read(READ_CHUNK), timeout=1.0
                )
            except asyncio.TimeoutError:
                continue
            except (ConnectionError, OSError):
                self.connected = False
                self._log("连接已断开")
                break
            if not data:
                self.connected = False
                break
            try:
                events = self.conn.receive_data(data)
            except h2.exceptions.ProtocolError as exc:
                self._log(f"协议错误: {exc}")
                self.connected = False
                break
            for ev in events:
                self._dispatch(ev)
            await self._flush()
            self.wake.set()

    def _dispatch(self, event) -> None:
        if isinstance(event, h2.events.ResponseReceived):
            st = self.streams.get(event.stream_id)
            if not st:
                return
            headers = {k.lower(): v for k, v in event.headers}
            if ":status" in headers and headers[":status"] != "200":
                st.status, st.error = "error", f"HTTP {headers[':status']}"
            if "content-length" in headers:
                st.content_length = int(headers["content-length"])
            if "x-sha256" in headers:
                st.want_sha = headers["x-sha256"]
        elif isinstance(event, h2.events.DataReceived):
            st = self.streams.get(event.stream_id)
            if not st:
                return
            st.queue.append(event.data)
            st.received += len(event.data)
            if st.kind == "health":
                # Health payloads are tiny (< 64 KiB limit): keep the body for
                # the caller and return the flow-control window immediately.
                st._body = getattr(st, "_body", b"") + event.data  # type: ignore[attr-defined]
                st.queue.popleft()
                try:
                    self.conn.acknowledge_received_data(len(event.data), st.sid)
                except Exception:
                    pass
                return
            # File streams: flow-control WINDOW_UPDATE is deferred until disk write.
            file_pending = sum(s.pending for s in self.streams.values() if s.kind == "file")
            total_pending = sum(s.pending for s in self.streams.values())
            self.peak_pending = max(self.peak_pending, file_pending)
            self.peak_pending_total = max(self.peak_pending_total, total_pending)
            if file_pending > LIMIT:
                self.violations.append(
                    f"stream {st.sid}: unwritten file body {file_pending} > {LIMIT}"
                )
        elif isinstance(event, h2.events.StreamEnded):
            st = self.streams.get(event.stream_id)
            if st:
                st.ended = True
        elif isinstance(event, h2.events.StreamReset):
            st = self.streams.get(event.stream_id)
            if st:
                st.status, st.error = "error", "stream reset by peer"
        elif isinstance(event, h2.events.ConnectionTerminated):
            self.connected = False
            self._log("对端终止了连接")

    # ---- writer ------------------------------------------------------------
    async def _writer_loop(self) -> None:
        while self.alive:
            try:
                await asyncio.wait_for(self.wake.wait(), timeout=0.25)
            except asyncio.TimeoutError:
                pass
            self.wake.clear()
            for st in list(self.streams.values()):
                await self._drain(st)

    async def _drain(self, st: Stream) -> None:
        if st.kind == "file" and st.paused:
            return
        wrote_any = False
        while st.queue and not (st.kind == "file" and st.paused):
            chunk = st.queue.popleft()
            if st.kind == "file":
                if st.fh is None:
                    st.fh = open(os.path.join(self.download_dir, st.name), "wb")
                st.fh.write(chunk)
                st.fh.flush()
                os.fsync(st.fh.fileno())
            st.written += len(chunk)
            try:
                # Only now do we return flow-control window to the server.
                self.conn.acknowledge_received_data(len(chunk), st.sid)
            except Exception:
                pass
            wrote_any = True
        if wrote_any:
            await self._flush()
        if st.ended and not st.queue and st.status not in ("done", "error"):
            if st.fh:
                st.fh.close()
                st.fh = None
            if st.kind == "file":
                st.got_sha = self._sha256(os.path.join(self.download_dir, st.name))
                if st.want_sha and st.got_sha != st.want_sha:
                    st.status, st.error = "error", "sha256 mismatch"
                elif st.content_length and st.written != st.content_length:
                    st.status, st.error = "error", "length mismatch"
                else:
                    st.status = "done"
                st.done_at = time.time()
                self._log(f"{st.name} 写盘完成，sha256 {'一致' if st.status == 'done' else '不一致'}")
            else:
                st.status = "done"
                st.done_at = time.time()
                fut = getattr(st, "future", None)
                if fut and not fut.done():
                    fut.set_result(getattr(st, "_body", b""))

    @staticmethod
    def _sha256(path: str) -> str:
        h = hashlib.sha256()
        with open(path, "rb") as fh:
            for block in iter(lambda: fh.read(65536), b""):
                h.update(block)
        return h.hexdigest()

    # ---- snapshot for the UI -----------------------------------------------
    def snapshot(self) -> dict:
        def build() -> dict:
            file_streams = [self.streams[i] for i in self.file_ids]
            return {
                "connected": self.connected,
                "started": self.started,
                "step_mode": self.step_mode,
                "limit": LIMIT,
                "stream_window": STREAM_WINDOW,
                "pending_file_bytes": sum(s.pending for s in file_streams),
                "peak_pending": self.peak_pending,
                "peak_pending_total": self.peak_pending_total,
                "violations": list(self.violations),
                "events": list(reversed(self.events_log)),
                "files": [
                    {
                        "name": s.name,
                        "stream": s.sid,
                        "status": s.status,
                        "paused": s.paused,
                        "received": s.received,
                        "written": s.written,
                        "pending": s.pending,
                        "content_length": s.content_length,
                        "sha_ok": (s.got_sha == s.want_sha) if s.got_sha else None,
                        "sha256": s.got_sha,
                        "error": s.error,
                    }
                    for s in file_streams
                ],
            }
        return self._submit(_coro(build)).result(timeout=5)


def _coro(fn):
    """Run a plain sync function on the engine loop."""
    async def wrapper():
        return fn()
    return wrapper()
