"""HTTP/2 (h2c, prior-knowledge) server for the slow-disk drill.

One connection carries multiple streams (two file downloads + health checks).
Flow control is left to h2: data is only sent while the stream/connection
windows granted by the client allow it, so a paused download cannot push the
client's buffered-but-unwritten body beyond its flow-control budget.
"""
from __future__ import annotations

import asyncio
import hashlib
import os
from typing import Dict

import h2.config
import h2.connection
import h2.events
import h2.exceptions

# 128 KiB sample files, split into 8 KiB DATA frames.
FILE_SIZE = 128 * 1024
CHUNK = 8 * 1024
SAMPLE_DIR = os.environ.get("H2_SAMPLE_DIR", "/data/samples")


def _sample_path(name: str) -> str:
    # name is already validated by the caller; keep a defensive guard.
    safe = os.path.basename(name)
    if safe not in ("sample1.bin", "sample2.bin"):
        raise KeyError(name)
    return os.path.join(SAMPLE_DIR, safe)


class H2Protocol(asyncio.Protocol):
    def __init__(self) -> None:
        config = h2.config.H2Configuration(
            client_side=False, header_encoding="utf-8"
        )
        self.conn = h2.connection.H2Connection(config=config)
        self.transport: asyncio.Transport | None = None
        # stream_id -> asyncio task pushing the response body
        self.tasks: Dict[int, asyncio.Task] = {}

    # ---- asyncio callbacks -------------------------------------------------
    def connection_made(self, transport: asyncio.Transport) -> None:
        self.transport = transport
        self.conn.initiate_connection()
        self._flush()

    def data_received(self, data: bytes) -> None:
        try:
            events = self.conn.receive_data(data)
        except h2.exceptions.ProtocolError:
            if self.transport:
                self.transport.close()
            return
        for event in events:
            if isinstance(event, h2.events.RequestReceived):
                self._handle_request(event)
            elif isinstance(event, h2.events.WindowUpdated):
                self._wake(event.stream_id)
            elif isinstance(event, h2.events.StreamReset):
                self._cancel(event.stream_id)
            elif isinstance(event, h2.events.ConnectionTerminated):
                if self.transport:
                    self.transport.close()
        self._flush()

    def connection_lost(self, exc) -> None:
        for task in list(self.tasks.values()):
            task.cancel()

    # ---- request handling --------------------------------------------------
    def _handle_request(self, event: h2.events.RequestReceived) -> None:
        stream_id = event.stream_id
        headers = {k.lower(): v for k, v in event.headers}
        path = headers.get(":path", "/")

        if path in ("/file/1", "/file/2"):
            name = "sample1.bin" if path == "/file/1" else "sample2.bin"
            self.tasks[stream_id] = asyncio.ensure_future(
                self._send_file(stream_id, name)
            )
        elif path == "/healthz":
            body = b'{"status":"ok"}\n'
            self.conn.send_headers(
                stream_id,
                [
                    (":status", "200"),
                    ("content-type", "application/json"),
                    ("content-length", str(len(body))),
                ],
            )
            self.conn.send_data(stream_id, body, end_stream=True)
        else:
            body = b"not found\n"
            self.conn.send_headers(
                stream_id,
                [
                    (":status", "404"),
                    ("content-length", str(len(body))),
                ],
            )
            self.conn.send_data(stream_id, body, end_stream=True)

    async def _send_file(self, stream_id: int, name: str) -> None:
        try:
            with open(_sample_path(name), "rb") as fh:
                data = fh.read()
            digest = hashlib.sha256(data).hexdigest()
            self.conn.send_headers(
                stream_id,
                [
                    (":status", "200"),
                    ("content-type", "application/octet-stream"),
                    ("content-length", str(len(data))),
                    ("x-sha256", digest),
                ],
            )
            self._flush()
            for offset in range(0, len(data), CHUNK):
                chunk = data[offset : offset + CHUNK]
                # Respect both the connection and the stream flow windows.
                while not self._can_send(stream_id, len(chunk)):
                    await self._wait_for_window(stream_id)
                end = offset + len(chunk) >= len(data)
                self.conn.send_data(stream_id, chunk, end_stream=end)
                self._flush()
        except Exception:
            # Cancel on client disconnect, missing sample, or h2 protocol errors.
            try:
                self.conn.reset_stream(stream_id)
            except Exception:
                pass
            self._flush()
        finally:
            self.tasks.pop(stream_id, None)

    # ---- flow-control helpers ----------------------------------------------
    def _can_send(self, stream_id: int, size: int) -> bool:
        return (
            self.conn.local_flow_control_window(stream_id) >= size
            and self.conn.max_outbound_frame_size >= size
        )

    def _waiters(self) -> Dict[int, set[asyncio.Future]]:
        if not hasattr(self, "_window_waiters"):
            self._window_waiters = {}
        return self._window_waiters

    async def _wait_for_window(self, stream_id: int) -> None:
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        self._waiters().setdefault(stream_id, set()).add(fut)
        try:
            await fut
        finally:
            self._waiters().get(stream_id, set()).discard(fut)

    def _wake(self, stream_id: int | None) -> None:
        waiters = self._waiters()
        if stream_id and stream_id in waiters:
            for fut in waiters.pop(stream_id):
                if not fut.done():
                    fut.set_result(None)
        if stream_id in (None, 0):
            # Connection-level window: every stalled stream may retry.
            for sid in list(waiters):
                for fut in waiters.pop(sid):
                    if not fut.done():
                        fut.set_result(None)

    def _cancel(self, stream_id: int) -> None:
        task = self.tasks.pop(stream_id, None)
        if task:
            task.cancel()

    def _flush(self) -> None:
        if self.transport:
            data = self.conn.data_to_send()
            if data:
                self.transport.write(data)


async def _serve(host: str, port: int) -> None:
    loop = asyncio.get_running_loop()
    server = await loop.create_server(H2Protocol, host, port)
    print(f"[h2_server] listening on {host}:{port} (h2c prior knowledge)")
    async with server:
        await server.serve_forever()


def main() -> None:
    host = os.environ.get("H2_HOST", "0.0.0.0")
    port = int(os.environ.get("H2_PORT", "9000"))
    asyncio.run(_serve(host, port))


if __name__ == "__main__":
    main()
