"""Flask control panel for the slow-disk HTTP/2 multiplexing drill.

The browser itself cannot expose per-stream flow control / pause semantics, so
Flask serves the page and a small JSON control API.  All HTTP/2 traffic runs
between :mod:`app.engine` (a single h2c client connection) and the h2 server.
"""
from __future__ import annotations

import os

from flask import Flask, jsonify, render_template, request

from .engine import H2Engine

H2_HOST = os.environ.get("H2_SERVER_HOST", "127.0.0.1")
H2_PORT = int(os.environ.get("H2_SERVER_PORT", "9000"))
DOWNLOAD_DIR = os.environ.get("H2_DOWNLOAD_DIR", "/data/downloads")

app = Flask(__name__)
engine = H2Engine(H2_HOST, H2_PORT, DOWNLOAD_DIR)


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/state")
def state():
    return jsonify(engine.snapshot())


@app.post("/api/start")
def start():
    engine.call(engine.start_downloads())
    return jsonify(engine.snapshot())


@app.post("/api/pause/<int:index>")
def pause(index):
    engine.call(engine.set_paused(index, True))
    return jsonify(engine.snapshot())


@app.post("/api/resume/<int:index>")
def resume(index):
    engine.call(engine.set_paused(index, False))
    return jsonify(engine.snapshot())


@app.post("/api/fault/<int:index>")
def fault(index):
    """Arm/disarm the one-shot write-fault injection for file index 0/1."""
    body = request.get_json(silent=True) or {}
    armed = bool(body.get("armed", True))
    if index not in (0, 1):
        return jsonify({"error": "ValueError", "detail": "file index must be 0 or 1"}), 400
    engine.call(engine.set_fault(index, armed))
    return jsonify(engine.snapshot())


@app.post("/api/health")
def health():
    result = engine.call(engine.health_check())
    return jsonify({"result": result, "state": engine.snapshot()})


@app.post("/api/mode")
def mode():
    step = bool(request.json.get("step", False)) if request.is_json else False
    engine.call(engine.set_mode(step))
    return jsonify(engine.snapshot())


@app.post("/api/step")
def step():
    engine.call(engine.step_once())
    return jsonify(engine.snapshot())


@app.post("/api/reset")
def reset():
    engine.call(engine.reset(), timeout=20)
    return jsonify(engine.snapshot())


@app.errorhandler(Exception)
def _json_errors(exc):
    # Keep the control API JSON-only so the web UI never has to parse HTML
    # error pages (e.g. h2 server temporarily unreachable).
    if isinstance(exc, KeyboardInterrupt):
        raise exc
    app.logger.exception("control API error")
    return jsonify({"error": exc.__class__.__name__, "detail": str(exc)}), 500


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000)
