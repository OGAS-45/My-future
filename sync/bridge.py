"""Loopback HTTP bridge: browser localStorage outbox -> local sync store."""

from __future__ import annotations

import json
import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .store import Store

LOGGER = logging.getLogger("myfuture_sync.bridge")


def make_handler(store: Store, wake_event: threading.Event | None = None):
    class Handler(BaseHTTPRequestHandler):
        server_version = "MyFutureBridge/1.0"

        def log_message(self, fmt: str, *args: Any) -> None:  # keep logs quiet
            LOGGER.debug("bridge: " + fmt, *args)

        def _cors(self) -> None:
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")
            self.send_header("Cache-Control", "no-store")

        def _send_json(self, status: int, payload: dict[str, Any]) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self._cors()
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_OPTIONS(self) -> None:  # noqa: N802
            self.send_response(204)
            self._cors()
            self.end_headers()

        def do_GET(self) -> None:  # noqa: N802
            if self.path.split("?", 1)[0] in ("/health", "/api/health"):
                self._send_json(200, {"ok": True})
                return
            if self.path.split("?", 1)[0] == "/api/status":
                self._send_json(
                    200,
                    store.sync_response(),
                )
                return
            self._send_json(404, {"ok": False, "error": "not found"})

        def do_POST(self) -> None:  # noqa: N802
            if self.path.split("?", 1)[0] == "/api/sync":
                generation = store.request_pull()
                if wake_event: wake_event.set()
                self._send_json(200, {**store.sync_response(), 'requested_pull_generation':generation})
                return
            if self.path.split("?", 1)[0] == "/api/retry":
                retried = store.retry_failed()
                store.request_pull()
                if wake_event: wake_event.set()
                self._send_json(200, {**store.sync_response(), "retried": retried})
                return
            if self.path.split("?", 1)[0] != "/api/queue":
                self._send_json(404, {"ok": False, "error": "not found"})
                return
            try:
                length = int(self.headers.get("Content-Length") or "0")
            except ValueError:
                length = 0
            if length <= 0 or length > 10 * 1024 * 1024:
                self._send_json(400, {"ok": False, "error": "invalid request body size"})
                return
            try:
                raw = self.rfile.read(length)
                body = json.loads(raw.decode("utf-8"))
            except Exception:
                self._send_json(400, {"ok": False, "error": "invalid JSON"})
                return
            outbox = body.get("outbox") if isinstance(body, dict) else None
            if not isinstance(outbox, list):
                self._send_json(400, {"ok": False, "error": "outbox must be an array"})
                return
            try:
                inserted = store.ingest_outbox(outbox)
                if inserted and wake_event: wake_event.set()
            except ValueError as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
                return
            self._send_json(
                200,
                {**store.sync_response(), "accepted": inserted},
            )

    return Handler


class BridgeServer:
    def __init__(self, store: Store, host: str = "127.0.0.1", port: int = 8765, wake_event: threading.Event | None = None):
        self.httpd = ThreadingHTTPServer((host, port), make_handler(store, wake_event))
        self.thread = threading.Thread(
            target=self.httpd.serve_forever, name="myfuture-bridge", daemon=True
        )

    @property
    def port(self) -> int:
        return int(self.httpd.server_address[1])

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=3)
