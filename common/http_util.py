"""Tiny stdlib JSON HTTP client + threaded server base."""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


class HttpError(Exception):
    def __init__(self, status: int, body: Any):
        super().__init__(f"HTTP {status}: {body}")
        self.status = status
        self.body = body


def http_json(method: str, url: str, body: Any = None,
              timeout: float = 15.0, headers: dict | None = None
              ) -> tuple[int, Any]:
    """Perform a JSON request. Returns ``(status, parsed_json)``.

    Network errors (connection refused / timeout) propagate as
    ``urllib.error.URLError`` / ``socket.timeout``.
    """
    data = None
    hdrs = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        hdrs["Content-Type"] = "application/json; charset=utf-8"
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method.upper())
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            status = resp.status
    except urllib.error.HTTPError as exc:  # 4xx/5xx still carry JSON
        raw = exc.read() or b""
        status = exc.code
    try:
        parsed = json.loads(raw.decode("utf-8")) if raw else None
    except (json.JSONDecodeError, UnicodeDecodeError):
        parsed = {"_raw": raw.decode("utf-8", "replace")}
    return status, parsed


def wait_for(url: str, predicate=None, timeout: float = 90.0,
             interval: float = 0.5, expect_status: int = 200) -> bool:
    """Poll a health URL until ``predicate(body)`` is truthy (or status ok)."""
    import time
    deadline = time.monotonic() + timeout
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            status, body = http_json("GET", url, timeout=3)
            if status == expect_status and (predicate is None or predicate(body)):
                return True
        except Exception as exc:  # noqa: BLE001 - startup race, keep polling
            last_err = exc
        time.sleep(interval)
    if last_err:
        print(f"[wait_for] {url} gave up: {last_err}", flush=True)
    return False


class JsonHandler(BaseHTTPRequestHandler):
    """Base handler with JSON helpers and permissive CORS for local tooling."""

    server_version = "GSBStorage/1.0"
    json_lock: threading.Lock | None = None

    def log_message(self, fmt: str, *args: Any) -> None:  # quieter logs
        import os
        if os.environ.get("HTTP_ACCESS_LOG", "0") == "1":
            super().log_message(fmt, *args)

    # -- response helpers ----------------------------------------------------

    def send_json(self, obj: Any, status: int = 200,
                  extra_headers: dict | None = None) -> None:
        data = json.dumps(obj, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET,POST,OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type,Authorization")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, str(v))
        self.end_headers()
        try:
            self.wfile.write(data)
        except BrokenPipeError:
            pass

    def send_text(self, text: str, status: int = 200,
                  content_type: str = "text/plain; charset=utf-8") -> None:
        data = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        try:
            self.wfile.write(data)
        except BrokenPipeError:
            pass

    def read_json(self) -> Any:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > 8 * 1024 * 1024:
            raise ValueError("request body too large")
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def do_OPTIONS(self) -> None:  # noqa: N802 - stdlib naming
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET,POST,OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type,Authorization")
        self.end_headers()


def start_server(handler_cls: type[BaseHTTPRequestHandler], host: str,
                 port: int) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((host, port), handler_cls)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, name=f"http-{port}",
                             daemon=True)
    thread.start()
    return server
