"""HTTP/1.1 + JSON baseline and the shared deterministic JSON API logic.

The same ``handle_api`` function backs both sides of the benchmark: the
HTTP server in this module and the Pulse handler in ``bench.bench``. That
keeps the comparison about the wire protocol, not about two different
applications. Stdlib only.
"""

from __future__ import annotations

import http.client
import json
import queue
import socket
import threading
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

SMALL_PATH = "/api/ping"
LARGE_PATH = "/api/large"
ECHO_PATH = "/api/echo"

# Target size for the large payload's JSON encoding, in bytes.
LARGE_PAYLOAD_TARGET_BYTES = 10 * 1024


def small_payload() -> dict[str, Any]:
    """Deterministic small JSON response body."""
    return {"ok": True, "service": "pulse-bench", "version": 1, "items": 3}


def large_payload() -> dict[str, Any]:
    """Deterministic ~10 KiB JSON response body.

    Repetitive, structured content (like a real list endpoint), so zlib
    compression on the Pulse side has something realistic to work on.
    The padding field is sized so the compact JSON encoding lands just
    over 10 KiB; the exact size is reported by the benchmark.
    """
    items = [
        {
            "id": i,
            "name": f"widget-{i:03d}",
            "category": "benchmark",
            "price_cents": 1000 + i,
            "in_stock": i % 3 != 0,
            "tags": ["pulse", "bench", "json"],
        }
        for i in range(64)
    ]
    payload: dict[str, Any] = {"ok": True, "count": len(items), "items": items, "pad": ""}
    base = len(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    pad_len = max(0, LARGE_PAYLOAD_TARGET_BYTES - base)
    # A repeating sentence compresses well, like real text fields do.
    sentence = "the quick brown fox jumps over the lazy dog. "
    payload["pad"] = (sentence * (pad_len // len(sentence) + 1))[:pad_len]
    return payload


def encode_json(obj: Any) -> bytes:
    """Canonical JSON encoding used by both sides of the benchmark."""
    return json.dumps(obj, separators=(",", ":"), sort_keys=True).encode("utf-8")


def handle_api(method: str, path: str, body: bytes = b"") -> tuple[int, dict[str, Any]]:
    """The shared JSON API. Returns (status, JSON-able object).

    Deterministic: same input, same output, no clocks, no randomness.
    Query strings are ignored.
    """
    route = path.split("?", 1)[0]
    method = method.upper()
    if route == SMALL_PATH and method == "GET":
        return 200, small_payload()
    if route == LARGE_PATH and method == "GET":
        return 200, large_payload()
    if route == ECHO_PATH and method == "POST":
        try:
            received = json.loads(body.decode("utf-8")) if body else None
        except (ValueError, UnicodeDecodeError):
            return 400, {"ok": False, "error": "invalid json"}
        return 200, {"ok": True, "received": received}
    if route in (SMALL_PATH, LARGE_PATH, ECHO_PATH):
        return 405, {"ok": False, "error": "method not allowed"}
    return 404, {"ok": False, "error": "not found", "path": route}


class _ApiHandler(BaseHTTPRequestHandler):
    # HTTP/1.1 + explicit Content-Length on every response = keep-alive.
    protocol_version = "HTTP/1.1"
    server_version = "PulseBenchHTTP/1.0"

    def setup(self) -> None:
        super().setup()
        # Without TCP_NODELAY, the small header writes interact with
        # Nagle + delayed ACK and add a ~40 ms stall per response on
        # localhost — that would measure TCP timers, not HTTP.
        self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    def _handle(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        status, obj = handle_api(self.command, self.path, body)
        payload = encode_json(obj)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    do_GET = _handle
    do_POST = _handle

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        pass  # benchmark output should stay readable


def make_http_server(host: str = "127.0.0.1", port: int = 0) -> ThreadingHTTPServer:
    """Create (but do not start) the baseline HTTP server.

    Serve it with ``serve_forever`` in a thread. ``port=0`` picks an
    ephemeral port; read the bound port from ``server.server_address``.
    """
    server = ThreadingHTTPServer((host, port), _ApiHandler)
    server.daemon_threads = True
    return server


class _NoDelayConnection(http.client.HTTPConnection):
    def connect(self) -> None:
        super().connect()
        if self.sock is not None:
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)


class HttpBaselineClient:
    """HTTP/1.1 client with a small keep-alive connection pool.

    ``request`` checks a connection out of the pool (creating one if the
    pool is empty and below ``pool_size``) and returns it afterwards, so
    sequential requests reuse a single connection and concurrent
    requests spread over at most ``pool_size`` connections. That pool
    size is the fairness knob versus Pulse's single multiplexed
    connection, and the benchmark reports it.
    """

    def __init__(self, host: str, port: int, pool_size: int = 10, timeout: float = 10.0):
        if pool_size < 1:
            raise ValueError("pool_size must be >= 1")
        self.host = host
        self.port = port
        self.pool_size = pool_size
        self.timeout = timeout
        self._pool: queue.Queue[http.client.HTTPConnection] = queue.Queue()
        self._created = 0
        self._lock = threading.Lock()
        self._closed = False

    def _acquire(self) -> http.client.HTTPConnection:
        try:
            return self._pool.get_nowait()
        except queue.Empty:
            pass
        with self._lock:
            if self._created < self.pool_size:
                self._created += 1
                return _NoDelayConnection(self.host, self.port, timeout=self.timeout)
        # Pool exhausted: wait for another request to return a connection.
        return self._pool.get(timeout=self.timeout)

    def _release(self, conn: http.client.HTTPConnection, reusable: bool) -> None:
        if reusable and not self._closed:
            self._pool.put(conn)
        else:
            conn.close()
            with self._lock:
                self._created -= 1

    def request(
        self, method: str, path: str, body: bytes | None = None
    ) -> tuple[int, bytes]:
        """One request; returns (status, response body bytes)."""
        conn = self._acquire()
        reusable = False
        try:
            headers = {"Accept": "application/json"}
            if body is not None:
                headers["Content-Type"] = "application/json"
            conn.request(method, path, body=body, headers=headers)
            response = conn.getresponse()
            data = response.read()  # read fully so the connection can be reused
            reusable = not response.will_close
            return response.status, data
        finally:
            self._release(conn, reusable)

    def request_many(self, requests: list[tuple[str, str]]) -> list[tuple[int, bytes]]:
        """Run requests concurrently (bounded by the connection pool)."""
        with ThreadPoolExecutor(max_workers=len(requests)) as executor:
            return list(executor.map(lambda r: self.request(r[0], r[1]), requests))

    def close(self) -> None:
        self._closed = True
        while True:
            try:
                conn = self._pool.get_nowait()
            except queue.Empty:
                return
            conn.close()
            with self._lock:
                self._created -= 1
