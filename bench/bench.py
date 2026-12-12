"""Pulse vs HTTP/1.1+JSON benchmark (Slice C, issue #3).

Same deterministic JSON API logic (``bench.http_baseline.handle_api``)
served over two wire protocols on localhost:

1. Single small GET latency — warmup, then sequential samples,
   median + p95.
2. Concurrent requests — Pulse multiplexes them over one connection
   (``request_many``); HTTP spreads them over a small keep-alive
   connection pool (size reported, see methodology fairness note).
3. Bytes on the wire — both protocols run a fixed request count
   through a counting TCP proxy, so handshake/preface, headers and
   framing are all included.
4. Larger payload (~10 KiB JSON) — latency + bytes, which is where
   Pulse's negotiated zlib compression should show up.

Pulse is coded against the public API in CONTRACT.md (slice A). If the
``pulse`` package is not importable yet, the HTTP side still runs and
the Pulse entries are reported as unavailable with the reason — the
benchmark never fabricates Pulse numbers.

Usage: ``python3 -m bench.bench [--quick] [--out bench/results.json]``
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import platform
import socket
import statistics
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional

from .http_baseline import (
    LARGE_PATH,
    SMALL_PATH,
    HttpBaselineClient,
    encode_json,
    handle_api,
    large_payload,
    make_http_server,
    small_payload,
)

HOST = "127.0.0.1"
DEFAULT_HTTP_POOL_SIZE = 10


# --------------------------------------------------------------------------
# Statistics helpers
# --------------------------------------------------------------------------

def percentile(samples: list[float], pct: float) -> float:
    """Percentile via linear interpolation between closest ranks.

    ``pct`` is in [0, 100]. Empty input raises ValueError.
    """
    if not samples:
        raise ValueError("percentile of empty sample set")
    if not 0.0 <= pct <= 100.0:
        raise ValueError("pct must be within [0, 100]")
    ordered = sorted(samples)
    if len(ordered) == 1:
        return ordered[0]
    rank = (pct / 100.0) * (len(ordered) - 1)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return ordered[int(rank)]
    fraction = rank - low
    return ordered[low] * (1.0 - fraction) + ordered[high] * fraction


def summarize_ms(samples_ms: list[float]) -> dict[str, float]:
    """Summary stats for a list of millisecond samples."""
    if not samples_ms:
        raise ValueError("summarize_ms of empty sample set")
    return {
        "samples": len(samples_ms),
        "median_ms": round(statistics.median(samples_ms), 4),
        "p95_ms": round(percentile(samples_ms, 95), 4),
        "mean_ms": round(statistics.fmean(samples_ms), 4),
        "min_ms": round(min(samples_ms), 4),
        "max_ms": round(max(samples_ms), 4),
    }


# --------------------------------------------------------------------------
# Counting TCP proxy (bytes-on-wire measurement for both protocols)
# --------------------------------------------------------------------------

class CountingProxy:
    """Threaded TCP proxy that counts bytes in both directions.

    Listens on an ephemeral localhost port and forwards to a target
    host/port. Counts include everything on the wire: Pulse preface +
    SETTINGS + frame headers, HTTP request/response headers, the lot.
    Supports multiple simultaneous connections (HTTP pool).
    """

    def __init__(self, target_host: str, target_port: int, host: str = HOST):
        self.target_host = target_host
        self.target_port = target_port
        self.host = host
        self.port: Optional[int] = None
        self.client_to_server_bytes = 0
        self.server_to_client_bytes = 0
        self._lock = threading.Lock()
        self._listener: Optional[socket.socket] = None
        self._sockets: set[socket.socket] = set()
        self._threads: list[threading.Thread] = []
        self._closed = False

    def start(self) -> int:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((self.host, 0))
        listener.listen(64)
        listener.settimeout(0.2)
        self._listener = listener
        self.port = listener.getsockname()[1]
        thread = threading.Thread(target=self._accept_loop, daemon=True)
        thread.start()
        self._threads.append(thread)
        return self.port

    def _accept_loop(self) -> None:
        assert self._listener is not None
        while not self._closed:
            try:
                client_sock, _ = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            try:
                upstream = socket.create_connection(
                    (self.target_host, self.target_port), timeout=10.0
                )
                for sock in (client_sock, upstream):
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                client_sock.close()
                continue
            with self._lock:
                self._sockets.add(client_sock)
                self._sockets.add(upstream)
            for src, dst, direction in (
                (client_sock, upstream, "c2s"),
                (upstream, client_sock, "s2c"),
            ):
                t = threading.Thread(
                    target=self._pump, args=(src, dst, direction), daemon=True
                )
                t.start()
                self._threads.append(t)

    def _pump(self, src: socket.socket, dst: socket.socket, direction: str) -> None:
        try:
            while True:
                data = src.recv(65536)
                if not data:
                    break
                with self._lock:
                    if direction == "c2s":
                        self.client_to_server_bytes += len(data)
                    else:
                        self.server_to_client_bytes += len(data)
                dst.sendall(data)
        except OSError:
            pass
        finally:
            for sock in (src, dst):
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def counts(self) -> dict[str, int]:
        with self._lock:
            c2s, s2c = self.client_to_server_bytes, self.server_to_client_bytes
        return {
            "client_to_server_bytes": c2s,
            "server_to_client_bytes": s2c,
            "total_bytes": c2s + s2c,
        }

    def wait_settled(self, quiet_s: float = 0.05, timeout_s: float = 2.0) -> dict[str, int]:
        """Wait until byte counts stop changing, then return them.

        Used after closing a client so trailing frames (e.g. GOAWAY)
        are counted before the snapshot.
        """
        deadline = time.monotonic() + timeout_s
        last = self.counts()["total_bytes"]
        stable_since = time.monotonic()
        while time.monotonic() < deadline:
            time.sleep(0.01)
            current = self.counts()["total_bytes"]
            if current != last:
                last = current
                stable_since = time.monotonic()
            elif time.monotonic() - stable_since >= quiet_s:
                break
        return self.counts()

    def close(self) -> None:
        self._closed = True
        if self._listener is not None:
            try:
                self._listener.close()
            except OSError:
                pass
        with self._lock:
            sockets = list(self._sockets)
        for sock in sockets:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass


# --------------------------------------------------------------------------
# Pulse access via the CONTRACT.md public API (slice A)
# --------------------------------------------------------------------------

class PulseUnavailable(RuntimeError):
    """Raised when the pulse package / its public API is not usable."""


def load_pulse() -> dict[str, Any]:
    """Import slice A's public API per CONTRACT.md.

    Raises PulseUnavailable with a human-readable reason instead of
    letting ImportError escape, so --help and the HTTP side work in a
    clone where slice A has not landed yet.
    """
    try:
        from pulse.client import PulseClient
        from pulse.server import PulseServer
    except Exception as exc:  # ImportError or a broken partial package
        raise PulseUnavailable(f"pulse package not importable: {exc!r}") from exc
    api: dict[str, Any] = {"PulseClient": PulseClient, "PulseServer": PulseServer}
    # Optional helpers named in the contract; tolerate absence.
    try:
        from pulse.server import json_response

        api["json_response"] = json_response
    except Exception:
        api["json_response"] = None
    try:
        from pulse.server import Response

        api["Response"] = Response
    except Exception:
        api["Response"] = None
    return api


def pulse_available() -> tuple[bool, str]:
    try:
        load_pulse()
    except PulseUnavailable as exc:
        return False, str(exc)
    return True, ""


def _discover_port(server: Any, start_result: Any) -> Optional[int]:
    """Find the bound port of a started PulseServer.

    CONTRACT.md fixes ``await server.start(host, port)`` but does not
    name a port attribute, so accept the plausible shapes: start()
    returning the port, a ``port``/``server_port`` attribute, or an
    underlying asyncio server with ``sockets``.
    """
    if isinstance(start_result, int) and start_result > 0:
        return start_result
    for candidate in (server, start_result):
        if candidate is None:
            continue
        for attr in ("port", "server_port", "bound_port"):
            value = getattr(candidate, attr, None)
            if isinstance(value, int) and value > 0:
                return value
        for attr in ("_server", "_srv", "server"):
            inner = getattr(candidate, attr, None)
            sockets = getattr(inner, "sockets", None)
            if sockets:
                return sockets[0].getsockname()[1]
        sockets = getattr(candidate, "sockets", None)
        if sockets:
            return sockets[0].getsockname()[1]
    return None


def _make_pulse_handler(api: dict[str, Any]) -> Callable[..., Any]:
    async def handler(request: Any) -> Any:
        status, obj = handle_api(request.method, request.path, request.body or b"")
        if api.get("json_response") is not None:
            return api["json_response"](obj, status=status)
        if api.get("Response") is not None:
            return api["Response"](
                status=status,
                headers={"content-type": "application/json"},
                body=encode_json(obj),
            )
        raise PulseUnavailable("pulse.server exposes neither json_response nor Response")

    return handler


class PulseBenchServer:
    """Context manager-ish wrapper around slice A's PulseServer."""

    def __init__(self, api: dict[str, Any]):
        self._api = api
        self._server: Any = None
        self.port: Optional[int] = None

    async def start(self) -> int:
        self._server = self._api["PulseServer"](_make_pulse_handler(self._api))
        result = await self._server.start(HOST, 0)
        self.port = _discover_port(self._server, result)
        if self.port is None:
            await self.close()
            raise PulseUnavailable(
                "could not determine PulseServer bound port "
                "(start() return value / port attribute / sockets); "
                "see CONTRACT.md API assumptions in bench/bench.py"
            )
        return self.port

    async def close(self) -> None:
        if self._server is not None:
            await self._server.close()
            self._server = None


def _check_response(status: int, body: bytes, path: str) -> None:
    if status != 200:
        raise RuntimeError(f"unexpected status {status} for {path}")
    parsed = json.loads(body.decode("utf-8"))
    if not parsed.get("ok"):
        raise RuntimeError(f"unexpected payload for {path}: {parsed!r}")


# --------------------------------------------------------------------------
# Scenarios
# --------------------------------------------------------------------------

def http_latency(client: HttpBaselineClient, path: str, warmup: int, samples: int) -> dict:
    for _ in range(warmup):
        status, body = client.request("GET", path)
        _check_response(status, body, path)
    timings = []
    for _ in range(samples):
        start = time.perf_counter_ns()
        status, body = client.request("GET", path)
        timings.append((time.perf_counter_ns() - start) / 1e6)
        _check_response(status, body, path)
    return summarize_ms(timings)


async def pulse_latency(client: Any, path: str, warmup: int, samples: int) -> dict:
    for _ in range(warmup):
        resp = await client.request("GET", path)
        _check_response(resp.status, resp.body, path)
    timings = []
    for _ in range(samples):
        start = time.perf_counter_ns()
        resp = await client.request("GET", path)
        timings.append((time.perf_counter_ns() - start) / 1e6)
        _check_response(resp.status, resp.body, path)
    return summarize_ms(timings)


def http_concurrent(client: HttpBaselineClient, path: str, count: int, repeats: int) -> dict:
    # Warm the pool first so connection setup is excluded, matching
    # Pulse's already-established single connection.
    client.request_many([("GET", path)] * client.pool_size)
    totals = []
    for _ in range(repeats):
        start = time.perf_counter_ns()
        results = client.request_many([("GET", path)] * count)
        totals.append((time.perf_counter_ns() - start) / 1e6)
        for status, body in results:
            _check_response(status, body, path)
    median_total = statistics.median(totals)
    return {
        "repeats": repeats,
        "total_ms_median": round(median_total, 4),
        "total_ms_all": [round(t, 4) for t in totals],
        "requests_per_second": round(count / (median_total / 1000.0), 2),
    }


async def pulse_concurrent(client: Any, path: str, count: int, repeats: int) -> dict:
    # CONTRACT.md: request_many(list_of_tuples). Assumed tuple shape is
    # (method, path) mirroring request()'s positional parameters.
    totals = []
    for _ in range(repeats):
        start = time.perf_counter_ns()
        results = await client.request_many([("GET", path)] * count)
        totals.append((time.perf_counter_ns() - start) / 1e6)
        if len(results) != count:
            raise RuntimeError(f"request_many returned {len(results)} of {count} responses")
        for resp in results:
            _check_response(resp.status, resp.body, path)
    median_total = statistics.median(totals)
    return {
        "repeats": repeats,
        "total_ms_median": round(median_total, 4),
        "total_ms_all": [round(t, 4) for t in totals],
        "requests_per_second": round(count / (median_total / 1000.0), 2),
    }


def http_bytes(http_port: int, path: str, count: int) -> dict:
    """Bytes for ``count`` sequential requests on one fresh connection,
    measured through the counting proxy (headers included)."""
    proxy = CountingProxy(HOST, http_port)
    proxy_port = proxy.start()
    try:
        client = HttpBaselineClient(HOST, proxy_port, pool_size=1)
        try:
            for _ in range(count):
                status, body = client.request("GET", path)
                _check_response(status, body, path)
        finally:
            client.close()
        counts = proxy.wait_settled()
    finally:
        proxy.close()
    return {**counts, "bytes_per_request": round(counts["total_bytes"] / count, 2)}


async def pulse_bytes(api: dict[str, Any], pulse_port: int, path: str, count: int) -> dict:
    """Bytes for ``count`` sequential requests on one fresh Pulse
    connection through the counting proxy (preface + SETTINGS +
    frame headers included)."""
    proxy = CountingProxy(HOST, pulse_port)
    proxy_port = proxy.start()
    try:
        client = api["PulseClient"]()
        await client.connect(HOST, proxy_port)
        try:
            for _ in range(count):
                resp = await client.request("GET", path)
                _check_response(resp.status, resp.body, path)
        finally:
            await client.close()
        counts = proxy.wait_settled()
    finally:
        proxy.close()
    return {**counts, "bytes_per_request": round(counts["total_bytes"] / count, 2)}


# --------------------------------------------------------------------------
# Runner
# --------------------------------------------------------------------------

def build_methodology(quick: bool, pool_size: int, pulse_reason: str = "") -> dict[str, Any]:
    return {
        "transport": "localhost TCP (127.0.0.1), ephemeral ports",
        "tls": "none on either side (Pulse v1 has no TLS; HTTP baseline is plain)",
        "python_version": platform.python_version(),
        "python_implementation": platform.python_implementation(),
        "platform": platform.platform(),
        "machine": platform.machine(),
        "machine_note": (
            "Single developer/CI machine, both servers and clients in the "
            "same process host; numbers are indicative, not portable."
        ),
        "same_handler": (
            "Both sides run bench.http_baseline.handle_api with identical "
            "deterministic JSON payloads."
        ),
        "quick_mode": quick,
        "http": {
            "server": "stdlib http.server ThreadingHTTPServer, HTTP/1.1 keep-alive",
            "client": "stdlib http.client",
            "connection_pool_size": pool_size,
        },
        "pulse": {
            "server": "pulse.server.PulseServer (asyncio, slice A)",
            "client": "pulse.client.PulseClient, one connection, multiplexed streams",
            "available": not pulse_reason,
            "unavailable_reason": pulse_reason or None,
        },
        "fairness_notes": [
            "Latency/concurrent scenarios exclude connection setup: the "
            "Pulse connection and the HTTP pool are established and warmed "
            "before timing.",
            f"Concurrent scenario: Pulse sends all requests multiplexed "
            f"over ONE connection; HTTP sends them concurrently over a "
            f"pool of {pool_size} keep-alive connections (HTTP/1.1 has no "
            f"multiplexing, so one connection would serialise it — the "
            f"pool is the realistic client configuration, and its size "
            f"is stated here rather than hidden).",
            "Bytes scenarios include everything on the wire from a fresh "
            "connection: Pulse preface + SETTINGS + frame headers, HTTP "
            "request/response headers, counted by a TCP proxy in both "
            "directions.",
            "HTTP sockets use TCP_NODELAY (otherwise Nagle + delayed ACK "
            "adds a ~40 ms stall per small response on localhost, which "
            "would measure TCP timers rather than HTTP).",
            "No TLS either side, localhost only, Python both sides: "
            "treat ratios as directional, not as production claims.",
            "The HTTP baseline server is stdlib ThreadingHTTPServer, "
            "not a production server (nginx/uvicorn/Go would be far "
            "faster, especially under concurrency); the concurrent "
            "gap partly measures that, not HTTP/1.1 itself.",
            "The large payload is repetitive JSON and compresses "
            "extremely well; Pulse negotiates zlib in-protocol while "
            "the HTTP baseline sends no gzip. Real APIs with gzip/"
            "brotli would close most of the large-payload byte gap.",
        ],
    }


def _unavailable(reason: str) -> dict[str, Any]:
    return {"available": False, "reason": reason}


async def run_benchmark(quick: bool = False, pool_size: int = DEFAULT_HTTP_POOL_SIZE) -> dict:
    warmup = 5 if quick else 20
    latency_samples = 30 if quick else 200
    concurrent_count = 20 if quick else 100
    concurrent_repeats = 1 if quick else 3
    bytes_count = 10 if quick else 50
    large_warmup = 3 if quick else 5
    large_samples = 10 if quick else 50
    large_bytes_count = 5 if quick else 10

    # HTTP server (always available).
    http_server = make_http_server(HOST, 0)
    http_port = http_server.server_address[1]
    http_thread = threading.Thread(target=http_server.serve_forever, daemon=True)
    http_thread.start()

    # Pulse server (slice A; may be absent in this clone).
    pulse_api: Optional[dict[str, Any]] = None
    pulse_server: Optional[PulseBenchServer] = None
    pulse_port: Optional[int] = None
    pulse_reason = ""
    try:
        pulse_api = load_pulse()
        pulse_server = PulseBenchServer(pulse_api)
        pulse_port = await pulse_server.start()
    except Exception as exc:
        pulse_reason = str(exc)
        pulse_api = None
        if pulse_server is not None:
            await pulse_server.close()
            pulse_server = None

    try:
        http_client = HttpBaselineClient(HOST, http_port, pool_size=pool_size)
        pulse_client = None
        if pulse_api is not None and pulse_port is not None:
            pulse_client = pulse_api["PulseClient"]()
            await pulse_client.connect(HOST, pulse_port)
        try:
            # 1. Small GET latency.
            small_latency = {
                "label": "Single small GET latency (sequential)",
                "path": SMALL_PATH,
                "payload_bytes": len(encode_json(small_payload())),
                "warmup": warmup,
                "samples": latency_samples,
                "http": http_latency(http_client, SMALL_PATH, warmup, latency_samples),
                "pulse": (
                    await pulse_latency(pulse_client, SMALL_PATH, warmup, latency_samples)
                    if pulse_client is not None
                    else _unavailable(pulse_reason)
                ),
            }

            # 2. Concurrent requests.
            concurrent = {
                "label": f"{concurrent_count} concurrent small GETs",
                "path": SMALL_PATH,
                "requests": concurrent_count,
                "http_connection_pool_size": pool_size,
                "pulse_connections": 1,
                "http": http_concurrent(
                    http_client, SMALL_PATH, concurrent_count, concurrent_repeats
                ),
                "pulse": (
                    await pulse_concurrent(
                        pulse_client, SMALL_PATH, concurrent_count, concurrent_repeats
                    )
                    if pulse_client is not None
                    else _unavailable(pulse_reason)
                ),
            }

            # 4a. Large payload latency (bytes below, via proxy).
            large_latency = {
                "warmup": large_warmup,
                "samples": large_samples,
                "http": http_latency(http_client, LARGE_PATH, large_warmup, large_samples),
                "pulse": (
                    await pulse_latency(pulse_client, LARGE_PATH, large_warmup, large_samples)
                    if pulse_client is not None
                    else _unavailable(pulse_reason)
                ),
            }
        finally:
            http_client.close()
            if pulse_client is not None:
                await pulse_client.close()

        # 3. Bytes on wire, small payload, fresh connection via proxy.
        bytes_small = {
            "label": "Bytes on wire, small GETs (fresh connection, via counting proxy)",
            "path": SMALL_PATH,
            "requests": bytes_count,
            "connections": 1,
            "http": http_bytes(http_port, SMALL_PATH, bytes_count),
            "pulse": (
                await pulse_bytes(pulse_api, pulse_port, SMALL_PATH, bytes_count)
                if pulse_api is not None and pulse_port is not None
                else _unavailable(pulse_reason)
            ),
        }

        # 4b. Bytes on wire, large payload (compression effect).
        large_bytes = {
            "requests": large_bytes_count,
            "connections": 1,
            "http": http_bytes(http_port, LARGE_PATH, large_bytes_count),
            "pulse": (
                await pulse_bytes(pulse_api, pulse_port, LARGE_PATH, large_bytes_count)
                if pulse_api is not None and pulse_port is not None
                else _unavailable(pulse_reason)
            ),
        }
    finally:
        if pulse_server is not None:
            await pulse_server.close()
        http_server.shutdown()
        http_server.server_close()

    return {
        "schema_version": 1,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "methodology": build_methodology(quick, pool_size, pulse_reason),
        "scenarios": {
            "small_latency": small_latency,
            "concurrent": concurrent,
            "bytes_small": bytes_small,
            "large_payload": {
                "label": "Larger payload (~10 KiB JSON) latency + bytes",
                "path": LARGE_PATH,
                "payload_bytes": len(encode_json(large_payload())),
                "latency": large_latency,
                "bytes": large_bytes,
            },
        },
    }


# --------------------------------------------------------------------------
# Reporting / CLI
# --------------------------------------------------------------------------

def _fmt(value: Any, suffix: str = "") -> str:
    if value is None:
        return "—"
    if isinstance(value, float):
        return f"{value:,.3f}{suffix}"
    return f"{value:,}{suffix}" if isinstance(value, int) else f"{value}{suffix}"


def format_table(results: dict[str, Any]) -> str:
    s = results["scenarios"]
    m = results["methodology"]
    lines = [
        "Pulse vs HTTP/1.1+JSON — localhost, no TLS, Python both sides",
        f"Python {m['python_version']} on {m['platform']}"
        + ("  [--quick]" if m["quick_mode"] else ""),
    ]
    if not m["pulse"]["available"]:
        lines.append(f"NOTE: Pulse unavailable — {m['pulse']['unavailable_reason']}")
        lines.append("HTTP numbers only; no Pulse figures are fabricated.")
    lines += [
        "",
        f"{'Scenario':<52} {'Pulse':>18} {'HTTP/1.1':>18}",
        "-" * 90,
    ]

    def row(label: str, pulse: Any, http: Any, suffix: str = "") -> None:
        p = "unavailable" if pulse is None else _fmt(pulse, suffix)
        lines.append(f"{label:<52} {p:>18} {_fmt(http, suffix):>18}")

    sl = s["small_latency"]
    row(f"Small GET latency median (n={sl['samples']})", sl["pulse"].get("median_ms"), sl["http"]["median_ms"], " ms")
    row("Small GET latency p95", sl["pulse"].get("p95_ms"), sl["http"]["p95_ms"], " ms")
    cc = s["concurrent"]
    row(
        f"{cc['requests']} concurrent total (median of {cc['http']['repeats']})",
        cc["pulse"].get("total_ms_median"), cc["http"]["total_ms_median"], " ms",
    )
    row("  throughput", cc["pulse"].get("requests_per_second"), cc["http"]["requests_per_second"], " req/s")
    bs = s["bytes_small"]
    row(
        f"Bytes on wire, {bs['requests']} small GETs (1 conn)",
        bs["pulse"].get("total_bytes"), bs["http"]["total_bytes"], " B",
    )
    row("  bytes per request", bs["pulse"].get("bytes_per_request"), bs["http"]["bytes_per_request"], " B")
    lp = s["large_payload"]
    row(
        f"Large GET latency median ({lp['payload_bytes']:,} B payload)",
        lp["latency"]["pulse"].get("median_ms"), lp["latency"]["http"]["median_ms"], " ms",
    )
    row("Large GET latency p95", lp["latency"]["pulse"].get("p95_ms"), lp["latency"]["http"]["p95_ms"], " ms")
    row(
        f"Bytes on wire, {lp['bytes']['requests']} large GETs (1 conn)",
        lp["bytes"]["pulse"].get("total_bytes"), lp["bytes"]["http"]["total_bytes"], " B",
    )
    row(
        "  bytes per request",
        lp["bytes"]["pulse"].get("bytes_per_request"),
        lp["bytes"]["http"]["bytes_per_request"], " B",
    )
    lines += ["", "Methodology / fairness:"]
    lines += [f"  - {note}" for note in m["fairness_notes"]]
    lines.append(f"  - HTTP pool size: {m['http']['connection_pool_size']} connections; Pulse: 1 connection.")
    return "\n".join(lines)


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="bench.bench",
        description="Benchmark Pulse vs HTTP/1.1+JSON on localhost (no TLS).",
    )
    parser.add_argument("--quick", action="store_true", help="smaller sample counts")
    parser.add_argument(
        "--out",
        default="bench/results.json",
        help="where to write results JSON (default: bench/results.json)",
    )
    parser.add_argument(
        "--pool-size",
        type=int,
        default=DEFAULT_HTTP_POOL_SIZE,
        help=f"HTTP keep-alive connection pool size (default: {DEFAULT_HTTP_POOL_SIZE})",
    )
    args = parser.parse_args(argv)
    if args.pool_size < 1:
        parser.error("--pool-size must be >= 1")

    results = asyncio.run(run_benchmark(quick=args.quick, pool_size=args.pool_size))
    print(format_table(results))
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    print(f"\nWrote {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
