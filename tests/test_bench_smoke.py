"""Smoke tests for Slice C: HTTP baseline, counting proxy, stats helpers.

Quick by design — no benchmark-length runs. Pulse-side checks are
skipped unless slice A's package is importable (it is not in the
slice-C clone; they activate after integration).
"""

from __future__ import annotations

import asyncio
import json
import socket
import threading
import unittest

from bench.bench import (
    CountingProxy,
    PulseBenchServer,
    build_methodology,
    format_table,
    load_pulse,
    percentile,
    pulse_available,
    summarize_ms,
)
from bench.http_baseline import (
    LARGE_PATH,
    SMALL_PATH,
    HttpBaselineClient,
    encode_json,
    handle_api,
    large_payload,
    make_http_server,
    small_payload,
)


class StatsHelpersTest(unittest.TestCase):
    def test_percentile_known_values(self):
        samples = [float(i) for i in range(1, 101)]  # 1..100
        self.assertEqual(percentile(samples, 0), 1.0)
        self.assertEqual(percentile(samples, 100), 100.0)
        self.assertAlmostEqual(percentile(samples, 50), 50.5)
        self.assertAlmostEqual(percentile(samples, 95), 95.05)
        self.assertEqual(percentile([7.0], 95), 7.0)

    def test_percentile_rejects_bad_input(self):
        with self.assertRaises(ValueError):
            percentile([], 95)
        with self.assertRaises(ValueError):
            percentile([1.0], 101)

    def test_summarize_ms(self):
        summary = summarize_ms([10.0, 20.0, 30.0, 40.0])
        self.assertEqual(summary["samples"], 4)
        self.assertEqual(summary["median_ms"], 25.0)
        self.assertEqual(summary["mean_ms"], 25.0)
        self.assertEqual(summary["min_ms"], 10.0)
        self.assertEqual(summary["max_ms"], 40.0)
        self.assertAlmostEqual(summary["p95_ms"], 38.5)
        with self.assertRaises(ValueError):
            summarize_ms([])


class SharedApiTest(unittest.TestCase):
    def test_payloads_deterministic(self):
        self.assertEqual(small_payload(), small_payload())
        self.assertEqual(large_payload(), large_payload())

    def test_large_payload_is_about_10kib(self):
        size = len(encode_json(large_payload()))
        self.assertGreaterEqual(size, 10 * 1024)
        self.assertLess(size, 11 * 1024)

    def test_handle_api_routes(self):
        status, obj = handle_api("GET", SMALL_PATH)
        self.assertEqual((status, obj["ok"]), (200, True))
        status, obj = handle_api("GET", LARGE_PATH + "?x=1")
        self.assertEqual((status, obj["ok"]), (200, True))
        status, obj = handle_api("POST", "/api/echo", b'{"a": 1}')
        self.assertEqual((status, obj["received"]), (200, {"a": 1}))
        self.assertEqual(handle_api("GET", "/nope")[0], 404)
        self.assertEqual(handle_api("POST", SMALL_PATH)[0], 405)
        self.assertEqual(handle_api("POST", "/api/echo", b"not json")[0], 400)


class HttpBaselineTest(unittest.TestCase):
    def setUp(self):
        self.server = make_http_server("127.0.0.1", 0)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def test_sequential_keep_alive_requests(self):
        client = HttpBaselineClient("127.0.0.1", self.port, pool_size=2)
        try:
            for _ in range(3):
                status, body = client.request("GET", SMALL_PATH)
                self.assertEqual(status, 200)
                self.assertTrue(json.loads(body)["ok"])
            # One connection should have been reused for all three.
            self.assertEqual(client._created, 1)
        finally:
            client.close()

    def test_concurrent_requests_over_pool(self):
        client = HttpBaselineClient("127.0.0.1", self.port, pool_size=2)
        try:
            results = client.request_many([("GET", SMALL_PATH)] * 6)
            self.assertEqual(len(results), 6)
            for status, body in results:
                self.assertEqual(status, 200)
                self.assertTrue(json.loads(body)["ok"])
            self.assertLessEqual(client._created, 2)
        finally:
            client.close()

    def test_large_payload_round_trip(self):
        client = HttpBaselineClient("127.0.0.1", self.port, pool_size=1)
        try:
            status, body = client.request("GET", LARGE_PATH)
            self.assertEqual(status, 200)
            self.assertEqual(body, encode_json(large_payload()))
        finally:
            client.close()


class CountingProxyTest(unittest.TestCase):
    def test_proxy_counts_exact_bytes_both_directions(self):
        # Raw echo server: exact byte counts are knowable.
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        echo_port = listener.getsockname()[1]

        def echo():
            conn, _ = listener.accept()
            with conn:
                while True:
                    data = conn.recv(4096)
                    if not data:
                        return
                    conn.sendall(data)

        threading.Thread(target=echo, daemon=True).start()
        proxy = CountingProxy("127.0.0.1", echo_port)
        proxy_port = proxy.start()
        try:
            with socket.create_connection(("127.0.0.1", proxy_port), timeout=5) as sock:
                sock.sendall(b"hello pulse")  # 11 bytes
                received = b""
                while len(received) < 11:
                    chunk = sock.recv(4096)
                    if not chunk:
                        break
                    received += chunk
                self.assertEqual(received, b"hello pulse")
            counts = proxy.wait_settled()
            self.assertEqual(counts["client_to_server_bytes"], 11)
            self.assertEqual(counts["server_to_client_bytes"], 11)
            self.assertEqual(counts["total_bytes"], 22)
        finally:
            proxy.close()
            listener.close()

    def test_proxy_counts_http_traffic(self):
        server = make_http_server("127.0.0.1", 0)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        proxy = CountingProxy("127.0.0.1", server.server_address[1])
        proxy_port = proxy.start()
        try:
            client = HttpBaselineClient("127.0.0.1", proxy_port, pool_size=1)
            try:
                status, body = client.request("GET", SMALL_PATH)
                self.assertEqual(status, 200)
            finally:
                client.close()
            counts = proxy.wait_settled()
            self.assertGreater(counts["client_to_server_bytes"], 0)
            # Response headers + body must exceed the body alone.
            self.assertGreater(counts["server_to_client_bytes"], len(body))
            self.assertEqual(
                counts["total_bytes"],
                counts["client_to_server_bytes"] + counts["server_to_client_bytes"],
            )
        finally:
            proxy.close()
            server.shutdown()
            server.server_close()


class MethodologyTest(unittest.TestCase):
    def test_methodology_fields_present(self):
        methodology = build_methodology(quick=True, pool_size=10, pulse_reason="nope")
        self.assertIn("localhost", methodology["transport"])
        self.assertIn("none", methodology["tls"])
        self.assertTrue(methodology["python_version"])
        self.assertEqual(methodology["http"]["connection_pool_size"], 10)
        self.assertFalse(methodology["pulse"]["available"])
        self.assertEqual(methodology["pulse"]["unavailable_reason"], "nope")
        self.assertTrue(any("pool of 10" in n for n in methodology["fairness_notes"]))

    def test_format_table_with_pulse_unavailable(self):
        results = {
            "methodology": build_methodology(quick=True, pool_size=10, pulse_reason="nope"),
            "scenarios": {
                "small_latency": {
                    "samples": 30,
                    "pulse": {"available": False, "reason": "nope"},
                    "http": {"median_ms": 0.5, "p95_ms": 0.9},
                },
                "concurrent": {
                    "requests": 20,
                    "pulse": {"available": False, "reason": "nope"},
                    "http": {"repeats": 1, "total_ms_median": 12.0, "requests_per_second": 1666.0},
                },
                "bytes_small": {
                    "requests": 10,
                    "pulse": {"available": False, "reason": "nope"},
                    "http": {"total_bytes": 3000, "bytes_per_request": 300.0},
                },
                "large_payload": {
                    "payload_bytes": 10240,
                    "latency": {
                        "pulse": {"available": False, "reason": "nope"},
                        "http": {"median_ms": 1.0, "p95_ms": 2.0},
                    },
                    "bytes": {
                        "requests": 5,
                        "pulse": {"available": False, "reason": "nope"},
                        "http": {"total_bytes": 52000, "bytes_per_request": 10400.0},
                    },
                },
            },
        }
        table = format_table(results)
        self.assertIn("unavailable", table)
        self.assertIn("no Pulse figures are fabricated", table)


PULSE_OK, PULSE_REASON = pulse_available()


@unittest.skipUnless(PULSE_OK, f"pulse package not importable: {PULSE_REASON}")
class PulseSmokeTest(unittest.TestCase):
    """Activates after slice A lands; exercises the contract public API."""

    def test_pulse_round_trip_and_request_many(self):
        async def run():
            api = load_pulse()
            server = PulseBenchServer(api)
            port = await server.start()
            try:
                client = api["PulseClient"]()
                await client.connect("127.0.0.1", port)
                try:
                    resp = await client.request("GET", SMALL_PATH)
                    self.assertEqual(resp.status, 200)
                    self.assertTrue(json.loads(resp.body)["ok"])
                    results = await client.request_many([("GET", SMALL_PATH)] * 5)
                    self.assertEqual(len(results), 5)
                    for r in results:
                        self.assertEqual(r.status, 200)
                finally:
                    await client.close()
            finally:
                await server.close()

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
