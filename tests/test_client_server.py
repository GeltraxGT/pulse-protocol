import asyncio
import json
import random
import unittest
import zlib

from pulse import frames
from pulse.__main__ import demo_handler
from pulse.client import PulseClient
from pulse.headers import decode_headers, encode_headers
from pulse.server import PulseServer, Response, json_response


class PulseTestCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._servers = []
        self._clients = []

    async def asyncTearDown(self):
        for client in self._clients:
            await asyncio.wait_for(client.close(), 5)
        for server in self._servers:
            await asyncio.wait_for(server.close(), 5)

    async def make_server(self, handler, **kwargs):
        server = PulseServer(handler, **kwargs)
        await server.start("127.0.0.1", 0)
        self._servers.append(server)
        return server

    async def make_client(self, server, **kwargs):
        client = PulseClient(**kwargs)
        await client.connect("127.0.0.1", server.port)
        self._clients.append(client)
        return client


class RawClient:
    """Minimal raw-socket Pulse peer for wire-level assertions."""

    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer
        self.frame_reader = frames.FrameReader(reader)
        self.seq = 0
        self.server_settings = None

    @classmethod
    async def connect(cls, port, initial_window=65535, compression_mask=0):
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        raw = cls(reader, writer)
        writer.write(frames.PREFACE)
        await writer.drain()
        await raw.send(
            frames.SETTINGS,
            0,
            0,
            frames.encode_settings(
                {
                    frames.SETTING_INITIAL_WINDOW: initial_window,
                    frames.SETTING_COMPRESSION_MASK: compression_mask,
                    frames.SETTING_MAX_FRAME_PAYLOAD: 65535,
                }
            ),
        )
        frame = await raw.read_frame()
        assert frame.type == frames.SETTINGS, frame
        raw.server_settings = frames.decode_settings(frame.payload)
        return raw

    async def send(self, frame_type, flags, stream_id, payload=b""):
        self.seq += 1
        self.writer.write(
            frames.encode_frame(
                frames.Frame(frame_type, flags, stream_id, self.seq, payload)
            )
        )
        await self.writer.drain()

    async def read_frame(self, timeout=5):
        frame = await asyncio.wait_for(self.frame_reader.read_frame(), timeout)
        assert frame is not None, "server closed connection unexpectedly"
        return frame

    async def read_response(self, stream_id):
        """Collect HEADERS+DATA frames for a stream until END_STREAM."""
        collected = []
        while True:
            frame = await self.read_frame()
            if frame.stream_id != stream_id:
                continue
            collected.append(frame)
            if frame.end_stream:
                return collected

    async def close(self):
        self.writer.close()
        try:
            await self.writer.wait_closed()
        except ConnectionError:
            pass


class TestBasicRequests(PulseTestCase):
    async def test_single_request_typed_headers(self):
        seen = {}

        async def handler(request):
            seen["request"] = request
            return Response(
                status=201,
                headers={
                    "content-type": "text/plain",
                    "x-count": 42,
                    "x-flag": True,
                    "x-ratio": 1.5,
                },
                body=b"created",
            )

        server = await self.make_server(handler)
        client = await self.make_client(server)
        self.assertTrue(client.session_id)
        response = await asyncio.wait_for(
            client.request(
                "POST",
                "/things",
                headers={"x-retries": 3, "x-debug": False},
                body=b"payload",
            ),
            5,
        )
        self.assertEqual(response.status, 201)
        self.assertEqual(response.body, b"created")
        self.assertEqual(response.headers["x-count"], 42)
        self.assertIs(response.headers["x-flag"], True)
        self.assertEqual(response.headers["x-ratio"], 1.5)
        request = seen["request"]
        self.assertEqual(request.method, "POST")
        self.assertEqual(request.path, "/things")
        self.assertEqual(request.body, b"payload")
        self.assertEqual(request.headers["x-retries"], 3)
        self.assertIs(request.headers["x-debug"], False)
        self.assertTrue(request.request_id)
        self.assertEqual(request.session_id, client.session_id)

    async def test_demo_api_routes(self):
        server = await self.make_server(demo_handler)
        client = await self.make_client(server)

        response = await client.request("GET", "/hello")
        self.assertEqual(response.status, 200)
        self.assertEqual(json.loads(response.body), {"hello": "world"})

        response = await client.request(
            "POST", "/echo", body=json.dumps({"a": [1, 2]}).encode()
        )
        self.assertEqual(json.loads(response.body), {"echo": {"a": [1, 2]}})

        response = await client.request("GET", "/items/7")
        self.assertEqual(json.loads(response.body), {"id": 7, "name": "Item 7"})

        response = await client.request("GET", "/nope")
        self.assertEqual(response.status, 404)

    async def test_byte_counters(self):
        server = await self.make_server(demo_handler)
        client = await self.make_client(server)
        sent_before, received_before = client.bytes_sent, client.bytes_received
        # Preface (8) + SETTINGS frame counted; server SETTINGS counted.
        self.assertGreaterEqual(sent_before, len(frames.PREFACE) + 13)
        self.assertGreater(received_before, 13)
        await client.request("GET", "/hello")
        self.assertGreater(client.bytes_sent, sent_before)
        self.assertGreater(client.bytes_received, received_before)

    async def test_ping_pong(self):
        server = await self.make_server(demo_handler)
        client = await self.make_client(server)
        self.assertEqual(await client.ping(b"12345678"), b"12345678")
        payload = await client.ping()
        self.assertEqual(len(payload), 8)
        # Connection still usable afterwards.
        response = await client.request("GET", "/hello")
        self.assertEqual(response.status, 200)


class TestMultiplexing(PulseTestCase):
    async def test_50_concurrent_multiplexed_requests(self):
        arrived = 0
        all_arrived = asyncio.Event()
        request_ids = set()
        sessions = set()

        async def handler(request):
            nonlocal arrived
            arrived += 1
            request_ids.add(request.request_id)
            sessions.add(request.session_id)
            if arrived == 50:
                all_arrived.set()
            # Every handler waits for all 50 to arrive: this only
            # completes if the requests truly multiplex over one
            # connection instead of serialising.
            await asyncio.wait_for(all_arrived.wait(), 5)
            item_id = int(request.path.rsplit("/", 1)[1])
            return json_response({"id": item_id, "square": item_id * item_id})

        server = await self.make_server(handler)
        client = await self.make_client(server)
        responses = await asyncio.wait_for(
            client.request_many([("GET", "/items/%d" % i) for i in range(50)]),
            10,
        )
        self.assertEqual(len(responses), 50)
        for i, response in enumerate(responses):
            self.assertEqual(response.status, 200)
            self.assertEqual(
                json.loads(response.body), {"id": i, "square": i * i}
            )
        self.assertEqual(len(request_ids), 50)
        self.assertEqual(sessions, {client.session_id})
        self.assertEqual(server.connection_count, 1)


class TestFlowControl(PulseTestCase):
    async def test_large_body_both_directions_exceeds_window(self):
        async def handler(request):
            return Response(
                status=200,
                headers={"content-length": len(request.body)},
                body=request.body,
            )

        # Tiny windows + no compression: a 300 KB body can only get
        # through if WINDOW_UPDATE accounting works in both directions
        # (and the server would ERROR/close if the client overran).
        server = await self.make_server(
            handler, initial_window=4096, compression=False
        )
        client = await self.make_client(
            server, initial_window=4096, compression=False
        )
        body = random.Random(1234).randbytes(300_000)
        response = await asyncio.wait_for(
            client.request("POST", "/echo", body=body), 15
        )
        self.assertEqual(response.status, 200)
        self.assertEqual(response.body, body)

    async def test_server_never_exceeds_advertised_window(self):
        body = random.Random(99).randbytes(100_000)

        async def handler(request):
            return Response(body=body)

        server = await self.make_server(handler, compression=False)
        raw = await RawClient.connect(server.port, initial_window=1024)
        try:
            # Server SETTINGS must carry a session id + our settings echo.
            self.assertIn(frames.SETTING_SESSION_ID, raw.server_settings)
            await raw.send(
                frames.HEADERS,
                frames.FLAG_END_STREAM,
                1,
                encode_headers(
                    {
                        ":method": "GET",
                        ":path": "/big",
                        ":request-id": "raw-flow-1",
                    }
                ),
            )
            headers_frame = await raw.read_frame()
            self.assertEqual(headers_frame.type, frames.HEADERS)
            received = bytearray()
            while len(received) < 1024:
                frame = await raw.read_frame()
                self.assertEqual(frame.type, frames.DATA)
                self.assertLessEqual(len(received) + len(frame.payload), 1024)
                received += frame.payload
            self.assertEqual(len(received), 1024)
            # Window exhausted: server must not send more DATA.
            with self.assertRaises(asyncio.TimeoutError):
                await raw.read_frame(timeout=0.3)
            # Grant more window; the rest flows.
            await raw.send(
                frames.WINDOW_UPDATE, 0, 1, (200_000).to_bytes(4, "big")
            )
            while True:
                frame = await raw.read_frame()
                if frame.type == frames.DATA:
                    received += frame.payload
                    if frame.end_stream:
                        break
            self.assertEqual(bytes(received), body)
        finally:
            await raw.close()


class TestCompression(PulseTestCase):
    async def test_compression_wire_flags_and_smaller_only(self):
        repetitive = b"hello pulse " * 2000  # 24_000 bytes
        incompressible = random.Random(7).randbytes(4096)

        async def handler(request):
            if request.path == "/repetitive":
                return Response(body=repetitive)
            return Response(body=incompressible)

        server = await self.make_server(handler, compression=True)
        raw = await RawClient.connect(
            server.port, compression_mask=frames.COMPRESSION_ZLIB
        )
        try:
            await raw.send(
                frames.HEADERS,
                frames.FLAG_END_STREAM,
                1,
                encode_headers(
                    {
                        ":method": "GET",
                        ":path": "/repetitive",
                        ":request-id": "raw-zip-1",
                    }
                ),
            )
            response_frames = await raw.read_response(1)
            data_frames = [f for f in response_frames if f.type == frames.DATA]
            self.assertTrue(any(f.compressed for f in data_frames))
            body = b"".join(
                zlib.decompress(f.payload) if f.compressed else f.payload
                for f in data_frames
            )
            self.assertEqual(body, repetitive)
            wire_bytes = sum(len(f.payload) for f in data_frames)
            self.assertLess(wire_bytes, len(repetitive) // 4)

            await raw.send(
                frames.HEADERS,
                frames.FLAG_END_STREAM,
                3,
                encode_headers(
                    {
                        ":method": "GET",
                        ":path": "/random",
                        ":request-id": "raw-zip-2",
                    }
                ),
            )
            response_frames = await raw.read_response(3)
            data_frames = [f for f in response_frames if f.type == frames.DATA]
            # Smaller-only rule: incompressible data is sent raw.
            self.assertFalse(any(f.compressed for f in data_frames))
            self.assertEqual(
                b"".join(f.payload for f in data_frames), incompressible
            )
        finally:
            await raw.close()

    async def test_compression_on_vs_off_byte_counters(self):
        body = b"compressible " * 4000  # 52_000 bytes

        async def handler(request):
            return Response(body=body)

        results = {}
        for label, enabled in (("on", True), ("off", False)):
            server = await self.make_server(handler, compression=enabled)
            client = await self.make_client(server, compression=enabled)
            before = client.bytes_received
            response = await client.request("GET", "/big")
            self.assertEqual(response.body, body)
            results[label] = client.bytes_received - before
        self.assertLess(results["on"], results["off"] // 4)
        self.assertGreaterEqual(results["off"], len(body))


class TestErrorsAndGoaway(PulseTestCase):
    async def test_bad_preface_closes_connection(self):
        server = await self.make_server(demo_handler)
        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        try:
            writer.write(b"HTTP/1.1")  # exactly 8 bytes, but not PULSE
            await writer.drain()
            # Server may already have sent its SETTINGS, but it MUST
            # close the connection on a bad preface: read to EOF.
            chunks = []
            while True:
                chunk = await asyncio.wait_for(reader.read(65536), 5)
                if not chunk:
                    break
                chunks.append(chunk)
            received = b"".join(chunks)
            if received:
                frame = frames.decode_frame(received)
                self.assertEqual(frame.type, frames.SETTINGS)
        finally:
            writer.close()

    async def test_even_stream_and_unknown_stream_errors(self):
        server = await self.make_server(demo_handler)
        raw = await RawClient.connect(server.port)
        try:
            # Client-initiated streams must be odd.
            await raw.send(
                frames.HEADERS,
                frames.FLAG_END_STREAM,
                2,
                encode_headers({":method": "GET", ":path": "/hello"}),
            )
            frame = await raw.read_frame()
            self.assertEqual(frame.type, frames.ERROR)
            self.assertEqual(frame.stream_id, 2)
            code, _message = frames.decode_error_payload(frame.payload)
            self.assertEqual(code, frames.ERR_PROTOCOL)

            # DATA for a stream that was never opened.
            await raw.send(frames.DATA, frames.FLAG_END_STREAM, 99, b"nope")
            frame = await raw.read_frame()
            self.assertEqual(frame.type, frames.ERROR)
            self.assertEqual(frame.stream_id, 99)
            code, _message = frames.decode_error_payload(frame.payload)
            self.assertEqual(code, frames.ERR_UNKNOWN_STREAM)
        finally:
            await raw.close()

    async def test_bad_headers_error_code(self):
        server = await self.make_server(demo_handler)
        raw = await RawClient.connect(server.port)
        try:
            await raw.send(
                frames.HEADERS, frames.FLAG_END_STREAM, 1, b"\x01\x05ab"
            )
            frame = await raw.read_frame()
            self.assertEqual(frame.type, frames.ERROR)
            code, _message = frames.decode_error_payload(frame.payload)
            self.assertEqual(code, frames.ERR_BAD_HEADERS)
        finally:
            await raw.close()

    async def test_server_close_sends_goaway(self):
        server = await self.make_server(demo_handler)
        raw = await RawClient.connect(server.port)
        try:
            await server.close()
            frame = await raw.read_frame()
            self.assertEqual(frame.type, frames.GOAWAY)
            self.assertEqual(frame.stream_id, 0)
            self.assertGreaterEqual(len(frame.payload), 4)
        finally:
            await raw.close()

    async def test_request_after_server_close_fails_bounded(self):
        server = await self.make_server(demo_handler)
        client = await self.make_client(server)
        await server.close()
        with self.assertRaises(ConnectionError):
            await asyncio.wait_for(client.request("GET", "/hello"), 5)


class TestResume(PulseTestCase):
    async def test_resume_mid_flight_handler_runs_once(self):
        calls = 0
        started = asyncio.Event()
        release = asyncio.Event()

        async def handler(request):
            nonlocal calls
            calls += 1
            started.set()
            await release.wait()
            return json_response({"calls": calls, "path": request.path})

        server = await self.make_server(handler)
        client = await self.make_client(server)
        session_before = client.session_id
        task = asyncio.ensure_future(client.request("GET", "/slow"))
        await asyncio.wait_for(started.wait(), 5)
        # Kill the connection while the handler is still running, then
        # let it finish.  The client reconnects, RESUMEs, resends with
        # the same :request-id, and must get the original response
        # without the handler running a second time.
        server.drop_connections()
        release.set()
        response = await asyncio.wait_for(task, 10)
        self.assertEqual(response.status, 200)
        self.assertEqual(json.loads(response.body), {"calls": 1, "path": "/slow"})
        self.assertEqual(calls, 1)
        self.assertEqual(client.session_id, session_before)
        # And the resumed connection is fully usable.
        response = await client.request("GET", "/slow")
        self.assertEqual(json.loads(response.body)["calls"], 2)

    async def test_resume_after_handling_large_response(self):
        body = bytes(range(256)) * 8192  # 2 MiB
        calls = 0
        handled = asyncio.Event()

        async def handler(request):
            nonlocal calls
            calls += 1
            handled.set()
            return Response(body=body)

        server = await self.make_server(handler, compression=False)
        client = await self.make_client(
            server, compression=False, initial_window=8192
        )
        session_before = client.session_id
        task = asyncio.ensure_future(client.request("GET", "/big"))
        await asyncio.wait_for(handled.wait(), 5)
        # Drop the connection as the (large) response is being sent;
        # the cached response must be replayed after reconnect.
        server.drop_connections()
        response = await asyncio.wait_for(task, 15)
        self.assertEqual(response.status, 200)
        self.assertEqual(response.body, body)
        self.assertEqual(calls, 1)
        self.assertEqual(client.session_id, session_before)

    async def test_resume_many_in_flight(self):
        calls = {}
        started = asyncio.Event()
        release = asyncio.Event()

        async def handler(request):
            calls[request.path] = calls.get(request.path, 0) + 1
            if len(calls) == 10:
                started.set()
            await release.wait()
            return json_response({"path": request.path})

        server = await self.make_server(handler)
        client = await self.make_client(server)
        task = asyncio.ensure_future(
            client.request_many([("GET", "/item/%d" % i) for i in range(10)])
        )
        await asyncio.wait_for(started.wait(), 5)
        server.drop_connections()
        release.set()
        responses = await asyncio.wait_for(task, 10)
        for i, response in enumerate(responses):
            self.assertEqual(json.loads(response.body), {"path": "/item/%d" % i})
        self.assertEqual(calls, {"/item/%d" % i: 1 for i in range(10)})


if __name__ == "__main__":
    unittest.main()
