"""Pulse server: multiplexed streams, flow control, resumable sessions.

Usage::

    async def handler(request):
        return json_response({"hello": "world"})

    server = PulseServer(handler)
    await server.start("127.0.0.1", 8765)
    ...
    await server.close()

Honest limits (v1 research toy): no TLS, no server push, response cache
for resumable sessions is in-memory only and bounded, so a server restart
forgets sessions and dedupe state.
"""

from __future__ import annotations

import asyncio
import json
import uuid
import zlib
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, Optional, Set

from . import frames
from .frames import Frame, ProtocolError
from .headers import decode_headers, encode_headers

__all__ = ["Request", "Response", "PulseServer", "json_response"]


@dataclass
class Request:
    method: str
    path: str
    headers: Dict[str, Any] = field(default_factory=dict)
    body: bytes = b""
    request_id: str = ""
    session_id: str = ""


@dataclass
class Response:
    status: int = 200
    headers: Dict[str, Any] = field(default_factory=dict)
    body: bytes = b""


def json_response(
    obj: Any, status: int = 200, headers: Optional[Dict[str, Any]] = None
) -> Response:
    """Build a JSON Response with a typed ``content-length`` header."""
    body = json.dumps(obj).encode("utf-8")
    merged: Dict[str, Any] = {
        "content-type": "application/json",
        "content-length": len(body),
    }
    if headers:
        merged.update(headers)
    return Response(status=status, headers=merged, body=body)


Handler = Callable[[Request], Awaitable[Any]]


class _CloseConnection(Exception):
    pass


@dataclass
class _ServerStream:
    stream_id: int
    headers: Dict[str, Any]
    body: bytearray = field(default_factory=bytearray)
    dispatched: bool = False
    # DATA bytes the peer may still send us on this stream.
    recv_window_remaining: int = frames.DEFAULT_INITIAL_WINDOW
    # DATA bytes we may still send the peer on this stream.
    send_window: int = frames.DEFAULT_INITIAL_WINDOW
    send_condition: asyncio.Condition = field(default_factory=asyncio.Condition)


class PulseServer:
    """An asyncio Pulse server.

    ``handler`` is ``async def handler(request) -> Response``.  Returning
    a ``dict`` is treated as ``json_response(dict)`` and ``bytes``/``str``
    as a plain 200 body, for convenience.
    """

    def __init__(
        self,
        handler: Handler,
        *,
        max_concurrent_streams: int = 128,
        initial_window: int = frames.DEFAULT_INITIAL_WINDOW,
        compression: bool = True,
        max_frame_payload: int = frames.DEFAULT_MAX_FRAME_PAYLOAD,
        server_name: str = "pulse/0.1",
        response_cache_size: int = 512,
    ) -> None:
        self.handler = handler
        self.max_concurrent_streams = max_concurrent_streams
        self.initial_window = initial_window
        self.compression = compression
        self.max_frame_payload = max_frame_payload
        self.server_name = server_name
        self.response_cache_size = max(128, response_cache_size)
        self._server: Optional[asyncio.AbstractServer] = None
        self._connections: Set["_ServerConnection"] = set()
        self._connection_tasks: Set[asyncio.Task] = set()
        self._handler_tasks: Set[asyncio.Task] = set()
        # (session_id, request_id) -> Future[Response]; in-flight entries
        # are stored too, so a resumed duplicate waits for the original
        # handler instead of re-running it.
        self._response_cache: "OrderedDict[tuple, asyncio.Future]" = OrderedDict()
        self._known_sessions: "OrderedDict[str, None]" = OrderedDict()
        self.bytes_sent = 0
        self.bytes_received = 0

    @property
    def port(self) -> Optional[int]:
        """The bound port (useful after ``start(host, 0)``), or None."""
        if self._server is None or not self._server.sockets:
            return None
        return self._server.sockets[0].getsockname()[1]

    @property
    def connection_count(self) -> int:
        return len(self._connections)

    async def start(self, host: str, port: int) -> "PulseServer":
        if self._server is not None:
            raise RuntimeError("server already started")
        self._server = await asyncio.start_server(
            self._accept, host, port
        )
        return self

    def _accept(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        frames.set_tcp_nodelay(writer)
        conn = _ServerConnection(self, reader, writer)
        self._connections.add(conn)
        task = asyncio.ensure_future(conn.run())
        self._connection_tasks.add(task)
        task.add_done_callback(self._connection_tasks.discard)

    async def close(self) -> None:
        """Stop listening, GOAWAY + close live connections, cancel handlers."""
        server = self._server
        self._server = None
        if server is not None:
            server.close()
        # Close live connections before wait_closed(): on Python 3.12+
        # AbstractServer.wait_closed() also waits for connections.
        for conn in list(self._connections):
            await conn.close(graceful=True)
        if server is not None:
            await server.wait_closed()
        if self._connection_tasks:
            await asyncio.gather(
                *list(self._connection_tasks), return_exceptions=True
            )
        for task in list(self._handler_tasks):
            task.cancel()
        if self._handler_tasks:
            await asyncio.gather(
                *list(self._handler_tasks), return_exceptions=True
            )

    def drop_connections(self) -> None:
        """Abruptly abort every live connection (no GOAWAY).

        Simulates a network drop; useful for testing client resume.
        Handler tasks and the response cache are untouched, so a client
        that reconnects and resumes gets deduped/replayed responses.
        """
        for conn in list(self._connections):
            conn.abort()

    # -- session / cache bookkeeping (called by _ServerConnection) ------

    def _remember_session(self, session_id: str) -> None:
        self._known_sessions[session_id] = None
        self._known_sessions.move_to_end(session_id)
        while len(self._known_sessions) > 4096:
            self._known_sessions.popitem(last=False)

    def _session_known(self, session_id: str) -> bool:
        if session_id in self._known_sessions:
            return True
        return any(key[0] == session_id for key in self._response_cache)

    def _cache_lookup(self, session_id: str, request_id: str) -> Optional[asyncio.Future]:
        key = (session_id, request_id)
        future = self._response_cache.get(key)
        if future is not None:
            self._response_cache.move_to_end(key)
        return future

    def _cache_store(
        self, session_id: str, request_id: str, future: asyncio.Future
    ) -> None:
        self._response_cache[(session_id, request_id)] = future
        while len(self._response_cache) > self.response_cache_size:
            # Evict the oldest completed entry; never evict in-flight work.
            for key, entry in list(self._response_cache.items()):
                if entry.done():
                    del self._response_cache[key]
                    break
            else:
                break


class _ServerConnection:
    def __init__(
        self,
        server: PulseServer,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        self.server = server
        self.reader = reader
        self.writer = writer
        self.frame_reader = frames.FrameReader(
            reader,
            max_payload=server.max_frame_payload,
            on_bytes=self._count_received,
        )
        # Provisional session id, issued in our SETTINGS.  A RESUME with a
        # known older session id replaces it (see _handle_resume).
        self.session_id = uuid.uuid4().hex
        self.peer_settings: Dict[int, Any] = {}
        self.peer_initial_window = frames.DEFAULT_INITIAL_WINDOW
        self.peer_max_frame_payload = frames.DEFAULT_MAX_FRAME_PAYLOAD
        self.peer_compression_mask = 0
        self._seq = 0
        self._write_lock = asyncio.Lock()
        self._streams: Dict[int, _ServerStream] = {}
        self._sender_tasks: Set[asyncio.Task] = set()
        self._goaway_received = False
        self._last_stream_id = 0
        self.closed = False

    def _count_received(self, n: int) -> None:
        self.server.bytes_received += n

    @property
    def compression_negotiated(self) -> bool:
        return bool(
            self.server.compression
            and (self.peer_compression_mask & frames.COMPRESSION_ZLIB)
        )

    # -- sending ---------------------------------------------------------

    async def send_frame(
        self, frame_type: int, flags: int, stream_id: int, payload: bytes = b""
    ) -> None:
        async with self._write_lock:
            if self.closed:
                raise ConnectionError("connection closed")
            self._seq += 1
            data = frames.encode_frame(
                Frame(
                    type=frame_type,
                    flags=flags,
                    stream_id=stream_id,
                    seq=self._seq,
                    payload=payload,
                )
            )
            self.writer.write(data)
            self.server.bytes_sent += len(data)
            await self.writer.drain()

    async def send_error(self, stream_id: int, code: int, message: str) -> None:
        try:
            await self.send_frame(
                frames.ERROR,
                0,
                stream_id,
                frames.encode_error_payload(code, message),
            )
        except (ConnectionError, asyncio.CancelledError):
            pass

    def abort(self) -> None:
        transport = self.writer.transport
        if transport is not None:
            transport.abort()
        else:  # pragma: no cover - defensive
            self.writer.close()

    async def close(self, graceful: bool = False) -> None:
        if graceful and not self.closed:
            try:
                await self.send_frame(
                    frames.GOAWAY,
                    0,
                    0,
                    self._last_stream_id.to_bytes(4, "big") + b"server closing",
                )
            except (ConnectionError, asyncio.CancelledError):
                pass
        self.closed = True
        try:
            self.writer.close()
        except Exception:
            pass
        # Wake any sender blocked on flow-control window.
        for stream in list(self._streams.values()):
            async with stream.send_condition:
                stream.send_condition.notify_all()

    # -- main loop --------------------------------------------------------

    async def run(self) -> None:
        try:
            # Both peers send SETTINGS first; the server sends its own
            # immediately on accept (before validating the preface) so a
            # peer that reads first cannot deadlock.
            self.server._remember_session(self.session_id)
            await self.send_frame(
                frames.SETTINGS,
                0,
                0,
                frames.encode_settings(
                    {
                        frames.SETTING_MAX_CONCURRENT_STREAMS: (
                            self.server.max_concurrent_streams
                        ),
                        frames.SETTING_INITIAL_WINDOW: self.server.initial_window,
                        frames.SETTING_COMPRESSION_MASK: (
                            frames.COMPRESSION_ZLIB if self.server.compression else 0
                        ),
                        frames.SETTING_MAX_FRAME_PAYLOAD: (
                            self.server.max_frame_payload
                        ),
                        frames.SETTING_SESSION_ID: self.session_id,
                        frames.SETTING_SERVER_NAME: self.server.server_name,
                    }
                ),
            )
            preface = await self.reader.readexactly(len(frames.PREFACE))
            self.server.bytes_received += len(preface)
            if preface != frames.PREFACE:
                return  # bad preface: MUST close
            while True:
                frame = await self.frame_reader.read_frame()
                if frame is None:
                    break  # clean EOF
                await self._handle_frame(frame)
        except _CloseConnection:
            pass
        except ProtocolError as exc:
            await self.send_error(0, exc.code, exc.message)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        except asyncio.CancelledError:
            raise
        except Exception:
            # A single bad connection must never take the server down.
            pass
        finally:
            self.closed = True
            self.server._connections.discard(self)
            try:
                self.writer.close()
            except Exception:
                pass
            for stream in list(self._streams.values()):
                async with stream.send_condition:
                    stream.send_condition.notify_all()

    async def _handle_frame(self, frame: Frame) -> None:
        if frame.type == frames.SETTINGS:
            if frame.stream_id != 0:
                await self.send_error(
                    frame.stream_id, frames.ERR_PROTOCOL, "SETTINGS on stream != 0"
                )
                return
            try:
                self.peer_settings = frames.decode_settings(frame.payload)
            except ProtocolError as exc:
                await self.send_error(0, exc.code, exc.message)
                raise _CloseConnection()
            window = self.peer_settings.get(frames.SETTING_INITIAL_WINDOW)
            if isinstance(window, int) and window > 0:
                self.peer_initial_window = window
            max_frame = self.peer_settings.get(frames.SETTING_MAX_FRAME_PAYLOAD)
            if isinstance(max_frame, int) and max_frame > 0:
                self.peer_max_frame_payload = max_frame
            mask = self.peer_settings.get(frames.SETTING_COMPRESSION_MASK)
            if isinstance(mask, int):
                self.peer_compression_mask = mask
        elif frame.type == frames.PING:
            if len(frame.payload) != 8:
                await self.send_error(
                    frame.stream_id, frames.ERR_PROTOCOL, "PING payload must be 8 bytes"
                )
                return
            await self.send_frame(frames.PONG, 0, 0, frame.payload)
        elif frame.type == frames.PONG:
            pass
        elif frame.type == frames.GOAWAY:
            self._goaway_received = True
        elif frame.type == frames.RESUME:
            await self._handle_resume(frame)
        elif frame.type == frames.WINDOW_UPDATE:
            await self._handle_window_update(frame)
        elif frame.type == frames.HEADERS:
            await self._handle_headers(frame)
        elif frame.type == frames.DATA:
            await self._handle_data(frame)
        elif frame.type == frames.ERROR:
            pass  # peer reporting an error; nothing to do in v1
        else:
            await self.send_error(
                frame.stream_id,
                frames.ERR_PROTOCOL,
                "unknown frame type %#x" % frame.type,
            )

    async def _handle_resume(self, frame: Frame) -> None:
        if frame.stream_id != 0:
            await self.send_error(
                frame.stream_id, frames.ERR_PROTOCOL, "RESUME on stream != 0"
            )
            return
        try:
            headers = decode_headers(frame.payload)
        except ProtocolError as exc:
            await self.send_error(0, exc.code, exc.message)
            return
        old_session = headers.get("session-id")
        pending_raw = headers.get("pending", "")
        pending = (
            [p for p in str(pending_raw).split(",") if p]
            if isinstance(pending_raw, str)
            else []
        )
        if isinstance(old_session, str) and old_session and self.server._session_known(
            old_session
        ):
            # Adopt the resumed session so dedupe keys match the original.
            self.session_id = old_session
            self.server._remember_session(old_session)
        completed = []
        unknown = []
        for request_id in pending:
            entry = self.server._cache_lookup(self.session_id, request_id)
            if entry is None:
                unknown.append(request_id)
            elif entry.done():
                completed.append(request_id)
            # In-flight entries are in neither list: the client resends
            # and the dedupe future makes it wait for the original handler.
        await self.send_frame(
            frames.RESUME_ACK,
            0,
            0,
            encode_headers(
                {
                    "completed": ",".join(completed),
                    "unknown": ",".join(unknown),
                    "session-id": self.session_id,
                }
            ),
        )

    async def _handle_window_update(self, frame: Frame) -> None:
        if len(frame.payload) != 4:
            await self.send_error(
                frame.stream_id,
                frames.ERR_PROTOCOL,
                "WINDOW_UPDATE payload must be u32",
            )
            return
        increment = int.from_bytes(frame.payload, "big")
        stream = self._streams.get(frame.stream_id)
        if stream is None:
            return  # race with a just-completed stream; ignore
        async with stream.send_condition:
            stream.send_window += increment
            stream.send_condition.notify_all()

    async def _handle_headers(self, frame: Frame) -> None:
        stream_id = frame.stream_id
        if stream_id == 0 or stream_id % 2 == 0:
            await self.send_error(
                stream_id,
                frames.ERR_PROTOCOL,
                "client-initiated streams must be odd and non-zero",
            )
            return
        if self._goaway_received:
            await self.send_error(
                stream_id, frames.ERR_PROTOCOL, "GOAWAY received; no new streams"
            )
            return
        if stream_id in self._streams:
            await self.send_error(
                stream_id, frames.ERR_PROTOCOL, "HEADERS on existing stream"
            )
            return
        active = sum(1 for s in self._streams.values() if not s.dispatched)
        if active >= self.server.max_concurrent_streams:
            await self.send_error(
                stream_id, frames.ERR_PROTOCOL, "max_concurrent_streams exceeded"
            )
            return
        try:
            headers = decode_headers(frame.payload)
        except ProtocolError as exc:
            await self.send_error(stream_id, exc.code, exc.message)
            return
        self._last_stream_id = max(self._last_stream_id, stream_id)
        stream = _ServerStream(
            stream_id=stream_id,
            headers=headers,
            recv_window_remaining=self.server.initial_window,
            send_window=self.peer_initial_window,
        )
        self._streams[stream_id] = stream
        if frame.end_stream:
            self._dispatch(stream)

    async def _handle_data(self, frame: Frame) -> None:
        stream = self._streams.get(frame.stream_id)
        if stream is None or stream.dispatched:
            await self.send_error(
                frame.stream_id, frames.ERR_UNKNOWN_STREAM, "DATA for unknown stream"
            )
            return
        if len(frame.payload) > stream.recv_window_remaining:
            await self.send_error(
                frame.stream_id,
                frames.ERR_FLOW_CONTROL,
                "DATA exceeds flow-control window",
            )
            raise _CloseConnection()
        stream.recv_window_remaining -= len(frame.payload)
        payload = frame.payload
        if frame.compressed:
            if not self.compression_negotiated:
                await self.send_error(
                    frame.stream_id,
                    frames.ERR_PROTOCOL,
                    "COMPRESSED DATA without negotiated compression",
                )
                raise _CloseConnection()
            try:
                payload = zlib.decompress(payload)
            except zlib.error:
                await self.send_error(
                    frame.stream_id, frames.ERR_PROTOCOL, "bad zlib DATA payload"
                )
                raise _CloseConnection()
        stream.body += payload
        if not frame.end_stream and frame.payload:
            # We consumed the bytes immediately; grant the window back.
            stream.recv_window_remaining += len(frame.payload)
            await self.send_frame(
                frames.WINDOW_UPDATE,
                0,
                frame.stream_id,
                len(frame.payload).to_bytes(4, "big"),
            )
        if frame.end_stream:
            self._dispatch(stream)

    # -- dispatch / response ---------------------------------------------

    def _dispatch(self, stream: _ServerStream) -> None:
        stream.dispatched = True
        headers = stream.headers
        request = Request(
            method=str(headers.get(":method", "")),
            path=str(headers.get(":path", "")),
            headers={
                k: v for k, v in headers.items() if not k.startswith(":")
            },
            body=bytes(stream.body),
            request_id=str(headers.get(":request-id", "")),
            session_id=self.session_id,
        )
        future: Optional[asyncio.Future] = None
        if request.request_id:
            future = self.server._cache_lookup(self.session_id, request.request_id)
        if future is None:
            future = asyncio.get_running_loop().create_future()
            if request.request_id:
                self.server._cache_store(
                    self.session_id, request.request_id, future
                )
            task = asyncio.ensure_future(self._run_handler(future, request))
            self.server._handler_tasks.add(task)
            task.add_done_callback(self.server._handler_tasks.discard)
        # else: duplicate of an in-flight/completed request in this
        # session -> replay the same future, handler does not re-run.
        sender = asyncio.ensure_future(self._send_response(stream, future))
        self._sender_tasks.add(sender)
        sender.add_done_callback(self._sender_tasks.discard)

    async def _run_handler(self, future: asyncio.Future, request: Request) -> None:
        try:
            result = await self.server.handler(request)
            if isinstance(result, Response):
                response = result
            elif isinstance(result, dict):
                response = json_response(result)
            elif isinstance(result, (bytes, bytearray)):
                response = Response(body=bytes(result))
            elif isinstance(result, str):
                response = Response(body=result.encode("utf-8"))
            elif result is None:
                response = Response(status=204)
            else:
                response = json_response({"error": "internal error"}, status=500)
        except asyncio.CancelledError:
            if not future.done():
                future.cancel()
            raise
        except Exception:
            response = json_response({"error": "internal error"}, status=500)
        if not future.done():
            future.set_result(response)

    async def _send_response(
        self, stream: _ServerStream, future: asyncio.Future
    ) -> None:
        try:
            response = await asyncio.shield(future)
            body = bytes(response.body)
            headers: Dict[str, Any] = {":status": int(response.status)}
            for key, value in response.headers.items():
                if not key.startswith(":"):
                    headers[key] = value
            if not body:
                await self.send_frame(
                    frames.HEADERS,
                    frames.FLAG_END_STREAM,
                    stream.stream_id,
                    encode_headers(headers),
                )
                return
            await self.send_frame(
                frames.HEADERS, 0, stream.stream_id, encode_headers(headers)
            )
            offset = 0
            while offset < len(body):
                async with stream.send_condition:
                    await stream.send_condition.wait_for(
                        lambda: stream.send_window > 0 or self.closed
                    )
                    if self.closed:
                        raise ConnectionError("connection closed")
                    take = min(
                        len(body) - offset,
                        self.peer_max_frame_payload,
                        stream.send_window,
                    )
                    chunk = body[offset : offset + take]
                    wire, was_compressed = frames.compress_if_smaller(
                        chunk, self.compression_negotiated
                    )
                    stream.send_window -= len(wire)
                offset += take
                flags = 0
                if was_compressed:
                    flags |= frames.FLAG_COMPRESSED
                if offset >= len(body):
                    flags |= frames.FLAG_END_STREAM
                await self.send_frame(frames.DATA, flags, stream.stream_id, wire)
        except (ConnectionError, asyncio.CancelledError):
            # Connection dropped mid-response (or server closing).  The
            # cached future keeps the response for a resumed replay.
            pass
        finally:
            self._streams.pop(stream.stream_id, None)
