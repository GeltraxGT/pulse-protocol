"""Pulse client: multiplexed requests over one connection, with
automatic reconnect + session resume for in-flight requests.

Usage::

    client = PulseClient()
    await client.connect("127.0.0.1", 8765)
    response = await client.request("GET", "/hello")
    await client.close()

If the connection drops while requests are in flight, the client
reconnects (bounded by ``max_reconnect_attempts``, default 1), sends
RESUME with the pending request-ids, and resends unacknowledged requests
with the *same* ``:request-id``; the server dedupes by
(session_id, request_id), so handlers do not run twice.

``bytes_sent`` / ``bytes_received`` count wire bytes including the
preface and frame headers, cumulatively across reconnects.
"""

from __future__ import annotations

import asyncio
import os
import uuid
import zlib
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple

from . import frames
from .frames import Frame, ProtocolError
from .headers import decode_headers, encode_headers
from .server import Response

__all__ = ["PulseClient", "Response"]

_HANDSHAKE_TIMEOUT = 10.0


class _ConnectionLost(ConnectionError):
    """Internal: the connection dropped; ``generation`` identifies which
    incarnation of the connection failed, so concurrent requests can
    coordinate a single reconnect."""

    def __init__(self, message: str, generation: int) -> None:
        super().__init__(message)
        self.generation = generation


@dataclass
class _ClientStream:
    stream_id: int
    request_id: str
    future: asyncio.Future
    headers: Optional[Dict[str, Any]] = None
    body: bytearray = field(default_factory=bytearray)
    send_window: int = frames.DEFAULT_INITIAL_WINDOW
    window_event: asyncio.Event = field(default_factory=asyncio.Event)
    dropped: bool = False


class PulseClient:
    def __init__(
        self,
        *,
        compression: bool = True,
        initial_window: int = frames.DEFAULT_INITIAL_WINDOW,
        max_frame_payload: int = frames.DEFAULT_MAX_FRAME_PAYLOAD,
        max_reconnect_attempts: int = 1,
        request_timeout: Optional[float] = None,
    ) -> None:
        self.compression = compression
        self.initial_window = initial_window
        self.max_frame_payload = max_frame_payload
        self.max_reconnect_attempts = max(0, max_reconnect_attempts)
        self.request_timeout = request_timeout

        self.bytes_sent = 0
        self.bytes_received = 0
        self.session_id: Optional[str] = None

        self._host: Optional[str] = None
        self._port: Optional[int] = None
        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._frame_reader: Optional[frames.FrameReader] = None
        self._reader_task: Optional[asyncio.Task] = None
        self._connected = False
        self._closed_by_user = False
        self._generation = 0
        self._seq = 0
        self._next_stream_id = 1
        self._write_lock = asyncio.Lock()
        self._reconnect_lock = asyncio.Lock()
        self._streams: Dict[int, _ClientStream] = {}
        # request_id -> None, insertion ordered; sent-but-unacknowledged.
        self._unacked: "OrderedDict[str, None]" = OrderedDict()
        self._peer_initial_window = frames.DEFAULT_INITIAL_WINDOW
        self._peer_max_frame_payload = frames.DEFAULT_MAX_FRAME_PAYLOAD
        self._peer_compression_mask = 0
        self._peer_max_concurrent: Optional[int] = None
        self._stream_semaphore: Optional[asyncio.Semaphore] = None
        self._goaway_received = False
        self._resume_future: Optional[asyncio.Future] = None
        self._ping_waiters: List[Tuple[bytes, asyncio.Future]] = []
        self._background_tasks: set = set()

    @property
    def connected(self) -> bool:
        return self._connected

    @property
    def compression_negotiated(self) -> bool:
        return bool(
            self.compression
            and (self._peer_compression_mask & frames.COMPRESSION_ZLIB)
        )

    # -- connection establishment ----------------------------------------

    async def connect(self, host: str, port: int) -> "PulseClient":
        self._host = host
        self._port = port
        self._closed_by_user = False
        await self._establish(resume=False)
        return self

    async def _establish(self, resume: bool) -> None:
        assert self._host is not None and self._port is not None
        old_session = self.session_id
        try:
            reader, writer = await asyncio.open_connection(self._host, self._port)
        except OSError as exc:
            raise ConnectionError(
                "cannot connect to %s:%s: %s" % (self._host, self._port, exc)
            ) from exc
        frames.set_tcp_nodelay(writer)
        self._generation += 1
        generation = self._generation
        self._reader = reader
        self._writer = writer
        self._frame_reader = frames.FrameReader(
            reader,
            max_payload=self.max_frame_payload,
            on_bytes=self._count_received,
        )
        self._seq = 0
        self._next_stream_id = 1
        self._goaway_received = False
        self._peer_initial_window = frames.DEFAULT_INITIAL_WINDOW
        self._peer_max_frame_payload = frames.DEFAULT_MAX_FRAME_PAYLOAD
        self._peer_compression_mask = 0
        self._peer_max_concurrent = None
        try:
            writer.write(frames.PREFACE)
            self.bytes_sent += len(frames.PREFACE)
            await writer.drain()
            await self._send_frame(
                frames.SETTINGS,
                0,
                0,
                frames.encode_settings(
                    {
                        # No server-initiated streams in v1.
                        frames.SETTING_MAX_CONCURRENT_STREAMS: 0,
                        frames.SETTING_INITIAL_WINDOW: self.initial_window,
                        frames.SETTING_COMPRESSION_MASK: (
                            frames.COMPRESSION_ZLIB if self.compression else 0
                        ),
                        frames.SETTING_MAX_FRAME_PAYLOAD: self.max_frame_payload,
                    }
                ),
            )
            provisional_session = await self._read_server_settings()
            if not resume:
                self.session_id = provisional_session
            self._connected = True
            if self._peer_max_concurrent:
                self._stream_semaphore = asyncio.Semaphore(
                    self._peer_max_concurrent
                )
            self._reader_task = asyncio.ensure_future(
                self._reader_loop(generation)
            )
            if resume and old_session:
                await self._resume_session(old_session, provisional_session)
            elif resume:
                self.session_id = provisional_session
        except BaseException:
            self._connected = False
            if self._reader_task is not None and not self._reader_task.done():
                self._reader_task.cancel()
            self._reader_task = None
            try:
                writer.close()
            except Exception:
                pass
            raise

    async def _read_server_settings(self) -> Optional[str]:
        """Read frames until the server's SETTINGS; return its session_id."""
        assert self._frame_reader is not None
        while True:
            try:
                frame = await asyncio.wait_for(
                    self._frame_reader.read_frame(), _HANDSHAKE_TIMEOUT
                )
            except asyncio.TimeoutError as exc:
                raise ConnectionError("timed out waiting for server SETTINGS") from exc
            except ProtocolError as exc:
                raise ConnectionError("bad server handshake: %s" % exc) from exc
            if frame is None:
                raise ConnectionError("server closed connection during handshake")
            if frame.type == frames.SETTINGS:
                settings = frames.decode_settings(frame.payload)
                self._apply_peer_settings(settings)
                session = settings.get(frames.SETTING_SESSION_ID)
                return session if isinstance(session, str) else None
            if frame.type == frames.PING:
                await self._send_frame(frames.PONG, 0, 0, frame.payload)
            elif frame.type == frames.ERROR:
                code, message = frames.decode_error_payload(frame.payload)
                raise ProtocolError(message or "server error", code)
            # Anything else before SETTINGS is ignored in v1.

    def _apply_peer_settings(self, settings: Dict[int, Any]) -> None:
        window = settings.get(frames.SETTING_INITIAL_WINDOW)
        if isinstance(window, int) and window > 0:
            self._peer_initial_window = window
        max_frame = settings.get(frames.SETTING_MAX_FRAME_PAYLOAD)
        if isinstance(max_frame, int) and max_frame > 0:
            self._peer_max_frame_payload = max_frame
        mask = settings.get(frames.SETTING_COMPRESSION_MASK)
        if isinstance(mask, int):
            self._peer_compression_mask = mask
        max_concurrent = settings.get(frames.SETTING_MAX_CONCURRENT_STREAMS)
        if isinstance(max_concurrent, int) and max_concurrent > 0:
            self._peer_max_concurrent = max_concurrent

    async def _resume_session(
        self, old_session: str, provisional_session: Optional[str]
    ) -> None:
        pending = list(self._unacked.keys())
        loop = asyncio.get_running_loop()
        self._resume_future = loop.create_future()
        try:
            await self._send_frame(
                frames.RESUME,
                0,
                0,
                encode_headers(
                    {
                        "session-id": old_session,
                        "pending": ",".join(pending),
                    }
                ),
            )
            ack = await asyncio.wait_for(
                asyncio.shield(self._resume_future), _HANDSHAKE_TIMEOUT
            )
        except asyncio.TimeoutError as exc:
            raise ConnectionError("timed out waiting for RESUME_ACK") from exc
        finally:
            self._resume_future = None
        adopted = ack.get("session-id") if isinstance(ack, dict) else None
        # Our server echoes the adopted (old) or provisional (new) session.
        self.session_id = adopted if isinstance(adopted, str) and adopted else (
            old_session if ack is not None else provisional_session
        )

    async def _ensure_connected(self) -> None:
        if self._connected:
            return
        async with self._reconnect_lock:
            if self._connected:
                return
            if self._closed_by_user:
                raise ConnectionError("client is closed")
            await self._establish(resume=True)

    async def _reconnect_after(self, failed_generation: int) -> None:
        async with self._reconnect_lock:
            if self._connected and self._generation != failed_generation:
                return  # another request already reconnected for us
            if self._closed_by_user:
                raise ConnectionError("client is closed")
            # Tear down the failed incarnation, then resume on a fresh one.
            self._connected = False
            if self._reader_task is not None and not self._reader_task.done():
                self._reader_task.cancel()
            self._reader_task = None
            if self._writer is not None:
                try:
                    self._writer.close()
                except Exception:
                    pass
            await self._establish(resume=True)

    # -- sending -----------------------------------------------------------

    def _count_received(self, n: int) -> None:
        self.bytes_received += n

    async def _send_frame(
        self, frame_type: int, flags: int, stream_id: int, payload: bytes = b""
    ) -> None:
        writer = self._writer
        if writer is None:
            raise _ConnectionLost("not connected", self._generation)
        async with self._write_lock:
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
            try:
                writer.write(data)
                self.bytes_sent += len(data)
                await writer.drain()
            except (ConnectionError, OSError) as exc:
                raise _ConnectionLost(
                    "send failed: %s" % exc, self._generation
                ) from exc

    def _send_in_background(
        self, frame_type: int, flags: int, stream_id: int, payload: bytes
    ) -> None:
        task = asyncio.ensure_future(
            self._send_frame(frame_type, flags, stream_id, payload)
        )
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)
        task.add_done_callback(lambda t: t.exception() if not t.cancelled() else None)

    # -- reader loop -------------------------------------------------------

    async def _reader_loop(self, generation: int) -> None:
        assert self._frame_reader is not None
        error: Optional[BaseException] = None
        try:
            while True:
                frame = await self._frame_reader.read_frame()
                if frame is None:
                    break
                self._handle_frame(frame)
        except asyncio.CancelledError:
            return
        except BaseException as exc:  # connection reset, protocol error, ...
            error = exc
        self._connection_dropped(generation, error)

    def _connection_dropped(
        self, generation: int, error: Optional[BaseException]
    ) -> None:
        if generation != self._generation or not self._connected:
            return
        self._connected = False
        if self._goaway_received:
            failure: BaseException = ConnectionError(
                "server sent GOAWAY and closed the connection"
            )
        elif isinstance(error, ProtocolError):
            failure = error
        else:
            failure = _ConnectionLost(
                "connection dropped%s" % (": %s" % error if error else ""),
                generation,
            )
        for stream in list(self._streams.values()):
            stream.dropped = True
            stream.window_event.set()
            if not stream.future.done():
                stream.future.set_exception(failure)
        self._streams.clear()
        for _payload, waiter in self._ping_waiters:
            if not waiter.done():
                waiter.set_exception(failure)
        self._ping_waiters.clear()
        if self._resume_future is not None and not self._resume_future.done():
            self._resume_future.set_exception(failure)

    def _handle_frame(self, frame: Frame) -> None:
        if frame.type == frames.SETTINGS:
            try:
                self._apply_peer_settings(frames.decode_settings(frame.payload))
            except ProtocolError:
                pass
        elif frame.type == frames.HEADERS:
            stream = self._streams.get(frame.stream_id)
            if stream is None:
                return
            try:
                stream.headers = decode_headers(frame.payload)
            except ProtocolError as exc:
                self._fail_stream(stream, exc)
                return
            if frame.end_stream:
                self._complete_stream(stream)
        elif frame.type == frames.DATA:
            stream = self._streams.get(frame.stream_id)
            if stream is None:
                return
            payload = frame.payload
            if frame.compressed:
                if not self.compression_negotiated:
                    self._fail_stream(
                        stream,
                        ProtocolError(
                            "COMPRESSED DATA without negotiated compression"
                        ),
                    )
                    return
                try:
                    payload = zlib.decompress(payload)
                except zlib.error:
                    self._fail_stream(
                        stream, ProtocolError("bad zlib DATA payload")
                    )
                    return
            stream.body += payload
            if frame.end_stream:
                self._complete_stream(stream)
            elif frame.payload:
                # Consumed immediately; grant the window back.  Sent from
                # a background task so the reader never blocks on the
                # write lock (which a large request upload may hold).
                self._send_in_background(
                    frames.WINDOW_UPDATE,
                    0,
                    frame.stream_id,
                    len(frame.payload).to_bytes(4, "big"),
                )
        elif frame.type == frames.PING:
            self._send_in_background(frames.PONG, 0, 0, frame.payload)
        elif frame.type == frames.PONG:
            for index, (payload, waiter) in enumerate(self._ping_waiters):
                if payload == frame.payload and not waiter.done():
                    waiter.set_result(frame.payload)
                    del self._ping_waiters[index]
                    break
        elif frame.type == frames.GOAWAY:
            self._goaway_received = True
        elif frame.type == frames.WINDOW_UPDATE:
            if len(frame.payload) == 4:
                stream = self._streams.get(frame.stream_id)
                if stream is not None:
                    stream.send_window += int.from_bytes(frame.payload, "big")
                    stream.window_event.set()
        elif frame.type == frames.RESUME_ACK:
            if self._resume_future is not None and not self._resume_future.done():
                try:
                    self._resume_future.set_result(decode_headers(frame.payload))
                except ProtocolError as exc:
                    self._resume_future.set_exception(exc)
        elif frame.type == frames.ERROR:
            code, message = frames.decode_error_payload(frame.payload)
            error = ProtocolError(message or "server error", code)
            stream = self._streams.get(frame.stream_id)
            if stream is not None:
                self._fail_stream(stream, error)
            elif frame.stream_id == 0:
                for pending in list(self._streams.values()):
                    self._fail_stream(pending, error)
        # Unknown frame types are ignored in v1.

    def _complete_stream(self, stream: _ClientStream) -> None:
        self._streams.pop(stream.stream_id, None)
        self._unacked.pop(stream.request_id, None)
        if stream.future.done():
            return
        headers = stream.headers or {}
        status = headers.get(":status", 0)
        stream.future.set_result(
            Response(
                status=int(status) if isinstance(status, int) else 0,
                headers={
                    k: v for k, v in headers.items() if not k.startswith(":")
                },
                body=bytes(stream.body),
            )
        )

    def _fail_stream(self, stream: _ClientStream, error: BaseException) -> None:
        self._streams.pop(stream.stream_id, None)
        self._unacked.pop(stream.request_id, None)
        stream.dropped = True
        stream.window_event.set()
        if not stream.future.done():
            stream.future.set_exception(error)

    # -- public API --------------------------------------------------------

    async def request(
        self,
        method: str,
        path: str,
        headers: Optional[Dict[str, Any]] = None,
        body: bytes = b"",
    ) -> Response:
        if self._host is None:
            raise RuntimeError("not connected; call connect() first")
        if self._closed_by_user:
            raise ConnectionError("client is closed")
        user_headers = dict(headers or {})
        request_id = user_headers.pop(":request-id", None)
        if not isinstance(request_id, str) or not request_id:
            request_id = uuid.uuid4().hex
        # Pseudo-headers other than :request-id are owned by the client.
        user_headers = {
            k: v for k, v in user_headers.items() if not k.startswith(":")
        }
        body = bytes(body)
        self._unacked[request_id] = None
        semaphore = self._stream_semaphore
        if semaphore is not None:
            await semaphore.acquire()
        try:
            attempts = self.max_reconnect_attempts + 1
            for attempt in range(attempts):
                try:
                    if not self._connected:
                        await self._ensure_connected()
                    return await self._request_once(
                        method, path, user_headers, body, request_id
                    )
                except _ConnectionLost as exc:
                    if attempt >= attempts - 1 or self._closed_by_user:
                        raise ConnectionError(
                            "request %s %s failed: %s" % (method, path, exc)
                        ) from exc
                    await self._reconnect_after(exc.generation)
            raise ConnectionError("request failed")  # pragma: no cover
        finally:
            self._unacked.pop(request_id, None)
            if semaphore is not None:
                semaphore.release()

    async def _request_once(
        self,
        method: str,
        path: str,
        user_headers: Dict[str, Any],
        body: bytes,
        request_id: str,
    ) -> Response:
        generation = self._generation
        stream_id = self._next_stream_id
        self._next_stream_id += 2
        loop = asyncio.get_running_loop()
        stream = _ClientStream(
            stream_id=stream_id,
            request_id=request_id,
            future=loop.create_future(),
            send_window=self._peer_initial_window,
        )
        self._streams[stream_id] = stream
        headers: Dict[str, Any] = {
            ":method": method,
            ":path": path,
            ":request-id": request_id,
        }
        headers.update(user_headers)
        try:
            await self._send_frame(
                frames.HEADERS,
                frames.FLAG_END_STREAM if not body else 0,
                stream_id,
                encode_headers(headers),
            )
            offset = 0
            while offset < len(body):
                while stream.send_window <= 0:
                    if stream.dropped or stream.future.done():
                        # Surface the drop / stream error.
                        await stream.future
                        raise _ConnectionLost("connection dropped", generation)
                    stream.window_event.clear()
                    await stream.window_event.wait()
                if stream.dropped:
                    await stream.future  # raises the recorded failure
                    raise _ConnectionLost("connection dropped", generation)
                take = min(
                    len(body) - offset,
                    self._peer_max_frame_payload,
                    stream.send_window,
                )
                chunk = body[offset : offset + take]
                wire, was_compressed = frames.compress_if_smaller(
                    chunk, self.compression_negotiated
                )
                stream.send_window -= len(wire)
                offset += take
                flags = frames.FLAG_COMPRESSED if was_compressed else 0
                if offset >= len(body):
                    flags |= frames.FLAG_END_STREAM
                await self._send_frame(frames.DATA, flags, stream_id, wire)
            if self.request_timeout is not None:
                return await asyncio.wait_for(
                    asyncio.shield(stream.future), self.request_timeout
                )
            return await stream.future
        finally:
            self._streams.pop(stream_id, None)

    async def request_many(
        self, requests: Sequence[Tuple[Any, ...]]
    ) -> List[Response]:
        """Run many requests concurrently (multiplexed).

        Each item is ``(method, path)``, ``(method, path, headers)`` or
        ``(method, path, headers, body)``.  Responses are returned in
        request order.
        """
        coroutines = []
        for item in requests:
            if len(item) == 2:
                method, path = item
                coroutines.append(self.request(method, path))
            elif len(item) == 3:
                method, path, headers = item
                coroutines.append(self.request(method, path, headers=headers))
            elif len(item) == 4:
                method, path, headers, body = item
                coroutines.append(
                    self.request(method, path, headers=headers, body=body)
                )
            else:
                raise ValueError(
                    "request_many items must be (method, path[, headers[, body]])"
                )
        return list(await asyncio.gather(*coroutines))

    async def ping(
        self, payload: Optional[bytes] = None, timeout: float = 5.0
    ) -> bytes:
        """Send PING, return the PONG payload (identical 8 bytes)."""
        if payload is None:
            payload = os.urandom(8)
        if len(payload) != 8:
            raise ValueError("PING payload must be exactly 8 bytes")
        await self._ensure_connected()
        loop = asyncio.get_running_loop()
        waiter: asyncio.Future = loop.create_future()
        self._ping_waiters.append((payload, waiter))
        try:
            await self._send_frame(frames.PING, 0, 0, payload)
            return await asyncio.wait_for(asyncio.shield(waiter), timeout)
        finally:
            self._ping_waiters = [
                entry for entry in self._ping_waiters if entry[1] is not waiter
            ]

    async def close(self) -> None:
        """Send GOAWAY and close.  In-flight requests fail; no reconnect."""
        if self._closed_by_user and not self._connected:
            return
        self._closed_by_user = True
        if self._connected and self._writer is not None:
            try:
                last_stream = max(0, self._next_stream_id - 2)
                await self._send_frame(
                    frames.GOAWAY,
                    0,
                    0,
                    last_stream.to_bytes(4, "big") + b"client closing",
                )
            except Exception:
                pass
        self._connected = False
        for stream in list(self._streams.values()):
            stream.dropped = True
            stream.window_event.set()
            if not stream.future.done():
                stream.future.set_exception(ConnectionError("client closed"))
        self._streams.clear()
        self._unacked.clear()
        if self._reader_task is not None and not self._reader_task.done():
            self._reader_task.cancel()
        self._reader_task = None
        if self._writer is not None:
            try:
                self._writer.close()
            except Exception:
                pass
            self._writer = None
