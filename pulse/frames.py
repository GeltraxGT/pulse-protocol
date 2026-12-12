"""Pulse wire framing: connection preface, 13-byte frame header, SETTINGS.

Wire format (v1, see CONTRACT.md):

- Connection preface (client -> server, exactly 8 bytes): ``PULSE\\x01\\x00\\x00``
- Frame header (13 bytes, big-endian)::

      type u8 | flags u8 | stream_id u32 | seq u32 | payload_len u24

  followed by ``payload_len`` payload bytes.  Stream 0 is connection
  control; client-initiated streams are odd, server-initiated even
  (reserved in v1).  ``seq`` is a per-connection, per-sender monotonically
  increasing frame sequence number starting at 1 (preface not counted).
"""

from __future__ import annotations

import asyncio
import socket
import zlib
from dataclasses import dataclass, field
from typing import Callable, Dict, NamedTuple, Optional, Union

__all__ = [
    "PREFACE",
    "FRAME_HEADER_SIZE",
    "MAX_PAYLOAD",
    "SETTINGS",
    "HEADERS",
    "DATA",
    "PING",
    "PONG",
    "GOAWAY",
    "RESUME",
    "WINDOW_UPDATE",
    "ERROR",
    "RESUME_ACK",
    "FLAG_END_STREAM",
    "FLAG_COMPRESSED",
    "ERR_PROTOCOL",
    "ERR_UNKNOWN_STREAM",
    "ERR_FLOW_CONTROL",
    "ERR_FRAME_TOO_LARGE",
    "ERR_BAD_HEADERS",
    "ERR_INTERNAL",
    "SETTING_MAX_CONCURRENT_STREAMS",
    "SETTING_INITIAL_WINDOW",
    "SETTING_COMPRESSION_MASK",
    "SETTING_MAX_FRAME_PAYLOAD",
    "SETTING_SESSION_ID",
    "SETTING_SERVER_NAME",
    "COMPRESSION_ZLIB",
    "DEFAULT_INITIAL_WINDOW",
    "DEFAULT_MAX_FRAME_PAYLOAD",
    "ProtocolError",
    "Frame",
    "FrameHeader",
    "encode_frame",
    "decode_frame",
    "decode_frame_header",
    "encode_settings",
    "decode_settings",
    "encode_error_payload",
    "decode_error_payload",
    "FrameReader",
]

#: Exactly 8 bytes, sent by the client before anything else.
PREFACE = b"PULSE\x01\x00\x00"

FRAME_HEADER_SIZE = 13
MAX_PAYLOAD = (1 << 24) - 1

# Frame types.
SETTINGS = 0x01
HEADERS = 0x02
DATA = 0x03
PING = 0x04
PONG = 0x05
GOAWAY = 0x06
RESUME = 0x07
WINDOW_UPDATE = 0x08
ERROR = 0x09
RESUME_ACK = 0x0A

# Flags.
FLAG_END_STREAM = 0x01
FLAG_COMPRESSED = 0x02  # DATA only, zlib

# ERROR codes.
ERR_PROTOCOL = 1
ERR_UNKNOWN_STREAM = 2
ERR_FLOW_CONTROL = 3
ERR_FRAME_TOO_LARGE = 4
ERR_BAD_HEADERS = 5
ERR_INTERNAL = 6

# SETTINGS keys.
SETTING_MAX_CONCURRENT_STREAMS = 0x01  # u32
SETTING_INITIAL_WINDOW = 0x02  # u32
SETTING_COMPRESSION_MASK = 0x03  # u8, bit0 = zlib
SETTING_MAX_FRAME_PAYLOAD = 0x04  # u32
SETTING_SESSION_ID = 0x05  # UTF-8, server -> client
SETTING_SERVER_NAME = 0x06  # UTF-8

COMPRESSION_ZLIB = 0x01

DEFAULT_INITIAL_WINDOW = 65535
DEFAULT_MAX_FRAME_PAYLOAD = 65535

_U32_SETTING_KEYS = frozenset(
    {
        SETTING_MAX_CONCURRENT_STREAMS,
        SETTING_INITIAL_WINDOW,
        SETTING_MAX_FRAME_PAYLOAD,
    }
)
_STRING_SETTING_KEYS = frozenset({SETTING_SESSION_ID, SETTING_SERVER_NAME})


class ProtocolError(Exception):
    """A wire-protocol violation. ``code`` is one of the ERR_* constants."""

    def __init__(self, message: str, code: int = ERR_PROTOCOL) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass
class Frame:
    """One Pulse frame. ``payload`` is the raw (still compressed, if the
    COMPRESSED flag is set) payload bytes."""

    type: int
    flags: int = 0
    stream_id: int = 0
    seq: int = 0
    payload: bytes = field(default=b"")

    @property
    def end_stream(self) -> bool:
        return bool(self.flags & FLAG_END_STREAM)

    @property
    def compressed(self) -> bool:
        return bool(self.flags & FLAG_COMPRESSED)


class FrameHeader(NamedTuple):
    type: int
    flags: int
    stream_id: int
    seq: int
    payload_len: int


def encode_frame(frame: Frame) -> bytes:
    """Encode ``frame`` to its wire bytes (13-byte header + payload)."""
    payload = bytes(frame.payload)
    if len(payload) > MAX_PAYLOAD:
        raise ProtocolError(
            "payload of %d bytes exceeds max %d" % (len(payload), MAX_PAYLOAD),
            ERR_FRAME_TOO_LARGE,
        )
    if not 0 <= frame.type <= 0xFF:
        raise ProtocolError("frame type out of range: %r" % (frame.type,))
    if not 0 <= frame.flags <= 0xFF:
        raise ProtocolError("frame flags out of range: %r" % (frame.flags,))
    if not 0 <= frame.stream_id <= 0xFFFFFFFF:
        raise ProtocolError("stream_id out of range: %r" % (frame.stream_id,))
    if not 0 <= frame.seq <= 0xFFFFFFFF:
        raise ProtocolError("seq out of range: %r" % (frame.seq,))
    header = (
        bytes((frame.type, frame.flags))
        + frame.stream_id.to_bytes(4, "big")
        + frame.seq.to_bytes(4, "big")
        + len(payload).to_bytes(3, "big")
    )
    return header + payload


def decode_frame_header(data: bytes) -> FrameHeader:
    """Decode a 13-byte frame header."""
    if len(data) < FRAME_HEADER_SIZE:
        raise ProtocolError(
            "frame header needs %d bytes, got %d" % (FRAME_HEADER_SIZE, len(data))
        )
    return FrameHeader(
        type=data[0],
        flags=data[1],
        stream_id=int.from_bytes(data[2:6], "big"),
        seq=int.from_bytes(data[6:10], "big"),
        payload_len=int.from_bytes(data[10:13], "big"),
    )


def decode_frame(data: bytes) -> Frame:
    """Decode exactly one complete frame from ``data``.

    Raises ProtocolError if ``data`` is truncated or has trailing bytes.
    """
    header = decode_frame_header(data)
    expected = FRAME_HEADER_SIZE + header.payload_len
    if len(data) < expected:
        raise ProtocolError(
            "truncated frame: header promises %d payload bytes, got %d"
            % (header.payload_len, len(data) - FRAME_HEADER_SIZE)
        )
    if len(data) > expected:
        raise ProtocolError(
            "trailing bytes after frame: %d extra" % (len(data) - expected)
        )
    return Frame(
        type=header.type,
        flags=header.flags,
        stream_id=header.stream_id,
        seq=header.seq,
        payload=bytes(data[FRAME_HEADER_SIZE:]),
    )


def encode_settings(settings: Dict[int, Union[int, str, bytes]]) -> bytes:
    """Encode a SETTINGS payload: sequence of ``key u8, len u16, value``."""
    out = bytearray()
    for key in sorted(settings):
        value = settings[key]
        if isinstance(value, str):
            raw = value.encode("utf-8")
        elif isinstance(value, (bytes, bytearray)):
            raw = bytes(value)
        elif isinstance(value, bool):
            raise ProtocolError("SETTINGS value for key %#x must not be bool" % key)
        elif isinstance(value, int):
            if key in _U32_SETTING_KEYS:
                raw = value.to_bytes(4, "big")
            elif key == SETTING_COMPRESSION_MASK:
                raw = value.to_bytes(1, "big")
            else:
                # Unknown integer key: encode as u32 (forward-compatible).
                raw = value.to_bytes(4, "big")
        else:
            raise ProtocolError(
                "unsupported SETTINGS value type for key %#x: %r" % (key, type(value))
            )
        if len(raw) > 0xFFFF:
            raise ProtocolError("SETTINGS value for key %#x too long" % key)
        out.append(key)
        out += len(raw).to_bytes(2, "big")
        out += raw
    return bytes(out)


def decode_settings(payload: bytes) -> Dict[int, Union[int, str, bytes]]:
    """Decode a SETTINGS payload.

    Known numeric keys decode to ``int``, known string keys to ``str``;
    unknown keys are preserved as raw ``bytes`` so newer peers do not
    break older ones.
    """
    settings: Dict[int, Union[int, str, bytes]] = {}
    pos = 0
    while pos < len(payload):
        if pos + 3 > len(payload):
            raise ProtocolError("truncated SETTINGS TLV header")
        key = payload[pos]
        length = int.from_bytes(payload[pos + 1 : pos + 3], "big")
        pos += 3
        if pos + length > len(payload):
            raise ProtocolError("truncated SETTINGS value for key %#x" % key)
        raw = bytes(payload[pos : pos + length])
        pos += length
        if key in _U32_SETTING_KEYS:
            if length != 4:
                raise ProtocolError(
                    "SETTINGS key %#x must be u32, got %d bytes" % (key, length)
                )
            settings[key] = int.from_bytes(raw, "big")
        elif key == SETTING_COMPRESSION_MASK:
            if length != 1:
                raise ProtocolError(
                    "compression_mask must be u8, got %d bytes" % length
                )
            settings[key] = raw[0]
        elif key in _STRING_SETTING_KEYS:
            try:
                settings[key] = raw.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise ProtocolError(
                    "SETTINGS key %#x is not valid UTF-8" % key
                ) from exc
        else:
            settings[key] = raw
    return settings


def encode_error_payload(code: int, message: str) -> bytes:
    """ERROR payload: ``code u16`` + UTF-8 message."""
    return code.to_bytes(2, "big") + message.encode("utf-8")


def decode_error_payload(payload: bytes) -> "tuple[int, str]":
    if len(payload) < 2:
        raise ProtocolError("ERROR payload too short")
    code = int.from_bytes(payload[0:2], "big")
    return code, payload[2:].decode("utf-8", "replace")


def compress_if_smaller(chunk: bytes, enabled: bool) -> "tuple[bytes, bool]":
    """zlib-compress ``chunk`` only when enabled *and* actually smaller.

    Returns ``(wire_bytes, was_compressed)``.  This is the contract's
    smaller-only rule: incompressible data is sent raw, never expanded.
    """
    if not enabled or not chunk:
        return chunk, False
    compressed = zlib.compress(chunk)
    if len(compressed) < len(chunk):
        return compressed, True
    return chunk, False


def set_tcp_nodelay(writer: asyncio.StreamWriter) -> None:
    """Disable Nagle's algorithm on a connection, best effort.

    Pulse is a latency-sensitive framed protocol with small control
    frames (WINDOW_UPDATE, PONG); Nagle + delayed ACK would otherwise
    add ~40 ms stalls to flow-control round trips.
    """
    try:
        sock = writer.transport.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except (OSError, AttributeError):
        pass


class FrameReader:
    """Reads frames from an :class:`asyncio.StreamReader`.

    ``max_payload`` bounds a single frame's payload; a peer announcing a
    larger payload gets a ProtocolError (ERR_FRAME_TOO_LARGE) before any
    of the payload is read, so a hostile length prefix cannot make us
    buffer unboundedly.  ``on_bytes`` (optional) is called with the wire
    byte count of every chunk consumed, for byte counters.
    """

    def __init__(
        self,
        reader: asyncio.StreamReader,
        max_payload: int = MAX_PAYLOAD,
        on_bytes: Optional[Callable[[int], None]] = None,
    ) -> None:
        self._reader = reader
        self._max_payload = max_payload
        self._on_bytes = on_bytes

    async def read_exactly(self, n: int) -> bytes:
        data = await self._reader.readexactly(n)
        if self._on_bytes is not None:
            self._on_bytes(len(data))
        return data

    async def read_frame(self) -> Optional[Frame]:
        """Return the next frame, or ``None`` on a clean EOF at a frame
        boundary.  Raises ProtocolError on truncation / oversize, and
        ConnectionResetError etc. propagate from the transport."""
        try:
            header_bytes = await self._reader.readexactly(FRAME_HEADER_SIZE)
        except asyncio.IncompleteReadError as exc:
            if self._on_bytes is not None and exc.partial:
                self._on_bytes(len(exc.partial))
            if not exc.partial:
                return None  # clean EOF between frames
            raise ProtocolError(
                "connection closed mid frame-header (%d of %d bytes)"
                % (len(exc.partial), FRAME_HEADER_SIZE)
            ) from exc
        if self._on_bytes is not None:
            self._on_bytes(len(header_bytes))
        header = decode_frame_header(header_bytes)
        if header.payload_len > self._max_payload:
            raise ProtocolError(
                "frame payload %d exceeds limit %d"
                % (header.payload_len, self._max_payload),
                ERR_FRAME_TOO_LARGE,
            )
        if header.payload_len:
            try:
                payload = await self._reader.readexactly(header.payload_len)
            except asyncio.IncompleteReadError as exc:
                if self._on_bytes is not None and exc.partial:
                    self._on_bytes(len(exc.partial))
                raise ProtocolError(
                    "connection closed mid frame-payload (%d of %d bytes)"
                    % (len(exc.partial), header.payload_len)
                ) from exc
            if self._on_bytes is not None:
                self._on_bytes(len(payload))
        else:
            payload = b""
        return Frame(
            type=header.type,
            flags=header.flags,
            stream_id=header.stream_id,
            seq=header.seq,
            payload=payload,
        )
