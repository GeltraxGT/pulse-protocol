"""Black-box conformance tests for the Pulse Protocol wire format.

These tests are derived from CONTRACT.md / SPEC.md only. They do not
import slice A internals (pulse.frames / pulse.headers); instead the
wire format is reimplemented here, from the specification, and asserted
byte-for-byte. That makes the pure tests meaningful even in a tree
where the implementation does not exist yet, and makes them a genuine
second implementation to check the real one against.

The server tests at the bottom are the exception: they speak raw bytes
over a socket to a real PulseServer, imported through its public API
only (pulse.server.PulseServer). They are skipped unless pulse.server
is importable, so this file passes in isolation and exercises the real
server once slice A is merged.
"""

import asyncio
import importlib.util
import socket
import struct
import unittest
import zlib
from collections import namedtuple

# ---------------------------------------------------------------------------
# Wire constants, copied from CONTRACT.md / SPEC.md sections 4-7 and 13.
# ---------------------------------------------------------------------------

PREFACE = b"PULSE\x01\x00\x00"

FRAME_SETTINGS = 0x01
FRAME_HEADERS = 0x02
FRAME_DATA = 0x03
FRAME_PING = 0x04
FRAME_PONG = 0x05
FRAME_GOAWAY = 0x06
FRAME_RESUME = 0x07
FRAME_WINDOW_UPDATE = 0x08
FRAME_ERROR = 0x09
FRAME_RESUME_ACK = 0x0A

FRAME_TYPES = {
    "SETTINGS": FRAME_SETTINGS,
    "HEADERS": FRAME_HEADERS,
    "DATA": FRAME_DATA,
    "PING": FRAME_PING,
    "PONG": FRAME_PONG,
    "GOAWAY": FRAME_GOAWAY,
    "RESUME": FRAME_RESUME,
    "WINDOW_UPDATE": FRAME_WINDOW_UPDATE,
    "ERROR": FRAME_ERROR,
    "RESUME_ACK": FRAME_RESUME_ACK,
}

FLAG_END_STREAM = 0x01
FLAG_COMPRESSED = 0x02

SETTING_MAX_CONCURRENT_STREAMS = 0x01
SETTING_INITIAL_WINDOW = 0x02
SETTING_COMPRESSION_MASK = 0x03
SETTING_MAX_FRAME_PAYLOAD = 0x04
SETTING_SESSION_ID = 0x05
SETTING_SERVER_NAME = 0x06

# Fixed value lengths for known SETTINGS keys; None means variable.
SETTING_VALUE_LENGTHS = {
    SETTING_MAX_CONCURRENT_STREAMS: 4,
    SETTING_INITIAL_WINDOW: 4,
    SETTING_COMPRESSION_MASK: 1,
    SETTING_MAX_FRAME_PAYLOAD: 4,
    SETTING_SESSION_ID: None,
    SETTING_SERVER_NAME: None,
}

HEADER_TYPE_STRING = 0
HEADER_TYPE_INT = 1
HEADER_TYPE_BOOL = 2
HEADER_TYPE_BYTES = 3
HEADER_TYPE_FLOAT64 = 4

ERROR_PROTOCOL = 1
ERROR_UNKNOWN_STREAM = 2
ERROR_FLOW_CONTROL = 3
ERROR_FRAME_TOO_LARGE = 4
ERROR_BAD_HEADERS = 5
ERROR_INTERNAL = 6

ERROR_CODES = {
    "protocol": ERROR_PROTOCOL,
    "unknown_stream": ERROR_UNKNOWN_STREAM,
    "flow_control": ERROR_FLOW_CONTROL,
    "frame_too_large": ERROR_FRAME_TOO_LARGE,
    "bad_headers": ERROR_BAD_HEADERS,
    "internal": ERROR_INTERNAL,
}

FRAME_HEADER_LEN = 13
MAX_PAYLOAD = 2**24 - 1
DEFAULT_INITIAL_WINDOW = 65535
COMPRESSION_BIT_ZLIB = 0x01


class ProtocolError(ValueError):
    """Raised by the reference codec on any wire-format violation."""


# ---------------------------------------------------------------------------
# Reference codec: an independent reimplementation from the spec.
# ---------------------------------------------------------------------------

def encode_varint(value):
    """Unsigned LEB128, minimal encoding (SPEC section 2)."""
    if value < 0:
        raise ProtocolError("varint cannot encode a negative value")
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def decode_varint(data, offset=0):
    """Decode a varint at offset; return (value, next_offset)."""
    result = 0
    shift = 0
    pos = offset
    while True:
        if pos >= len(data):
            raise ProtocolError("truncated varint")
        if pos - offset >= 10:
            raise ProtocolError("varint too long")
        byte = data[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            break
        shift += 7
    if encode_varint(result) != data[offset:pos]:
        raise ProtocolError("non-minimal varint encoding")
    return result, pos


def encode_zigzag(value):
    """Signed int -> zigzag -> varint (SPEC section 7.1)."""
    return encode_varint((value << 1) if value >= 0 else ((-value << 1) - 1))


def decode_zigzag(data, offset=0):
    raw, pos = decode_varint(data, offset)
    return (raw >> 1) if raw % 2 == 0 else -((raw + 1) >> 1), pos


def _check_header_name(name):
    if not name:
        raise ProtocolError("empty header name")
    try:
        raw = name.encode("ascii")
    except UnicodeEncodeError:
        raise ProtocolError("header name is not ASCII: %r" % name)
    if len(raw) > 255:
        raise ProtocolError("header name longer than 255 bytes")
    for byte in raw:
        if byte < 0x21 or byte > 0x7E or 0x41 <= byte <= 0x5A:
            raise ProtocolError(
                "header name is not lowercase ASCII: %r" % name)
    return raw


def encode_headers(headers):
    """Encode a header block from a dict or list of (name, value) pairs.

    Value types are preserved by tag: str/int/bool/bytes/float.
    bool is tested before int because bool subclasses int in Python.
    """
    items = list(headers.items()) if isinstance(headers, dict) else list(headers)
    out = bytearray(encode_varint(len(items)))
    for name, value in items:
        raw_name = _check_header_name(name)
        out.append(len(raw_name))
        out += raw_name
        if isinstance(value, bool):
            out.append(HEADER_TYPE_BOOL)
            out.append(1 if value else 0)
        elif isinstance(value, str):
            raw = value.encode("utf-8")
            if len(raw) > 0xFFFF:
                raise ProtocolError("string header value too long")
            out.append(HEADER_TYPE_STRING)
            out += struct.pack(">H", len(raw))
            out += raw
        elif isinstance(value, int):
            out.append(HEADER_TYPE_INT)
            out += encode_zigzag(value)
        elif isinstance(value, (bytes, bytearray)):
            raw = bytes(value)
            if len(raw) > 0xFFFF:
                raise ProtocolError("bytes header value too long")
            out.append(HEADER_TYPE_BYTES)
            out += struct.pack(">H", len(raw))
            out += raw
        elif isinstance(value, float):
            out.append(HEADER_TYPE_FLOAT64)
            out += struct.pack(">d", value)
        else:
            raise ProtocolError("unsupported header value type: %r" % type(value))
    return bytes(out)


def decode_headers(data):
    """Decode a header block to a list of (name, value) pairs, in order."""
    count, pos = decode_varint(data, 0)
    items = []
    for _ in range(count):
        if pos >= len(data):
            raise ProtocolError("truncated header block: missing name length")
        name_len = data[pos]
        pos += 1
        if name_len == 0:
            raise ProtocolError("empty header name")
        if pos + name_len > len(data):
            raise ProtocolError("truncated header name")
        try:
            name = data[pos:pos + name_len].decode("ascii")
        except UnicodeDecodeError:
            raise ProtocolError("header name is not ASCII")
        pos += name_len
        _check_header_name(name)
        if pos >= len(data):
            raise ProtocolError("truncated header block: missing value type")
        value_type = data[pos]
        pos += 1
        if value_type == HEADER_TYPE_STRING:
            value, pos = _decode_len_prefixed(data, pos)
            try:
                value = value.decode("utf-8")
            except UnicodeDecodeError:
                raise ProtocolError("string header value is not valid UTF-8")
        elif value_type == HEADER_TYPE_INT:
            value, pos = decode_zigzag(data, pos)
        elif value_type == HEADER_TYPE_BOOL:
            if pos >= len(data):
                raise ProtocolError("truncated bool header value")
            if data[pos] not in (0, 1):
                raise ProtocolError("bool header value is not 0 or 1")
            value = bool(data[pos])
            pos += 1
        elif value_type == HEADER_TYPE_BYTES:
            value, pos = _decode_len_prefixed(data, pos)
        elif value_type == HEADER_TYPE_FLOAT64:
            if pos + 8 > len(data):
                raise ProtocolError("truncated float64 header value")
            value = struct.unpack(">d", data[pos:pos + 8])[0]
            pos += 8
        else:
            raise ProtocolError("unknown header value type: %d" % value_type)
        items.append((name, value))
    if pos != len(data):
        raise ProtocolError("trailing bytes after header block")
    return items


def _decode_len_prefixed(data, pos):
    if pos + 2 > len(data):
        raise ProtocolError("truncated length prefix")
    length = struct.unpack(">H", data[pos:pos + 2])[0]
    pos += 2
    if pos + length > len(data):
        raise ProtocolError("truncated length-prefixed value")
    return data[pos:pos + length], pos + length


def headers_to_dict(items):
    """Collapse decoded pairs to a dict; last value wins (SPEC 7)."""
    result = {}
    for name, value in items:
        result[name] = value
    return result


Frame = namedtuple("Frame", ["type", "flags", "stream_id", "seq", "payload"])


def encode_frame_header(frame_type, flags, stream_id, seq, payload_len):
    if not 0 <= frame_type <= 0xFF:
        raise ProtocolError("frame type out of u8 range")
    if not 0 <= flags <= 0xFF:
        raise ProtocolError("flags out of u8 range")
    if not 0 <= stream_id <= 0xFFFFFFFF:
        raise ProtocolError("stream_id out of u32 range")
    if not 0 <= seq <= 0xFFFFFFFF:
        raise ProtocolError("seq out of u32 range")
    if not 0 <= payload_len <= MAX_PAYLOAD:
        raise ProtocolError("payload_len out of u24 range")
    return (
        bytes([frame_type, flags])
        + struct.pack(">I", stream_id)
        + struct.pack(">I", seq)
        + payload_len.to_bytes(3, "big")
    )


def encode_frame(frame_type, flags, stream_id, seq, payload=b""):
    return (
        encode_frame_header(frame_type, flags, stream_id, seq, len(payload))
        + payload
    )


def decode_frame_header(data):
    """Parse a 13-byte header; return (type, flags, stream_id, seq, len)."""
    if len(data) < FRAME_HEADER_LEN:
        raise ProtocolError("truncated frame header")
    frame_type = data[0]
    flags = data[1]
    stream_id = struct.unpack(">I", data[2:6])[0]
    seq = struct.unpack(">I", data[6:10])[0]
    payload_len = int.from_bytes(data[10:13], "big")
    return frame_type, flags, stream_id, seq, payload_len


def parse_frame(data):
    """Parse exactly one complete frame from data."""
    frame_type, flags, stream_id, seq, payload_len = decode_frame_header(data)
    if len(data) < FRAME_HEADER_LEN + payload_len:
        raise ProtocolError("truncated frame payload")
    if len(data) > FRAME_HEADER_LEN + payload_len:
        raise ProtocolError("trailing bytes after frame")
    return Frame(frame_type, flags, stream_id, seq,
                 data[FRAME_HEADER_LEN:])


class IncrementalDecoder:
    """Feed bytes as they arrive; get complete frames out.

    Validates frame type and payload length as soon as the 13-byte
    header is available, before the payload arrives (SPEC 5.1, 5.3).
    """

    def __init__(self, max_payload=MAX_PAYLOAD):
        self._buffer = bytearray()
        self._max_payload = max_payload

    def feed(self, data):
        self._buffer += data
        frames = []
        while len(self._buffer) >= FRAME_HEADER_LEN:
            frame_type, flags, stream_id, seq, payload_len = \
                decode_frame_header(bytes(self._buffer[:FRAME_HEADER_LEN]))
            if frame_type not in FRAME_TYPES.values():
                raise ProtocolError("unknown frame type: 0x%02x" % frame_type)
            if payload_len > self._max_payload:
                raise ProtocolError(
                    "payload_len %d exceeds limit %d"
                    % (payload_len, self._max_payload))
            if len(self._buffer) < FRAME_HEADER_LEN + payload_len:
                break
            payload = bytes(
                self._buffer[FRAME_HEADER_LEN:FRAME_HEADER_LEN + payload_len])
            del self._buffer[:FRAME_HEADER_LEN + payload_len]
            frames.append(Frame(frame_type, flags, stream_id, seq, payload))
        return frames


def encode_settings(settings):
    """Encode a SETTINGS payload from a list of (key, value-bytes)."""
    out = bytearray()
    for key, value in settings:
        if len(value) > 0xFFFF:
            raise ProtocolError("SETTINGS value too long")
        out.append(key)
        out += struct.pack(">H", len(value))
        out += value
    return bytes(out)


def decode_settings(data):
    """Decode a SETTINGS payload to a dict key -> raw value bytes.

    Unknown keys are kept (a receiver ignores them, SPEC 6); known
    fixed-length keys are length-checked. Last duplicate wins.
    """
    result = {}
    pos = 0
    while pos < len(data):
        if pos + 3 > len(data):
            raise ProtocolError("truncated SETTINGS record header")
        key = data[pos]
        length = struct.unpack(">H", data[pos + 1:pos + 3])[0]
        pos += 3
        if pos + length > len(data):
            raise ProtocolError("truncated SETTINGS value")
        value = data[pos:pos + length]
        pos += length
        expected = SETTING_VALUE_LENGTHS.get(key, None)
        if key in SETTING_VALUE_LENGTHS and expected is not None \
                and length != expected:
            raise ProtocolError(
                "SETTINGS key 0x%02x has length %d, expected %d"
                % (key, length, expected))
        result[key] = value
    return result


def encode_error_payload(code, message):
    return struct.pack(">H", code) + message.encode("utf-8")


def decode_error_payload(data):
    if len(data) < 2:
        raise ProtocolError("truncated ERROR payload")
    return struct.unpack(">H", data[:2])[0], data[2:].decode("utf-8")


def encode_goaway_payload(last_stream_id, message):
    return struct.pack(">I", last_stream_id) + message.encode("utf-8")


def decode_goaway_payload(data):
    if len(data) < 4:
        raise ProtocolError("truncated GOAWAY payload")
    return struct.unpack(">I", data[:4])[0], data[4:].decode("utf-8")


def encode_window_update_payload(increment):
    if increment <= 0:
        raise ProtocolError("WINDOW_UPDATE increment must be positive")
    return struct.pack(">I", increment)


def decode_window_update_payload(data):
    if len(data) != 4:
        raise ProtocolError("WINDOW_UPDATE payload must be exactly 4 bytes")
    return struct.unpack(">I", data)[0]


def is_client_stream(stream_id):
    return stream_id != 0 and stream_id % 2 == 1


def is_server_stream(stream_id):
    return stream_id != 0 and stream_id % 2 == 0


class SeqCounter:
    """Per-connection, per-sender sequence numbers, starting at 1."""

    def __init__(self):
        self._next = 1

    def next(self):
        value = self._next
        self._next += 1
        return value


class Window:
    """Reference flow-control accounting for one stream direction."""

    def __init__(self, initial=DEFAULT_INITIAL_WINDOW):
        self.available = initial

    def consume(self, nbytes):
        if nbytes > self.available:
            raise ProtocolError(
                "DATA of %d bytes exceeds window %d"
                % (nbytes, self.available))
        self.available -= nbytes

    def grant(self, increment):
        if increment <= 0:
            raise ProtocolError("WINDOW_UPDATE increment must be positive")
        self.available += increment


def should_compress(local_mask, peer_mask, original, compressed):
    """Compression rule (SPEC 10): both advertised bit 0, and smaller."""
    return bool(
        local_mask & COMPRESSION_BIT_ZLIB
        and peer_mask & COMPRESSION_BIT_ZLIB
        and len(compressed) < len(original)
    )


def validate_frame_flags(frame, compression_negotiated):
    if frame.flags & FLAG_COMPRESSED:
        if frame.type != FRAME_DATA:
            raise ProtocolError("COMPRESSED flag on non-DATA frame")
        if not compression_negotiated:
            raise ProtocolError("COMPRESSED DATA without negotiation")


# ---------------------------------------------------------------------------
# Pure wire-format conformance: exact bytes from CONTRACT.md / SPEC.md.
# ---------------------------------------------------------------------------

class PrefaceTests(unittest.TestCase):
    def test_preface_exact_bytes(self):
        self.assertEqual(PREFACE, bytes(
            [0x50, 0x55, 0x4C, 0x53, 0x45, 0x01, 0x00, 0x00]))
        self.assertEqual(len(PREFACE), 8)

    def test_preface_is_pulse_plus_version_1(self):
        self.assertEqual(PREFACE[:5], b"PULSE")
        self.assertEqual(PREFACE[5], 1)       # version
        self.assertEqual(PREFACE[6:], b"\x00\x00")  # reserved


class RegistryTests(unittest.TestCase):
    def test_frame_type_codes_exact(self):
        self.assertEqual(FRAME_TYPES, {
            "SETTINGS": 0x01, "HEADERS": 0x02, "DATA": 0x03,
            "PING": 0x04, "PONG": 0x05, "GOAWAY": 0x06, "RESUME": 0x07,
            "WINDOW_UPDATE": 0x08, "ERROR": 0x09, "RESUME_ACK": 0x0A,
        })

    def test_flag_bits_exact(self):
        self.assertEqual(FLAG_END_STREAM, 0x01)
        self.assertEqual(FLAG_COMPRESSED, 0x02)

    def test_settings_keys_exact(self):
        self.assertEqual(SETTING_MAX_CONCURRENT_STREAMS, 0x01)
        self.assertEqual(SETTING_INITIAL_WINDOW, 0x02)
        self.assertEqual(SETTING_COMPRESSION_MASK, 0x03)
        self.assertEqual(SETTING_MAX_FRAME_PAYLOAD, 0x04)
        self.assertEqual(SETTING_SESSION_ID, 0x05)
        self.assertEqual(SETTING_SERVER_NAME, 0x06)

    def test_header_value_type_codes_exact(self):
        self.assertEqual(
            [HEADER_TYPE_STRING, HEADER_TYPE_INT, HEADER_TYPE_BOOL,
             HEADER_TYPE_BYTES, HEADER_TYPE_FLOAT64],
            [0, 1, 2, 3, 4])

    def test_error_codes_exact(self):
        self.assertEqual(ERROR_CODES, {
            "protocol": 1, "unknown_stream": 2, "flow_control": 3,
            "frame_too_large": 4, "bad_headers": 5, "internal": 6,
        })


class FrameLayoutTests(unittest.TestCase):
    def test_header_is_13_bytes_big_endian(self):
        wire = encode_frame(FRAME_HEADERS, FLAG_END_STREAM, 1, 2, b"abc")
        self.assertEqual(wire, bytes.fromhex(
            "02 01"              # type HEADERS, flags END_STREAM
            " 00 00 00 01"       # stream_id 1 (u32 BE)
            " 00 00 00 02"       # seq 2 (u32 BE)
            " 00 00 03"          # payload_len 3 (u24 BE)
            " 61 62 63"))        # "abc"
        self.assertEqual(len(wire), FRAME_HEADER_LEN + 3)

    def test_field_offsets(self):
        wire = encode_frame(FRAME_DATA, 0, 0x01020304, 0x05060708, b"x")
        self.assertEqual(wire[0], FRAME_DATA)
        self.assertEqual(wire[1], 0)
        self.assertEqual(wire[2:6], bytes.fromhex("01020304"))
        self.assertEqual(wire[6:10], bytes.fromhex("05060708"))
        self.assertEqual(wire[10:13], bytes.fromhex("000001"))
        self.assertEqual(wire[13:], b"x")

    def test_ping_frame_exact_bytes(self):
        # SPEC 12.1 worked example.
        wire = encode_frame(FRAME_PING, 0, 0, 3, b"12345678")
        self.assertEqual(wire, bytes.fromhex(
            "04 00 00 00 00 00 00 00 00 03 00 00 08"
            " 31 32 33 34 35 36 37 38"))

    def test_round_trip_all_frame_types(self):
        for name, code in FRAME_TYPES.items():
            with self.subTest(frame=name):
                frame = parse_frame(encode_frame(code, 0, 0, 1, b"payload"))
                self.assertEqual(frame.type, code)
                self.assertEqual(frame.payload, b"payload")

    def test_empty_payload(self):
        wire = encode_frame(FRAME_SETTINGS, 0, 0, 1, b"")
        self.assertEqual(len(wire), FRAME_HEADER_LEN)
        self.assertEqual(wire[10:13], b"\x00\x00\x00")
        self.assertEqual(parse_frame(wire).payload, b"")

    def test_payload_len_u24_boundary(self):
        header = encode_frame_header(FRAME_DATA, 0, 1, 1, MAX_PAYLOAD)
        self.assertEqual(header[10:13], b"\xff\xff\xff")
        self.assertEqual(decode_frame_header(header)[4], 16777215)
        with self.assertRaises(ProtocolError):
            encode_frame_header(FRAME_DATA, 0, 1, 1, MAX_PAYLOAD + 1)
        with self.assertRaises(ProtocolError):
            encode_frame_header(FRAME_DATA, 0, 1, 1, -1)

    def test_stream_id_parity(self):
        self.assertFalse(is_client_stream(0))   # connection control
        self.assertFalse(is_server_stream(0))
        for stream_id in (1, 3, 5, 101, 2**32 - 1):
            self.assertTrue(is_client_stream(stream_id))
            self.assertFalse(is_server_stream(stream_id))
        for stream_id in (2, 4, 100, 2**32 - 2):
            self.assertTrue(is_server_stream(stream_id))
            self.assertFalse(is_client_stream(stream_id))

    def test_seq_starts_at_1_and_increments(self):
        counter = SeqCounter()
        self.assertEqual([counter.next() for _ in range(4)], [1, 2, 3, 4])

    def test_truncated_frame_rejected(self):
        with self.assertRaises(ProtocolError):
            parse_frame(b"\x02\x01\x00")
        wire = encode_frame(FRAME_DATA, 0, 1, 1, b"hello")
        with self.assertRaises(ProtocolError):
            parse_frame(wire[:-1])
        with self.assertRaises(ProtocolError):
            parse_frame(wire + b"extra")


class IncrementalDecoderTests(unittest.TestCase):
    def test_byte_by_byte_feed(self):
        wire = encode_frame(FRAME_HEADERS, FLAG_END_STREAM, 1, 1, b"abc")
        decoder = IncrementalDecoder()
        frames = []
        for i in range(len(wire)):
            frames += decoder.feed(wire[i:i + 1])
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0].payload, b"abc")

    def test_coalesced_frames(self):
        wire = (encode_frame(FRAME_PING, 0, 0, 1, b"12345678")
                + encode_frame(FRAME_PONG, 0, 0, 2, b"12345678"))
        frames = IncrementalDecoder().feed(wire)
        self.assertEqual([f.type for f in frames], [FRAME_PING, FRAME_PONG])
        self.assertEqual([f.seq for f in frames], [1, 2])

    def test_split_header_and_payload(self):
        wire = encode_frame(FRAME_DATA, 0, 3, 7, b"0123456789")
        decoder = IncrementalDecoder()
        self.assertEqual(decoder.feed(wire[:5]), [])
        self.assertEqual(decoder.feed(wire[5:FRAME_HEADER_LEN]), [])
        self.assertEqual(decoder.feed(wire[FRAME_HEADER_LEN:-1]), [])
        frames = decoder.feed(wire[-1:])
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0].stream_id, 3)

    def test_unknown_frame_type_rejected_at_header(self):
        # Only the header is fed: rejection must not wait for a payload.
        header = encode_frame_header(0x7F, 0, 0, 1, 100)
        with self.assertRaises(ProtocolError):
            IncrementalDecoder().feed(header)

    def test_oversized_payload_rejected_at_header(self):
        header = encode_frame_header(FRAME_HEADERS, 0, 1, 1, 100000)
        with self.assertRaises(ProtocolError):
            IncrementalDecoder(max_payload=65535).feed(header)
        # Exactly at the limit is fine (frame just incomplete).
        ok = encode_frame_header(FRAME_HEADERS, 0, 1, 1, 65535)
        self.assertEqual(IncrementalDecoder(max_payload=65535).feed(ok), [])

    def test_interleaved_streams_keep_per_stream_order(self):
        wire = b"".join([
            encode_frame(FRAME_HEADERS, 0, 1, 1, b"h1"),
            encode_frame(FRAME_HEADERS, 0, 3, 2, b"h3"),
            encode_frame(FRAME_DATA, 0, 1, 3, b"d1a"),
            encode_frame(FRAME_DATA, FLAG_END_STREAM, 3, 4, b"d3"),
            encode_frame(FRAME_DATA, FLAG_END_STREAM, 1, 5, b"d1b"),
        ])
        frames = IncrementalDecoder().feed(wire)
        self.assertEqual([f.seq for f in frames], [1, 2, 3, 4, 5])
        by_stream = {}
        for frame in frames:
            by_stream.setdefault(frame.stream_id, []).append(frame.payload)
        self.assertEqual(by_stream[1], [b"h1", b"d1a", b"d1b"])
        self.assertEqual(by_stream[3], [b"h3", b"d3"])


class SettingsTests(unittest.TestCase):
    def test_client_settings_exact_bytes(self):
        # SPEC section 6 worked example.
        payload = encode_settings([
            (SETTING_MAX_CONCURRENT_STREAMS, struct.pack(">I", 100)),
            (SETTING_INITIAL_WINDOW, struct.pack(">I", 65535)),
            (SETTING_COMPRESSION_MASK, b"\x01"),
            (SETTING_MAX_FRAME_PAYLOAD, struct.pack(">I", 1048576)),
        ])
        self.assertEqual(payload, bytes.fromhex(
            "01 00 04 00 00 00 64"
            " 02 00 04 00 00 ff ff"
            " 03 00 01 01"
            " 04 00 04 00 10 00 00"))
        self.assertEqual(len(payload), 25)

    def test_server_settings_exact_bytes(self):
        payload = encode_settings([
            (SETTING_SESSION_ID, b"s-123"),
            (SETTING_SERVER_NAME, b"pulse/0.1"),
        ])
        self.assertEqual(payload, bytes.fromhex(
            "05 00 05 73 2d 31 32 33"
            " 06 00 09 70 75 6c 73 65 2f 30 2e 31"))
        decoded = decode_settings(payload)
        self.assertEqual(decoded[SETTING_SESSION_ID].decode("utf-8"), "s-123")
        self.assertEqual(decoded[SETTING_SERVER_NAME].decode("utf-8"),
                         "pulse/0.1")

    def test_round_trip_values(self):
        payload = encode_settings([
            (SETTING_MAX_CONCURRENT_STREAMS, struct.pack(">I", 7)),
            (SETTING_COMPRESSION_MASK, b"\x01"),
        ])
        decoded = decode_settings(payload)
        self.assertEqual(
            struct.unpack(">I", decoded[SETTING_MAX_CONCURRENT_STREAMS])[0], 7)
        self.assertEqual(decoded[SETTING_COMPRESSION_MASK], b"\x01")

    def test_empty_settings_is_all_defaults(self):
        self.assertEqual(decode_settings(b""), {})

    def test_unknown_key_skipped_by_length(self):
        payload = encode_settings([
            (0x40, b"future"),                       # unknown key
            (SETTING_COMPRESSION_MASK, b"\x01"),
        ])
        decoded = decode_settings(payload)
        self.assertEqual(decoded[0x40], b"future")
        self.assertEqual(decoded[SETTING_COMPRESSION_MASK], b"\x01")

    def test_duplicate_key_last_wins(self):
        payload = encode_settings([
            (SETTING_COMPRESSION_MASK, b"\x00"),
            (SETTING_COMPRESSION_MASK, b"\x01"),
        ])
        self.assertEqual(decode_settings(payload)[SETTING_COMPRESSION_MASK],
                         b"\x01")

    def test_wrong_fixed_length_rejected(self):
        payload = encode_settings([(SETTING_INITIAL_WINDOW, b"\x00\x01")])
        with self.assertRaises(ProtocolError):
            decode_settings(payload)
        payload = encode_settings([(SETTING_COMPRESSION_MASK, b"\x01\x02")])
        with self.assertRaises(ProtocolError):
            decode_settings(payload)

    def test_truncated_settings_rejected(self):
        with self.assertRaises(ProtocolError):
            decode_settings(b"\x01\x00")
        with self.assertRaises(ProtocolError):
            decode_settings(b"\x01\x00\x04\x00\x00")


class VarintTests(unittest.TestCase):
    def test_varint_exact_bytes(self):
        cases = {
            0: "00", 1: "01", 63: "3f", 127: "7f", 128: "80 01",
            300: "ac 02", 16384: "80 80 01",
            2**32 - 1: "ff ff ff ff 0f",
        }
        for value, hex_bytes in cases.items():
            with self.subTest(value=value):
                self.assertEqual(encode_varint(value),
                                 bytes.fromhex(hex_bytes))
                decoded, pos = decode_varint(bytes.fromhex(hex_bytes))
                self.assertEqual(decoded, value)
                self.assertEqual(pos, len(bytes.fromhex(hex_bytes)))

    def test_zigzag_exact_bytes(self):
        cases = {
            0: "00", -1: "01", 1: "02", -2: "03", 63: "7e",
            64: "80 01", 200: "90 03", 300: "d8 04", -300: "d7 04",
            2**31 - 1: "fe ff ff ff 0f", -2**31: "ff ff ff ff 0f",
        }
        for value, hex_bytes in cases.items():
            with self.subTest(value=value):
                self.assertEqual(encode_zigzag(value),
                                 bytes.fromhex(hex_bytes))
                decoded, _ = decode_zigzag(bytes.fromhex(hex_bytes))
                self.assertEqual(decoded, value)

    def test_truncated_and_nonminimal_varint_rejected(self):
        with self.assertRaises(ProtocolError):
            decode_varint(b"\x80")
        with self.assertRaises(ProtocolError):
            decode_varint(b"\x80\x00")   # 0 in two bytes: non-minimal
        with self.assertRaises(ProtocolError):
            encode_varint(-1)


class TypedHeaderTests(unittest.TestCase):
    def test_request_block_exact_bytes(self):
        # SPEC 7.3 worked example.
        block = encode_headers([
            (":method", "GET"), (":path", "/hello"),
            (":request-id", "r-1"),
        ])
        self.assertEqual(block, bytes.fromhex(
            "03"
            " 07 3a 6d 65 74 68 6f 64 00 00 03 47 45 54"
            " 05 3a 70 61 74 68 00 00 06 2f 68 65 6c 6c 6f"
            " 0b 3a 72 65 71 75 65 73 74 2d 69 64 00 00 03 72 2d 31"))
        self.assertEqual(len(block), 48)

    def test_response_block_exact_bytes_status_is_int(self):
        block = encode_headers([
            (":status", 200), ("content-type", "text/plain"),
        ])
        self.assertEqual(block, bytes.fromhex(
            "02"
            " 07 3a 73 74 61 74 75 73 01 90 03"
            " 0c 63 6f 6e 74 65 6e 74 2d 74 79 70 65"
            " 00 00 0a 74 65 78 74 2f 70 6c 61 69 6e"))
        decoded = headers_to_dict(decode_headers(block))
        self.assertEqual(decoded[":status"], 200)
        self.assertIs(type(decoded[":status"]), int)

    def test_all_value_types_exact_bytes(self):
        block = encode_headers([
            ("x-count", -300), ("x-flag", True),
            ("x-ratio", 1.5), ("x-blob", b"\x00\xff"),
        ])
        self.assertEqual(block, bytes.fromhex(
            "04"
            " 07 78 2d 63 6f 75 6e 74 01 d7 04"
            " 06 78 2d 66 6c 61 67 02 01"
            " 07 78 2d 72 61 74 69 6f 04 3f f8 00 00 00 00 00 00"
            " 06 78 2d 62 6c 6f 62 03 00 02 00 ff"))

    def test_types_preserved_round_trip(self):
        original = [
            ("s", "hello"), ("i", -42), ("b-true", True),
            ("b-false", False), ("raw", b"\x00\x01\xfe"), ("f", -0.25),
            ("zero-int", 0), ("empty-string", ""), ("empty-bytes", b""),
        ]
        decoded = decode_headers(encode_headers(original))
        self.assertEqual(decoded, original)
        types = {name: type(value) for name, value in decoded}
        self.assertIs(types["b-true"], bool)    # not int
        self.assertIs(types["i"], int)          # not bool
        self.assertIs(types["raw"], bytes)
        self.assertIs(types["f"], float)
        self.assertIs(types["s"], str)

    def test_bool_not_encoded_as_int(self):
        # The Python bool-is-int trap: True must carry type tag 2.
        block = encode_headers([("x", True)])
        self.assertEqual(block, bytes.fromhex("01 01 78 02 01"))
        block = encode_headers([("x", 1)])
        self.assertEqual(block, bytes.fromhex("01 01 78 01 02"))

    def test_string_length_counts_utf8_bytes(self):
        block = encode_headers([("x-name", "héllo")])
        self.assertEqual(block, bytes.fromhex(
            "01 06 78 2d 6e 61 6d 65 00 00 06 68 c3 a9 6c 6c 6f"))
        self.assertEqual(decode_headers(block), [("x-name", "héllo")])

    def test_float64_bit_exact(self):
        for value in (0.0, -0.0, 1.5, float("inf"), float("-inf")):
            with self.subTest(value=value):
                decoded = decode_headers(encode_headers([("f", value)]))
                self.assertEqual(
                    struct.pack(">d", decoded[0][1]),
                    struct.pack(">d", value))

    def test_count_is_varint(self):
        headers = [("h%d" % i, i) for i in range(130)]
        block = encode_headers(headers)
        self.assertEqual(block[:2], bytes.fromhex("82 01"))  # 130 varint
        self.assertEqual(decode_headers(block), headers)

    def test_empty_block(self):
        self.assertEqual(encode_headers([]), b"\x00")
        self.assertEqual(decode_headers(b"\x00"), [])

    def test_duplicate_names_last_wins_in_dict(self):
        block = encode_headers([("x", 1), ("x", 2)])
        self.assertEqual(decode_headers(block), [("x", 1), ("x", 2)])
        self.assertEqual(headers_to_dict(decode_headers(block)), {"x": 2})

    def test_bad_names_rejected(self):
        for name in ("Content-Type", "X", "", "has space", "café"):
            with self.subTest(name=name):
                with self.assertRaises(ProtocolError):
                    encode_headers([(name, "v")])
        # Uppercase arriving on the wire is bad_headers too.
        with self.assertRaises(ProtocolError):
            decode_headers(bytes.fromhex("01 01 58 00 00 01 76"))

    def test_unknown_value_type_rejected(self):
        with self.assertRaises(ProtocolError):
            decode_headers(bytes.fromhex("01 01 78 09 00"))

    def test_bad_bool_byte_rejected(self):
        with self.assertRaises(ProtocolError):
            decode_headers(bytes.fromhex("01 01 78 02 02"))

    def test_invalid_utf8_string_rejected(self):
        with self.assertRaises(ProtocolError):
            decode_headers(bytes.fromhex("01 01 78 00 00 01 ff"))

    def test_truncated_block_rejected(self):
        block = encode_headers([(":method", "GET")])
        for cut in range(len(block)):
            with self.subTest(cut=cut):
                with self.assertRaises(ProtocolError):
                    decode_headers(block[:cut])
        with self.assertRaises(ProtocolError):
            decode_headers(block + b"\x00")  # trailing bytes


class ControlPayloadTests(unittest.TestCase):
    def test_error_payload_exact_bytes(self):
        payload = encode_error_payload(ERROR_FRAME_TOO_LARGE, "too large")
        self.assertEqual(payload, bytes.fromhex(
            "00 04 74 6f 6f 20 6c 61 72 67 65"))
        self.assertEqual(decode_error_payload(payload), (4, "too large"))
        self.assertEqual(decode_error_payload(
            encode_error_payload(ERROR_INTERNAL, "")), (6, ""))

    def test_goaway_payload_exact_bytes(self):
        payload = encode_goaway_payload(7, "bye")
        self.assertEqual(payload, bytes.fromhex("00 00 00 07 62 79 65"))
        self.assertEqual(decode_goaway_payload(payload), (7, "bye"))
        self.assertEqual(decode_goaway_payload(
            encode_goaway_payload(0, "")), (0, ""))

    def test_window_update_payload_exact_bytes(self):
        self.assertEqual(encode_window_update_payload(65535),
                         bytes.fromhex("00 00 ff ff"))
        self.assertEqual(
            decode_window_update_payload(bytes.fromhex("00 00 ff ff")), 65535)
        with self.assertRaises(ProtocolError):
            encode_window_update_payload(0)
        with self.assertRaises(ProtocolError):
            decode_window_update_payload(b"\x00\x00\xff")

    def test_ping_payload_is_8_opaque_bytes(self):
        payload = bytes([0x00, 0xFF, 0x10, 0x80, 0x7F, 0x01, 0xFE, 0x42])
        frame = parse_frame(encode_frame(FRAME_PING, 0, 0, 1, payload))
        self.assertEqual(frame.payload, payload)
        self.assertEqual(len(frame.payload), 8)


class ResumePayloadTests(unittest.TestCase):
    def test_resume_block_exact_bytes(self):
        # SPEC 11.3 worked example.
        block = encode_headers([
            ("session-id", "s-123"), ("pending", "r-1,r-2"),
        ])
        self.assertEqual(block, bytes.fromhex(
            "02"
            " 0a 73 65 73 73 69 6f 6e 2d 69 64 00 00 05 73 2d 31 32 33"
            " 07 70 65 6e 64 69 6e 67 00 00 07 72 2d 31 2c 72 2d 32"))

    def test_resume_ack_block_exact_bytes(self):
        block = encode_headers([
            ("completed", "r-1"), ("unknown", "r-2"),
        ])
        self.assertEqual(block, bytes.fromhex(
            "02"
            " 09 63 6f 6d 70 6c 65 74 65 64 00 00 03 72 2d 31"
            " 07 75 6e 6b 6e 6f 77 6e 00 00 03 72 2d 32"))

    def test_pending_ids_comma_join_round_trip(self):
        pending = ["r-1", "r-2", "r-3"]
        block = encode_headers([
            ("session-id", "s-9"), ("pending", ",".join(pending)),
        ])
        decoded = headers_to_dict(decode_headers(block))
        self.assertEqual(decoded["pending"].split(","), pending)
        empty = headers_to_dict(decode_headers(encode_headers([
            ("session-id", "s-9"), ("pending", ""),
        ])))
        self.assertEqual(empty["pending"], "")


class CompressionTests(unittest.TestCase):
    def test_negotiation_requires_both_peers(self):
        original = b"hello hello hello hello hello"
        compressed = zlib.compress(original)
        self.assertLess(len(compressed), len(original))
        self.assertTrue(should_compress(1, 1, original, compressed))
        self.assertFalse(should_compress(0, 1, original, compressed))
        self.assertFalse(should_compress(1, 0, original, compressed))
        self.assertFalse(should_compress(0, 0, original, compressed))

    def test_no_compression_when_not_smaller(self):
        original = b"hi"
        compressed = zlib.compress(original)
        self.assertGreaterEqual(len(compressed), len(original))
        self.assertFalse(should_compress(1, 1, original, compressed))

    def test_compressed_data_frame_round_trip(self):
        original = b"hello hello hello hello hello"
        compressed = zlib.compress(original)
        wire = encode_frame(FRAME_DATA, FLAG_COMPRESSED | FLAG_END_STREAM,
                            1, 4, compressed)
        frame = parse_frame(wire)
        self.assertTrue(frame.flags & FLAG_COMPRESSED)
        self.assertTrue(frame.flags & FLAG_END_STREAM)
        self.assertEqual(zlib.decompress(frame.payload), original)
        validate_frame_flags(frame, compression_negotiated=True)

    def test_compressed_flag_only_on_data_and_only_negotiated(self):
        headers_frame = Frame(FRAME_HEADERS, FLAG_COMPRESSED, 1, 1, b"")
        with self.assertRaises(ProtocolError):
            validate_frame_flags(headers_frame, compression_negotiated=True)
        data_frame = Frame(FRAME_DATA, FLAG_COMPRESSED, 1, 1, b"")
        with self.assertRaises(ProtocolError):
            validate_frame_flags(data_frame, compression_negotiated=False)


class FlowControlTests(unittest.TestCase):
    def test_default_window_is_65535(self):
        self.assertEqual(Window().available, 65535)
        self.assertEqual(DEFAULT_INITIAL_WINDOW, 65535)

    def test_consume_up_to_window_then_blocked(self):
        window = Window()
        window.consume(65535)
        self.assertEqual(window.available, 0)
        with self.assertRaises(ProtocolError):
            window.consume(1)

    def test_window_update_replenishes(self):
        window = Window(initial=100)
        window.consume(100)
        window.grant(decode_window_update_payload(
            encode_window_update_payload(50)))
        self.assertEqual(window.available, 50)
        window.consume(50)
        with self.assertRaises(ProtocolError):
            window.consume(1)
        with self.assertRaises(ProtocolError):
            window.grant(0)

    def test_windows_are_per_stream(self):
        stream1, stream3 = Window(initial=10), Window(initial=10)
        stream1.consume(10)
        stream3.consume(10)   # unaffected by stream 1
        self.assertEqual(stream3.available, 0)


# ---------------------------------------------------------------------------
# Server conformance: raw bytes over a socket to a real PulseServer.
#
# Only the public API is touched (pulse.server.PulseServer, and the
# Response type the handler must return). Everything on the wire is
# produced and parsed by the reference codec above, never by slice A
# internals, so a framing bug in the implementation cannot hide behind
# the same bug in the test.
# ---------------------------------------------------------------------------

HAS_SERVER = importlib.util.find_spec("pulse.server") is not None


def _free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class RawClient:
    """Minimal raw-socket Pulse peer speaking reference-codec bytes."""

    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer
        self.seq = SeqCounter()
        self.received = []      # every frame read, in order

    @classmethod
    async def connect(cls, port):
        last_error = None
        for _ in range(50):
            try:
                reader, writer = await asyncio.open_connection(
                    "127.0.0.1", port)
                return cls(reader, writer)
            except ConnectionRefusedError as exc:  # server still starting
                last_error = exc
                await asyncio.sleep(0.05)
        raise last_error

    async def send_raw(self, data):
        self.writer.write(data)
        await self.writer.drain()

    async def send_frame(self, frame_type, flags, stream_id, payload=b""):
        await self.send_raw(encode_frame(
            frame_type, flags, stream_id, self.seq.next(), payload))

    async def handshake(self):
        """Preface + client SETTINGS (compression off, generous limits)."""
        await self.send_raw(PREFACE)
        await self.send_frame(FRAME_SETTINGS, 0, 0, encode_settings([
            (SETTING_MAX_CONCURRENT_STREAMS, struct.pack(">I", 100)),
            (SETTING_INITIAL_WINDOW, struct.pack(">I", DEFAULT_INITIAL_WINDOW)),
            (SETTING_COMPRESSION_MASK, b"\x00"),
            (SETTING_MAX_FRAME_PAYLOAD, struct.pack(">I", 1048576)),
        ]))

    async def read_frame(self, timeout=5.0):
        header = await asyncio.wait_for(
            self.reader.readexactly(FRAME_HEADER_LEN), timeout)
        frame_type, flags, stream_id, seq, payload_len = \
            decode_frame_header(header)
        payload = await asyncio.wait_for(
            self.reader.readexactly(payload_len), timeout) \
            if payload_len else b""
        frame = Frame(frame_type, flags, stream_id, seq, payload)
        self.received.append(frame)
        return frame

    async def read_until(self, predicate, timeout=5.0):
        """Read frames until predicate(frame); return that frame."""
        while True:
            frame = await self.read_frame(timeout)
            if predicate(frame):
                return frame

    async def expect_error_or_close(self, timeout=5.0):
        """Pass on an ERROR/GOAWAY frame or a closed connection.

        Returns the ERROR code, or None if the peer simply closed.
        Fails on timeout or on any other frame type.
        """
        try:
            while True:
                frame = await self.read_frame(timeout)
                if frame.type == FRAME_ERROR:
                    code, _message = decode_error_payload(frame.payload)
                    return code
                if frame.type == FRAME_GOAWAY:
                    return None
                raise AssertionError(
                    "expected ERROR or close, got frame type 0x%02x"
                    % frame.type)
        except (asyncio.IncompleteReadError, ConnectionResetError):
            return None

    async def close(self):
        self.writer.close()
        try:
            await asyncio.wait_for(self.writer.wait_closed(), 2.0)
        except (asyncio.TimeoutError, ConnectionResetError):
            pass


@unittest.skipUnless(HAS_SERVER, "pulse.server not present (slice A)")
class ServerConformanceTests(unittest.IsolatedAsyncioTestCase):
    """Black-box tests against a real PulseServer over a raw socket."""

    async def asyncSetUp(self):
        from pulse.server import PulseServer

        self._make_response = self._resolve_response_factory()

        async def handler(request):
            body = getattr(request, "body", b"") or b""
            return self._make_response(
                200, {"content-type": "text/plain"}, b"hello:" + body)

        self.port = _free_port()
        self.server = PulseServer(handler)
        await self.server.start("127.0.0.1", self.port)
        self.clients = []

    async def asyncTearDown(self):
        for client in self.clients:
            await client.close()
        await asyncio.wait_for(self.server.close(), 5.0)

    @staticmethod
    def _resolve_response_factory():
        """Build the Response type the public API expects handlers to
        return, however it is exposed; fall back to a plain object with
        status/headers/body attributes."""
        response_cls = None
        for module_name in ("pulse.server", "pulse", "pulse.client"):
            try:
                module = importlib.import_module(module_name)
                response_cls = getattr(module, "Response")
                break
            except (ImportError, AttributeError):
                continue
        if response_cls is not None:
            try:
                response_cls(status=200, headers={}, body=b"")
                return lambda status, headers, body: response_cls(
                    status=status, headers=headers, body=body)
            except TypeError:
                pass
            try:
                response_cls(200, {}, b"")
                return lambda status, headers, body: response_cls(
                    status, headers, body)
            except TypeError:
                pass
        from types import SimpleNamespace
        return lambda status, headers, body: SimpleNamespace(
            status=status, headers=headers, body=body)

    async def connect(self):
        client = await RawClient.connect(self.port)
        self.clients.append(client)
        return client

    async def handshake_and_settings(self):
        """Connect, handshake, and return (client, server SETTINGS dict).

        Asserts the server's first frame is SETTINGS with seq 1.
        """
        client = await self.connect()
        await client.handshake()
        first = await client.read_frame()
        self.assertEqual(first.type, FRAME_SETTINGS,
                         "server's first frame must be SETTINGS")
        self.assertEqual(first.stream_id, 0)
        self.assertEqual(first.seq, 1,
                         "server seq must start at 1 (preface not counted)")
        return client, decode_settings(first.payload)

    async def test_bad_preface_closes_connection(self):
        for bad in (b"NOTPULSE", b"PULSE\x02\x00\x00",
                    b"GET / HTTP", b"\x00" * 8):
            with self.subTest(preface=bad):
                client = await self.connect()
                await client.send_raw(bad)
                # Server MUST close; an ERROR frame first is allowed.
                try:
                    while True:
                        data = await asyncio.wait_for(
                            client.reader.read(4096), 5.0)
                        if not data:
                            break   # EOF: closed, as required
                except ConnectionResetError:
                    pass            # reset also counts as closed
                await client.close()

    async def test_settings_received_with_session_id(self):
        _client, settings = await self.handshake_and_settings()
        self.assertIn(SETTING_SESSION_ID, settings,
                      "server SETTINGS must carry session_id")
        session_id = settings[SETTING_SESSION_ID].decode("utf-8")
        self.assertTrue(session_id, "session_id must be non-empty")
        # Any fixed-length keys present were length-checked already by
        # decode_settings; spot-check the advertised window if present.
        if SETTING_INITIAL_WINDOW in settings:
            window = struct.unpack(
                ">I", settings[SETTING_INITIAL_WINDOW])[0]
            self.assertGreater(window, 0)

    async def test_ping_gets_pong_with_identical_payload(self):
        client, _settings = await self.handshake_and_settings()
        payload = bytes([0x00, 0xFF, 0x10, 0x80, 0x7F, 0x01, 0xFE, 0x42])
        await client.send_frame(FRAME_PING, 0, 0, payload)
        pong = await client.read_until(
            lambda f: f.type in (FRAME_PONG, FRAME_ERROR))
        self.assertEqual(pong.type, FRAME_PONG)
        self.assertEqual(pong.stream_id, 0)
        self.assertEqual(pong.payload, payload)

    async def test_headers_data_request_gets_response_same_odd_stream(self):
        client, _settings = await self.handshake_and_settings()
        await client.send_frame(FRAME_HEADERS, 0, 1, encode_headers([
            (":method", "POST"), (":path", "/echo"),
            (":request-id", "conf-1"), ("content-type", "text/plain"),
        ]))
        await client.send_frame(
            FRAME_DATA, FLAG_END_STREAM, 1, b"ping-body")

        # Read until the response direction ends on stream 1.
        # WINDOW_UPDATE frames for the request body may interleave.
        response = []
        while True:
            frame = await client.read_frame()
            if frame.type == FRAME_ERROR:
                code, message = decode_error_payload(frame.payload)
                self.fail("server sent ERROR %d: %s" % (code, message))
            if frame.type in (FRAME_HEADERS, FRAME_DATA):
                response.append(frame)
                if frame.stream_id == 1 and frame.flags & FLAG_END_STREAM:
                    break

        # Parity: response on the same odd (client-initiated) stream;
        # no even server-initiated streams anywhere on the connection.
        for frame in client.received:
            self.assertFalse(
                is_server_stream(frame.stream_id),
                "server used reserved even stream %d" % frame.stream_id)
        self.assertTrue(response, "no response frames received")
        for frame in response:
            self.assertEqual(frame.stream_id, 1)
            self.assertTrue(is_client_stream(frame.stream_id))

        # Shape: HEADERS first with integer :status, then DATA body.
        self.assertEqual(response[0].type, FRAME_HEADERS)
        headers = headers_to_dict(decode_headers(response[0].payload))
        self.assertIn(":status", headers)
        self.assertIs(type(headers[":status"]), int)
        self.assertEqual(headers[":status"], 200)
        body = b""
        for frame in response[1:]:
            self.assertEqual(frame.type, FRAME_DATA)
            # Client advertised compression_mask 0: no COMPRESSED DATA.
            self.assertFalse(frame.flags & FLAG_COMPRESSED)
            body += frame.payload
        self.assertEqual(body, b"hello:ping-body")

        # Server sequence numbers strictly increase from 1.
        seqs = [f.seq for f in client.received]
        self.assertEqual(seqs[0], 1)
        self.assertEqual(seqs, sorted(seqs))
        self.assertEqual(len(seqs), len(set(seqs)))

    async def test_unknown_frame_type_gets_error_or_close(self):
        client, _settings = await self.handshake_and_settings()
        await client.send_frame(0x7F, 0, 0, b"")
        code = await client.expect_error_or_close()
        if code is not None:
            self.assertIn(code, ERROR_CODES.values())

    async def test_oversized_payload_len_gets_error_or_close(self):
        client, settings = await self.handshake_and_settings()
        advertised = settings.get(SETTING_MAX_FRAME_PAYLOAD)
        limit = struct.unpack(">I", advertised)[0] \
            if advertised is not None else MAX_PAYLOAD
        if limit >= MAX_PAYLOAD:
            self.skipTest(
                "server advertises no sub-maximum max_frame_payload; "
                "an oversized payload_len cannot be constructed")
        # Header only, claiming one byte over the advertised limit.
        # The server must reject from the header, without waiting for
        # (or allocating) the payload. Seq is the client's next.
        await client.send_raw(encode_frame_header(
            FRAME_HEADERS, 0, 1, client.seq.next(), limit + 1))
        code = await client.expect_error_or_close()
        if code is not None:
            self.assertIn(code, (ERROR_FRAME_TOO_LARGE, ERROR_PROTOCOL))


if __name__ == "__main__":
    unittest.main()
