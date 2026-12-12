"""Pulse typed headers.

HEADERS payload layout (v1, see CONTRACT.md)::

    count varint
    per header:
        name_len u8, name (lowercase ASCII), value_type u8, value

Value types: 0 = string (len u16 + UTF-8), 1 = int (zigzag varint),
2 = bool (u8 0/1), 3 = bytes (len u16 + raw), 4 = float64 (8 bytes BE).

Varints are unsigned LEB128.  Pseudo-headers (``:method``, ``:path``,
``:status`` int, ``:request-id`` string) are ordinary entries whose names
start with ``:``.
"""

from __future__ import annotations

import struct
from typing import Any, Dict

from .frames import ERR_BAD_HEADERS, ProtocolError

__all__ = ["encode_headers", "decode_headers"]

_TYPE_STRING = 0
_TYPE_INT = 1
_TYPE_BOOL = 2
_TYPE_BYTES = 3
_TYPE_FLOAT = 4

_MAX_NAME_LEN = 255
_MAX_VALUE_LEN = 0xFFFF


def _bad(message: str) -> ProtocolError:
    return ProtocolError(message, ERR_BAD_HEADERS)


def _encode_varint(value: int) -> bytes:
    if value < 0:
        raise _bad("cannot varint-encode negative value %d" % value)
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _decode_varint(data: bytes, pos: int) -> "tuple[int, int]":
    result = 0
    shift = 0
    while True:
        if pos >= len(data):
            raise _bad("truncated varint")
        byte = data[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result, pos
        shift += 7
        if shift > 70:
            raise _bad("varint too long")


def _encode_zigzag(value: int) -> bytes:
    return _encode_varint((value << 1) if value >= 0 else ((-value << 1) - 1))


def _decode_zigzag(data: bytes, pos: int) -> "tuple[int, int]":
    raw, pos = _decode_varint(data, pos)
    return (raw >> 1) ^ -(raw & 1), pos


def encode_headers(headers: Dict[str, Any]) -> bytes:
    """Encode a header dict, preserving value types.

    Names are lowercased (the wire form is lowercase ASCII).  Supported
    value types: ``str``, ``int``, ``bool``, ``bytes``, ``float``.
    Note ``bool`` is checked before ``int`` so ``True`` stays a bool.
    """
    out = bytearray()
    out += _encode_varint(len(headers))
    for name, value in headers.items():
        if not isinstance(name, str):
            raise _bad("header name must be str, got %r" % (type(name),))
        wire_name = name.lower()
        try:
            name_bytes = wire_name.encode("ascii")
        except UnicodeEncodeError as exc:
            raise _bad("header name %r is not ASCII" % (name,)) from exc
        if not name_bytes:
            raise _bad("header name must not be empty")
        if len(name_bytes) > _MAX_NAME_LEN:
            raise _bad("header name %r too long" % (name,))
        out.append(len(name_bytes))
        out += name_bytes
        # bool before int: bool is a subclass of int in Python.
        if isinstance(value, bool):
            out.append(_TYPE_BOOL)
            out.append(1 if value else 0)
        elif isinstance(value, str):
            raw = value.encode("utf-8")
            if len(raw) > _MAX_VALUE_LEN:
                raise _bad("header %r value too long" % (name,))
            out.append(_TYPE_STRING)
            out += len(raw).to_bytes(2, "big")
            out += raw
        elif isinstance(value, int):
            out.append(_TYPE_INT)
            out += _encode_zigzag(value)
        elif isinstance(value, (bytes, bytearray)):
            raw = bytes(value)
            if len(raw) > _MAX_VALUE_LEN:
                raise _bad("header %r value too long" % (name,))
            out.append(_TYPE_BYTES)
            out += len(raw).to_bytes(2, "big")
            out += raw
        elif isinstance(value, float):
            out.append(_TYPE_FLOAT)
            out += struct.pack(">d", value)
        else:
            raise _bad(
                "unsupported header value type for %r: %r" % (name, type(value))
            )
    return bytes(out)


def decode_headers(data: bytes) -> Dict[str, Any]:
    """Decode a HEADERS payload back into a dict with typed values.

    Raises ProtocolError (ERR_BAD_HEADERS) on any malformed input.
    Duplicate names: the last occurrence wins.
    """
    count, pos = _decode_varint(data, 0)
    headers: Dict[str, Any] = {}
    for _ in range(count):
        if pos >= len(data):
            raise _bad("truncated header block: missing name length")
        name_len = data[pos]
        pos += 1
        if pos + name_len > len(data):
            raise _bad("truncated header name")
        try:
            name = data[pos : pos + name_len].decode("ascii")
        except UnicodeDecodeError as exc:
            raise _bad("header name is not ASCII") from exc
        pos += name_len
        if pos >= len(data):
            raise _bad("truncated header %r: missing value type" % name)
        value_type = data[pos]
        pos += 1
        if value_type == _TYPE_STRING:
            if pos + 2 > len(data):
                raise _bad("truncated string header %r" % name)
            length = int.from_bytes(data[pos : pos + 2], "big")
            pos += 2
            if pos + length > len(data):
                raise _bad("truncated string value for %r" % name)
            try:
                value: Any = data[pos : pos + length].decode("utf-8")
            except UnicodeDecodeError as exc:
                raise _bad("header %r value is not valid UTF-8" % name) from exc
            pos += length
        elif value_type == _TYPE_INT:
            value, pos = _decode_zigzag(data, pos)
        elif value_type == _TYPE_BOOL:
            if pos >= len(data):
                raise _bad("truncated bool header %r" % name)
            raw_bool = data[pos]
            pos += 1
            if raw_bool not in (0, 1):
                raise _bad("bool header %r has invalid byte %d" % (name, raw_bool))
            value = bool(raw_bool)
        elif value_type == _TYPE_BYTES:
            if pos + 2 > len(data):
                raise _bad("truncated bytes header %r" % name)
            length = int.from_bytes(data[pos : pos + 2], "big")
            pos += 2
            if pos + length > len(data):
                raise _bad("truncated bytes value for %r" % name)
            value = bytes(data[pos : pos + length])
            pos += length
        elif value_type == _TYPE_FLOAT:
            if pos + 8 > len(data):
                raise _bad("truncated float header %r" % name)
            value = struct.unpack(">d", data[pos : pos + 8])[0]
            pos += 8
        else:
            raise _bad("unknown header value type %d for %r" % (value_type, name))
        headers[name] = value
    if pos != len(data):
        raise _bad("trailing bytes after header block")
    return headers
