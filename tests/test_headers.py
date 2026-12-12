import math
import unittest

from pulse.frames import ERR_BAD_HEADERS, ProtocolError
from pulse.headers import decode_headers, encode_headers


class TestTypedRoundtrip(unittest.TestCase):
    def test_all_types_roundtrip_with_types_preserved(self):
        headers = {
            ":method": "POST",
            ":path": "/items/42",
            ":status": 201,
            ":request-id": "abc123",
            "content-type": "application/json",
            "content-length": 123456,
            "x-negative": -987654321,
            "x-zero": 0,
            "x-flag-on": True,
            "x-flag-off": False,
            "x-blob": b"\x00\x01\xfe\xff",
            "x-empty-bytes": b"",
            "x-ratio": 3.25,
            "x-negative-float": -0.5,
            "x-unicode": "héllo ✓",
            "x-empty-string": "",
        }
        decoded = decode_headers(encode_headers(headers))
        self.assertEqual(decoded, headers)
        # Types must survive exactly: bool is not int, int is not float.
        self.assertIs(type(decoded[":status"]), int)
        self.assertIs(type(decoded["x-flag-on"]), bool)
        self.assertIs(type(decoded["x-flag-off"]), bool)
        self.assertIs(type(decoded["x-ratio"]), float)
        self.assertIs(type(decoded["x-blob"]), bytes)
        self.assertIs(type(decoded["content-type"]), str)

    def test_negative_and_large_ints(self):
        for value in (-1, -2, -63, -64, -65, -8192, -(2**40), 2**40, 2**62):
            decoded = decode_headers(encode_headers({"n": value}))
            self.assertEqual(decoded["n"], value)

    def test_float_special_values(self):
        decoded = decode_headers(
            encode_headers({"inf": math.inf, "ninf": -math.inf, "pi": math.pi})
        )
        self.assertEqual(decoded["inf"], math.inf)
        self.assertEqual(decoded["ninf"], -math.inf)
        self.assertEqual(decoded["pi"], math.pi)

    def test_empty_header_block(self):
        self.assertEqual(encode_headers({}), b"\x00")
        self.assertEqual(decode_headers(b"\x00"), {})

    def test_names_lowercased_on_wire(self):
        decoded = decode_headers(encode_headers({"Content-Type": "text/plain"}))
        self.assertEqual(decoded, {"content-type": "text/plain"})

    def test_many_headers_count_varint(self):
        headers = {"x-h-%d" % i: i for i in range(300)}
        self.assertEqual(decode_headers(encode_headers(headers)), headers)


class TestExactWireBytes(unittest.TestCase):
    def test_string_header_exact_bytes(self):
        # count=1, name_len=7 ":method", type 0 (string), len u16, "GET"
        self.assertEqual(
            encode_headers({":method": "GET"}),
            bytes.fromhex("01" "07" "3a6d6574686f64" "00" "0003" "474554"),
        )

    def test_int_header_zigzag_exact_bytes(self):
        # :status = 200 -> zigzag 400 -> varint 0x90 0x03
        self.assertEqual(
            encode_headers({":status": 200}),
            bytes.fromhex("01" "07" "3a737461747573" "01" "9003"),
        )
        # -1 -> zigzag 1 -> varint 0x01 ; -2 -> zigzag 3
        self.assertEqual(
            encode_headers({"n": -1}),
            bytes.fromhex("01" "01" "6e" "01" "01"),
        )
        self.assertEqual(
            encode_headers({"n": -2}),
            bytes.fromhex("01" "01" "6e" "01" "03"),
        )

    def test_bool_bytes_float_exact_bytes(self):
        self.assertEqual(
            encode_headers({"b": True}),
            bytes.fromhex("01" "01" "62" "02" "01"),
        )
        self.assertEqual(
            encode_headers({"b": False}),
            bytes.fromhex("01" "01" "62" "02" "00"),
        )
        self.assertEqual(
            encode_headers({"d": b"\xde\xad"}),
            bytes.fromhex("01" "01" "64" "03" "0002" "dead"),
        )
        # 1.5 as float64 BE = 3ff8000000000000
        self.assertEqual(
            encode_headers({"f": 1.5}),
            bytes.fromhex("01" "01" "66" "04" "3ff8000000000000"),
        )

    def test_decode_hand_built_bytes(self):
        payload = bytes.fromhex(
            "02"  # count 2
            "05" "3a70617468" "00" "0006" "2f68656c6c6f"  # :path "/hello"
            "01" "78" "01" "05"  # x: zigzag 5 -> -3
        )
        self.assertEqual(decode_headers(payload), {":path": "/hello", "x": -3})


class TestBadHeaders(unittest.TestCase):
    def assert_bad(self, payload):
        with self.assertRaises(ProtocolError) as ctx:
            decode_headers(payload)
        self.assertEqual(ctx.exception.code, ERR_BAD_HEADERS)

    def test_truncated(self):
        self.assert_bad(b"")  # missing count
        self.assert_bad(b"\x01")  # missing name len
        self.assert_bad(b"\x01\x05ab")  # truncated name
        self.assert_bad(b"\x01\x01a")  # missing value type
        self.assert_bad(b"\x01\x01a\x00\x00\x05hi")  # truncated string
        self.assert_bad(b"\x01\x01a\x04\x00\x00")  # truncated float
        self.assert_bad(b"\x01\x01a\x01\x80")  # truncated varint

    def test_unknown_value_type(self):
        self.assert_bad(b"\x01\x01a\x09\x00")

    def test_invalid_bool_byte(self):
        self.assert_bad(b"\x01\x01a\x02\x07")

    def test_trailing_bytes(self):
        self.assert_bad(encode_headers({"a": "b"}) + b"\x00")

    def test_encode_rejects_unsupported_type(self):
        with self.assertRaises(ProtocolError):
            encode_headers({"a": ["list"]})
        with self.assertRaises(ProtocolError):
            encode_headers({"a": None})


if __name__ == "__main__":
    unittest.main()
