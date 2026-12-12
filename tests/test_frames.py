import asyncio
import unittest

from pulse import frames
from pulse.frames import Frame, ProtocolError


class TestPrefaceAndConstants(unittest.TestCase):
    def test_preface_exact_bytes(self):
        self.assertEqual(frames.PREFACE, b"PULSE\x01\x00\x00")
        self.assertEqual(len(frames.PREFACE), 8)
        self.assertEqual(
            frames.PREFACE.hex(), "50554c5345010000"
        )

    def test_frame_type_constants(self):
        self.assertEqual(frames.SETTINGS, 0x01)
        self.assertEqual(frames.HEADERS, 0x02)
        self.assertEqual(frames.DATA, 0x03)
        self.assertEqual(frames.PING, 0x04)
        self.assertEqual(frames.PONG, 0x05)
        self.assertEqual(frames.GOAWAY, 0x06)
        self.assertEqual(frames.RESUME, 0x07)
        self.assertEqual(frames.WINDOW_UPDATE, 0x08)
        self.assertEqual(frames.ERROR, 0x09)
        self.assertEqual(frames.RESUME_ACK, 0x0A)
        self.assertEqual(frames.FLAG_END_STREAM, 0x01)
        self.assertEqual(frames.FLAG_COMPRESSED, 0x02)


class TestEncodeDecode(unittest.TestCase):
    def test_exact_header_bytes(self):
        frame = Frame(
            type=frames.HEADERS,
            flags=frames.FLAG_END_STREAM,
            stream_id=3,
            seq=1,
            payload=b"hi",
        )
        encoded = frames.encode_frame(frame)
        self.assertEqual(
            encoded,
            bytes.fromhex(
                "02"  # type HEADERS
                "01"  # flags END_STREAM
                "00000003"  # stream_id u32
                "00000001"  # seq u32
                "000002"  # payload_len u24
                "6869"  # "hi"
            ),
        )
        self.assertEqual(len(encoded), 13 + 2)

    def test_exact_header_bytes_large_fields(self):
        frame = Frame(
            type=frames.DATA,
            flags=frames.FLAG_COMPRESSED | frames.FLAG_END_STREAM,
            stream_id=0x01020304,
            seq=0xA0B0C0D0,
            payload=b"",
        )
        encoded = frames.encode_frame(frame)
        self.assertEqual(
            encoded,
            bytes.fromhex("03" "03" "01020304" "a0b0c0d0" "000000"),
        )

    def test_roundtrip(self):
        for frame in [
            Frame(frames.SETTINGS, 0, 0, 1, b"\x02\x00\x04\x00\x00\xff\xff"),
            Frame(frames.DATA, frames.FLAG_END_STREAM, 101, 999, b"x" * 5000),
            Frame(frames.PING, 0, 0, 2, b"12345678"),
            Frame(frames.HEADERS, 0, 1, 1, b""),
        ]:
            self.assertEqual(frames.decode_frame(frames.encode_frame(frame)), frame)

    def test_decode_frame_header(self):
        header = frames.decode_frame_header(
            bytes.fromhex("03" "01" "00000005" "0000002a" "000100")
        )
        self.assertEqual(header.type, frames.DATA)
        self.assertEqual(header.flags, frames.FLAG_END_STREAM)
        self.assertEqual(header.stream_id, 5)
        self.assertEqual(header.seq, 42)
        self.assertEqual(header.payload_len, 256)

    def test_decode_truncated_and_trailing(self):
        encoded = frames.encode_frame(Frame(frames.DATA, 0, 1, 1, b"hello"))
        with self.assertRaises(ProtocolError):
            frames.decode_frame(encoded[:-1])
        with self.assertRaises(ProtocolError):
            frames.decode_frame(encoded + b"x")
        with self.assertRaises(ProtocolError):
            frames.decode_frame(b"\x03\x00\x00")

    def test_encode_oversize_payload_rejected(self):
        frame = Frame(frames.DATA, 0, 1, 1, b"x" * (frames.MAX_PAYLOAD + 1))
        with self.assertRaises(ProtocolError) as ctx:
            frames.encode_frame(frame)
        self.assertEqual(ctx.exception.code, frames.ERR_FRAME_TOO_LARGE)


class TestSettingsTlv(unittest.TestCase):
    def test_exact_tlv_bytes_and_roundtrip(self):
        settings = {
            frames.SETTING_INITIAL_WINDOW: 65535,
            frames.SETTING_COMPRESSION_MASK: 1,
            frames.SETTING_SESSION_ID: "abc",
        }
        encoded = frames.encode_settings(settings)
        self.assertEqual(
            encoded,
            bytes.fromhex(
                "02" "0004" "0000ffff"  # initial_window u32
                "03" "0001" "01"  # compression_mask u8
                "05" "0003" "616263"  # session_id UTF-8
            ),
        )
        self.assertEqual(frames.decode_settings(encoded), settings)

    def test_all_known_keys_roundtrip(self):
        settings = {
            frames.SETTING_MAX_CONCURRENT_STREAMS: 128,
            frames.SETTING_INITIAL_WINDOW: 4096,
            frames.SETTING_COMPRESSION_MASK: 0,
            frames.SETTING_MAX_FRAME_PAYLOAD: 16384,
            frames.SETTING_SESSION_ID: "session-xyz",
            frames.SETTING_SERVER_NAME: "pulse/0.1",
        }
        self.assertEqual(
            frames.decode_settings(frames.encode_settings(settings)), settings
        )

    def test_unknown_key_preserved_as_bytes(self):
        decoded = frames.decode_settings(bytes.fromhex("7f" "0002" "beef"))
        self.assertEqual(decoded, {0x7F: b"\xbe\xef"})

    def test_truncated_settings_rejected(self):
        with self.assertRaises(ProtocolError):
            frames.decode_settings(b"\x02\x00")
        with self.assertRaises(ProtocolError):
            frames.decode_settings(b"\x02\x00\x04\x00\x00")


class TestErrorPayload(unittest.TestCase):
    def test_roundtrip(self):
        payload = frames.encode_error_payload(frames.ERR_FLOW_CONTROL, "slow down")
        self.assertEqual(payload[:2], b"\x00\x03")
        code, message = frames.decode_error_payload(payload)
        self.assertEqual(code, frames.ERR_FLOW_CONTROL)
        self.assertEqual(message, "slow down")


class TestCompressIfSmaller(unittest.TestCase):
    def test_repetitive_compresses(self):
        wire, compressed = frames.compress_if_smaller(b"a" * 10000, True)
        self.assertTrue(compressed)
        self.assertLess(len(wire), 1000)

    def test_disabled_never_compresses(self):
        chunk = b"a" * 10000
        wire, compressed = frames.compress_if_smaller(chunk, False)
        self.assertFalse(compressed)
        self.assertEqual(wire, chunk)

    def test_incompressible_sent_raw(self):
        # Deterministic pseudo-random bytes: zlib cannot shrink these.
        chunk = bytes((i * 167 + 13) % 256 for i in range(64))
        wire, compressed = frames.compress_if_smaller(chunk, True)
        self.assertFalse(compressed)
        self.assertEqual(wire, chunk)


class TestFrameReader(unittest.IsolatedAsyncioTestCase):
    async def test_reads_frames_then_clean_eof(self):
        reader = asyncio.StreamReader()
        first = Frame(frames.PING, 0, 0, 1, b"12345678")
        second = Frame(frames.DATA, frames.FLAG_END_STREAM, 3, 2, b"body")
        reader.feed_data(frames.encode_frame(first) + frames.encode_frame(second))
        reader.feed_eof()
        frame_reader = frames.FrameReader(reader)
        self.assertEqual(await frame_reader.read_frame(), first)
        self.assertEqual(await frame_reader.read_frame(), second)
        self.assertIsNone(await frame_reader.read_frame())

    async def test_byte_counter_callback(self):
        reader = asyncio.StreamReader()
        encoded = frames.encode_frame(Frame(frames.PING, 0, 0, 1, b"12345678"))
        reader.feed_data(encoded)
        reader.feed_eof()
        counted = []
        frame_reader = frames.FrameReader(reader, on_bytes=counted.append)
        await frame_reader.read_frame()
        self.assertEqual(sum(counted), len(encoded))

    async def test_truncated_header_raises(self):
        reader = asyncio.StreamReader()
        reader.feed_data(b"\x04\x00\x00\x00")
        reader.feed_eof()
        with self.assertRaises(ProtocolError):
            await frames.FrameReader(reader).read_frame()

    async def test_truncated_payload_raises(self):
        reader = asyncio.StreamReader()
        encoded = frames.encode_frame(Frame(frames.DATA, 0, 1, 1, b"hello"))
        reader.feed_data(encoded[:-2])
        reader.feed_eof()
        with self.assertRaises(ProtocolError):
            await frames.FrameReader(reader).read_frame()

    async def test_oversize_payload_rejected_before_reading_it(self):
        reader = asyncio.StreamReader()
        header = (
            bytes([frames.DATA, 0])
            + (1).to_bytes(4, "big")
            + (1).to_bytes(4, "big")
            + (100000).to_bytes(3, "big")
        )
        reader.feed_data(header)
        frame_reader = frames.FrameReader(reader, max_payload=16384)
        with self.assertRaises(ProtocolError) as ctx:
            await frame_reader.read_frame()
        self.assertEqual(ctx.exception.code, frames.ERR_FRAME_TOO_LARGE)


if __name__ == "__main__":
    unittest.main()
