# Pulse Protocol — build contract (binding)

Crazy Concepts "Future Stack". GeltraxGT only. Research toy: a small
production-style example of a binary wire protocol — what if HTTP were
designed today for APIs? Not a standards proposal. Honest limits everywhere.

## Wire format (v1, binding for all slices)

Connection preface (client → server, exactly 8 bytes): `PULSE\x01\x00\x00`
(`50 55 4c 53 45 01 00 00`). Server MUST close on a bad preface.

Frame header (13 bytes, big-endian):
```
+--------+--------+--------------+----------------+--------------+
| type   | flags  | stream_id    | seq            | payload_len  |
| u8     | u8     | u32          | u32            | u24          |
+--------+--------+--------------+----------------+--------------+
```
Max payload 2^24-1. Stream 0 = connection control. Client-initiated
streams are odd, server-initiated even (server push not implemented in v1;
even ids reserved).

Frame types: SETTINGS 0x01, HEADERS 0x02, DATA 0x03, PING 0x04, PONG 0x05,
GOAWAY 0x06, RESUME 0x07, WINDOW_UPDATE 0x08, ERROR 0x09, RESUME_ACK 0x0A.
Flags: END_STREAM 0x01, COMPRESSED 0x02 (DATA only, zlib).

SETTINGS payload: sequence of TLVs `key u8, len u16, value`.
Keys: 0x01 max_concurrent_streams u32, 0x02 initial_window u32,
0x03 compression_mask u8 (bit0 zlib), 0x04 max_frame_payload u32,
0x05 session_id (UTF-8, server → client), 0x06 server_name (UTF-8).
Both peers send SETTINGS first (after preface for client). Compression is
used only if both advertised bit0 and the compressed payload is smaller.

Typed headers (HEADERS payload): `count varint`, then per header:
`name_len u8, name (lowercase ASCII), value_type u8, value` where
value_type 0 = string (len u16 + UTF-8), 1 = int (zigzag varint),
2 = bool (u8 0/1), 3 = bytes (len u16 + raw), 4 = float64 (8 bytes BE).
Pseudo-headers: `:method`, `:path`, `:status` (int), `:request-id` (string).

Request = HEADERS (END_STREAM if no body) + DATA* (last has END_STREAM).
Response likewise on same stream id. Many streams multiplex over one
connection; frames of different streams MAY interleave; frames within a
stream MUST be ordered. `seq` is a per-connection monotonically increasing
frame sequence number per sender, starting at 1 (preface not counted).

Flow control: initial window 65535 bytes of DATA payload per stream;
receiver sends WINDOW_UPDATE (stream id, payload = u32 increment) as it
consumes. Sender MUST NOT exceed the window. (v1 may use generous windows
in tests but the accounting must be real.)

Resumable sessions: server issues `session_id` in its SETTINGS. Client
keeps unacknowledged requests (sent, no complete response). On reconnect
it sends RESUME (stream 0, payload = typed-header block with
`session-id` string + `pending` string of comma-joined request-ids).
Server replies RESUME_ACK (typed headers: `completed` comma-joined ids it
has cached responses for, `unknown` ids it never saw). Client resends
unknown/unacked requests with the SAME `:request-id`; server dedupes by
(session_id, request_id) and replays the cached response instead of
re-running the handler. Cache is in-memory, bounded (≥128 entries).

Errors: ERROR frame (stream id or 0) payload = code u16 + UTF-8 message.
Codes: 1 protocol, 2 unknown_stream, 3 flow_control, 4 frame_too_large,
5 bad_headers, 6 internal. GOAWAY (stream 0): last_stream_id u32 + message;
peer stops opening new streams.

PING payload 8 bytes opaque; peer replies PONG with identical payload.

## Python API (slice A owns)

Package `pulse/` stdlib only, asyncio.
- `pulse.frames`: Frame dataclass, encode_frame/decode helpers,
  FrameReader over asyncio StreamReader, constants, ProtocolError.
- `pulse.headers`: encode_headers(dict) -> bytes, decode_headers(bytes),
  typed values preserved (str/int/bool/bytes/float).
- `pulse.server`: `PulseServer(handler)`, `await server.start(host, port)`,
  `await server.close()`; handler is `async def handler(request) -> Response`;
  Request: method, path, headers dict, body bytes, request_id, session_id;
  Response: status int, headers dict, body bytes. Helper `json_response(obj, status=200)`.
- `pulse.client`: `PulseClient`, `await client.connect(host, port)`,
  `await client.request(method, path, headers=None, body=b'') -> Response`,
  `await client.request_many(list_of_tuples)`, `await client.close()`,
  `client.session_id`, automatic reconnect+resume on dropped connection
  for in-flight requests (bounded retries, default 1 reconnect attempt
  configurable), byte counters `client.bytes_sent/bytes_received`
  (wire bytes incl. preface+frame headers).
- `pulse/__main__.py`: `python -m pulse serve [--port]` demo echo/JSON API
  server; `python -m pulse get <path> [--port]` one request, prints response.

## Slice ownership

- A (issue #1): `pulse/frames.py`, `pulse/headers.py`, `pulse/server.py`,
  `pulse/client.py`, `pulse/__main__.py`, `tests/test_frames.py`,
  `tests/test_headers.py`, `tests/test_client_server.py` (multiplex,
  compression, resume/dedupe, flow control, ping, errors).
- B (issue #2): `SPEC.md` (RFC-style: abstract, status, terminology,
  wire diagrams, frame/headers/settings/resume/flow-control sections,
  error handling, security considerations, IANA-like registry table,
  honest "not a standard" note) + `tests/test_conformance.py`
  (black-box conformance against the contract: raw socket tests for
  preface, frame layout bytes, typed header encodings, SETTINGS TLV,
  PING/PONG, GOAWAY, error codes, stream id parity). B must not import
  slice A internals beyond public API; raw-byte expectations from contract.
- C (issue #3): `bench/bench.py` + `bench/http_baseline.py` +
  `tests/test_bench_smoke.py`, and `web/` demo page (visualise frames/
  streams animating, benchmark results loaded from `bench/results.json`
  if present with graceful empty state; vanilla, no external resources,
  loading state, keyboard/reduced-motion friendly).
  Benchmark: same JSON API handler over Pulse vs HTTP/1.1+JSON
  (stdlib http.server, keep-alive), localhost. Scenarios: single small
  request latency (median/p95), 100 concurrent requests total time +
  throughput, bytes on wire via counting TCP proxy for both protocols.
  Warmup + repeats, methodology printed and written to results.json.
  Honest: localhost only, Python both sides, no TLS either side.

## Rules

Stdlib only. Unittest, Python 3.10 + 3.12 CI. Real PRs/issues only.
No credentials read/printed/committed. Screenshots real captures only.
Honest claims: research toy, localhost benchmarks, no TLS (security
section must say so plainly), not wire-compatible with anything.
