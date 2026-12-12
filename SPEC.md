```
Pulse Protocol Authors                                     December 2026
Request for Comments: XXXX (unassigned)
Category: Informational

                Pulse Protocol Version 1
        A Binary Framed Protocol for API Traffic
```

## Status of This Memo

This document is **not an IETF document**. It has not been reviewed,
approved, or published by the Internet Engineering Task Force, the IESG,
the RFC Editor, or any other standards body, and no RFC number has been
assigned to it. The "XXXX" above is a placeholder that will never be
filled in. The document is written in the style of an IETF RFC purely as
a design exercise: Pulse is a research toy that asks what an HTTP-like
protocol might look like if it were designed today, for APIs, with no
compatibility constraints.

Pulse is **not a standards proposal**. It is not wire-compatible with
HTTP/1.1, HTTP/2, HTTP/3, QUIC, or anything else. It has no TLS, no
authentication, and no production deployment. Nobody should use it for
anything real. Its value, if any, is as a small, complete, readable
example of binary protocol design: framing, multiplexing, flow control,
compression negotiation, and resumable sessions, each reduced to the
smallest mechanism that still works.

Distribution of this memo is unlimited.

## Abstract

Pulse is a binary, framed, multiplexed request/response protocol that
runs over a single TCP connection. A client opens a connection with an
8-byte preface; both peers then exchange frames with a fixed 13-byte
header carrying a type, flags, a stream identifier, a per-connection
sequence number, and a 24-bit payload length. Requests and responses are
carried on numbered streams that interleave freely over the one
connection. Headers are typed (string, integer, boolean, bytes, float)
rather than text. Flow control is credit-based per stream. DATA payloads
may be zlib-compressed when both peers negotiate it. Sessions are
resumable: the server issues a session identifier, and a reconnecting
client can present the request identifiers it never saw complete; the
server deduplicates by (session, request) and replays cached responses
instead of re-running handlers. This document specifies the wire format
completely enough to implement an interoperable peer from scratch.

## Table of Contents

1. Introduction
2. Terminology
3. Protocol Overview
4. Connection Establishment
5. Frame Format
6. SETTINGS
7. Typed Headers
8. Streams and Multiplexing
9. Flow Control
10. Compression Negotiation
11. Resumable Sessions
12. Connection Management Frames
13. Error Handling
14. Security Considerations
15. Registries
16. References
Appendix A. Worked Example
Appendix B. Honest Limits
Appendix C. Implementation Notes

## 1. Introduction

### 1.1. Motivation

HTTP was designed for documents and then adapted, over three decades,
for APIs. The adaptations are good ones — HTTP/2 [RFC9113] brought
binary framing, multiplexed streams, header compression, and flow
control; HTTP/3 [RFC9114] moved the whole thing onto QUIC [RFC9000] —
but they carry the weight of compatibility: header fields are still
text, values are still strings that every API re-parses into numbers and
booleans, and a dropped connection still loses every in-flight request.

Pulse asks the green-field question: if the only client were API code,
what is the smallest protocol that keeps the good ideas?

* **Binary framing.** Every message is a frame with a fixed-size header.
  No delimiter scanning, no chunked-encoding edge cases.
* **Multiplexed streams.** Many requests share one connection; frames
  from different streams interleave, so one slow response does not block
  the others at the application layer. (TCP head-of-line blocking still
  applies; see Appendix B.)
* **Typed headers.** A header value is a string, an integer, a boolean,
  raw bytes, or a float64, tagged on the wire. `:status` is an integer,
  not the text "200".
* **Credit-based flow control.** A sender may not put more DATA bytes on
  a stream than the receiver has granted window for.
* **Negotiated compression.** DATA payloads may be zlib-compressed, but
  only when both peers opted in and only when it actually shrinks.
* **Resumable sessions.** A dropped connection is not fatal to in-flight
  work. The client reconnects, names the requests it never saw finish,
  and the server replays cached responses for the ones it did finish
  instead of executing them twice.

### 1.2. Non-Goals

Pulse deliberately does not attempt: encryption or authentication (see
Section 14, which is blunt about this), server push, trailers,
prioritisation, header compression, intermediaries or proxies, content
negotiation, caching semantics, or compatibility with any existing
protocol. Each omission is a scope decision for a research toy, not a
claim that the feature is unnecessary in a real protocol.

### 1.3. Design Borrowings

Pulse is openly derivative. The frame header, stream identifier parity,
SETTINGS exchange, WINDOW_UPDATE flow control, PING/PONG, and GOAWAY are
modelled on HTTP/2 [RFC9113]. The idea of treating connection migration
and request resumption as protocol concerns comes from QUIC [RFC9000]
and HTTP/3 [RFC9114], though Pulse's mechanism (application-level
session identifiers over a fresh TCP connection) is far cruder than
QUIC's. Typed header values and the resume/dedupe exchange are the parts
with no direct HTTP analogue.

## 2. Terminology

The key words "MUST", "MUST NOT", "REQUIRED", "SHALL", "SHALL NOT",
"SHOULD", "SHOULD NOT", "RECOMMENDED", "MAY", and "OPTIONAL" in this
document are to be interpreted as described in BCP 14 [RFC2119]
[RFC8174] when, and only when, they appear in all capitals, as shown
here.

In this document:

* **Peer** / **endpoint**: either side of a Pulse connection.
* **Client**: the peer that opens the TCP connection and sends the
  connection preface. **Server**: the peer that accepts it.
* **Frame**: the unit of the wire format: a 13-byte header plus a
  payload.
* **Stream**: a numbered, ordered sequence of frames carrying one
  request and its response.
* **Header block**: the payload of a HEADERS frame (or of RESUME /
  RESUME_ACK), encoding a sequence of typed name/value pairs.
* **Session**: the logical association, identified by a server-issued
  session identifier, that may span several TCP connections via the
  resume mechanism of Section 11.
* **Request identifier**: a client-chosen string, unique within a
  session, naming one request for deduplication purposes.

All multi-byte integers on the wire are big-endian ("network byte
order") unless stated otherwise. "u8", "u16", "u24", and "u32" denote
unsigned integers of that many bits. A "varint" is an unsigned
little-endian base-128 integer (LEB128): seven payload bits per byte,
least significant group first, high bit set on every byte except the
last. Varints MUST be encoded in the minimal number of bytes; a
receiver MAY treat a non-minimal encoding as a protocol error.

## 3. Protocol Overview

A Pulse connection proceeds as follows:

1. The client opens a TCP connection and immediately sends the 8-byte
   connection preface (Section 4).
2. Each peer sends a SETTINGS frame as its first frame, advertising
   limits and capabilities (Section 6). The server's SETTINGS carries a
   session identifier.
3. The client opens streams (odd identifiers) and sends requests:
   a HEADERS frame, followed by zero or more DATA frames (Section 8).
   The server responds on the same stream with HEADERS and DATA frames.
   Streams interleave freely.
4. Receivers grant flow-control credit with WINDOW_UPDATE frames as
   they consume DATA (Section 9). Either peer may send PING; the other
   replies PONG (Section 12).
5. If the connection drops, the client may reconnect and resume the
   session, presenting the identifiers of requests it never saw
   complete; the server deduplicates and replays (Section 11).
6. Either peer may end the connection gracefully with GOAWAY, or report
   a failure with ERROR (Sections 12 and 13).

## 4. Connection Establishment

### 4.1. Connection Preface

Immediately upon opening the TCP connection, the client MUST send the
connection preface: exactly these 8 bytes:

```
 50 55 4c 53 45 01 00 00
  P  U  L  S  E  |  |  |
                 |  |  +-- reserved, MUST be 0x00
                 |  +----- reserved, MUST be 0x00
                 +-------- protocol version: 1
```

That is, the ASCII string "PULSE", a version byte (0x01 for this
version of the protocol), and two reserved bytes that MUST be zero.
The preface is not a frame: it has no frame header, and it is not
counted in the frame sequence numbers of Section 5.2.

The server MUST verify the preface before processing any frame. On
receiving anything other than the exact 8 bytes above — including a
different version byte — the server MUST close the connection. The
server MAY send an ERROR frame (code 1, protocol) before closing, but
is not required to; a client MUST NOT wait for one. A server that
receives fewer than 8 bytes and then end-of-stream simply closes.

The preface serves two purposes: it lets a server reject non-Pulse
traffic (port scans, misdirected HTTP requests) within the first 8
bytes, and it pins the protocol version before any framing ambiguity
can arise. There is no version negotiation in v1; a future version
would use a different version byte and peers that do not understand it
will close, which is the correct failure mode.

### 4.2. First Frames

After sending the preface, the client's first frame MUST be a SETTINGS
frame (Section 6). The server's first frame MUST likewise be a SETTINGS
frame. A peer that receives any other frame type before the peer's
SETTINGS MUST treat it as a protocol error (Section 13): send ERROR
code 1 if possible, then close. SETTINGS frames may also be sent later
in the connection to update advertised values; the new values apply to
frames sent after the SETTINGS frame is received.

## 5. Frame Format

### 5.1. Frame Header

Every frame consists of a 13-byte header followed by a payload:

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|     Type      |     Flags     |        Stream ID (high 16)    |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|        Stream ID (low 16)     |        Sequence (high 16)     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|        Sequence (low 16)      |      Payload Length (high 16) |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|  Payload Length (low 8)       |           Payload ...         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

Equivalently, as fields:

```
+--------+--------+--------------+----------------+--------------+
| type   | flags  | stream_id    | seq            | payload_len  |
| u8     | u8     | u32          | u32            | u24          |
+--------+--------+--------------+----------------+--------------+
```

* **Type** (u8): the frame type (Section 5.3).
* **Flags** (u8): flag bits (Section 5.4). Flags not defined for a
  frame type MUST be sent as zero and MUST be ignored on receipt.
* **Stream ID** (u32): the stream this frame belongs to. Stream 0 is
  the connection-control stream. Client-initiated streams are odd;
  server-initiated streams are even. Server push is not implemented in
  v1, so even identifiers are reserved: a server MUST NOT open an even
  stream, and a client MUST NOT send request frames on an even stream
  identifier.
* **Sequence** (u32): a per-connection, per-sender frame sequence
  number (Section 5.2).
* **Payload Length** (u24): the length of the payload in bytes. The
  maximum payload is therefore 2^24 - 1 = 16,777,215 bytes, and a peer
  may advertise a smaller limit via SETTINGS (Section 6). A receiver
  MUST check the payload length against the limit it advertised as soon
  as the header is read, before allocating a payload buffer or waiting
  for the payload to arrive; a frame that exceeds the limit is a
  frame_too_large error (code 4, Section 13) and the receiver SHOULD
  close the connection, since frame boundaries can no longer be
  trusted to be worth resynchronising.

### 5.2. Sequence Numbers

Each sender numbers the frames it sends on a connection with a sequence
number starting at 1 and increasing by exactly 1 per frame. The
connection preface is not counted. Sequence numbers are per-connection
and per-direction: the client's frames and the server's frames have
independent sequences, and a resumed session on a new connection starts
both sequences again from 1.

The sequence number exists for observability and debugging — it gives
every frame on a connection a short, unambiguous name in logs and
traces — and as a cheap integrity check: a receiver that observes a gap
or a duplicate knows its framing is desynchronised and SHOULD treat it
as a protocol error. It provides no security properties (Section 14).

A sender MUST NOT allow the sequence number to wrap. A connection that
would need a sequence number above 2^32 - 1 MUST be closed gracefully
with GOAWAY before that point. At any plausible frame rate this is
unreachable, but the rule is stated so the behaviour is defined.

### 5.3. Frame Types

```
+--------+-----------------+-----------+------------------------------+
| Code   | Name            | Stream    | Purpose                      |
+--------+-----------------+-----------+------------------------------+
| 0x01   | SETTINGS        | 0         | Advertise limits/capabilities|
| 0x02   | HEADERS         | request   | Header block (typed headers) |
| 0x03   | DATA            | request   | Request/response body bytes  |
| 0x04   | PING            | 0         | Liveness probe, 8-byte payload|
| 0x05   | PONG            | 0         | Reply to PING, echoing payload|
| 0x06   | GOAWAY          | 0         | Graceful connection shutdown |
| 0x07   | RESUME          | 0         | Present session + pending ids|
| 0x08   | WINDOW_UPDATE   | request   | Flow-control credit          |
| 0x09   | ERROR           | 0 or req. | Report an error              |
| 0x0A   | RESUME_ACK      | 0         | Completed/unknown request ids|
+--------+-----------------+-----------+------------------------------+
```

A receiver that gets a frame with an unknown type code MUST treat it
as a protocol error: send ERROR code 1 if possible and close the
connection, or simply close. Unknown frame types are never ignorable in
v1, because a future frame type might carry state the receiver would
need to understand; failing loudly is safer than desynchronising
quietly. (This is a deliberate divergence from HTTP/2, which ignores
unknown frame types.)

### 5.4. Flags

```
+--------+----------------+-------------------------------------------+
| Bit    | Name           | Meaning                                   |
+--------+----------------+-------------------------------------------+
| 0x01   | END_STREAM     | Sender will send no more frames on this   |
|        |                | stream (HEADERS and DATA only).           |
| 0x02   | COMPRESSED     | Payload is zlib-compressed (DATA only,    |
|        |                | Section 10).                              |
+--------+----------------+-------------------------------------------+
```

END_STREAM marks the end of one direction of a stream: a request whose
HEADERS carries END_STREAM has no body; otherwise the last DATA frame
carries END_STREAM. The response direction ends the same way. A peer
MUST NOT send HEADERS or DATA on a stream after sending END_STREAM on
it. (WINDOW_UPDATE and ERROR frames for the stream may still be sent;
they are not part of the message.)

COMPRESSED is defined only for DATA frames. A receiver that gets
COMPRESSED on any other frame type, or on a DATA frame when compression
was not negotiated, MUST treat it as a protocol error.

## 6. SETTINGS

A SETTINGS frame (type 0x01, stream 0) advertises the sender's limits
and capabilities. Its payload is a sequence of type-length-value
records:

```
+--------+--------------+---------------------------+
| key    | len          | value                     |
| u8     | u16          | len bytes                 |
+--------+--------------+---------------------------+
```

Records are concatenated with no padding; the payload ends exactly at
a record boundary. An empty SETTINGS payload is legal and means "all
defaults". The defined keys are:

```
+--------+--------------------------+-----------+---------------------+
| Key    | Name                     | Value     | Meaning             |
+--------+--------------------------+-----------+---------------------+
| 0x01   | max_concurrent_streams   | u32       | Max streams the     |
|        |                          |           | sender will accept  |
|        |                          |           | open at once.       |
| 0x02   | initial_window           | u32       | Initial per-stream  |
|        |                          |           | flow-control window |
|        |                          |           | (Section 9).        |
| 0x03   | compression_mask         | u8        | Bit 0: zlib DATA    |
|        |                          |           | compression offered |
|        |                          |           | (Section 10).       |
| 0x04   | max_frame_payload        | u32       | Largest frame       |
|        |                          |           | payload the sender  |
|        |                          |           | will accept.        |
| 0x05   | session_id               | UTF-8     | Server-issued       |
|        |                          |           | session identifier  |
|        |                          |           | (server to client   |
|        |                          |           | only, Section 11).  |
| 0x06   | server_name              | UTF-8     | Human-readable      |
|        |                          |           | server name, for    |
|        |                          |           | logs and debugging. |
+--------+--------------------------+-----------+---------------------+
```

Rules:

* Both peers MUST send SETTINGS as their first frame (Section 4.2).
* A sender MUST NOT include the same key twice in one SETTINGS frame.
  A receiver that sees a duplicate applies the last value.
* A receiver MUST ignore keys it does not recognise, skipping them by
  length. This is the protocol's main forward-compatibility valve.
* For known keys with fixed-size values (0x01, 0x02, 0x04: 4 bytes;
  0x03: 1 byte), a receiver MUST treat a wrong length as a protocol
  error.
* `session_id` is sent by the server only. A client MUST NOT send it
  in SETTINGS (it presents a previous session identifier in RESUME
  instead, Section 11). The server MUST include a non-empty
  `session_id` in the SETTINGS of every connection, including resumed
  ones.
* `max_frame_payload` MUST NOT exceed 2^24 - 1; a larger advertised
  value is clamped to 2^24 - 1 by the receiver. A sender MUST NOT send
  a frame whose payload exceeds the peer's advertised
  `max_frame_payload`. If the peer did not advertise one, the limit is
  the protocol maximum, 2^24 - 1.
* A client MUST NOT open more concurrent streams than the server's
  advertised `max_concurrent_streams`. If the server did not advertise
  one, there is no protocol-level limit (implementations SHOULD still
  bound concurrency locally; see Section 14).
* If `initial_window` is not advertised, it defaults to 65,535 bytes
  (Section 9). If `compression_mask` is not advertised, it defaults
  to 0 (no compression).

Example: a client advertising 100 concurrent streams, the default
window, zlib compression, and a 1 MiB frame limit sends this SETTINGS
payload (25 bytes):

```
01 00 04 00 00 00 64   max_concurrent_streams = 100
02 00 04 00 00 ff ff   initial_window = 65535
03 00 01 01            compression_mask = 0x01 (zlib)
04 00 04 00 10 00 00   max_frame_payload = 1048576
```

A server might reply with a session identifier and a name:

```
05 00 05 73 2d 31 32 33                  session_id = "s-123"
06 00 09 70 75 6c 73 65 2f 30 2e 31      server_name = "pulse/0.1"
```

## 7. Typed Headers

HEADERS frames carry a header block: a count followed by that many
header entries. RESUME and RESUME_ACK payloads are header blocks too
(Section 11).

```
header-block = count entry*
count        = varint               ; number of entries
entry        = name-len name value-type value
name-len     = u8                   ; 1..255
name         = name-len bytes       ; lowercase ASCII
value-type   = u8                   ; see table below
value        = depends on value-type
```

Header names are lowercase ASCII. Pseudo-headers (Section 7.2) begin
with a colon. A sender MUST emit names in lowercase; a receiver MUST
treat a name containing uppercase or non-ASCII bytes, or an empty name,
as a bad_headers error (code 5). Entries are ordered; a sender SHOULD
emit pseudo-headers first. Duplicate names are permitted on the wire;
an implementation that exposes headers as a mapping applies the last
value.

### 7.1. Value Types

```
+--------+----------------+-------------------------------------------+
| Code   | Type           | Encoding                                  |
+--------+----------------+-------------------------------------------+
| 0      | string         | len u16, then len bytes of UTF-8          |
| 1      | int            | zigzag varint (see below)                 |
| 2      | bool           | u8: 0 = false, 1 = true                   |
| 3      | bytes          | len u16, then len raw bytes               |
| 4      | float64        | 8 bytes, IEEE 754 double, big-endian      |
+--------+----------------+-------------------------------------------+
```

* **string**: length is in bytes, not characters. The bytes MUST be
  valid UTF-8; a receiver MUST treat invalid UTF-8 as bad_headers.
* **int**: a signed integer encoded as a zigzag varint: the value n is
  mapped to an unsigned integer (0 -> 0, -1 -> 1, 1 -> 2, -2 -> 3,
  2 -> 4, ...) and that integer is encoded as a varint (Section 2).
  Small magnitudes of either sign therefore take one byte.
* **bool**: exactly one byte, 0x00 or 0x01. Any other byte value is a
  bad_headers error.
* **bytes**: opaque; no encoding is implied.
* **float64**: IEEE 754 binary64, big-endian. NaN and infinities are
  representable and preserved bit-for-bit.

A receiver MUST treat an unknown value-type code as a bad_headers
error: unlike SETTINGS, header entries cannot be skipped, because the
length of an unknown-typed value is unknowable. A header block that
ends mid-entry, or whose count does not match the entries present, is
likewise bad_headers.

### 7.2. Pseudo-Headers

Four pseudo-headers carry the request/response line:

```
+----------------+--------+-------------------------------------------+
| Name           | Type   | Meaning                                   |
+----------------+--------+-------------------------------------------+
| :method        | string | Request method, e.g. "GET", "POST".       |
| :path          | string | Request path, e.g. "/items/42".           |
| :status        | int    | Response status code, e.g. 200.           |
| :request-id    | string | Client-chosen request identifier          |
|                |        | (Section 11).                             |
+----------------+--------+-------------------------------------------+
```

A request HEADERS block MUST contain `:method`, `:path`, and
`:request-id`, each at most once. A response HEADERS block MUST contain
`:status`, at most once, and MAY echo `:request-id`. A receiver MUST
treat a request missing a required pseudo-header, or carrying
`:status`, as bad_headers; symmetrically for responses carrying
`:method` or `:path`.

Request identifiers MUST be unique within a session (Section 11) and
MUST NOT contain a comma (they are comma-joined in RESUME payloads).
Printable ASCII excluding comma is RECOMMENDED; a UUID or a
counter-plus-random-suffix both satisfy this.

### 7.3. Examples

The request header block `:method = "GET"`, `:path = "/hello"`,
`:request-id = "r-1"` encodes as 48 bytes:

```
03                                        count = 3
07 3a 6d 65 74 68 6f 64                   name ":method"
00 00 03 47 45 54                         string "GET"
05 3a 70 61 74 68                         name ":path"
00 00 06 2f 68 65 6c 6c 6f                string "/hello"
0b 3a 72 65 71 75 65 73 74 2d 69 64        name ":request-id"
00 00 03 72 2d 31                         string "r-1"
```

The response header block `:status = 200`,
`content-type = "text/plain"` encodes as 38 bytes. Note `:status` is
an integer: 200 zigzag-encodes to 400, whose varint form is `90 03`.

```
02                                        count = 2
07 3a 73 74 61 74 75 73                   name ":status"
01 90 03                                  int 200
0c 63 6f 6e 74 65 6e 74 2d 74 79 70 65     name "content-type"
00 00 0a 74 65 78 74 2f 70 6c 61 69 6e    string "text/plain"
```

One entry of each remaining type — `x-count = -300` (zigzag 599, varint
`d7 04`), `x-flag = true`, `x-ratio = 1.5`, `x-blob = 00 ff`:

```
04                                        count = 4
07 78 2d 63 6f 75 6e 74 01 d7 04          int -300
06 78 2d 66 6c 61 67 02 01                bool true
07 78 2d 72 61 74 69 6f 04 3f f8 00 00 00 00 00 00
                                          float64 1.5
06 78 2d 62 6c 6f 62 03 00 02 00 ff       bytes 00 ff
```

## 8. Streams and Multiplexing

A stream carries one request and its response:

```
request  = HEADERS DATA*        ; last frame carries END_STREAM
response = HEADERS DATA*        ; last frame carries END_STREAM
```

* The client opens a stream by sending HEADERS on a fresh odd stream
  identifier. Identifiers increase over the life of the connection
  (1, 3, 5, ...); a client MUST NOT reuse an identifier on the same
  connection, even after the stream completes. If the identifier space
  is exhausted, the client MUST close the connection and reconnect
  (resuming the session if desired).
* If the request has no body, the HEADERS frame carries END_STREAM. If
  it has a body, the body is split across one or more DATA frames, the
  last of which carries END_STREAM. A zero-length DATA frame with
  END_STREAM is a legal way to end a body.
* The server responds on the same stream identifier with the same
  HEADERS-then-DATA shape. A response to a request whose HEADERS has
  not yet finished arriving (body still streaming) is permitted; the
  two directions are independent.
* HEADERS appears exactly once per direction per stream, at the start.
  There are no trailers in v1. A second HEADERS frame on a stream, or a
  DATA frame before HEADERS, is a protocol error.
* Frames of different streams MAY interleave arbitrarily. Frames within
  a stream MUST be sent in order, and a receiver processes each
  stream's frames in the order received. This is the whole of Pulse's
  multiplexing: no prioritisation, no dependencies.
* A stream is complete when both directions have carried END_STREAM.
  Either peer may abort a stream with an ERROR frame naming that stream
  (Section 13); after an ERROR, no further frames for the stream may
  be sent except, briefly, frames already in flight, which the receiver
  MUST discard silently.
* Frames naming a stream that was never opened, or that is already
  complete and closed, are an unknown_stream error (code 2), except for
  the in-flight case above. WINDOW_UPDATE for a completed stream MUST
  be ignored rather than treated as an error, since it commonly races
  with END_STREAM.

Because all streams share one TCP connection, a lost TCP segment stalls
every stream behind it (head-of-line blocking). Pulse does not solve
this; QUIC does, which is why HTTP/3 exists. See Appendix B.

## 9. Flow Control

Flow control is credit-based and per-stream, modelled on HTTP/2.

* Each stream starts with a window in each direction equal to the
  receiver's advertised `initial_window` SETTINGS value, defaulting to
  65,535 bytes. The window counts DATA payload bytes as transmitted on
  the wire (for a COMPRESSED frame, the compressed payload length).
  HEADERS and control frames are not flow-controlled.
* A sender MUST NOT send DATA payload bytes in excess of the current
  window for that stream. Sending a DATA frame whose payload would
  exceed the window is a flow_control error (code 3); the receiver MAY
  abort the stream or close the connection.
* As the receiver consumes DATA, it returns credit with WINDOW_UPDATE
  frames (type 0x08): the frame's stream identifier names the stream,
  and the payload is a single u32 increment:

```
+-----------------------------------------------+
| increment u32                                 |
+-----------------------------------------------+
```

  For example, returning 65,535 bytes of credit is the payload
  `00 00 ff ff`.
* A sender MUST NOT send a WINDOW_UPDATE increment of 0. A receiver MAY
  treat a zero increment as a flow_control error.
* There is no connection-level window in v1. A WINDOW_UPDATE on stream
  0 MUST be ignored.
* Windows are per-connection state. On a resumed session (Section 11),
  windows reset to the newly advertised initial values; in-flight DATA
  from the dead connection is simply gone, and resent requests start
  with fresh windows on fresh streams.

The accounting must be real even when windows are generous: a sender
that never blocks because the window is huge is conformant, but a
sender that ignores the window is not, and receivers are entitled to
enforce it.

## 10. Compression Negotiation

DATA payloads may be compressed with zlib [RFC1950] (the zlib wrapper
format, not raw DEFLATE and not gzip).

* Each peer advertises willingness to receive compressed DATA by
  setting bit 0 of its `compression_mask` SETTINGS value.
* Compression is used only if **both** peers advertised bit 0, and only
  for a given DATA frame if the compressed payload is strictly smaller
  than the uncompressed payload. Otherwise the frame is sent
  uncompressed. Small or incompressible bodies therefore travel raw,
  with no wasted bytes and no flag.
* A compressed DATA frame carries the COMPRESSED flag (0x02); its
  payload is exactly one zlib stream. The receiver decompresses it to
  recover the body bytes. Each DATA frame is compressed independently;
  there is no cross-frame dictionary.
* COMPRESSED on any frame type other than DATA, or when compression was
  not negotiated by both peers, is a protocol error.
* A receiver SHOULD bound the decompressed size it is willing to
  produce from one frame and treat excess as a protocol error; a small
  compressed payload can expand enormously (Section 14).

Compression applies to bodies only. Header blocks are never compressed
in v1; there is no HPACK/QPACK analogue.

## 11. Resumable Sessions

TCP connections drop. In HTTP, every in-flight request on a dropped
connection is simply lost, and the client cannot tell whether the
server executed it — the classic dilemma for non-idempotent operations.
Pulse makes resumption a protocol feature.

### 11.1. Session Establishment

The server issues a session identifier in the `session_id` SETTINGS key
of every connection (Section 6). The client records the session
identifier of its first connection; that identifier names the session
for resume purposes. Session identifiers MUST be unguessable (at least
128 bits of randomness, or equivalent), because possession of the
identifier is the only credential the resume mechanism checks
(Section 14).

The server maintains, per session, a cache mapping request identifiers
to completed responses. The cache is in-memory and bounded; it MUST
hold at least 128 entries. Entries may be evicted under memory
pressure, and the whole cache vanishes if the server process restarts.
Resumption is therefore best-effort deduplication, not a durability
guarantee (Appendix B).

### 11.2. Client Bookkeeping

The client tracks unacknowledged requests: requests it has sent for
which no complete response (HEADERS plus DATA through END_STREAM) has
been received. Each such request is named by its `:request-id`
(Section 7.2), which the client chose and must be able to reproduce
exactly on resend.

### 11.3. Resume Exchange

On reconnecting, after the preface and SETTINGS exchange, the client
sends a RESUME frame (type 0x07, stream 0) whose payload is a header
block (Section 7) with two string entries:

* `session-id`: the session identifier from the original connection.
* `pending`: the comma-joined request identifiers of all
  unacknowledged requests, or the empty string if there are none.

For example, resuming session "s-123" with requests "r-1" and "r-2"
unacknowledged, the RESUME payload is:

```
02                                        count = 2
0a 73 65 73 73 69 6f 6e 2d 69 64          name "session-id"
00 00 05 73 2d 31 32 33                   string "s-123"
07 70 65 6e 64 69 6e 67                   name "pending"
00 00 07 72 2d 31 2c 72 2d 32             string "r-1,r-2"
```

The server looks each pending identifier up in the named session's
response cache and replies with RESUME_ACK (type 0x0A, stream 0), a
header block with two string entries:

* `completed`: comma-joined identifiers for which the server holds a
  cached response.
* `unknown`: comma-joined identifiers the server has no record of —
  either it never saw the request, or the cache entry was evicted, or
  the session itself is unknown to this server process.

Every identifier in `pending` MUST appear in exactly one of
`completed` and `unknown`. If the session identifier is unknown, all
pending identifiers are `unknown`; the server MUST NOT error the
connection for an unknown session, since a server restart is exactly
the situation resume exists to survive.

For example, if "r-1" completed and "r-2" was never seen:

```
02                                        count = 2
09 63 6f 6d 70 6c 65 74 65 64             name "completed"
00 00 03 72 2d 31                         string "r-1"
07 75 6e 6b 6e 6f 77 6e                   name "unknown"
00 00 03 72 2d 32                         string "r-2"
```

### 11.4. Resending and Deduplication

After RESUME_ACK, the client resends each unacknowledged request it
still wants, on a fresh stream of the new connection, with the **same**
`:request-id` as the original attempt. (Stream identifiers are
per-connection and will differ; request identifiers are per-session and
must not.)

The server deduplicates by (session_id, request_id): if a request
arrives whose identifier matches a cached response for the session, the
server MUST replay the cached response on the new stream instead of
re-running the handler. This applies whether or not the request was
listed in a RESUME exchange — the cache check is on the request path,
so a client that simply reconnects and resends is also protected. For
`unknown` identifiers there is no cache entry, so the handler runs
normally and its response enters the cache.

The distinction in RESUME_ACK is thus informational but useful:
`completed` tells the client the resend will be a replay (cheap, and
the result is already decided), while `unknown` tells it the request
will execute now, possibly for the second time if the original attempt
did in fact run but its response was evicted or the server restarted.
Clients with non-idempotent operations should treat `unknown` as
"may or may not have happened before" — Pulse narrows the uncertainty
window; it does not eliminate it.

### 11.5. Sequence of a Resume

```
Client                                          Server
  |                                                |
  |  HEADERS stream 1  :request-id "r-1"           |
  | ---------------------------------------------> |
  |  HEADERS stream 3  :request-id "r-2"           |
  | ---------------------------------------------> |
  |                     (handler for r-1 finishes; |
  |                      response cached;          |
  |                      connection drops before   |
  |                      client sees it)           |
  X - - - - - - - - - - - - - - - - - - - - - - - X
  |                                                |
  |  (new TCP connection)                          |
  |  preface "PULSE\x01\x00\x00"                   |
  | ---------------------------------------------> |
  |  SETTINGS                                      |
  | ---------------------------------------------> |
  |  SETTINGS (session_id = <new connection's>)    |
  | <--------------------------------------------- |
  |  RESUME  session-id="s-123" pending="r-1,r-2"  |
  | ---------------------------------------------> |
  |  RESUME_ACK completed="r-1" unknown="r-2"      |
  | <--------------------------------------------- |
  |  HEADERS stream 1  :request-id "r-1" (resend)  |
  | ---------------------------------------------> |
  |  HEADERS+DATA stream 1 (cached replay;         |
  | <--------------------------------------------- |
  |   handler NOT re-run)                          |
  |  HEADERS stream 3  :request-id "r-2" (resend)  |
  | ---------------------------------------------> |
  |                     (handler runs now)         |
  |  HEADERS+DATA stream 3 (fresh response)        |
  | <--------------------------------------------- |
```

Note that the server's SETTINGS on the new connection carries a session
identifier for that connection; the resume exchange separately presents
the original session identifier, and deduplication keys on the
presented (session_id, request_id) pair. A client that resumes MUST
present the original session identifier in RESUME even though the new
connection's SETTINGS named a different one.

A client MUST NOT send RESUME more than once per connection, and SHOULD
send it before opening new streams, so the server can associate the
connection with the resumed session before requests arrive. A server
that receives RESUME on a connection where streams are already open
SHOULD still honour it for subsequent requests.

## 12. Connection Management Frames

### 12.1. PING and PONG

PING (type 0x04, stream 0) carries an 8-byte opaque payload. The
receiver MUST reply with PONG (type 0x05, stream 0) carrying the
identical 8 bytes, and SHOULD do so promptly, without waiting for
in-flight stream work. PING/PONG serve as liveness probes and as a
round-trip-time measurement that does not disturb streams. A PING whose
payload is not exactly 8 bytes is a protocol error. A PONG that does
not correspond to an outstanding PING MUST be ignored.

For example, PING with payload `31 32 33 34 35 36 37 38` ("12345678")
as the sender's third frame is the 21 bytes:

```
04 00 00 00 00 00 00 00 00 03 00 00 08 31 32 33 34 35 36 37 38
|  |  stream 0        seq 3       len 8   payload
|  flags 0
type PING
```

### 12.2. GOAWAY

GOAWAY (type 0x06, stream 0) announces graceful shutdown. Its payload
is:

```
+-----------------------------------------------+--------------+
| last_stream_id u32                            | message ...  |
+-----------------------------------------------+--------------+
```

`last_stream_id` is the highest client-initiated stream identifier the
sender has processed (or will process); the message is UTF-8 diagnostic
text, possibly empty. For example, `last_stream_id = 7`, message "bye"
is the payload `00 00 00 07 62 79 65`.

On receiving GOAWAY, a peer MUST NOT open new streams on the
connection. Streams at or below `last_stream_id` may complete normally;
streams above it were not processed and their requests are
unacknowledged in the sense of Section 11.2, so the client may resume
and resend them on a new connection. The GOAWAY sender SHOULD allow
in-flight streams a grace period to finish, then close the connection.
GOAWAY is not an error; it is how a server drains for deployment and
how either peer ends a connection whose stream or sequence space is
nearly exhausted.

## 13. Error Handling

ERROR frames (type 0x09) report failures. The frame's stream identifier
names the affected stream, or 0 for a connection error. The payload is:

```
+--------------+---------------------------+
| code u16     | message (UTF-8) ...       |
+--------------+---------------------------+
```

For example, code 4 with message "too large" is the payload
`00 04 74 6f 6f 20 6c 61 72 67 65`. The message is diagnostic text for
humans and logs; peers MUST NOT parse it or depend on its content.

Defined codes:

```
+--------+-------------------+----------------------------------------+
| Code   | Name              | Meaning                                |
+--------+-------------------+----------------------------------------+
| 1      | protocol          | Generic protocol violation: bad        |
|        |                   | preface, unknown frame type, bad       |
|        |                   | frame sequencing, unnegotiated         |
|        |                   | compression, and anything else not     |
|        |                   | covered below.                         |
| 2      | unknown_stream    | Frame for a stream that was never      |
|        |                   | opened or is already closed.           |
| 3      | flow_control      | DATA exceeded the stream window, or a  |
|        |                   | zero WINDOW_UPDATE increment.          |
| 4      | frame_too_large   | Payload length exceeds the advertised  |
|        |                   | max_frame_payload.                     |
| 5      | bad_headers       | Malformed header block: bad name,      |
|        |                   | unknown value type, invalid UTF-8,     |
|        |                   | missing/duplicated pseudo-header,      |
|        |                   | truncation.                            |
| 6      | internal          | The peer failed internally (e.g. the   |
|        |                   | request handler raised). Not the       |
|        |                   | sender's fault; retry may succeed.     |
+--------+-------------------+----------------------------------------+
```

Semantics:

* A **stream error** (non-zero stream identifier) aborts that stream.
  The sender of the ERROR will send no further frames for the stream;
  the receiver MUST discard any further frames for it. Other streams
  are unaffected.
* A **connection error** (stream 0) means the connection is unusable.
  The sender SHOULD close the connection after sending it. The
  receiver MUST NOT open new streams and SHOULD close. Unacknowledged
  requests may be resumed on a new connection (Section 11).
* A receiver that gets an ERROR with an unrecognised code MUST treat it
  as code 1 (protocol) for stream errors and as a connection failure
  for stream 0.
* Errors are not themselves acknowledged. An ERROR frame MUST NOT be
  answered with another ERROR frame.
* Where this specification says a condition "is a protocol error" (or
  names another code), the detecting peer sends ERROR with that code —
  on the affected stream if the error is stream-scoped, on stream 0
  otherwise — and, for connection-scoped errors, closes. For the
  specific cases of a bad preface (Section 4.1), an unknown frame type
  (Section 5.3), and an oversized payload length (Section 5.1), simply
  closing without an ERROR frame is also conformant, because the peer
  has demonstrated it may not be speaking Pulse at all, or framing
  trust is lost.

## 14. Security Considerations

This section is deliberately blunt: **Pulse v1 is not secure, and must
not be exposed to untrusted networks.**

* **No TLS. No encryption, no integrity, no peer authentication.**
  Every byte — paths, headers, bodies, session identifiers — travels in
  cleartext and can be read or modified by any on-path party. Pulse
  provides none of the properties TLS provides to HTTP. It is suitable
  only for localhost, trusted private networks, and experiments. A
  real deployment would need to run inside TLS (or an equivalent)
  end-to-end, which this specification does not define.
* **No application authentication or authorisation.** The protocol has
  no concept of identity, credentials, or permissions. Any client that
  can reach the server can issue any request. Authorisation, if any,
  is entirely the application's problem, over a channel that (per the
  previous point) cannot be trusted.
* **Session identifiers are bearer tokens.** Whoever presents a
  `session-id` in RESUME, together with a request identifier, can
  obtain the cached response for that request by resending it, and can
  learn from RESUME_ACK which request identifiers completed. Session
  identifiers MUST therefore be unguessable (Section 11.1), and even so
  they are visible to any passive observer because there is no TLS.
  Treat a session identifier exactly like a password that is broadcast
  in cleartext: adequate for a toy, unacceptable in production.
* **Denial-of-service surfaces.** A malicious or buggy peer can:
  advertise a huge `payload_len` and trickle bytes (mitigated by
  checking the header against `max_frame_payload` before allocating or
  waiting, Section 5.1); open streams up to
  `max_concurrent_streams` and never finish them (implementations
  SHOULD apply idle timeouts and bound total buffered bytes); send
  header blocks with enormous counts or maximum-length strings
  (implementations SHOULD bound header-block size and entry count);
  send DATA and never read responses, forcing the peer to buffer
  (flow control bounds per-stream DATA, but only if the receiver
  actually withholds WINDOW_UPDATE credit for unconsumed data); and
  send a small compressed DATA frame that expands to gigabytes
  (decompression bomb — receivers SHOULD bound decompressed size,
  Section 10). The resume cache is a memory target: it MUST be bounded
  (Section 11.1) and servers SHOULD bound the number of sessions
  retained.
* **Compression oracle.** When attacker-controlled data and secret data
  are compressed in the same DATA payload, the compressed length leaks
  information about the secret (the CRIME/BREACH family of attacks).
  Pulse compresses whole DATA payloads, so an application that mixes
  secrets and reflected input in one body and negotiates compression
  exposes this oracle. Applications handling secrets SHOULD NOT enable
  compression, or MUST ensure secrets and attacker input never share a
  DATA frame.
* **Sequence numbers and request identifiers are not security
  mechanisms.** Sequence numbers detect desynchronisation, not forgery;
  anyone on path can forge frames with correct sequence numbers.
  Request identifiers are chosen by the client and prove nothing about
  who sent a request.
* **Error messages** may leak implementation details. Servers SHOULD
  keep ERROR and GOAWAY messages generic, especially `internal` errors,
  which MUST NOT include stack traces or internal paths.
* **Resource exhaustion via resumption.** Repeated RESUME exchanges and
  resends of `unknown` requests re-execute handlers; a client can use
  this to amplify work. Servers SHOULD rate-limit reconnections per
  session. Deduplication protects against accidental double execution,
  not against a client that simply issues the operation again under a
  fresh request identifier.

## 15. Registries

Pulse has no IANA registration and never will. The tables below are
"IANA-like" registries maintained by this document so that the code
spaces have one authoritative list and future experiments do not
collide by accident. Registration policy for all of them: update this
document. Values marked "private/experimental" may be used by private
agreement between peers, with the understanding that a peer that does
not share the agreement will treat unknown frame types and header value
types as errors (Sections 5.3 and 7.1) and ignore unknown SETTINGS
keys (Section 6).

### 15.1. Frame Types

```
+--------------+-----------------+----------------------------------+
| Range        | Registration    | Notes                            |
+--------------+-----------------+----------------------------------+
| 0x00         | Reserved        | Never sent; catches zero-filled  |
|              |                 | buffers.                         |
| 0x01 - 0x0A  | Assigned        | SETTINGS, HEADERS, DATA, PING,   |
|              |                 | PONG, GOAWAY, RESUME,            |
|              |                 | WINDOW_UPDATE, ERROR, RESUME_ACK |
|              |                 | (Section 5.3).                   |
| 0x0B - 0x7F  | Unassigned      | Future versions of this document.|
| 0x80 - 0xFF  | Private /       | Private agreement only.          |
|              | experimental    |                                  |
+--------------+-----------------+----------------------------------+
```

### 15.2. SETTINGS Keys

```
+--------------+-----------------+----------------------------------+
| Range        | Registration    | Notes                            |
+--------------+-----------------+----------------------------------+
| 0x00         | Reserved        |                                  |
| 0x01 - 0x06  | Assigned        | max_concurrent_streams,          |
|              |                 | initial_window, compression_mask,|
|              |                 | max_frame_payload, session_id,   |
|              |                 | server_name (Section 6).         |
| 0x07 - 0x7F  | Unassigned      | Unknown keys are ignored, so     |
|              |                 | experiments here are safe.       |
| 0x80 - 0xFF  | Private /       | Private agreement only.          |
|              | experimental    |                                  |
+--------------+-----------------+----------------------------------+
```

### 15.3. Error Codes

```
+--------------+-----------------+----------------------------------+
| Range        | Registration    | Notes                            |
+--------------+-----------------+----------------------------------+
| 0            | Reserved        |                                  |
| 1 - 6        | Assigned        | protocol, unknown_stream,        |
|              |                 | flow_control, frame_too_large,   |
|              |                 | bad_headers, internal            |
|              |                 | (Section 13).                    |
| 7 - 255      | Unassigned      | Future versions.                 |
| 256 - 65535  | Private /       | Private agreement only; unknown  |
|              | experimental    | codes are treated as protocol    |
|              |                 | errors (Section 13).             |
+--------------+-----------------+----------------------------------+
```

### 15.4. Flags and Header Value Types

Flag bits 0x01 (END_STREAM) and 0x02 (COMPRESSED) are assigned; bits
0x04 through 0x80 are unassigned and MUST be sent as zero and ignored
on receipt (Section 5.4). Header value types 0 (string), 1 (int),
2 (bool), 3 (bytes), and 4 (float64) are assigned; 5-255 are
unassigned, and receiving one is a bad_headers error (Section 7.1),
since its length would be unknowable.

## 16. References

### 16.1. Normative References

[RFC2119] Bradner, S., "Key words for use in RFCs to Indicate
Requirement Levels", BCP 14, RFC 2119, March 1997.

[RFC8174] Leiba, B., "Ambiguity of Uppercase vs Lowercase in RFC 2119
Key Words", BCP 14, RFC 8174, May 2017.

[RFC1950] Deutsch, P. and J.-L. Gailly, "ZLIB Compressed Data Format
Specification version 3.3", RFC 1950, May 1996.

### 16.2. Informative References

[RFC9113] Thomson, M. and C. Benfield, Ed., "HTTP/2", RFC 9113,
June 2022. The main design ancestor: framing, streams, SETTINGS,
flow control, PING, GOAWAY.

[RFC9114] Bishop, M., Ed., "HTTP/3", RFC 9114, June 2022.

[RFC9000] Iyengar, J. and M. Thomson, "QUIC: A UDP-Based Multiplexed
and Secure Transport", RFC 9000, May 2021. The inspiration for
treating resumption as a protocol concern; Pulse's mechanism is
far simpler and far weaker.

## Appendix A. Worked Example

A minimal session: the client connects, both peers send SETTINGS, the
client requests `GET /hello` with no body on stream 1, and the server
replies 200 with the body "hello". Sequence numbers are per-sender.

Client to server:

```
50 55 4c 53 45 01 00 00                          preface

01 00 00 00 00 00 00 00 00 01 00 00 19           SETTINGS seq 1
01 00 04 00 00 00 64 02 00 04 00 00 ff ff        payload (Section 6
03 00 01 01 04 00 04 00 10 00 00                  example)

02 01 00 00 00 01 00 00 00 02 00 00 30           HEADERS stream 1,
03 07 3a 6d 65 74 68 6f 64 00 00 03 47 45 54     END_STREAM, seq 2
05 3a 70 61 74 68 00 00 06 2f 68 65 6c 6c 6f      :method "GET"
0b 3a 72 65 71 75 65 73 74 2d 69 64 00 00 03      :path "/hello"
72 2d 31                                         :request-id "r-1"
```

Server to client:

```
01 00 00 00 00 00 00 00 00 01 00 00 14           SETTINGS seq 1
05 00 05 73 2d 31 32 33                          session_id "s-123"
06 00 09 70 75 6c 73 65 2f 30 2e 31              server_name
                                                 "pulse/0.1"
02 00 00 00 00 01 00 00 00 02 00 00 26           HEADERS stream 1,
02 07 3a 73 74 61 74 75 73 01 90 03              seq 2
0c 63 6f 6e 74 65 6e 74 2d 74 79 70 65 00 00 0a   :status 200
74 65 78 74 2f 70 6c 61 69 6e                    content-type
                                                 "text/plain"
03 01 00 00 00 01 00 00 00 03 00 00 05           DATA stream 1,
68 65 6c 6c 6f                                   END_STREAM, seq 3
                                                 body "hello"
```

## Appendix B. Honest Limits

* **Research toy.** Pulse exists to make protocol-design trade-offs
  concrete and readable. It is not a proposal to replace HTTP, and the
  comparison that matters is "what did we learn", not "which is
  faster". Any benchmark numbers associated with this project are
  localhost, single-machine, Python-on-both-sides numbers with no TLS
  on either side; they measure this implementation, not the design's
  ceiling, and they do not generalise.
* **No security.** No TLS, no authentication, session identifiers are
  cleartext bearer tokens. See Section 14. Do not expose Pulse to
  untrusted networks.
* **Head-of-line blocking remains.** Multiplexing over one TCP
  connection means one lost segment stalls all streams. QUIC solves
  this by moving multiplexing into the transport; Pulse, deliberately,
  does not.
* **Resumption is best-effort.** The dedupe cache is in-memory and
  bounded (at least 128 entries). Eviction or a server restart turns a
  `completed` request into an `unknown` one, and a resent
  non-idempotent request can then execute twice. Pulse provides
  at-least-once delivery with a deduplication window, not
  exactly-once semantics.
* **No header compression, no prioritisation, no push, no trailers.**
  Header blocks repeat full names and values on every request. For
  chatty APIs this is the first thing a real design would fix.
* **Flow control is per-stream only.** There is no connection-level
  window, so aggregate buffering across many streams is bounded only by
  `max_concurrent_streams` times the per-stream window. Receivers must
  choose those numbers with the product in mind.
* **Compression is per-frame zlib.** No shared dictionary, no header
  compression, and a compression-oracle caveat (Section 14). It helps
  large repetitive bodies and does nothing for small ones, by design.
* **Single implementation.** The reference implementation is Python
  stdlib asyncio. Interoperability has been tested only against the
  conformance tests derived from this document, not against an
  independent implementation — because there isn't one.

## Appendix C. Implementation Notes

These notes are non-normative; they record decisions the reference
implementation makes where this specification leaves freedom.

* Header blocks are exposed to applications as mappings. Duplicate
  names collapse, last value wins. In Python, `bool` is a subclass of
  `int`, so an encoder must test for `bool` before `int` or every
  boolean will be written as an integer; the wire type tag is what
  preserves the distinction for the receiver.
* A frame reader should read exactly 13 header bytes, validate type,
  stream, and payload length, and only then read the payload. Reading
  the payload of an oversized or unknown frame "to skip it" defeats
  the denial-of-service mitigations of Section 14.
* Generous windows are conformant. An implementation may advertise a
  large `initial_window` and replenish credit immediately on receipt,
  provided the accounting is real: bytes received decrement the window,
  WINDOW_UPDATE increments it, and a sender that exceeds it is caught.
* The dedupe cache key is the pair (session_id, request_id) exactly as
  presented by the client. Request identifiers are compared as exact
  strings; no normalisation is applied.
