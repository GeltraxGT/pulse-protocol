# Pulse Protocol

What if HTTP were designed today, for APIs? Pulse is a small
production-style example of a binary wire protocol: framed messages,
many multiplexed streams over one connection, resumable sessions with
request deduplication, compression negotiated in-protocol, and typed
headers (strings, ints, bools, bytes, float64 — not everything is a
string). Implemented in Python stdlib (asyncio), specified RFC-style in
[SPEC.md](SPEC.md), with black-box conformance tests and an honest
benchmark against HTTP/1.1 + JSON.

> **Research toy.** Not a standards proposal, not wire-compatible with
> HTTP/2, HTTP/3 or anything else, and **no TLS** — plaintext only.
> Localhost benchmarks only. Honest limits below.

![Demo: multiplexed streams vs HTTP/1.1](docs/screenshots/demo.png)
![Demo animation](docs/screenshots/demo.gif)

**Live demo:** https://geltraxgt.github.io/pulse-protocol/

## Design in one screen

- **Preface:** client opens with `PULSE\x01\x00\x00`, then both peers
  exchange SETTINGS (TLVs: max concurrent streams, flow-control window,
  compression mask, max frame size, server-issued session id).
- **Frames:** fixed 13-byte header — type, flags, stream id, per-connection
  sequence number, u24 payload length. Types: SETTINGS, HEADERS, DATA,
  PING/PONG, GOAWAY, RESUME/RESUME_ACK, WINDOW_UPDATE, ERROR.
- **Streams:** client streams are odd, server streams even (reserved;
  no server push in v1). Frames from different streams interleave over
  one connection; order is guaranteed within a stream.
- **Typed headers:** `:method`, `:path`, `:status` (int), `:request-id`
  plus application headers with typed values, varint/zigzag encoded.
- **Compression:** zlib negotiated in SETTINGS, applied per DATA frame
  only when both peers advertised it *and* it actually shrinks the payload.
- **Flow control:** per-stream DATA window (default 65,535 bytes),
  replenished with WINDOW_UPDATE; sender must not exceed it.
- **Resumable sessions:** server issues a session id; if the connection
  drops, the client reconnects, sends RESUME with its unacked
  request-ids, and resends what's missing with the same ids. The server
  dedupes by (session, request-id) and replays the cached response —
  the handler runs exactly once. Cache is in-memory and bounded.

Full normative detail, wire diagrams, registries and security
considerations: [SPEC.md](SPEC.md). Build contract: [CONTRACT.md](CONTRACT.md).

## Quickstart

```bash
python3 -m pulse serve --port 8765        # demo JSON API
python3 -m pulse get /hello --port 8765   # one request
python3 -m unittest discover -s tests -v  # 136 tests
python3 -m bench.bench                    # benchmark vs HTTP/1.1
```

Library use:

```python
import asyncio
from pulse.server import PulseServer, json_response
from pulse.client import PulseClient

async def handler(request):
    return json_response({"path": request.path, "ok": True})

async def main():
    server = PulseServer(handler)
    await server.start("127.0.0.1", 8765)
    client = PulseClient()
    await client.connect("127.0.0.1", 8765)
    resp = await client.request("GET", "/hello")
    print(resp.status, resp.body)
    resps = await client.request_many(
        [("GET", f"/items/{i}") for i in range(100)])  # one connection
    await client.close()
    await server.close()

asyncio.run(main())
```

## Benchmark vs HTTP/1.1 + JSON (honest)

Same JSON API handler both sides, localhost, no TLS, Python both sides.
Bytes counted by a TCP proxy in both directions from a fresh connection.
Full methodology + raw data: [bench/results.json](bench/results.json),
reproducible with `python3 -m bench.bench`.

| Scenario | Pulse | HTTP/1.1 |
| --- | ---: | ---: |
| Small GET latency median (n=200) | 0.272 ms | 0.347 ms |
| Small GET latency p95 | 0.808 ms | 0.474 ms |
| 100 concurrent, total (median of 3) | 16.3 ms (6,127 req/s, 1 conn) | 125.0 ms (800 req/s, pool of 10) |
| Bytes on wire, 50 small GETs | 12,412 B (248 B/req) | 15,450 B (309 B/req) |
| Large GET (10,240 B) latency median | 1.150 ms | 1.007 ms |
| Bytes on wire, 10 large GETs | 9,452 B (945 B/req) | 10,496 B/req (104,960 B total) |

Read these honestly:

- Single-request latency is a wash (Pulse median slightly better, p95
  worse in this run; variance is large at sub-ms scale).
- The concurrency gap partly measures the baseline: stdlib
  `ThreadingHTTPServer` is not a production HTTP server. What Pulse
  demonstrates is multiplexing over one connection without head-of-line
  blocking between streams, not "7x faster than HTTP".
- Small-request bytes: ~20% fewer (binary headers vs text headers).
- Large-payload bytes: repetitive JSON compresses extremely well, Pulse
  negotiates zlib in-protocol, HTTP baseline sends no gzip. Real APIs
  with gzip/brotli close most of that gap.

![Benchmark methodology and honest limits](docs/screenshots/benchmark.png)

## Honest limits

- Research toy / teaching example. Not a standard, not a proposal to
  replace HTTP/2 or HTTP/3 (which already do most of this, better,
  with TLS and a decade of hardening).
- **No TLS, no auth.** Session id is a cleartext bearer token.
- Localhost benchmarks, Python both sides, weak HTTP baseline server.
- Resume/dedupe cache is in-memory, bounded, lost on restart.
- No server push, no prioritisation, no header dictionary compression,
  per-frame zlib (no shared context).
- Single implementation; conformance tests are black-box against the
  spec but written by the same author.

## What it could become

- TLS + negotiation, then benchmarks including handshake costs.
- A second implementation (Go/Rust) passing the same conformance suite.
- Header dictionary compression, stream priorities, server push.
- Gateway mode: Pulse <-> HTTP/1.1 translation proxy for existing APIs.
- Fuzzing the frame parser, seeded by the conformance suite.

## Layout

- `pulse/` — frames, typed headers, asyncio client/server, CLI demo
- `SPEC.md` — RFC-style specification (not an IETF document)
- `tests/` — unit, integration, black-box conformance, benchmark smoke
- `bench/` — benchmark vs HTTP/1.1 + committed `results.json`
- `web/` — demo page (frames/streams visualisation + benchmark results)

Part of Crazy Concepts "Future Stack" — small production-style examples
of future infrastructure, built honestly and verified. MIT licence.
