# Pulse Protocol

What if HTTP were designed today, for APIs? Pulse is a small
production-style example of a binary wire protocol: framed messages,
multiplexed streams over one connection, resumable sessions, built-in
compression negotiation, and typed headers — implemented in Python
stdlib (asyncio), specified RFC-style in [SPEC.md](SPEC.md), with
conformance tests and an honest benchmark against HTTP/1.1 + JSON.

> Research toy. Not a standards proposal, not wire-compatible with
> anything, no TLS. Localhost benchmarks only. See honest limits below.

*(Full README lands with the integration PR: design summary, benchmark
results, screenshots, quickstart.)*

Part of Crazy Concepts "Future Stack" — small production-style examples
of future infrastructure, built honestly and verified.
