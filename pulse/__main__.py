"""Pulse demo CLI.

    python -m pulse serve [--host H] [--port P]
    python -m pulse get <path> [--host H] [--port P]
                               [--method M] [--body TEXT]

``serve`` runs a small JSON API: ``GET /hello``, ``POST /echo``,
``GET /items/<id>``, ``GET /`` (route list).  ``get`` makes one request
and prints the response body (pretty-printed when it is JSON).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from typing import Any, Optional, Sequence

from .client import PulseClient
from .server import PulseServer, Request, Response, json_response

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8765


async def demo_handler(request: Request) -> Response:
    path = request.path
    method = request.method.upper()
    if path == "/" and method == "GET":
        return json_response(
            {
                "service": "pulse",
                "routes": ["GET /hello", "POST /echo", "GET /items/<id>"],
            }
        )
    if path == "/hello" and method == "GET":
        return json_response({"hello": "world"})
    if path == "/echo" and method == "POST":
        try:
            parsed = json.loads(request.body.decode("utf-8")) if request.body else None
        except (ValueError, UnicodeDecodeError):
            parsed = request.body.decode("utf-8", "replace")
        return json_response({"echo": parsed})
    if path.startswith("/items/") and method == "GET":
        raw_id = path[len("/items/") :]
        if raw_id and "/" not in raw_id:
            item_id: Any = int(raw_id) if raw_id.isdigit() else raw_id
            return json_response({"id": item_id, "name": "Item %s" % raw_id})
    return json_response(
        {"error": "not found", "method": method, "path": path}, status=404
    )


async def _serve(host: str, port: int) -> None:
    server = PulseServer(demo_handler)
    await server.start(host, port)
    print(
        "pulse demo server listening on %s:%s" % (host, server.port),
        flush=True,
    )
    try:
        await asyncio.Event().wait()
    finally:
        await server.close()


async def _get(
    host: str, port: int, path: str, method: str, body: Optional[str]
) -> int:
    client = PulseClient()
    await client.connect(host, port)
    try:
        payload = body.encode("utf-8") if body is not None else b""
        headers = {}
        if payload:
            headers["content-type"] = "application/json"
            headers["content-length"] = len(payload)
        response = await client.request(
            method, path, headers=headers, body=payload
        )
    finally:
        await client.close()
    text = response.body.decode("utf-8", "replace")
    try:
        print(json.dumps(json.loads(text), indent=2))
    except ValueError:
        if text:
            print(text)
    return 0 if response.status < 400 else 1


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="pulse", description="Pulse Protocol demo")
    subparsers = parser.add_subparsers(dest="command", required=True)

    serve_parser = subparsers.add_parser("serve", help="run the demo JSON API server")
    serve_parser.add_argument("--host", default=DEFAULT_HOST)
    serve_parser.add_argument("--port", type=int, default=DEFAULT_PORT)

    get_parser = subparsers.add_parser("get", help="make one request and print it")
    get_parser.add_argument("path", help="request path, e.g. /hello")
    get_parser.add_argument("--host", default=DEFAULT_HOST)
    get_parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    get_parser.add_argument("--method", default="GET")
    get_parser.add_argument("--body", default=None, help="request body text")

    args = parser.parse_args(argv)
    try:
        if args.command == "serve":
            asyncio.run(_serve(args.host, args.port))
            return 0
        return asyncio.run(
            _get(args.host, args.port, args.path, args.method, args.body)
        )
    except KeyboardInterrupt:
        return 130
    except ConnectionError as exc:
        print("pulse: %s" % exc, file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
