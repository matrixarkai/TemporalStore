# SPDX-License-Identifier: Apache-2.0
"""Loopback-only demo. Replay a bounded list of operations in a fresh shard."""
import json
import re
from dataclasses import asdict
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from temporalstore import Runtime, Service


def replay(payload):
    if not isinstance(payload, dict):
        raise ValueError("Expected a JSON object")
    name, tenants, calls = (payload[k] for k in ("name", "tenants", "calls"))
    if not re.fullmatch(r"[a-z][a-z0-9-]{0,29}", name):
        raise ValueError("Invalid service")
    if not isinstance(tenants, list) or not 1 <= len(tenants) <= 100:
        raise ValueError("Expected 1–100 tenants")
    if any(not re.fullmatch(r"[a-z][a-z0-9-]{0,29}", t) for t in tenants):
        raise ValueError("Invalid tenant")
    if not isinstance(calls, list) or not 1 <= len(calls) <= 100:
        raise ValueError("Expected 1–100 calls")
    for c in calls:
        if not isinstance(c, dict) or c["tenant"] not in tenants:
            raise ValueError("Unknown tenant")
        if c["op"] not in ("reserve", "increment", "put") or type(c["emit"]) is not bool:
            raise ValueError("Invalid operation")
        if type(c["amount"]) is not int or not 1 <= c["amount"] <= 1_000_000:
            raise ValueError("Invalid amount")
        if not re.fullmatch(r"/[a-z][a-z0-9-]{0,29}", c["path"]):
            raise ValueError("Invalid route")
        for field in ("key", "id"):
            if not isinstance(c[field], str) or not c[field].strip() or len(c[field]) > 128:
                raise ValueError("Invalid key or request ID")

    app = Service(name)
    initial = 10 if calls[0]["op"] == "reserve" else 0
    # Each plan is registered only for the duration of its synchronous call.
    with Runtime(app, tenants, initial=initial) as runtime:
        for call in calls:
            def handle(ctx, key, request_id, plan=call):
                ctx.authorize_tenant()
                with ctx.atomic(key=key, dedup=request_id) as tx:
                    getattr(tx, plan["op"])(plan["amount"])
                    if plan["emit"]:
                        tx.emit("updated")
                    return tx.receipt()

            app.routes[call["path"]] = handle
            events = len(runtime.outbox)
            result = runtime.call(call["path"], call["tenant"], call["key"], call["id"])
        return dict(asdict(result), emitted=len(runtime.outbox) > events)


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(10)

    def reply(self, body, content_type="application/json", status=200):
        self.send_response(status)
        self.send_header("Content-Type", content_type + "; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path not in ("/", "/index.html", "/cells.html"):
            return self.send_error(404)
        page = "cells.html" if self.path == "/cells.html" else "index.html"
        source = (Path(__file__).parent / "studio" / page).read_bytes()
        self.reply(source.replace(b"const live=false", b"const live=true"), "text/html")

    def do_POST(self):
        host = f"127.0.0.1:{self.server.server_port}"
        if (self.path != "/replay" or self.headers.get("Host") != host
                or self.headers.get("Origin") != "http://" + host
                or self.headers.get("Content-Type") != "application/json"):
            return self.send_error(403)
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 131072:
                raise ValueError("Invalid request size")
            result = replay(json.loads(self.rfile.read(size)))
        except (ValueError, TypeError, KeyError, RecursionError):
            return self.reply(b'{"error":"Invalid request plan"}', status=400)
        except (OSError, RuntimeError):
            return self.reply(b'{"error":"Check the local Rust binary and server logs"}', status=503)
        self.reply(json.dumps(result).encode())


if __name__ == "__main__":
    with HTTPServer(("127.0.0.1", 8787), Handler) as server:
        print("Open http://127.0.0.1:8787", flush=True)
        server.serve_forever()
