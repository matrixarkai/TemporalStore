# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI

"""Exercise a real service proxy with a controlled metadata publication delay."""

import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

if not __debug__:
    raise RuntimeError("route verification requires assertions")
status = {"ok": True, "code": "ok", "message": ""}


def run(binary, write, batch):
    counts = {"old": 0, "new": 0, "lookup": 0}
    published = float("inf")

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def send_json(self, value):
            data = json.dumps(value).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path.split("?")[0] != "/shards/14":
                self.send_error(404)
                return
            counts["lookup"] += 1
            addr = new if time.monotonic() >= published else old
            self.send_json(
                {"status": status, "location": {"shard_id": 14, "server_addr": addr}}
            )

        def do_POST(self):
            nonlocal published
            json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if self.path not in ("/execute", "/batch_execute"):
                self.send_json({"status": status})
                return
            if self.server.old:
                counts["old"] += 1
                self.server.server_close()
                published = time.monotonic() + 0.12
                self.close_connection = True
                return
            counts["new"] += 1
            response = {
                "status": status,
                "response": {
                    "kind": "temporal_aggregate",
                    "value": 47,
                    "bucket_start_ms": 0,
                    "has_value": True,
                    "truncated": False,
                },
            }
            self.send_json(
                {"status": status, "responses": [response]} if batch else response
            )

    with ExitStack() as stack:

        def start(old=False):
            server = HTTPServer(("127.0.0.1", 0), Handler)
            server.old = old
            addr = "127.0.0.1:" + str(server.server_port)

            def serve():
                if old:
                    server.handle_request()
                else:
                    server.serve_forever(0.02)

            threading.Thread(target=serve, daemon=True).start()
            stack.callback(server.server_close)
            if not old:
                stack.callback(server.shutdown)
            return addr

        old, new, meta, peer = start(True), start(), start(), start()
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            proxy = "127.0.0.1:" + str(s.getsockname()[1])
        root = stack.enter_context(tempfile.TemporaryDirectory(dir=Path.cwd()))
        proc = subprocess.Popen(
            [binary],
            cwd=root,
            env=dict(
                os.environ,
                TS_PROXY_BIND_ADDR=proxy,
                TS_PROXY_IO_TIMEOUT_MS="900",
                TS_META_ADDR=meta,
                TS_META_HTTP_ENDPOINTS=meta + "," + peer,
                TS_PROXY_NAMESPACE="rebalance",
            ),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        stack.callback(proc.wait)
        stack.callback(proc.kill)
        for _ in range(200):
            assert proc.poll() is None
            try:
                with socket.create_connection(
                    ("127.0.0.1", int(proxy.split(":")[1])), 0.1
                ):
                    break
            except OSError:
                time.sleep(0.025)
        cmd = {
            "kind": "temporal_aggregate_" + ("incr" if write else "query"),
            "key": "probe",
            "metric": "events",
            "dimensions": [],
            "bucket_width_ms": 100,
            "op": "sum",
        }
        cmd.update(
            {"value": 47, "timestamp_ms": 1}
            if write
            else {"start_ms": 0, "end_ms": 100}
        )
        payload = dict(
            shard_id=14, **({"commands": [cmd]} if batch else {"command": cmd})
        )
        target = "/batch_execute" if batch else "/execute"
        req = urllib.request.Request(
            "http://" + proxy + target,
            data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=5) as result:
            response = json.load(result)
        print(
            json.dumps(
                {"write": write, "batch": batch, "counts": counts, "reply": response}
            ),
            flush=True,
        )
        assert counts["old"] == 1
        if write:
            return (
                counts["new"] == 0
                and response["status"]["code"] == "write_outcome_unknown"
            )
        if not response["status"]["ok"]:
            return False
        item = response["responses"][0] if batch else response
        return (
            item["status"]["ok"]
            and counts["new"] == 1
            and item["response"]["value"] == 47
        )


if __name__ == "__main__":
    results = [
        run(Path(sys.argv[1]).resolve(strict=True), w, b)
        for w in [False, True]
        for b in [False, True]
    ]
    assert all(results), results
