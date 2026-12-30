"""Discard real write replies at a loopback relay, kill the leader and retry by token."""

import http.client
import json
import socket
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import live
from window_batch import command


def submit(addr, i, batch):
    cmd = dict(command(i), retry_token=(i + 1) * 991)
    if batch:
        r = live.rpc(addr, "/batch_execute", dict(shard_id=1, commands=[cmd]))
        assert r["status"]["ok"] and len(r["responses"]) == 1, r
        r = r["responses"][0]
    else:
        r = live.rpc(addr, "/execute", dict(shard_id=1, command=cmd))
    assert r["status"]["ok"], r
    return r["response"]


def verify(root, children, addrs, leader, start):
    old = leader()
    acknowledged = {}
    errors = []
    lock = threading.Lock()

    class DropReply(BaseHTTPRequestHandler):
        def do_POST(self):
            try:
                self.connection.settimeout(10)
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                cmd = body["commands"][0] if "commands" in body else body["command"]
                result = live.rpc(addrs[old], self.path, body)
                assert result["status"]["ok"], result
                if "commands" in body:
                    result = result["responses"][0]
                    assert result["status"]["ok"], result
                receipt = result["response"]
                assert receipt.get("replayed", False) is False
                with lock:
                    acknowledged[cmd["key"]] = receipt
            except Exception as err:
                with lock:
                    errors.append(repr(err))
            finally:
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_RDWR)

    class Relay(ThreadingHTTPServer):
        request_queue_size = 32
        daemon_threads = False

    with Relay(("127.0.0.1", 0), DropReply) as relay:
        t = threading.Thread(target=relay.serve_forever, kwargs={"poll_interval": 0.05})
        t.start()

        def send(i):
            try:
                submit("127.0.0.1:" + str(relay.server_port), i, i % 2 == 0)
            except http.client.RemoteDisconnected:
                return
            raise AssertionError("the client unexpectedly received a reply")

        try:
            with ThreadPoolExecutor(8) as pool:
                list(pool.map(send, range(24)))
            children[old].kill()
            children[old].wait()
        finally:
            relay.shutdown()
            t.join()
    assert not errors and len(acknowledged) == 24, (errors, len(acknowledged))
    (root / "lost-replies.json").write_text(json.dumps(acknowledged))
    print(
        "24 successful backend replies dropped before delivery, killed leader",
        old,
        flush=True,
    )
    new = leader()
    assert new != old

    def verify_key(node, i):
        result = live.rpc(
            addrs[node], "/raft/read", dict(node_id=node, command=command(i, True))
        )
        assert result["status"]["ok"], result
        rank = result["response"]["ranked"]
        assert (
            rank["samples"] == 2 and len(rank["rows"]) == 2 and not rank.get("refused")
        ), rank
        for row, mid, total in zip(rank["rows"], (i + 5001, i + 1), (2, 3 * (i + 2))):
            assert row["member"] == {"u64": mid} and row["lanes"] == [200, total], row
            assert row["last_ms"] == 101 and row["score"] == 200 // total, row

    def retry(node):
        for i in range(24):
            original = acknowledged[command(i)["key"]]
            assert (
                original["samples_written"] == 3
                and original["cells_created"] == 6
                and original["cells_merged"] == 0
            )
            receipt = submit(addrs[node], i, i % 2 == 1)
            assert receipt == dict(original, replayed=True), (i, receipt)
            verify_key(node, i)
        print(
            "24 receipts replayed exactly, 24 rankings unchanged on", node, flush=True
        )

    retry(new)
    for p in children.values():
        p.kill()
    for p in children.values():
        p.wait()
    for node in addrs:
        start(node)
    new = leader()
    retry(new)
    deadline = time.monotonic() + 30
    while True:
        statuses = {n: live.rpc(addr, "/raft/status") for n, addr in addrs.items()}
        floor = max(s["commit_index"] for s in statuses.values())
        local = [
            next(x for x in s["nodes"] if x["node_id"] == n)
            for n, s in statuses.items()
        ]
        if all(x["applied_index"] == x["commit_index"] == floor for x in local):
            break
        assert time.monotonic() < deadline, local
        time.sleep(0.05)
    for n in addrs:
        for i in range(24):
            verify_key(n, i)
    print(
        "PASS lost replies, failover, restart and replica checks RF",
        len(addrs),
        "index",
        floor,
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions required")
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    live.cluster(verify, int(sys.argv[2]))
