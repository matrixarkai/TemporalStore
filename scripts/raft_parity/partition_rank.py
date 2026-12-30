"""RF3 window rankings across a live two-way cut with real loopback data nodes."""
import json
from pathlib import Path
import select
import socket
import socketserver
import sys
import threading
import time

import live
from isolated_restart import assert_ranking
from window_batch import command
from window_lost_reply import submit


class Link(socketserver.BaseRequestHandler):
    def blocked(self):
        if not self.server.cut.is_set():
            return False
        if self.server.silent:
            self.server.healed.wait(timeout=15)
        return True

    def handle(self):
        if self.blocked():
            return
        try:
            with socket.create_connection(("127.0.0.1", self.server.port), timeout=1) as peer:
                streams = {self.request: peer, peer: self.request}
                while not self.blocked():
                    for source in select.select(list(streams), [], [], .01)[0]:
                        data = source.recv(65536)
                        if not data or self.blocked():
                            return
                        streams[source].sendall(data)
        except OSError:
            return


class PeerLinks:
    def __init__(self):
        self.links = {}

    def peers(self, source, addrs):
        result = []
        for dest, addr in addrs.items():
            if source != dest:
                link = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Link)
                link.daemon_threads = True
                link.cut = threading.Event()
                link.healed = threading.Event()
                link.silent = "--silent" in sys.argv
                link.port = int(addr.split(":")[1])
                self.links[source, dest] = link
                threading.Thread(target=link.serve_forever, args=(.02,), daemon=True).start()
                addr = "127.0.0.1:" + str(link.server_address[1])
            result.append(f"{dest}={addr}")
        return ",".join(result)

    def close(self):
        for link in self.links.values():
            link.cut.set()
            link.healed.set()
            link.shutdown()
            link.server_close()


def run(root, children, addrs, leader, start):
    old = leader()
    assert submit(addrs[old], 0, False)["cells_created"] == 6
    survivors = sorted(set(addrs) - {old})

    def status(n):
        return live.rpc(addrs[n], "/raft/status")

    def read(n, route, key=1):
        data = dict(command=command(key, True))
        if route == "/raft/read":
            data["node_id"] = n
        elif route == "/batch_execute":
            data = dict(shard_id=1, commands=[command(key, True)])
        else:
            data["shard_id"] = 1
        r = live.rpc(addrs[n], route, data)
        if route == "/batch_execute" and r["status"]["ok"]:
            r, = r["responses"]
        return r

    deadline = time.monotonic()+10
    while any(status(n)["commit_index"] < 1 for n in survivors):
        assert time.monotonic() < deadline
        time.sleep(.01)
    routes = ["/execute", "/batch_execute", "/raft/read"]
    for route in routes:
        assert_ranking(read(old, route, 0), 0)
    refusals = []
    begin = time.monotonic()
    for pair, link in links.links.items():
        if old in pair:
            link.cut.set()
    while True:
        states = [status(n) for n in survivors]
        new = states[0]["leader_id"]
        if new in survivors and all(s["leader_id"] == new for s in states):
            try:
                ack = submit(addrs[new], 1, False)
                assert ack["cells_created"] == 6, ack
                break
            except AssertionError as exc:
                if "not enough live replicas" not in str(exc):
                    raise
                refusals.append(time.monotonic()-begin)
        assert time.monotonic()-begin < 12, states
        time.sleep(.01)
    elapsed = time.monotonic()-begin
    replies = {route: read(old, route) for route in routes}
    (root/"isolated.json").write_text(json.dumps(replies))
    state = status(old)
    (root/"isolated-state.json").write_text(json.dumps(state))
    print(json.dumps(dict(old=old, new=new, ack_s=elapsed, retry_s=refusals, isolated_leader=state["leader_id"],
                          codes={r: v["status"]["code"] for r,v in replies.items()})), flush=True)
    for route in routes:
        for key in (0, 1):
            assert_ranking(read(new, route, key), key)
    healing = time.monotonic()
    for link in links.links.values():
        link.cut.clear()
        link.healed.set()
    recovered = leader()
    for node in addrs:
        limit = time.monotonic()+10
        while True:
            r = read(node, "/raft/read")
            if r["status"]["ok"]:
                assert_ranking(r, 1)
                assert_ranking(read(node, "/raft/read", 0), 0)
                break
            assert time.monotonic()<limit, r
            time.sleep(.02)
    for route in routes:
        for key in (0, 1):
            assert_ranking(read(recovered, route, key), key)
    print("healed", recovered, "seconds", time.monotonic()-healing, flush=True)
    for reply in replies.values():
        assert not reply["status"]["ok"], reply
        assert reply["status"]["code"] in ("raft_error", "raft_not_leader"), reply
        if reply["status"]["code"] == "raft_error":
            assert reply["status"]["message"] == "leader is not available", reply
    assert elapsed <= 1, ("successor acknowledgement exceeded one second", elapsed)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("requires assertions")
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    links = PeerLinks()
    try:
        live.cluster(run, peer_map=links.peers, extra_flags=dict(
            RAFT_ELECTION_TICK_MS=int(sys.argv[2]), RAFT_HEARTBEAT_INTERVAL_MS=int(sys.argv[3])))
    finally:
        links.close()
