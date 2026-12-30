"""Kill the elected leader after sending writes, before all clients receive replies."""
import http.client
import json
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import live
from window_batch import command
from window_lost_reply import submit


def verify(root, children, addrs, leader, start):
    old = leader()
    known = {0: submit(addrs[old], 0, True)}
    first_reply = threading.Event()
    barrier = threading.Barrier(24, timeout=10)
    headers = {"Content-Type": "application/json", "Authorization": "Bearer " + live.token,
               "X-TS-Raft-Token": live.token}

    def send(i):
        conn = http.client.HTTPConnection(addrs[old], timeout=10)
        try:
            cmd = dict(command(i), retry_token=(i + 1) * 991)
            fields = dict(commands=[cmd]) if i % 2 == 0 else dict(command=cmd)
            conn.request("POST", "/batch_execute" if i % 2 == 0 else "/execute",
                         json.dumps(dict(shard_id=1, **fields)), headers)
            barrier.wait()
            try:
                response = conn.getresponse()
                raw = response.read()
            except (ConnectionResetError, http.client.RemoteDisconnected, http.client.IncompleteRead):
                return None
            assert response.status == 200, (response.status, raw)
            r = json.loads(raw)
            assert r['status']['ok'], r
            if i % 2 == 0:
                r = r['responses'][0]
                assert r['status']['ok'], r
            first_reply.set()
            return r['response']
        finally:
            conn.close()

    with ThreadPoolExecutor(23) as pool:
        jobs = {i: pool.submit(send, i) for i in range(1, 24)}
        barrier.wait()
        if "--after-first" in sys.argv:
            assert first_reply.wait(10), "no successful reply before cutoff"
        children[old].kill()
        children[old].wait()
        for i, job in jobs.items():
            result = job.result()
            if result is not None:
                known[i] = result
    assert len(known) < 24, "no uncertain responses"
    print("confirmed", len(known), "uncertain", 24 - len(known), flush=True)
    (root / "confirmed.json").write_text(json.dumps(known))
    new = leader()
    assert new != old
    receipts = {}
    for i in range(24):
        r = submit(addrs[new], i, i % 2 == 1)
        if i in known:
            assert r == dict(known[i], replayed=True), (i, known[i], r)
        assert (r["samples_written"], r["cells_created"], r["cells_merged"]) == (3, 6, 0), r
        receipts[i] = r
    replayed = sum(bool(r.get("replayed")) for i, r in receipts.items() if i not in known)
    print("uncertain replayed", replayed, "newly applied", 24 - len(known) - replayed, flush=True)

    def check(node, i):
        r = live.rpc(addrs[node], "/raft/read", dict(node_id=node, command=command(i, True)))
        assert r['status']['ok'], r
        rank = r['response']['ranked']
        assert rank['samples'] == 2 and len(rank['rows']) == 2 and not rank.get('refused'), rank
        for row, mid, total in zip(rank['rows'], (i + 5001, i + 1), (2, 3 * (i + 2))):
            assert row['member'] == {'u64': mid} and row['lanes'] == [200, total], row
            assert row['last_ms'] == 101 and row['score'] == 200 // total, row

    for i in receipts:
        check(new, i)
    for p in children.values():
        p.kill()
    for p in children.values():
        p.wait()
    for n in addrs:
        start(n)
    new = leader()
    for i, r in receipts.items():
        assert submit(addrs[new], i, i % 2 == 0) == dict(r, replayed=True), i
    deadline = time.monotonic() + 30
    while True:
        states = {n: live.rpc(a, "/raft/status") for n, a in addrs.items()}
        idx = max(s['commit_index'] for s in states.values())
        local = [next(x for x in s['nodes'] if x['node_id'] == n) for n, s in states.items()]
        if all(x['applied_index'] == x['commit_index'] == idx for x in local):
            break
        assert time.monotonic() < deadline, local
        time.sleep(.05)
    for n in addrs:
        for i in receipts:
            check(n, i)
    print("PASS RF", len(addrs), "leader kill, retries, restart, all ranks, index", idx)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions required")
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    live.cluster(verify, int(sys.argv[2]))
