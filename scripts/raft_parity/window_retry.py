"""Concurrent cross-endpoint retries, elections and restart on actual local Raft processes."""

import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import live
from window_batch import command


def verify(root, children, addrs, leader, start):
    def write(node, i, token, batch):
        c = dict(command(i), retry_token=token)
        if batch:
            reply = live.rpc(
                addrs[node], "/batch_execute", dict(shard_id=1, commands=[c])
            )
            assert reply["status"]["ok"], reply
            reply = reply["responses"][0]
        else:
            reply = live.rpc(addrs[node], "/execute", dict(shard_id=1, command=c))
        assert reply["status"]["ok"], reply
        return reply["response"]

    def check(node, i, count=1):
        r = live.rpc(
            addrs[node], "/raft/read", dict(node_id=node, command=command(i, True))
        )
        assert r["status"]["ok"], r
        rank = r["response"]["ranked"]
        assert (
            rank["samples"] == 2 and len(rank["rows"]) == 2 and not rank.get("refused")
        ), rank
        for row, mid, total in zip(rank["rows"], (i + 5001, i + 1), (2, 3 * (i + 2))):
            assert row["member"] == {"u64": mid} and row["last_ms"] == 101, row
            assert (
                row["lanes"] == [200 * count, total * count]
                and row["score"] == 200 // total
            ), row

    def replay(node, i, token, batch, first):
        receipt = write(node, i, token, batch)
        assert receipt == dict(first, replayed=True), (node, i, token, receipt, first)

    n = leader()
    tokens = [0, 2**64 - 1, 7, 7] * 6
    originals = []
    with ThreadPoolExecutor(8) as pool:
        for i, token in enumerate(tokens):
            results = list(pool.map(lambda j: write(n, i, token, j % 2 == 1), range(8)))
            fresh = [r for r in results if not r.get("replayed")]
            assert len(fresh) == 1, (i, results)
            first = fresh[0]
            assert (
                first["samples_written"],
                first["cells_created"],
                first["cells_merged"],
            ) == (3, 6, 0), first
            assert results.count(dict(first, replayed=True)) == 7, results
            originals.append(first)
            check(n, i)
    print("24 keys, 192 submissions, 24 originals and 168 replays", flush=True)
    for k in range(1, 16):
        r = write(n, 0, k, k % 2 == 0)
        assert not r.get("replayed") and r["cells_merged"] == 6, r
    replay(n, 0, 0, True, originals[0])
    check(n, 0, 16)
    print("oldest retained token replayed at capacity 16", flush=True)

    for step in range(len(addrs) // 2):
        children[n].kill()
        children[n].wait()
        n = leader()
        for i, token in enumerate(tokens):
            replay(n, i, token, i % 2 == 0, originals[i])
            check(n, i, 16 if i == 0 else 1)
        print(
            "leader loss",
            step + 1,
            "successor",
            n,
            "all receipts and ranks verified",
            flush=True,
        )

    for child in children.values():
        child.kill()
    for child in children.values():
        child.wait()
    for node in addrs:
        start(node)
    n = leader()
    for i, token in enumerate(tokens):
        replay(n, i, token, i % 2 == 1, originals[i])
        check(n, i, 16 if i == 0 else 1)
    print("full restart verified", flush=True)
    for token in [16, 0]:
        r = write(n, 0, token, True)
        assert not r.get("replayed") and r["cells_merged"] == 6, r
    check(n, 0, 18)
    deadline = time.monotonic() + 30
    while True:
        states = {i: live.rpc(a, "/raft/status") for i, a in addrs.items()}
        idx = max(s["commit_index"] for s in states.values())
        local = [
            next(x for x in s["nodes"] if x["node_id"] == i) for i, s in states.items()
        ]
        if all(x["commit_index"] == x["applied_index"] == idx for x in local):
            break
        assert time.monotonic() < deadline, local
        time.sleep(0.1)
    for node in addrs:
        for i in range(len(tokens)):
            check(node, i, 18 if i == 0 else 1)
    print("PASS RF", len(addrs), "eviction, restart and all replica reads, index", idx)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions required")
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    live.cluster(verify, int(sys.argv[2]))
