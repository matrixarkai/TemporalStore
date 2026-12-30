"""Audit a live window_raft_scale run. Only read keys acknowledged in a captured prefix."""

import argparse
import concurrent.futures
import hashlib
import json
import struct
import urllib.request
from pathlib import Path


def rpc(port, body=None):
    path = "/raft/status" if body is None else "/raft/read"
    payload = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        "http://127.0.0.1:%d%s" % (port, path),
        payload,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=5) as f:
        return json.load(f)


def audit(path, shards, workers, base, offset):
    ledgers, chosen = [], {}
    for shard in range(shards):
        chosen[shard + 1] = []
        for worker in range(workers):
            f = path / f"ack-{shard}-{worker}.le64"
            data = f.read_bytes()
            n = len(data) // 8
            assert n and len(data) % 8 == 0, f
            prefix = ((shard + 1) << 48) | (worker << 32)
            for seq, (identity,) in enumerate(struct.iter_unpack("<Q", data)):
                if identity != prefix | (offset + seq):
                    raise ValueError((f, seq, identity))
            ledgers.append(
                dict(file=f.name, count=n, sha256=hashlib.sha256(data).hexdigest())
            )
            chosen[shard + 1].extend(
                prefix | (offset + i) for i in sorted({0, n // 2, n - 1})
            )

    def inspect(pair):
        shard, node = pair
        port = base + 10 * shard + node
        state = rpc(port)
        local = next(x for x in state["nodes"] if x["node_id"] == node)
        assert state["has_majority"] and local["alive"], (shard, node)
        for identity in chosen[shard]:
            key = f"cells\x1ft0005:shown\x1fu{identity:016x}\x1fh0003\x1fh0002"
            spec = dict(
                window={"between": dict(start_ms=100, end_ms=101)},
                score={"ratio": dict(numerator="impressions", denominator="clicks")},
                top_k=10,
                filters=[],
                project=[],
            )
            r = rpc(
                port,
                dict(
                    node_id=node,
                    command=dict(kind="window_reduce_rank", key=key, spec=spec),
                ),
            )
            assert r["status"]["ok"], (shard, node, identity, r)
            rank = r["response"]["ranked"]
            assert (
                rank["samples"] == 2
                and not rank.get("refused")
                and len(rank["rows"]) == 1
            ), (shard, node, identity, rank)
            row = rank["rows"][0]
            clicks = 3 * min(40, 1 + identity % 97)
            assert (
                row["lanes"] == [200, clicks]
                and row["member"] == dict(u64=identity)
                and row["last_ms"] == 101
                and row["score"] == 200 // clicks
            ), (shard, node, identity, row)
        return dict(
            shard=shard,
            node=node,
            role=local["role"],
            term=local["current_term"],
            commit=local["commit_index"],
            applied=local["applied_index"],
            reads=len(chosen[shard]),
        )

    with concurrent.futures.ThreadPoolExecutor(6) as pool:
        results = list(pool.map(inspect, [(s, n) for s in chosen for n in (1, 2, 3)]))
    return dict(
        checked_ids=sum(f["count"] for f in ledgers),
        ledger_prefixes=ledgers,
        replicas=results,
        sample_ids=chosen,
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--shards", type=int, default=2)
    parser.add_argument("--workers", type=int, default=20)
    parser.add_argument("--base-port", type=int, default=32100)
    parser.add_argument("--key-offset", type=int, default=0)
    args = parser.parse_args()
    print(
        json.dumps(
            audit(
                args.root, args.shards, args.workers, args.base_port, args.key_offset
            ),
            indent=2,
        )
    )
