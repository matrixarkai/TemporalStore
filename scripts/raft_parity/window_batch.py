"""Run against an isolated RF3 cluster. Every successful mutation must survive failover."""

import base64
import json
import sys
import time
from pathlib import Path

import live

rows = json.loads(
    (Path(__file__).resolve().parents[2] / "tools/window_failover.json").read_text()
)


def command(i, read=False):
    key, samples = rows[i]
    if read:
        return dict(
            kind="window_reduce_rank",
            key=key,
            spec=dict(
                window={"between": dict(start_ms=100, end_ms=101)},
                score={"ratio": dict(numerator="impressions", denominator="clicks")},
                top_k=10,
                filters=[],
                project=[],
            ),
        )
    points = [
        dict(timestamp_ms=t, value=list(base64.b64decode(v)))
        for t, v in zip([100, 99, 101], samples)
    ]
    return dict(
        kind="feature_append_with_policy",
        key=key,
        points=points,
        policy="merge_reduce",
        retry_token=None,
    )


def verify(root, children, addrs, leader, start):
    original = leader()
    follower = next(i for i in addrs if i != original)
    a = addrs[original]
    version = live.rpc(a, "/get_info/1")["info"]["load_version"]

    def submit(node, path, writes, expected, **fields):
        before = live.rpc(a, "/raft/status")["commit_index"]
        r = live.rpc(addrs[node], "/" + path, dict(shard_id=1, **fields))
        delta = live.rpc(a, "/raft/status")["commit_index"] - before
        print(node, path, r["status"]["code"], "commit delta", delta, flush=True)
        assert r["status"]["ok"] == expected and delta == writes, r
        if expected:
            if path == "batch_write":
                assert r["applied"] == writes and not r["errors"], r
            else:
                items = r.get("response", r).get("responses", [r.get("response")])
                assert len(items) == writes
                for item in items:
                    assert (
                        item["status"]["ok"]
                        and item["response"]["samples_written"] == 3
                    ), item

    submit(original, "batch_execute", 2, True, commands=[command(0), command(1)])
    submit(follower, "batch_execute", 0, False, commands=[command(6)])
    submit(original, "batch_write", 0, False, commands=[command(7), command(0, True)])
    submit(original, "batch_write", 2, True, commands=[command(2), command(3)])
    submit(
        original,
        "batch_execute_checked",
        0,
        False,
        commands=[command(8)],
        load_version=version + 1,
    )
    submit(
        original,
        "batch_execute_checked",
        1,
        True,
        commands=[command(4)],
        load_version=version,
    )
    submit(
        original, "execute_checked", 1, True, command=command(5), load_version=version
    )

    def check(stage):
        node = leader()
        addr = addrs[node]
        before = live.rpc(addr, "/raft/status")["commit_index"]
        batch = live.rpc(
            addr,
            "/batch_execute",
            dict(shard_id=1, commands=[command(i, True) for i in range(9)]),
        )
        assert batch["status"]["ok"] and len(batch["responses"]) == 9, batch
        for i, item in enumerate(batch["responses"]):
            direct = live.rpc(
                addr, "/raft/read", dict(node_id=node, command=command(i, True))
            )
            assert item == direct and item["status"]["ok"], (item, direct)
            rank = item["response"]["ranked"]
            if i >= 6:
                assert rank["samples"] == 0 and not rank["rows"], rank
                continue
            assert (
                rank["samples"] == 2
                and len(rank["rows"]) == 2
                and not rank.get("refused")
            ), rank
            for row, member, total in zip(
                rank["rows"], (i + 5001, i + 1), (2, 3 * (i + 2))
            ):
                assert row["lanes"] == [200, total] and row["member"] == {
                    "u64": member
                }, row
                assert row["score"] == 200 // total and row["last_ms"] == 101, row
        assert live.rpc(addr, "/raft/status")["commit_index"] == before
        print(
            stage,
            "leader",
            node,
            "confirmed six rankings and three rejected writes",
            flush=True,
        )

    check("initial")
    children[original].kill()
    children[original].wait()
    check("successor")
    for p in children.values():
        p.kill()
    for p in children.values():
        p.wait()
    for node in addrs:
        start(node)
    check("full restart")
    deadline = time.monotonic() + 15
    while True:
        statuses = {n: live.rpc(addr, "/raft/status") for n, addr in addrs.items()}
        target = max(s["commit_index"] for s in statuses.values())
        local = [
            next(x for x in s["nodes"] if x["node_id"] == n)
            for n, s in statuses.items()
        ]
        if all(x["applied_index"] == x["commit_index"] == target for x in local):
            break
        assert time.monotonic() < deadline, local
        time.sleep(0.1)
    print("PASS all three applied", target)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions are required")
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    live.cluster(verify)
