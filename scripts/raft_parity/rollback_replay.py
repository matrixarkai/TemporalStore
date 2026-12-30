"""Replay stopped RF3 aggregate_identity WALs with only child wall clocks shifted."""
import os
from pathlib import Path
import sys
import time

import live


def verify(root, children, addresses, leader, start):
    leader()
    failures = []
    for node, addr in addresses.items():
        values = []
        for metric in ["m", "other", "late:field", "control"]:
            command = dict(kind="temporal_aggregate_query", key="expiry:child" if metric == "control" else "expiry",
                           metric="m" if metric == "control" else metric, dimensions=[], op="sum",
                           bucket_width_ms=100, start_ms=0, end_ms=200)
            r = live.rpc(addr, "/raft/read", dict(node_id=node, command=command))
            assert r["status"]["ok"], r
            values.append(r["response"]["value"] if r["response"]["has_value"] else None)
        print(node, values, flush=True)
        if values != [1, None, None, 8]:
            failures.append(node)
    assert not failures, failures


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions required")
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    seed = Path(sys.argv[2]).resolve(strict=True)
    os.environ["LD_PRELOAD"] = str(Path(sys.argv[3]).resolve(strict=True))
    os.environ["TEST_WALL_DELTA_MS"] = str(int(sys.argv[4]) - time.time_ns() // 1000000)
    live.cluster(verify, seed_wal=seed)
