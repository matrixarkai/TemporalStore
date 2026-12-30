"""Compare single and batch primary reads on all three deployed replicas."""

import sys
import time
from pathlib import Path

import live
from window_batch import command
from window_lost_reply import submit


def verify(root, children, addrs, leader, start):
    primary = leader()
    assert submit(addrs[primary], 0, False)["cells_created"] == 6
    expected = None
    for n in [primary] + sorted(set(addrs) - {primary}):
        addr = addrs[n]
        for route, args in (
            ("/execute", dict(command=command(0, True))),
            ("/batch_execute", dict(commands=[command(0, True)])),
        ):
            begin = time.monotonic()
            response = live.rpc(addr, route, dict(shard_id=1, **args))
            if route == "/batch_execute" and response["status"]["ok"]:
                response, = response["responses"]
            print(n, route, round(1000 * (time.monotonic() - begin), 2),
                  response["status"]["code"], flush=True)
            if n != primary:
                assert response["status"]["code"] == "raft_not_leader", response
                continue
            assert response["status"]["ok"], response
            rank = response["response"]["ranked"]
            assert rank["samples"] == 2 and len(rank["rows"]) == 2, rank
            if expected is None:
                expected = rank
            assert rank == expected
        deadline = time.monotonic() + 5
        while True:
            local = live.rpc(addr, "/raft/read", dict(node_id=n, command=command(0, True)))
            if local["status"]["ok"] and local["response"]["ranked"] == expected:
                break
            assert time.monotonic() < deadline, local
            time.sleep(.02)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("requires assertions")
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    live.cluster(verify)
    print("PASS primary routing and replica convergence")
