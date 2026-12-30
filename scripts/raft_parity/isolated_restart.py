"""A former leader restarting without quorum must not return stale rankings."""
import json
import sys
import time
from pathlib import Path

import live
from window_batch import command
from window_lost_reply import submit


def verify(root, children, addrs, leader, start):
    def stop(n):
        children[n].kill()
        children[n].wait(timeout=10)

    def read(n, i, route):
        if route == "/batch_execute":
            result = live.rpc(addrs[n], route, dict(shard_id=1, commands=[command(i, True)]))
            if result["status"]["ok"]:
                result, = result["responses"]
            return result
        data = dict(command=command(i, True))
        if route == "/raft/read":
            data["node_id"] = n
        else:
            data["shard_id"] = 1
        return live.rpc(addrs[n], route, data)

    def assert_ranking(reply, i):
        assert reply["status"]["ok"], reply
        rank = reply["response"]["ranked"]
        assert rank["samples"] == 2 and len(rank["rows"]) == 2 and not rank["refused"], rank
        for row, member, clicks in zip(rank["rows"], [5001+i, 1+i], [2, 3*(i+2)]):
            assert row["member"] == {"u64": member}, rank
            assert row["lanes"] == [200, clicks] and row["score"] == 200 // clicks, rank
            assert row["last_ms"] == 101, rank

    old = leader()
    assert submit(addrs[old], 0, False)["cells_created"] == 6
    routes = ["/raft/read", "/execute", "/batch_execute"]
    for route in routes:
        assert_ranking(read(old, 0, route), 0)
    stop(old)
    new = leader()
    assert new != old
    # Preserve an election-time refusal and use the same idempotency token
    # on retries. The isolation phase requires a confirmed successor write.
    deadline = time.monotonic() + 30
    while True:
        try:
            reply = submit(addrs[new], 1, False)
        except AssertionError as error:
            if "not enough live replicas" not in str(error) or time.monotonic() >= deadline:
                raise
            print("successor refusal", error, flush=True)
            time.sleep(.25)
            new = leader()
            continue
        assert reply["cells_created"] == 6, reply
        break
    for route in routes:
        assert_ranking(read(new, 1, route), 1)
    print("acknowledged on successor", new, "old leader", old, flush=True)
    for n in addrs:
        if n != old:
            stop(n)
    start(old)
    deadline = time.monotonic()+30
    while True:
        try:
            state = live.rpc(addrs[old], "/raft/status")
            break
        except OSError:
            assert time.monotonic() < deadline and children[old].poll() is None
            time.sleep(.01)
    print("isolated status", json.dumps(state), flush=True)
    stale = []
    for route in routes:
        result = read(old, 1, route)
        print("isolated", route, json.dumps(result)[:450], flush=True)
        if result["status"]["ok"]:
            stale.append(route)
    # Restore the two up-to-date replicas and prove the acknowledged data survived.
    stop(old)
    for n in addrs:
        if n != old:
            start(n)
    recovered = leader()
    for route in routes:
        for i in (0, 1):
            reply = read(recovered, i, route)
            print("recovered", recovered, route, i, reply["status"],
                  reply.get("response", {}).get("ranked", {}).get("samples"), flush=True)
            assert_ranking(reply, i)
    print("healthy quorum verified both keys", flush=True)
    assert not stale, stale


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("requires assertions")
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    # All three peers are launched from the same marker-capable binary.
    live.cluster(verify, extra_flags={"RAFT_ELECTION_MARKER": 1})
