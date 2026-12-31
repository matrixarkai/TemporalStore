"""Exercise short active segment in a disposable three-voter group."""

import sys
import time
from pathlib import Path

import live

if not __debug__:
    raise RuntimeError("requires assertions")
live.binary = Path(sys.argv[1]).resolve(strict=True)


def run(root, children, addrs, leader, start):
    node = leader()
    addr = addrs[node]

    def command(query=False, amount=1):
        data = {
            "kind": "temporal_aggregate_" + ("query" if query else "incr"),
            "key": "image-probe",
            "metric": "events",
            "op": "sum",
            "dimensions": [],
            "bucket_width_ms": 100,
        }
        data.update(
            {"start_ms": 0, "end_ms": 100}
            if query
            else {"timestamp_ms": 10, "value": amount}
        )
        reply = live.rpc(addr, "/execute", {"shard_id": 1, "command": data})
        assert reply["status"]["ok"], reply
        return reply["response"]["value"]

    for i in range(32):
        assert command() == i + 1
    assert command(True) == 32
    deadline = time.monotonic() + 10
    while True:
        positions = []
        for i in addrs:
            st = live.rpc(addrs[i], "/raft/status")
            row = next(n for n in st["nodes"] if n["node_id"] == i)
            positions.append((row["commit_index"], row["applied_index"]))
        if positions == [(32, 32)] * 3:
            break
        assert time.monotonic() < deadline, positions
        time.sleep(0.05)
    other, _ = [i for i in addrs if i != node]
    affected = [node, other]
    print(
        "verified positions",
        positions,
        "shortening active segment on",
        affected,
        flush=True,
    )
    moved = {}
    for i in affected:
        [active] = (root / str(i) / "raft/shard-1" / f"node-{i}.segments").glob("*.wal")
        assert active.resolve().is_relative_to(root.resolve())
        held = root / f"original-{i}"
        active.rename(held)
        assert held.stat().st_size > 1
        active.write_bytes(held.read_bytes()[:-1])
        print("shortened", i, held.stat().st_size, active.stat().st_size, flush=True)
        moved[i] = (active, held)
    try:
        value = command()
        print("acknowledged", value, flush=True)
        ack = True
    except AssertionError as err:
        print("rejected", str(err)[:240], flush=True)
        ack = False
    for p in children.values():
        p.kill()
    for p in children.values():
        p.wait()
    changed = []
    for i, (active, held) in moved.items():
        if active.read_bytes() != held.read_bytes()[:-1]:
            changed.append(i)
            print("changed", i, active.stat().st_size, flush=True)
    for i in affected:
        start(i)
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        time.sleep(0.1)
    exits = {i: children[i].poll() for i in affected}
    print("restart exits", exits, flush=True)
    if not any(x is not None for x in exits.values()):
        addr = addrs[leader()]
        for i in affected:
            state = live.rpc(addrs[i], "/raft/status")
            local = next(x for x in state["nodes"] if x["node_id"] == i)
            print(
                "restart",
                i,
                {
                    k: local.get(k)
                    for k in ("commit_index", "applied_index", "last_log_index", "role")
                },
                flush=True,
            )
        observed = command(amount=0)
        print("zero increment", observed, "read", command(True), flush=True)
        assert observed == (33 if ack else 32), (
            "acknowledged increment lost after restart"
        )
    assert not any(x is not None for x in exits.values()) and not changed and not ack
    addr = addrs[leader()]
    assert command(True) == 32
    print("PASS quorum recovered 32")


live.cluster(run, n=3, extra_flags={"RAFT_SNAPSHOT_CHECK_INTERVAL_MS": 0})
