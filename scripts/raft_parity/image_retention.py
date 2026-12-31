"""Exercise snapshot WAL-open failure in a disposable one- and three-voter groups."""

import hashlib
import sys
import time
from pathlib import Path

import live

if not __debug__:
    raise RuntimeError("requires assertions")


def run(root, children, addrs, leader, start):
    node = leader()
    addr = addrs[node]
    folder = root / str(node) / "raft/shard-1" / f"node-{node}.segments"

    def command(query=False):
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
            else {"timestamp_ms": 10, "value": 1}
        )
        reply = live.rpc(addr, "/execute", {"shard_id": 1, "command": data})
        assert reply["status"]["ok"], reply
        return reply["response"]["value"]

    def trigger():
        until = time.monotonic() + 15
        while True:
            result = live.rpc(addr, "/raft/control/trigger_snapshot", {"node_id": node})
            if not result["status"]["ok"] or result["report"]["triggered"]:
                return result
            assert (
                result["report"]["reason"] == "held_for_a_follower_still_catching_up"
                and time.monotonic() < until
            ), result
            time.sleep(0.05)

    for i in range(32):
        assert command() == i + 1
    first = trigger()
    assert first["status"]["ok"] and first["report"]["triggered"], first
    [old] = folder.glob("image-*.bin")
    digest = hashlib.sha256(old.read_bytes()).hexdigest()
    for i in range(32, 128):
        assert command() == i + 1
    assert command(True) == 128
    next_id = max(int(f.stem) for f in folder.glob("*.wal")) + 1
    blocker = folder / f"{next_id:020}.wal"
    blocker.mkdir()
    try:
        reply = trigger()
        print("trigger", reply["status"], flush=True)
        assert (
            not reply["status"]["ok"]
            and "directory" in reply["status"]["message"].lower()
        ), reply
        assert any(f != old for f in folder.glob("image-*.bin"))
    finally:
        children[node].kill()
        children[node].wait()
        blocker.rmdir()
    preserved = old.exists() and hashlib.sha256(old.read_bytes()).hexdigest() == digest
    print("previous image preserved", preserved, flush=True)
    if len(addrs) == 1:
        start(node)
        until = time.monotonic() + 25
        while children[node].poll() is None and time.monotonic() < until:
            try:
                result = command(True)
                print("restored sum", result, flush=True)
                assert result == 128 and preserved
                break
            except OSError:
                time.sleep(0.1)
        else:
            raise AssertionError(("restart failed", children[node].poll(), preserved))
        # New successes must preserve one predecessor without leaking every image.
        for base in [128, 160, 192]:
            for i in range(base, base + 32):
                assert command() == i + 1
            report = trigger()
            assert report["status"]["ok"] and report["report"]["triggered"], report
        images = sorted(int(p.stem.split("-")[1]) for p in folder.glob("image-*.bin"))
        assert images == [192, 224], images
        assert command(True) == 224
        print("PASS recovered all increments and retained images", images, flush=True)

        return
    replacement = leader()
    assert replacement != node
    addr = addrs[replacement]
    assert command(True) == 128
    for i in range(128, 160):
        assert command() == i + 1
    print(
        "failed node",
        node,
        "replacement",
        replacement,
        "verified 128 and extended to 160",
        flush=True,
    )
    start(node)
    until = time.monotonic() + 25
    while children[node].poll() is None and time.monotonic() < until:
        try:
            state = live.rpc(addrs[node], "/raft/status")
            local = next(row for row in state["nodes"] if row["node_id"] == node)
            if local["applied_index"] >= 160:
                break
        except OSError:
            pass
        time.sleep(0.1)
    else:
        raise AssertionError(("failed rejoin", children[node].poll(), preserved))
    assert preserved
    # Force the recovered replica to participate in every new majority.
    other = next(i for i in addrs if i not in (node, replacement))
    children[other].kill()
    children[other].wait()
    addr = addrs[leader()]
    assert command(True) == 160
    for i in range(160, 192):
        assert command() == i + 1
    for p in children.values():
        p.kill()
    for p in children.values():
        p.wait()
    # The recovering quorum must serve the idle tail without another client write.
    # Every voter runs the same marker-capable binary.
    flags["RAFT_ELECTION_MARKER"] = 1
    for i in (node, replacement):
        start(i)
    addr = addrs[leader()]
    assert command(True) == 192
    print(
        "PASS recovered voter required for quorum and verified 192 after restart",
        flush=True,
    )


if __name__ == "__main__":
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    for count in (1, 3):
        flags = {
            "RAFT_ENABLE_LOCAL_ADMIN": 1,
            "RAFT_MAX_APPLIED_LOG_BYTES": 1,
            "RAFT_SNAPSHOT_CHECK_INTERVAL_MS": 0,
        }
        live.cluster(run, n=count, extra_flags=flags)
