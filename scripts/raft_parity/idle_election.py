"""Verify that the elected voter resolves a prior-term tail without a client write.

Run with the path to a marker-capable datanode and set PYTHONPATH to the
generated temporalstore.v1 protobuf package root. Only the disposable
cluster's stopped follower has its WAL cut at a verified frame boundary."""

import struct
import sys
import time
from pathlib import Path

from audit_aggregate_wal import Command, WalEnvelope, crc32c

import live

if not __debug__:
    raise RuntimeError("requires assertions")


def run(root, children, addrs, leader, start):
    node = leader()
    addr = addrs[node]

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
        assert reply["response"]["has_value"] and not reply["response"]["truncated"]
        return reply["response"]["value"]

    others = [i for i in addrs if i != node]
    follower, missing = others
    children[missing].kill()
    children[missing].wait()
    for i in range(192):
        assert command() == i + 1
    children[node].kill()
    children[node].wait()
    children[follower].kill()
    children[follower].wait()
    # Simulate a crash after replica append and before the next commit heartbeat.
    folder = root / str(follower) / "raft/shard-1" / f"node-{follower}.segments"
    [wal] = folder.glob("*.wal")
    assert wal.resolve().is_relative_to(root.resolve()) and not wal.is_symlink()
    with wal.open("r+b") as f:
        cut = None
        while h := f.read(8):
            n, c = struct.unpack("<II", h)
            raw = f.read(n)
            assert len(raw) == n and crc32c(raw) == c
            r = WalEnvelope.FromString(raw).record
            if (
                r.entries
                and r.entries[-1].index == 192
                and r.hard_state.commit_index == 191
            ):
                cut = f.tell()
        assert cut
        print("simulate crash at complete frame", cut, "of", f.tell(), flush=True)
        f.truncate(cut)
    voters = [follower, node]
    print("staggered restart", voters, flush=True)
    # Give the replica with a durable but unresolved tail the shorter election timer.
    # Both voters use the same marker-aware binary, including on the final restart.
    flags.update(RAFT_ELECTION_MARKER=1, RAFT_ELECTION_TICK_MS=150)
    start(follower)
    flags["RAFT_ELECTION_TICK_MS"] = 1500
    start(node)
    started = time.monotonic()
    errors = 0

    def report():
        for i in voters:
            state = live.rpc(addrs[i], "/raft/status")
            local = next(r for r in state["nodes"] if r["node_id"] == i)
            print(
                i,
                state["leader_id"],
                state["has_majority"],
                local["role"],
                local["commit_index"],
                local["applied_index"],
                flush=True,
            )

    while True:
        elected = leader()
        assert elected == follower, elected
        addr = addrs[elected]
        try:
            assert command(True) == 192
            break
        except AssertionError as e:
            if "leader is not available" not in str(e):
                raise
            if not errors:
                report()
            errors += 1
            if time.monotonic() - started > 6:
                report()
                print("read outage", errors, time.monotonic() - started, flush=True)
                raise
            time.sleep(0.1)
    report()
    print("read verified", time.monotonic() - started, "errors", errors, flush=True)
    deadline = time.monotonic() + 5
    for i in voters:
        while True:
            state = live.rpc(addrs[i], "/raft/status")
            local = next(row for row in state["nodes"] if row["node_id"] == i)
            if local["commit_index"] == local["applied_index"] == 193:
                break
            assert time.monotonic() < deadline, local
            time.sleep(0.05)
    for i in voters:
        children[i].kill()
        children[i].wait()
    expected = None
    for i in voters:
        entries = {}
        for wal in sorted(
            (root / str(i) / "raft/shard-1" / f"node-{i}.segments").glob("*.wal")
        ):
            with wal.open("rb") as f:
                while h := f.read(8):
                    n, c = struct.unpack("<II", h)
                    raw = f.read(n)
                    assert len(raw) == n and crc32c(raw) == c
                    r = WalEnvelope.FromString(raw).record
                    for e in r.entries:
                        assert entries.setdefault(e.index, e) == e
        assert sorted(entries) == list(range(1, 194))
        assert r.hard_state.commit_index == r.apply_snapshot_fence.applied_index == 193
        for j in range(1, 193):
            cmd = Command.FromString(entries[j].command.sdk_command)
            assert (
                cmd.HasField("temporal_aggregate_incr")
                and cmd.temporal_aggregate_incr.value == 1
            )
        marker = entries[193]
        assert marker.term > entries[192].term
        assert (
            marker.command.HasField("sdk_command") and marker.command.sdk_command == b""
        )
        if expected is not None:
            assert entries == expected
        expected = entries
        print(
            "verified voter",
            i,
            "192 increments, marker term",
            marker.term,
            "commit/apply 193",
            flush=True,
        )
    # Restart the quorum once more from the marker-bearing WAL.
    flags.update(RAFT_ELECTION_MARKER=0, RAFT_ELECTION_TICK_MS=300)
    for i in voters:
        start(i)
    addr = addrs[leader()]
    assert command(True) == 192
    print("verified restart of marker-bearing quorum", flush=True)
    assert errors == 0


flags = {}
if __name__ == "__main__":
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    live.cluster(run, n=3, extra_flags=flags)
