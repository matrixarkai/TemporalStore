"""Recover a replicated window tail without an application write.

Run with the generated protocol module on PYTHONPATH and a marker-capable
data server as the sole argument. Only temporary test directories are used.
"""
from functools import partial
import struct
import sys
import time
from pathlib import Path

import live
from audit_aggregate_wal import WalEnvelope, crc32c
from isolated_restart import assert_ranking
from window_batch import command
from window_lost_reply import submit


def wal_path(root, voter):
    folder = root / str(voter) / "raft/shard-1" / f"node-{voter}.segments"
    wal, = folder.glob("*.wal")
    assert wal.resolve().is_relative_to(root.resolve()) and not wal.is_symlink()
    return wal


def history(path):
    entries = {}
    with path.open("rb") as log:
        sequence = 0
        while header := log.read(8):
            size, checksum = struct.unpack("<II", header)
            assert 0 < size <= 64 << 20
            payload = log.read(size)
            assert len(payload) == size and crc32c(payload) == checksum
            frame = WalEnvelope.FromString(payload)
            sequence += 1
            assert frame.sequence == sequence
            record = frame.record
            for entry in record.entries:
                assert entries.setdefault(entry.index, entry) == entry
            yield log.tell(), record, entries


def simulate_cut(root, voter, last):
    # Restore only a complete frame prefix. Keep the original stopped WAL
    # outside the folder scanned at startup for independent inspection.
    wal = wal_path(root, voter)
    end = None
    for offset, record, entries in history(wal):
        if (max(entries, default=0) == last
                and record.hard_state.commit_index == last - 1
                and record.apply_snapshot_fence.applied_index == last - 1):
            end = offset
    assert end is not None, (voter, last)
    saved = root / f"original-{voter}.wal"
    wal.rename(saved)
    with saved.open("rb") as src, wal.open("xb") as dst:
        dst.write(src.read(end))
    assert wal.stat().st_size == end


def verify(root, children, addrs, leader, start, *, flags):
    def stop(i):
        children[i].kill()
        children[i].wait(timeout=10)

    def local(i):
        states = live.rpc(addrs[i], "/raft/status")["nodes"]
        return next(s for s in states if s["node_id"] == i)

    old = leader()
    peers = [i for i in addrs if i != old]
    count = 8
    for key in range(count):
        assert submit(addrs[old], key, False)["cells_created"] == 6
    last = count
    until = time.monotonic() + 10
    while not all(local(i)["applied_index"] == last for i in addrs):
        assert time.monotonic() < until
        time.sleep(.05)
    for i in addrs:
        stop(i)
    for i in peers:
        simulate_cut(root, i, last)

    # Both possible winners have the final entry but lack its commit update.
    flags["RAFT_ELECTION_MARKER"] = 1
    for i in peers:
        start(i)
    elected = leader()
    assert elected in peers
    start(old)
    deadline = time.monotonic() + 10
    for key in reversed(range(count)):
        while True:
            reply = live.rpc(addrs[elected], "/execute",
                             dict(shard_id=1, command=command(key, True)))
            if reply["status"]["ok"]:
                assert_ranking(reply, key)
                break
            assert "leader is not available" in str(reply["status"]), reply
            assert time.monotonic() < deadline, reply
            time.sleep(.05)
    while True:
        try:
            if all(local(i)["applied_index"] >= last + 1 for i in addrs):
                break
        except OSError:
            pass
        assert time.monotonic() < deadline
        time.sleep(.05)
    for i in addrs:
        stop(i)
    reference = None
    for i in addrs:
        final = None
        for frame in history(wal_path(root, i)):
            final = frame
        assert final is not None, i
        _, record, entries = final
        assert sorted(entries) == list(range(1, last + 2))
        assert record.hard_state.commit_index == last + 1
        assert record.apply_snapshot_fence.applied_index == last + 1
        marker = entries[last + 1]
        assert marker.term > entries[last].term
        assert marker.command.HasField("sdk_command") and not marker.command.sdk_command
        if reference is not None:
            assert entries == reference
        reference = entries
    print("verified", count, "rankings and matching election marker on three voters")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("requires assertions")
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    flags = {"RAFT_ELECTION_MARKER": 0}
    live.cluster(partial(verify, flags=flags), extra_flags=flags)
