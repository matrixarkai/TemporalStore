"""Verify RF3 rank inputs, receipts and all stopped voter logs. See audit_aggregate_wal."""
import json
from pathlib import Path
import struct
import sys

from temporalstore.v1.temporalstore_pb2 import FEATURE_WRITE_POLICY_MERGE_REDUCE
from audit_aggregate_wal import Command, read_segments, crc32c
from rank_wire import HEADER, field, uint


def value(key, multiplier):
    clicks = min(40, 1 + key % 97) * multiplier
    cell = (b"\x08" + uint(key) + field(3, uint(key % 7))
            + field(4, uint(200) + uint(2 * clicks)))
    return HEADER + field(2, b"\x10\x01" + field(1, cell))


def verify(entries, shard, offset, workers, count):
    progress = [0] * workers
    markers = 0
    for entry in entries:
        assert entry.command.HasField("sdk_command")
        if not entry.command.sdk_command:
            markers += 1
            continue
        cmd = Command.FromString(entry.command.sdk_command)
        req = cmd.feature_append_with_policy
        key = int(req.key.split("\x1f")[2][1:], 16)
        worker = (key >> 32) & 65535
        assert key >> 48 == shard and worker < workers
        assert key & 0xffffffff == offset + progress[worker]
        progress[worker] += 1
        assert req.key == f"cells\x1ft0005:shown\x1fu{key:016x}\x1fh0003\x1fh0002"
        assert req.policy == FEATURE_WRITE_POLICY_MERGE_REDUCE and len(req.points) == 3
        for point, (time, scale) in zip(req.points, [(100, 2), (99, 50), (101, 1)]):
            assert point.timestamp_ms == time and point.value == value(key, scale), (key, time)
    assert progress == [count] * workers
    return markers


def audit(root, segment):
    config = json.loads((root / "config.json").read_text())["arguments"]
    count = config["per_worker"]
    shards = config.get("shards", 2)
    assert shards > 0
    workers = config.get("workers", 20)
    offset = config["offset"] + segment * count
    directory = root / f"segment-{segment:03d}" / "window-raft"
    frames = markers = 0
    for shard in range(1, shards + 1):
        for worker in range(workers):
            data = (directory / f"ack-{shard-1}-{worker}.le64").read_bytes()
            assert len(data) == count * 8
            for i, (key,) in enumerate(struct.iter_unpack("<Q", data)):
                assert key == (shard << 48 | worker << 32 | (offset + i))
        canonical = None
        for node in (1, 2, 3):
            wal = directory / f"shard-{shard}" / f"node-{node}-wal"
            paths = sorted(wal.glob(f"shard-{shard}/node-{node}.segments/*.wal*"))
            entries, n = read_segments(paths, shard, None)
            frames += n
            if canonical is None:
                markers += verify(entries, shard, offset, workers, count)
                canonical = entries
            else:
                assert canonical == entries, paths
    return dict(segment=segment, frames=frames, markers=markers, logical_writes=shards*workers*count)


if __name__ == "__main__":
    if not __debug__ or crc32c(b"123456789") != 0xe3069283:
        raise RuntimeError("requires assertions")
    root = Path(sys.argv[1])
    lines = (root / "results.jsonl").read_text().splitlines()
    assert lines
    for number, line in enumerate(lines):
        assert json.loads(line)["segment"] == number
        print(json.dumps(audit(root, number)), flush=True)
