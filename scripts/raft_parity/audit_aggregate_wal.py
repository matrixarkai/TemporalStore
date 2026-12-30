"""Audit stopped, uncompacted RF3 aggregate WALs against the exact fixture inputs.

Set PYTHONPATH to the protoc output directory for temporalstore.v1.temporalstore_pb2.
Only completed segments listed in results.jsonl are inspected. No recovery writes.
"""
import gzip
import hashlib
import json
from pathlib import Path
import struct
import sys

from temporalstore.v1.temporalstore_pb2 import Command, WalEnvelope


def crc_entry(x):
    for _ in range(8):
        x = (x >> 1) ^ (0x82F63B78 if x & 1 else 0)
    return x


TABLE = [crc_entry(i) for i in range(256)]


def crc32c(data):
    x = 0xFFFFFFFF
    for b in data:
        x = TABLE[(x ^ b) & 255] ^ (x >> 8)
    return x ^ 0xFFFFFFFF


def read_log(path, shard, size):
    return read_segments([path], shard, size)


def read_segments(paths, shard, size):
    # Audit the entire retained history. Rotation starts with a full base,
    # and must preserve every earlier entry and the frame sequence.
    entries = []
    sequence = committed = applied = 0
    assert paths
    for path in paths:
        previous = sequence
        with gzip.open(path, "rb") if path.suffix == ".gz" else path.open("rb") as stream:
            while header := stream.read(8):
                length, crc = struct.unpack("<II", header)
                assert 0 < length <= 64 * 1024 * 1024, length
                data = stream.read(length)
                assert len(data) == length and crc32c(data) == crc, (path, sequence)
                frame = WalEnvelope.FromString(data)
                if sequence == previous:
                    assert not frame.HasField("delta"), (path, "missing base")
                sequence += 1
                record = frame.record
                assert sequence == frame.sequence and record.membership.shard_id == shard
                start = frame.delta.from_index if frame.HasField("delta") else 0
                assert start <= len(entries), (path, start, len(entries))
                for i, entry in enumerate(record.entries, start):
                    assert entry.index == i + 1 and entry.shard_id == shard
                    if i < len(entries):
                        assert entries[i] == entry, (path, i, "rewritten entry")
                    else:
                        entries.append(entry)
                assert start + len(record.entries) == len(entries), (path, sequence, "short prefix")
                assert committed <= record.hard_state.commit_index <= len(entries)
                committed = record.hard_state.commit_index
                assert applied <= record.apply_snapshot_fence.applied_index <= committed
                applied = record.apply_snapshot_fence.applied_index
        assert sequence > previous, (path, "empty WAL segment")
    assert committed == applied == len(entries) and (size is None or len(entries) == size), (path, committed, applied, len(entries))
    return entries, sequence


def check_inputs(entries, shard, rows, offset, per_worker, workers=20):
    seen = set()
    for entry in entries:
        cmd = Command.FromString(entry.command.sdk_command)
        assert cmd.HasField("temporal_aggregate_incr")
        req = cmd.temporal_aggregate_incr
        assert req.key.startswith("agg-") and req.metric == "events"
        assert [(d.name, d.value) for d in req.dimensions] == [("tenant", str(shard - 1))]
        base = int(req.key[4:]) * 4
        assert base >> 48 == shard
        worker = (base >> 32) & 65535
        index = (base & 0xffffffff) - offset
        assert worker < workers and 0 <= index < per_worker and index % 4 == 0
        case = rows[((shard - 1) * workers + worker) * (per_worker // 4) + index // 4]
        assert len(case) in (13, 27)
        width, *times = case[13:18] if len(case)==27 else [100, 200, 100, 199, 300]
        assert req.bucket_width_ms == width and len(set(times)) == 4
        step = times.index(req.timestamp_ms)
        assert base + step not in seen and (step == 0 or base + step - 1 in seen)
        seen.add(base + step)
        assert (req.op, req.value) == (case[0] + 1, case[1 + 2 * step]), (entry.index, req, case)
    assert len(seen) == per_worker * workers


def audit(root, segment):
    config = json.loads((root / "config.json").read_text())["arguments"]
    pins = json.loads((root / "fixtures.json").read_text())
    directory = root / f"segment-{segment:03d}"
    source = (directory / "oracle.tsv").read_bytes()
    assert hashlib.sha256(source).hexdigest() == pins[f"oracle-{segment:03d}.tsv"]
    rows = [list(map(int, line.split())) for line in source.splitlines()]
    n = config["per_worker"]
    shards = config.get("shards", 2)
    assert shards > 0
    workers = config.get("workers", 20)
    assert rows and len(rows) % 4096 == 0 and n % 4 == 0 and shards * workers * n <= 4 * len(rows)
    offset = config["offset"] + n * segment
    frames = 0
    for shard in range(1, shards + 1):
        canonical = None
        for node in (1, 2, 3):
            wal = directory / "window-raft" / f"shard-{shard}" / f"node-{node}-wal"
            path, = wal.glob(f"shard-{shard}/node-{node}.segments/*.wal*")
            entries, count = read_log(path, shard, n * workers)
            frames += count
            if canonical is None:
                check_inputs(entries, shard, rows, offset, n, workers)
                canonical = entries
            else:
                assert entries == canonical, (path, "replica divergence")
    return dict(segment=segment, frames=frames, replicas=3*shards, logical_writes=shards*workers*n)


if __name__ == "__main__":
    if not __debug__ or crc32c(b"123456789") != 0xe3069283:
        raise RuntimeError("assertions and working CRC32C required")
    root = Path(sys.argv[1])
    start = int(sys.argv[2]) if len(sys.argv) > 2 else 0
    for number, raw in enumerate((root / "results.jsonl").read_text().splitlines()):
        assert json.loads(raw)["segment"] == number
        if number >= start:
            print(json.dumps(audit(root, number)), flush=True)
