"""Profile commit advances in stopped scale captures, independently of readback.

Generate temporalstore.v1.temporalstore_pb2 with protoc from the repository proto.
Frame counts are not physical flush counts. This report does not verify CRCs.
"""
from collections import Counter
import json
from pathlib import Path
import struct
import sys

from temporalstore.v1.temporalstore_pb2 import WalEnvelope


def inspect(path):
    previous = sequence = 0
    batches = Counter()
    unchanged = 0
    with path.open("rb") as stream:
        while header := stream.read(8):
            size, _crc = struct.unpack("<II", header)
            data = stream.read(size)
            if len(data) != size:
                raise ValueError("short WAL frame")
            msg = WalEnvelope.FromString(data)
            if msg.sequence != sequence + 1:
                raise ValueError((path, sequence, msg.sequence))
            sequence = msg.sequence
            index = msg.record.hard_state.commit_index
            if index < previous:
                raise ValueError((path, previous, index))
            if index > previous:
                batches[index-previous] += 1
            else:
                unchanged += 1
            previous = index
    return dict(file=str(path), frames=sequence, static_commit=unchanged, committed=previous,
                mean_batch=previous / sum(batches.values()), histogram=dict(sorted(batches.items())))


if __name__ == "__main__":
    for directory in sys.argv[1:]:
        for path in sorted(Path(directory).glob("shard-*/node-*-wal/shard-*/node-*.segments/*.wal")):
            print(json.dumps(inspect(path)), flush=True)
