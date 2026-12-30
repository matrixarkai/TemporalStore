"""Audit rotation without allowing a second base to hide lost or rewritten input."""
import gzip
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
import unittest

from audit_aggregate_wal import WalEnvelope, crc32c, read_segments


def base(sequence, terms):
    frame = WalEnvelope(sequence=sequence)
    record = frame.record
    record.membership.shard_id = 1
    for index, term in enumerate(terms, 1):
        record.entries.add(shard_id=1, index=index, term=term)
    record.hard_state.commit_index = len(terms)
    record.apply_snapshot_fence.applied_index = len(terms)
    data = frame.SerializeToString()
    return struct.pack("<II", len(data), crc32c(data)) + data


class Rotation(unittest.TestCase):
    def test_rotation_preserves_entries_and_sequence(self):
        with TemporaryDirectory() as tmp:
            first = Path(tmp) / "1.wal"
            second = Path(tmp) / "2.wal.gz"
            first.write_bytes(base(1, [1, 1]))
            second.write_bytes(gzip.compress(base(2, [1, 1, 2])))
            entries, count = read_segments([first, second], 1, 3)
            self.assertEqual((len(entries), count), (3, 2))
            for bad in [b"", base(3, [1, 1, 2]), base(2, [1]), base(2, [1, 2, 2]),
                        base(2, [1, 1, 2])[:-1]]:
                second.write_bytes(gzip.compress(bad))
                with self.assertRaises(AssertionError):
                    read_segments([first, second], 1, None)


if __name__ == "__main__":
    unittest.main()
