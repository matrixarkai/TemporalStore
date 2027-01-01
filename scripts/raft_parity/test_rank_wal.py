"""Run with generated temporalstore.v1 protobufs on PYTHONPATH."""
import unittest

from temporalstore.v1.temporalstore_pb2 import WalLogEntry, FEATURE_WRITE_POLICY_MERGE_REDUCE
from audit_rank_wal import Command, value, verify


class RankAudit(unittest.TestCase):
    def setUp(self):
        self.cmd = Command()
        req = self.cmd.feature_append_with_policy
        req.key = "cells\x1ft0005:shown\x1fu0001000000000000\x1fh0003\x1fh0002"
        req.policy = FEATURE_WRITE_POLICY_MERGE_REDUCE
        for ts, multiplier in [(100, 2), (99, 50), (101, 1)]:
            req.points.add(timestamp_ms=ts, value=value(1 << 48, multiplier))

    def entry(self):
        result = WalLogEntry()
        result.command.sdk_command = self.cmd.SerializeToString()
        return result

    def test_retry_token_matches_identity_and_mode(self):
        req = self.cmd.feature_append_with_policy
        with self.assertRaises(AssertionError):
            verify([self.entry()], 1, 0, 1, 1, True)
        req.retry_token = 1 << 48
        self.assertEqual(verify([self.entry()], 1, 0, 1, 1, True), 0)
        with self.assertRaises(AssertionError):
            verify([self.entry()], 1, 0, 1, 1)
        req.retry_token += 1
        with self.assertRaises(AssertionError):
            verify([self.entry()], 1, 0, 1, 1, True)

    def test_membership_and_sequence(self):
        entry = self.entry()
        marker = WalLogEntry()
        marker.command.sdk_command = b""
        self.assertEqual(verify([marker, entry], 1, 0, 1, 1), 1)
        for case in [[], [entry, entry], [marker], [WalLogEntry(), entry]]:
            with self.assertRaises(AssertionError):
                verify(case, 1, 0, 1, 1)
        with self.assertRaises(AssertionError):
            verify([entry], 2, 0, 1, 1)

    def test_point_integrity(self):
        point = self.cmd.feature_append_with_policy.points[0]
        point.timestamp_ms += 1
        with self.assertRaises(AssertionError):
            verify([self.entry()], 1, 0, 1, 1)
        point.timestamp_ms -= 1
        point.value = value(1 << 48, 3)
        with self.assertRaises(AssertionError):
            verify([self.entry()], 1, 0, 1, 1)


if __name__ == "__main__":
    unittest.main()
