# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
"""Streamed column frames retain the buffered builder's protobuf semantics."""
import unittest
from unittest import mock
from datetime import timedelta
from types import SimpleNamespace

from google.protobuf.message import DecodeError
from google.protobuf.timestamp_pb2 import Timestamp
from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
from feast.protos.feast.types.Value_pb2 import Value

from feast_temporalstore_command.client import _BinaryProjectionRows
from feast_temporalstore_command.projected_response import (
    _COLUMN_WIRE_BYTES, _StreamedValues, populate_projected_response,
)


class StreamedColumnTest(unittest.TestCase):
    def setUp(self):
        self.table = SimpleNamespace(name="stats", current_version_number=7, projection=SimpleNamespace(
            name="stats", name_alias="shown", name_to_use=lambda: "shown@7"))
        self.stamp = Timestamp(seconds=1720000000, nanos=123456789).SerializeToString() + b"\xa0\x06\x01"

    def compare(self, rows, indexes, count, names, positions=None):
        positions = list(range(len(names) + 1)) if positions is None else positions
        for full_names in (False, True):
            for versions in (False, True):
                expected, actual = GetOnlineFeaturesResponse(), GetOnlineFeaturesResponse()
                expected.metadata.feature_names.val.append("kept")
                expected.results.add().values.add().int64_val = 99
                actual.CopyFrom(expected)
                populate_projected_response(_BinaryProjectionRows(rows), positions, names, indexes,
                    expected, full_names, self.table, count, versions)
                populate_projected_response(iter(rows), positions, names, indexes,
                    actual, full_names, self.table, count, versions, stream_columns=True)
                self.assertEqual(actual.SerializeToString(deterministic=True),
                                 expected.SerializeToString(deterministic=True))

    def test_ordered_rows_across_frame_and_batch_boundaries(self):
        for count in (0, 1, 78, 79, 80, 100, 511, 513):
            rows = [[Value(bytes_val=(i * 20 + j).to_bytes(8, "little") * 6).SerializeToString()
                     for j in range(20)] + [self.stamp] for i in range(count)]
            self.compare(rows, [[i] for i in range(count)], count, [f"f{j}" for j in range(20)])

    def test_scattered_repeated_negative_and_empty_destinations(self):
        value = Value(int64_val=-3).SerializeToString()
        zero = Value(bool_val=False).SerializeToString()
        rows = [[value, zero, None, self.stamp], [None, b"", b"", b""],
                [zero, None, value, self.stamp], [b"", b"", b"", self.stamp],
                [None, value, None, self.stamp], [None, None, None, b""]]
        for indexes in ([[0], [1], [2], [3], [], []], [[2], [0], [3], [1], [0], [3]],
                        [[0, 1], [1], [1, 2], [], [3], [0]], [[-1], [0], [1], [-2], [], [2]]):
            self.compare(rows, indexes, 4, ["a", "b", "c"])

    def test_missing_prefix_and_unfilled_tail_stay_empty(self):
        value = Value(bytes_val=b"present").SerializeToString()
        self.compare([[None, b""], [value, self.stamp], [None, b""]],
                     [[0], [1], [2]], 5, ["f"])
        gap = _COLUMN_WIRE_BYTES + 1
        rows = [[value, self.stamp], [None, b""], [value, self.stamp], [b"", self.stamp]]
        self.compare(rows, [[0], [1], [gap], [0]], gap * 2, ["f"])
        self.compare([[None, b""]], [[0]], gap, ["f"])

    def test_reordered_shared_projection_and_duplicate_feature_names(self):
        rows = [[Value(int64_val=i * 10 + j).SerializeToString() for j in range(3)] + [self.stamp]
                for i in range(100)]
        for names, positions in ((["a", "b", "c"], [2, 0, 1, 3]),
                                 (["a", "b", "a"], [1, 0, 1, 3])):
            self.compare(rows, [[i] for i in range(100)], 100, names, positions)

    def test_large_and_empty_values_between_small_frames(self):
        payloads = [b"", b"short", b"x" * 126, b"y" * 400, b"last"]
        rows = [[Value(bytes_val=payloads[i % len(payloads)]).SerializeToString(), self.stamp]
                for i in range(400)]
        self.compare(rows, [[i] for i in range(400)], 400, ["f"])

    def test_late_duplicate_clears_a_previously_buffered_value(self):
        rows = [[Value(int64_val=i).SerializeToString(), self.stamp] for i in range(100)]
        rows += [[b"", self.stamp], [None, b""]]
        self.compare(rows, [[i] for i in range(100)] + [[99], [0]], 100, ["f"])

    def test_unknown_fields_are_preserved_in_values(self):
        value = Value(int64_val=0).SerializeToString() + b"\xa0\x06\x01"
        rows = [[value, self.stamp] for _ in range(200)]
        self.compare(rows, [[i] for i in range(200)], 200, ["f"])

    def test_scalar_and_list_oneofs_keep_their_encoded_values(self):
        values = [Value(int64_val=-3), Value(bytes_val=b"\x00payload"), Value(string_val=""),
                  Value(bool_val=False), Value(double_val=float("nan")),
                  Value(int64_list_val={"val": [1, -2, 0]})]
        rows = [[value.SerializeToString() for value in values] + [self.stamp] for _ in range(100)]
        self.compare(rows, [[i] for i in range(100)], 100, [f"f{i}" for i in range(len(values))])

    def test_ttl_statuses_keep_missing_and_present_rows_separate(self):
        self.table.ttl = timedelta(seconds=10)
        value = Value(int64_val=1).SerializeToString()
        rows = [[value, self.stamp], [None, b""], [value, self.stamp]]
        with mock.patch("feast_temporalstore_command.projected_response.time", return_value=1720000100):
            self.compare(rows, [[0], [1], [2]], 3, ["f"])

    def test_malformed_late_frame_rolls_back_the_whole_response(self):
        value = Value(bytes_val=b"x" * 48).SerializeToString()
        for payload in (b"\xff", b"\x0a\x08bad"):
            response = GetOnlineFeaturesResponse()
            response.results.add().values.add().int64_val = 99
            saved = response.SerializeToString(deterministic=True)
            rows = [[value, self.stamp] for _ in range(100)] + [[payload, self.stamp]]
            with self.assertRaises(DecodeError):
                populate_projected_response(iter(rows), [0, 1], ["f"], [[i] for i in range(101)],
                    response, False, self.table, 101, stream_columns=True)
            self.assertEqual(response.SerializeToString(deterministic=True), saved)

    def test_source_failure_after_flushing_rolls_back(self):
        def rows():
            for _ in range(100):
                yield [Value(bytes_val=b"x" * 48).SerializeToString(), self.stamp]
            raise RuntimeError("source stopped")
        response = GetOnlineFeaturesResponse()
        response.metadata.feature_names.val.append("kept")
        saved = response.SerializeToString(deterministic=True)
        with self.assertRaisesRegex(RuntimeError, "source stopped"):
            populate_projected_response(rows(), [0, 1], ["f"], [[i] for i in range(101)],
                response, False, self.table, 101, stream_columns=True)
        self.assertEqual(response.SerializeToString(deterministic=True), saved)

    def test_frame_buffer_is_bounded_and_indexing_keeps_prior_values(self):
        vector = GetOnlineFeaturesResponse.FeatureVector()
        column = _StreamedValues(vector, 10000)
        value = Value(bytes_val=b"x" * 48).SerializeToString()
        for index in range(10000):
            column.write(index, value)
            self.assertLess(len(column.wire), _COLUMN_WIRE_BYTES)
        column.write(9999, b"")
        column.finish()
        self.assertTrue(column.indexed)
        self.assertEqual(len(vector.values), 10000)
        self.assertEqual(vector.values[0].bytes_val, b"x" * 48)
        self.assertIsNone(vector.values[-1].WhichOneof("val"))


if __name__ == "__main__":
    unittest.main()
