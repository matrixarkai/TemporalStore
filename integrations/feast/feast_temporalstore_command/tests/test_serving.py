# SPDX-License-Identifier: Apache-2.0
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from importlib.metadata import version
from unittest.mock import patch

from google.protobuf.timestamp_pb2 import Timestamp

try:
    from feast import feature_server, feature_server_utils
    from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
    from starlette.responses import JSONResponse
except ImportError:
    feature_server = None

from feast_temporalstore_command import serving
from feast_temporalstore_command.serving import cached_feast_timestamps


@unittest.skipUnless(
    feature_server is not None and hasattr(feature_server, "convert_response_to_dict")
    and hasattr(feature_server_utils, "_timestamp_to_str"),
    "Feast HTTP converter is unavailable",
)
class ServingTimestampTest(unittest.TestCase):
    def test_isoformat_preserves_stock_precision_and_calendar_boundaries(self):
        if version("feast") != "0.67.0":
            self.skipTest("The fast formatter is selected for Feast 0.67.0")
        stock = feature_server_utils._timestamp_to_str
        for seconds in (-62_135_596_800, -30_610_224_000, -1, 0, 1, 253_402_300_799):
            for nanos in (0, 1, 1_000, 1_000_000, 123_456_789, 999_999_999):
                with self.subTest(seconds=seconds, nanos=nanos):
                    stamp = Timestamp(seconds=seconds, nanos=nanos)
                    self.assertEqual(
                        serving._format_feast_067_timestamp(seconds, nanos),
                        stock(stamp),
                    )

    @staticmethod
    def response(seconds):
        response = GetOnlineFeaturesResponse()
        response.metadata.feature_names.val.extend(["one", "two"])
        for _ in range(2):
            vector = response.results.add()
            vector.values.add().int64_val = -7
            vector.values.add().bytes_val = b"\x00"
            vector.values.add().double_val = float("inf")
            vector.statuses.extend([1, 2, 3])
            vector.event_timestamps.add(seconds=seconds)
            vector.event_timestamps.add(seconds=seconds, nanos=123_456_789)
            vector.event_timestamps.add(seconds=seconds, nanos=123_456_789)
        return response

    def test_stock_json_matches_and_cache_is_per_response(self):
        inputs = [self.response(1_700_000_000 + i) for i in range(4)]
        original = feature_server.convert_response_to_dict
        expected = [JSONResponse(original(response)).body for response in inputs]
        with cached_feast_timestamps():
            self.assertEqual(
                [JSONResponse(feature_server.convert_response_to_dict(response)).body
                 for response in inputs],
                expected,
            )

        with patch.object(feature_server_utils, "_timestamp_to_str",
                          wraps=feature_server_utils._timestamp_to_str) as format_timestamp:
            with cached_feast_timestamps(), ThreadPoolExecutor(max_workers=4) as pool:
                actual = list(pool.map(feature_server.convert_response_to_dict, inputs + inputs))
            self.assertEqual(format_timestamp.call_count, 16)
        self.assertEqual([JSONResponse(value).body for value in actual], expected + expected)
        self.assertIs(feature_server.convert_response_to_dict, original)

    def test_cache_is_bounded_and_resets_after_conversion_failure(self):
        response = GetOnlineFeaturesResponse()
        vector = response.results.add()
        for _ in range(2):
            for seconds in range(129):
                vector.event_timestamps.add(seconds=seconds)
        expected = feature_server.convert_response_to_dict(response)
        with patch.object(feature_server_utils, "_timestamp_to_str",
                          wraps=feature_server_utils._timestamp_to_str) as format_timestamp:
            with cached_feast_timestamps():
                self.assertEqual(feature_server.convert_response_to_dict(response), expected)
                self.assertEqual(format_timestamp.call_count, 130)
                format_timestamp.side_effect = ValueError("test formatting failure")
                with self.assertRaisesRegex(ValueError, "test formatting failure"):
                    feature_server.convert_response_to_dict(response)
                format_timestamp.side_effect = None
                self.assertEqual(feature_server.convert_response_to_dict(response), expected)

    def test_timestamp_precision_and_calendar_boundaries_match_feast(self):
        response = GetOnlineFeaturesResponse()
        vector = response.results.add()
        for year in (1, 999, 1000, 1969, 1970, 2000, 9999):
            seconds = int(datetime(year, 1, 1, tzinfo=timezone.utc).timestamp())
            for nanos in (0, 123_000_000, 123_456_000, 123_456_789):
                vector.event_timestamps.add(seconds=seconds, nanos=nanos)
        expected = JSONResponse(feature_server.convert_response_to_dict(response)).body
        with cached_feast_timestamps():
            self.assertEqual(JSONResponse(feature_server.convert_response_to_dict(response)).body, expected)

    def test_wide_cache_reuses_shared_column_timestamps(self):
        if version("feast") != "0.67.0":
            self.skipTest("requires the Feast 0.67.0 formatter")
        response = GetOnlineFeaturesResponse()
        for _ in range(2):
            vector = response.results.add()
            for row in range(600):
                vector.event_timestamps.add(seconds=1_700_000_000 + row)
        expected = JSONResponse(feature_server.convert_response_to_dict(response)).body
        with patch.object(serving, "_format_feast_067_timestamp",
                          wraps=serving._format_feast_067_timestamp) as formatter:
            with cached_feast_timestamps():
                actual = JSONResponse(feature_server.convert_response_to_dict(response)).body
        self.assertEqual(actual, expected)
        self.assertEqual(formatter.call_count, 512 + 2 * (600 - 512))
