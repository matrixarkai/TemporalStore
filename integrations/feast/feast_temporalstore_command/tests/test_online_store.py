#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
"""Offline tests for the Feast online store backed by TemporalStore.

Two tiers, because the two have different dependencies:

* The **client** tier needs nothing but the standard library. It runs
  everywhere, including the open-source readiness job, and is what keeps these
  files from being a set of sources that nothing ever executes.
* The **online store** tier needs ``feast`` installed. It is skipped, loudly,
  when Feast is absent rather than silently passing.

Neither tier needs a running TemporalStore: the transport is replaced with a
recording stub, so the assertions are about the commands this integration
emits, which is the part that can be wrong in a way a live smoke test would
not notice.
"""
from __future__ import annotations

import asyncio
import base64
import http.client
import json
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import wire_fixtures  # noqa: E402
from feast_temporalstore_command import _wire  # noqa: E402
from feast_temporalstore_command.client import (  # noqa: E402
    TemporalStoreClient,
    TemporalStoreCommandError,
    decode_bytes,
    encode_bytes,
)

try:
    import feast  # noqa: F401

    FEAST_AVAILABLE = True
except Exception:  # pragma: no cover - exercised only where feast is absent
    FEAST_AVAILABLE = False


def ok(response):
    return {"status": {"ok": True, "code": "ok", "message": ""}, "response": response}


class RecordingClient(TemporalStoreClient):
    """A client whose transport is a scripted list of answers."""

    def __init__(self, answers=None):
        super().__init__()
        self._shared_field_read_supported = False
        self._shared_field_write_supported = False
        self._shared_field_ttl_write_supported = False
        self._conditional_shared_field_write_supported = False
        self._conditional_shared_field_ttl_write_supported = False
        self._interleaved_conditional_write_supported = False
        self.sent = []
        self.shared_reads = []
        self.shared_writes = []
        self.answers = list(answers or [])
        self.tracking_members = None

    def batch_hash_multi_get(self, keys, fields):  # type: ignore[override]
        self.shared_reads.append((list(keys), list(fields)))
        return super().batch_hash_multi_get(keys, fields)

    def batch_hash_multi_set(  # type: ignore[override]
        self, fields, rows, request_upper_bound=None, ttl_ms=None
    ):
        self.shared_writes.append((list(fields), list(rows)))
        return super().batch_hash_multi_set(
            fields, rows, request_upper_bound, ttl_ms
        )

    def _answer(self, path, document):
        self.sent.append((path, document))
        if self.tracking_members is not None:
            if path == "/batch_execute" and all(
                command["kind"] == "set_scan" for command in document["commands"]
            ):
                def page(command):
                    after = decode_bytes(command["after"]) or b""
                    members = sorted(set(self.tracking_members.get(command["key"], [])))
                    return [
                        list(member)
                        for member in members
                        if member > after
                    ][: command["limit"]]

                return {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "responses": [
                        ok({"kind": "members", "members": page(command)})
                        for command in document["commands"]
                    ],
                }
            if path == "/execute" and document["command"]["kind"] == "set_members":
                key = document["command"]["key"]
                return ok(
                    {
                        "kind": "members",
                        "members": [
                            list(member) for member in self.tracking_members.get(key, [])
                        ],
                    }
                )
            if path == "/batch_execute" and all(
                command["kind"] == "set_members" for command in document["commands"]
            ):
                return {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "responses": [
                        ok(
                            {
                                "kind": "members",
                                "members": [
                                    list(member)
                                    for member in self.tracking_members.get(
                                        command["key"], []
                                    )
                                ],
                            }
                        )
                        for command in document["commands"]
                    ],
                }
        if self.answers:
            return self.answers.pop(0)
        if path == "/batch_execute":
            return {
                "status": {"ok": True, "code": "ok", "message": ""},
                "responses": [ok({"kind": "empty"})] * len(document["commands"]),
            }
        if path == "/batch_write":
            return {
                "status": {"ok": True, "code": "ok", "message": ""},
                "applied": len(document["commands"]),
                "errors": [],
            }
        return ok({"kind": "empty"})

    def _post(self, path, document):  # type: ignore[override]
        return self._answer(path, document)

    def _post_encoded(self, path, body):  # type: ignore[override]
        return self._answer(path, json.loads(body))


class ByteEncodingTest(unittest.TestCase):
    def test_a_payload_survives_a_round_trip_through_the_request_encoding(self):
        for payload in [b"", b"\x00", b"hello", bytes(range(256)), b"\n\x1b\n"]:
            with self.subTest(payload=payload):
                self.assertEqual(decode_bytes(encode_bytes(payload)), payload)

    def test_the_response_decoder_accepts_older_decimal_arrays(self):
        # Nodes from before compact responses return one number per byte.
        self.assertEqual(decode_bytes([104, 101, 108, 108, 111]), b"hello")

    def test_the_response_decoder_also_accepts_base64(self):
        # The far-side decoder accepts both shapes, so a node that gains the
        # annotation later must not break this client.
        self.assertEqual(decode_bytes(base64.b64encode(b"hello").decode()), b"hello")

    def test_a_missing_field_decodes_to_none_and_not_to_empty_bytes(self):
        # Feast distinguishes "no value stored" from "a zero-length value", and
        # collapsing the two reads downstream as a present-but-null feature.
        self.assertIsNone(decode_bytes(None))
        self.assertEqual(decode_bytes([]), b"")


class TimestampPrefetchPolicyTest(unittest.TestCase):
    @unittest.skipUnless(FEAST_AVAILABLE, "feast is not installed")
    def test_half_stale_hint_only_prefetches_wide_batches(self):
        from feast.protos.feast.types.Value_pb2 import Value

        client = TemporalStoreClient()
        wide = (None, {"feature": Value(string_val="x" * 4096)}, None, None)
        narrow = (None, {"feature": Value(string_val="x")}, None, None)
        client.observe_timestamp_dedup(8, 4)
        self.assertFalse(client.timestamp_prefetch_preferred([narrow] * 8))
        self.assertFalse(client.timestamp_prefetch_preferred([wide, narrow] * 4 + [narrow] * 8))
        self.assertTrue(client.timestamp_prefetch_preferred([wide] * 8))
        client.observe_timestamp_dedup(8, 3)
        self.assertFalse(client.timestamp_prefetch_preferred([wide] * 8))

    def test_bulk_threshold_and_hysteresis(self):
        client = TemporalStoreClient()
        for total, skipped, expected in (
            (7, 7, False), (8, 6, True), (8, 4, True),
            (8, 2, False), (8, 8, True), (1, 0, False),
        ):
            client.observe_timestamp_dedup(total, skipped)
            self.assertEqual(client.timestamp_prefetch_preferred(), expected)

    def test_invalid_observations_do_not_change_policy(self):
        client = TemporalStoreClient()
        client.observe_timestamp_dedup(8, 8)
        for total, skipped in ((0, 0), (-1, 0), (8, -1), (8, 9)):
            client.observe_timestamp_dedup(total, skipped)
            self.assertTrue(client.timestamp_prefetch_preferred())

    def test_policy_is_per_thread_and_close_resets_it(self):
        from concurrent.futures import ThreadPoolExecutor

        client = TemporalStoreClient()
        client.observe_timestamp_dedup(8, 8)

        def other_thread():
            before = client.timestamp_prefetch_preferred()
            client.observe_timestamp_dedup(8, 0)
            return before, client.timestamp_prefetch_preferred()

        with ThreadPoolExecutor(max_workers=1) as pool:
            self.assertEqual(pool.submit(other_thread).result(), (False, False))
        self.assertTrue(client.timestamp_prefetch_preferred())
        self.assertEqual(vars(client._local), {
            "prefer_timestamp_prefetch": True,
            "wide_prefetch_candidate": True,
        })
        client.close()
        self.assertFalse(client.timestamp_prefetch_preferred())


class ClientProtocolTest(unittest.TestCase):
    def test_set_scan_cursor_is_encoded_in_the_batch_body(self):
        client = TemporalStoreClient()
        command = {"kind": "set_scan", "key": "tracking", "after": b"\x00\xff", "limit": 8}
        _chunk, body = next(client._encoded_batches([command], 1))
        self.assertEqual(
            decode_bytes(json.loads(body)["commands"][0]["after"]), b"\x00\xff"
        )

    def test_a_refusal_is_raised_with_its_code_and_not_swallowed(self):
        client = RecordingClient(
            [{"status": {"ok": False, "code": "shard_not_loaded", "message": "nope"}}]
        )
        with self.assertRaises(TemporalStoreCommandError) as caught:
            client.execute({"kind": "hash_multi_get", "key": "k", "fields": ["f"]})
        self.assertEqual(caught.exception.code, "shard_not_loaded")

    def test_a_short_batch_answer_is_refused_rather_than_misaligned(self):
        # The batch is positional. Two commands answered with one response would
        # otherwise put entity B's value on entity A, which reads as a stale
        # feature rather than as an error.
        client = RecordingClient(
            [
                {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "responses": [ok({"kind": "values", "values": [None]})],
                }
            ]
        )
        with self.assertRaises(TemporalStoreCommandError) as caught:
            client.batch_execute(
                [
                    {"kind": "hash_multi_get", "key": "a", "fields": ["f"]},
                    {"kind": "hash_multi_get", "key": "b", "fields": ["f"]},
                ]
            )
        self.assertEqual(caught.exception.code, "batch_length_mismatch")

    def test_an_empty_batch_costs_no_round_trip(self):
        client = RecordingClient()
        self.assertEqual(client.batch_execute([]), [])
        self.assertEqual(client.sent, [])

    def test_timeout_after_sending_a_write_is_not_retried(self):
        class TimedOutConnection:
            requests = 0
            closed = False

            def request(self, *_args, **_kwargs):
                self.requests += 1

            def getresponse(self):
                raise TimeoutError("response did not arrive")

            def close(self):
                self.closed = True

        client = TemporalStoreClient()
        connection = TimedOutConnection()
        client._local.conn = connection
        with self.assertRaises(TimeoutError):
            client.batch_execute(
                [{"kind": "feature_append", "key": "history", "points": []}]
            )
        self.assertEqual(connection.requests, 1)
        self.assertTrue(connection.closed)

    def test_aggregate_results_stay_aligned_across_json_batches(self):
        commands = [
            {"kind": "feature_agg_query", "key": "series", "start_ms": i, "end_ms": i + 1,
             "aggregator": "count", "count": None}
            for i in range(5)
        ]

        class AggregateClient(RecordingClient):
            def _answer(self, path, document):
                self.sent.append((path, document))
                return {
                    "status": {"ok": True},
                    "responses": [ok({"kind": "aggregate", "value": str(cmd["start_ms"])})
                                  for cmd in document["commands"]],
                }

        client = AggregateClient()
        client.max_batch_commands = 2
        self.assertEqual(client.batch_feature_aggregates(commands), list(range(5)))
        self.assertEqual([len(doc["commands"]) for _, doc in client.sent], [2, 2, 1])
        self.assertTrue(all(path == "/batch_execute" for path, _ in client.sent))
        with mock.patch.object(client, "batch_execute", return_value=[{"kind": "other"}]) as override:
            with self.assertRaisesRegex(ValueError, "unexpected feature aggregate response"):
                client.batch_feature_aggregates(commands)
        override.assert_called_once_with(commands)

    def test_large_batch_is_split_without_reordering_commands(self):
        client = RecordingClient(
            [
                {"status": {"ok": True}, "responses": [ok({"index": i}) for i in indexes]}
                for indexes in ([0, 1], [2, 3], [4])
            ]
        )
        client.max_batch_commands = 2
        commands = [{"kind": "hash_multi_get", "key": str(i), "fields": ["f"]} for i in range(5)]
        self.assertEqual([answer["index"] for answer in client.batch_execute(commands)], list(range(5)))
        self.assertEqual([len(document["commands"]) for _, document in client.sent], [2, 2, 1])
        self.assertEqual(
            [command["key"] for _, document in client.sent for command in document["commands"]],
            [str(i) for i in range(5)],
        )

    def test_writes_can_use_wider_batches_than_reads(self):
        client = RecordingClient()
        client.max_batch_commands = 2
        client.max_write_batch_commands = 5
        commands = [
            {"kind": "hash_multi_set", "key": str(i), "entries": [["f", b"v"]]}
            for i in range(5)
        ]
        client.batch_write(commands)
        self.assertEqual(
            [len(document["commands"]) for _, document in client.sent], [5]
        )

    def test_batch_request_carries_values_as_base64_text(self):
        payload = bytes(range(256)) * 16
        client = TemporalStoreClient()
        command = {"kind": "hash_multi_set", "key": "a", "entries": [("sequence", payload)]}
        _chunk, body = next(client._encoded_batches([command], 1))
        name, value = json.loads(body)["commands"][0]["entries"][0]
        self.assertEqual(name, "sequence")
        self.assertIsInstance(value, str)
        self.assertEqual(decode_bytes(value), payload)

    def test_shared_field_batch_sends_the_projection_once(self):
        from feast_temporalstore_command.client import _BinaryProjectionRows

        class SharedFieldClient(TemporalStoreClient):
            documents = []

            def _request_encoded(  # type: ignore[override]
                self, path, body, content_type="application/json"
            ):
                document, answer = wire_fixtures.acknowledge(path, body)
                self.documents.append((path, content_type, document))
                return answer

        client = SharedFieldClient()
        keys = [f"entity-{index}" for index in range(5)]
        fields = [f"feature-{index}" for index in range(64)]
        answers = client.batch_hash_multi_get(keys, fields)

        self.assertIs(type(answers), _BinaryProjectionRows)
        self.assertEqual(len(client.documents), 1)
        path, content_type, document = client.documents[0]
        self.assertEqual(path, wire_fixtures.GET_ROUTE)
        self.assertEqual(content_type, wire_fixtures.CONTENT_TYPE)
        self.assertEqual(document, {"shard_id": 1, "keys": keys, "fields": fields})
        self.assertEqual([decode_bytes(answer[0]).decode() for answer in answers], keys)

    def test_read_surfaces_an_indexed_error(self):
        class RefusedReadClient(TemporalStoreClient):
            def _request_encoded(  # type: ignore[override]
                self, path, body, content_type="application/json"
            ):
                return wire_fixtures.get_response(
                    [[b"ok"], [None]],
                    errors=[
                        {
                            "index": 1,
                            "status": {
                                "ok": False,
                                "code": "shard_unavailable",
                                "message": "not ready",
                            },
                        }
                    ],
                )

        with self.assertRaises(TemporalStoreCommandError) as caught:
            RefusedReadClient().batch_hash_multi_get(["a", "b"], ["f"])
        self.assertEqual(caught.exception.code, "shard_unavailable")
        self.assertIn("read 1", caught.exception.message)

    def test_a_body_that_is_not_the_schema_is_a_named_error(self):
        class GarbageClient(TemporalStoreClient):
            def _request_encoded(  # type: ignore[override]
                self, path, body, content_type="application/json"
            ):
                return b"\x0a\x7f"

        with self.assertRaises(TemporalStoreCommandError) as caught:
            GarbageClient().batch_hash_multi_get(["a"], ["f"])
        self.assertEqual(caught.exception.code, "invalid_binary_response")
        with self.assertRaises(TemporalStoreCommandError) as caught:
            GarbageClient().batch_hash_multi_set(["f"], [("a", [b"v"])])
        self.assertEqual(caught.exception.code, "invalid_binary_response")

    def test_a_read_answered_with_the_wrong_row_count_is_refused(self):
        class ShortReadClient(TemporalStoreClient):
            def _request_encoded(  # type: ignore[override]
                self, path, body, content_type="application/json"
            ):
                return wire_fixtures.get_response([[b"only"]])

        with self.assertRaises(TemporalStoreCommandError) as caught:
            ShortReadClient().batch_hash_multi_get(["a", "b"], ["f"])
        self.assertEqual(caught.exception.code, "batch_length_mismatch")

    def test_a_refused_read_carries_the_nodes_code(self):
        class RefusingClient(TemporalStoreClient):
            def _request_encoded(  # type: ignore[override]
                self, path, body, content_type="application/json"
            ):
                return wire_fixtures.refusal("shard_not_loaded", "moved")

        with self.assertRaises(TemporalStoreCommandError) as caught:
            RefusingClient().batch_hash_multi_get(["a"], ["f"])
        self.assertEqual(caught.exception.code, "shard_not_loaded")

    def test_shared_field_batches_keep_order_across_command_boundaries(self):
        client = TemporalStoreClient(max_batch_commands=2)
        keys = [f"entity-{index}" for index in range(5)]
        fields = ["f0", "f1"]

        batches = list(client._shared_field_read_batches(keys, fields))

        self.assertEqual([len(chunk) for chunk, _body in batches], [2, 2, 1])
        documents = [wire_fixtures.decode_get_request(body) for _chunk, body in batches]
        self.assertEqual(
            [key for document in documents for key in document["keys"]], keys
        )
        self.assertTrue(all(document["fields"] == fields for document in documents))
        self.assertTrue(all(document["shard_id"] == 1 for document in documents))

    def test_bounded_shared_batches_encode_each_row_once(self):
        client = TemporalStoreClient()
        fields = ["timestamp", "feature"]
        rows = [("entity", [b"stamp", b"value"])]
        timestamp_rows = [("entity", 20, 3, [b"stamp", b"value"])]

        with mock.patch(
            "feast_temporalstore_command.client._wire.encode_set_row",
            wraps=_wire.encode_set_row,
        ) as set_row, mock.patch(
            "feast_temporalstore_command.client._wire.encode_timestamp_row",
            wraps=_wire.encode_timestamp_row,
        ) as timestamp_row:
            read_batches = list(client._shared_field_read_batches(["entity"], fields))
            write_batches = list(client._shared_field_write_batches(fields, rows, 1024))
            timestamp_batches = list(
                client._shared_timestamp_write_batches(
                    fields, "timestamp", timestamp_rows, 1024
                )
            )

        self.assertEqual(set_row.call_count, 1)
        self.assertEqual(timestamp_row.call_count, 1)
        self.assertEqual(len(read_batches), 1)
        self.assertEqual(len(write_batches), 1)
        self.assertEqual(len(timestamp_batches), 1)
        self.assertEqual(
            wire_fixtures.decode_get_request(read_batches[0][1]),
            {"shard_id": 1, "keys": ["entity"], "fields": fields},
        )
        self.assertEqual(
            wire_fixtures.decode_set_request(write_batches[0][1])["rows"],
            [("entity", [b"stamp", b"value"])],
        )
        self.assertEqual(
            wire_fixtures.decode_timestamp_request(timestamp_batches[0][1])["rows"],
            [("entity", 20, 3, [b"stamp", b"value"])],
        )

    def test_a_row_chunked_across_requests_is_still_encoded_once(self):
        client = TemporalStoreClient(max_write_batch_commands=2)
        rows = [(str(index), [bytes([index])]) for index in range(5)]
        with mock.patch(
            "feast_temporalstore_command.client._wire.encode_set_row",
            wraps=_wire.encode_set_row,
        ) as set_row:
            batches = list(client._shared_field_write_batches(["f"], rows))
        self.assertEqual(set_row.call_count, len(rows))
        self.assertEqual([len(chunk) for chunk, _body in batches], [2, 2, 1])

    def test_a_bounded_body_is_only_built_when_it_can_fit(self):
        client = TemporalStoreClient()
        built = []

        def build():
            built.append(1)
            return b"x" * 10

        self.assertEqual(client._bounded_body(build, 100), b"x" * 10)
        self.assertIsNone(client._bounded_body(build, client.max_batch_request_bytes + 1))
        self.assertEqual(len(built), 1)
        client.max_batch_request_bytes = 5
        self.assertIsNone(client._bounded_body(build, 1))
        self.assertEqual(len(built), 2)

    def test_wide_rows_keep_chunk_limits_and_wire_bytes(self):
        client = TemporalStoreClient(max_batch_request_bytes=2200)
        rows = [(f"entity-{i}", [b"x" * 1024]) for i in range(5)]
        timestamp_rows = [(key, -1, 7, values) for key, values in rows]
        fields = ["value"]
        for batches, encode in (
            (client._shared_field_write_batches(fields, rows, 6000, 300),
             lambda chunk: _wire.encode_set_request(
                 client.shard_id, fields, (_wire.encode_set_row(*row) for row in chunk), 300,
             )),
            (client._shared_timestamp_write_batches(fields, "_ts", timestamp_rows, 6000, 300),
             lambda chunk: _wire.encode_timestamp_request(
                 client.shard_id, fields, "_ts", (_wire.encode_timestamp_row(*row) for row in chunk), 300,
             )),
        ):
            batches = list(batches)
            self.assertEqual([len(chunk) for chunk, _ in batches], [2, 2, 1])
            for chunk, body in batches:
                self.assertLessEqual(len(body), 2200)
                self.assertEqual(body, encode(chunk))

    def test_shared_read_count_batches_preserve_utf8_keys_and_byte_limited_fallback(self):
        from feast_temporalstore_command import _wire

        keys = ["ascii", "é" * 32, "😀" * 16, "short", "tail"]
        fields = ["field", "résultat"]
        for limit, lengths in ((4096, [2, 2, 1]), (100, [2, 2, 1]), (90, [1, 1, 1, 2])):
            with self.subTest(limit=limit):
                client = TemporalStoreClient(max_batch_commands=2, max_batch_request_bytes=limit)
                batches = list(client._shared_field_read_batches(keys, fields))
                self.assertEqual([len(chunk) for chunk, _ in batches], lengths)
                self.assertEqual([key for chunk, _ in batches for key in chunk], keys)
                for chunk, body in batches:
                    self.assertEqual(body, _wire.encode_get_request(client.shard_id, chunk, fields))
                    self.assertLessEqual(len(body), limit)

    def test_shared_batch_fast_path_keeps_the_encoded_byte_limit(self):
        client = TemporalStoreClient(
            max_batch_commands=4,
            max_write_batch_commands=4,
            max_batch_request_bytes=120,
        )
        keys = [f"entity-{index}-" + "k" * 36 for index in range(4)]
        rows = [(f"entity-{index}", [b"x" * 48]) for index in range(4)]

        read_batches = list(client._shared_field_read_batches(keys, ["feature"]))
        write_batches = list(
            client._shared_field_write_batches(
                ["feature"],
                rows,
                0,
            )
        )

        self.assertGreater(len(read_batches), 1)
        self.assertGreater(len(write_batches), 1)
        self.assertTrue(all(len(body) <= 120 for _chunk, body in read_batches))
        self.assertTrue(all(len(body) <= 120 for _chunk, body in write_batches))
        self.assertEqual(
            [key for chunk, _body in read_batches for key in chunk],
            keys,
        )
        self.assertEqual(
            [row[0] for chunk, _body in write_batches for row in chunk],
            [row[0] for row in rows],
        )

    def test_missing_shared_field_endpoint_falls_back_once(self):
        class OlderNodeClient(RecordingClient):
            attempts = 0

            def __init__(self):
                super().__init__()
                self._shared_field_read_supported = None

            def _request_encoded(  # type: ignore[override]
                self, path, body, content_type="application/json"
            ):
                if path == wire_fixtures.GET_ROUTE:
                    self.attempts += 1
                    raise TemporalStoreCommandError("http_404", "not found")
                return super()._request_encoded(path, body, content_type)

        client = OlderNodeClient()
        self.assertIs(type(client.batch_hash_multi_get(["a"], ["f"])), list)
        self.assertIs(type(client.batch_hash_multi_get(["b"], ["f"])), list)
        self.assertEqual(client.attempts, 1)
        self.assertEqual(
            [path for path, _document in client.sent],
            ["/batch_execute", "/batch_execute"],
        )

    def test_encoded_byte_limit_splits_large_feature_values(self):
        client = RecordingClient()
        client.max_batch_request_bytes = 180
        commands = [
            {"kind": "hash_multi_set", "key": str(i), "entries": [["sequence", "x" * 100]]}
            for i in range(3)
        ]
        self.assertEqual(len(client.batch_execute(commands)), 3)
        self.assertEqual([len(document["commands"]) for _, document in client.sent], [1, 1, 1])

    def test_batch_serializes_each_command_once(self):
        from unittest.mock import patch

        client = RecordingClient()
        commands = [
            {"kind": "hash_multi_set", "key": str(i), "entries": [["f", "eA=="]]}
            for i in range(4)
        ]
        real_encode = json.JSONEncoder.encode
        encoded_commands = 0

        def counted_encode(encoder, value):
            nonlocal encoded_commands
            if isinstance(value, dict) and "kind" in value:
                encoded_commands += 1
            return real_encode(encoder, value)

        with patch(
            "feast_temporalstore_command.client.json.JSONEncoder.encode",
            autospec=True,
            side_effect=counted_encode,
        ):
            client.batch_execute(commands)

        self.assertEqual(encoded_commands, len(commands))
        self.assertEqual(client.sent[0][1]["commands"], commands)

    def test_compact_write_acknowledges_the_whole_batch(self):
        client = RecordingClient()
        commands = [
            {"kind": "hash_multi_set", "key": str(i), "entries": [["f", "eA=="]]}
            for i in range(3)
        ]
        client.batch_write(commands)
        self.assertEqual(client.sent, [("/batch_write", {"shard_id": 1, "commands": commands})])

    def test_shared_field_write_keeps_fields_once_and_values_binary(self):
        payload = bytes(range(256)) * 4

        class SharedWriteClient(TemporalStoreClient):
            documents = []

            def _request_encoded(  # type: ignore[override]
                self, path, body, content_type="application/json"
            ):
                document, answer = wire_fixtures.acknowledge(path, body)
                self.documents.append((path, content_type, document))
                return answer

        client = SharedWriteClient()
        client.batch_hash_multi_set(
            ["feature-a", "feature-b"],
            [("entity-a", [payload, b"small"]), ("entity-b", [b"x", payload])],
        )

        path, content_type, document = client.documents[0]
        self.assertEqual(path, wire_fixtures.SET_ROUTE)
        self.assertEqual(content_type, wire_fixtures.CONTENT_TYPE)
        self.assertEqual(document["fields"], ["feature-a", "feature-b"])
        self.assertIsNone(document["ttl_ms"])
        self.assertEqual(document["rows"][0], ("entity-a", [payload, b"small"]))
        self.assertEqual(document["rows"][1], ("entity-b", [b"x", payload]))

    def test_a_ttl_of_zero_is_sent_and_no_ttl_is_not(self):
        class Recording(TemporalStoreClient):
            documents = []

            def _request_encoded(  # type: ignore[override]
                self, path, body, content_type="application/json"
            ):
                document, answer = wire_fixtures.acknowledge(path, body)
                self.documents.append(document)
                return answer

        client = Recording()
        client.batch_hash_multi_set(["f"], [("a", [b"v"])])
        client.batch_hash_multi_set(["f"], [("a", [b"v"])], ttl_ms=0)
        client.batch_hash_multi_set(["f"], [("a", [b"v"])], ttl_ms=1500)
        self.assertEqual([d["ttl_ms"] for d in client.documents], [None, 0, 1500])

    def test_shared_field_write_batches_keep_row_order(self):
        class SharedWriteClient(TemporalStoreClient):
            documents = []

            def _request_encoded(  # type: ignore[override]
                self, path, body, content_type="application/json"
            ):
                document, answer = wire_fixtures.acknowledge(path, body)
                self.documents.append(document)
                return answer

        client = SharedWriteClient(max_write_batch_commands=2)
        rows = [(str(index), [bytes([index])]) for index in range(5)]
        client.batch_hash_multi_set(["f"], rows)

        self.assertEqual([len(document["rows"]) for document in client.documents], [2, 2, 1])
        self.assertEqual(
            [row[0] for document in client.documents for row in document["rows"]],
            [str(index) for index in range(5)],
        )
        # Every chunk names the shard and the fields; only the last carries no extra copies.
        self.assertTrue(all(d["fields"] == ["f"] and d["shard_id"] == 1 for d in client.documents))

    def test_conditional_shared_write_carries_timestamp_once_per_row(self):
        class ConditionalWriteClient(TemporalStoreClient):
            documents = []

            def _request_encoded(  # type: ignore[override]
                self, path, body, content_type="application/json"
            ):
                self.documents.append((path, wire_fixtures.decode_request(path, body)))
                return wire_fixtures.conditional_outcome(1, 1)

        client = ConditionalWriteClient()
        result = client.batch_hash_timestamp_set(
            ["ts", "feature"],
            "ts",
            [
                ("a", 20, 3, [b"timestamp-a", b"one"]),
                ("b", 10, 2, [b"timestamp-b", b"two"]),
            ],
            ttl_ms=60_000,
        )

        self.assertEqual(result, (1, 1))
        path, document = client.documents[0]
        self.assertEqual(path, wire_fixtures.TIMESTAMP_ROUTE)
        self.assertEqual(document["fields"], ["ts", "feature"])
        self.assertEqual(document["timestamp_field"], "ts")
        self.assertEqual(document["ttl_ms"], 60_000)
        self.assertEqual(document["rows"][0], ("a", 20, 3, [b"timestamp-a", b"one"]))
        self.assertEqual(document["rows"][1], ("b", 10, 2, [b"timestamp-b", b"two"]))

    def test_a_timestamp_before_the_epoch_survives_the_wire(self):
        class Recording(TemporalStoreClient):
            documents = []

            def _request_encoded(  # type: ignore[override]
                self, path, body, content_type="application/json"
            ):
                document, answer = wire_fixtures.acknowledge(path, body)
                self.documents.append(document)
                return answer

        client = Recording()
        row = ("a", -86_400, -1, [b"stamp", b"v"])
        client.batch_hash_timestamp_set(["ts", "f"], "ts", [row])
        self.assertEqual(client.documents[0]["rows"], [row])

    def test_missing_conditional_write_endpoint_is_remembered(self):
        class OlderNodeClient(TemporalStoreClient):
            attempts = 0

            def _request_encoded(  # type: ignore[override]
                self, path, body, content_type="application/json"
            ):
                self.attempts += 1
                raise TemporalStoreCommandError("http_404", "not found")

        client = OlderNodeClient()
        rows = [("a", 1, 0, [b"timestamp", b"value"])]
        self.assertIsNone(client.batch_hash_timestamp_set(["ts", "f"], "ts", rows))
        self.assertIsNone(client.batch_hash_timestamp_set(["ts", "f"], "ts", rows))
        self.assertEqual(client.attempts, 1)
        self.assertIsNone(
            client.batch_hash_timestamp_set(
                ["ts", "f"], "ts", rows, ttl_ms=60_000
            )
        )
        self.assertIsNone(
            client.batch_hash_timestamp_set(
                ["ts", "f"], "ts", rows, ttl_ms=60_000
            )
        )
        self.assertEqual(client.attempts, 2)

    def test_interleaved_write_keeps_ttl_and_binary_rows(self):
        client = TemporalStoreClient()
        client._request_encoded = mock.Mock(return_value=wire_fixtures.conditional_outcome(1, 0))
        rows = [("a", 20, 0, [b"timestamp", b"\x00\xffvalue"])]
        self.assertEqual(client.batch_hash_timestamp_set_interleaved(
            ["ts", "f"], "ts", rows, ttl_ms=60_000), (1, 0))
        path, raw, content_type = client._request_encoded.call_args.args
        self.assertEqual(path, wire_fixtures.INTERLEAVED_ROUTE)
        self.assertEqual(content_type, wire_fixtures.CONTENT_TYPE)
        document = wire_fixtures.decode_timestamp_request(raw)
        self.assertEqual(document["ttl_ms"], 60_000)
        self.assertEqual(document["rows"][0], ("a", 20, 0, [b"timestamp", b"\x00\xffvalue"]))

    def test_missing_interleaved_route_falls_back_once_to_the_atomic_route(self):
        client = TemporalStoreClient()
        paths = []
        def request(path, body, content_type):
            paths.append(path)
            if "interleaved" in path:
                raise TemporalStoreCommandError("http_404", "not found")
            return wire_fixtures.conditional_outcome(1, 0)
        client._request_encoded = request
        rows = [("a", 20, 0, [b"timestamp", b"value"])]
        for _ in range(2):
            self.assertEqual(client.batch_hash_timestamp_set_interleaved(["ts", "f"], "ts", rows), (1, 0))
        self.assertEqual(paths, [wire_fixtures.INTERLEAVED_ROUTE,
                                 wire_fixtures.TIMESTAMP_ROUTE, wire_fixtures.TIMESTAMP_ROUTE])

    def test_interleaved_application_errors_never_trigger_route_fallback(self):
        for code in ["http_404", "wal_commit_failed", "interleaved_write_unavailable"]:
            with self.subTest(code=code):
                client = TemporalStoreClient()
                client._request_encoded = mock.Mock(
                    return_value=wire_fixtures.refusal(code, "injected")
                )
                with self.assertRaises(TemporalStoreCommandError) as error:
                    client.batch_hash_timestamp_set_interleaved(["ts"], "ts", [("a", 1, 0, [b"timestamp"])])
                self.assertEqual(error.exception.code, code)
                self.assertEqual(client._request_encoded.call_count, 1)

    def test_interleaved_route_failure_after_an_acknowledged_chunk_does_not_fall_back(self):
        client = TemporalStoreClient(max_write_batch_commands=1)
        client._request_encoded = mock.Mock(side_effect=[
            wire_fixtures.conditional_outcome(1, 0),
            TemporalStoreCommandError("http_404", "route disappeared"),
        ])
        with self.assertRaises(TemporalStoreCommandError):
            client.batch_hash_timestamp_set_interleaved(["ts"], "ts",
                [("a", 1, 0, [b"timestamp"]), ("b", 1, 0, [b"timestamp"])])
        self.assertEqual(client._request_encoded.call_count, 2)

    def test_missing_shared_field_write_endpoint_falls_back_once(self):
        class OlderNodeClient(RecordingClient):
            attempts = 0

            def __init__(self):
                super().__init__()
                self._shared_field_write_supported = None

            def _request_encoded(  # type: ignore[override]
                self, path, body, content_type="application/json"
            ):
                if path == wire_fixtures.SET_ROUTE:
                    self.attempts += 1
                    raise TemporalStoreCommandError("http_404", "not found")
                return super()._request_encoded(path, body, content_type)

        client = OlderNodeClient()
        client.batch_hash_multi_set(["f"], [("a", [b"one"])])
        client.batch_hash_multi_set(["f"], [("b", [b"two"])])

        self.assertEqual(client.attempts, 1)
        self.assertEqual([path for path, _document in client.sent], ["/batch_write", "/batch_write"])
        self.assertEqual(
            [document["commands"][0]["key"] for _path, document in client.sent],
            ["a", "b"],
        )

    def test_write_fallback_reuses_a_compatible_request_body(self):
        client = TemporalStoreClient(max_batch_commands=2, max_write_batch_commands=3)
        client._post_encoded = mock.Mock(side_effect=TemporalStoreCommandError("http_404", "not found"))
        client._batch_once_json = mock.Mock()
        commands = [{"kind": "common_delete", "key": key} for key in ("one", "two")]
        with mock.patch.object(client, "_encoded_batches", wraps=client._encoded_batches) as encode:
            client.batch_write(commands)
            self.assertEqual(encode.call_count, 1)
        self.assertIs(client._post_encoded.call_args.args[1], client._batch_once_json.call_args.args[1])

        client._batch_once_json.reset_mock()
        with mock.patch.object(client, "_encoded_batches", wraps=client._encoded_batches) as encode:
            client.batch_write([*commands, {"kind": "common_delete", "key": "three"}])
            self.assertEqual(encode.call_count, 1)
        self.assertEqual([len(call.args[0]) for call in client._batch_once_json.call_args_list], [2, 1])
        self.assertEqual(client._post_encoded.call_count, 1)

    def test_compact_write_surfaces_an_indexed_command_error(self):
        client = RecordingClient(
            [
                {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "applied": 1,
                    "errors": [
                        {
                            "index": 1,
                            "status": {
                                "ok": False,
                                "code": "quota_exhausted",
                                "message": "limit reached",
                            },
                        }
                    ],
                }
            ]
        )
        with self.assertRaises(TemporalStoreCommandError) as caught:
            client.batch_write(
                [
                    {"kind": "common_delete", "key": "a"},
                    {"kind": "common_delete", "key": "b"},
                ]
            )
        self.assertEqual(caught.exception.code, "quota_exhausted")
        self.assertIn("command 1", caught.exception.message)

    def test_missing_compact_write_endpoint_falls_back_once(self):
        class OlderNodeClient(RecordingClient):
            attempts = 0

            def _post_encoded(self, path, body):  # type: ignore[override]
                if path == "/batch_write":
                    self.attempts += 1
                    raise TemporalStoreCommandError("http_404", "not found")
                return super()._post_encoded(path, body)

        client = OlderNodeClient()
        client.max_batch_commands = 2
        client.max_write_batch_commands = 5
        client.batch_write(
            [{"kind": "common_delete", "key": str(i)} for i in range(5)]
        )
        client.batch_write([{"kind": "common_delete", "key": "next"}])
        self.assertEqual(client.attempts, 1)
        self.assertEqual(
            [path for path, _ in client.sent],
            ["/batch_execute"] * 4,
        )
        self.assertEqual(
            [len(document["commands"]) for _, document in client.sent],
            [2, 2, 1, 1],
        )

    def test_the_command_document_is_json_serialisable_as_sent(self):
        client = RecordingClient()
        client.execute(
            {
                "kind": "hash_multi_set",
                "key": "k",
                "entries": [("f", encode_bytes(b"v"))],
            }
        )
        path, document = client.sent[0]
        self.assertEqual(path, "/execute")
        # A tuple is fine in Python and becomes a JSON array, which is the shape
        # `Vec<(String, Vec<u8>)>` deserializes from. Asserted rather than
        # assumed, because a dict here would be accepted by json and refused by
        # the node.
        self.assertIn('[["f","dg=="]]', json.dumps(document, separators=(",", ":")))


class ClosedReadConnectionTest(unittest.TestCase):
    @staticmethod
    def connection(body, status=200):
        conn = mock.Mock()
        conn.getresponse.return_value.status = status
        conn.getresponse.return_value.read.return_value = body
        return conn

    def test_known_read_reconnects_with_the_same_body_and_forgets_the_old_socket(self):
        expected = {"kind": "bytes", "value": encode_bytes(b"value")}
        body = json.dumps(ok(expected)).encode()
        failures = [BrokenPipeError("closed"), ConnectionResetError("closed"),
                    http.client.RemoteDisconnected("closed"), http.client.IncompleteRead(b"part", 4)]
        for error in failures:
            with self.subTest(error=type(error).__name__):
                client = TemporalStoreClient()
                first, second = self.connection(body), self.connection(body)
                if isinstance(error, http.client.IncompleteRead):
                    first.getresponse.return_value.read.side_effect = error
                else:
                    first.request.side_effect = error
                with mock.patch("http.client.HTTPConnection", side_effect=[first, second]) as opened:
                    self.assertEqual(client.execute({"kind": "hash_get", "key": "k", "field": "f"}), expected)
                    self.assertEqual(opened.call_count, 2)
                    self.assertIs(first.request.call_args.kwargs["body"], second.request.call_args.kwargs["body"])
                    self.assertEqual(len(client._all_connections), 1)
                    self.assertIs(client._all_connections[0], second)
                    first.close.assert_called_once()
                client.close()

    def test_closed_read_retries_at_most_once(self):
        client = TemporalStoreClient()
        first, second = self.connection(b""), self.connection(b"")
        first.request.side_effect = BrokenPipeError("first")
        second.request.side_effect = ConnectionResetError("second")
        with mock.patch("http.client.HTTPConnection", side_effect=[first, second]) as opened:
            with self.assertRaises(ConnectionResetError):
                client.execute({"kind": "hash_get", "key": "k", "field": "f"})
            self.assertEqual(opened.call_count, 2)
        self.assertEqual(client._all_connections, [])
        client.close()

    def test_incomplete_response_is_released_before_retry(self):
        import weakref

        class PartialBody:
            def __init__(self):
                self.data = bytearray(2 * 1024 * 1024)

            def __len__(self):
                return len(self.data)

        for method in ("_request_read_encoded", "_post_read_encoded"):
            with self.subTest(method=method):
                partial = []

                def interrupted_read():
                    body = PartialBody()
                    partial.append(weakref.ref(body))
                    raise http.client.IncompleteRead(body, 1)

                def retry_request(*args, **kwargs):
                    self.assertEqual(len(partial), 1)
                    self.assertIsNone(partial[0](), "failed response retained during retry")

                client = TemporalStoreClient()
                first, second = self.connection(b"{}"), self.connection(b"{}")
                first.getresponse.return_value.read.side_effect = interrupted_read
                second.request.side_effect = retry_request
                with mock.patch("http.client.HTTPConnection", side_effect=[first, second]):
                    try:
                        answer = getattr(client, method)("/execute", b"{}")
                        self.assertEqual(answer, b"{}" if method == "_request_read_encoded" else {})
                        self.assertIs(first.request.call_args.kwargs["body"], second.request.call_args.kwargs["body"])
                    finally:
                        client.close()

    def test_timeouts_protocol_errors_and_refusals_are_not_retried(self):
        cases = [
            (TimeoutError("late"), b"", 200, TimeoutError),
            (http.client.BadStatusLine("invalid"), b"", 200, http.client.BadStatusLine),
            (None, b"busy", 503, TemporalStoreCommandError),
            (None, b"{", 200, json.JSONDecodeError),
            (None, json.dumps({"status": {"ok": False, "code": "busy"}}).encode(), 200, TemporalStoreCommandError),
        ]
        for error, body, status, expected in cases:
            with self.subTest(error=error, status=status):
                client = TemporalStoreClient()
                conn = self.connection(body, status)
                conn.request.side_effect = error
                with mock.patch("http.client.HTTPConnection", return_value=conn) as opened:
                    with self.assertRaises(expected):
                        client.execute({"kind": "hash_get", "key": "k", "field": "f"})
                    self.assertEqual(opened.call_count, 1)
                    self.assertEqual(conn.request.call_count, 1)
                client.close()

    def test_writes_mixed_batches_and_unknown_kinds_never_replay(self):
        for operation in ("execute", "mixed", "unknown", "batch_write", "shared_write"):
            with self.subTest(operation=operation):
                client = TemporalStoreClient()
                conn = self.connection(b"")
                conn.request.side_effect = BrokenPipeError("ambiguous write")
                write = {"kind": "feature_append", "key": "k", "points": []}
                with mock.patch("http.client.HTTPConnection", return_value=conn) as opened:
                    with self.assertRaises(BrokenPipeError):
                        if operation == "execute":
                            client.execute(write)
                        elif operation == "mixed":
                            client.batch_execute([{"kind": "hash_get", "key": "k", "field": "f"}, write])
                        elif operation == "unknown":
                            client.execute({"kind": "future_query", "key": "k"})
                        elif operation == "batch_write":
                            client.batch_write([write])
                        else:
                            client.batch_hash_multi_set(["f"], [("k", [b"v"])])
                    self.assertEqual(opened.call_count, 1)
                    self.assertEqual(conn.request.call_count, 1)
                client.close()

    def test_shared_hash_reads_reconnect_without_changing_capabilities(self):
        for shared in (True, False):
            with self.subTest(shared=shared):
                client = TemporalStoreClient()
                client._shared_field_read_supported = None if shared else False
                body = (
                    wire_fixtures.get_response([[b"v"]])
                    if shared
                    else json.dumps(
                        {
                            "status": {"ok": True},
                            "responses": [ok({"kind": "values", "values": [encode_bytes(b"v")]})],
                        }
                    ).encode()
                )
                first, second = self.connection(body), self.connection(body)
                first.request.side_effect = BrokenPipeError("closed")
                with mock.patch("http.client.HTTPConnection", side_effect=[first, second]) as opened:
                    answer = client.batch_hash_multi_get(["k"], ["f"])
                    self.assertEqual(opened.call_count, 2)
                    self.assertEqual(first.request.call_args.args, second.request.call_args.args)
                    self.assertIs(first.request.call_args.kwargs["body"], second.request.call_args.kwargs["body"])
                self.assertEqual(answer, [[b"v"]] if shared else [[encode_bytes(b"v")]])
                self.assertIs(client._shared_field_read_supported, True if shared else False)
                client.close()

    def test_command_batches_recover_only_when_every_command_is_known_read_only(self):
        cases = (
            ({"kind": "feature_agg_query", "key": "k", "start_ms": 0, "end_ms": 10, "aggregator": "sum"}, 7),
            ({"kind": "common_exists", "key": "cache-metadata"}, 1),
        )
        for command, value in cases:
            with self.subTest(kind=command["kind"]):
                client = TemporalStoreClient()
                expected = {"kind": "integer", "value": value}
                envelope = {"status": {"ok": True}, "responses": [ok(expected)]}
                body = json.dumps(envelope).encode()
                first, second = self.connection(body), self.connection(body)
                first.request.side_effect = BrokenPipeError("closed")
                with mock.patch("http.client.HTTPConnection", side_effect=[first, second]) as opened:
                    self.assertEqual(client.batch_execute([command]), [expected])
                    self.assertEqual(opened.call_count, 2)
                    self.assertIs(first.request.call_args.kwargs["body"], second.request.call_args.kwargs["body"])
                client.close()

    def test_a_real_closed_keepalive_socket_is_replaced_before_the_next_read_returns(self):
        import http.server
        import socket
        import threading

        expected = {"kind": "bytes", "value": encode_bytes(b"value")}
        body = json.dumps(ok(expected)).encode()
        closed = threading.Event()

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                self.server.received.append(self.client_address)
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "keep-alive")
                self.end_headers()
                self.wfile.write(body)
                self.wfile.flush()
                if len(self.server.received) == 1:
                    self.close_connection = True
                    self.connection.shutdown(socket.SHUT_RDWR)
                    closed.set()

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.received = []
        worker = threading.Thread(target=lambda: server.serve_forever(poll_interval=0.01), daemon=True)
        worker.start()
        client = TemporalStoreClient(host="127.0.0.1", port=server.server_port, timeout_seconds=2)
        try:
            command = {"kind": "hash_get", "key": "k", "field": "f"}
            self.assertEqual(client.execute(command), expected)
            self.assertTrue(closed.wait(2))
            self.assertEqual(client.execute(command), expected)
            self.assertEqual(len(server.received), 2)
            self.assertNotEqual(server.received[0], server.received[1])
            self.assertEqual(len(client._all_connections), 1)
        finally:
            client.close()
            server.shutdown()
            server.server_close()
            worker.join(timeout=5)


class ConnectionLifetimeTest(unittest.TestCase):
    """`close()` must release connections opened on OTHER threads.

    This runs without a server on purpose: `http.client.HTTPConnection` does
    not connect when it is constructed, so the pooling and release logic can be
    exercised offline, which is the half that was wrong.
    """

    def test_close_releases_every_threads_connection_not_just_the_callers(self):
        import threading as _threading

        client = TemporalStoreClient(host="127.0.0.1", port=1)
        opened = []

        def open_one():
            opened.append(client._connection())

        threads = [_threading.Thread(target=open_one) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        # DENOMINATOR FIRST: four distinct connections really exist, or the
        # assertion below would pass over an empty population.
        self.assertEqual(len(opened), 4)
        self.assertEqual(len({id(c) for c in opened}), 4, "one connection per thread")
        self.assertEqual(len(client._all_connections), 4)

        # The closing thread is the main thread, which opened NONE of them --
        # exactly the case a per-thread-only close cannot handle.
        client.close()
        self.assertEqual(
            len(client._all_connections),
            0,
            "close() left connections registered; a per-thread close would "
            "have released only the caller's, and under the async path the "
            "caller never owns any",
        )
        for conn in opened:
            self.assertIsNone(conn.sock, "a registered connection was not closed")

    def test_close_is_idempotent_and_safe_from_a_thread_that_never_asked(self):
        client = TemporalStoreClient(host="127.0.0.1", port=1)
        client.close()
        client.close()
        self.assertEqual(len(client._all_connections), 0)

    def test_a_thread_reopens_after_a_close(self):
        # close() clears the per-thread slots, so the next call rebuilds rather
        # than handing back a closed socket.
        client = TemporalStoreClient(host="127.0.0.1", port=1)
        first = client._connection()
        client.close()
        second = client._connection()
        self.assertIsNot(first, second)
        self.assertEqual(len(client._all_connections), 1)
        client.close()


class PackageImportTest(unittest.TestCase):
    def test_importing_the_package_does_not_pull_feast_or_pydantic_in(self):
        """The lazy ``__init__`` is only real if nothing drags Feast in eagerly.

        Asserted in a subprocess on ``sys.modules``, not by checking that an
        import succeeds: the import would also succeed in an environment that
        happens to have Feast installed, which is most of them, so success
        proves nothing about the environments that do not.
        """
        import subprocess

        package_parent = os.path.dirname(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        )
        code = (
            "import sys;"
            "import feast_temporalstore_command as m;"
            "assert m.TemporalStoreClient is not None;"
            "assert m.decode_bytes([104]) == b'h';"
            "bad = sorted(n for n in sys.modules"
            " if n == 'feast' or n.startswith('feast.') or n == 'pydantic');"
            "print('EAGERLY_LOADED:' + ','.join(bad));"
            "sys.exit(1 if bad else 0)"
        )
        environment = dict(os.environ, PYTHONPATH=package_parent)
        completed = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            env=environment,
        )
        self.assertEqual(
            completed.returncode,
            0,
            "importing the package loaded Feast eagerly: "
            + completed.stdout
            + completed.stderr,
        )


@unittest.skipUnless(FEAST_AVAILABLE, "feast is not installed")
class OnlineStoreTest(unittest.TestCase):
    def test_wide_http_write_body_matches_generated_protobuf(self):
        from feast_temporalstore_command.table_client import _http_hash_write_body, pb

        variants = (
            (pb.HashBatchSetRequest, pb.HashBatchSetRow, {}),
            (
                pb.HashBatchTimestampRequest,
                pb.HashBatchTimestampRow,
                {"timestamp_field": "_ts"},
            ),
        )
        for request, row, extra in variants:
            for ttl in (None, 0, 3600):
                for size in (8, 2 * 1024 * 1024):
                    with self.subTest(request=request.DESCRIPTOR.name, ttl=ttl, size=size):
                        attrs = {"key": "wide", "values": [b"x" * size, b""]}
                        if extra:
                            attrs.update(timestamp_seconds=-1, timestamp_nanos=1000)
                        rows = [row(**attrs), row(**attrs)]
                        fields = {"shard_id": 1, "fields": ["first", "second"], "ttl_ms": ttl, **extra}
                        expected = request(rows=rows, **fields).SerializeToString()
                        body = _http_hash_write_body(request, rows, **fields)
                        self.assertEqual(len(body), len(expected))
                        if size > 8:
                            self.assertNotIsInstance(body, (bytes, bytearray))
                            self.assertEqual(b"".join(body), expected)
                            self.assertEqual(b"".join(body), expected)
                        else:
                            self.assertEqual(body, expected)

    """The commands the online store emits for a write and for a read."""

    def setUp(self):
        from datetime import datetime, timezone

        from feast import Entity, FeatureView, Field, FileSource, RepoConfig
        from feast.types import Int64

        from feast_temporalstore_command import TemporalStoreCommandOnlineStore

        self.datetime = datetime
        self.timezone = timezone
        self.config = RepoConfig(
            project="proj",
            provider="local",
            registry="/tmp/feast-temporalstore-test-registry.db",
            online_store={"type": "feast_temporalstore_command.TemporalStoreCommandOnlineStore"},
            entity_key_serialization_version=3,
        )
        source = FileSource(name="src", path="/tmp/none.parquet", timestamp_field="ts")
        self.entity = Entity(name="driver", join_keys=["driver_id"])
        self.view = FeatureView(
            name="stats",
            entities=[self.entity],
            schema=[Field(name="trips", dtype=Int64)],
            source=source,
        )
        self.store = TemporalStoreCommandOnlineStore()

    def _entity_key(self, driver_id: int):
        from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        return EntityKeyProto(
            join_keys=["driver_id"], entity_values=[ValueProto(int64_val=driver_id)]
        )

    def test_feast_can_await_online_store_close(self):
        import asyncio

        client = mock.Mock(aclose=mock.AsyncMock())
        self.store._client = client

        async def shutdown():
            await self.store.close()
            await self.store.close()

        asyncio.run(shutdown())
        client.aclose.assert_awaited_once()
        client.close.assert_not_called()
        self.assertIsNone(self.store._client)

    def _install(self, answers=None, client=None):
        client = client or RecordingClient(answers)
        self.store._client = client
        self.store._client_signature = (
            self.config.online_store.host,
            self.config.online_store.port,
            self.config.online_store.shard_id,
            self.config.online_store.timeout_seconds,
            self.config.online_store.max_batch_commands,
            self.config.online_store.max_batch_request_bytes,
            self.config.online_store.max_write_batch_commands,
            self.config.online_store.max_async_read_batches,
        )
        return client

    def test_async_batch_concurrency_rebuilds_the_cached_client(self):
        original = self._install()
        self.config.online_store.max_async_read_batches = 2
        with mock.patch.object(original, "close") as closed:
            client = self.store._get_client(self.config)
        self.assertIsNot(client, original)
        self.assertEqual(client.max_async_read_batches, 2)
        closed.assert_called_once_with()
        client.close()

    def test_async_batch_command_limit_keeps_sync_grouping_and_rebuilds_the_client(self):
        self.config.online_store.max_batch_commands = 4
        original = self._install()
        self.config.online_store.max_async_read_batch_commands = 2
        with mock.patch.object(original, "close") as closed:
            client = self.store._get_client(self.config)
        closed.assert_called_once_with()
        keys = ["a", "b", "c", "d", "e"]

        async def read(group):
            return [request.key for request in group]

        try:
            self.assertFalse(self.store._projection_spans_batches(client, keys[:4], ["value"]))
            self.assertTrue(self.store._projection_spans_batches(client, keys[:4], ["value"], async_read=True))
            self.assertEqual([len(group) for group in client._projection_groups(keys, ["value"])], [4, 1])
            with mock.patch.object(client, "_read_projection_async", side_effect=read) as read_group:
                self.assertEqual(asyncio.run(client.batch_hash_multi_get_async(keys, ["value"])), keys)
            self.assertEqual([len(call.args[0]) for call in read_group.call_args_list], [2, 2, 1])
        finally:
            client.close()

    def _timestamp_client(self):
        from google.protobuf.timestamp_pb2 import Timestamp

        class TimestampClient(RecordingClient):
            def __init__(self):
                super().__init__()
                self.current = {}
                self.conditional_calls = []
                self.before_conditional = None

            def batch_hash_multi_get(self, keys, fields):
                self.shared_reads.append((list(keys), list(fields)))
                return [[self.current.get(key)] for key in keys]

            def batch_hash_timestamp_set(
                self, fields, timestamp_field, rows, request_upper_bound=None, ttl_ms=None
            ):
                self.conditional_calls.append((list(fields), list(rows), ttl_ms))
                if self.before_conditional is not None:
                    self.before_conditional()
                applied = 0
                for key, seconds, nanos, values in rows:
                    raw = self.current.get(key)
                    if raw is not None:
                        stored = Timestamp.FromString(raw)
                        if (seconds, nanos) <= (stored.seconds, stored.nanos):
                            continue
                    self.current[key] = values[fields.index(timestamp_field)]
                    applied += 1
                return applied, len(rows) - applied

            def batch_hash_multi_set(self, *args, **kwargs):
                raise AssertionError("survivors must retain their atomic timestamp guard")

        return self._install(client=TimestampClient())

    def test_materialization_selects_interleaved_rows_unless_explicitly_disabled(self):
        class NativeClient(RecordingClient):
            def __init__(self):
                super().__init__()
                self._interleaved_conditional_write_supported = None
                self._conditional_shared_field_write_supported = None
            def _request_encoded(self, path, body, content_type="application/json"):
                document, answer = wire_fixtures.acknowledge(path, body)
                self.sent.append((path, document))
                return answer
        for enabled in [True, False]:
            client = self._install(client=NativeClient())
            self.config.online_store.interleave_materialization = enabled
            self.store.online_write_batch(self.config, self.view, self._timestamp_rows(20, range(1)), None)
            self.assertEqual(len(client.sent), 1)
            expected = wire_fixtures.INTERLEAVED_ROUTE if enabled else wire_fixtures.TIMESTAMP_ROUTE
            self.assertEqual(client.sent[0][0], expected)

    def _timestamp_rows(self, seconds, ids=range(8), value=None):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        return [
            (self._entity_key(i), {"trips": value if value is not None else ValueProto(int64_val=i)},
             self.datetime.fromtimestamp(seconds, self.timezone.utc), None)
            for i in ids
        ]

    def test_latest_row_timestamp_bytes_are_reused_only_within_each_batch(self):
        from google.protobuf.timestamp_pb2 import Timestamp

        client = self._timestamp_client()
        serializations = []

        class CountedTimestamp:
            def __init__(self, **kwargs):
                self.proto = Timestamp(**kwargs)

            def __getattr__(self, name):
                return getattr(self.proto, name)

            def SerializeToString(self):
                serializations.append((self.proto.seconds, self.proto.nanos))
                return self.proto.SerializeToString()

        with mock.patch("feast_temporalstore_command.online_store.Timestamp", CountedTimestamp):
            self.store.online_write_batch(self.config, self.view, self._timestamp_rows(20), None)
            self.assertEqual(serializations, [(20, 0)])
            self.store.online_write_batch(self.config, self.view, self._timestamp_rows(30), None)
            self.assertEqual(serializations, [(20, 0), (30, 0)])
        self.assertEqual(len(client.current), 8)
        self.assertTrue(all(Timestamp.FromString(raw).seconds == 30 for raw in client.current.values()))

    def test_prepared_rows_preserve_proto_bytes_and_newest_duplicate_values(self):
        from datetime import timedelta
        from google.protobuf.timestamp_pb2 import Timestamp
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        client = self._timestamp_client()
        base = self.datetime.fromtimestamp(20, self.timezone.utc)
        unknown = ValueProto.FromString(b"\xf8\x07\x01")
        values = [ValueProto(bytes_val=b""), ValueProto(int64_val=-1), unknown,
                  ValueProto(), ValueProto(int32_val=0)]
        rows = [(self._entity_key(index), {"trips": value},
                 base + timedelta(microseconds=index), None)
                for index, value in enumerate(values)]
        newest = ValueProto(bytes_val=b"newest")
        rows.append((self._entity_key(1), {"trips": newest}, base + timedelta(seconds=1), None))
        self.store.online_write_batch(self.config, self.view, rows, None)
        fields, prepared, _ttl = client.conditional_calls[-1]
        self.assertEqual(fields, ["_ts:stats", "stats:trips"])
        self.assertEqual(len(prepared), len(values))
        for index, (key, seconds, nanos, encoded) in enumerate(prepared):
            expected = newest if index == 1 else values[index]
            self.assertEqual(key, self.store._entity_hash_key(self.config, self._entity_key(index)))
            self.assertEqual(encoded[1], expected.SerializeToString())
            self.assertEqual(encoded[0], Timestamp(seconds=seconds, nanos=nanos).SerializeToString())

    def _train_timestamp_prefetch(self, client):
        for seconds in (20, 10):
            self.store.online_write_batch(
                self.config, self.view, self._timestamp_rows(seconds), None
            )
        self.assertTrue(client.timestamp_prefetch_preferred())

    def test_adaptive_stale_batch_avoids_feature_serialization_and_payload_write(self):
        client = self._timestamp_client()
        self._train_timestamp_prefetch(client)
        self.assertEqual(client.shared_reads, [])
        self.assertEqual(len(client.conditional_calls), 2)

        class UnserializableValue:
            def SerializeToString(self):
                raise AssertionError("stale feature must not be serialized")

        progress = []
        self.store.online_write_batch(
            self.config, self.view, self._timestamp_rows(10, value=UnserializableValue()),
            progress.append,
        )
        self.assertEqual(sum(progress), 8)
        self.assertEqual(len(client.conditional_calls), 2)
        self.assertEqual(len(client.shared_reads), 1)
        self.assertEqual(client.shared_reads[0][1], ["_ts:stats"])

    def test_materialization_encodes_subseconds_before_epoch_with_timezone_offset(self):
        from datetime import datetime, timedelta, timezone
        from google.protobuf.timestamp_pb2 import Timestamp

        client = self._timestamp_client()
        value = self._timestamp_rows(1)[0][1]["trips"]
        when = datetime(1970, 1, 1, 0, 59, 59, 123456, tzinfo=timezone(timedelta(hours=1)))
        keys = [self._entity_key(1), self._entity_key(2)]
        self.store.online_write_batch(
            self.config, self.view, [(key, {"trips": value}, when, None) for key in keys], None
        )
        _, rows, _ = client.conditional_calls[0]
        self.assertEqual([(seconds, nanos) for _, seconds, nanos, _ in rows], [(-1, 123456000)] * 2)
        expected = Timestamp()
        expected.FromDatetime(when)
        self.assertEqual(list(client.current.values()), [expected.SerializeToString()] * 2)

    def test_adaptive_survivors_remain_atomic_and_ttl_is_preserved(self):
        from google.protobuf.timestamp_pb2 import Timestamp

        client = self._timestamp_client()
        self.config.online_store.key_ttl_seconds = 90
        self._train_timestamp_prefetch(client)

        def newer_concurrent_write():
            client.current.update({key: Timestamp(seconds=40).SerializeToString()
                                   for key in client.current})

        client.before_conditional = newer_concurrent_write
        self.store.online_write_batch(self.config, self.view, self._timestamp_rows(30), None)
        self.assertTrue(all(Timestamp.FromString(v).seconds == 40 for v in client.current.values()))
        self.assertTrue(client.timestamp_prefetch_preferred())
        client.before_conditional = None
        self.store.online_write_batch(self.config, self.view, self._timestamp_rows(50), None)
        self.assertFalse(client.timestamp_prefetch_preferred())
        reads = len(client.shared_reads)
        self.store.online_write_batch(self.config, self.view, self._timestamp_rows(60), None)
        self.assertEqual(len(client.shared_reads), reads)
        self.assertTrue(all(call[2] == 90_000 for call in client.conditional_calls))

    def test_adaptive_does_not_cache_timestamps_across_delete_or_expiry(self):
        from google.protobuf.timestamp_pb2 import Timestamp

        client = self._timestamp_client()
        self._train_timestamp_prefetch(client)
        client.current.clear()
        self.store.online_write_batch(self.config, self.view, self._timestamp_rows(10), None)
        self.assertEqual(len(client.current), 8)
        self.assertTrue(all(Timestamp.FromString(v).seconds == 10 for v in client.current.values()))
        self.assertFalse(client.timestamp_prefetch_preferred())

    def test_adaptive_counts_unique_keys_instead_of_local_duplicates(self):
        client = self._timestamp_client()
        self._train_timestamp_prefetch(client)
        rows = self._timestamp_rows(10, ids=range(6)) * 20
        rows += self._timestamp_rows(30, ids=range(6, 8)) * 20
        self.store.online_write_batch(self.config, self.view, rows, None)
        self.assertEqual(len(client.conditional_calls[-1][1]), 2)
        self.assertTrue(client.timestamp_prefetch_preferred())
        self.store.online_write_batch(self.config, self.view, self._timestamp_rows(40), None)
        self.assertFalse(client.timestamp_prefetch_preferred())
        client.shared_reads.clear()
        rows = self._timestamp_rows(10, ids=[0]) * 20
        self.store.online_write_batch(self.config, self.view, rows, None)
        self.assertFalse(client.timestamp_prefetch_preferred())
        self.assertEqual(client.shared_reads, [])

    def test_adaptive_handles_epoch_zero_and_negative_event_times(self):
        from google.protobuf.timestamp_pb2 import Timestamp

        client = self._timestamp_client()
        client.observe_timestamp_dedup(8, 8)
        for i, seconds in ((0, 0), (1, -10)):
            key = self.store._entity_hash_key(self.config, self._entity_key(i))
            client.current[key] = Timestamp(seconds=seconds).SerializeToString()
        rows = self._timestamp_rows(0, ids=[0]) + self._timestamp_rows(-20, ids=[1])
        rows += self._timestamp_rows(-5, ids=[2]) + self._timestamp_rows(-10, ids=[2])
        rows += self._timestamp_rows(-4, ids=[3]) + self._timestamp_rows(-3, ids=[3])
        self.store.online_write_batch(self.config, self.view, rows, None)
        self.assertEqual([r[1] for r in client.conditional_calls[-1][1]], [-5, -3])

    def test_adaptive_opt_out_and_augmented_paths_preserve_routing(self):
        client = self._timestamp_client()
        client.observe_timestamp_dedup(8, 8)
        self.config.online_store.adaptive_timestamp_prefetch = False
        self.store.online_write_batch(self.config, self.view, self._timestamp_rows(20), None)
        self.assertEqual(client.shared_reads, [])
        self.assertEqual(len(client.conditional_calls), 1)

        for option in ("skip_dedup", "write_feature_history", "track_keys_for_teardown"):
            with self.subTest(option=option):
                client = self._install()
                self.config.online_store.adaptive_timestamp_prefetch = True
                for setting in ("skip_dedup", "write_feature_history", "track_keys_for_teardown"):
                    setattr(self.config.online_store, setting, setting == option)
                client.timestamp_prefetch_preferred = mock.Mock(side_effect=AssertionError("ineligible"))
                self.store.online_write_batch(self.config, self.view, self._timestamp_rows(20), None)
                client.timestamp_prefetch_preferred.assert_not_called()
                self.assertEqual(len(client.shared_reads), 0 if option == "skip_dedup" else 1)

    def test_fallback_timestamp_reads_distinguish_missing_from_epoch_zero(self):
        client = self._install(answers=[{
            "status": {"ok": True},
            "responses": [ok({"kind": "values", "values": [[]]}),
                          ok({"kind": "values", "values": [None]})],
        }])
        rows = self._timestamp_rows(-5, ids=[0, 1])
        self.store.online_write_batch(self.config, self.view, rows, None)
        commands = client.sent[-1][1]["commands"]
        self.assertEqual(len(commands), 1)
        self.assertEqual(commands[0]["key"], self.store._entity_hash_key(self.config, self._entity_key(1)))

    def _install_tracking(self, members_by_key=None, legacy_members=None):
        client = self._install()
        client.tracking_members = dict(members_by_key or {})
        if legacy_members:
            legacy_key = self.store._teardown_set_key(self.config, "stats")
            client.tracking_members[legacy_key] = list(legacy_members)
        return client

    def test_a_write_shares_fields_across_rows_in_one_round_trip(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        client = self._install()
        self.config.online_store.skip_dedup = True
        now = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        rows = [
            (self._entity_key(i), {"trips": ValueProto(int64_val=i)}, now, None)
            for i in range(3)
        ]
        self.store.online_write_batch(self.config, self.view, rows, None)

        self.assertEqual(len(client.shared_writes), 1)
        shared_fields, shared_rows = client.shared_writes[0]
        self.assertEqual(shared_fields, ["_ts:stats", "stats:trips"])
        self.assertEqual([key for key, _values in shared_rows], [
            self.store._entity_hash_key(self.config, self._entity_key(i)) for i in range(3)
        ])
        self.assertEqual(len(client.sent), 1, "a write should be ONE round trip")
        path, document = client.sent[0]
        self.assertEqual(path, "/batch_write")
        commands = document["commands"]
        self.assertEqual(len(commands), 3)
        self.assertTrue(all(c["kind"] == "hash_multi_set" for c in commands))
        fields = dict(commands[0]["entries"])
        self.assertIn("_ts:stats", fields)
        self.assertIn("stats:trips", fields)

    def test_ttl_rows_use_one_shared_field_write(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        class PackedTtlClient(RecordingClient):
            def __init__(self):
                super().__init__()
                self._shared_field_ttl_write_supported = None

            def _request_encoded(  # type: ignore[override]
                self, path, body, content_type="application/json"
            ):
                document, answer = wire_fixtures.acknowledge(path, body)
                self.sent.append((path, document))
                return answer

        client = self._install(client=PackedTtlClient())
        self.config.online_store.skip_dedup = True
        self.config.online_store.key_ttl_seconds = 90
        now = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        rows = [
            (self._entity_key(i), {"trips": ValueProto(int64_val=i)}, now, None)
            for i in range(3)
        ]

        self.store.online_write_batch(self.config, self.view, rows, None)

        self.assertEqual(len(client.sent), 1)
        path, document = client.sent[0]
        self.assertEqual(path, wire_fixtures.SET_ROUTE)
        self.assertEqual(document["ttl_ms"], 90_000)
        self.assertEqual(len(document["rows"]), 3)

    def test_mixed_feature_layouts_keep_the_regular_write_batch(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        client = self._install()
        self.config.online_store.skip_dedup = True
        now = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        rows = [
            (self._entity_key(1), {"trips": ValueProto(int64_val=1)}, now, None),
            (self._entity_key(2), {"fares": ValueProto(int64_val=2)}, now, None),
        ]

        self.store.online_write_batch(self.config, self.view, rows, None)

        self.assertEqual(client.shared_writes, [])
        self.assertEqual(len(client.sent), 1)
        self.assertEqual(
            [command["kind"] for command in client.sent[0][1]["commands"]],
            ["hash_multi_set", "hash_multi_set"],
        )

    def test_mixed_feature_layouts_carry_ttl_without_expiry_commands(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        client = self._install()
        self.config.online_store.skip_dedup = True
        self.config.online_store.key_ttl_seconds = 90
        now = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        rows = [
            (self._entity_key(1), {"trips": ValueProto(int64_val=1)}, now, None),
            (self._entity_key(2), {"fares": ValueProto(int64_val=2)}, now, None),
        ]

        self.store.online_write_batch(self.config, self.view, rows, None)

        commands = client.sent[0][1]["commands"]
        self.assertEqual(
            [command["kind"] for command in commands],
            ["hash_multi_set_with_ttl", "hash_multi_set_with_ttl"],
        )
        self.assertEqual([command["ttl_ms"] for command in commands], [90_000, 90_000])

    def test_history_serializes_each_entity_and_value_once(self):
        class CountingValue:
            def __init__(self, number):
                self.int64_val = number
                self.serialize_calls = 0

            def SerializeToString(self):
                self.serialize_calls += 1
                return str(self.int64_val).encode("ascii")

            def WhichOneof(self, _name):
                return "int64_val"

        client = self._install()
        self.config.online_store.skip_dedup = True
        self.config.online_store.write_feature_history = True
        values = {"trips": CountingValue(7), "fares": CountingValue(11)}
        now = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        with mock.patch.object(
            self.store, "_entity_key_hex", wraps=self.store._entity_key_hex
        ) as encode_key:
            self.store.online_write_batch(
                self.config,
                self.view,
                [(self._entity_key(1), values, now, None)],
                None,
            )

        self.assertEqual(encode_key.call_count, 1)
        self.assertTrue(all(value.serialize_calls == 1 for value in values.values()))
        self.assertEqual(client.shared_writes, [])
        self.assertEqual(len(client.sent[0][1]["commands"]), 5)

    def test_a_write_without_skip_dedup_reads_only_the_timestamp_field(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        client = self._install(
            [
                {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "responses": [ok({"kind": "values", "values": [None]})],
                },
                {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "applied": 1,
                    "errors": [],
                },
            ]
        )
        self.config.online_store.skip_dedup = False
        now = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        self.store.online_write_batch(
            self.config,
            self.view,
            [(self._entity_key(1), {"trips": ValueProto(int64_val=1)}, now, None)],
            None,
        )
        self.assertEqual(len(client.sent), 2, "dedup costs one extra round trip, not N")
        read_commands = client.sent[0][1]["commands"]
        self.assertEqual(read_commands[0]["fields"], ["_ts:stats"])
        self.assertEqual(client.shared_reads[0][1], ["_ts:stats"])

    def test_ttl_write_falls_back_to_timestamp_read_and_combined_write(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        client = self._install(
            [
                {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "responses": [ok({"kind": "values", "values": [None]})],
                },
                {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "applied": 1,
                    "errors": [],
                },
            ]
        )
        self.config.online_store.skip_dedup = False
        self.config.online_store.key_ttl_seconds = 90
        now = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)

        self.store.online_write_batch(
            self.config,
            self.view,
            [(self._entity_key(1), {"trips": ValueProto(int64_val=1)}, now, None)],
            None,
        )

        self.assertEqual(len(client.sent), 2)
        self.assertEqual(client.shared_reads[0][1], ["_ts:stats"])
        self.assertEqual(
            [command["kind"] for command in client.sent[1][1]["commands"]],
            ["hash_multi_set_with_ttl"],
        )
        self.assertEqual(client.sent[1][1]["commands"][0]["ttl_ms"], 90_000)

    def test_default_write_uses_one_atomic_timestamp_request(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        class ConditionalRecordingClient(RecordingClient):
            def __init__(self):
                super().__init__()
                self._conditional_shared_field_write_supported = None
                self._conditional_shared_field_ttl_write_supported = None

            def _request_encoded(  # type: ignore[override]
                self, path, body, content_type="application/json"
            ):
                document, answer = wire_fixtures.acknowledge(path, body)
                self.sent.append((path, document))
                return answer

        client = self._install(client=ConditionalRecordingClient())
        self.config.online_store.skip_dedup = False
        now = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        self.store.online_write_batch(
            self.config,
            self.view,
            [(self._entity_key(1), {"trips": ValueProto(int64_val=1)}, now, None)],
            None,
        )

        self.assertEqual(client.shared_reads, [])
        self.assertEqual(len(client.sent), 1)
        path, document = client.sent[0]
        self.assertEqual(path, wire_fixtures.TIMESTAMP_ROUTE)
        self.assertEqual(document["timestamp_field"], "_ts:stats")
        self.assertEqual(len(document["rows"]), 1)

    def test_ttl_write_uses_one_atomic_timestamp_request(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        class ConditionalRecordingClient(RecordingClient):
            def __init__(self):
                super().__init__()
                self._conditional_shared_field_write_supported = None
                self._conditional_shared_field_ttl_write_supported = None

            def _request_encoded(  # type: ignore[override]
                self, path, body, content_type="application/json"
            ):
                document, answer = wire_fixtures.acknowledge(path, body)
                self.sent.append((path, document))
                return answer

        client = self._install(client=ConditionalRecordingClient())
        self.config.online_store.skip_dedup = False
        self.config.online_store.key_ttl_seconds = 90
        now = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        self.store.online_write_batch(
            self.config,
            self.view,
            [(self._entity_key(1), {"trips": ValueProto(int64_val=1)}, now, None)],
            None,
        )

        self.assertEqual(client.shared_reads, [])
        self.assertEqual(len(client.sent), 1)
        path, document = client.sent[0]
        self.assertEqual(path, wire_fixtures.TIMESTAMP_ROUTE)
        self.assertEqual(document["ttl_ms"], 90_000)
        self.assertEqual(len(document["rows"]), 1)

    def test_default_write_prepares_each_feature_field_once_per_batch(self):
        from unittest import mock

        from feast.protos.feast.types.Value_pb2 import Value as ValueProto
        import feast_temporalstore_command.online_store as online_store_module

        class ConditionalRowsClient(RecordingClient):
            def __init__(self):
                super().__init__()
                self.rows = None
                self.fields = None

            def batch_hash_timestamp_set(  # type: ignore[override]
                self, fields, timestamp_field, rows, request_upper_bound=None
            ):
                self.fields = list(fields)
                self.rows = list(rows)
                return len(rows), 0

        client = self._install(client=ConditionalRowsClient())
        self.config.online_store.skip_dedup = False
        now = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        rows = [
            (
                self._entity_key(index),
                {
                    "trips": ValueProto(int64_val=index),
                    "fares": ValueProto(int64_val=index * 2),
                },
                now,
                None,
            )
            for index in range(64)
        ]

        with mock.patch.object(
            online_store_module,
            "_feature_field",
            wraps=online_store_module._feature_field,
        ) as feature_field:
            self.store.online_write_batch(self.config, self.view, rows, None)

        self.assertEqual(feature_field.call_count, 2)
        self.assertEqual(client.fields, ["_ts:stats", "stats:trips", "stats:fares"])
        self.assertEqual(len(client.rows), len(rows))
        self.assertTrue(all(len(row[3]) == 3 for row in client.rows))

    def test_repeated_event_times_share_one_epoch_conversion(self):
        from datetime import timedelta

        from feast.protos.feast.types.Value_pb2 import Value as ValueProto
        import feast_temporalstore_command.online_store as online_store_module

        class ConditionalRowsClient(RecordingClient):
            def batch_hash_timestamp_set(  # type: ignore[override]
                self, fields, timestamp_field, rows, request_upper_bound=None
            ):
                self.rows = list(rows)
                return len(rows), 0

        client = self._install(client=ConditionalRowsClient())
        first = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        second = first + timedelta(seconds=1)
        rows = [
            (self._entity_key(i), {"trips": ValueProto(int64_val=i)}, event_time, None)
            for i, event_time in enumerate((first, first.replace(), second, second.replace()))
        ]
        with mock.patch.object(
            online_store_module, "_write_timestamp_parts", wraps=online_store_module._write_timestamp_parts
        ) as convert:
            self.store.online_write_batch(self.config, self.view, rows, None)

        self.assertEqual(convert.call_count, 2)
        self.assertEqual(
            [row[1] for row in client.rows],
            [
                int(first.timestamp()),
                int(first.timestamp()),
                int(second.timestamp()),
                int(second.timestamp()),
            ],
        )

    def test_precomputed_vector_write_omits_the_unused_timestamp(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        class PrecomputedWriteClient(RecordingClient):
            def batch_hash_multi_set(  # type: ignore[override]
                self, fields, rows, request_upper_bound=None
            ):
                self.shared_writes.append((list(fields), list(rows)))
                self.request_upper_bound = request_upper_bound

        client = self._install(client=PrecomputedWriteClient())
        entity_key = self._entity_key(7)
        for data in (b"", b"packed-features", bytes(127), bytes(128), bytes(16384)):
            with self.subTest(length=len(data)):
                client.shared_writes.clear()
                self.store.write_precomputed_vector(
                    self.config, "ranking", "serving", entity_key, data,
                )
                self.assertEqual(len(client.shared_writes), 1)
                fields, rows = client.shared_writes[0]
                self.assertEqual(fields, ["__precomputed__ranking:vector"])
                self.assertEqual(len(rows), 1)
                self.assertTrue(rows[0][0].endswith(":serving"))
                encoded = rows[0][1][0]
                self.assertEqual(encoded, ValueProto(bytes_val=data).SerializeToString())
                self.assertGreater(client.request_upper_bound, len(encoded))

    def test_precomputed_vector_read_deduplicates_entities_and_skips_row_decode(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        first = ValueProto(bytes_val=b"first").SerializeToString()

        class PrecomputedReadClient(RecordingClient):
            def batch_hash_multi_get(self, keys, fields):  # type: ignore[override]
                self.shared_reads.append((list(keys), list(fields)))
                return [[first], [None]]

        client = self._install(client=PrecomputedReadClient())
        one = self._entity_key(1)
        two = self._entity_key(2)
        equivalent_one = self._entity_key(1)
        with mock.patch.object(self.store, "_precomputed_hash_key",
                               wraps=self.store._precomputed_hash_key) as encode:
            values = self.store.read_precomputed_vectors(
                self.config, "ranking", "serving", [one, one, two, equivalent_one, one, one]
            )
        self.assertEqual(encode.call_count, 4)
        self.assertEqual(values, [b"first", b"first", None, b"first", b"first", b"first"])
        self.assertEqual(len(client.shared_reads), 1)
        keys, fields = client.shared_reads[0]
        self.assertEqual(len(keys), 2)
        self.assertTrue(all(key.endswith(":serving") for key in keys))
        self.assertEqual(fields, ["__precomputed__ranking:vector"])

    def test_precomputed_vector_decode_preserves_protobuf_oneof_semantics(self):
        from google.protobuf.message import DecodeError
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto
        from feast_temporalstore_command.online_store import _decode_precomputed_vector

        encoded = ValueProto(bytes_val=b"vector").SerializeToString()
        other = ValueProto(int64_val=5).SerializeToString()
        for size in (0, 127, 128, 4096, 16383, 16384):
            with self.subTest(size=size):
                payload = b"x" * size
                self.assertEqual(_decode_precomputed_vector(ValueProto(bytes_val=payload).SerializeToString()), payload)
        self.assertEqual(_decode_precomputed_vector(other + encoded), b"vector")
        self.assertIsNone(_decode_precomputed_vector(encoded + other))
        self.assertIsNone(_decode_precomputed_vector(b""))
        with self.assertRaises(DecodeError):
            _decode_precomputed_vector(encoded[:-1])

    def test_repeated_entity_writes_share_one_timestamp_read(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        client = self._install()
        self.config.online_store.skip_dedup = False
        older = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        newer = self.datetime(2026, 2, 1, tzinfo=self.timezone.utc)
        self.store.online_write_batch(
            self.config,
            self.view,
            [
                (
                    self._entity_key(1),
                    {"trips": ValueProto(int64_val=1)},
                    older,
                    None,
                ),
                (
                    self._entity_key(1),
                    {"trips": ValueProto(int64_val=2)},
                    newer,
                    None,
                ),
            ],
            None,
        )

        read_commands = client.sent[0][1]["commands"]
        self.assertEqual(len(read_commands), 1)
        write_commands = client.sent[1][1]["commands"]
        self.assertEqual(len(write_commands), 1)
        self.assertEqual(
            dict(write_commands[0]["entries"])["stats:trips"],
            encode_bytes(ValueProto(int64_val=2).SerializeToString()),
        )

    def test_a_stale_row_is_not_written_over_a_newer_stored_value(self):
        from google.protobuf.timestamp_pb2 import Timestamp

        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        stored = Timestamp()
        stored.FromDatetime(self.datetime(2026, 6, 1, tzinfo=self.timezone.utc))
        client = self._install(
            [
                {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "responses": [
                        ok(
                            {
                                "kind": "values",
                                "values": [list(stored.SerializeToString())],
                            }
                        )
                    ],
                }
            ]
        )
        self.config.online_store.skip_dedup = False
        older = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        self.store.online_write_batch(
            self.config,
            self.view,
            [(self._entity_key(1), {"trips": ValueProto(int64_val=1)}, older, None)],
            None,
        )
        # The read happened; no write followed it.
        self.assertEqual(len(client.sent), 1)

    def test_two_rows_sharing_an_entity_key_keep_the_newer_one(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        client = self._install()
        self.config.online_store.skip_dedup = True
        older = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        newer = self.datetime(2026, 2, 1, tzinfo=self.timezone.utc)
        key = self._entity_key(7)
        self.store.online_write_batch(
            self.config,
            self.view,
            [
                (key, {"trips": ValueProto(int64_val=1)}, newer, None),
                (key, {"trips": ValueProto(int64_val=2)}, older, None),
            ],
            None,
        )
        commands = client.sent[0][1]["commands"]
        self.assertEqual(
            len(commands), 1, "the older of two rows on one key must not be written"
        )
        self.assertEqual(
            dict(commands[0]["entries"])["stats:trips"],
            encode_bytes(ValueProto(int64_val=1).SerializeToString()),
        )

    def test_latest_only_writes_serialize_only_the_winning_row(self):
        class CountingValue:
            def __init__(self, number):
                self.number = number
                self.serialize_calls = 0

            def SerializeToString(self):
                self.serialize_calls += 1
                return str(self.number).encode("ascii")

        client = self._install()
        self.config.online_store.skip_dedup = True
        self.config.online_store.write_feature_history = False
        values = [CountingValue(number) for number in (1, 2, 3)]
        base = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        self.store.online_write_batch(
            self.config,
            self.view,
            [
                (
                    self._entity_key(1),
                    {"trips": value},
                    base.replace(month=index + 1),
                    None,
                )
                for index, value in enumerate(values)
            ],
            None,
        )

        self.assertEqual([value.serialize_calls for value in values], [0, 0, 1])
        commands = client.sent[0][1]["commands"]
        self.assertEqual(len(commands), 1)
        self.assertEqual(dict(commands[0]["entries"])["stats:trips"], encode_bytes(b"3"))

    def test_a_read_is_one_round_trip_and_answers_positionally(self):
        from google.protobuf.timestamp_pb2 import Timestamp

        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        event = Timestamp()
        event.FromDatetime(self.datetime(2026, 3, 4, tzinfo=self.timezone.utc))
        present = ok(
            {
                "kind": "values",
                "values": [
                    list(ValueProto(int64_val=42).SerializeToString()),
                    list(event.SerializeToString()),
                ],
            }
        )
        absent = ok({"kind": "values", "values": [None, None]})
        client = self._install(
            [
                {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "responses": [present, absent],
                }
            ]
        )
        results = self.store.online_read(
            self.config, self.view, [self._entity_key(1), self._entity_key(2)], ["trips"]
        )
        self.assertEqual(len(client.sent), 1, "a read over N entities is ONE round trip")
        self.assertEqual(client.shared_reads[0][1], ["stats:trips", "_ts:stats"])
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0][1]["trips"].int64_val, 42)
        # An entity that was never written must read as (None, None), not as a
        # dict of empty values.
        self.assertEqual(results[1], (None, None))

    def test_direct_read_collapses_repeated_feature_names(self):
        from google.protobuf.timestamp_pb2 import Timestamp

        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        event = Timestamp()
        event.FromDatetime(self.datetime(2026, 3, 4, tzinfo=self.timezone.utc))
        present = ok(
            {
                "kind": "values",
                "values": [
                    list(ValueProto(int64_val=42).SerializeToString()),
                    list(event.SerializeToString()),
                ],
            }
        )
        client = self._install(
            [
                {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "responses": [present],
                }
            ]
        )

        result = self.store.online_read(
            self.config,
            self.view,
            [self._entity_key(1)],
            ["trips", "trips", "trips"],
        )

        self.assertEqual(client.shared_reads[0][1], ["stats:trips", "_ts:stats"])
        self.assertEqual(result[0][1]["trips"].int64_val, 42)

    def test_versioned_reads_use_the_versioned_field_namespace(self):
        self.config.registry.enable_online_feature_view_versioning = True
        self.view.projection.version_tag = 7
        client = self._install()

        self.assertTrue(self.store._is_versioned_read_supported())
        self.store._check_versioned_read_support([(self.view, ["trips"])])
        self.store.online_read(
            self.config, self.view, [self._entity_key(1)], ["trips"]
        )

        self.assertEqual(
            client.shared_reads[0][1],
            ["stats_v7:trips", "_ts:stats_v7"],
        )

    def test_repeated_entity_reads_share_one_hash_command(self):
        from google.protobuf.timestamp_pb2 import Timestamp

        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        event = Timestamp()
        event.FromDatetime(self.datetime(2026, 3, 4, tzinfo=self.timezone.utc))
        present = ok(
            {
                "kind": "values",
                "values": [
                    list(ValueProto(int64_val=42).SerializeToString()),
                    list(event.SerializeToString()),
                ],
            }
        )
        client = self._install(
            [
                {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "responses": [present],
                }
            ]
        )
        entity_key = self._entity_key(1)
        with mock.patch.object(
            self.store,
            "_decode_online_response",
            wraps=self.store._decode_online_response,
        ) as decode_online_response:
            results = self.store.online_read(
                self.config,
                self.view,
                [entity_key, self._entity_key(1), entity_key],
                ["trips"],
            )

        commands = client.sent[0][1]["commands"]
        self.assertEqual(len(commands), 1)
        self.assertEqual(
            decode_online_response.call_count,
            1,
            "one unique stored row should be decoded once",
        )
        self.assertEqual([row[1]["trips"].int64_val for row in results], [42, 42, 42])
        self.assertEqual(
            len({id(row[1]["trips"]) for row in results}),
            3,
            "repeated positions must not share mutable protobuf messages",
        )

    def test_single_integer_entity_keys_keep_feasts_wire_bytes(self):
        from feast.infra.key_encoding_utils import serialize_entity_key
        from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        for name in ("id", "driver_id", "long_join_key_name"):
            for number in (-(1 << 63), -1, 0, 1, (1 << 63) - 1):
                key = EntityKeyProto(
                    join_keys=[name], entity_values=[ValueProto(int64_val=number)]
                )
                self.assertEqual(
                    self.store._entity_key_hex(self.config, key),
                    serialize_entity_key(key, entity_key_serialization_version=3).hex(),
                )

    def test_other_entity_key_shapes_use_feasts_encoder(self):
        from feast.protos.feast.types.EntityKey_pb2 import EntityKey as EntityKeyProto
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto
        import feast_temporalstore_command.online_store as online_store_module

        integer_key = self._entity_key(7)
        non_integer_key = EntityKeyProto(
            join_keys=["driver_id"], entity_values=[ValueProto(string_val="seven")]
        )
        multi_key = EntityKeyProto(
            join_keys=["driver_id", "region"],
            entity_values=[ValueProto(int64_val=7), ValueProto(string_val="west")],
        )
        online_store_module._single_entity_prefix("driver_id")
        original = online_store_module.serialize_entity_key
        with mock.patch.object(
            online_store_module, "serialize_entity_key", wraps=original
        ) as encode:
            self.store._entity_key_hex(self.config, integer_key)
            self.assertEqual(encode.call_count, 0)
            self.store._entity_key_hex(self.config, non_integer_key)
            self.store._entity_key_hex(self.config, multi_key)
            self.config.entity_key_serialization_version = 4
            self.store._entity_key_hex(self.config, integer_key)
            self.assertEqual(encode.call_count, 3)

        self.config.entity_key_serialization_version = 3
        with mock.patch.object(online_store_module, "_single_entity_prefix", return_value=None):
            with mock.patch.object(
                online_store_module, "serialize_entity_key", wraps=original
            ) as encode:
                self.store._entity_key_hex(self.config, integer_key)
                self.assertEqual(encode.call_count, 1)

    def test_single_view_plan_skips_cross_view_identity_serialization(self):
        entity_keys = [object(), object()]
        indexes = [[2, 0], [1]]
        with mock.patch(
            "feast_temporalstore_command.online_store.utils._get_unique_entities",
            return_value=(["entities"], indexes, 3),
        ), mock.patch(
            "feast_temporalstore_command.online_store.utils._get_entity_key_protos",
            return_value=entity_keys,
        ), mock.patch.object(self.store, "_entity_hash_key", side_effect=["row1", "row2"]) as hash_key:
            plans = list(self.store._grouped_read_plans(
                self.config, [(self.view, ["trips", "trips", "other"])], {}, {}
            ))
        self.assertEqual(hash_key.call_count, 2)
        self.assertEqual(len(plans), 1)
        keys, fields, specs, layouts = plans[0]
        self.assertEqual(keys, ["row1", "row2"])
        self.assertEqual(fields, ["stats:trips", "stats:other", "_ts:stats"])
        self.assertEqual(layouts, [(["trips", "trips", "other"], [0, 0, 1, 2])])
        self.assertIs(specs[0][2], indexes)
        self.assertEqual(specs[0][3], 3)
        self.assertEqual(len(specs[0]), 4)

    def test_direct_read_plan_reuses_adjacent_keys_and_coalesces_equivalent_keys(self):
        one, two, equivalent = self._entity_key(1), self._entity_key(2), self._entity_key(1)
        with mock.patch.object(self.store, "_entity_hash_key", wraps=self.store._entity_hash_key) as encode:
            keys, fields, names, indexes = self.store._prepare_online_read(
                self.config, self.view, [one, one, two, equivalent, equivalent], ["trips"]
            )
        self.assertEqual(encode.call_count, 3)
        self.assertEqual(keys, [self.store._entity_hash_key(self.config, key) for key in (one, two)])
        self.assertEqual(fields, ["stats:trips", "_ts:stats"])
        self.assertEqual(names, ["trips"])
        self.assertEqual(indexes, [0, 0, 1, 0, 0])

    def test_direct_read_restores_order_after_late_duplicate(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        entities = [self._entity_key(index) for index in range(300)]
        requested = [*entities, self._entity_key(0), self._entity_key(300), entities[-1]]
        keys, _, _, indexes = self.store._prepare_online_read(
            self.config, self.view, requested, ["trips"]
        )
        self.assertEqual(len(keys), 301)
        rows = [(None, {"trips": ValueProto(int64_val=index)}) for index in range(len(keys))]
        restored = self.store._restore_online_row_order(rows, indexes)
        self.assertEqual(
            [result["trips"].int64_val for _, result in restored],
            [*range(300), 0, 300, 299],
        )
        self.assertIsNot(restored[0][1]["trips"], restored[300][1]["trips"])

    def test_grouped_projection_cache_leaves_keys_and_mutable_layouts_with_each_request(self):
        refs = [(self.view, ["trips", "trips"]), (self.view, ["other", "trips"])]
        with mock.patch.object(self.store, "_read_entity_plan", side_effect=[
            (["first"], [[0, 1]], 2), (["second"], [[0]], 1),
        ]):
            first, = self.store._grouped_read_plans(self.config, refs, {}, {})
            first[1].clear()
            first[3][0][1].clear()
            with mock.patch("feast_temporalstore_command.online_store._group_projection",
                            side_effect=AssertionError("expected layout cache hit")):
                second, = self.store._grouped_read_plans(self.config, refs, {}, {})

        keys, fields, specs, layouts = second
        self.assertEqual(keys, ["second"])
        self.assertEqual(fields, ["stats:trips", "_ts:stats", "stats:other"])
        self.assertEqual(layouts, [(["trips", "trips"], [0, 0, 1]), (["other", "trips"], [2, 0, 1])])
        self.assertEqual([(spec[2], spec[3]) for spec in specs], [([[0]], 1), ([[0]], 1)])

    def test_int64_read_plan_matches_feast_keys_and_duplicate_order(self):
        from types import SimpleNamespace
        from feast import utils
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        numbers = [2, -(1 << 63), 2, (1 << 63) - 1, -1, 0, -(1 << 63)]
        values = [ValueProto(int64_val=number) for number in numbers]
        mapping = {"driver": "driver_id"}
        views = [(self.view, ["trips"])]
        for refs in (views, views * 2):
            with mock.patch.object(utils, "_get_unique_entities", side_effect=AssertionError("slow path")):
                plans = list(self.store._grouped_read_plans(
                    self.config, refs, {"driver_id": values}, mapping,
                ))
            self.assertEqual(len(plans), 1)
            keys, _, specs, _ = plans[0]
            self.assertEqual(keys, [self.store._entity_hash_key(self.config, self._entity_key(number))
                                    for number in sorted(set(numbers))])
            for _, _, indexes, count in specs:
                self.assertEqual(indexes, ([1, 6], [4], [5], [0, 2], [3]))
                self.assertEqual(count, len(numbers))

        alias = SimpleNamespace(entities=["driver"],
                                projection=SimpleNamespace(join_key_map={"driver_id": "alias"}))
        for view, column in ((alias, {"alias": values}),
                             (self.view, {"driver_id": [ValueProto(string_val="other")]})):
            with self.subTest(column=column):
                expected, indexes, count = utils._get_unique_entities(view, column, mapping)
                expected_keys = [self.store._entity_hash_key(self.config, key)
                                 for key in utils._get_entity_key_protos(expected)]
                with mock.patch.object(utils, "_get_unique_entities", wraps=utils._get_unique_entities) as slow:
                    self.assertEqual(self.store._read_entity_plan(self.config, view, column, mapping),
                                     (expected_keys, indexes, count))
                    slow.assert_called_once()

    def test_grouped_views_share_reordered_entity_keys(self):
        from types import SimpleNamespace

        other = SimpleNamespace(name="other", entities=["other_entity"],
                                projection=SimpleNamespace(join_key_map={}))
        one, two = self._entity_key(1), self._entity_key(2)
        with mock.patch(
            "feast_temporalstore_command.online_store.utils._get_unique_entities",
            side_effect=[([], [[0, 2], [1]], 3), ([], [[0], [1, 2]], 3)],
        ), mock.patch(
            "feast_temporalstore_command.online_store.utils._get_entity_key_protos",
            side_effect=[[one, two], [two, one]],
        ), mock.patch.object(self.store, "_view_name", side_effect=["stats", "other"]):
            plans = list(self.store._grouped_read_plans(
                self.config, [(self.view, ["trips"]), (other, ["rating"])], {}, {},
            ))
        self.assertEqual(len(plans), 1)
        keys, fields, specs, layouts = plans[0]
        self.assertEqual(keys, [self.store._entity_hash_key(self.config, key) for key in (one, two)])
        self.assertEqual(fields, ["stats:trips", "_ts:stats", "other:rating", "_ts:other"])
        self.assertEqual(specs[1][2], [[1, 2], [0]])
        self.assertEqual(layouts, [(["trips"], [0, 1]), (["rating"], [2, 3])])
        separate = (_wire.encode_get_request(1, keys, fields[:2]),
                    _wire.encode_get_request(1, keys[::-1], fields[2:]))
        self.assertLess(len(_wire.encode_get_request(1, keys, fields)), sum(map(len, separate)))

    def test_projection_cache_preserves_order_and_bounds_admission(self):
        from feast_temporalstore_command.online_store import _cached_view_projection, _view_projection

        _cached_view_projection.cache_clear()
        self.addCleanup(_cached_view_projection.cache_clear)
        first = _view_projection("stats@1", ("f", "f", "g"))
        self.assertEqual(first, (("stats@1:f", "stats@1:g", "_ts:stats@1"), (0, 0, 1, 2)))
        self.assertIs(_view_projection("stats@1", ("f", "f", "g")), first)
        self.assertNotEqual(_view_projection("stats@2", ("f", "f", "g")), first)
        self.assertNotEqual(_view_projection("stats@1", ("g", "f")), first)
        before = _cached_view_projection.cache_info().currsize
        for view, features in (("stats", tuple(str(i) for i in range(129))),
                               ("stats", ("f" * 4096,)), ("s" * 4096, ("f",))):
            fields, positions = _view_projection(view, features)
            self.assertEqual(len(positions), len(features) + 1)
            self.assertEqual(fields[-1], "_ts:" + view)
            self.assertEqual(_cached_view_projection.cache_info().currsize, before)
        for index in range(140):
            _view_projection("stats@" + str(index), ("f",))
        self.assertEqual(_cached_view_projection.cache_info().currsize, 128)

    def test_single_view_plans_own_projection_lists_and_refresh_entities(self):
        requested = ["trips"]
        with mock.patch(
            "feast_temporalstore_command.online_store.utils._get_unique_entities",
            return_value=(["entities"], [[0]], 1),
        ), mock.patch(
            "feast_temporalstore_command.online_store.utils._get_entity_key_protos",
            side_effect=[[self._entity_key(1)], [self._entity_key(2)], [self._entity_key(3)]],
        ), mock.patch.object(self.store, "_view_name", return_value="stats@1") as view_name:
            first = list(self.store._grouped_read_plans(self.config, [(self.view, requested)], {}, {}))[0]
            first[1][0] = "changed"
            first[3][0][1][0] = 99
            second = list(self.store._grouped_read_plans(self.config, [(self.view, requested)], {}, {}))[0]
            self.assertEqual(second[1], ["stats@1:trips", "_ts:stats@1"])
            self.assertEqual(second[3][0][1], [0, 1])
            self.assertNotEqual(first[0], second[0])
            requested[:] = ["other"]
            view_name.return_value = "stats@2"
            third = list(self.store._grouped_read_plans(self.config, [(self.view, requested)], {}, {}))[0]
            self.assertEqual(third[1], ["stats@2:other", "_ts:stats@2"])
            self.assertEqual(second[2][0][1], ["trips"])

    def test_feature_views_with_the_same_entities_share_one_projection(self):
        from feast import FeatureView, Field
        from feast.protos.feast.serving.ServingService_pb2 import FieldStatus, GetOnlineFeaturesResponse
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto
        from feast.types import Int64
        from google.protobuf.timestamp_pb2 import Timestamp

        fares = FeatureView(
            name="fares",
            entities=[self.entity],
            schema=[Field(name="amount", dtype=Int64)],
            source=self.view.batch_source,
        )
        entity_keys = [self._entity_key(1), self._entity_key(2)]
        stamp = Timestamp()
        stamp.FromDatetime(self.datetime(2026, 1, 1, tzinfo=self.timezone.utc))
        stamp_bytes = stamp.SerializeToString()

        class MultiViewClient(RecordingClient):
            def batch_hash_multi_get(self, keys, fields):  # type: ignore[override]
                self.shared_reads.append((list(keys), list(fields)))
                return [
                    [
                        ValueProto(int64_val=number).SerializeToString(),
                        stamp_bytes,
                        ValueProto(int64_val=number * 10).SerializeToString(),
                        stamp_bytes,
                    ]
                    for number in (1, 2)
                ]

        client = self._install(client=MultiViewClient())
        response = GetOnlineFeaturesResponse()
        with mock.patch(
            "feast_temporalstore_command.online_store.utils._get_unique_entities",
            return_value=(["entities"], [[0], [1]], 2),
        ) as unique_entities, mock.patch(
            "feast_temporalstore_command.online_store.utils._get_entity_key_protos",
            return_value=entity_keys,
        ):
            self.store._read_features_per_fv(
                self.config,
                [(self.view, ["trips"]), (fares, ["amount"])],
                {},
                {},
                response,
                False,
                False,
            )

        self.assertEqual(len(client.shared_reads), 1)
        self.assertEqual(unique_entities.call_count, 1)
        keys, fields = client.shared_reads[0]
        self.assertEqual(len(keys), 2)
        self.assertEqual(
            fields,
            ["stats:trips", "_ts:stats", "fares:amount", "_ts:fares"],
        )
        self.assertEqual(list(response.metadata.feature_names.val), ["trips", "amount"])
        self.assertEqual([value.int64_val for value in response.results[0].values], [1, 2])
        self.assertEqual([value.int64_val for value in response.results[1].values], [10, 20])
        for vector in response.results:
            self.assertEqual(list(vector.statuses), [FieldStatus.PRESENT] * 2)
            self.assertEqual(list(vector.event_timestamps), [stamp, stamp])

        fares.projection.join_key_map["driver_id"] = "other_driver_id"
        with mock.patch(
            "feast_temporalstore_command.online_store.utils._get_unique_entities",
            return_value=(["entities"], [[0], [1]], 2),
        ) as unique_entities, mock.patch(
            "feast_temporalstore_command.online_store.utils._get_entity_key_protos",
            return_value=entity_keys,
        ):
            self.store._read_features_per_fv(
                self.config,
                [(self.view, ["trips"]), (fares, ["amount"])],
                {}, {}, GetOnlineFeaturesResponse(), False, False,
            )
        self.assertEqual(unique_entities.call_count, 2)

    def test_a_short_field_answer_does_not_shift_values_onto_other_features(self):
        # A node that answers with fewer slots than fields requested must not
        # silently align `trips` to the timestamp slot.
        client = self._install(
            [
                {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "responses": [ok({"kind": "values", "values": []})],
                }
            ]
        )
        results = self.store.online_read(
            self.config, self.view, [self._entity_key(1)], ["trips"]
        )
        self.assertEqual(results, [(None, None)])

    def test_history_writes_are_off_by_default_and_add_appends_when_on(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        now = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        row = [(self._entity_key(1), {"trips": ValueProto(int64_val=1)}, now, None)]

        self.config.online_store.skip_dedup = True
        client = self._install()
        self.store.online_write_batch(self.config, self.view, row, None)
        kinds = [c["kind"] for c in client.sent[0][1]["commands"]]
        self.assertEqual(kinds, ["hash_multi_set"])

        self.config.online_store.write_feature_history = True
        client = self._install()
        self.store.online_write_batch(self.config, self.view, row, None)
        kinds = [c["kind"] for c in client.sent[0][1]["commands"]]
        self.assertEqual(kinds, ["hash_multi_set", "feature_append", "feature_append"])
        append = client.sent[0][1]["commands"][1]
        # The default still supports nodes requiring legacy decimal arrays.
        self.assertIsInstance(append["points"][0]["value"], list)
        numeric = client.sent[0][1]["commands"][2]
        self.assertTrue(numeric["key"].startswith("fa:"))
        self.assertEqual(bytes(numeric["points"][0]["value"]), b"1")

    def test_history_base64_encoding_preserves_small_and_large_points(self):
        from feast_temporalstore_command.client import _json_command, decode_bytes

        binary = bytes(range(128))
        command = {"kind": "feature_append", "key": "history", "points": [
            {"timestamp_ms": 1, "value": b"9"},
            {"timestamp_ms": 2, "value": binary},
        ]}
        points = _json_command(command, history_base64_json=True)["points"]
        self.assertEqual(points[0]["value"], [57])
        self.assertIsInstance(points[1]["value"], str)
        self.assertEqual(decode_bytes(points[1]["value"]), binary)
        self.assertEqual(command["points"][1]["value"], binary)

    def test_history_base64_json_selects_the_shortest_encoding(self):
        from feast_temporalstore_command.client import _json_command

        samples = [
            b"", bytes([255]), bytes([0, 24]), bytes([24, 10]), bytes([24, 128, 1]),
            bytes([1, 2, 3, 4]), bytes([1, 24, 2, 3]), bytes([1, 24, 10, 3]),
            bytes([0, 0, 0, 0, 0]), bytes(range(128)),
        ]
        for payload in samples:
            with self.subTest(payload=payload):
                command = {"kind": "feature_append", "points": [{"value": payload}]}
                encoded = _json_command(command, history_base64_json=True)["points"][0]["value"]
                decimal_size = len(json.dumps(list(payload), separators=(",", ":")))
                base64_size = len(json.dumps(encode_bytes(payload)))
                self.assertIs(type(encoded), str if base64_size < decimal_size else list)
                self.assertEqual(decode_bytes(encoded), payload)
                self.assertEqual(_json_command(command)["points"][0]["value"], list(payload))

    def test_batched_tracking_deduplicates_and_bounds_members_per_command(self):
        self.config.online_store.batch_teardown_tracking = True
        keys = [f"entity:{index}" for index in range(1025)]
        with mock.patch.object(self.store, "_teardown_shard_key", return_value="tracking"):
            commands = list(self.store._tracking_commands(self.config, "view", [*keys, keys[0]]))
        self.assertEqual(commands, [
            {"kind": "set_add_many", "key": "tracking", "members": [key.encode() for key in keys[:-1]]},
            {"kind": "set_add", "key": "tracking", "member": keys[-1].encode()},
        ])

    def test_history_ttl_is_carried_by_each_append_without_extra_commands(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        self.config.online_store.skip_dedup = True
        self.config.online_store.write_feature_history = True
        self.config.online_store.key_ttl_seconds = 90
        client = self._install()
        timestamp = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        self.store.online_write_batch(
            self.config,
            self.view,
            [(self._entity_key(1), {"trips": ValueProto(int64_val=7)}, timestamp, None)],
            None,
        )
        commands = client.sent[0][1]["commands"]
        self.assertEqual(
            [command["kind"] for command in commands],
            [
                "hash_multi_set_with_ttl",
                "feature_append_with_ttl",
                "feature_append_with_ttl",
            ],
        )
        self.assertEqual([command["ttl_ms"] for command in commands], [90_000] * 3)

        self.config.online_store.compact_numeric_history = True
        client = self._install()
        self.store.online_write_batch(
            self.config,
            self.view,
            [(self._entity_key(1), {"trips": ValueProto(int64_val=7)}, timestamp, None)],
            None,
        )
        self.assertEqual(
            [command["kind"] for command in client.sent[0][1]["commands"]],
            ["hash_multi_set_with_ttl", "feature_append_with_ttl"],
        )

    def test_compact_numeric_history_writes_one_series_and_queries_it(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        self.config.online_store.skip_dedup = True
        self.config.online_store.write_feature_history = True
        self.config.online_store.compact_numeric_history = True
        key = self._entity_key(1)
        timestamp = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        client = self._install()
        self.store.online_write_batch(
            self.config,
            self.view,
            [(key, {"trips": ValueProto(int64_val=-7)}, timestamp, None)],
            None,
        )
        commands = client.sent[0][1]["commands"]
        self.assertEqual(
            [command["kind"] for command in commands],
            ["hash_multi_set", "feature_append"],
        )
        self.assertTrue(commands[1]["key"].startswith("fh:"))
        self.assertEqual(
            bytes(commands[1]["points"][0]["value"]),
            ValueProto(int64_val=-7).SerializeToString(),
        )

        client = mock.Mock(max_batch_commands=16)
        client.batch_execute.return_value = [
            {"kind": "aggregate", "value": -7},
            {"kind": "aggregate", "value": 1},
        ]
        with mock.patch.object(self.store, "_get_client", return_value=client):
            results = self.store.query_feature_aggregates(self.config, self.view, [
                (key, "trips", 0, 100, "sum", None),
                (key, "trips", 0, 100, "events", None),
                (key, "trips", 0, 100, "COUNT", None),
            ])
        self.assertEqual(results, [-7, 1, 1])
        aggregate, count = client.batch_execute.call_args.args[0]
        self.assertEqual(aggregate["kind"], "feature_proto_agg_query")
        self.assertEqual(count["kind"], "feature_agg_query")
        self.assertEqual(aggregate["key"], count["key"])

    def test_repeated_entity_history_is_consolidated_without_losing_points(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        self.config.online_store.skip_dedup = True
        self.config.online_store.write_feature_history = True
        key = self._entity_key(1)
        first = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        second = self.datetime(2026, 1, 1, 0, 0, 1, tzinfo=self.timezone.utc)
        client = self._install()
        self.store.online_write_batch(
            self.config,
            self.view,
            [
                (key, {"trips": ValueProto(int64_val=3)}, first, None),
                (key, {"trips": ValueProto(int64_val=5)}, second, None),
            ],
            None,
        )
        commands = client.sent[0][1]["commands"]
        self.assertEqual(
            [command["kind"] for command in commands],
            ["hash_multi_set", "feature_append", "feature_append"],
        )
        self.assertEqual(
            dict(commands[0]["entries"])["stats:trips"],
            encode_bytes(ValueProto(int64_val=5).SerializeToString()),
        )
        self.assertEqual(len(commands[1]["points"]), 2)
        self.assertEqual(
            [bytes(point["value"]) for point in commands[2]["points"]],
            [b"3", b"5"],
        )

    def test_windowed_aggregate_uses_numeric_series_and_count_uses_raw_history(self):
        self.config.online_store.write_feature_history = True
        client = self._install(
            [
                {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "responses": [ok({"kind": "aggregate", "value": 13})],
                },
                {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "responses": [ok({"kind": "aggregate", "value": 3})],
                },
            ]
        )
        key = self._entity_key(1)
        self.assertEqual(
            self.store.query_feature_aggregate(
                self.config, self.view, key, "trips", 1, 100, "sum"
            ),
            13,
        )
        self.assertEqual(
            self.store.query_feature_aggregate(
                self.config, self.view, key, "trips", 1, 100, "count"
            ),
            3,
        )
        self.assertTrue(client.sent[0][1]["commands"][0]["key"].startswith("fa:"))
        self.assertTrue(client.sent[1][1]["commands"][0]["key"].startswith("fh:"))

    def test_many_windowed_aggregates_share_one_bounded_request(self):
        self.config.online_store.write_feature_history = True
        client = self._install(
            [
                {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "responses": [
                        ok({"kind": "aggregate", "value": 13}),
                        ok({"kind": "aggregate", "value": 3}),
                    ],
                }
            ]
        )
        key = self._entity_key(1)
        with mock.patch.object(self.store, "_view_name", wraps=self.store._view_name) as view_name:
            values = self.store.query_feature_aggregates(
                self.config,
                self.view,
                [
                    (key, "trips", 1, 100, "sum", None),
                    (key, "trips", 1, 100, "count", None),
                ],
            )
        self.assertEqual(view_name.call_count, 1)
        self.assertEqual(values, [13, 3])
        self.assertEqual(len(client.sent), 1)
        path, document = client.sent[0]
        self.assertEqual(path, "/batch_execute")
        self.assertEqual(len(document["commands"]), 2)
        self.assertTrue(document["commands"][0]["key"].startswith("fa:"))
        self.assertTrue(document["commands"][1]["key"].startswith("fh:"))

    def test_repeated_windowed_aggregates_share_one_command(self):
        self.config.online_store.write_feature_history = True
        client = self._install(
            [
                {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "responses": [
                        ok({"kind": "aggregate", "value": 13}),
                        ok({"kind": "aggregate", "value": 7}),
                        ok({"kind": "aggregate", "value": 3}),
                    ],
                }
            ]
        )
        key = self._entity_key(1)
        query = (key, "trips", 1, 100, "sum", None)

        with mock.patch.object(self.store, "_entity_key_hex", wraps=self.store._entity_key_hex) as encode_key, \
             mock.patch.object(self.store, "_aggregate_key_from_hex", wraps=self.store._aggregate_key_from_hex) as numeric_key:
            values = self.store.query_feature_aggregates(
                self.config,
                self.view,
                [query, query, (key, "trips", 1, 100, "avg", None),
                 (key, "trips", 1, 100, "AVERAGE", None),
                 (key, "trips", 1, 100, "events", None), (key, "trips", 1, 100, "count", None)],
            )

        self.assertEqual(encode_key.call_count, 1)
        self.assertEqual(numeric_key.call_count, 2)
        self.assertEqual(values, [13, 13, 7, 7, 3, 3])
        self.assertEqual(len(client.sent), 1)
        self.assertEqual([cmd["aggregator"] for cmd in client.sent[0][1]["commands"]],
                         ["sum", "avg", "count"])

    def test_late_duplicate_aggregate_windows_keep_request_order(self):
        self.config.online_store.write_feature_history = True
        key = self._entity_key(1)
        windows = [(key, "trips", index, index + 1, "sum", None) for index in range(300)]

        class RecordingClient:
            def batch_feature_aggregate_windows(self, requests):
                self.requests = list(requests)
                return [request[2] for request in requests]

        client = RecordingClient()
        with mock.patch.object(self.store, "_get_client", return_value=client):
            values = self.store.query_feature_aggregates(
                self.config, self.view, [*windows, windows[7], windows[-1], windows[0]],
            )
        self.assertEqual([request[2] for request in client.requests], list(range(300)))
        self.assertEqual(values, [*range(300), 7, 299, 0])

    def test_list_history_keeps_original_value_without_numeric_projection(self):
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        self.config.online_store.skip_dedup = True
        self.config.online_store.write_feature_history = True
        client = self._install()
        sequence = ValueProto()
        sequence.int64_list_val.val.extend(range(4096))
        row = [(self._entity_key(1), {"sequence": sequence}, self.datetime.now(self.timezone.utc), None)]
        self.store.online_write_batch(self.config, self.view, row, None)
        commands = client.sent[0][1]["commands"]
        self.assertEqual([command["kind"] for command in commands], ["hash_multi_set", "feature_append"])
        self.assertEqual(bytes(commands[1]["points"][0]["value"]), sequence.SerializeToString())

    def test_key_tracking_records_each_written_key_and_teardown_deletes_them(self):
        """The opt-in teardown path, which is the only one that deletes anything.

        Covered because a user can switch it on: an untested branch behind a
        config flag is shipped code that nothing has ever executed.
        """
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        self.config.online_store.skip_dedup = True
        self.config.online_store.track_keys_for_teardown = True
        now = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        client = self._install()
        self.store.online_write_batch(
            self.config,
            self.view,
            [
                (self._entity_key(i), {"trips": ValueProto(int64_val=i)}, now, None)
                for i in range(2)
            ],
            None,
        )
        commands = client.sent[0][1]["commands"]
        kinds = [c["kind"] for c in commands]
        self.assertEqual(kinds, ["hash_multi_set", "hash_multi_set", "set_add", "set_add"])
        tracked = {decode_bytes(c["member"]).decode() for c in commands[2:]}
        written = {c["key"] for c in commands[:2]}
        self.assertEqual(
            tracked, written, "the tracked members must be exactly the keys written"
        )
        for command in commands[2:]:
            member = decode_bytes(command["member"]).decode()
            self.assertEqual(
                command["key"],
                self.store._teardown_shard_key(self.config, "stats", member),
            )

        members_by_key = {}
        for command in commands[2:]:
            members_by_key.setdefault(command["key"], []).append(
                decode_bytes(command["member"])
            )
        # Now tear down through bounded set pages and delete batches.
        client = self._install_tracking(members_by_key)
        self.store.teardown(self.config, [self.view], [self.entity])
        self.assertEqual(client.sent[0][0], "/batch_execute")
        self.assertTrue(
            all(command["kind"] == "set_scan" for command in client.sent[0][1]["commands"])
        )
        field_deletes, history_deletes, key_deletes = [], [], []
        for path, document in client.sent:
            for command in document["commands"]:
                self.assertEqual(path, "/batch_execute" if command["kind"] == "set_scan" else "/batch_write")
                if command["kind"] == "hash_delete":
                    field_deletes.append((command["key"], command["field"]))
                elif command["kind"] == "feature_delete":
                    history_deletes.append(command["key"])
                elif command["kind"] == "common_delete":
                    key_deletes.append(command["key"])
                elif command["kind"] != "set_scan":
                    self.fail(f"unexpected command {command['kind']}")

        # THE ROWS ARE NOT DELETED, THEIR FIELDS ARE. The row is shared by every
        # view in the project, so dropping it would take the neighbours' features
        # with it.
        self.assertEqual(
            {key for key, _ in field_deletes},
            written,
            "every tracked row must have its fields removed",
        )
        self.assertEqual(
            {field for _, field in field_deletes},
            {"stats:trips", "_ts:stats"},
            "exactly this view's feature fields and its timestamp field",
        )
        # The tracking set is the ONLY thing deleted as a whole key, and it is
        # dropped LAST: while any row it names still holds this view's fields,
        # the set is the only thing that names them, so a run that failed
        # partway can be repeated.
        self.assertEqual(set(key_deletes), set(members_by_key))
        last_path, last_document = client.sent[-1]
        self.assertTrue(
            all(command["kind"] == "common_delete" for command in last_document["commands"])
        )
        self.assertEqual(
            len(field_deletes),
            len(written) * 2,
            "one delete per (row, field), no field twice",
        )
        self.assertEqual(len(history_deletes), len(written) * 2)
        self.assertTrue(any(key.startswith("fh:proj:stats:") for key in history_deletes))
        self.assertTrue(any(key.startswith("fa:proj:stats:") for key in history_deletes))

    def test_tearing_down_one_view_leaves_another_views_fields_on_a_shared_row(self):
        """FEAST ISSUE #2150, WHICH THIS LAYOUT IS EXPOSED TO BY CONSTRUCTION.

        There is one hash per (project, entity key) and EVERY feature view in
        the project writes into it -- the view appears only in the field names.
        So a teardown that deleted the row would delete every other view's
        features for that entity, which is the bug Feast's own
        `test_online_store_cleanup` exists to catch. That test is gated
        `universal_online_stores(only=["redis"])`, so it never ran against this
        store; this is the local equivalent.

        Asserted on the FIELD NAMES in the emitted commands, because that is
        where the view lives -- a row-level assertion cannot tell the two views
        apart at all.
        """
        from feast import Field, FeatureView
        from feast.types import Int64

        other = FeatureView(
            name="other_stats",
            entities=[self.entity],
            schema=[Field(name="miles", dtype=Int64)],
            source=self.view.batch_source,
        )

        self.config.online_store.skip_dedup = True
        self.config.online_store.track_keys_for_teardown = True
        written_key = "somerow:proj"
        client = self._install_tracking(legacy_members=[written_key.encode()])
        self.store.teardown(self.config, [self.view], [self.entity])

        touched = []
        for _path, document in client.sent:
            touched.extend(document["commands"])

        # DENOMINATOR: it really did emit deletes for the one tracked row.
        self.assertTrue(touched, "teardown emitted nothing")
        self.assertNotIn(
            "common_delete",
            [c["kind"] for c in touched if c.get("key") == written_key],
            "the shared row must NOT be deleted as a whole key -- that is the "
            "defect: it would take every other view's fields with it",
        )
        fields = {c["field"] for c in touched if c["kind"] == "hash_delete"}
        self.assertEqual(fields, {"stats:trips", "_ts:stats"})
        for field in fields:
            self.assertFalse(
                field.startswith(f"{other.name}:") or field == f"_ts:{other.name}",
                f"teardown of 'stats' touched a field belonging to "
                f"'{other.name}': {field}",
            )

    def test_teardown_bounds_its_batches_instead_of_sending_one_per_key_count(self):
        """THE REQUEST SIZE MUST NOT BE A PROPERTY OF THE DATA.

        Found against a live node, not here: with the tracking set holding
        5,000 keys, teardown built a single 5,001-command `/batch_execute` and
        the call timed out. The test that was supposed to cover this path used
        TWO keys, so the unbounded batch and a bounded one were the same
        request and it could not tell them apart -- a guard whose population is
        smaller than the bound it checks is not checking the bound.

        So this one uses a population LARGER than the batch size and asserts on
        the biggest request actually sent.
        """
        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        self.config.online_store.skip_dedup = True
        self.config.online_store.track_keys_for_teardown = True
        self.config.online_store.teardown_batch_size = 16
        rows = 100  # > 16, so the bound has to chunk
        now = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)

        client = self._install()
        self.store.online_write_batch(
            self.config,
            self.view,
            [
                (self._entity_key(i), {"trips": ValueProto(int64_val=i)}, now, None)
                for i in range(rows)
            ],
            None,
        )
        written = {
            c["key"] for c in client.sent[0][1]["commands"] if c["kind"] == "hash_multi_set"
        }
        self.assertEqual(len(written), rows, "the fixture must really hold 100 keys")

        tracking_commands = [
            command
            for command in client.sent[0][1]["commands"]
            if command["kind"] == "set_add"
        ]
        members_by_key = {}
        for command in tracking_commands:
            members_by_key.setdefault(command["key"], []).append(
                decode_bytes(command["member"])
            )
        client = self._install_tracking(members_by_key)
        self.store.teardown(self.config, [self.view], [self.entity])

        batches = [
            [command for command in document["commands"] if command["kind"] != "set_scan"]
            for _, document in client.sent
        ]
        batches = [batch for batch in batches if batch]
        self.assertTrue(batches, "teardown sent no deletes at all")
        largest = max(len(b) for b in batches)
        self.assertLessEqual(
            largest,
            16,
            f"teardown sent a {largest}-command batch against a bound of 16; "
            f"the request size is still a property of the data",
        )
        commands = [c for b in batches for c in b]
        field_deletes = [c for c in commands if c["kind"] == "hash_delete"]
        key_deletes = [c for c in commands if c["kind"] == "common_delete"]
        # One hash_delete per (row, field): this view has one feature plus its
        # timestamp field, so two per row. The bound still has to hold over a
        # command count that is now a MULTIPLE of the row count, which is the
        # harder case for it.
        self.assertEqual(len(field_deletes), rows * 2)
        self.assertEqual({c["key"] for c in field_deletes}, written)
        self.assertEqual({c["key"] for c in key_deletes}, set(members_by_key))
        self.assertTrue(all(c["kind"] == "common_delete" for c in batches[-1]))

    def test_latest_tracking_skips_history_only_for_proven_latest_rows(self):
        config = self.config
        config.online_store.track_keys_for_teardown = True
        config.online_store.split_latest_teardown_tracking = True
        latest = list(self.store._tracking_commands(config, "stats", ["latest:proj"]))[0]
        config.online_store.write_feature_history = True
        history = list(self.store._tracking_commands(config, "stats", ["older:proj"]))[0]
        config.online_store.write_feature_history = False
        config.online_store.split_latest_teardown_tracking = False
        client = self._install_tracking({
            latest["key"]: [latest["member"]],
            history["key"]: [history["member"]],
        })

        self.store.teardown(config, [self.view], [self.entity])

        commands = [command for _, document in client.sent for command in document["commands"]]
        self.assertEqual(
            {command["key"] for command in commands if command["kind"] == "hash_delete"},
            {"latest:proj", "older:proj"},
        )
        history_keys = [command["key"] for command in commands if command["kind"] == "feature_delete"]
        self.assertTrue(history_keys)
        self.assertTrue(all("older" in key for key in history_keys))
        self.assertEqual(
            {command["key"] for command in commands if command["kind"] == "common_delete"},
            {latest["key"], history["key"]},
        )


    def test_teardown_scans_large_tracking_set_with_exclusive_cursors(self):
        self.config.online_store.track_keys_for_teardown = True
        self.config.online_store.teardown_batch_size = 16
        set_key = self.store._teardown_shard_keys(self.config, "stats")[0]
        members = [f"entity{i:04d}:proj".encode() for i in range(40)]
        client = self._install_tracking({set_key: members})

        self.store.teardown(self.config, [self.view], [self.entity])

        commands = [
            command
            for _path, document in client.sent
            for command in document["commands"]
        ]
        scans = [
            command for command in commands
            if command["kind"] == "set_scan" and command["key"] == set_key
        ]
        self.assertEqual([decode_bytes(command["after"]) for command in scans], [
            b"", members[15], members[31],
        ])
        self.assertTrue(all(command["limit"] <= 16 for command in scans))
        self.assertEqual(
            len([command for command in commands if command["kind"] == "hash_delete"]),
            80,
        )
        self.assertEqual(client.sent[-1][1]["commands"], [
            {"kind": "common_delete", "key": set_key}
        ])

    def test_batched_projection_values_preserve_order_across_buffer_boundaries(self):
        from unittest.mock import patch

        from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
        from feast.protos.feast.types.Value_pb2 import Value
        from feast_temporalstore_command.projected_response import _VALUE_WIRE_BUDGET, _append_batched_values

        values = [Value(int64_val=7), Value(bytes_val=b"small" * 5), Value(),
                  Value(bytes_val=b"x" * 1024), Value(bytes_val=b"y" * (300 * 1024)),
                  Value(string_val="end")]
        encoded = [[value.SerializeToString()] for value in values]
        for budget in (32, _VALUE_WIRE_BUDGET):
            with self.subTest(budget=budget):
                vector = GetOnlineFeaturesResponse.FeatureVector()
                with patch("feast_temporalstore_command.projected_response._VALUE_WIRE_BUDGET", budget):
                    _append_batched_values(vector, encoded + [None] * 35 + encoded[:1], 0)
                self.assertEqual(list(vector.values), values + [Value()] * 35 + values[:1])

    def test_wide_empty_projection_values_match_per_cell_placeholders(self):
        from datetime import timedelta
        from types import SimpleNamespace
        from unittest.mock import patch
        from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
        from feast.protos.feast.types.Value_pb2 import Value
        from google.protobuf.timestamp_pb2 import Timestamp
        from feast_temporalstore_command import projected_response
        from feast_temporalstore_command.client import _BinaryProjectionRows

        count = 257
        names = ["repeated", "other", "repeated", "last"]
        positions = list(range(len(names) + 1))
        indexes = [[index] for index in range(count)]
        table = SimpleNamespace(name="stats", ttl=timedelta(seconds=10), projection=SimpleNamespace(
            name="stats", name_alias=None, name_to_use=lambda: "stats"))
        encoded = Value(int64_val=7).SerializeToString()
        recent = Timestamp(seconds=995, nanos=123456789).SerializeToString() + b"\xa0\x06\x01"
        expired = Timestamp(seconds=980, nanos=987654321).SerializeToString()
        rows = _BinaryProjectionRows([[None] * len(positions) for _ in range(count)])

        def build(stream, threshold):
            response = GetOnlineFeaturesResponse()
            with patch.object(projected_response, "_BATCHED_VALUE_ROWS", threshold), patch.object(
                projected_response, "_VALUE_WIRE_BUDGET", 32
            ), patch.object(projected_response, "time", return_value=1000):
                if stream:
                    projected_response.populate_streamed_projections(
                        rows, [(table, None, indexes, count)], [(names, positions)], response, False, False,
                    )
                else:
                    projected_response.populate_projected_response(
                        rows, positions, names, indexes, response, False, table, count,
                    )
            self.assertTrue(all(len(column.values) == count for column in response.results))
            return response.SerializeToString(deterministic=True)

        for has_present_row in (False, True):
            if has_present_row:
                rows[17] = [encoded] * len(names) + [recent]
                rows[18] = [encoded] * len(names) + [expired]
                rows[19] = [encoded] * len(names) + [recent]
            for stream in (False, True):
                with self.subTest(stream=stream, has_present_row=has_present_row):
                    self.assertEqual(build(stream, 256), build(stream, count + 1))

    def test_projected_response_validates_timestamp_bounds_without_materializing_datetime(self):
        from types import SimpleNamespace
        from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
        from feast_temporalstore_command.client import _BinaryProjectionRows
        from feast_temporalstore_command.projected_response import populate_projected_response
        from google.protobuf.timestamp_pb2 import Timestamp

        table = SimpleNamespace(name="stats", projection=SimpleNamespace(
            name="stats", name_alias=None, name_to_use=lambda: "stats"))

        def append(timestamp, response):
            rows = _BinaryProjectionRows([[None, timestamp.SerializeToString()]])
            populate_projected_response(rows, [0, 1], ["value"], [[0]], response, False, table, 1)

        response = GetOnlineFeaturesResponse()
        for seconds, nanos in ((-62135596800, 0), (253402300799, 999999999)):
            append(Timestamp(seconds=seconds, nanos=nanos), response)
            stamp = response.results[-1].event_timestamps[0]
            self.assertEqual((stamp.seconds, stamp.nanos), (seconds, nanos - nanos % 1000))

        before = response.SerializeToString(deterministic=True)
        for seconds, nanos in ((-62135596801, 0), (253402300800, 0), (0, -1), (0, 1000000000)):
            with self.subTest(seconds=seconds, nanos=nanos):
                with self.assertRaises(ValueError):
                    append(Timestamp(seconds=seconds, nanos=nanos), response)
                self.assertEqual(response.SerializeToString(deterministic=True), before)

    def test_projected_response_matches_feast_columns_and_status_counts(self):
        from feast_temporalstore_command.client import _BinaryProjectionRows
        from types import SimpleNamespace
        from google.protobuf.timestamp_pb2 import Timestamp
        from feast import utils
        from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
        from feast.protos.feast.types.Value_pb2 import Value
        from feast_temporalstore_command.projected_response import populate_projected_response

        table = SimpleNamespace(name="stats", current_version_number=7, projection=SimpleNamespace(
            name="stats", name_alias="shown", name_to_use=lambda: "shown@7"))
        stamp = Timestamp(seconds=1720000000, nanos=123456789).SerializeToString() + b"\xa0\x06\x01"
        values = [Value(int64_val=-3), Value(bytes_val=b"\x00payload"), Value(string_val=""),
                  Value(bool_val=False), Value(double_val=float("nan")), Value(int64_list_val={"val": [1, -2, 0]})]
        encoded = [value.SerializeToString() + b"\xa0\x06\x01" for value in values]
        for feature_names, positions in (([f"f{i}" for i in range(6)], list(range(7))),
                                         ([f"f{i}" for i in range(6)], [2, 0, 5, 1, 4, 3, 6]),
                                         (["f", "other", "f"], [1, 0, 1, 6]),
                                         (["f", "other", "f", "other", "f"], [1, 0, 1, 0, 1, 6]), ([], [6])):
            fields = feature_names + ["timestamp"]
            for legacy in (False, True):
                rows = [encoded + [stamp], [None, None, None, encoded[3], None, None, None],
                        [b""] * 7, encoded + [b""]]
                if legacy:
                    rows = [[encode_bytes(value) if value is not None else None for value in row] for row in rows]
                else:
                    rows = _BinaryProjectionRows(rows)
                for indexes in ([[2, 0], [1], [], [4]], [[0, 1], [1], [2], [2, 4]]):
                    for full_names in (False, True):
                        for version_metadata in (False, True):
                            with self.subTest(features=feature_names, legacy=legacy, indexes=indexes,
                                              full=full_names, version=version_metadata):
                                expected = GetOnlineFeaturesResponse()
                                expected.metadata.feature_names.val.append("existing")
                                expected.results.add().values.add().int64_val = 99
                                expected.metadata.feature_view_metadata.add(name="other" if full_names else "shown", version=5)
                                actual = GetOnlineFeaturesResponse()
                                actual.CopyFrom(expected)
                                decoded = [self.store._decode_online_response(
                                    [row[position] for position in positions], fields, feature_names) for row in rows]
                                with mock.patch("feast.metrics.track_feature_statuses") as tracked:
                                    utils._populate_response_from_feature_data(feature_names, decoded, indexes,
                                        expected, full_names, table, 5, version_metadata)
                                    expected_counts = tracked.call_args_list
                                with mock.patch("feast.metrics.track_feature_statuses") as tracked:
                                    populate_projected_response(rows, positions, feature_names, indexes, actual,
                                        full_names, table, 5, version_metadata)
                                    self.assertEqual(tracked.call_args_list, expected_counts)
                                self.assertEqual(actual.SerializeToString(deterministic=True),
                                                 expected.SerializeToString(deterministic=True))

    def test_packed_projection_columns_preserve_values_and_roll_back(self):
        from types import SimpleNamespace
        from google.protobuf.message import DecodeError
        from google.protobuf.timestamp_pb2 import Timestamp
        from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
        from feast.protos.feast.types.Value_pb2 import Value
        from feast_temporalstore_command import projected_response

        table = SimpleNamespace(name="stats", projection=SimpleNamespace(
            name="stats", name_alias=None, name_to_use=lambda: "stats",
        ))
        stamp = Timestamp(seconds=1720000000).SerializeToString()
        little = Value(int64_val=-7).SerializeToString() + b"\xa0\x06\x01"
        long = Value(bytes_val=b"x" * 512).SerializeToString()
        rows = [[little, stamp], [long, stamp], [None, stamp]]
        indexes = [list(range(1, 128, 2)), [0], list(range(2, 128, 2))]
        module = projected_response

        def build(rows, response):
            module.populate_projected_response(rows, [0, 1], ["f"], indexes, response, True, table, 128)

        actual = GetOnlineFeaturesResponse()
        build(rows, actual)
        expected = GetOnlineFeaturesResponse()
        append_values = module._append_projected_values
        with mock.patch.object(module, "_append_projected_values",
                               side_effect=lambda v, s, p, **_: append_values(v, s, p, pack_small=False)):
            build(rows, expected)
        wire = actual.SerializeToString(deterministic=True)
        self.assertEqual(wire, expected.SerializeToString(deterministic=True))
        with self.assertRaises(DecodeError):
            build([[b"\xff", stamp], *rows[1:]], actual)
        self.assertEqual(actual.SerializeToString(deterministic=True), wire)

    def test_online_batch_reuses_interleaved_timestamps_without_sharing_values(self):
        from feast.protos.feast.types.Value_pb2 import Value
        from google.protobuf.timestamp_pb2 import Timestamp

        timestamps = [Timestamp(seconds=second) for second in range(1, 71)]
        sequence = [timestamps[0], *timestamps[1:], timestamps[0]]
        rows = [
            [Value(int64_val=index).SerializeToString(), timestamp.SerializeToString()]
            for index, timestamp in enumerate(sequence)
        ]
        decoded = self.store._decode_online_batch(rows, ["feature", "timestamp"], ["feature"], binary=True)
        self.assertEqual([stamp for stamp, _ in decoded], [timestamp.ToDatetime() for timestamp in sequence])
        self.assertIs(decoded[0][0], decoded[-1][0])
        self.assertEqual([row["feature"].int64_val for _, row in decoded], list(range(len(rows))))
        self.assertIsNot(decoded[0][1]["feature"], decoded[-1][1]["feature"])

    def test_projected_response_matches_feast_ttl_statuses(self):
        from datetime import datetime, timedelta, timezone
        from types import SimpleNamespace

        from feast import utils
        from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
        from feast.protos.feast.types.Value_pb2 import Value
        from google.protobuf.timestamp_pb2 import Timestamp

        from feast_temporalstore_command.projected_response import populate_projected_response

        table = SimpleNamespace(name="stats", ttl=timedelta(minutes=5), projection=SimpleNamespace(
            name="stats", name_alias=None, name_to_use=lambda: "stats",
        ))
        now = datetime.now(timezone.utc)
        rows = []
        for offset in (3600, 30):
            timestamp = Timestamp()
            timestamp.FromDatetime(now - timedelta(seconds=offset))
            rows.append([Value(int64_val=offset).SerializeToString(), timestamp.SerializeToString()])
        rows.extend(([Value(int64_val=1).SerializeToString(), None], [None, None]))
        rows.extend((rows[0], rows[1]))
        names, fields = ["feature"], ["feature", "timestamp"]
        indexes = [[0, 1], [2], [3], [4], [5], [6]]
        decoded = [self.store._decode_online_response(row, fields, names) for row in rows]
        expected, actual = GetOnlineFeaturesResponse(), GetOnlineFeaturesResponse()
        with mock.patch("feast.metrics.track_feature_statuses") as tracked:
            utils._populate_response_from_feature_data(names, decoded, indexes, expected, False, table, 7)
            expected_counts = tracked.call_args_list
        with mock.patch("feast.metrics.track_feature_statuses") as tracked:
            populate_projected_response(rows, [0, 1], names, indexes, actual, False, table, 7)
            self.assertEqual(tracked.call_args_list, expected_counts)
        self.assertEqual(actual, expected)


    def test_projected_response_rolls_back_malformed_values_and_timestamps(self):
        from types import SimpleNamespace
        from google.protobuf.message import DecodeError
        from google.protobuf.timestamp_pb2 import Timestamp
        from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
        from feast.protos.feast.types.Value_pb2 import Value
        from feast_temporalstore_command.projected_response import populate_projected_response

        table = SimpleNamespace(name="stats", current_version_number=1, projection=SimpleNamespace(
            name="stats", name_alias=None, name_to_use=lambda: "stats"))
        good = Value(int64_val=7).SerializeToString()
        valid = [Timestamp(seconds=-62_135_596_800, nanos=999),
                 Timestamp(seconds=253_402_300_799, nanos=999_999_999)]
        rows = [[good, stamp.SerializeToString() + b"\x18\x01"] for stamp in valid]
        for stream_columns in (False, True):
            response = GetOnlineFeaturesResponse()
            populate_projected_response(rows, [0, 1], ["f"], [[0], [1]], response, False, table, 2,
                                        stream_columns=stream_columns)
            self.assertEqual(list(response.results[0].event_timestamps),
                             [Timestamp(seconds=stamp.seconds, nanos=stamp.nanos // 1000 * 1000)
                              for stamp in valid])
        for existing in (False, True):
            for rows, error in (([[good, b""], [b"\xff", b""]], DecodeError),
                                ([[good, b"\xff"]], DecodeError),
                                ([[good, Timestamp(seconds=-62_135_596_801).SerializeToString()]], ValueError),
                                ([[good, Timestamp(seconds=253_402_300_800).SerializeToString()]], ValueError),
                                ([[good, Timestamp(nanos=-1).SerializeToString()]], ValueError),
                                ([[good, Timestamp(nanos=1000000001).SerializeToString()]], ValueError)):
                response = GetOnlineFeaturesResponse()
                if existing:
                    response.metadata.feature_names.val.append("existing")
                    response.results.add().values.add().int64_val = 99
                before = response.SerializeToString(deterministic=True)
                with self.subTest(existing=existing, rows=rows):
                    with mock.patch("feast.metrics.track_feature_statuses") as tracked:
                        with self.assertRaises(error):
                            populate_projected_response(rows, [0, 1], ["f"], [[i] for i in range(len(rows))],
                                response, False, table, len(rows), True)
                        tracked.assert_not_called()
                    self.assertEqual(response.SerializeToString(deterministic=True), before)

    def test_streamed_projection_rolls_back_when_a_later_batch_fails(self):
        from types import SimpleNamespace
        from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
        from feast.protos.feast.types.Value_pb2 import Value
        from feast_temporalstore_command.projected_response import populate_projected_response

        table = SimpleNamespace(name="stats", projection=SimpleNamespace(
            name="stats", name_alias=None, name_to_use=lambda: "stats"))
        response = GetOnlineFeaturesResponse()
        response.metadata.feature_names.val.append("existing")
        response.results.add().values.add().int64_val = 99
        before = response.SerializeToString(deterministic=True)

        def failed_rows():
            yield [Value(int64_val=7).SerializeToString(), b""]
            raise RuntimeError("second batch failed")

        with mock.patch("feast.metrics.track_feature_statuses") as tracked:
            with self.assertRaisesRegex(RuntimeError, "second batch failed"):
                populate_projected_response(
                    failed_rows(), [0, 1], ["trips"], [[0], [1]],
                    response, False, table, 2, stream_columns=True,
                )
            tracked.assert_not_called()
        self.assertEqual(response.SerializeToString(deterministic=True), before)

    def test_streamed_multi_view_projection_rolls_back_all_views_on_decode_error(self):
        from types import SimpleNamespace
        from google.protobuf.message import DecodeError
        from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
        from feast.protos.feast.types.Value_pb2 import Value
        from feast_temporalstore_command.projected_response import populate_streamed_projections

        def view(name):
            return SimpleNamespace(name=name, projection=SimpleNamespace(
                name=name, name_alias=None, name_to_use=lambda: name))

        response = GetOnlineFeaturesResponse()
        response.metadata.feature_names.val.append("existing")
        response.results.add().values.add().int64_val = 99
        before = response.SerializeToString(deterministic=True)
        good = Value(int64_val=7).SerializeToString()
        specs = [(view("a"), ["v"], [[0], [1]], 2), (view("b"), ["v"], [[0], [1]], 2)]
        layouts = [(["v"], [0, 1]), (["v"], [2, 3])]
        with self.assertRaises(DecodeError):
            populate_streamed_projections(
                iter([[good, b"", good, b""], [good, b"", b"\xff", b""]]),
                specs, layouts, response, True, True,
            )
        self.assertEqual(response.SerializeToString(deterministic=True), before)

    def test_async_streamed_projection_cancellation_preserves_existing_response(self):
        import asyncio
        from types import SimpleNamespace
        from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
        from feast.protos.feast.types.Value_pb2 import Value

        async def scenario():
            table = SimpleNamespace(name="stats", projection=SimpleNamespace(
                name="stats", name_alias=None, name_to_use=lambda: "stats"))
            response = GetOnlineFeaturesResponse()
            response.metadata.feature_names.val.append("existing")
            response.results.add().values.add().int64_val = 99
            before = response.SerializeToString(deterministic=True)
            between_batches = asyncio.Event()
            closed = asyncio.Event()

            async def batches():
                try:
                    yield [[Value(int64_val=7).SerializeToString(), b""]]
                    between_batches.set()
                    await asyncio.Event().wait()
                finally:
                    closed.set()

            task = asyncio.create_task(self.store._stream_provider_projection_async(
                batches(), [(table, ["v"], [[0], [1]], 2)], [(["v"], [0, 1])],
                response, False, False,
            ))
            await asyncio.wait_for(between_batches.wait(), timeout=5)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertTrue(closed.is_set())
            self.assertEqual(response.SerializeToString(deterministic=True), before)

        asyncio.run(scenario())

    def test_projected_response_duplicate_destinations_own_their_messages(self):
        from types import SimpleNamespace
        from google.protobuf.timestamp_pb2 import Timestamp
        from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
        from feast.protos.feast.types.Value_pb2 import Value
        from feast_temporalstore_command.projected_response import populate_projected_response

        table = SimpleNamespace(name="stats", projection=SimpleNamespace(
            name="stats", name_alias=None, name_to_use=lambda: "stats"))
        payload = bytearray(Value(bytes_val=b"original").SerializeToString())
        response = GetOnlineFeaturesResponse()
        populate_projected_response([[payload, Timestamp(seconds=10).SerializeToString()]],
            [0, 1], ["f"], [[0, 1]], response, False, table, 2)
        response.results[0].values[0].bytes_val = b"changed"
        response.results[0].event_timestamps[0].seconds = 20
        payload[:] = b"\x00" * len(payload)
        self.assertEqual(response.results[0].values[1].bytes_val, b"original")
        self.assertEqual(response.results[0].event_timestamps[1].seconds, 10)

    def test_projected_templates_do_not_share_mutable_column_messages(self):
        from types import SimpleNamespace
        from google.protobuf.timestamp_pb2 import Timestamp
        from feast.protos.feast.serving.ServingService_pb2 import FieldStatus, GetOnlineFeaturesResponse
        from feast.protos.feast.types.Value_pb2 import Value
        from feast_temporalstore_command.projected_response import populate_projected_response

        table = SimpleNamespace(name="stats", projection=SimpleNamespace(
            name="stats", name_alias=None, name_to_use=lambda: "stats"))
        payload = bytearray(Value(bytes_val=b"original").SerializeToString())
        response = GetOnlineFeaturesResponse()
        populate_projected_response([[payload] * 4 + [Timestamp(seconds=10).SerializeToString()]],
            [0, 1, 2, 3, 4], ["a", "b", "c", "d"], [[0, 1]], response, False, table, 2)
        response.results[0].values[0].bytes_val = b"changed"
        response.results[0].event_timestamps[0].seconds = 20
        response.results[0].statuses[0] = FieldStatus.NOT_FOUND
        payload[:] = b"\x00" * len(payload)
        for column in response.results[1:]:
            self.assertEqual(column.values[0].bytes_val, b"original")
            self.assertEqual(column.event_timestamps[0].seconds, 10)
            self.assertEqual(column.statuses[0], FieldStatus.PRESENT)
        self.assertEqual(response.results[0].values[1].bytes_val, b"original")
        self.assertEqual(response.results[0].event_timestamps[1].seconds, 10)
        self.assertEqual(response.results[0].statuses[1], FieldStatus.PRESENT)

    def test_projected_templates_roll_back_late_column_failures(self):
        from types import SimpleNamespace
        from google.protobuf.message import DecodeError
        from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
        from feast.protos.feast.types.Value_pb2 import Value
        from feast_temporalstore_command.projected_response import populate_projected_response

        table = SimpleNamespace(name="stats", current_version_number=2, projection=SimpleNamespace(
            name="stats", name_alias=None, name_to_use=lambda: "stats"))
        payload = Value(int64_val=7).SerializeToString()
        for existing in (False, True):
            with self.subTest(existing=existing):
                response = GetOnlineFeaturesResponse()
                if existing:
                    response.metadata.feature_names.val.append("existing")
                    response.results.add().values.add().int64_val = 99
                before = response.SerializeToString(deterministic=True)
                with mock.patch("feast.metrics.track_feature_statuses") as tracked:
                    with self.assertRaises(DecodeError):
                        populate_projected_response([[payload, payload, payload, b"\xff", b""]],
                            [0, 1, 2, 3, 4], ["a", "b", "c", "d"], [[0]], response, False, table, 1, True)
                    tracked.assert_not_called()
                self.assertEqual(response.SerializeToString(deterministic=True), before)

    def test_the_async_read_answers_and_emits_the_same_one_round_trip(self):
        """Feast's async serving path calls this, and the base class raises.

        So a store with only the four abstract methods fails outright on
        `get_online_features_async`. Asserted on the commands emitted, not just
        on a value coming back, because the async path must not become a second
        request builder that can drift from the sync one.
        """
        import asyncio

        from google.protobuf.timestamp_pb2 import Timestamp

        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        event = Timestamp()
        event.FromDatetime(self.datetime(2026, 3, 4, tzinfo=self.timezone.utc))
        client = self._install(
            [
                {
                    "status": {"ok": True, "code": "ok", "message": ""},
                    "responses": [
                        ok(
                            {
                                "kind": "values",
                                "values": [
                                    list(ValueProto(int64_val=42).SerializeToString()),
                                    list(event.SerializeToString()),
                                ],
                            }
                        )
                    ],
                }
            ]
        )
        results = asyncio.run(
            self.store.online_read_async(
                self.config, self.view, [self._entity_key(1)], ["trips"]
            )
        )
        self.assertEqual(len(client.sent), 1, "an async read is ONE round trip too")
        self.assertEqual(client.sent[0][0], "/batch_execute")
        self.assertEqual(results[0][1]["trips"].int64_val, 42)

    def test_the_async_write_emits_the_same_commands_as_the_sync_write(self):
        import asyncio

        from feast.protos.feast.types.Value_pb2 import Value as ValueProto

        now = self.datetime(2026, 1, 1, tzinfo=self.timezone.utc)
        rows = [(self._entity_key(1), {"trips": ValueProto(int64_val=1)}, now, None)]
        self.config.online_store.skip_dedup = True

        sync_client = self._install()
        self.store.online_write_batch(self.config, self.view, rows, None)
        sync_sent = sync_client.sent

        async_client = self._install()
        asyncio.run(
            self.store.online_write_batch_async(self.config, self.view, rows, None)
        )
        # Byte-for-byte the same request, because the async method IS the sync
        # path on a worker thread rather than a second encoder.
        self.assertEqual(
            json.dumps(async_client.sent, sort_keys=True, default=list),
            json.dumps(sync_sent, sort_keys=True, default=list),
        )

    def test_closing_the_store_releases_the_client(self):
        self._install()
        self.assertIsNotNone(self.store._client)
        self.store.close()
        self.assertIsNone(
            self.store._client,
            "close() must drop the client; the inherited close is `pass`, "
            "which leaks a keep-alive connection per thread",
        )

    def test_teardown_without_key_tracking_says_so_instead_of_claiming_success(self):
        client = self._install()
        with self.assertLogs("feast_temporalstore_command.online_store", level="WARNING") as logs:
            self.store.teardown(self.config, [self.view], [self.entity])
        self.assertEqual(client.sent, [])
        self.assertTrue(any("key-space scan" in line for line in logs.output))


@unittest.skipUnless(FEAST_AVAILABLE, "feast is not installed")
class AdvertisedCapabilityTest(unittest.TestCase):
    """What the store TELLS Feast it can do, against what it actually implements.

    Feast does not discover an optional capability by probing for the method. It
    reads `async_supported` and branches: `feature_server` takes the async read
    path only when `.online.read` is true and the async write path only when
    `.online.write` is true. So an implemented-but-unadvertised method is never
    called, and an advertised-but-unimplemented one sends Feast into a base method
    that raises. Both failures are silent in ordinary testing -- the first looks
    like working code, the second surfaces only under async serving -- so the
    agreement between the two is what these tests pin.
    """

    def _store(self):
        from feast_temporalstore_command import TemporalStoreCommandOnlineStore

        return TemporalStoreCommandOnlineStore()

    def test_the_store_advertises_the_async_support_it_implements(self):
        advertised = self._store().async_supported
        self.assertTrue(
            advertised.read,
            "async reads are implemented but not advertised, so Feast's serving "
            "path will never call them",
        )
        self.assertTrue(
            advertised.write,
            "async writes are implemented but not advertised, so Feast's serving "
            "path will never call them",
        )

    def test_the_advertisement_matches_what_the_class_implements(self):
        from feast.infra.online_stores.online_store import OnlineStore
        from feast_temporalstore_command import TemporalStoreCommandOnlineStore

        advertised = self._store().async_supported
        pairs = (("read", "online_read_async"), ("write", "online_write_batch_async"))
        for flag, method in pairs:
            overridden = getattr(
                TemporalStoreCommandOnlineStore, method
            ) is not getattr(OnlineStore, method)
            self.assertEqual(
                getattr(advertised, flag),
                overridden,
                "async_supported.{flag} is {adv} while {method} is {state} on this "
                "class. Advertising what is not implemented sends Feast into a "
                "raising base method; implementing what is not advertised leaves the "
                "work unreachable.".format(
                    flag=flag,
                    adv=getattr(advertised, flag),
                    method=method,
                    state="overridden" if overridden else "inherited",
                ),
            )

    def test_vector_retrieval_is_refused_by_this_store_and_not_by_the_base_class(self):
        from feast.infra.online_stores.online_store import OnlineStore
        from feast_temporalstore_command import TemporalStoreCommandOnlineStore

        store = self._store()
        for name in ("retrieve_online_documents", "retrieve_online_documents_v2"):
            self.assertIsNot(
                getattr(TemporalStoreCommandOnlineStore, name),
                getattr(OnlineStore, name),
                "{} must be refused here, so the message names this store and the "
                "reason, rather than inherited so it names an abstract "
                "method".format(name),
            )
        with self.assertRaises(NotImplementedError) as caught:
            store.retrieve_online_documents(None, None, [], [0.0], 1)
        self.assertIn("no embedding index", str(caught.exception))
        with self.assertRaises(NotImplementedError) as caught:
            store.retrieve_online_documents_v2(None, None, [], [0.0], 1)
        self.assertIn("no embedding index", str(caught.exception))

# The suite is pinned by name in CI, and a filter that matches nothing exits 0.
# These floors are on the number of tests that actually EXECUTED -- collected
# minus skipped -- because `loadTestsFromModule` collects a class decorated with
# `skipUnless` either way, so a count of collected tests cannot tell a run with
# Feast from a run without it, and cannot tell either from a run where the whole
# Feast tier silently stopped executing.
@unittest.skipUnless(FEAST_AVAILABLE, "Feast is required for response scheduling checks")
class AsyncResponseWorkTests(unittest.IsolatedAsyncioTestCase):
    def test_response_work_budget_accounts_for_output_cells_and_payload_size(self):
        from feast_temporalstore_command import TemporalStoreCommandOnlineStore
        needs_worker = TemporalStoreCommandOnlineStore._read_response_needs_worker
        self.assertFalse(needs_worker([[None, b"value"]], 256))
        self.assertTrue(needs_worker([[b"value"]], 257))
        self.assertFalse(needs_worker([[b"x" * (256 * 1024)]], 1))
        self.assertTrue(needs_worker([[b"x" * (256 * 1024 + 1)]], 1))

    async def test_grouped_read_releases_rows_before_fetching_another_projection(self):
        from weakref import ref
        from feast_temporalstore_command import TemporalStoreCommandOnlineStore

        class Rows(list):
            pass

        store = TemporalStoreCommandOnlineStore()
        previous = None
        async def read(*args):
            nonlocal previous
            if previous is not None:
                self.assertIsNone(previous())
            rows = Rows([[b"value"]])
            previous = ref(rows)
            return rows

        async def populate(*args):
            pass

        store._read_hash_rows_async = read
        store._populate_grouped_response_async = populate
        with mock.patch.object(store, "_get_client"), \
             mock.patch.object(store, "_grouped_read_plans", return_value=[([], [], [], [])] * 2):
            await store._read_features_per_fv_async(None, [object()], {}, {}, None, False, False)
        self.assertIsNotNone(previous)
        self.assertIsNone(previous())

    async def test_large_async_read_only_releases_owned_binary_rows(self):
        from feast_temporalstore_command import TemporalStoreCommandOnlineStore
        from feast_temporalstore_command.client import _BinaryProjectionRows

        store = TemporalStoreCommandOnlineStore()
        client = TemporalStoreClient()
        count = 2049
        args = (None, None, [object()] * count)
        plan = (["key"] * count, ["f", "timestamp"], ["f"], range(count))
        original = store._decode_online_rows
        observed = []

        def decode(rows, *args, **kwargs):
            result = original(rows, *args, **kwargs)
            observed.append((kwargs.get("consume", False), rows[0]))
            return result

        async def batches(*args):
            yield [[None, None] for _ in range(count)]

        with mock.patch.object(store, "_get_client", return_value=client), \
             mock.patch.object(store, "_prepare_online_read", return_value=plan), \
             mock.patch.object(store, "_decode_online_rows", side_effect=decode):
            with mock.patch.object(client, "_get_async_read_transport", return_value=object()), \
                 mock.patch.object(client, "_read_hash_batches_async", side_effect=batches):
                self.assertEqual(await store.online_read_async(*args), [(None, None)] * count)
            client._shared_field_read_supported = False
            shared = _BinaryProjectionRows([[None, None] for _ in range(count)])
            with mock.patch.object(client, "batch_hash_multi_get", return_value=shared):
                self.assertEqual(await store.online_read_async(*args), [(None, None)] * count)

        self.assertEqual(observed, [(True, None), (False, [None, None])])

    async def test_large_duplicate_expansion_uses_a_worker_but_point_rows_do_not(self):
        import threading
        from feast_temporalstore_command import TemporalStoreCommandOnlineStore
        store = TemporalStoreCommandOnlineStore()
        owner = threading.get_ident()
        for output_len, value, offload in ((1, b"value", False), (1000, b"value", True),
                                           (1, b"x" * (256 * 1024 + 1), True)):
            seen, response = [], []
            def populate(rows, specs, layouts, target, *args):
                seen.append(threading.get_ident())
                target.append(rows)
            specs = [(None, ["f"], [[0]], output_len, [])]
            with mock.patch.object(store, "_populate_grouped_response", side_effect=populate):
                await store._populate_grouped_response_async([[value]], specs, [(["f"], [0])], response, False, False)
            self.assertEqual(response, [[[value]]])
            self.assertEqual(seen[0] != owner, offload)


from feast_temporalstore_command.tests.test_async_transport import AsyncReadTransportTests

MINIMUM_EXECUTED_WITHOUT_FEAST = 12
MINIMUM_EXECUTED_WITH_FEAST = 29


def main() -> int:
    loader = unittest.TestLoader()
    suite = loader.loadTestsFromModule(sys.modules[__name__])
    expected = (
        MINIMUM_EXECUTED_WITH_FEAST
        if FEAST_AVAILABLE
        else MINIMUM_EXECUTED_WITHOUT_FEAST
    )
    collected = suite.countTestCases()
    if collected == 0:
        print("FAIL: collected 0 tests", file=sys.stderr)
        return 1
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    executed = result.testsRun - len(result.skipped)
    print(
        f"collected {collected}, executed {executed}, skipped {len(result.skipped)} "
        f"(feast_available={FEAST_AVAILABLE}, floor {expected})"
    )
    if executed < expected:
        print(
            f"FAIL: executed {executed} tests, expected at least {expected}",
            file=sys.stderr,
        )
        return 1
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())
