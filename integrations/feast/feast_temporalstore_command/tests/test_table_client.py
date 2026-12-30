# SPDX-License-Identifier: Apache-2.0
import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

try:
    import temporalstore_sdk
except ImportError:
    temporalstore_sdk = None


@unittest.skipUnless(temporalstore_sdk is not None, "the TemporalStore Python SDK is required")
class TableFeastClientTest(unittest.TestCase):
    def setUp(self):
        from feast_temporalstore_command.table_client import TableFeastClient

        self.patch = patch("feast_temporalstore_command.table_client.TableClient")
        constructor = self.patch.start()
        self.addCleanup(self.patch.stop)
        self.table = constructor.return_value
        self.client = TableFeastClient(
            "example.test:17201", "feast", "online", "legacy", 9999, 40, 10, 1,
            4 * 1024 * 1024, 16, 2,
        )
        self.addCleanup(self.client.close)
        constructor.assert_called_once()
        self.assertEqual(constructor.call_args.args[1:3], ("feast", "online"))

    def test_http_compact_projection_validates_before_yielding_rows(self):
        from feast_temporalstore_command.client import TemporalStoreCommandError
        from feast_temporalstore_command.table_client import _DirectHttpCommands

        pb = temporalstore_sdk.commands
        response = pb.HashBatchGetResponse(status=pb.Status(ok=True))
        row = response.rows.add()
        row.cells.add(value=b"")
        row.cells.add()
        row.cells.add(value=b"\x00\xff")
        rows = _DirectHttpCommands._iter_decoded_projection(response.SerializeToString(), 1)
        self.assertEqual(list(rows), [[b"", None, b"\x00\xff"]])
        with self.assertRaisesRegex(TemporalStoreCommandError, "sent 2 reads"):
            _DirectHttpCommands._iter_decoded_projection(response.SerializeToString(), 2)
        response.errors.add(index=0, status=pb.Status(code="offline", message="shard offline"))
        with self.assertRaisesRegex(TemporalStoreCommandError, "read 0: shard offline"):
            _DirectHttpCommands._iter_decoded_projection(response.SerializeToString(), 1)

    def test_bitmap_projection_preserves_empty_and_missing_cells(self):
        from feast_temporalstore_command.client import TemporalStoreCommandError
        from feast_temporalstore_command.table_client import _decode_bitmap_projection

        pb = temporalstore_sdk.commands
        if not hasattr(pb, "BitmapHashProjectionResponse"):
            self.skipTest("bitmap projection requires the new command schema")
        response = pb.BitmapHashProjectionResponse(status=pb.Status(ok=True))
        row = response.rows.add(presence=b"\x05", values=[b"", b"\x00\xff"])
        self.assertEqual(
            _decode_bitmap_projection(response.SerializeToString(), 1, 3),
            [[b"", None, b"\x00\xff"]],
        )
        for presence in (b"", b"\x01", b"\x81"):
            with self.subTest(presence=presence):
                row.presence = presence
                with self.assertRaisesRegex(TemporalStoreCommandError, "invalid projection presence bitmap"):
                    _decode_bitmap_projection(response.SerializeToString(), 1, 3)
        row.presence = b"\x00"
        del row.values[:]
        response.errors.add(index=0, status=pb.Status(code="offline", message="shard offline"))
        with self.assertRaisesRegex(TemporalStoreCommandError, "read 0: shard offline"):
            _decode_bitmap_projection(response.SerializeToString(), 1, 3)

    def test_direct_grpc_async_reuses_expanded_projection_when_bitmap_is_unimplemented(self):
        import grpc
        from feast_temporalstore_command.table_client import DirectGrpcFeastClient
        from temporalstore_sdk.cache_wire import HashRead

        pb = temporalstore_sdk.commands
        commands = [HashRead("first", ("field",)), HashRead("second", ("field",))]
        client = DirectGrpcFeastClient("localhost", 17202, 1, 4)
        self.addCleanup(client.close)
        sdk = client._table._client

        class Unsupported(grpc.RpcError):
            def code(self):
                return grpc.StatusCode.UNIMPLEMENTED

        response = pb.BatchExecuteResponse(status=pb.Status(ok=True))
        for value in (b"", b"abc"):
            response.responses.add(status=pb.Status(ok=True), values=[value], values_present=b"\x01")

        with patch.object(sdk, "_bitmap_projection") as bitmap, patch.object(
            type(sdk), "batch_project_wire_async", new_callable=AsyncMock, return_value=response,
        ) as expanded:
            bitmap.future.return_value.add_done_callback.side_effect = lambda callback: callback(None)
            bitmap.future.return_value.result.side_effect = Unsupported()
            for _ in range(2):
                self.assertEqual(asyncio.run(client._table.batch_project_async(commands)), response.responses)
            bitmap.future.assert_called_once()
            self.assertEqual(expanded.await_count, 2)
            self.assertIn("timeout_seconds", expanded.await_args_list[0].kwargs)

    def test_projection_streaming_uses_the_same_byte_limit_as_transport(self):
        self.client.max_batch_commands = 4
        keys = ["first", "clé", "third"]
        fields = ["view:wide_" + "x" * 90, "view:_ts"]
        for limit in (1, 250, 4096):
            with self.subTest(limit=limit):
                self.client.max_batch_request_bytes = limit
                groups = list(self.client._projection_groups(keys, fields))
                self.assertEqual(
                    self.client.projection_spans_batches(keys, fields), len(groups) > 1
                )
        self.assertFalse(self.client.projection_spans_batches(keys[:1], fields))
        self.assertTrue(self.client.projection_spans_batches(keys * 2, fields))

    def test_narrow_unconditional_write_requests_only_an_acknowledgement(self):
        from feast_temporalstore_command.table_client import DirectGrpcFeastClient

        pb = temporalstore_sdk.commands
        with patch("feast_temporalstore_command.table_client.CommandClient") as connect:
            rpc = connect.return_value
            rpc.batch_execute.side_effect = [
                pb.BatchExecuteResponse(status=pb.Status(ok=True), acknowledged_count=2),
                pb.BatchExecuteResponse(
                    status=pb.Status(ok=True),
                    responses=[
                        pb.CommandResponse(status=pb.Status(ok=True), integer=1),
                        pb.CommandResponse(status=pb.Status(ok=True), integer=0),
                    ],
                ),
            ]
            with_client = DirectGrpcFeastClient("localhost", 17202, 1, 4)
            self.addCleanup(with_client.close)
            with_client.batch_hash_multi_set(["value"], [("a", [b"x"]), ("b", [b"y"])])
            self.assertEqual(with_client.batch_hash_timestamp_set(
                ["value"], "_ts", [("a", 1, 0, [b"x"]), ("b", 1, 0, [b"y"])],
            ), (1, 1))
        write, conditional = rpc.batch_execute.call_args_list
        self.assertTrue(write.kwargs["acknowledge_only"])
        self.assertFalse(conditional.kwargs["acknowledge_only"])

    def test_direct_grpc_conditional_writes_use_compact_counts(self):
        from feast_temporalstore_command.table_client import DirectGrpcFeastClient

        pb = temporalstore_sdk.commands
        requests = []

        class CompactClient:
            def compact_timestamp_write(self, request):
                requests.append(request)
                return pb.BatchConditionalOutcome(status=pb.Status(ok=True), applied=1, skipped=1)

            def close(self):
                pass

        with patch("feast_temporalstore_command.table_client.CommandClient", return_value=CompactClient()):
            client = DirectGrpcFeastClient("localhost", 17202, 7, 4)
            self.addCleanup(client.close)
            self.assertEqual(client.batch_hash_timestamp_set(
                ["value"], "_ts", [("a", 2, 3, [b"x"]), ("b", 5, 7, [b"y"])], ttl_ms=9,
            ), (1, 1))
        request, = requests
        self.assertEqual((request.shard_id, request.timestamp_field, request.ttl_ms), (7, "_ts", 9))
        self.assertEqual(list(request.fields), ["value"])
        self.assertEqual([(row.key, row.timestamp_seconds, row.timestamp_nanos, list(row.values))
                          for row in request.rows], [("a", 2, 3, [b"x"]), ("b", 5, 7, [b"y"])])

    def test_direct_grpc_wide_conditional_write_uses_one_compact_call_before_fallback(self):
        from google.protobuf.timestamp_pb2 import Timestamp
        from google.protobuf.wrappers_pb2 import BytesValue
        from feast_temporalstore_command.table_client import DirectGrpcFeastClient

        pb = temporalstore_sdk.commands
        stamp = Timestamp(seconds=-4, nanos=20)
        value = BytesValue(value=b"x" * (1024 * 1024))
        fields = ["_ts", "value"]
        expected = pb.HashBatchTimestampRequest(
            shard_id=7, fields=fields, timestamp_field="_ts", ttl_ms=0,
            rows=[pb.HashBatchTimestampRow(key="driver", timestamp_seconds=-4, timestamp_nanos=20,
                                           values=[stamp.SerializeToString(), value.SerializeToString()])],
        )
        for compact_supported in (True, False):
            class CompactClient:
                def compact_timestamp_write_wire(self, body):
                    self.calls.append("wire")
                    self.test.assertEqual(body, expected.SerializeToString())
                    if compact_supported:
                        return pb.BatchConditionalOutcome(status=pb.Status(ok=True), skipped=1)
                    return None

                def compact_timestamp_write(self, request):
                    self.test.fail("typed compact RPC repeated a known refusal")

                def batch_execute(self, shard_id, commands, *, acknowledge_only):
                    self.calls.append("fallback")
                    self.test.assertEqual(shard_id, 7)
                    self.test.assertFalse(acknowledge_only)
                    self.test.assertEqual(len(commands), 1)
                    self.test.assertEqual(commands[0].row, expected.rows[0])
                    return pb.BatchExecuteResponse(status=pb.Status(ok=True), responses=[
                        pb.CommandResponse(status=pb.Status(ok=True), integer=1),
                    ])

                def close(self):
                    pass

            rpc = CompactClient()
            rpc.calls = []
            rpc.test = self
            with self.subTest(compact_supported=compact_supported), patch(
                "feast_temporalstore_command.table_client.CommandClient", return_value=rpc,
            ):
                client = DirectGrpcFeastClient("localhost", 17202, 7, 4)
                self.addCleanup(client.close)
                self.assertEqual(client.write_latest_projection(
                    fields, {"driver": stamp}, {"driver": {"value": value}}, conditional=True, ttl_ms=0,
                ), int(compact_supported))
            self.assertEqual(rpc.calls, ["wire"] if compact_supported else ["wire", "fallback"])

    def test_direct_grpc_wide_unconditional_write_preserves_acknowledgement_and_fallback(self):
        from google.protobuf.timestamp_pb2 import Timestamp
        from google.protobuf.wrappers_pb2 import BytesValue
        from feast_temporalstore_command.table_client import DirectGrpcFeastClient

        pb = temporalstore_sdk.commands
        stamp = Timestamp(seconds=4)
        value = BytesValue(value=b"x" * (1024 * 1024))
        fields = ["_ts", "value"]
        row = pb.HashBatchSetRow(key="driver", values=[stamp.SerializeToString(), value.SerializeToString()])
        expected = pb.SharedHashBatchSetRequest(
            shard_id=7, fields=fields, rows=[row], ttl_ms=0, acknowledge_only=True,
        )
        acknowledged = pb.BatchExecuteResponse(status=pb.Status(ok=True), acknowledged_count=1)

        class CompactClient:
            shared_hash_write_wire = Mock(side_effect=[acknowledged, None])
            batch_execute = Mock(return_value=acknowledged)
            close = Mock()

        rpc = CompactClient()
        with patch("feast_temporalstore_command.table_client.CommandClient", return_value=rpc):
            client = DirectGrpcFeastClient("localhost", 17202, 7, 4)
            self.addCleanup(client.close)
            for _ in range(2):
                self.assertEqual(client.write_latest_projection(
                    fields, {"driver": stamp}, {"driver": {"value": value}}, conditional=False, ttl_ms=0,
                ), 0)
        self.assertEqual([call.args for call in rpc.shared_hash_write_wire.call_args_list],
                         [(expected.SerializeToString(),)] * 2)
        rpc.batch_execute.assert_called_once()
        shard, commands = rpc.batch_execute.call_args.args
        self.assertEqual(shard, 7)
        self.assertTrue(rpc.batch_execute.call_args.kwargs["acknowledge_only"])
        self.assertEqual(commands[0].WhichOneof("kind"), "hash_multi_set_with_ttl")
        self.assertEqual([item.value for item in commands[0].hash_multi_set_with_ttl.entries], list(row.values))

    def test_direct_http_uses_the_binary_batch_endpoint_for_reads_and_vectors(self):
        from feast_temporalstore_command.table_client import DirectHttpFeastClient

        pb = temporalstore_sdk.commands
        client = DirectHttpFeastClient("localhost", 17102, 7, 4)
        self.addCleanup(client.close)
        good = pb.Status(ok=True)
        with patch.object(client._table, "_request_encoded", side_effect=[
            pb.BatchExecuteResponse(
                status=good, responses=[pb.CommandResponse(status=good, integer=23)],
            ).SerializeToString(),
            pb.BatchWriteOutcome(status=good, applied=1).SerializeToString(),
        ]) as post:
            self.assertEqual(client.execute({"kind": "string_len", "key": "row"})["value"], 23)
            self.assertTrue(client.write_wrapped_hash_field("row", "vector", 2, b"\x00\xff", None))
        requests = []
        for call, route in zip(post.call_args_list, ("/batch_execute_protobuf", "/batch_write_protobuf")):
            path, body, content_type = call.args
            self.assertEqual((path, content_type), (route, "application/x-protobuf"))
            frame = pb.BatchExecuteRequest.FromString(body)
            self.assertEqual(frame.shard_id, 7)
            requests.append(frame.commands[0])
        self.assertEqual(requests[0].string_len.key, "row")
        entry, = requests[1].hash_multi_set.entries
        self.assertEqual(pb.StringSet.FromString(entry.value).value, b"\x00\xff")

    def test_http_hash_writes_share_fields_and_preserve_conditional_counts(self):
        from feast_temporalstore_command.client import TemporalStoreCommandError
        from feast_temporalstore_command.table_client import DirectHttpFeastClient

        pb = temporalstore_sdk.commands
        client = DirectHttpFeastClient("localhost", 17102, 7, 4)
        self.addCleanup(client.close)
        good = pb.Status(ok=True)
        with patch.object(client._table, "_request_encoded", side_effect=[
            pb.BatchWriteOutcome(status=good, applied=2).SerializeToString(),
            pb.BatchConditionalOutcome(status=good, applied=1, skipped=1).SerializeToString(),
            TemporalStoreCommandError("http_404", "missing"),
            pb.BatchWriteOutcome(status=good, applied=2).SerializeToString(),
            pb.BatchWriteOutcome(status=good, applied=2).SerializeToString(),
        ]) as post:
            rows = [("a", [b"1"]), ("b", [b"2"])]
            client.batch_hash_multi_set(["value"], rows, ttl_ms=0)
            self.assertEqual(client.batch_hash_timestamp_set(
                ["value"], "time", [("a", 2, 0, [b"1"]), ("b", 1, 0, [b"2"])],
            ), (1, 1))
            client.batch_hash_multi_set(["value"], rows, ttl_ms=0)
            client.batch_hash_multi_set(["value"], rows, ttl_ms=0)
        calls = [call.args for call in post.call_args_list]
        self.assertEqual([path for path, _, _ in calls], [
            "/batch_hash_multi_set_protobuf", "/batch_hash_timestamp_set_protobuf",
            "/batch_hash_multi_set_protobuf", "/batch_write_protobuf", "/batch_write_protobuf",
        ])
        shared = pb.HashBatchSetRequest.FromString(calls[0][1])
        self.assertTrue(shared.HasField("ttl_ms"))
        self.assertEqual((shared.shard_id, list(shared.fields), shared.ttl_ms), (7, ["value"], 0))

    def test_http_latest_materialization_falls_back_when_interleaved_route_is_missing(self):
        from google.protobuf.timestamp_pb2 import Timestamp
        from feast_temporalstore_command.client import TemporalStoreCommandError
        from feast_temporalstore_command.table_client import DirectHttpFeastClient

        pb = temporalstore_sdk.commands
        client = DirectHttpFeastClient("localhost", 17102, 7, 4)
        self.addCleanup(client.close)
        stamp = Timestamp(seconds=4)
        timestamps = {"a": stamp, "b": stamp}
        values = {key: {"value": stamp} for key in timestamps}
        outcome = pb.BatchConditionalOutcome(status=pb.Status(ok=True), applied=1, skipped=1).SerializeToString()
        with patch.object(client._table, "_request_encoded", side_effect=[
            TemporalStoreCommandError("http_404", "missing"), outcome, outcome,
        ]) as post:
            for _ in range(2):
                self.assertEqual(client.write_latest_projection(
                    ["_ts", "value"], timestamps, values, conditional=True, ttl_ms=None, interleaved=True,
                ), 1)
        self.assertIs(client._interleaved_conditional_write_supported, False)
        calls = [call.args for call in post.call_args_list]
        self.assertEqual([path for path, _, _ in calls], [
            "/batch_hash_timestamp_set_interleaved_protobuf",
            "/batch_hash_timestamp_set_protobuf",
            "/batch_hash_timestamp_set_protobuf",
        ])
        self.assertEqual(calls[0][1], calls[1][1])

    def test_http_wide_latest_writes_match_generated_protobuf(self):
        from google.protobuf.timestamp_pb2 import Timestamp
        from google.protobuf.wrappers_pb2 import BytesValue
        from feast_temporalstore_command import _wire
        from feast_temporalstore_command.client import TemporalStoreCommandError
        from feast_temporalstore_command.table_client import DirectHttpFeastClient

        pb = temporalstore_sdk.commands
        client = DirectHttpFeastClient("localhost", 17102, 7, 4)
        self.addCleanup(client.close)
        timestamp = Timestamp(seconds=-4, nanos=20)
        value = BytesValue(value=b"x" * (1024 * 1024))
        fields = ["_ts", "value"]
        rows = {"driver": {"value": value}}
        encoded = [timestamp.SerializeToString(), value.SerializeToString()]
        for conditional in (False, True):
            if conditional:
                paths = ["/batch_hash_timestamp_set_interleaved_protobuf", "/batch_hash_timestamp_set_protobuf"]
                encoder = "encode_timestamp_rows_request"
                response = pb.BatchConditionalOutcome(status=pb.Status(ok=True), applied=1)
                expected = pb.HashBatchTimestampRequest(
                    shard_id=7, fields=fields, timestamp_field="_ts", ttl_ms=0,
                    rows=[pb.HashBatchTimestampRow(key="driver", timestamp_seconds=-4,
                                                  timestamp_nanos=20, values=encoded)],
                )
            else:
                paths = ["/batch_hash_multi_set_protobuf"]
                encoder = "encode_set_rows_request"
                response = pb.BatchWriteOutcome(status=pb.Status(ok=True), applied=1)
                expected = pb.HashBatchSetRequest(
                    shard_id=7, fields=fields, ttl_ms=0,
                    rows=[pb.HashBatchSetRow(key="driver", values=encoded)],
                )
            posted = []

            def reply(path, body, content_type):
                posted.append((path, len(body), b"".join(body), content_type))
                if path == "/batch_hash_timestamp_set_interleaved_protobuf":
                    raise TemporalStoreCommandError("http_404", "older node")
                return response.SerializeToString()

            with self.subTest(conditional=conditional), patch.object(
                _wire, encoder, wraps=getattr(_wire, encoder),
            ) as encode, patch.object(
                client._table, "_request_encoded", side_effect=reply,
            ):
                self.assertEqual(client.write_latest_projection(
                    fields, {"driver": timestamp}, rows, conditional=conditional, ttl_ms=0, interleaved=True,
                ), 0)
                encode.assert_called_once()
                wire = expected.SerializeToString()
                self.assertEqual(posted, [(path, len(wire), wire, "application/x-protobuf") for path in paths])

    def test_client_selects_transport_and_respects_explicit_ports(self):
        from feast_temporalstore_command.online_store import (
            TemporalStoreCommandOnlineStore, TemporalStoreCommandOnlineStoreConfig,
        )
        from feast_temporalstore_command.table_client import DirectGrpcFeastClient, DirectHttpFeastClient

        store = TemporalStoreCommandOnlineStore()
        self.addCleanup(store.close)
        config = SimpleNamespace(online_store=TemporalStoreCommandOnlineStoreConfig(transport="http"))
        client = store._get_client(config)
        self.assertIsInstance(client, DirectHttpFeastClient)
        self.assertEqual(client.port, 17102)
        self.assertIs(store._get_client(config), client)
        config.online_store = TemporalStoreCommandOnlineStoreConfig()
        grpc_client = store._get_client(config)
        self.assertIsInstance(grpc_client, DirectGrpcFeastClient)
        self.assertEqual(grpc_client.port, 17202)
        config.online_store = TemporalStoreCommandOnlineStoreConfig(transport="http", port=18082)
        self.assertEqual(store._get_client(config).port, 18082)

    def test_http_projection_shares_fields_and_caches_a_missing_endpoint(self):
        from feast_temporalstore_command.client import TemporalStoreCommandError
        from feast_temporalstore_command.table_client import DirectHttpFeastClient
        import wire_fixtures

        pb = temporalstore_sdk.commands
        client = DirectHttpFeastClient("localhost", 17102, 7, 4)
        self.addCleanup(client.close)
        keys, fields = ["a", "b"], ["feature", "_ts"]
        expected = [[b"one", None], [b"", b"timestamp"]]
        good = pb.Status(ok=True)
        expanded = pb.BatchExecuteResponse(status=good, responses=[
            pb.CommandResponse(status=good, values=[b"one", b""], values_present=b"\x01"),
            pb.CommandResponse(status=good, values=[b"", b"timestamp"], values_present=b"\x03"),
        ]).SerializeToString()

        with patch.object(client._table, "_request_encoded", side_effect=[
            wire_fixtures.get_response(expected),
            TemporalStoreCommandError("http_404", "missing"),
            expanded,
            expanded,
        ]) as post:
            for _ in range(3):
                self.assertEqual(client.batch_hash_multi_get(keys, fields), expected)
        calls = [call.args for call in post.call_args_list]
        self.assertEqual([path for path, _, _ in calls], [
            "/batch_hash_multi_get_protobuf", "/batch_hash_multi_get_protobuf",
            "/batch_execute_protobuf", "/batch_execute_protobuf",
        ])
        self.assertEqual(pb.HashBatchGetRequest.FromString(calls[0][1]), pb.HashBatchGetRequest(
            shard_id=7, keys=keys, fields=fields,
        ))
        self.assertTrue(all(content_type == "application/x-protobuf" for _, _, content_type in calls))

    def test_http_async_projection_uses_the_pool_and_awaits_close(self):
        from feast_temporalstore_command.table_client import DirectHttpFeastClient
        import wire_fixtures

        pb = temporalstore_sdk.commands
        client = DirectHttpFeastClient("localhost", 17102, 7, 4)
        read = AsyncMock(return_value=wire_fixtures.get_response([[b"value"], [None]]))
        pool = SimpleNamespace(read=read)

        async def run():
            try:
                with (
                    patch.object(client._table, "_get_async_read_transport", return_value=pool),
                    patch.object(client._table, "_request_encoded", side_effect=AssertionError("blocking HTTP")),
                ):
                    self.assertEqual(await client.batch_hash_multi_get_async(["a", "b"], ["f"]), [[b"value"], [None]])
                    chunks = [rows async for rows in client.iter_projection_batches_async(["a", "b"], ["f"])]
                    self.assertEqual(chunks, [[[b"value"], [None]]])
            finally:
                with patch.object(client._table, "aclose", new_callable=AsyncMock) as close:
                    await client.aclose()
                    close.assert_awaited_once()

        asyncio.run(run())
        self.assertEqual(read.await_count, 2)
        for call in read.await_args_list:
            path, body = call.args
            self.assertEqual(path, "/batch_hash_multi_get_protobuf")
            self.assertEqual(pb.HashBatchGetRequest.FromString(body), pb.HashBatchGetRequest(
                shard_id=7, keys=["a", "b"], fields=["f"],
            ))

    def test_online_stream_borrows_only_with_grpc_prefetch(self):
        from feast_temporalstore_command.table_client import DirectGrpcFeastClient, DirectHttpFeastClient

        async def run():
            for client_type, prefetch, expected_borrow in (
                (DirectGrpcFeastClient, 1, False),
                (DirectGrpcFeastClient, 2, True),
                (DirectHttpFeastClient, 2, False),
            ):
                client = client_type("localhost", 17102, 7, 4)
                client.max_batch_commands = 1
                client.max_async_read_batches = prefetch
                read = AsyncMock(return_value=[[b"value"]])
                try:
                    with patch.object(client, "_read_projection_async", read):
                        result = [rows async for rows in client._iter_online_projection_batches_async(
                            ["first", "second"], ["feature"],
                        )]
                        self.assertEqual(result, [[[b"value"]], [[b"value"]]])
                        self.assertEqual(read.await_count, 2)
                        self.assertEqual(
                            [call.kwargs.get("borrow_large", False) for call in read.await_args_list],
                            [expected_borrow, expected_borrow],
                        )
                        read.reset_mock()
                        result = [rows async for rows in client.iter_projection_batches_async(
                            ["first", "second"], ["feature"],
                        )]
                        self.assertEqual(result, [[[b"value"]], [[b"value"]]])
                        self.assertTrue(all(not call.kwargs for call in read.await_args_list))
                finally:
                    await client.aclose()

        asyncio.run(run())

    def test_direct_grpc_shard_uses_typed_commands_and_write_acknowledgements(self):
        from feast_temporalstore_command.table_client import DirectGrpcFeastClient

        pb = temporalstore_sdk.commands
        with patch("feast_temporalstore_command.table_client.CommandClient") as connect:
            rpc = connect.return_value
            rpc.batch_execute.side_effect = [
                pb.BatchExecuteResponse(status=pb.Status(ok=True), acknowledged_count=1),
                pb.BatchExecuteResponse(
                    status=pb.Status(ok=True),
                    responses=[pb.CommandResponse(status=pb.Status(ok=True), integer=17)],
                ),
            ]
            client = DirectGrpcFeastClient("::1", 17202, 9, 4)
            self.addCleanup(client.close)
            client.batch_write([{"kind": "feature_append", "key": "series",
                                 "points": [{"timestamp_ms": 1, "value": b"v"}]}])
            self.assertEqual(client.batch_execute([{"kind": "feature_agg_query", "key": "series",
                                                   "start_ms": 0, "end_ms": 2, "aggregator": "sum"}]),
                             [{"kind": "aggregate", "value": 17}])
        connect.assert_called_once_with("[::1]:17202", timeout_seconds=4)
        write, read = rpc.batch_execute.call_args_list
        self.assertEqual(write.args[0], 9)
        self.assertTrue(write.kwargs["acknowledge_only"])
        self.assertTrue(write.args[1][0].HasField("feature_append"))
        self.assertFalse(read.kwargs["acknowledge_only"])

    def test_direct_grpc_uses_shared_rows_for_three_timestamped_fields(self):
        from feast_temporalstore_command.table_client import DirectGrpcFeastClient
        from temporalstore_sdk.cache_wire import HashWrite

        pb = temporalstore_sdk.commands
        with patch("feast_temporalstore_command.table_client.CommandClient") as connect:
            rpc = connect.return_value
            rpc.batch_execute.return_value = pb.BatchExecuteResponse(
                status=pb.Status(ok=True),
                responses=[
                    pb.CommandResponse(status=pb.Status(ok=True), integer=1),
                    pb.CommandResponse(status=pb.Status(ok=True), integer=0),
                ],
            )
            client = DirectGrpcFeastClient("localhost", 17202, 9, 4)
            self.addCleanup(client.close)
            fields = ("_ts", "first", "second")
            rows = [("a", 4, 5, [b"ts", b"x", b""]), ("b", 3, 0, [b"old", b"y", b"z"])]
            self.assertEqual(client.batch_hash_timestamp_set(fields, "_ts", rows, ttl_ms=0), (1, 1))
        shard, commands = rpc.batch_execute.call_args.args
        self.assertEqual(shard, 9)
        self.assertEqual(commands, [
            HashWrite(
                fields,
                pb.HashBatchTimestampRow(
                    key=key, timestamp_seconds=seconds, timestamp_nanos=nanos, values=values,
                ),
                0,
                "_ts",
            )
            for key, seconds, nanos, values in rows
        ])

    def test_prepared_history_validates_before_dispatch_and_keeps_command_order(self):
        from feast.protos.feast.types.Value_pb2 import Value

        payload = Value(int64_val=7)
        latest = [("row", ("f",), [b"latest"])]
        tracking = [{"kind": "set_add", "key": "tracked", "member": b"row"}]
        with patch.object(self.client, "_write_commands") as write:
            with self.assertRaisesRegex(ValueError, "invalid history timestamp"):
                self.client.write_prepared_history(
                    latest, ({"raw": [(10, payload)]}, {"number": [(-1, b"7")]}), tracking, 9000,
                )
            write.assert_not_called()
            emitted = []
            write.side_effect = lambda commands, **kwargs: emitted.extend(commands)
            self.client.write_prepared_history(
                latest, ({"raw": [(10, payload), (20, payload)]}, {"number": [(10, b"7")]}),
                tracking, 9000,
            )
        self.assertEqual([command.WhichOneof("kind") for command in emitted], [
            "hash_multi_set_with_ttl", "feature_append_with_ttl", "feature_append_with_ttl", "set_add",
        ])
        latest_write = emitted[0].hash_multi_set_with_ttl
        self.assertEqual(latest_write.ttl_ms, 9000)
        self.assertEqual([(entry.field, entry.value) for entry in latest_write.entries], [("f", b"latest")])
        raw, numeric = [command.feature_append_with_ttl for command in emitted[1:3]]
        self.assertEqual(raw.ttl_ms, 9000)
        self.assertEqual([(point.timestamp_ms, point.value) for point in raw.points],
                         [(10, payload.SerializeToString()), (20, payload.SerializeToString())])
        self.assertEqual(numeric.points[0].value, b"7")

    def test_proxy_grpc_expands_shared_commands_before_sending(self):
        from feast_temporalstore_command.table_client import _ProxyGrpcCommands

        with patch("feast_temporalstore_command.table_client.ProxyTableClient") as constructor:
            table = constructor.return_value
            table.batch_write_failures.return_value = []
            adapter = _ProxyGrpcCommands(table)
            self.assertEqual(list(adapter.batch_write_failures([temporalstore_sdk.DeleteCommand("key", None, 16)])), [])
            self.assertEqual(next(table.batch_write_failures.call_args.args[0]).feature_delete.key, "key")

    def test_history_and_tracking_accept_binary_and_legacy_values(self):
        from feast_temporalstore_command.table_client import _command

        for values in ([b"", b"\x00\xff"], [b"", "AP8="], [[], [0, 255]]):
            with self.subTest(values=values):
                points = [
                    {"timestamp_ms": index, "value": value}
                    for index, value in enumerate(values)
                ]
                document = {"kind": "feature_append_with_ttl", "key": "history",
                            "ttl_ms": 100, "points": points}
                command = _command(document).feature_append_with_ttl
                self.assertEqual([point.value for point in command.points], [b"", b"\x00\xff"])
                self.assertEqual([point.timestamp_ms for point in command.points], [0, 1])
                self.assertEqual([point["value"] for point in points], values)
                tracking = _command({"kind": "set_add_many", "key": "tracked", "members": values})
                self.assertEqual(list(tracking.set_add_many.members), [b"", b"\x00\xff"])

    def test_single_history_point_keeps_command_and_timestamp(self):
        from feast_temporalstore_command.table_client import _command

        point = {"timestamp_ms": 1760000000000, "value": b"\x00\xff"}
        for kind, extra in (("feature_append", {}), ("feature_append_with_ttl", {"ttl_ms": 60})):
            expected = temporalstore_sdk.commands.Command(**{
                kind: {"key": "série", "points": [point], **extra},
            })
            for value in (point["value"], "AP8=", [0, 255]):
                with self.subTest(kind=kind, value=value):
                    points = [{**point, "value": value}]
                    document = {"kind": kind, "key": "série", "points": points, **extra}
                    actual = _command(document)
                    self.assertEqual(actual.SerializeToString(), expected.SerializeToString())
                    self.assertEqual(document["points"][0]["value"], value)
                    with self.assertRaises(ValueError):
                        _command({**document, "unsupported_field": 1})

    def test_batch_preflights_history_rows_and_retains_validated_values(self):
        self.client.max_write_batch_commands = 1
        first = {"kind": "feature_append", "key": "first",
                 "points": [{"timestamp_ms": 1, "value": b"first"}]}
        second = {"kind": "feature_append_with_ttl", "key": "second", "ttl_ms": 50,
                  "points": [{"timestamp_ms": 2, "value": b"second"}]}
        invalid = {**second, "points": [{"timestamp_ms": -1, "value": b"invalid"}]}
        with self.assertRaises(ValueError):
            self.client.batch_write([first, invalid])
        self.table.batch_execute.assert_not_called()

        writes = []
        def write(commands):
            writes.extend(commands)
            second["points"][0]["value"] = b"changed"
            return []

        self.table.batch_execute.side_effect = write
        self.client.batch_write([first, second])
        self.assertEqual(len(writes), 2)
        first_append, second_append = writes[0].feature_append, writes[1].feature_append_with_ttl
        self.assertEqual(first_append.points[0].value, b"first")
        self.assertEqual(second_append.points[0].value, b"second")
        self.assertEqual(second_append.ttl_ms, 50)

    def test_distributed_table_requires_grpc_metadata(self):
        from feast_temporalstore_command.table_client import TableFeastClient

        with self.assertRaisesRegex(ValueError, "grpc:// or grpcs://"):
            TableFeastClient(
                "http://example.test", "feast", "online", "legacy", 9999, 40, 10, 1,
                4 * 1024 * 1024, 16, 2,
            )

    def test_sync_and_async_reads_preserve_missing_and_empty_binary_fields(self):
        pb = temporalstore_sdk.commands

        def serve(batch):
            command = batch[0].hash_multi_get
            self.assertEqual(list(command.fields), ["empty", "missing"])
            self.assertIn(command.key, ("key-a", "key-b"))
            return [pb.CommandResponse(
                status=pb.Status(ok=True), values=[b"", b""], values_present=bytes((1,)),
            )]

        self.table.batch_execute.side_effect = serve
        keys, fields = ["key-a", "key-b"], ["empty", "missing"]
        self.assertEqual(self.client.batch_hash_multi_get(keys, fields), [[b"", None]] * 2)
        self.assertEqual(asyncio.run(self.client.batch_hash_multi_get_async(keys, fields)),
                         [[b"", None]] * 2)

    def test_conditional_writes_preserve_ttl_and_count_skips(self):
        pb = temporalstore_sdk.commands
        self.table.batch_execute.return_value = [
            pb.CommandResponse(status=pb.Status(ok=True), integer=1),
            pb.CommandResponse(status=pb.Status(ok=True), integer=0),
        ]
        result = self.client.batch_hash_timestamp_set(
            ["value"], "_ts", [("first", 5, 2, [b""]), ("second", 3, 4, [b"abc"])],
            ttl_ms=30000,
        )
        self.assertEqual(result, (1, 1))
        first, second = [command.hash_multi_set_if_timestamp_older
                         for command in self.table.batch_execute.call_args.args[0]]
        self.assertEqual((first.key, first.timestamp_seconds, first.timestamp_nanos, first.ttl_ms),
                         ("first", 5, 2, 30000))
        self.assertEqual((first.entries[0].value, second.entries[0].value), (b"", b"abc"))

    def test_async_projection_refills_an_available_worker_before_the_first_batch_returns(self):
        from threading import Event

        release_first = Event()

        async def run():
            loop = asyncio.get_running_loop()
            third_started = asyncio.Event()

            def read(batch):
                key = batch[0].hash_multi_get.key
                if key == "first":
                    release_first.wait(timeout=5)
                if key == "third":
                    loop.call_soon_threadsafe(third_started.set)
                return [[key.encode()]]

            with patch.object(self.client, "_read_projection", side_effect=read):
                task = asyncio.create_task(self.client.batch_hash_multi_get_async(
                    ["first", "second", "third"], ["feature"],
                ))
                try:
                    await asyncio.wait_for(third_started.wait(), timeout=2)
                finally:
                    release_first.set()
                    result = await task
            self.assertEqual(result, [[b"first"], [b"second"], [b"third"]])

        asyncio.run(run())

    def test_projected_writes_validate_later_rows_before_sending(self):
        rows = [("first", [b"valid"])] * 16 + [("last", [])]
        with self.assertRaisesRegex(ValueError, "matching lengths"):
            self.client.batch_hash_multi_set(["value"], rows, ttl_ms=0)
        wide_rows = [("first", [b"valid"] * 4)] * 16 + [("last", [])]
        with self.assertRaisesRegex(ValueError, "matching lengths"):
            self.client.batch_hash_multi_set(["a", "b", "c", "d"], wide_rows, ttl_ms=0)
        with self.assertRaisesRegex(ValueError, "matching lengths"):
            self.client.batch_hash_timestamp_set(
                ["value"], "_ts", [(key, 5, 0, values) for key, values in rows],
            )
        self.table.batch_execute.assert_not_called()

    def test_projected_timestamp_writes_count_applied_and_stale_rows(self):
        pb = temporalstore_sdk.commands
        self.table.batch_execute.return_value = [
            pb.CommandResponse(status=pb.Status(ok=True), integer=1),
            pb.CommandResponse(status=pb.Status(ok=True), integer=0),
        ]
        fields = ["a", "b", "c", "d"]
        rows = [("first", 10, 1, [b"v"] * 4), ("second", 9, 2, [b"x"] * 4)]
        self.assertEqual(self.client.batch_hash_timestamp_set(fields, "_ts", rows), (1, 1))

    def test_one_aggregate_window_uses_the_direct_unary_rpc(self):
        from feast_temporalstore_command.client import TemporalStoreCommandError
        from feast_temporalstore_command.table_client import DirectGrpcFeastClient

        pb = temporalstore_sdk.commands
        with patch("feast_temporalstore_command.table_client.CommandClient") as connect:
            rpc = connect.return_value
            client = DirectGrpcFeastClient("localhost", 17202, 7, 4)
            self.addCleanup(client.close)
            rpc.execute.return_value = pb.ExecuteResponse(
                status=pb.Status(ok=True),
                response=pb.CommandResponse(status=pb.Status(ok=True), integer=-8),
            )
            windows = [("series", "feature_proto_agg_query", 1000, 2000, "sum", None)]
            self.assertEqual(client.batch_feature_aggregate_windows(windows), [-8])
            shard, command = rpc.execute.call_args.args
            self.assertEqual(shard, 7)
            self.assertEqual(command.feature_proto_agg_query.key, "series")
            self.assertFalse(command.feature_proto_agg_query.HasField("count"))
            rpc.batch_execute.assert_not_called()

            rpc.execute.return_value = pb.ExecuteResponse(status=pb.Status(code="unavailable", message="offline"))
            with self.assertRaisesRegex(TemporalStoreCommandError, "offline"):
                client.batch_feature_aggregate_windows(windows)

    def test_grpc_aggregate_shares_a_key_and_preserves_empty_count(self):
        from feast_temporalstore_command.table_client import DirectGrpcFeastClient

        pb = temporalstore_sdk.commands
        with patch("feast_temporalstore_command.table_client.CommandClient") as connect:
            rpc = connect.return_value
            client = DirectGrpcFeastClient("localhost", 17202, 7, 4)
            self.addCleanup(client.close)
            rpc.shared_feature_aggregate.return_value = pb.BatchExecuteResponse(
                status=pb.Status(ok=True),
                responses=[
                    pb.CommandResponse(status=pb.Status(ok=True), integer=-8),
                    pb.CommandResponse(status=pb.Status(ok=True), integer=0),
                ],
            )
            windows = [
                ("series", "feature_proto_agg_query", 1000, 2000, "sum", None),
                ("series", "feature_proto_agg_query", 1001, 2000, "sum", 0),
            ]
            self.assertEqual(client.batch_feature_aggregate_windows(windows), [-8, 0])
            request, = rpc.shared_feature_aggregate.call_args.args
            self.assertEqual((request.shard_id, request.aggregator, request.windows.key), (7, "sum", "series"))
            self.assertTrue(request.protobuf_values)
            self.assertFalse(request.windows.windows[0].HasField("count"))
            self.assertTrue(request.windows.windows[1].HasField("count"))
            self.assertEqual(request.windows.windows[1].count, 0)
            rpc.batch_execute.assert_not_called()

    def test_http_aggregate_shares_a_window_and_falls_back_once(self):
        from feast_temporalstore_command.client import TemporalStoreCommandError
        from feast_temporalstore_command.table_client import DirectHttpFeastClient

        pb = temporalstore_sdk.commands
        client = DirectHttpFeastClient("localhost", 17102, 7, 4)
        self.addCleanup(client.close)
        raw = pb.BatchExecuteResponse(
            status=pb.Status(ok=True),
            responses=[
                pb.CommandResponse(status=pb.Status(ok=True), integer=4),
                pb.CommandResponse(status=pb.Status(ok=True), integer=2),
            ],
        ).SerializeToString()
        windows = [(key, "feature_agg_query", 1000, 2000, "count", 0) for key in ("a", "b")]
        with patch.object(client._table, "_request_read_encoded", side_effect=TemporalStoreCommandError(
            "http_404", "old datanode",
        )) as projected, patch.object(client._table, "_request_encoded", return_value=raw) as legacy:
            self.assertEqual(client.batch_feature_aggregate_windows(windows), [4, 2])
            self.assertEqual(client.batch_feature_aggregate_windows(windows), [4, 2])
        projected.assert_called_once()
        path, wire, _ = projected.call_args.args
        self.assertEqual(path, "/batch_feature_aggregate_protobuf")
        request = pb.SharedFeatureAggregateRequest.FromString(wire)
        self.assertEqual(list(request.keys.keys), ["a", "b"])
        self.assertTrue(request.keys.window.HasField("count"))
        self.assertEqual(legacy.call_count, 2)

    def test_aggregate_preserves_negative_values_and_response_kind(self):
        pb = temporalstore_sdk.commands
        self.table.batch_execute.return_value = [
            pb.CommandResponse(status=pb.Status(ok=True), integer=-4)
        ]
        self.assertEqual(
            self.client.execute({
                "kind": "feature_proto_agg_query", "key": "series",
                "start_ms": 1000, "end_ms": 2000, "aggregator": "sum", "count": None,
            }),
            {"kind": "aggregate", "value": -4},
        )
        self.assertEqual(self.client.batch_feature_aggregates([{
            "kind": "feature_proto_agg_query", "key": "series",
            "start_ms": 1000, "end_ms": 2000, "aggregator": "sum", "count": None,
        }]), [-4])
        command = self.table.batch_execute.call_args.args[0][0].feature_proto_agg_query
        self.assertEqual(command.key, "series")
        self.assertFalse(command.HasField("count"))
        self.client.max_batch_commands = 2
        self.table.batch_execute.return_value = [
            pb.CommandResponse(status=pb.Status(ok=True), integer=-4),
            pb.CommandResponse(status=pb.Status(ok=True), integer=0),
        ]
        values = self.client.batch_feature_aggregate_windows([
            ("series", "feature_proto_agg_query", 1000, 2000, "sum", None),
            ("raw", "feature_agg_query", 1000, 2000, "count", 0),
        ])
        self.assertEqual(values, [-4, 0])
        first, second = self.table.batch_execute.call_args.args[0]
        self.assertFalse(first.feature_proto_agg_query.HasField("count"))
        self.assertTrue(second.feature_agg_query.HasField("count"))
        self.assertEqual((second.feature_agg_query.key, second.feature_agg_query.count), ("raw", 0))


@unittest.skipUnless(temporalstore_sdk is not None, "the TemporalStore Python SDK is required")
class TableFeastWireTest(unittest.TestCase):
    def test_direct_grpc_caches_legacy_timestamp_fallback_for_three_fields(self):
        from concurrent.futures import ThreadPoolExecutor

        import grpc
        from temporalstore.v1.temporalstore_pb2_grpc import (
            TemporalStoreServiceServicer, add_TemporalStoreServiceServicer_to_server,
        )

        from feast_temporalstore_command.table_client import DirectGrpcFeastClient

        pb = temporalstore_sdk.commands
        shared, expanded = [], []

        class LegacyNode(TemporalStoreServiceServicer):
            def BatchHashTimestampSet(self, request, context):
                shared.append(request)
                context.abort(grpc.StatusCode.UNIMPLEMENTED, "legacy datanode")

            def BatchExecute(self, request, context):
                expanded.append(request)
                return pb.BatchExecuteResponse(status=pb.Status(ok=True), responses=[
                    pb.CommandResponse(status=pb.Status(ok=True), integer=1),
                    pb.CommandResponse(status=pb.Status(ok=True), integer=0),
                ])

        with ThreadPoolExecutor(max_workers=1) as workers:
            server = grpc.server(workers)
            add_TemporalStoreServiceServicer_to_server(LegacyNode(), server)
            port = server.add_insecure_port("127.0.0.1:0")
            server.start()
            try:
                client = DirectGrpcFeastClient("127.0.0.1", port, 7, 4)
                try:
                    rows = [("current", 20, 1, [b"stamp", b"", b"\xff"]),
                            ("old", 10, 0, [b"old", b"value", b""])]
                    for _ in range(2):
                        self.assertEqual(client.batch_hash_timestamp_set(
                            ["_ts", "first", "second"], "_ts", rows, ttl_ms=0,
                        ), (1, 1))
                finally:
                    client.close()
            finally:
                server.stop(0).wait(timeout=3)

        self.assertEqual(len(shared), 1)
        self.assertEqual(shared[0].shard_id, 7)
        self.assertEqual(len(expanded), 2)
        self.assertEqual(expanded[0], expanded[1])
        for command, (key, seconds, nanos, values) in zip(expanded[0].commands, rows, strict=True):
            write = command.hash_multi_set_if_timestamp_older
            self.assertEqual((write.key, write.timestamp_seconds, write.timestamp_nanos), (key, seconds, nanos))
            self.assertTrue(write.HasField("ttl_ms"))
            self.assertEqual(write.ttl_ms, 0)
            self.assertEqual([entry.value for entry in write.entries], values)

    def test_routes_projected_reads_and_conditional_writes_to_the_elected_shards(self):
        from concurrent.futures import ThreadPoolExecutor
        from contextlib import ExitStack

        import grpc
        from temporalstore.v1.temporalstore_pb2_grpc import (
            MetadataServiceServicer, TemporalStoreServiceServicer,
            add_MetadataServiceServicer_to_server, add_TemporalStoreServiceServicer_to_server,
        )

        from feast_temporalstore_command.table_client import TableFeastClient

        pb = temporalstore_sdk.commands
        metadata_requests = []
        shard_requests = {}
        keys = ("123456789", "model/0/tp/1/rank/0/chunk/0000000000000000")
        read_fields = ("value", "empty", "missing")

        class DataShard(TemporalStoreServiceServicer):
            def __init__(self, shard_id, generation, key, value):
                self.shard_id, self.generation, self.key, self.value = shard_id, generation, key, value

            def BatchExecuteChecked(self, request, context):
                self_case.assertEqual((request.shard_id, request.load_version),
                                      (self.shard_id, self.generation))
                shard_requests.setdefault(self.shard_id, []).append([
                    command.WhichOneof("kind") for command in request.commands
                ])
                responses = []
                for command in request.commands:
                    if command.HasField("hash_multi_get"):
                        read = command.hash_multi_get
                        self_case.assertEqual((read.key, tuple(read.fields)), (self.key, read_fields))
                        responses.append(pb.CommandResponse(
                            status=pb.Status(ok=True), values=[self.value, b"", b""],
                            values_present=b"\x03",
                        ))
                    else:
                        self_case.assertTrue(command.HasField("hash_multi_set_if_timestamp_older"))
                        write = command.hash_multi_set_if_timestamp_older
                        self_case.assertEqual((write.key, write.ttl_ms), (self.key, 30000))
                        self_case.assertEqual(write.entries[0].value, self.value)
                        responses.append(pb.CommandResponse(
                            status=pb.Status(ok=True), integer=int(self.shard_id == 74),
                        ))
                return pb.BatchExecuteResponse(status=pb.Status(ok=True), responses=responses)

        class Metadata(MetadataServiceServicer):
            def GetTableTopology(self, request, context):
                metadata_requests.append((request.namespace_name, request.table_name))
                topology = pb.MetadataTableTopologyResponse(
                    status=pb.Status(ok=True), table_id=7, topology_version=42,
                    first_shard_id=73, shard_count=2,
                )
                for shard_id, generation, target in routes:
                    topology.shards.add(shard_id=shard_id, uses_raft_route=True,
                                        primary_grpc=target, load_version=generation)
                return topology

        self_case = self
        with ExitStack() as stack:
            def start(servicer, register):
                workers = stack.enter_context(ThreadPoolExecutor(max_workers=2))
                server = grpc.server(workers)
                register(servicer, server)
                port = server.add_insecure_port("127.0.0.1:0")
                server.start()
                stack.callback(lambda: server.stop(0).wait(timeout=3))
                return f"127.0.0.1:{port}"

            values = (b"J\x00\xff", b"I\x00\xff")
            routes = [
                (shard, version, start(DataShard(shard, version, key, value),
                                       add_TemporalStoreServiceServicer_to_server))
                for shard, version, key, value in zip((74, 73), (11, 7), keys, values)
            ]
            metadata = start(Metadata(), add_MetadataServiceServicer_to_server)
            client = TableFeastClient(
                f"grpc://{metadata}", "feast", "online", "legacy", 9999, 40, 3, 1,
                4 * 1024 * 1024, 16, 2,
            )
            stack.callback(client.close)

            projection = [[value, b"", None] for value in values]
            self.assertEqual(client.batch_hash_multi_get(keys, read_fields), projection)
            self.assertEqual(asyncio.run(client.batch_hash_multi_get_async(keys, read_fields)),
                             projection)
            records = [(key, 5, 2, [value]) for key, value in zip(keys, values)]
            self.assertEqual(client.batch_hash_timestamp_set(
                ["value"], "_ts", records, ttl_ms=30000,
            ), (1, 1))
            self.assertEqual(metadata_requests, [("feast", "online")])
            self.assertEqual(shard_requests, {
                shard: [["hash_multi_get"], ["hash_multi_get"],
                        ["hash_multi_set_if_timestamp_older"]]
                for shard in (73, 74)
            })
