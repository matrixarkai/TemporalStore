# SPDX-License-Identifier: Apache-2.0
import asyncio
import os
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from contextlib import ExitStack
from threading import Barrier, Event
import unittest
from unittest.mock import AsyncMock, Mock, call, patch

import grpc
from temporalstore.v1.temporalstore_pb2_grpc import (
    TemporalStoreServiceServicer, add_TemporalStoreServiceServicer_to_server,
)

from temporalstore_sdk import DeleteCommand, HashRead, MetadataError, Shard, TableClient, TableTopology, commands, decode_values
from temporalstore_sdk.cache_wire import _wide_hash_write
from temporalstore_sdk.client import CommandClient


def get(key):
    return commands.Command(string_get=commands.StringGet(key=key))


class TableClientTest(unittest.TestCase):
    def test_shared_aggregate_routes_same_shard_and_falls_back_on_stale_route(self):
        first = Shard(73, "a", (), 17, "a")
        second = Shard(74, "b", (), 18, "b")
        topology = TableTopology("ns", "table", 1, 73, 2, (first, second))
        left = "a"
        request = commands.SharedFeatureAggregateRequest(shard_id=9, load_version=2, aggregator="sum")
        request.windows.key = left
        request.windows.windows.add(start_ms=1, end_ms=10, count=0)
        reply = commands.BatchExecuteResponse(status=commands.Status(ok=True))

        with TableClient(Mock(), "ns", "table") as client:
            with (
                patch.object(client, "_current_topology", return_value=topology),
                patch.object(client, "_channel_for") as channel_for,
                patch.object(client, "_invalidate_route") as invalidate,
            ):
                rpc = channel_for.return_value.shared_feature_aggregate
                rpc.return_value = reply
                self.assertIs(client.routed_shared_feature_aggregate(request), reply)
                routed = rpc.call_args.args[0]
                owner = topology.shard_for_key(left)
                self.assertEqual((routed.shard_id, routed.load_version), (owner.shard_id, owner.load_version))
                self.assertEqual(routed.windows, request.windows)
                self.assertEqual((request.shard_id, request.load_version), (9, 2))

                rpc.return_value = commands.BatchExecuteResponse(
                    status=commands.Status(code="load_version_mismatch"),
                )
                self.assertIsNone(client.routed_shared_feature_aggregate(request))
                invalidate.assert_called_once_with(topology)

    def test_indexed_aggregate_splits_across_shards_and_preserves_order(self):
        dispatch = Barrier(2, timeout=5)
        received = {}

        class Receiver(TemporalStoreServiceServicer):
            def BatchFeatureAggregate(self, request, context):
                received[request.shard_id] = request
                dispatch.wait()
                if request.aggregator == "stale" and request.shard_id == 74:
                    return commands.BatchExecuteResponse(status=commands.Status(code="load_version_mismatch"))
                if request.WhichOneof("projection") == "keys":
                    starts = [request.keys.window.start_ms] * len(request.keys.keys)
                else:
                    starts = [request.indexed.windows[window].start_ms for window in request.indexed.rows[1::2]]
                if request.packed_reply and (request.aggregator != "mixed" or request.shard_id == 73):
                    return commands.BatchExecuteResponse(
                        status=commands.Status(ok=True),
                        aggregate_values=[-start for start in starts],
                    )
                return commands.BatchExecuteResponse(status=commands.Status(ok=True), responses=[
                    commands.CommandResponse(
                        status=commands.Status(ok=True),
                        count=100 * request.shard_id + start,
                    )
                    for start in starts
                ])

        with ExitStack() as stack:
            workers = stack.enter_context(ThreadPoolExecutor(max_workers=2))
            server = grpc.server(workers)
            add_TemporalStoreServiceServicer_to_server(Receiver(), server)
            port = server.add_insecure_port("127.0.0.1:0")
            endpoint = f"127.0.0.1:{port}"
            server.start()
            stack.callback(lambda: server.stop(0).wait())
            first = Shard(73, endpoint, (), 17, endpoint)
            second = Shard(74, endpoint, (), 18, endpoint)
            topology = TableTopology("ns", "table", 1, 73, 2, (first, second))
            keys = {topology.shard_for_key(str(i)).shard_id: str(i) for i in range(64)}
            request = commands.SharedFeatureAggregateRequest(aggregator="sum")
            request.indexed.keys.extend((keys[73], keys[74]))
            request.indexed.windows.add(start_ms=4, end_ms=10)
            request.indexed.windows.add(start_ms=8, end_ms=10, count=0)
            request.indexed.rows.extend((1, 1, 0, 0, 1, 0))
            client = stack.enter_context(TableClient(Mock(), "ns", "table", parallel_reads=True))
            stack.enter_context(patch.object(client, "_current_topology", return_value=topology))
            answer = client.routed_shared_feature_aggregate(request)
            self.assertTrue(answer.status.ok)
            self.assertEqual([row.count for row in answer.responses], [7408, 7304, 7404])
            self.assertEqual(list(received[73].indexed.keys), [keys[73]])
            self.assertEqual(list(received[74].indexed.keys), [keys[74]])
            self.assertEqual(received[73].load_version, 17)
            self.assertEqual(received[74].load_version, 18)
            self.assertTrue(received[74].indexed.windows[0].HasField("count"))
            request.keys.keys.extend((keys[74], keys[73], keys[74]))
            request.keys.window.start_ms = 2
            answer = client.routed_shared_feature_aggregate(request)
            self.assertEqual([row.count for row in answer.responses], [7402, 7302, 7402])
            self.assertEqual(list(received[74].keys.keys), [keys[74], keys[74]])
            request.packed_reply = True
            answer = client.routed_shared_feature_aggregate(request)
            self.assertEqual(list(answer.aggregate_values), [-2, -2, -2])
            self.assertFalse(answer.responses)
            request.aggregator = "mixed"
            answer = client.routed_shared_feature_aggregate(request)
            self.assertFalse(answer.aggregate_values)
            self.assertEqual([row.count for row in answer.responses], [7402, 0, 7402])
            self.assertEqual(answer.responses[1].integer, -2)
            request.aggregator = "stale"
            with patch.object(client, "_invalidate_route") as invalidate:
                self.assertIsNone(client.routed_shared_feature_aggregate(request))
                invalidate.assert_called_once_with(topology)

    @unittest.skipUnless(os.environ.get("TEMPORALSTORE_NATIVE_CACHE_READER"), "native cache library is optional")
    def test_native_cache_reader_checks_hits_and_retries_incomplete_stream(self):
        attempts = []

        class DataShard(TemporalStoreServiceServicer):
            def BatchReadStringChunks(self, request, context):
                attempts.append([command.string_get.key for command in request.commands])
                yield commands.StringReadChunk(status=commands.Status(ok=True))
                if len(attempts) == 1:
                    return
                yield commands.StringReadChunk(row=commands.StringReadChunk.Row(
                    status=commands.Status(ok=True), value_present=True, value_bytes=3,
                ))
                yield commands.StringReadChunk(data=b"hit")
                yield commands.StringReadChunk(row=commands.StringReadChunk.Row(
                    status=commands.Status(ok=True),
                ))

        with ExitStack() as stack:
            executor = stack.enter_context(ThreadPoolExecutor(max_workers=1))
            server = grpc.server(executor)
            add_TemporalStoreServiceServicer_to_server(DataShard(), server)
            address = f"127.0.0.1:{server.add_insecure_port('127.0.0.1:0')}"
            server.start()
            stack.callback(lambda: server.stop(0).wait(timeout=3))
            shard = Shard(73, None, (), 0, address)
            metadata = Mock()
            metadata.table_topology.return_value = TableTopology("ns", "table", 1, 73, 1, (shard,))
            table = stack.enter_context(TableClient(metadata, "ns", "table"))
            self.assertIsNotNone(table._channel_for(shard)._native_cache_read)
            requests = [get("present"), get("missing")]
            destinations = [memoryview(bytearray(b"---")), memoryview(bytearray(b"keep"))]
            for expected_attempts in (2, 3):
                self.assertEqual(table.read_string_chunks_into(requests, destinations), [True, False])
                self.assertEqual([bytes(view) for view in destinations], [b"hit", b"keep"])
                self.assertEqual(attempts, [["present", "missing"]] * expected_attempts)

            first = memoryview(bytearray(b"---"))
            wrong = memoryview(bytearray(b"keep"))
            second = memoryview(bytearray(b"---"))
            missing = memoryview(bytearray(b"miss"))
            self.assertEqual(table.read_string_chunks_into(
                requests, [[first, wrong, second], [missing]], grouped=True,
            ), [True, False, True, False])
            self.assertEqual([bytes(view) for view in (first, wrong, second, missing)],
                             [b"hit", b"keep", b"hit", b"miss"])
            self.assertEqual(attempts, [["present", "missing"]] * 4)

    def test_string_chunk_streams_overlap_shards_and_keep_grouped_result_order(self):
        started = Barrier(2, timeout=3)
        seen = {}

        class DataShard(TemporalStoreServiceServicer):
            def BatchReadStringChunks(self, request, context):
                keys = [command.string_get.key for command in request.commands]
                seen[request.shard_id] = (request.HasField("load_version"), request.load_version, keys)
                started.wait()
                yield commands.StringReadChunk(status=commands.Status(ok=True))
                for key in keys:
                    value = key.encode()
                    yield commands.StringReadChunk(row=commands.StringReadChunk.Row(
                        status=commands.Status(ok=True), value_present=True, value_bytes=len(value),
                    ))
                    yield commands.StringReadChunk(data=value)

        with ExitStack() as stack:
            executor = stack.enter_context(ThreadPoolExecutor(max_workers=2))
            server = grpc.server(executor)
            add_TemporalStoreServiceServicer_to_server(DataShard(), server)
            address = f"127.0.0.1:{server.add_insecure_port('127.0.0.1:0')}"
            server.start()
            stack.callback(lambda: server.stop(0).wait(timeout=3))
            topology = TableTopology("ns", "table", 1, 73, 2, (
                Shard(73, None, (), 0, address), Shard(74, None, (), 10, address),
            ))
            metadata = Mock()
            metadata.table_topology.return_value = topology
            table = stack.enter_context(TableClient(metadata, "ns", "table", parallel_reads=True))
            by_owner = {73: [], 74: []}
            for i in range(32):
                key = f"key-{i:02}"
                by_owner[topology.shard_for_key(key).shard_id].append(key)
            keys = [by_owner[73][0], by_owner[74][0], by_owner[73][1]]
            requests = [get(key) for key in keys]
            slots = [memoryview(bytearray(n)) for n in (6, 5, 6, 6, 6)]
            overlapping = [[slots[0]], [slots[0]], [slots[4]]]
            self.assertIsNone(table.read_string_chunks_into(requests, overlapping, grouped=True))
            self.assertEqual(seen, {})
            groups = [slots[:2], slots[2:4], slots[4:]]
            hits = table.read_string_chunks_into(requests, groups, grouped=True)
            self.assertEqual(hits, [True, False, True, True, True])
            self.assertEqual([bytes(slot) for slot in slots], [
                keys[0].encode(), bytes(5), keys[1].encode(), keys[1].encode(), keys[2].encode(),
            ])
            self.assertEqual(seen, {
                73: (True, 0, [keys[0], keys[2]]), 74: (True, 10, [keys[1]]),
            })

    def test_shared_hash_writes_keep_ttl_and_fall_back_only_before_dispatch(self):
        self._check_shared_hash_write_transport()

    def test_raw_shared_hash_writes_keep_ttl_and_fall_back_only_before_dispatch(self):
        with patch("temporalstore_sdk.client._wide_hash_write", return_value=True):
            self._check_shared_hash_write_transport()

    def _check_shared_hash_write_transport(self):
        compact_calls = []
        timestamp_calls = []
        legacy_calls = []

        class DataShard(TemporalStoreServiceServicer):
            def BatchHashMultiSet(self, request, context):
                compact_calls.append(request)
                if request.shard_id == 74:
                    context.abort(grpc.StatusCode.UNIMPLEMENTED, "old node")
                if request.shard_id == 75:
                    context.abort(grpc.StatusCode.UNAVAILABLE, "write outcome unknown")
                if request.acknowledge_only:
                    return commands.BatchExecuteResponse(
                        status=commands.Status(ok=True), acknowledged_count=len(request.rows),
                    )
                return commands.BatchExecuteResponse(status=commands.Status(ok=True))

            def BatchHashTimestampSet(self, request, context):
                timestamp_calls.append(request)
                if request.shard_id == 74:
                    context.abort(grpc.StatusCode.UNIMPLEMENTED, "old timestamp RPC")
                return commands.BatchExecuteResponse(status=commands.Status(ok=True))

            def BatchExecuteChecked(self, request, context):
                legacy_calls.append(request)
                return commands.BatchExecuteResponse(status=commands.Status(ok=True))

        with ExitStack() as stack:
            executor = stack.enter_context(ThreadPoolExecutor(max_workers=1))
            server = grpc.server(executor)
            add_TemporalStoreServiceServicer_to_server(DataShard(), server)
            port = server.add_insecure_port("127.0.0.1:0")
            server.start()
            stack.callback(lambda: server.stop(0).wait(timeout=3))
            client = stack.enter_context(CommandClient(f"127.0.0.1:{port}"))
            entries = [commands.HashEntry(field=f"f{i}", value=b"" if i == 0 else bytes([i]))
                       for i in range(4)]
            writes = [
                commands.Command(hash_multi_set_with_ttl=commands.HashMultiSetWithTtl(
                    key=key, entries=entries, ttl_ms=5000,
                )) for key in ("b", "a")
            ]
            from temporalstore_sdk import HashWrite

            fields = tuple(entry.field for entry in entries)
            positional = [
                HashWrite(fields, commands.HashBatchSetRow(
                    key=write.hash_multi_set_with_ttl.key,
                    values=[entry.value for entry in entries],
                ), 5000) for write in writes
            ]
            self.assertTrue(client.batch_execute(73, positional, load_version=0).status.ok)
            request = compact_calls[0]
            self.assertTrue(request.HasField("load_version"))
            self.assertEqual((request.shard_id, request.load_version, request.ttl_ms), (73, 0, 5000))
            self.assertEqual(list(request.fields), [entry.field for entry in entries])
            self.assertEqual([row.key for row in request.rows], ["b", "a"])
            self.assertEqual(list(request.rows[0].values), [entry.value for entry in entries])
            self.assertFalse(request.acknowledge_only)
            ack = client.batch_execute(73, positional, load_version=0, acknowledge_only=True)
            self.assertTrue(compact_calls[-1].acknowledge_only)
            self.assertEqual(ack.acknowledged_count, len(positional))
            self.assertEqual(list(ack.responses), [])

            with self.assertRaises(grpc.RpcError) as error:
                client.batch_execute(75, positional, load_version=0)
            self.assertEqual(error.exception.code(), grpc.StatusCode.UNAVAILABLE)
            self.assertEqual(legacy_calls, [])

            for _ in range(2):
                self.assertTrue(client.batch_execute(74, positional, load_version=0).status.ok)
            self.assertEqual(len(compact_calls), 4)
            self.assertEqual(len(legacy_calls), 2)
            self.assertEqual(list(legacy_calls[0].commands), writes)

            guarded = [
                HashWrite(fields, commands.HashBatchTimestampRow(
                    key=write.hash_multi_set_with_ttl.key,
                    timestamp_seconds=-1, timestamp_nanos=50,
                    values=[entry.value for entry in entries],
                ), 0, "_ts") for write in writes
            ]
            self.assertTrue(client.batch_execute(73, guarded, load_version=0).status.ok)
            guarded_request, = timestamp_calls
            self.assertTrue(guarded_request.HasField("load_version"))
            self.assertTrue(guarded_request.HasField("ttl_ms"))
            self.assertEqual((guarded_request.load_version, guarded_request.ttl_ms), (0, 0))
            self.assertEqual(guarded_request.timestamp_field, "_ts")
            self.assertEqual(
                [(row.key, row.timestamp_seconds, row.timestamp_nanos) for row in guarded_request.rows],
                [("b", -1, 50), ("a", -1, 50)],
            )
            for _ in range(2):
                self.assertTrue(client.batch_execute(74, guarded, load_version=0).status.ok)
            self.assertEqual(len(timestamp_calls), 2)
            fallback = legacy_calls[-1].commands[0].hash_multi_set_if_timestamp_older
            self.assertTrue(fallback.HasField("ttl_ms"))
            self.assertEqual((fallback.timestamp_field, fallback.timestamp_seconds, fallback.ttl_ms),
                             ("_ts", -1, 0))

    def test_compact_deletes_preserve_order_and_only_fall_back_before_dispatch(self):
        compact_calls = []
        legacy_calls = []

        class DataShard(TemporalStoreServiceServicer):
            def BatchDelete(self, request, context):
                compact_calls.append(request)
                if request.shard_id == 74:
                    context.abort(grpc.StatusCode.UNIMPLEMENTED, "old node")
                if request.shard_id == 75:
                    context.abort(grpc.StatusCode.UNAVAILABLE, "write outcome unknown")
                if request.acknowledge_only:
                    if request.shard_id == 77:
                        return commands.BatchExecuteResponse(
                            status=commands.Status(ok=True),
                            responses=[
                                commands.CommandResponse(status=commands.Status(
                                    ok=i != 2, code="refused" if i == 2 else "",
                                )) for i in range(len(request.rows))
                            ],
                        )
                    return commands.BatchExecuteResponse(
                        status=commands.Status(ok=True),
                        acknowledged_count=len(request.rows) + int(request.shard_id == 76),
                    )
                return commands.BatchExecuteResponse(status=commands.Status(ok=True))

            def BatchExecuteChecked(self, request, context):
                legacy_calls.append(request)
                return commands.BatchExecuteResponse(status=commands.Status(ok=True))

        with ExitStack() as stack:
            executor = stack.enter_context(ThreadPoolExecutor(max_workers=1))
            server = grpc.server(executor)
            add_TemporalStoreServiceServicer_to_server(DataShard(), server)
            port = server.add_insecure_port("127.0.0.1:0")
            server.start()
            stack.callback(lambda: server.stop(0).wait(timeout=3))
            client = stack.enter_context(CommandClient(f"127.0.0.1:{port}"))
            deletes = [
                pb_command
                for i in range(8)
                for pb_command in (
                    commands.Command(hash_delete=commands.HashDelete(
                        key=f"{i}:project", field="view:feature",
                    )),
                    commands.Command(feature_delete=commands.FeatureDelete(
                        key=f"fh:project:view:{i}:",
                    )),
                )
            ]
            routed = [
                DeleteCommand(
                    command.hash_delete.key, command.hash_delete.field, command.ByteSize(),
                ) if command.HasField("hash_delete") else DeleteCommand(
                    command.feature_delete.key, None, command.ByteSize(),
                ) for command in deletes
            ]
            self.assertTrue(client.batch_execute(73, routed, load_version=0).status.ok)
            request, = compact_calls
            self.assertTrue(request.HasField("load_version"))
            self.assertEqual(request.load_version, 0)
            for row, original in zip(request.rows, deletes, strict=True):
                key = ":".join(request.parts[index] for index in row.key_parts)
                if original.HasField("hash_delete"):
                    self.assertTrue(row.HasField("hash_field"))
                    self.assertEqual(key, original.hash_delete.key)
                    self.assertEqual(request.parts[row.hash_field], original.hash_delete.field)
                else:
                    self.assertFalse(row.HasField("hash_field"))
                    self.assertEqual(key, original.feature_delete.key)
            with self.assertRaises(grpc.RpcError) as error:
                client.batch_execute(75, deletes, load_version=0)
            self.assertEqual(error.exception.code(), grpc.StatusCode.UNAVAILABLE)
            self.assertEqual(legacy_calls, [])
            for _ in range(2):
                self.assertTrue(client.batch_execute(74, routed, load_version=0).status.ok)
            self.assertEqual(len(compact_calls), 3)
            self.assertEqual([list(request.commands) for request in legacy_calls], [deletes] * 2)

            metadata = Mock()
            for shard_id in (73, 76, 77):
                metadata.table_topology.return_value = TableTopology("ns", "table", 1, shard_id, 1, (
                    Shard(shard_id, None, (), 9, f"127.0.0.1:{port}"),
                ))
                with TableClient(metadata, "ns", "table") as table:
                    if shard_id == 76:
                        with self.assertRaisesRegex(MetadataError, "invalid write acknowledgement"):
                            table.batch_write_failures(deletes)
                    else:
                        failures = table.batch_write_failures(deletes)
                        self.assertEqual([failure.status.code for failure in failures],
                                         ["refused"] if shard_id == 77 else [])

    def test_mixed_writes_request_count_ack_and_only_retry_unimplemented(self):
        attempted, fallback = [], []

        class DataShard(TemporalStoreServiceServicer):
            def BatchExecuteForWrite(self, request, context):
                attempted.append(request)
                if request.shard_id == 74:
                    context.abort(grpc.StatusCode.UNIMPLEMENTED, "old node")
                if request.shard_id == 75:
                    context.abort(grpc.StatusCode.UNAVAILABLE, "unknown write outcome")
                return commands.BatchExecuteResponse(
                    status=commands.Status(ok=True), acknowledged_count=len(request.commands),
                )

            def BatchExecuteChecked(self, request, context):
                fallback.append(request)
                return commands.BatchExecuteResponse(
                    status=commands.Status(ok=True),
                    responses=[commands.CommandResponse(status=commands.Status(ok=True))
                               for _ in request.commands],
                )

        writes = [
            commands.Command(feature_append=commands.FeatureAppend(key="history")),
            commands.Command(set_add_many=commands.SetAddMany(key="tracked", members=[b"entity"])),
        ]
        with ExitStack() as stack:
            executor = stack.enter_context(ThreadPoolExecutor(max_workers=1))
            server = grpc.server(executor)
            add_TemporalStoreServiceServicer_to_server(DataShard(), server)
            port = server.add_insecure_port("127.0.0.1:0")
            server.start()
            stack.callback(lambda: server.stop(0).wait(timeout=3))
            client = stack.enter_context(CommandClient(f"127.0.0.1:{port}"))
            ack = client.batch_execute(73, writes, load_version=0, acknowledge_only=True)
            self.assertEqual(ack.acknowledged_count, 2)
            self.assertTrue(attempted[0].HasField("load_version"))
            self.assertEqual(attempted[0].load_version, 0)
            self.assertEqual(list(attempted[0].commands), writes)
            with self.assertRaises(grpc.RpcError) as error:
                client.batch_execute(75, writes, load_version=0, acknowledge_only=True)
            self.assertEqual(error.exception.code(), grpc.StatusCode.UNAVAILABLE)
            self.assertEqual(fallback, [])
            for _ in range(2):
                response = client.batch_execute(74, writes, load_version=0, acknowledge_only=True)
                self.assertEqual(len(response.responses), 2)
            self.assertEqual([request.shard_id for request in attempted], [73, 75, 74])
            self.assertEqual([list(request.commands) for request in fallback], [writes, writes])

    def test_parallel_shared_projections_keep_shard_versions_and_fall_back_independently(self):
        both_started = Barrier(2, timeout=5)

        class DataShard(TemporalStoreServiceServicer):
            def __init__(self, supports_compact):
                self.supports_compact = supports_compact
                self.compact_requests = []
                self.legacy_requests = []

            def BatchHashMultiGetChecked(self, request, context):
                self.compact_requests.append(request)
                if len(self.compact_requests) == 1:
                    both_started.wait()
                if not self.supports_compact:
                    context.abort(grpc.StatusCode.UNIMPLEMENTED, "old node")
                return self.result(request.keys)

            def BatchExecuteChecked(self, request, context):
                self.legacy_requests.append(request)
                return self.result(command.hash_multi_get.key for command in request.commands)

            @staticmethod
            def result(keys):
                return commands.BatchExecuteResponse(
                    status=commands.Status(ok=True),
                    responses=[commands.CommandResponse(
                        status=commands.Status(ok=True), values=[key.encode()], values_present=b"\x01",
                    ) for key in keys],
                )

        with ExitStack() as stack:
            executor = stack.enter_context(ThreadPoolExecutor(max_workers=2))
            endpoints = []
            services = [DataShard(True), DataShard(False)]
            for service in services:
                server = grpc.server(executor)
                add_TemporalStoreServiceServicer_to_server(service, server)
                endpoints.append(f"127.0.0.1:{server.add_insecure_port('127.0.0.1:0')}")
                server.start()
                stack.callback(server.stop, 0)
            topology = TableTopology("ns", "table", 1, 73, 2, (
                Shard(73, None, (), 9, endpoints[0]),
                Shard(74, None, (), 10, endpoints[1]),
            ))
            metadata = Mock()
            metadata.table_topology.return_value = topology
            table = stack.enter_context(TableClient(metadata, "ns", "table", parallel_reads=True))
            routed_keys = {73: [], 74: []}
            for i in range(32):
                key = f"key-{i}"
                routed_keys[topology.shard_for_key(key).shard_id].append(key)
            keys = [key for pair in zip(routed_keys[73][:2], routed_keys[74][:2]) for key in pair]
            projection = [HashRead(key, ("value",)) for key in keys]
            self.assertEqual(len(projection), 4)
            rows = [decode_values(reply) for reply in asyncio.run(table.batch_project_async(projection))]
            self.assertEqual(rows, [[key.encode()] for key in keys])
            with patch.object(table, "batch_execute", side_effect=AssertionError("warm projections must stay async")):
                rows = [decode_values(reply) for reply in asyncio.run(table.batch_project_async(projection))]
            self.assertEqual(rows, [[key.encode()] for key in keys])

            def large_result(keys):
                reply = DataShard.result(keys)
                for item in reply.responses:
                    item.values[0] += b"x" * (600 * 1024)
                return reply

            def decode_wire(raw, count):
                parsed = commands.BatchExecuteResponse.FromString(raw)
                self.assertEqual(len(parsed.responses), count)
                return [decode_values(item) for item in parsed.responses]

            services[0].result = large_result
            with patch.object(table, "batch_execute", side_effect=AssertionError("warm projections must stay async")):
                mixed = asyncio.run(table.batch_project_wire_async(projection, decode_wire))
            self.assertEqual(
                [reply if isinstance(reply, list) else decode_values(reply) for reply in mixed],
                [[key.encode() + (b"x" * (600 * 1024) if index % 2 == 0 else b"")]
                 for index, key in enumerate(keys)],
            )

        self.assertEqual([len(service.compact_requests) for service in services], [3, 1])
        self.assertEqual([len(service.legacy_requests) for service in services], [0, 3])
        for service, shard_id, version in zip(services, (73, 74), (9, 10)):
            request = service.compact_requests[0]
            self.assertEqual((request.shard_id, request.load_version), (shard_id, version))
            self.assertEqual(list(request.keys), routed_keys[shard_id][:2])
            self.assertEqual(list(request.fields), ["value"])

    def test_routed_bitmap_projection_preserves_order_fences_and_old_node_fallback(self):
        if not hasattr(commands, "BitmapHashProjectionResponse"):
            self.skipTest("bitmap projection requires the new command schema")

        class DataShard(TemporalStoreServiceServicer):
            def __init__(self, supports_bitmap):
                self.supports_bitmap = supports_bitmap
                self.stale = False
                self.row_stale = False
                self.bitmap_requests = []
                self.legacy_requests = []

            def BatchHashMultiGetBitmap(self, request, context):
                self.bitmap_requests.append(request)
                if not self.supports_bitmap:
                    context.abort(grpc.StatusCode.UNIMPLEMENTED, "old node")
                response = commands.BitmapHashProjectionResponse(
                    status=commands.Status(ok=not self.stale, code="load_version_mismatch" if self.stale else ""),
                )
                if not self.stale:
                    for index, key in enumerate(request.keys):
                        if self.row_stale and index == 0:
                            response.rows.add(presence=b"\x00")
                            response.errors.add(index=index, status=commands.Status(code="load_version_mismatch"))
                        else:
                            response.rows.add(presence=b"\x05", values=[key.encode(), b""])
                return commands.BitmapHashProjectionWire(projection=response.SerializeToString())

            def BatchHashMultiGetChecked(self, request, context):
                self.legacy_requests.append(request)
                return commands.BatchExecuteResponse(
                    status=commands.Status(ok=True),
                    responses=[commands.CommandResponse(
                        status=commands.Status(ok=True),
                        values=[key.encode(), b"", b""], values_present=b"\x05",
                    ) for key in request.keys],
                )

        with ExitStack() as stack:
            executor = stack.enter_context(ThreadPoolExecutor(max_workers=4))
            services = [DataShard(True), DataShard(False)]
            endpoints = []
            for service in services:
                server = grpc.server(executor)
                add_TemporalStoreServiceServicer_to_server(service, server)
                endpoints.append(f"127.0.0.1:{server.add_insecure_port('127.0.0.1:0')}")
                server.start()
                stack.callback(server.stop, 0)
            topology = TableTopology("ns", "table", 1, 73, 2, (
                Shard(73, None, (), 9, endpoints[0]),
                Shard(74, None, (), 10, endpoints[1]),
            ))
            metadata = Mock()
            metadata.table_topology.return_value = topology
            table = stack.enter_context(TableClient(metadata, "ns", "table", parallel_reads=True))
            table._current_topology()
            for shard in topology.shards:
                table._channel_for(shard)
            routed = {73: [], 74: []}
            for i in range(32):
                key = f"key-{i}"
                routed[topology.shard_for_key(key).shard_id].append(key)
            keys = [key for pair in zip(routed[73][:2], routed[74][:2]) for key in pair]
            projection = [HashRead(key, ("visible", "missing", "empty")) for key in keys]
            expanded = asyncio.run(table.batch_project_wire_async(projection, lambda *_: None))
            self.assertEqual([decode_values(reply) for reply in expanded],
                             [[key.encode(), None, b""] for key in keys])
            self.assertEqual([len(service.bitmap_requests) for service in services], [0, 0])
            for _ in range(2):
                replies = asyncio.run(table.batch_project_bitmap_wire_async(projection, lambda *_: None))
                self.assertEqual(
                    [row if isinstance(row, list) else decode_values(row) for row in replies],
                    [[key.encode(), None, b""] for key in keys],
                )
            self.assertEqual([len(service.bitmap_requests) for service in services], [2, 1])
            self.assertEqual([len(service.legacy_requests) for service in services], [1, 3])
            for service, shard_id, version in zip(services, (73, 74), (9, 10)):
                for request in service.bitmap_requests:
                    self.assertEqual((request.shard_id, request.load_version), (shard_id, version))
                    self.assertEqual(list(request.keys), routed[shard_id][:2])
            services[0].row_stale = True
            replies = asyncio.run(table.batch_project_bitmap_wire_async(projection, lambda *_: None))
            self.assertEqual(replies[0].status.code, "load_version_mismatch")
            self.assertEqual(decode_values(replies[2]), [keys[2].encode(), None, b""])
            self.assertEqual(table._expires_at, 0.0)
            table._current_topology()
            services[0].stale = True
            with self.assertRaises(MetadataError) as error:
                asyncio.run(table.batch_project_bitmap_wire_async(projection, lambda *_: None))
            self.assertEqual(error.exception.code, "load_version_mismatch")
            self.assertEqual(table._expires_at, 0.0)
            self.assertEqual(len(services[0].legacy_requests), 1)

    def test_warm_async_projection_refreshes_on_raft_route_refusal(self):
        metadata = Mock()
        metadata.table_topology.return_value = TableTopology("ns", "table", 1, 73, 1, (
            Shard(73, None, (), 9, "primary", uses_raft_route=True),
        ))
        with TableClient(metadata, "ns", "table") as table:
            table._current_topology()
            channel = Mock(batch_project_async=AsyncMock(return_value=commands.BatchExecuteResponse(
                status=commands.Status(code="raft_not_leader"),
            )))
            table._channels["primary"] = channel
            request = [HashRead("entity", ("value",))]
            expected = [commands.CommandResponse(status=commands.Status(ok=True), values=[b"current"])]
            with patch.object(table, "batch_execute", return_value=expected) as refresh:
                self.assertEqual(asyncio.run(table.batch_project_async(request)), expected)
            channel.batch_project_async.assert_awaited_once()
            self.assertEqual(channel.batch_project_async.await_args.kwargs["load_version"], 9)
            refresh.assert_called_once()
            self.assertEqual(table._expires_at, 0.0)

            class WireChannel:
                batch_project_wire_async = AsyncMock(return_value=commands.BatchExecuteResponse(
                    status=commands.Status(code="raft_not_leader"),
                ).SerializeToString())
                close = Mock()

            table._current_topology()
            wire = WireChannel()
            table._channels["primary"] = wire
            with patch.object(table, "batch_execute", return_value=expected) as refresh:
                self.assertEqual(asyncio.run(table.batch_project_wire_async(request, lambda *_: None)), expected)
            wire.batch_project_wire_async.assert_awaited_once()
            self.assertEqual(wire.batch_project_wire_async.await_args.kwargs["load_version"], 9)
            refresh.assert_called_once()
            self.assertEqual(table._expires_at, 0.0)

    def test_checked_shared_projection_and_unimplemented_fallback(self):
        compact_calls = []
        normal_calls = []
        unchecked_calls = []
        unchecked_legacy_calls = []

        class DataShard(TemporalStoreServiceServicer):
            def BatchHashMultiGetChecked(self, request, context):
                compact_calls.append(request)
                if request.shard_id == 74:
                    context.abort(grpc.StatusCode.UNIMPLEMENTED, "old node")
                if request.shard_id == 75:
                    context.abort(grpc.StatusCode.UNAVAILABLE, "temporary transport failure")
                if request.shard_id == 76:
                    return commands.BatchExecuteResponse(responses=[
                        commands.CommandResponse(values=[b"x" * (600 * 1024), b""], values_present=b"\x01")
                        for _ in request.keys
                    ])
                return commands.BatchExecuteResponse(responses=[
                    commands.CommandResponse(values=[key.encode(), b""], values_present=b"\x01")
                    for key in request.keys
                ])

            def BatchExecuteChecked(self, request, context):
                normal_calls.append(request)
                return commands.BatchExecuteResponse(responses=[
                    commands.CommandResponse(values=[command.hash_multi_get.key.encode(), b""],
                                             values_present=b"\x01")
                    for command in request.commands
                ])

            def BatchHashMultiGet(self, request, context):
                unchecked_calls.append(request)
                if request.shard_id == 74:
                    context.abort(grpc.StatusCode.UNIMPLEMENTED, "old node")
                return commands.BatchExecuteResponse(responses=[
                    commands.CommandResponse(values=[key.encode(), b""], values_present=b"\x01")
                    for key in request.keys
                ])

            def BatchExecute(self, request, context):
                unchecked_legacy_calls.append(request)
                return commands.BatchExecuteResponse(responses=[
                    commands.CommandResponse(values=[command.hash_multi_get.key.encode(), b""],
                                             values_present=b"\x01")
                    for command in request.commands
                ])

        with ExitStack() as stack:
            executor = stack.enter_context(ThreadPoolExecutor(max_workers=1))
            server = grpc.server(executor)
            add_TemporalStoreServiceServicer_to_server(DataShard(), server)
            port = server.add_insecure_port("127.0.0.1:0")
            server.start()
            stack.callback(lambda: server.stop(0).wait(timeout=3))
            client = stack.enter_context(CommandClient(f"127.0.0.1:{port}"))
            fields = ["present", "missing"]
            projection = [
                commands.Command(hash_multi_get=commands.HashMultiGet(key=key, fields=fields))
                for key in ("b", "a")
            ]
            result = client.batch_execute(73, projection, load_version=9)
            self.assertEqual([list(row.values) for row in result.responses], [[b"b", b""], [b"a", b""]])
            self.assertEqual((compact_calls[0].shard_id, compact_calls[0].load_version), (73, 9))
            self.assertEqual(list(compact_calls[0].keys), ["b", "a"])
            self.assertEqual(list(compact_calls[0].fields), fields)
            with self.assertRaises(grpc.RpcError) as error:
                client.batch_execute(75, projection, load_version=10)
            self.assertEqual(error.exception.code(), grpc.StatusCode.UNAVAILABLE)
            self.assertEqual(normal_calls, [])
            for _ in range(2):
                self.assertEqual(client.batch_execute(74, projection, load_version=10), result)
            self.assertEqual(len(compact_calls), 3)
            self.assertEqual(len(normal_calls), 2)
            self.assertEqual(list(normal_calls[0].commands), projection)
            self.assertEqual(client.batch_execute(73, projection), result)
            self.assertEqual(list(unchecked_calls[0].keys), ["b", "a"])
            self.assertEqual(list(unchecked_calls[0].fields), fields)
            self.assertEqual(len(compact_calls), 3)
            self.assertEqual(len(normal_calls), 2)
            for _ in range(2):
                self.assertEqual(client.batch_execute(74, projection), result)
            self.assertEqual(len(unchecked_calls), 2)
            self.assertEqual(len(unchecked_legacy_calls), 2)

            compact_calls.clear()
            normal_calls.clear()
            async_client = stack.enter_context(CommandClient(f"127.0.0.1:{port}"))

            async def read():
                self.assertEqual(await async_client.batch_project_async(73, projection, load_version=9), result)
                with self.assertRaises(grpc.RpcError) as error:
                    await async_client.batch_project_async(75, projection, load_version=10)
                self.assertEqual(error.exception.code(), grpc.StatusCode.UNAVAILABLE)
                self.assertEqual(normal_calls, [])
                for _ in range(2):
                    self.assertEqual(await async_client.batch_project_async(74, projection, load_version=10), result)
                with self.assertRaisesRegex(ValueError, "requires read commands"):
                    await async_client.batch_project_async(74, [commands.Command(string_set=commands.StringSet(key="k"))])

            asyncio.run(read())
            self.assertEqual([(request.shard_id, request.load_version) for request in compact_calls],
                             [(73, 9), (75, 10), (74, 10)])
            self.assertEqual([list(request.commands) for request in normal_calls], [projection, projection])
            wire_client = stack.enter_context(CommandClient(f"127.0.0.1:{port}"))

            async def read_wire():
                raw = await wire_client.batch_project_wire_async(76, projection, load_version=9)
                self.assertIsInstance(raw, bytes)
                self.assertEqual(len(commands.BatchExecuteResponse.FromString(raw).responses), 2)
                self.assertEqual(await wire_client.batch_project_wire_async(73, projection, load_version=9), result)
                self.assertEqual(await wire_client.batch_project_wire_async(74, projection, load_version=10), result)

            asyncio.run(read_wire())

    def test_single_shard_insert_keeps_batch_error_for_opted_in_caller(self):
        received = []
        command = commands.Command(string_set_conditional=commands.StringSetConditional(
            key="chunk", value=b"\x00\xff",
            condition=commands.STRING_SET_CONDITION_IF_NOT_EXISTS,
        ))

        class Datashard(TemporalStoreServiceServicer):
            def BatchExecuteChecked(self, request, context):
                received.append((request.shard_id, request.load_version, list(request.commands)))
                return commands.BatchExecuteResponse(
                    status=commands.Status(code="raft_error", message="leader changed"),
                )

        with ExitStack() as stack:
            worker = stack.enter_context(ThreadPoolExecutor(max_workers=1))
            server = grpc.server(worker)
            add_TemporalStoreServiceServicer_to_server(Datashard(), server)
            port = server.add_insecure_port("127.0.0.1:0")
            server.start()
            stack.callback(lambda: server.stop(0).wait(timeout=3))
            metadata = Mock()
            metadata.table_topology.return_value = TableTopology("kvcache", "model", 1, 73, 1, (
                Shard(73, None, (), 7, f"127.0.0.1:{port}"),
            ))
            opted_in = stack.enter_context(TableClient(
                metadata, "kvcache", "model", timeout_seconds=3, preserve_insert_outcomes=True,
            ))
            [(index, response)] = opted_in.iter_batch_responses([command])
            self.assertEqual((index, response.status.code), (0, "raft_error"))
            self.assertEqual(received, [(73, 7, [command])])
            default = stack.enter_context(TableClient(metadata, "kvcache", "model", timeout_seconds=3))
            with self.assertRaises(MetadataError) as error:
                default.batch_execute([command])
            self.assertEqual(error.exception.code, "raft_error")
            self.assertEqual(received, [(73, 7, [command]), (73, 7, [command])])

    def test_server_deadline_keeps_the_insert_outcome_without_retrying(self):
        class Cancelled(grpc.RpcError):
            def __init__(self, detail):
                self.detail = detail

            def code(self):
                return grpc.StatusCode.CANCELLED

            def details(self):
                return self.detail

        metadata = Mock()
        command = commands.Command(string_set_conditional=commands.StringSetConditional(
            key="chunk", value=b"payload", condition=commands.STRING_SET_CONDITION_IF_NOT_EXISTS,
        ))
        for uses_raft, expected in (
            (True, "write_outcome_unknown"), (False, "write_durability_unconfirmed"),
        ):
            metadata.table_topology.return_value = TableTopology("kvcache", "model", 1, 73, 1, (
                Shard(73, None, (), 7, "primary-a", uses_raft_route=uses_raft),
            ))
            for detail, recoverable in (
                ("Timeout expired", True), ("Timeout%20expired", True), ("caller cancelled", False),
            ):
                with self.subTest(detail=detail, uses_raft=uses_raft), patch(
                    "temporalstore_sdk.table.CommandClient",
                ) as channel:
                    channel.return_value.batch_execute.side_effect = Cancelled(detail)
                    with TableClient(metadata, "kvcache", "model", preserve_insert_outcomes=True) as table:
                        if recoverable:
                            [reply] = table.batch_execute([command])
                            self.assertEqual(reply.status.code, expected)
                        else:
                            with self.assertRaises(Cancelled):
                                table.batch_execute([command])
                    channel.return_value.batch_execute.assert_called_once()

    def test_lost_insert_reply_preserves_the_other_shards_acknowledgment(self):
        calls = []

        class Datashard(TemporalStoreServiceServicer):
            def BatchExecuteChecked(self, request, context):
                payload = request.commands[0].string_set_conditional.value
                calls.append((request.shard_id, request.load_version, payload))
                if request.shard_id == 74:
                    context.abort(grpc.StatusCode.UNAVAILABLE, "insert reply lost")
                return commands.BatchExecuteResponse(
                    status=commands.Status(ok=True),
                    responses=[commands.CommandResponse(status=commands.Status(ok=True), count=1)],
                )

        first, second = [
            commands.Command(string_set_conditional=commands.StringSetConditional(
                key=key, value=value, condition=commands.STRING_SET_CONDITION_IF_NOT_EXISTS,
            ))
            for key, value in (("alpha", b"added"), ("123456789", b"uncertain"))
        ]

        with ExitStack() as stack:
            worker = stack.enter_context(ThreadPoolExecutor(max_workers=1))
            server = grpc.server(worker)
            add_TemporalStoreServiceServicer_to_server(Datashard(), server)
            addr = f"127.0.0.1:{server.add_insecure_port('127.0.0.1:0')}"
            server.start()
            stack.callback(lambda: server.stop(0).wait(timeout=3))
            metadata = Mock()
            for uses_raft, outcome in (
                (True, "write_outcome_unknown"), (False, "write_durability_unconfirmed"),
            ):
                with self.subTest(uses_raft=uses_raft), TableClient(
                    metadata, "kvcache", "model", preserve_insert_outcomes=True,
                ) as table:
                    metadata.table_topology.return_value = TableTopology("kvcache", "model", 1, 73, 2, (
                        Shard(73, None, (), 7, addr),
                        Shard(74, None, (), 8, addr, uses_raft_route=uses_raft),
                    ))
                    calls.clear()
                    inserted, uncertain = table.batch_execute([first, second], timeout_seconds=2)
                    self.assertTrue(inserted.status.ok)
                    self.assertEqual(inserted.count, 1)
                    self.assertEqual(uncertain.status.code, outcome)
                    self.assertEqual(calls, [(73, 7, b"added"), (74, 8, b"uncertain")])

    def test_batches_by_advertised_primary_and_restores_request_order(self):
        metadata = Mock()
        metadata.table_topology.return_value = TableTopology(
            "kvcache", "model", 1, 73, 2,
            (Shard(73, None, (), 0, "primary-a"), Shard(74, None, (), 0, "primary-b")),
        )
        channels = {}

        def channel(target, **_):
            client = channels.setdefault(target, Mock())
            client.batch_execute.side_effect = lambda shard, batch, **_: commands.BatchExecuteResponse(
                responses=[commands.CommandResponse(
                    value=f"{shard}/{request.string_get.key}".encode(),
                ) for request in batch],
            )
            return client

        keys = ["alpha", "", "123456789", "é"]
        with patch("temporalstore_sdk.table.CommandClient", side_effect=channel) as create:
            with TableClient(metadata, "kvcache", "model") as table:
                expected = [b"73/alpha", b"73/", b"74/123456789", "74/é".encode()]
                self.assertEqual([result.value for result in table.batch_execute(map(get, keys))],
                                 expected)
                table.batch_execute(map(get, keys))
                self.assertEqual(create.call_count, 2)
                metadata.table_topology.assert_called_once_with("kvcache", "model")
        for client in channels.values():
            client.close.assert_called_once_with()

    def test_table_identity_is_stable_across_routes_and_changes_on_recreate(self):
        metadata = Mock()
        shard = Shard(73, None, (), 7, "primary")
        metadata.table_topology.side_effect = [
            TableTopology("kvcache", "model", version, 73, 1, (shard,), table_id=table_id)
            for version, table_id in ((10, 12), (11, 12), (12, 13), (13, None))
        ]
        with patch("temporalstore_sdk.table.monotonic") as clock:
            with TableClient(metadata, "kvcache", "model", topology_ttl_seconds=1) as table:
                for now, identity in [(0, (12, None)), (2, (12, None)),
                                      (4, (13, None)), (6, (None, 13))]:
                    clock.return_value = now
                    self.assertEqual(table.table_identity(), identity)

    def test_table_location_is_preserved_across_topology_refresh(self):
        metadata = Mock()
        topology = TableTopology("ns", "table", 7, 73, 1, (Shard(73, "a", (), 1, "a"),))
        metadata.table_topology.return_value = topology
        with patch("temporalstore_sdk.table.monotonic", return_value=0) as clock:
            with TableClient(metadata, "ns", "table", location="region/west", topology_ttl_seconds=1) as table:
                table.table_identity()
                clock.return_value = 2
                table.table_identity()
        self.assertEqual(metadata.table_topology.call_args_list, [
            call("ns", "table", location="region/west"),
            call("ns", "table", location="region/west", previous=topology),
        ])

    def test_expiry_validates_version_but_route_failure_forces_full_refresh(self):
        metadata = Mock()
        topology = TableTopology("kvcache", "model", 10, 73, 1, (Shard(73, "a", (), 7, "a"),))
        metadata.table_topology.return_value = topology
        with patch("temporalstore_sdk.table.monotonic", return_value=1) as clock:
            with TableClient(metadata, "kvcache", "model", topology_ttl_seconds=1) as table:
                self.assertIs(table._current_topology(), topology)
                clock.return_value = 3

                def discover(*args, **options):
                    if "previous" in options:
                        table._invalidate_route(topology)
                    return topology

                metadata.table_topology.side_effect = discover
                self.assertIs(table._current_topology(), topology)
                self.assertEqual(
                    [call.kwargs for call in metadata.table_topology.call_args_list],
                    [{}, {"previous": topology}, {}],
                )

    def test_checked_batches_use_the_topology_load_version(self):
        metadata = Mock()
        metadata.table_topology.return_value = TableTopology(
            "kvcache", "model", 1, 73, 2,
            (Shard(73, None, (), 0, "primary-a"), Shard(74, None, (), 19, "primary-b")),
        )
        with patch("temporalstore_sdk.table.CommandClient") as channel:
            channel.return_value.batch_execute.return_value = commands.BatchExecuteResponse(
                responses=[commands.CommandResponse()],
            )
            with TableClient(metadata, "kvcache", "model") as table:
                table.batch_execute([get("123456789")])
                channel.assert_called_once_with("primary-b", timeout_seconds=10.0)
                self.assertEqual(channel.return_value.batch_execute.call_args.args[0], 74)
                self.assertEqual(channel.return_value.batch_execute.call_args.kwargs,
                                 {"load_version": 19})

    def test_per_call_deadline_reuses_the_same_channel(self):
        metadata = Mock()
        metadata.table_topology.return_value = TableTopology(
            "kvcache", "model", 1, 73, 1, (Shard(73, None, (), 7, "primary"),),
        )
        with patch("temporalstore_sdk.table.CommandClient") as channel, patch(
            "temporalstore_sdk.table.monotonic", return_value=10,
        ):
            channel.return_value.batch_execute.return_value = commands.BatchExecuteResponse(
                responses=[commands.CommandResponse()],
            )
            with TableClient(metadata, "kvcache", "model", timeout_seconds=5) as table:
                table.batch_execute([get("key")], timeout_seconds=1)
                table.batch_execute([get("key")])
            channel.assert_called_once_with("primary", timeout_seconds=5)
            self.assertEqual(
                [call.kwargs for call in channel.return_value.batch_execute.call_args_list],
                [{"load_version": 7, "timeout_seconds": 1}, {"load_version": 7}],
            )
            metadata.table_topology.assert_called_once_with("kvcache", "model", timeout_seconds=1)

    def test_timed_read_uses_one_budget_across_discovery_and_sequential_shards(self):
        metadata = Mock()
        topology = TableTopology("kvcache", "model", 1, 73, 2, (
            Shard(73, None, (), 7, "first"), Shard(74, None, (), 8, "second"),
        ))
        elapsed = 0.0

        def discover(*_, timeout_seconds):
            nonlocal elapsed
            self.assertEqual(timeout_seconds, 1)
            elapsed += 0.25
            return topology

        def read(*_, **kwargs):
            nonlocal elapsed
            elapsed += 0.25
            return commands.BatchExecuteResponse(responses=[commands.CommandResponse(count=1)])

        metadata.table_topology.side_effect = discover
        with patch("temporalstore_sdk.table.monotonic", side_effect=lambda: elapsed), patch(
            "temporalstore_sdk.table.CommandClient",
        ) as channel, TableClient(metadata, "kvcache", "model") as table:
            channel.return_value.batch_execute.side_effect = read
            results = table.batch_execute([get("alpha"), get("123456789")], timeout_seconds=1)
        self.assertEqual([item.count for item in results], [1, 1])
        self.assertEqual(
            [call.kwargs["timeout_seconds"] for call in channel.return_value.batch_execute.call_args_list],
            [0.75, 0.5],
        )

    def test_timed_cache_insert_window_includes_discovery_and_all_shards(self):
        metadata = Mock()
        topology = TableTopology("kvcache", "model", 1, 73, 2, (
            Shard(73, None, (), 7, "first"), Shard(74, None, (), 8, "second"),
        ))
        first, second = Mock(), Mock()
        inserts = [commands.Command(string_set_conditional=commands.StringSetConditional(
            key=key, value=b"payload", condition=commands.STRING_SET_CONDITION_IF_NOT_EXISTS,
        )) for key in ("alpha", "123456789")]
        elapsed = 0.0

        def discover(*_, **kwargs):
            nonlocal elapsed
            elapsed += 0.25
            return topology

        def insert(*_, **kwargs):
            nonlocal elapsed
            elapsed = 1.0
            return commands.BatchExecuteResponse(
                responses=[commands.CommandResponse(status=commands.Status(ok=True), count=1)],
            )

        metadata.table_topology.side_effect = discover
        first.batch_execute.side_effect = insert
        second.batch_execute.side_effect = insert
        with patch("temporalstore_sdk.table.monotonic", side_effect=lambda: elapsed), patch(
            "temporalstore_sdk.table.CommandClient", side_effect=[first, second],
        ), TableClient(metadata, "kvcache", "model", preserve_insert_outcomes=True) as table:
            accepted, expired = table.batch_execute(inserts, timeout_seconds=1)

        metadata.table_topology.assert_called_once_with("kvcache", "model", timeout_seconds=1)
        self.assertEqual(first.batch_execute.call_args.kwargs["timeout_seconds"], 0.75)
        self.assertEqual(accepted.count, 1)
        self.assertEqual(expired.status.code, "deadline_exceeded")
        second.batch_execute.assert_not_called()

    def test_uncertain_insert_can_finish_while_metadata_refresh_is_in_flight(self):
        metadata = Mock()
        topology = TableTopology("kvcache", "model", 1, 73, 1, (
            Shard(73, None, (), 7, "first", uses_raft_route=True),
        ))
        successor = TableTopology("kvcache", "model", 2, 73, 1, (
            Shard(73, None, (), 8, "second", uses_raft_route=True),
        ))
        started, reply = Event(), Event()
        refreshing, finish_refresh = Event(), Event()

        class Deadline(grpc.RpcError):
            def code(self):
                return grpc.StatusCode.DEADLINE_EXCEEDED

            def details(self):
                return "insert deadline expired"

        def discover(*_, **kwargs):
            if metadata.table_topology.call_count == 1:
                return topology
            refreshing.set()
            if not finish_refresh.wait(4):
                raise AssertionError("test did not release topology refresh")
            return successor

        def write(*_, **kwargs):
            started.set()
            if not reply.wait(4):
                raise AssertionError("test did not release insert response")
            raise Deadline()

        command = commands.Command(string_set_conditional=commands.StringSetConditional(
            key="alpha", value=b"value", condition=commands.STRING_SET_CONDITION_IF_NOT_EXISTS,
        ))
        metadata.table_topology.side_effect = discover
        with ThreadPoolExecutor(max_workers=2) as workers, patch(
            "temporalstore_sdk.table.CommandClient",
        ) as client, TableClient(metadata, "kvcache", "model",
                                preserve_insert_outcomes=True) as table:
            self.assertIs(table._current_topology(), topology)
            client.return_value.batch_execute.side_effect = write
            pending = workers.submit(table.batch_execute, [command], timeout_seconds=2)
            try:
                self.assertTrue(started.wait(2))
                table._invalidate_route(topology)
                refresh = workers.submit(table._current_topology)
                self.assertTrue(refreshing.wait(2))
                reply.set()
                try:
                    [result] = pending.result(timeout=0.5)
                except TimeoutError as error:
                    self.fail(f"insert completion waited for the metadata refresh: {error}")
                self.assertEqual(result.status.code, "write_outcome_unknown")
            finally:
                reply.set()
                finish_refresh.set()
            self.assertIs(refresh.result(timeout=2), successor)
            self.assertIs(table._current_topology(), successor)
            self.assertEqual(metadata.table_topology.call_count, 2)

    def test_timed_partial_read_preserves_a_reply_when_another_shard_cannot_start(self):
        metadata = Mock()
        metadata.table_topology.return_value = TableTopology("kvcache", "model", 1, 73, 2, (
            Shard(73, None, (), 7, "first"), Shard(74, None, (), 8, "second"),
        ))
        first, second = Mock(), Mock()
        with patch("temporalstore_sdk.table.monotonic", return_value=0.0) as clock, patch(
            "temporalstore_sdk.table.CommandClient", side_effect=[first, second],
        ), TableClient(metadata, "kvcache", "model") as table:
            def read(*_, **kwargs):
                clock.return_value = 1
                return commands.BatchExecuteResponse(
                    responses=[commands.CommandResponse(status=commands.Status(ok=True), count=1)],
                )

            first.batch_execute.side_effect = read
            hit, expired = table.batch_execute(
                [get("alpha"), get("123456789")], timeout_seconds=1,
                allow_partial_reads=True,
            )
            self.assertEqual(hit.count, 1)
            self.assertEqual(expired.status.code, "read_unavailable")
            second.batch_execute.assert_not_called()

    def test_discovery_that_spends_the_read_deadline_does_not_dispatch(self):
        metadata = Mock()
        with patch("temporalstore_sdk.table.monotonic", return_value=0.0) as clock, patch(
            "temporalstore_sdk.table.CommandClient",
        ) as channel, TableClient(metadata, "kvcache", "model") as table:
            def discover(*_, timeout_seconds):
                clock.return_value = timeout_seconds
                return TableTopology(
                    "kvcache", "model", 1, 73, 1, (Shard(73, None, (), 7, "primary"),),
                )

            metadata.table_topology.side_effect = discover
            with self.assertRaises(MetadataError) as timed_out:
                table.batch_execute([get("key")], timeout_seconds=0.5)
            self.assertEqual(timed_out.exception.code, "deadline_exceeded")
            channel.assert_not_called()

    def test_timed_read_expires_waiting_for_another_route_refresh(self):
        metadata = Mock()
        refresh_started = Event()
        finish_refresh = Event()
        topology = TableTopology(
            "kvcache", "model", 1, 73, 1, (Shard(73, None, (), 7, "primary"),),
        )

        def discover(*_, **__):
            refresh_started.set()
            self.assertTrue(finish_refresh.wait(3), "route refresh was not released")
            return topology

        metadata.table_topology.side_effect = discover
        with TableClient(metadata, "kvcache", "model") as table, ThreadPoolExecutor(max_workers=1) as pool, patch(
            "temporalstore_sdk.table.CommandClient",
        ) as channel:
            refresh = pool.submit(table.table_identity)
            try:
                self.assertTrue(refresh_started.wait(2), "route refresh did not start")
                with self.assertRaises(MetadataError) as timed_out:
                    table.batch_execute([get("key")], timeout_seconds=0.025)
                self.assertEqual(timed_out.exception.code, "deadline_exceeded")
                self.assertIn("routing wait", str(timed_out.exception))
                metadata.table_topology.assert_called_once()
                channel.assert_not_called()
            finally:
                finish_refresh.set()
            self.assertEqual(refresh.result(timeout=2), table.table_identity())

    def test_stale_fence_expires_route_without_retrying_the_failed_write(self):
        metadata = Mock()
        metadata.table_topology.side_effect = [
            TableTopology("kvcache", "model", 1, 73, 1, (Shard(73, None, (), 7, "primary-a"),)),
            TableTopology("kvcache", "model", 2, 73, 1, (Shard(73, None, (), 8, "primary-a"),)),
        ]
        with patch("temporalstore_sdk.table.CommandClient") as channel:
            channel.return_value.batch_execute.side_effect = [
                commands.BatchExecuteResponse(
                    status=commands.Status(code="load_version_mismatch"),
                ),
                commands.BatchExecuteResponse(
                    responses=[commands.CommandResponse(count=1)],
                ),
            ]
            with TableClient(metadata, "kvcache", "model") as table:
                with self.assertRaises(MetadataError) as stale:
                    table.batch_execute([get("a")])
                self.assertEqual(stale.exception.code, "load_version_mismatch")
                self.assertEqual(channel.return_value.batch_execute.call_count, 1)
                self.assertEqual(table.batch_execute([get("a")])[0].count, 1)
                self.assertEqual(metadata.table_topology.call_count, 2)
                calls = channel.return_value.batch_execute.call_args_list
                self.assertEqual([call.kwargs["load_version"] for call in calls], [7, 8])

    def test_transport_unavailable_refreshes_next_request_without_resending_writes(self):
        class Unavailable(grpc.RpcError):
            def code(self):
                return grpc.StatusCode.UNAVAILABLE

        for rpc in ("execute", "batch_execute"):
            with self.subTest(rpc=rpc):
                metadata = Mock()
                metadata.table_topology.side_effect = [
                    TableTopology("kvcache", "model", 1, 73, 1,
                                  (Shard(73, None, (), 7, "primary-a"),)),
                    TableTopology("kvcache", "model", 2, 73, 1,
                                  (Shard(73, None, (), 8, "primary-b"),)),
                ]
                first, second = Mock(), Mock()
                getattr(first, rpc).side_effect = Unavailable
                getattr(second, rpc).return_value = (
                    commands.ExecuteResponse(status=commands.Status(ok=True))
                    if rpc == "execute" else commands.BatchExecuteResponse(
                        responses=[commands.CommandResponse(count=1)],
                    )
                )
                write = commands.Command(string_set=commands.StringSet(key="a", value=b"value"))
                request = write if rpc == "execute" else [write]
                with patch("temporalstore_sdk.table.CommandClient", side_effect=[first, second]):
                    with TableClient(metadata, "kvcache", "model") as table:
                        call = getattr(table, rpc)
                        with self.assertRaises(Unavailable):
                            call(request)
                        getattr(first, rpc).assert_called_once()
                        getattr(second, rpc).assert_not_called()
                        self.assertEqual(metadata.table_topology.call_count, 1)
                        call(request)
                        self.assertEqual(metadata.table_topology.call_count, 2)
                        self.assertEqual(getattr(second, rpc).call_args.kwargs["load_version"], 8)

    def test_uncertain_conditional_insert_refreshes_route_for_the_next_insert(self):
        class Unavailable(grpc.RpcError):
            def code(self):
                return grpc.StatusCode.UNAVAILABLE

            def details(self):
                return "previous leader is unreachable"

        metadata = Mock()
        metadata.table_topology.side_effect = [
            TableTopology("kvcache", "model", version, 73, 1, (
                Shard(73, None, (), version, address, uses_raft_route=True),
            ))
            for version, address in ((7, "primary-a"), (8, "primary-b"))
        ]
        stale, current = Mock(), Mock()
        stale.batch_execute.side_effect = Unavailable
        current.batch_execute.return_value = commands.BatchExecuteResponse(
            responses=[commands.CommandResponse(status=commands.Status(ok=True), count=1)],
        )
        first, second = (
            commands.Command(string_set_conditional=commands.StringSetConditional(
                key=key, value=key.encode(), condition=commands.STRING_SET_CONDITION_IF_NOT_EXISTS,
            ))
            for key in ("first", "second")
        )
        with patch("temporalstore_sdk.table.CommandClient", side_effect=[stale, current]):
            with TableClient(metadata, "kvcache", "model", preserve_insert_outcomes=True) as table:
                [reply] = table.batch_execute([first])
                self.assertEqual(reply.status.code, "write_outcome_unknown")
                stale.batch_execute.assert_called_once()
                current.batch_execute.assert_not_called()
                self.assertEqual(metadata.table_topology.call_count, 1)
                [reply] = table.batch_execute([second])
                self.assertEqual(reply.count, 1)
                self.assertEqual(metadata.table_topology.call_count, 2)
                current.batch_execute.assert_called_once()
                call = current.batch_execute.call_args
                self.assertEqual(list(call.args[1]), [second])
                self.assertEqual(call.kwargs["load_version"], 8)

    def test_unary_read_refreshes_a_stale_route_within_the_original_deadline(self):
        class Unavailable(grpc.RpcError):
            def code(self):
                return grpc.StatusCode.UNAVAILABLE

        for failure in (Unavailable(), commands.ExecuteResponse(
            status=commands.Status(code="raft_not_leader"),
        )):
            with self.subTest(failure=failure):
                clock = [100.0]
                metadata = Mock()
                metadata.table_topology.side_effect = [
                    TableTopology("kvcache", "model", 1, 73, 1,
                                  (Shard(73, None, (), 7, "primary-a"),)),
                    TableTopology("kvcache", "model", 2, 73, 1,
                                  (Shard(73, None, (), 8, "primary-b"),)),
                ]
                first, second = Mock(), Mock()

                def stale(*args, **kwargs):
                    clock[0] += 0.6
                    if isinstance(failure, grpc.RpcError):
                        raise failure
                    return failure

                first.execute.side_effect = stale
                second.execute.return_value = commands.ExecuteResponse(status=commands.Status(ok=True))
                with patch("temporalstore_sdk.table.monotonic", side_effect=lambda: clock[0]), \
                     patch("temporalstore_sdk.table.CommandClient", side_effect=[first, second]):
                    with TableClient(metadata, "kvcache", "model", timeout_seconds=1) as table:
                        self.assertTrue(table.execute(get("key")).status.ok)

                self.assertEqual(metadata.table_topology.call_count, 2)
                first.execute.assert_called_once()
                second.execute.assert_called_once()
                self.assertEqual(first.execute.call_args.kwargs["load_version"], 7)
                self.assertEqual(second.execute.call_args.kwargs["load_version"], 8)
                self.assertAlmostEqual(first.execute.call_args.kwargs["timeout_seconds"], 1.0)
                self.assertAlmostEqual(second.execute.call_args.kwargs["timeout_seconds"], 0.4)

    def test_unary_read_recovers_exact_bytes_from_the_refreshed_grpc_endpoint(self):
        payload = bytes(range(256)) * 256
        calls = []

        class Datashard(TemporalStoreServiceServicer):
            def __init__(self, role):
                self.role = role

            def ExecuteChecked(self, request, context):
                calls.append((self.role, request.shard_id, request.load_version, request.command.string_get.key))
                if self.role == "old":
                    context.abort(grpc.StatusCode.UNAVAILABLE, "primary changed")
                return commands.ExecuteResponse(
                    status=commands.Status(ok=True), response=commands.CommandResponse(value=payload),
                )

        with ExitStack() as stack:
            pool = stack.enter_context(ThreadPoolExecutor(max_workers=2))
            topologies = []
            for role, version in (("old", 7), ("new", 8)):
                server = grpc.server(pool)
                add_TemporalStoreServiceServicer_to_server(Datashard(role), server)
                port = server.add_insecure_port("127.0.0.1:0")
                server.start()
                stack.callback(lambda server=server: server.stop(0).wait(timeout=3))
                topologies.append(TableTopology("kvcache", "model", version, 73, 1, (
                    Shard(73, None, (), version, f"127.0.0.1:{port}"),
                )))

            metadata = Mock()
            metadata.table_topology.side_effect = topologies
            with TableClient(metadata, "kvcache", "model", timeout_seconds=2) as table:
                reply = table.execute(get("chunk"))

        self.assertTrue(reply.status.ok)
        self.assertEqual(reply.response.value, payload)
        self.assertEqual(calls, [("old", 73, 7, "chunk"), ("new", 73, 8, "chunk")])
        self.assertEqual(metadata.table_topology.call_count, 2)

    def test_read_survives_stale_and_missing_leader_routes(self):
        class Unavailable(grpc.RpcError):
            def code(self):
                return grpc.StatusCode.UNAVAILABLE

        metadata = Mock()
        stale = TableTopology("kvcache", "model", 1, 73, 1, (
            Shard(73, "old-http", (), 8, "old-grpc", uses_raft_route=True),
        ))
        metadata.table_topology.side_effect = [
            stale, stale,
            TableTopology("kvcache", "model", 2, 73, 1,
                          (Shard(73, None, (), 7, uses_raft_route=True),)),
            TableTopology("kvcache", "model", 3, 73, 1,
                          (Shard(73, "leader-http", (), 7, "leader-grpc", uses_raft_route=True),)),
        ]
        stopped, elected = Mock(), Mock()
        stopped.execute.side_effect = Unavailable
        elected.execute.return_value = commands.ExecuteResponse(status=commands.Status(ok=True))
        with patch("temporalstore_sdk.table.sleep") as pause, patch(
            "temporalstore_sdk.table.CommandClient", side_effect=[stopped, elected],
        ):
            with TableClient(metadata, "kvcache", "model", topology_ttl_seconds=5) as table:
                self.assertTrue(table.execute(get("cached-key")).status.ok)
                self.assertTrue(table.execute(get("cached-key")).status.ok)
            self.assertEqual(metadata.table_topology.call_count, 4)
            self.assertEqual(stopped.execute.call_count, 2)
            self.assertEqual(pause.call_count, 3)
            self.assertEqual([call.kwargs["load_version"] for call in elected.execute.call_args_list], [7, 7])

    def test_reads_reach_independent_shards_before_either_replies(self):
        ready = [Event(), Event()]

        class Datashard(TemporalStoreServiceServicer):
            def __init__(self, index):
                self.index = index

            def BatchExecuteChecked(self, request, context):
                ready[self.index].set()
                if not ready[1 - self.index].wait(2):
                    context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, "peer shard received no read")
                if request.load_version != 7 + self.index:
                    context.abort(grpc.StatusCode.FAILED_PRECONDITION, "wrong placement generation")
                return commands.BatchExecuteResponse(
                    status=commands.Status(ok=True),
                    responses=[
                        commands.CommandResponse(value=command.string_get.key.encode())
                        for command in request.commands
                    ],
                )

        with ExitStack() as stack:
            workers = stack.enter_context(ThreadPoolExecutor(max_workers=2))
            endpoints = []
            for index in range(2):
                server = grpc.server(workers)
                add_TemporalStoreServiceServicer_to_server(Datashard(index), server)
                port = server.add_insecure_port("127.0.0.1:0")
                server.start()
                stack.callback(lambda node=server: node.stop(0).wait(timeout=3))
                endpoints.append(f"127.0.0.1:{port}")
            meta = Mock()
            meta.table_topology.return_value = TableTopology("kvcache", "model", 1, 73, 2, (
                Shard(73, None, (), 7, endpoints[0]), Shard(74, None, (), 8, endpoints[1]),
            ))
            table = stack.enter_context(TableClient(meta, "kvcache", "model", timeout_seconds=3, parallel_reads=True))
            keys = ["alpha", "123456789", ""]
            self.assertEqual([response.value for response in table.batch_execute(map(get, keys))],
                             [key.encode() for key in keys])

    def test_batch_with_write_retains_sequential_dispatch(self):
        metadata = Mock()
        metadata.table_topology.return_value = TableTopology("kvcache", "model", 1, 73, 2, (
            Shard(73, None, (), 7, "one"), Shard(74, None, (), 8, "two"),
        ))
        first, second = Mock(), Mock()
        first.batch_execute.return_value = commands.BatchExecuteResponse(
            status=commands.Status(code="load_version_mismatch"),
        )
        write = commands.Command(string_set=commands.StringSet(key="alpha", value=b"data"))
        with patch("temporalstore_sdk.table.CommandClient", side_effect=[first, second]):
            with TableClient(metadata, "kvcache", "model", parallel_reads=True) as table:
                with self.assertRaises(MetadataError) as stale:
                    table.batch_execute([write, get("123456789")])
        self.assertEqual(stale.exception.code, "load_version_mismatch")
        first.batch_execute.assert_called_once()
        second.batch_execute.assert_not_called()
        first._start_batch.assert_not_called()
        second._start_batch.assert_not_called()

    def test_partial_lookup_keeps_healthy_results_during_an_election(self):
        metadata = Mock()
        metadata.table_topology.return_value = TableTopology("kvcache", "model", 1, 73, 2, (
            Shard(73, None, (), 7, uses_raft_route=True), Shard(74, None, (), 8, "primary-b"),
        ))
        client = Mock()
        client.batch_execute.return_value = commands.BatchExecuteResponse(
            status=commands.Status(ok=True),
            responses=[commands.CommandResponse(status=commands.Status(ok=True), count=1)],
        )
        with patch("temporalstore_sdk.table.CommandClient", return_value=client):
            with TableClient(metadata, "kvcache", "model", parallel_reads=True) as table:
                keys = [get("123456789"), get("alpha")]
                with self.assertRaises(MetadataError) as missing:
                    table.batch_execute(keys, timeout_seconds=0.1)
                self.assertEqual(missing.exception.code, "deadline_exceeded")
                client.batch_execute.assert_called_once()
                client.reset_mock()

                result = table.batch_execute(keys, allow_partial_reads=True)
                self.assertTrue(result[0].status.ok)
                self.assertEqual(result[0].count, 1)
                self.assertEqual(result[1].status.code, "no_grpc_primary")
                client.batch_execute.assert_called_once()
                self.assertEqual(client.batch_execute.call_args.args[0], 74)
                client.reset_mock()

                write = commands.Command(string_set=commands.StringSet(key="123456789", value=b"x"))
                with self.assertRaisesRegex(ValueError, "read-only"):
                    table.batch_execute([write, *keys], allow_partial_reads=True)
                with self.assertRaises(MetadataError):
                    table.batch_execute([write, *keys])
                client.batch_execute.assert_not_called()

    def test_partial_lookup_only_tolerates_transient_transport_errors(self):
        metadata = Mock()
        metadata.table_topology.return_value = TableTopology("kvcache", "model", 1, 73, 2, (
            Shard(73, None, (), 7, "primary-a"), Shard(74, None, (), 8, "primary-b"),
        ))
        first, second = Mock(), Mock()
        second._start_batch.return_value.result.return_value = commands.BatchExecuteResponse(
            status=commands.Status(ok=True),
            responses=[commands.CommandResponse(status=commands.Status(ok=True), count=2)],
        )

        class ReadError(grpc.RpcError):
            def __init__(self, status):
                super().__init__()
                self.status = status

            def code(self):
                return self.status

            def details(self):
                return self.status.name

        with patch("temporalstore_sdk.table.CommandClient", side_effect=[first, second]):
            with TableClient(metadata, "kvcache", "model", parallel_reads=True) as table:
                reads = [get("alpha"), get("123456789")]
                first._start_batch.return_value.result.side_effect = ReadError(grpc.StatusCode.UNAVAILABLE)
                result = table.batch_execute(reads, allow_partial_reads=True)
                self.assertEqual(result[0].status.code, "read_unavailable")
                self.assertEqual(result[1].count, 2)

                first._start_batch.return_value.result.side_effect = ReadError(grpc.StatusCode.PERMISSION_DENIED)
                with self.assertRaises(ReadError):
                    table.batch_execute(reads, allow_partial_reads=True)

    def test_rejected_read_cancels_outstanding_shard_requests(self):
        metadata = Mock()
        metadata.table_topology.return_value = TableTopology("kvcache", "model", 1, 73, 2, (
            Shard(73, None, (), 7, "primary-a"), Shard(74, None, (), 8, "primary-b"),
        ))
        first, second = Mock(), Mock()
        first._start_batch.return_value.result.return_value = commands.BatchExecuteResponse(
            status=commands.Status(code="raft_error", message="leader changed"),
        )
        with patch("temporalstore_sdk.table.CommandClient", side_effect=[first, second]):
            with TableClient(metadata, "kvcache", "model", parallel_reads=True) as table:
                with self.assertRaisesRegex(MetadataError, "leader changed"):
                    table.batch_execute([get("alpha"), get("123456789")])
                self.assertEqual(table._expires_at, 0.0)
        second._start_batch.assert_called_once()
        second._start_batch.return_value.result.assert_not_called()
        second._start_batch.return_value.cancel.assert_called_once()
