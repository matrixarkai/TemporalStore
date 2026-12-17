"""Exercise Feast's public async and precomputed-vector APIs over loopback gRPC."""
import ast
import asyncio
from pathlib import Path
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timezone
import json
from statistics import median
from threading import Lock
from time import perf_counter_ns
import tracemalloc
from types import MethodType, SimpleNamespace

from feast import RepoConfig
from feast_temporalstore_command.online_store import TemporalStoreCommandOnlineStore
from feast_temporalstore_command import table_client as table_module
from feast_temporalstore_command.table_client import TableFeastClient
from feast.protos.feast.types.EntityKey_pb2 import EntityKey
from feast.protos.feast.types.Value_pb2 import Value
import grpc
from temporalstore.v1 import temporalstore_pb2_grpc as rpc
from temporalstore_sdk import Shard, TableTopology, commands as pb


class ShardService(rpc.TemporalStoreServiceServicer):
    def __init__(self):
        self.rows = {}
        self.lock = Lock()
        self.wire = [0, 0, 0]

    def reply(self, request, responses, acknowledged=None):
        result = pb.BatchExecuteResponse(status=pb.Status(ok=True), responses=responses)
        if acknowledged is not None:
            result.acknowledged_count = acknowledged
        self.wire[0] += 1
        self.wire[1] += request.ByteSize()
        self.wire[2] += result.ByteSize()
        return result

    def read(self, key, fields):
        row = self.rows.get(key, {})
        bitmap = sum(1 << index for index, field in enumerate(fields) if field in row)
        return pb.CommandResponse(status=pb.Status(ok=True),
                                  values=[row.get(field, b"") for field in fields],
                                  values_present=bitmap.to_bytes((len(fields) + 7) // 8, "little"))

    def BatchHashMultiGet(self, request, context):
        with self.lock:
            return self.reply(request, [self.read(k, request.fields) for k in request.keys])

    BatchHashMultiGetChecked = BatchHashMultiGet

    def BatchHashMultiSet(self, request, context):
        with self.lock:
            for row in request.rows:
                self.rows.setdefault(row.key, {}).update(zip(request.fields, row.values))
            if request.acknowledge_only:
                return self.reply(request, [], len(request.rows))
            return self.reply(request, [pb.CommandResponse(status=pb.Status(ok=True))
                                        for _ in request.rows])

    def execute(self, request, context, ack=False):
        with self.lock:
            results = []
            for command in request.commands:
                kind = command.WhichOneof("kind")
                if kind == "hash_multi_get":
                    query = command.hash_multi_get
                    results.append(self.read(query.key, query.fields))
                elif kind in {"hash_multi_set", "hash_multi_set_with_ttl"}:
                    write = getattr(command, kind)
                    self.rows.setdefault(write.key, {}).update((item.field, item.value) for item in write.entries)
                    results.append(pb.CommandResponse(status=pb.Status(ok=True)))
                else:
                    context.abort(grpc.StatusCode.UNIMPLEMENTED, kind)
            return self.reply(request, [] if ack else results, len(results) if ack else None)

    BatchExecute = execute
    BatchExecuteChecked = execute

    def BatchExecuteForWrite(self, request, context):
        return self.execute(request, context, ack=True)


tree = ast.parse(Path(sys.argv[1]).read_text())
client_class = next(node for node in tree.body if isinstance(node, ast.ClassDef)
                    and node.name == "TableFeastClient")
baseline_methods = [node for node in client_class.body if isinstance(node, ast.FunctionDef)
                    and node.name in ("_read_projection", "_iter_shared_hash_reads")]
old = vars(table_module).copy()
exec(compile(ast.Module(body=baseline_methods, type_ignores=[]), sys.argv[1], "exec"), old)


async def run(store, shard):
    config = RepoConfig(project="bench", registry="/tmp/registry.db", provider="local",
                        entity_key_serialization_version=3, online_store={
                            "type": "feast_temporalstore_command.TemporalStoreCommandOnlineStore",
                            "skip_dedup": True,
                        })
    names = [f"field_{i}" for i in range(12)]
    view = SimpleNamespace(name="view")
    stamp = datetime(2026, 1, 15, tzinfo=timezone.utc)
    report = {}

    def verify_write(value):
        assert value is None

    async def measure(label, operation, check):
        await_result = asyncio.iscoroutinefunction(operation)

        async def invoke():
            return await operation() if await_result else operation()

        for _ in range(3):
            check(await invoke())
        times = []
        before = list(shard.wire)
        for _ in range(25):
            start = perf_counter_ns()
            result = await invoke()
            times.append((perf_counter_ns() - start) / 1e6)
            check(result)
        counts = [a - b for a, b in zip(shard.wire, before)]
        tracemalloc.start()
        try:
            result = await invoke()
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        check(result)
        report[label] = {"p50_ms": median(times), "p95_ms": sorted(times)[23],
                         "loopback_traced_peak_bytes": peak,
                         "rpcs_per_call": counts[0] / 25, "request_protobuf_bytes": counts[1] / 25,
                         "response_protobuf_bytes": counts[2] / 25}

    for size in (16, 512):
        keys = [EntityKey(join_keys=["id"], entity_values=[Value(int64_val=i)]) for i in range(size)]
        values = [{name: Value(int64_val=i * 20 + j) for j, name in enumerate(names)}
                  for i in range(size)]
        materialization = [(key, row, stamp, None) for key, row in zip(keys, values)]

        async def write():
            await store.online_write_batch_async(config, view, materialization, None)

        async def read():
            return await store.online_read_async(config, view, keys, names)

        def verify_rows(rows):
            assert len(rows) == size
            assert all(event == stamp.replace(tzinfo=None) and row == expected
                       for (event, row), expected in zip(rows, values))

        await measure(f"async_write_{size}", write, verify_write)
        await measure(f"async_read_{size}", read, verify_rows)
        def read_sync():
            return store.online_read(config, view, keys, names)

        await measure(f"sync_read_{size}", read_sync, verify_rows)

    payload = bytes(range(256)) * 16
    for key in keys:
        store.write_precomputed_vector(config, "service", "bench", key, payload)

    def vector_write():
        return store.write_precomputed_vector(config, "service", "bench", keys[0], payload)

    await measure("vector_write_4KiB", vector_write, verify_write)
    for size in (16, 512):
        selected = keys[:size]
        missing = EntityKey(join_keys=["id"], entity_values=[Value(int64_val=-1)])

        def vector_read():
            return store.read_precomputed_vectors(config, "service", "bench", [*selected, selected[0], missing])

        def verify_vectors(rows):
            assert rows == [payload] * (size + 1) + [None]

        await measure(f"vector_read_{size}", vector_read, verify_vectors)
        client = store._get_client(config)
        client._iter_shared_hash_reads = MethodType(old["_iter_shared_hash_reads"], client)
        client._read_projection = MethodType(old["_read_projection"], client)
        try:
            await measure(f"materialized_vector_read_{size}", vector_read, verify_vectors)
        finally:
            del client._iter_shared_hash_reads
            del client._read_projection
        current = report[f"vector_read_{size}"]
        baseline = report[f"materialized_vector_read_{size}"]
        for counter in ("rpcs_per_call", "request_protobuf_bytes", "response_protobuf_bytes"):
            assert current[counter] == baseline[counter]
    client = store._get_client(config)
    vector_keys = [store._precomputed_hash_key(config, "bench", key) for key in keys[:64]]
    projection = [store._precomputed_field("service")]
    expected_first = Value(bytes_val=payload).SerializeToString()

    def verify_first(row):
        assert row == [expected_first]

    def first_row():
        rows = client.iter_hash_multi_get(vector_keys, projection)
        try:
            return next(rows)
        finally:
            rows.close()

    await measure("first_row_streamed", first_row, verify_first)
    client._iter_shared_hash_reads = MethodType(old["_iter_shared_hash_reads"], client)
    client._read_projection = MethodType(old["_read_projection"], client)
    try:
        await measure("first_row_materialized", first_row, verify_first)
    finally:
        del client._iter_shared_hash_reads
        del client._read_projection
    current, baseline = report["first_row_streamed"], report["first_row_materialized"]
    for counter in ("rpcs_per_call", "request_protobuf_bytes", "response_protobuf_bytes"):
        assert current[counter] == baseline[counter]
    return report


with ExitStack() as stack:
    pool = stack.enter_context(ThreadPoolExecutor(max_workers=4))
    server = grpc.server(pool)
    shard = ShardService()
    rpc.add_TemporalStoreServiceServicer_to_server(shard, server)
    address = f"127.0.0.1:{server.add_insecure_port('127.0.0.1:0')}"
    server.start()
    stack.callback(lambda: server.stop(0).wait(timeout=5))
    client = TableFeastClient(f"grpc://{address}", "feast", "online", "unused", 1, 1, 20,
                              64, 4 * 1024 * 1024, 64)
    stack.callback(client.close)
    topology = TableTopology("feast", "online", 1, 1, 1, (Shard(1, None, (), 0, address),))
    client._table._metadata = SimpleNamespace(table_topology=lambda *args, **kwargs: topology)
    store = TemporalStoreCommandOnlineStore()
    store._get_client = lambda config: client
    print(json.dumps(asyncio.run(run(store, shard)), indent=2))