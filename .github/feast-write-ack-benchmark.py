"""Compare Feast table writes over live gRPC."""
from contextlib import ExitStack
import json
import os
from statistics import median
from time import perf_counter_ns
import tracemalloc
from unittest.mock import patch
from uuid import uuid4

import grpc
from types import SimpleNamespace
from temporalstore_sdk import Shard, TableTopology
from temporalstore_sdk import commands as pb, decode_values
from feast_temporalstore_command.table_client import TableFeastClient



def measure(clients, fields, rows, expected):
    table_type = type(clients[0]._table)
    implementation = (None, table_type.batch_write_failures)
    def sample(index):
        clients[index].batch_hash_multi_set(fields, rows)

    times = [[], []]
    with patch.object(table_type, "batch_write_failures", None):
        sample(0)
    sample(1)
    for order in ((0, 1), (1, 0)) * 16:
        for index in order:
            with patch.object(table_type, "batch_write_failures", implementation[index]):
                start = perf_counter_ns()
                sample(index)
                times[index].append((perf_counter_ns() - start) / 1e6)
    report = {}
    for index, label in enumerate(("baseline", "candidate")):
        channel, = clients[index]._table._channels.values()
        sizes = []
        target, method = channel, "_shared_hash_write"
        original = getattr(target, method)

        def capture(request, **options):
            response = original(request, **options)
            sizes.append((request.ByteSize(), response.ByteSize(), response.acknowledged_count))
            return response

        with patch.object(table_type, "batch_write_failures", implementation[index]):
            with patch.object(target, method, capture):
                sample(index)
            assert len(sizes) == 8, sizes
            tracemalloc.start()
            try:
                sample(index)
                _, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
        assert clients[index].batch_hash_multi_get([rows[0][0], rows[-1][0]], fields) == [expected, expected]
        assert sum(ack for _, _, ack in sizes) == (len(rows) if index else 0)
        report[label] = {"p50_ms": median(times[index]), "p95_ms": sorted(times[index])[30],
                         "request_protobuf_bytes": sum(req for req, _, _ in sizes), "response_protobuf_bytes": sum(res for _, res, _ in sizes), "peak_python_bytes": peak}
    return report



prefix = uuid4().hex
with ExitStack() as stack:
    args = ("grpc://" + os.environ["TS_SERVER_GRPC_BIND_ADDR"], "kvcache",
            "kv_3a20b2f1ff7142e8", "127.0.0.1", 0, 1, 30,
            64, 4 * 1024 * 1024, 64, 2)
    clients = [TableFeastClient(*args) for _ in range(2)]
    grpc_target = os.environ["TS_SERVER_GRPC_BIND_ADDR"]
    topology = TableTopology("kvcache", "kv_3a20b2f1ff7142e8", 1, 1, 1, (
        Shard(1, None, (), 0, grpc_target),
    ))
    for client in clients:
        stack.callback(client.close)
        client._table._metadata = SimpleNamespace(table_topology=lambda *args, **kwargs: topology)
    results = {}
    for width, size in ((12, 8), (96, 8), (96, 128)):
        fields = [f"fixture_feature_{i}" for i in range(width)]
        values = [bytes([i]) * size for i in range(width)]
        rows = [(f"{prefix}:{i}", values) for i in range(512)]
        results[f"{width}x{size}"] = measure(clients, fields, rows, values)
    channel, = clients[1]._table._channels.values()
    missing_key = f"{prefix}:invalid"
    malformed = pb.SharedHashBatchSetRequest(shard_id=1, fields=["value"], rows=[
        pb.HashBatchSetRow(key=missing_key, values=[b"first"]),
        pb.HashBatchSetRow(key=f"{prefix}:bad", values=[]),
    ])
    try:
        channel._shared_hash_write(malformed, timeout=5)
    except grpc.RpcError as error:
        assert error.code() == grpc.StatusCode.INVALID_ARGUMENT, error
    else:
        raise AssertionError("malformed batch was accepted")
    check = pb.Command(hash_multi_get=pb.HashMultiGet(key=missing_key, fields=["value"]))
    assert decode_values(channel.batch_execute(1, [check]).responses[0]) == [None]

    print(json.dumps(results, indent=2))





