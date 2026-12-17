"""Pair mixed Feast writes with full statuses or count-only acknowledgements."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from statistics import median
from time import perf_counter_ns
import tracemalloc
from types import SimpleNamespace
from unittest.mock import patch

import grpc
from feast_temporalstore_command.table_client import TableFeastClient
from temporalstore.v1 import temporalstore_pb2_grpc as service
from temporalstore_sdk import Shard, TableTopology, commands as pb


class ShardService(service.TemporalStoreServiceServicer):
    def BatchExecute(self, request, _context):
        return pb.BatchExecuteResponse(
            status=pb.Status(ok=True),
            responses=[pb.CommandResponse(status=pb.Status(ok=True), integer=1) for _ in request.commands],
        )

    def BatchExecuteForWrite(self, request, _context):
        return pb.BatchExecuteResponse(
            status=pb.Status(ok=True), acknowledged_count=len(request.commands),
        )


def measure(client, width):
    docs = [
        document
        for i in range(256)
        for document in (
            {"kind": "hash_multi_set", "key": f"row:{width}:{i}", "entries": [("value", b"current")]},
            {"kind": "feature_append_with_ttl", "key": f"history:{width}:{i}", "ttl_ms": 3600000,
             "points": [{"timestamp_ms": 1900000000000 + j, "value": bytes([j]) * 64}
                        for j in range(width)]},
            {"kind": "set_add_many", "key": f"tracking:{width}:{i}", "members": [b"row"]},
        )
    ]
    client.batch_write(docs)
    channel, = client._table._channels.values()
    implementation = (None, channel._acknowledged_write)
    assert implementation[1] is not None
    table_size = client.max_write_batch_commands
    report, times = {}, [[], []]
    for order in ((0, 1), (1, 0)) * 12:
        for index in order:
            with patch.object(channel, "_acknowledged_write", implementation[index]):
                start = perf_counter_ns()
                client.batch_write(docs)
                times[index].append((perf_counter_ns() - start) / 1e6)
    for index, label in enumerate(("baseline", "candidate")):
        sizes = []
        original = channel._service.BatchExecute if index == 0 else implementation[index]

        def capture(request, **kwargs):
            response = original(request, **kwargs)
            sizes.append((request.ByteSize(), response.ByteSize(), response.acknowledged_count))
            return response

        with patch.object(channel, "_acknowledged_write", implementation[index]):
            target, name = (channel._service, "BatchExecute") if index == 0 else (channel, "_acknowledged_write")
            with patch.object(target, name, capture):
                client.batch_write(docs)
            tracemalloc.start()
            try:
                client.batch_write(docs)
                _, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
        assert len(sizes) == (len(docs) + table_size - 1) // table_size
        assert sum(row[2] for row in sizes) == (len(docs) if index else 0)
        report[label] = {
            "p50_ms": median(times[index]), "p95_ms": sorted(times[index])[22],
            "request_bytes": sum(row[0] for row in sizes), "response_bytes": sum(row[1] for row in sizes),
            "peak_python_bytes": peak,
        }
    assert report["baseline"]["request_bytes"] == report["candidate"]["request_bytes"]
    return report


with ExitStack() as stack:
    target = os.environ.get("TS_SERVER_GRPC_BIND_ADDR")
    if target is None:
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=2))
        server = grpc.server(pool)
        service.add_TemporalStoreServiceServicer_to_server(ShardService(), server)
        target = f"127.0.0.1:{server.add_insecure_port('127.0.0.1:0')}"
        server.start()
        stack.callback(lambda: server.stop(0).wait(timeout=5))

    client = TableFeastClient(f"grpc://{target}", "feast", "online", "unused", 1, 1, 20, 64, 4 * 1024 * 1024, 64)
    stack.callback(client.close)
    topology = TableTopology("feast", "online", 1, 1, 1, (Shard(1, None, (), 0, target),))
    client._table._metadata = SimpleNamespace(table_topology=lambda *args, **kwargs: topology)
    print(json.dumps({width: measure(client, width) for width in (1, 12)}, indent=2))