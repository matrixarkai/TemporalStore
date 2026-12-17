"""Measure client-side delete preparation against an acknowledgment-only gRPC shard."""
from concurrent.futures import ThreadPoolExecutor
import json
from statistics import median
from time import perf_counter_ns
import tracemalloc
from types import SimpleNamespace

import grpc
from feast_temporalstore_command.table_client import TableFeastClient, _command
from temporalstore.v1 import temporalstore_pb2_grpc as service
from temporalstore_sdk import Shard, TableTopology, commands as pb


class ShardService(service.TemporalStoreServiceServicer):
    def BatchDelete(self, request, _context):
        if self.capture:
            self.bytes += request.ByteSize()
            for row in request.rows:
                key = ":".join(request.parts[index] for index in row.key_parts)
                field = request.parts[row.hash_field] if row.HasField("hash_field") else None
                self.rows.append((key, field))
        return pb.BatchExecuteResponse(status=pb.Status(ok=True), acknowledged_count=len(request.rows))


def compare(client, shard, width):
    docs = []
    for i in range(256):
        entity = f"{i:048x}"
        docs.extend({"kind": "hash_delete", "key": f"{entity}:p", "field": f"view:feature_{j}雪"}
                    for j in range(width))
        docs.extend({"kind": "feature_delete", "key": f"{kind}:p:view:{entity}:feature_{j}雪"}
                    for j in range(width) for kind in ("fh", "fa"))

    def baseline():
        client._write_commands([_command(document) for document in docs])

    operations = [baseline, lambda: client.batch_write(docs)]
    samples = [[], []]
    expected = [(document["key"], document.get("field")) for document in docs]
    report = {}
    for index, label in enumerate(("baseline", "candidate")):
        shard.capture, shard.bytes, shard.rows = True, 0, []
        operations[index]()
        assert shard.rows == expected
        report[label] = {"request_bytes": shard.bytes}
    shard.capture = False
    for order in ((0, 1), (1, 0)) * 20:
        for index in order:
            start = perf_counter_ns()
            operations[index]()
            samples[index].append((perf_counter_ns() - start) / 1e6)
    for index, label in enumerate(("baseline", "candidate")):
        peaks = []
        for _ in range(5):
            tracemalloc.start()
            try:
                operations[index]()
                peaks.append(tracemalloc.get_traced_memory()[1])
            finally:
                tracemalloc.stop()
        report[label].update(
            p50_ms=median(samples[index]), p95_ms=sorted(samples[index])[37], peak_python_bytes=median(peaks)
        )
    return report


with ThreadPoolExecutor(max_workers=2) as pool:
    server = grpc.server(pool)
    shard = ShardService()
    service.add_TemporalStoreServiceServicer_to_server(shard, server)
    peer = f"127.0.0.1:{server.add_insecure_port('127.0.0.1:0')}"
    server.start()
    args = (f"grpc://{peer}", "feast", "online", "unused", 1, 1, 10, 256, 4 * 1024 * 1024, 256)
    client = TableFeastClient(*args)
    topology = TableTopology("feast", "online", 1, 1, 1, (Shard(1, None, (), 0, peer),))
    client._table._metadata = SimpleNamespace(table_topology=lambda *args, **kwargs: topology)
    try:
        print(json.dumps({width: compare(client, shard, width) for width in (1, 12)}, indent=2))
    finally:
        client.close()
        server.stop(0).wait(timeout=5)