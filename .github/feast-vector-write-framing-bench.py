"""Pair the original and direct precomputed vector framing paths without network I/O."""
import ast
import json
from pathlib import Path
from statistics import median
import sys
from time import perf_counter_ns
import tracemalloc

from feast import RepoConfig
from feast.protos.feast.types.EntityKey_pb2 import EntityKey
from feast.protos.feast.types.Value_pb2 import Value
from feast_temporalstore_command import online_store as module


class Recorder:
    encoded = None

    def batch_hash_multi_set(self, fields, rows, request_upper_bound, ttl_ms=None):
        assert fields == ["__precomputed__ranking:vector"]
        self.encoded = rows[0][1][0]


config = RepoConfig(project="serving", provider="local", registry="/tmp/feast-vector-verify.db",
                    entity_key_serialization_version=3,
                    online_store={"type": "feast_temporalstore_command.TemporalStoreCommandOnlineStore"})
store = module.TemporalStoreCommandOnlineStore()
client = Recorder()
store._get_client = lambda _: client
key = EntityKey(join_keys=["entity"], entity_values=[Value(int64_val=1)])
tree = ast.parse(Path(sys.argv[1]).read_text())
klass = next(node for node in tree.body if isinstance(node, ast.ClassDef)
             and node.name == type(store).__name__)
method = next(node for node in klass.body if isinstance(node, ast.FunctionDef)
              and node.name == "write_precomputed_vector")
namespace = vars(module).copy()
exec(compile(ast.Module(body=[method], type_ignores=[]), sys.argv[1], "exec"), namespace)
operations = [namespace[method.name].__get__(store), store.write_precomputed_vector]


def compare(size):
    payload = (bytes(range(256)) * ((size + 255) // 256))[:size]
    expected = Value(bytes_val=payload).SerializeToString()
    durations = [[], []]
    report = {}
    batch = 64

    def run(index):
        operation = operations[index]
        for _ in range(batch):
            operation(config, "ranking", "serving", key, payload)

    for index in range(2):
        run(index)
        assert client.encoded == expected
    for order in ((0, 1), (1, 0)) * 24:
        for index in order:
            start = perf_counter_ns()
            run(index)
            durations[index].append((perf_counter_ns() - start) / batch)
    for index, label in enumerate(("baseline", "candidate")):
        peaks = []
        for _ in range(5):
            client.encoded = None
            tracemalloc.start()
            try:
                run(index)
                peaks.append(tracemalloc.get_traced_memory()[1])
            finally:
                tracemalloc.stop()
        report[label] = {
            "p50_ns": median(durations[index]), "p95_ns": sorted(durations[index])[45],
            "peak_python_bytes": median(peaks), "encoded_bytes": len(expected),
        }
    return report


print(json.dumps({size: compare(size) for size in (0, 512, 4096, 131072, 1048576)}, indent=2))