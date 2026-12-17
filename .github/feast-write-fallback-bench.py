import ast
import gc
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from statistics import median
import sys
from time import perf_counter_ns
import tracemalloc
from types import SimpleNamespace

from feast_temporalstore_command import online_store as module

source = ast.parse(Path(sys.argv[1]).read_text())
klass = next(node for node in source.body if isinstance(node, ast.ClassDef)
             and node.name == "TemporalStoreCommandOnlineStore")
method = next(node for node in klass.body if isinstance(node, ast.FunctionDef)
              and node.name == "online_write_batch")
namespace = vars(module).copy()
exec(compile(ast.Module(body=[method], type_ignores=[]), sys.argv[1], "exec"), namespace)


class Sink:
    capture = False
    commands = None
    fallback = False

    def batch_hash_timestamp_set(self, fields, timestamp_field, rows, request_upper_bound):
        if self.capture:
            self.commands = fields, timestamp_field, rows, request_upper_bound
        return None if self.fallback is not False else (len(rows), 0)

    def batch_hash_multi_get(self, keys, fields):
        newer = module.Timestamp(seconds=1790000000).SerializeToString()
        return [[newer if index % 100 < self.fallback else None] for index in range(len(keys))]

    def batch_hash_multi_set(self, fields, rows, request_upper_bound):
        if self.capture:
            self.commands = (self.commands, fields, rows, request_upper_bound)

    def batch_write(self, commands):
        if self.capture:
            self.commands = commands


def measure(shared, history, fallback):
    table = SimpleNamespace(name="bench")
    config = module.RepoConfig(
        project="bench", provider="local", registry="/tmp/feast-registry.db",
        entity_key_serialization_version=3,
        online_store={"type": "feast_temporalstore_command.TemporalStoreCommandOnlineStore",
                      "write_feature_history": history, "skip_dedup": history,
                      "adaptive_timestamp_prefetch": False})
    store = module.TemporalStoreCommandOnlineStore()
    client = Sink()
    client.fallback = fallback
    store._get_client = lambda config: client
    stamp = datetime(2026, 1, 1, 1, 1, 0, 123456, tzinfo=timezone.utc)
    rows = [
        (module.EntityKeyProto(join_keys=["id"], entity_values=[module.ValueProto(int64_val=i)]),
         {"v": module.ValueProto(int64_val=i)}, stamp if shared else stamp + timedelta(seconds=i), None)
        for i in range(8192)]
    methods = [namespace["online_write_batch"], module.TemporalStoreCommandOnlineStore.online_write_batch]
    client.capture = True
    methods[0](store, config, table, rows, None)
    expected = client.commands
    methods[1](store, config, table, rows, None)
    assert expected == client.commands
    client.capture = False
    client.commands = expected = None
    times = [[], []]
    gc.collect()
    gc.disable()
    for order in ((0, 1), (1, 0)) * 10:
        for index in order:
            start = perf_counter_ns()
            methods[index](store, config, table, rows, None)
            times[index].append((perf_counter_ns() - start) / 1e6)
    gc.enable()
    report = {}
    for index, label in enumerate(("baseline", "candidate")):
        peaks = []
        for _ in range(3):
            tracemalloc.start()
            try:
                methods[index](store, config, table, rows, None)
                peaks.append(tracemalloc.get_traced_memory()[1])
            finally:
                tracemalloc.stop()
        report[label] = {"p50_ms": median(times[index]), "p95_ms": sorted(times[index])[18],
                         "peak_python_bytes": median(peaks)}
    return report


print(json.dumps({f"shared-{shared}-history-{history}-fallback-{fallback}": measure(shared, history, fallback)
                  for shared, history, fallback in ((True, False, False), (True, False, 0), (True, False, 1), (True, False, 50), (True, False, 100))}, indent=2))