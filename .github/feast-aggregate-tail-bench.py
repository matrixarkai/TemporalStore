import ast
import json
from pathlib import Path
from statistics import median
import sys
from time import perf_counter_ns
import tracemalloc
from types import SimpleNamespace

from feast_temporalstore_command import online_store as module

tree = ast.parse(Path(sys.argv[1]).read_text())
store_class = next(node for node in tree.body if isinstance(node, ast.ClassDef)
                   and node.name == "TemporalStoreCommandOnlineStore")
baseline_class = ast.parse("class Baseline(TemporalStoreCommandOnlineStore): pass")
baseline_class.body[0].body = [
    node for node in store_class.body if isinstance(node, ast.FunctionDef)
    and node.name in ("query_feature_aggregates", "_feature_aggregate_command")
]
namespace = vars(module).copy()
exec(compile(ast.fix_missing_locations(baseline_class), sys.argv[1], "exec"), namespace)


class Client:
    max_batch_commands = 64

    def batch_feature_aggregates(self, commands):
        self.commands = commands
        return [command["start_ms"] for command in commands]

    def batch_execute(self, commands):
        return [{"kind": "aggregate", "value": value}
                for value in self.batch_feature_aggregates(commands)]


config = module.RepoConfig(project="bench", provider="local", registry="/tmp/registry.db",
                          entity_key_serialization_version=3, online_store={
                              "type": "feast_temporalstore_command.TemporalStoreCommandOnlineStore",
                              "write_feature_history": True, "compact_numeric_history": True,
                          })
table = SimpleNamespace(name="bench", features=[SimpleNamespace(name="trips", dtype=module.Int64)])
entity = module.EntityKeyProto(join_keys=["id"], entity_values=[module.ValueProto(int64_val=1)])
stores = [namespace["Baseline"](), module.TemporalStoreCommandOnlineStore()]
clients = [Client(), Client()]
for store, client in zip(stores, clients):
    store._get_client = lambda config, client=client: client


def measure(distinct):
    queries = [(entity, "trips", i % distinct, 9000, "sum", None) for i in range(8192)]
    expected = stores[0].query_feature_aggregates(config, table, queries)
    expected_commands = clients[0].commands
    for store in stores:
        for _ in range(10):
            assert store.query_feature_aggregates(config, table, queries) == expected
    samples = [[], []]
    for order in ((0, 1), (1, 0)) * 20:
        for index in order:
            clients[index].commands = None
            start = perf_counter_ns()
            result = stores[index].query_feature_aggregates(config, table, queries)
            samples[index].append((perf_counter_ns() - start) / 1e6)
            assert result == expected and clients[index].commands == expected_commands
    report = {}
    for index, label in enumerate(("baseline", "candidate")):
        peaks = []
        for _ in range(5):
            clients[index].commands = None
            tracemalloc.start()
            try:
                result = stores[index].query_feature_aggregates(config, table, queries)
                peaks.append(tracemalloc.get_traced_memory()[1])
            finally:
                tracemalloc.stop()
            assert result == expected
        report[label] = {"p50_ms": median(samples[index]),
                         "p95_ms": sorted(samples[index])[37],
                         "peak_python_bytes": median(peaks)}
    return report


print(json.dumps({str(count): measure(count) for count in (128, 8192)}, indent=2))