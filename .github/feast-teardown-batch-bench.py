import ast
from bisect import bisect_right
import json
from pathlib import Path
from statistics import median
import sys
from time import perf_counter_ns
import tracemalloc
from types import SimpleNamespace

from feast_temporalstore_command import online_store as module

source = ast.parse(Path(sys.argv[1]).read_text())
store_class = next(node for node in source.body if isinstance(node, ast.ClassDef)
                   and node.name == "TemporalStoreCommandOnlineStore")
method = next(node for node in store_class.body if isinstance(node, ast.FunctionDef)
              and node.name == "_delete_views")
namespace = vars(module).copy()
exec(compile(ast.Module(body=[method], type_ignores=[]), sys.argv[1], "exec"), namespace)


class Client:
    max_batch_commands = 64

    def __init__(self, pages):
        self.pages = pages
        self.capture = None
        self.total = 0

    def batch_write(self, batch):
        assert 0 < len(batch) <= 256
        self.total += len(batch)
        if self.capture is not None:
            self.capture.append(tuple(batch))

    def batch_execute(self, commands):
        results = []
        for command in commands:
            rows = self.pages.get(command["key"], [])
            start = bisect_right(rows, command["after"])
            results.append({"members": rows[start:start + command["limit"]]})
        return results


def measure(width, count, shards):
    config = module.RepoConfig(
        project="bench", provider="local", registry="/tmp/teardown-run.db",
        entity_key_serialization_version=3,
        online_store={"type": "feast_temporalstore_command.TemporalStoreCommandOnlineStore",
                      "track_keys_for_teardown": True, "teardown_batch_size": 256})
    store = module.TemporalStoreCommandOnlineStore()
    table = SimpleNamespace(name="stats", features=[SimpleNamespace(name=f"f{i}", dtype=module.Int64)
                            for i in range(width)])
    tracking = store._teardown_shard_keys(config, table.name)[:shards]
    pages = {key: [] for key in tracking}
    for index in range(count):
        pages[tracking[index % shards]].append(f"{index:032x}:bench".encode())
    client = Client(pages)
    store._get_client = lambda config: client
    methods = [namespace["_delete_views"], module.TemporalStoreCommandOnlineStore._delete_views]
    expected_total = count * (3 * width + 1) + shards
    captures = []
    for method in methods:
        client.capture = []
        client.total = 0
        method(store, config, [table])
        assert client.total == expected_total
        captures.append(client.capture)
    assert captures[0] == captures[1]
    assert all(cmd["kind"] == "common_delete" for batch in captures[0][-((shards + 255) // 256):]
               for cmd in batch)
    del captures
    client.capture = None
    times = [[], []]
    for order in ((0, 1), (1, 0)) * 12:
        for index in order:
            client.total = 0
            start = perf_counter_ns()
            methods[index](store, config, [table])
            times[index].append((perf_counter_ns() - start) / 1e6)
            assert client.total == expected_total
    report = {}
    for index, name in enumerate(("baseline", "candidate")):
        peaks = []
        for _ in range(3):
            tracemalloc.start()
            try:
                methods[index](store, config, [table])
                peaks.append(tracemalloc.get_traced_memory()[1])
            finally:
                tracemalloc.stop()
        report[name] = {"p50_ms": median(times[index]), "p95_ms": sorted(times[index])[22],
                        "peak_python_bytes": median(peaks)}
    return report


print(json.dumps({f"{width}-fields-{count}-rows-{shards}-shards": measure(width, count, shards)
                  for width, count, shards in ((1, 2048, 1024), (12, 2048, 1024), (12, 8192, 64))},
                 indent=2))