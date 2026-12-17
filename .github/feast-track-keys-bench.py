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
baseline_class.body[0].body = [node for node in store_class.body if isinstance(node, ast.FunctionDef)
                               and node.name in ("_tracking_commands", "_teardown_shard_key")]
namespace = vars(module).copy()
exec(compile(ast.fix_missing_locations(baseline_class), sys.argv[1], "exec"), namespace)
stores = [namespace["Baseline"](), module.TemporalStoreCommandOnlineStore()]


def measure(count, batched):
    config = SimpleNamespace(project="project", online_store=SimpleNamespace(
        batch_teardown_tracking=batched, max_batch_request_bytes=8192))
    keys = {f"{i:032x}:project": None for i in range(count)}
    expected = list(stores[0]._tracking_commands(config, "v", keys))
    assert list(stores[1]._tracking_commands(config, "v", [*keys, next(iter(keys))])) == expected
    samples = [[], []]
    for order in ((0, 1), (1, 0)) * 20:
        for index in order:
            start = perf_counter_ns()
            result = list(stores[index]._tracking_commands(config, "v", keys))
            samples[index].append((perf_counter_ns() - start) / 1e6)
            assert result == expected
            del result
    report = {}
    for index, label in enumerate(("baseline", "candidate")):
        peaks = []
        for _ in range(5):
            tracemalloc.start()
            try:
                result = list(stores[index]._tracking_commands(config, "v", keys))
                peaks.append(tracemalloc.get_traced_memory()[1])
            finally:
                tracemalloc.stop()
            assert result == expected
            del result
        report[label] = {"p50_ms": median(samples[index]), "p95_ms": sorted(samples[index])[37],
                         "peak_python_bytes": median(peaks), "commands": len(expected)}
    return report


print(json.dumps({f"{n}-batched-{batch}": measure(n, batch)
                  for n in (64, 8192) for batch in (True, False)}, indent=2))