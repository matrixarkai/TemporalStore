import ast
import gc
import json
from pathlib import Path
from statistics import median
import sys
from time import perf_counter_ns
import tracemalloc
from types import SimpleNamespace
from unittest.mock import patch

from feast_temporalstore_command import online_store as module

tree = ast.parse(Path(sys.argv[1]).read_text())
klass = next(node for node in tree.body if isinstance(node, ast.ClassDef)
             and node.name == "TemporalStoreCommandOnlineStore")
method = next(node for node in klass.body if isinstance(node, ast.FunctionDef)
              and node.name == "_grouped_read_plans")
namespace = vars(module).copy()
exec(compile(ast.Module(body=[method], type_ignores=[]), sys.argv[1], "exec"), namespace)
store = module.TemporalStoreCommandOnlineStore()
store._view_name = lambda table, config: table.name
store._entity_hash_key = lambda config, key: f"{key:040x}:bench"
methods = [namespace["_grouped_read_plans"], module.TemporalStoreCommandOnlineStore._grouped_read_plans]


def measure(count, reorder):
    ascending = list(range(count))
    descending = ascending[::-1]
    views = [(SimpleNamespace(name=f"view_{i}", entities=["entity"],
                              projection=SimpleNamespace(join_key_map={"id": "alias"} if reorder and i % 2 else {}),
                              order=descending if reorder and i % 2 else ascending,
                              indexes=[[value] for value in (descending if reorder and i % 2 else ascending)]),
              ["amount", "count"]) for i in range(4)]
    times = [[], []]
    with patch.object(module.utils, "_get_unique_entities", side_effect=lambda view, *_:
                      (view.order, view.indexes, count)), patch.object(
                          module.utils, "_get_entity_key_protos", side_effect=lambda values: values):
        expected = list(methods[0](store, None, views, {}, {}))
        assert list(methods[1](store, None, views, {}, {})) == expected
        assert len(expected) == 1
        assert all(spec[2][0] == [0] and spec[2][-1] == [count - 1] for spec in expected[0][2])
        gc.collect()
        gc.disable()
        try:
            for order in ((0, 1), (1, 0)) * 12:
                for index in order:
                    start = perf_counter_ns()
                    result = list(methods[index](store, None, views, {}, {}))
                    times[index].append((perf_counter_ns() - start) / 1e6)
                    assert result == expected
                    del result
        finally:
            gc.enable()
        report = {}
        for index, label in enumerate(("baseline", "candidate")):
            peaks = []
            for _ in range(3):
                tracemalloc.start()
                try:
                    result = list(methods[index](store, None, views, {}, {}))
                    peaks.append(tracemalloc.get_traced_memory()[1])
                finally:
                    tracemalloc.stop()
                assert result == expected
                del result
            report[label] = {"p50_ms": median(times[index]), "p95_ms": sorted(times[index])[22],
                             "peak_python_bytes": median(peaks)}
    return report


print(json.dumps({f"{count}-reorder-{reorder}": measure(count, reorder)
                  for count, reorder in ((2048, False), (16384, False), (16384, True))}, indent=2))