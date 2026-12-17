import ast
import gc
import json
from pathlib import Path
from statistics import median
import sys
from time import perf_counter_ns
import tracemalloc

from feast_temporalstore_command import online_store as module

tree = ast.parse(Path(sys.argv[1]).read_text())
method = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
              and node.name == "_decode_precomputed_vector")
namespace = vars(module).copy()
exec(compile(ast.Module(body=[method], type_ignores=[]), sys.argv[1], "exec"), namespace)


def measure(size, legacy):
    payload = bytes(range(256)) * (size // 256) + bytes(range(size % 256))
    raw = module.ValueProto(bytes_val=payload).SerializeToString()
    if legacy:
        raw = module.ValueProto(int64_val=1).SerializeToString() + raw
    rows = [raw] * 2048
    methods = [namespace["_decode_precomputed_vector"], module._decode_precomputed_vector]
    times = [[], []]
    gc.collect()
    gc.disable()
    try:
        for order in ((0, 1), (1, 0)) * 12:
            for index in order:
                decode = methods[index]
                start = perf_counter_ns()
                result = [decode(row) for row in rows]
                times[index].append((perf_counter_ns() - start) / 1e6)
                assert result == [payload] * len(rows)
                del result
    finally:
        gc.enable()
    report = {}
    for index, label in enumerate(("baseline", "candidate")):
        peaks = []
        for _ in range(3):
            tracemalloc.start()
            try:
                result = [methods[index](row) for row in rows]
                peaks.append(tracemalloc.get_traced_memory()[1])
            finally:
                tracemalloc.stop()
            assert result == [payload] * len(rows)
            del result
        report[label] = {"p50_ms": median(times[index]), "p95_ms": sorted(times[index])[22],
                         "peak_python_bytes": median(peaks)}
    return report


print(json.dumps({f"{size}-legacy-{legacy}": measure(size, legacy)
                  for size, legacy in ((64, False), (4096, False), (16384, False), (4096, True))},
                 indent=2))