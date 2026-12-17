"""Compare Python command conversion with identical protobuf output."""
import ast
import json
from pathlib import Path
from statistics import median
import sys
from time import perf_counter_ns
import tracemalloc

from feast_temporalstore_command import table_client

tree = ast.parse(Path(sys.argv[1]).read_text())
method = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "_command")
namespace = vars(table_client).copy()
exec(compile(ast.Module(body=[method], type_ignores=[]), sys.argv[1], "exec"), namespace)
arms = (namespace["_command"], table_client._command)


def measure(documents):
    def run(index):
        return [arms[index](document) for document in documents]

    expected = run(0)
    assert run(1) == expected
    samples = [[], []]
    for order in ((0, 1), (1, 0)) * 24:
        for index in order:
            start = perf_counter_ns()
            values = run(index)
            samples[index].append((perf_counter_ns() - start) / 1e6)
            assert values == expected
    report = {}
    for index, label in enumerate(("baseline", "candidate")):
        peaks = []
        for _ in range(5):
            tracemalloc.start()
            try:
                values = run(index)
                peaks.append(tracemalloc.get_traced_memory()[1])
            finally:
                tracemalloc.stop()
            assert values == expected
        report[label] = {
            "p50_ms": median(samples[index]), "p95_ms": sorted(samples[index])[45],
            "peak_python_bytes": median(peaks),
            "protobuf_bytes": sum(message.ByteSize() for message in expected),
        }
    return report


cases = {}
for points in (1, 4, 64):
    case = [
        {"kind": "feature_append_with_ttl", "key": f"history:{i}", "ttl_ms": 5000,
         "points": [{"timestamp_ms": j + 1, "value": bytes([j]) * 64} for j in range(points)]}
        for i in range(256)
    ]
    cases[f"history-{points}"] = measure(case)
for size in (4, 64):
    cases[f"tracking-{size}"] = measure([
        {"kind": "set_add_many", "key": f"tracking:{i}",
         "members": [f"{j}:example".encode() for j in range(size)]}
        for i in range(256)
    ])
print(json.dumps(cases, indent=2))