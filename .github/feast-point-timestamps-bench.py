"""Measure Feast dictionary read decoding against the previous main."""
import ast
import json
from pathlib import Path
from statistics import median
import sys
from time import perf_counter_ns
import tracemalloc

from feast_temporalstore_command import online_store as module

tree = ast.parse(Path(sys.argv[1]).read_text())
store_class = next(node for node in tree.body if isinstance(node, ast.ClassDef)
                   and node.name == "TemporalStoreCommandOnlineStore")
baseline_class = ast.parse("class Baseline(TemporalStoreCommandOnlineStore): pass")
baseline_class.body[0].body = [
    node for node in store_class.body if isinstance(node, ast.FunctionDef)
    and node.name in ("_decode_online_rows", "_decode_online_response")
]
namespace = vars(module).copy()
exec(compile(ast.fix_missing_locations(baseline_class), sys.argv[1], "exec"), namespace)
baseline = namespace["Baseline"]()
candidate = module.TemporalStoreCommandOnlineStore()


def run(width, codec, shared):
    names = [f"feature_{i}" for i in range(width)]
    fields = [*names, "timestamp"]
    stamp = module.Timestamp(seconds=1780000000).SerializeToString()
    stamps = [stamp] * 2048 if shared else [module.Timestamp(seconds=1780000000 + i).SerializeToString() for i in range(2048)]
    data = module._BinaryProjectionRows([
        [module.ValueProto(int64_val=i + j).SerializeToString() for j in range(width)] + [stamps[i]]
        if i % 7 else [None] * len(fields)
        for i in range(2048)
    ])
    if codec == "legacy":
        data = [[list(value) if value is not None else None for value in row] for row in data]
    indices = range(len(data))
    expected = baseline._decode_online_rows(data, fields, names, indices)
    assert candidate._decode_online_rows(data, fields, names, indices) == expected
    if codec == "binary":
        special = module._BinaryProjectionRows([data[1][:-1], [], data[2]])
        duplicate = [0, 1, 2, 0]
        expected_special = baseline._decode_online_rows(special, fields, names, duplicate)
        actual_special = candidate._decode_online_rows(special, fields, names, duplicate)
        assert actual_special == expected_special
        assert actual_special[0][1][names[0]] is not actual_special[3][1][names[0]]
    samples = [[], []]
    decode = [baseline._decode_online_rows, candidate._decode_online_rows]
    for order in ((0, 1), (1, 0)) * 20:
        for index in order:
            start = perf_counter_ns()
            result = decode[index](data, fields, names, indices)
            samples[index].append((perf_counter_ns() - start) / 1e6)
            assert result == expected
            del result
    report = {}
    for index, label in enumerate(("baseline", "candidate")):
        peaks = []
        for _ in range(3):
            tracemalloc.start()
            try:
                result = decode[index](data, fields, names, indices)
                peaks.append(tracemalloc.get_traced_memory()[1])
            finally:
                tracemalloc.stop()
            assert result == expected
        report[label] = {"p50_ms": median(samples[index]),
                         "p95_ms": sorted(samples[index])[37],
                         "peak_python_bytes": median(peaks)}
    return report


print(json.dumps({f"{width}-field-{codec}-shared-{shared}": run(width, codec, shared)
                  for width, codec, shared in ((1, "binary", True), (12, "binary", True),
                                              (12, "binary", False), (12, "legacy", True))},
                 indent=2))