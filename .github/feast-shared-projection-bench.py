"""Compare Feast's normal renderer against the optimized raw projection."""
from datetime import datetime, timedelta, timezone
import ast
import json
from pathlib import Path
import sys
from statistics import median
from time import perf_counter_ns
import tracemalloc
from types import SimpleNamespace

from feast import utils
from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
from feast.protos.feast.types.Value_pb2 import Value
from google.protobuf.timestamp_pb2 import Timestamp

from feast_temporalstore_command.online_store import TemporalStoreCommandOnlineStore
from feast_temporalstore_command import projected_response as module

tree = ast.parse(Path(sys.argv[1]).read_text())
method = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
              and node.name == "populate_projected_response")
namespace = vars(module).copy()
exec(compile(ast.Module(body=[method], type_ignores=[]), sys.argv[1], "exec"), namespace)


def measure(width, ttl):
    table = SimpleNamespace(name="bench", ttl=ttl, projection=SimpleNamespace(
        name="bench", name_alias=None, name_to_use=lambda: "bench",
    ))
    names = [f"feature_{i}" for i in range(width)]
    fields = [*names, "_ts"]
    positions = list(range(len(fields)))
    indexes = [[i] for i in range(2048)]
    now = datetime.now(timezone.utc)
    stamps = []
    for age in (30, 3600):
        stamp = Timestamp()
        stamp.FromDatetime(now - timedelta(seconds=age))
        stamps.append(stamp.SerializeToString())
    rows = [
        [Value(int64_val=i + j).SerializeToString() for j in range(width)] + [stamps[i % 2]]
        if i % 7 else [None] * len(fields)
        for i in range(len(indexes))
    ]

    wire_rows = []
    for i, row in enumerate(rows):
        if i % 11 == 0:
            row = [*row[:-1], None]
        wire_rows.append([part for value in row for part in (b"other view", value)])
    positions = list(range(1, len(fields) * 2, 2))
    binary_rows = module._BinaryProjectionRows(wire_rows)

    def baseline():
        response = GetOnlineFeaturesResponse()
        namespace["populate_projected_response"](binary_rows, positions, names, indexes, response, False, table, len(rows))
        return response

    def candidate():
        response = GetOnlineFeaturesResponse()
        module.populate_projected_response(binary_rows, positions, names, indexes, response, False, table, len(rows))
        return response

    expected = baseline()
    assert candidate() == expected
    operations = [baseline, candidate]
    samples = [[], []]
    for order in ((0, 1), (1, 0)) * 24:
        for index in order:
            start = perf_counter_ns()
            result = operations[index]()
            samples[index].append((perf_counter_ns() - start) / 1e6)
            assert result == expected
    report = {}
    for index, label in enumerate(("baseline", "candidate")):
        peaks = []
        for _ in range(5):
            tracemalloc.start()
            try:
                value = operations[index]()
                peaks.append(tracemalloc.get_traced_memory()[1])
            finally:
                tracemalloc.stop()
            assert value == expected
        report[label] = {
            "p50_ms": median(samples[index]),
            "p95_ms": sorted(samples[index])[45],
            "peak_python_bytes": median(peaks),
            "response_bytes": expected.ByteSize(),
        }
    return report


print(json.dumps({
    f"{width}-field-{label}": measure(width, ttl)
    for width in (1, 12, 96)
    for label, ttl in (("no-ttl", None), ("ttl", timedelta(minutes=5)))
}, indent=2))