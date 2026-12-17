import ast
import asyncio
from itertools import chain
import json
from pathlib import Path
from statistics import median
import sys
from time import perf_counter_ns, sleep
import tracemalloc

from feast_temporalstore_command import table_client as module

tree = ast.parse(Path(sys.argv[1]).read_text())
client_class = next(node for node in tree.body if isinstance(node, ast.ClassDef)
                    and node.name == "TableFeastClient")
baseline = next(node for node in client_class.body if isinstance(node, ast.AsyncFunctionDef)
                and node.name == "batch_hash_multi_get_async")
old = dict(vars(module), chain=chain)
exec(compile(ast.Module(body=[baseline], type_ignores=[]), sys.argv[1], "exec"), old)


class Fixture:
    max_async_read_batches = 4

    def __init__(self, width, skewed):
        self.width = width
        self.skewed = skewed
        self.finished = []

    def _projection_groups(self, keys, fields):
        assert fields == ["value"]
        for offset in range(0, len(keys), self.width):
            yield keys[offset:offset + self.width]

    def _read_projection(self, group):
        if self.skewed and group[0] == 0:
            sleep(0.015)
        result = module._BinaryProjectionRows([value.to_bytes(4, "little")] for value in group)
        self.finished.append(group[0])
        return result


async def measure(width, skewed):
    fixture = Fixture(width, skewed)
    keys = list(range(8192))
    expected = [[value.to_bytes(4, "little")] for value in keys]
    functions = [old["batch_hash_multi_get_async"], module.TableFeastClient.batch_hash_multi_get_async]
    samples = [[], []]
    for order in ((0, 1), (1, 0)) * 12:
        for index in order:
            fixture.finished.clear()
            start = perf_counter_ns()
            result = await functions[index](fixture, keys, ["value"])
            samples[index].append((perf_counter_ns() - start) / 1e6)
            assert type(result) is module._BinaryProjectionRows
            assert result == expected
            if skewed:
                assert fixture.finished[0] != 0
    report = {}
    for index, label in enumerate(("baseline", "candidate")):
        peaks = []
        for _ in range(5):
            fixture.finished.clear()
            tracemalloc.start()
            try:
                result = await functions[index](fixture, keys, ["value"])
                peaks.append(tracemalloc.get_traced_memory()[1])
            finally:
                tracemalloc.stop()
            assert result == expected
        report[label] = {"p50_ms": median(samples[index]), "p95_ms": sorted(samples[index])[22],
                         "peak_python_bytes": median(peaks)}
    return report


async def main():
    report = {}
    for width in (64, 512):
        for skewed in (False, True):
            report[f"{width}-skewed-{skewed}"] = await measure(width, skewed)
    print(json.dumps(report, indent=2))


asyncio.run(main())