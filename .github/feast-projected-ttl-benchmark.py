"""Compare Feast's normal renderer against the optimized raw projection."""
from datetime import datetime, timedelta, timezone
import json
from statistics import median
from time import perf_counter_ns
import tracemalloc
from types import SimpleNamespace

from feast import utils
from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
from feast.protos.feast.types.Value_pb2 import Value
from google.protobuf.timestamp_pb2 import Timestamp

from feast_temporalstore_command.online_store import TemporalStoreCommandOnlineStore
from feast_temporalstore_command.projected_response import populate_projected_response


def measure(width, ttl):
    table = SimpleNamespace(name="bench", ttl=ttl, projection=SimpleNamespace(
        name="bench", name_alias=None, name_to_use=lambda: "bench",
    ))
    names = [f"feature_{i}" for i in range(width)]
    fields = [*names, "_ts"]
    positions = list(range(len(fields)))
    indexes = [[i] for i in range(512)]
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

    def baseline():
        response = GetOnlineFeaturesResponse()
        decoded = [TemporalStoreCommandOnlineStore._decode_online_response(row, fields, names) for row in rows]
        utils._populate_response_from_feature_data(names, decoded, indexes, response, False, table, len(rows))
        return response

    def candidate():
        response = GetOnlineFeaturesResponse()
        populate_projected_response(rows, positions, names, indexes, response, False, table, len(rows))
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