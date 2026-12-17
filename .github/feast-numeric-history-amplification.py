"""Measure physical storage writes for identical Feast materialization replays."""
from contextlib import redirect_stdout
import importlib.util
import json
import os
from pathlib import Path
from statistics import median
from types import SimpleNamespace
from datetime import datetime, timedelta, timezone
from time import perf_counter_ns
from urllib.request import urlopen

from feast import Entity, FeatureView, Field, FileSource, RepoConfig
from feast.protos.feast.types.EntityKey_pb2 import EntityKey
from feast.protos.feast.types.Value_pb2 import Value
from feast.types import Int64
from feast.value_type import ValueType
from feast_temporalstore_command import TemporalStoreCommandOnlineStore

address = os.environ["TS_SERVER_BIND_ADDR"]
hostname, port = address.split(":")
spec = importlib.util.spec_from_file_location(
    "bench_feature_serving",
    Path("integrations/feast/benchmarks/bench_feature_serving.py"),
)
reference = importlib.util.module_from_spec(spec)
# The fixture reuses the harness's durability write and readback.
import sys
sys.modules[spec.name] = reference
spec.loader.exec_module(reference)
with redirect_stdout(sys.stderr):
    reference.set_temporalstore_durability(SimpleNamespace(temporalstore=address, shard_id=1), False)


def counters():
    with urlopen(f"http://{address}/get_stats/1", timeout=10) as response:
        result = json.load(response)
    assert result["status"]["ok"]
    shard = result["stats"]
    assert shard["loaded"]
    return {
        "wal_bytes": shard["write_ahead_log"]["bytes_written"],
        "wal_entries": shard["write_ahead_log"]["writes"],
        "block_physical_bytes": shard["storage"]["bytes_written"],
        "block_logical_bytes": shard["storage"]["logical_bytes_written"],
    }


entity = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
view = FeatureView(name="history", entities=[entity], schema=[Field(name="amount", dtype=Int64)],
                   source=FileSource(path="/tmp/unused.parquet", timestamp_field="event_timestamp"))
when = datetime(2026, 1, 15, tzinfo=timezone.utc)
entities, events = 128, 64
keys = [EntityKey(join_keys=["driver_id"], entity_values=[Value(int64_val=i)])
        for i in range(entities)]
offered = [
    (key, {"amount": Value(int64_val=i + j)}, when + timedelta(seconds=j), None)
    for j in range(events) for i, key in enumerate(keys)
]
chunks = [offered[start:start + 256] for start in range(0, len(offered), 256)]
start_ms = int(when.timestamp()) * 1000
end_ms = start_ms + events * 1000
offered_value_bytes = sum(row["amount"].ByteSize() for _, row, _, _ in offered)


def summarize(samples):
    return {"p50_ms": median(samples), "p95_ms": sorted(samples)[int((len(samples) - 1) * 0.95)]}


result = {}
for pair, conditions in enumerate(((False, True), (True, False))):
    for compact in conditions:
        label = f"history_{pair}_compact_{str(compact).lower()}"
        config = RepoConfig(project=label, provider="local", registry=f"/tmp/{label}.db",
                            entity_key_serialization_version=3, online_store={
                                "type": "feast_temporalstore_command.TemporalStoreCommandOnlineStore",
                                "host": hostname, "port": int(port), "shard_id": 1,
                                "skip_dedup": True, "write_feature_history": True,
                                "compact_numeric_history": compact,
                            })
        store = TemporalStoreCommandOnlineStore()
        try:
            writes = []
            before = counters()
            for chunk in chunks:
                start = perf_counter_ns()
                store.online_write_batch(config, view, chunk, None)
                writes.append((perf_counter_ns() - start) / 1e6)
            after = counters()
            delta = {key: after[key] - before[key] for key in before}
            assert all(value >= 0 for value in delta.values())
            queries = [(key, "amount", start_ms, end_ms, "sum", None) for key in keys]
            expected = [events * i + events * (events - 1) // 2 for i in range(entities)]
            reads = []
            for _ in range(20):
                start = perf_counter_ns()
                values = store.query_feature_aggregates(config, view, queries)
                reads.append((perf_counter_ns() - start) / 1e6)
                assert values == expected
            counts = store.query_feature_aggregates(config, view, [
                (key, "amount", start_ms, end_ms, "count", None) for key in keys])
            assert counts == [events] * entities
            result[label] = {**delta, "offered_value_bytes": offered_value_bytes,
                             "logical_history_points": len(offered), "write_batch": summarize(writes),
                             "sum_batch": summarize(reads),
                             "wal_and_block_bytes_per_offered_value_byte":
                                 (delta["wal_bytes"] + delta["block_physical_bytes"]) / offered_value_bytes}
        finally:
            store.close()

print(json.dumps(result, indent=2), flush=True)
assert all(arm["wal_bytes"] + arm["block_physical_bytes"] > 0 for arm in result.values())