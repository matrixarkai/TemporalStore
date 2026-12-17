"""Measure physical storage writes for identical Feast materialization replays."""
from contextlib import redirect_stdout
import importlib.util
import json
import os
from pathlib import Path
from statistics import median
from types import SimpleNamespace
from datetime import datetime, timezone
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
fields = [f"field_{i}" for i in range(12)]
view = FeatureView(name="replay", entities=[entity], schema=[Field(name=name, dtype=Int64)
                   for name in fields], source=FileSource(path="/tmp/unused.parquet",
                                                          timestamp_field="event_timestamp"))
when = datetime(2026, 1, 15, tzinfo=timezone.utc)
data = [
    (EntityKey(join_keys=["driver_id"], entity_values=[Value(int64_val=i)]),
     {field: Value(int64_val=i * 20 + j) for j, field in enumerate(fields)}, when, None)
    for i in range(1024)
]
chunks = [data[start:start + 256] for start in range(0, len(data), 256)]
passes = 8
offered_value_bytes = passes * sum(value.ByteSize() for _, row, _, _ in data for value in row.values())

result = {}
# Reverse the order for the second pair and give each arm its own keys.
for iteration, conditions in enumerate(((False, True), (True, False))):
    for skip_dedup in conditions:
        label = f"pair_{iteration}_timestamp_guard_{not skip_dedup}"
        config = RepoConfig(project=label.lower(), provider="local",
                            registry=f"/tmp/{label}.db", entity_key_serialization_version=3,
                            online_store={
                                 "type": "feast_temporalstore_command.TemporalStoreCommandOnlineStore",
                                 "host": hostname, "port": int(port), "shard_id": 1,
                                 "skip_dedup": skip_dedup,
                                 "adaptive_timestamp_prefetch": False,
                            })
        store = TemporalStoreCommandOnlineStore()
        try:
            fresh = counters()
            for chunk in chunks:
                store.online_write_batch(config, view, chunk, None)
            before = counters()
            latencies = []
            for _ in range(passes):
                for chunk in chunks:
                    start = perf_counter_ns()
                    store.online_write_batch(config, view, chunk, None)
                    latencies.append((perf_counter_ns() - start) / 1e6)
            after = counters()
            sampled = data[::127]
            readback = store.online_read(config, view, [row[0] for row in sampled], fields)
            assert len(readback) == len(sampled)
            for (event, values), (_, expected, _, _) in zip(readback, sampled):
                assert event == when.replace(tzinfo=None) and values == expected
            delta = {key: after[key] - before[key] for key in before}
            assert all(amount >= 0 for amount in delta.values())
            result[label] = {**delta, "offered_value_bytes": offered_value_bytes,
                             "rows_replayed": passes * len(data), "batch_p50_ms": median(latencies),
                             "fresh_write_control": {key: before[key] - fresh[key] for key in fresh},
                             "wal_and_block_bytes_per_offered_value_byte":
                                 (delta["wal_bytes"] + delta["block_physical_bytes"]) / offered_value_bytes}
        finally:
            store.close()
print(json.dumps(result, indent=2), flush=True)
for entry in result.values():
    assert any(entry["fresh_write_control"][key] > 0
               for key in ("wal_bytes", "block_physical_bytes")), "fresh write counters never moved"