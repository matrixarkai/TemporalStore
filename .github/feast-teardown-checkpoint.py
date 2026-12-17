"""Measure physical storage writes for identical Feast materialization replays."""
from contextlib import redirect_stdout
import importlib.util
import json
import os
from pathlib import Path
from statistics import median
from types import SimpleNamespace
from datetime import datetime, timezone
from time import monotonic, perf_counter_ns, sleep
from urllib.request import Request, urlopen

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


def dump():
    request = Request(f"http://{address}/dump", data=b'{"shard_id":1}',
                      headers={"Content-Type": "application/json"}, method="POST")
    with urlopen(request, timeout=10) as response:
        task = json.load(response)
    assert task["status"]["ok"], task
    deadline = monotonic() + 45
    while monotonic() < deadline:
        with urlopen(f"http://{address}/jobs/{task['job_id']}", timeout=10) as response:
            result = json.load(response)
        assert result is not None
        if result["finished_at_ms"] is not None:
            assert result["status"]["ok"] and result["output"]["Dump"]["status"]["ok"], result
            return result["output"]["Dump"]["index_bytes"]
        sleep(0.02)
    raise TimeoutError(f"dump job {task['job_id']} failed to finish")


def diff(before, after):
    return {key: after[key] - before[key] for key in before}


entity = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
source = FileSource(path="/tmp/unused.parquet", timestamp_field="event_timestamp")
when = datetime(2026, 1, 15, tzinfo=timezone.utc)
keys = [EntityKey(join_keys=["driver_id"], entity_values=[Value(int64_val=i)])
        for i in range(2048)]

results = {}
for width in (1, 12):
    fields = [f"value_{index}" for index in range(width)]
    view = FeatureView(name="removed", entities=[entity],
                       schema=[Field(name=name, dtype=Int64) for name in fields], source=source)
    sibling = FeatureView(name="sibling", entities=[entity],
                          schema=[Field(name="kept", dtype=Int64)], source=source)
    for method in ("teardown", "update"):
        repetitions = []
        for trial in range(3):
            label = f"cleanup_{method}_{width}_{trial}"
            config = RepoConfig(project=label, provider="local", registry=f"/tmp/{label}.db",
                                entity_key_serialization_version=3, online_store={
                                    "type": "feast_temporalstore_command.TemporalStoreCommandOnlineStore",
                                    "host": hostname, "port": int(port), "shard_id": 1,
                                    "skip_dedup": True, "track_keys_for_teardown": True,
                                    "batch_teardown_tracking": True,
                                })
            store = TemporalStoreCommandOnlineStore()
            try:
                for offset in range(0, len(keys), 256):
                    chunk = keys[offset:offset + 256]
                    store.online_write_batch(config, view, [
                        (key, {name: Value(int64_val=index) for name in fields}, when, None)
                        for index, key in enumerate(chunk, offset)], None)
                    store.online_write_batch(config, sibling, [
                        (key, {"kept": Value(int64_val=index)}, when, None)
                        for index, key in enumerate(chunk, offset)], None)
                dump()
                before = counters()
                start = perf_counter_ns()
                if method == "teardown":
                    store.teardown(config, [view], [entity])
                else:
                    store.update(config, [view], [sibling], [], [entity], True)
                cleanup_ms = (perf_counter_ns() - start) / 1e6
                after_cleanup = counters()
                start = perf_counter_ns()
                index_bytes = dump()
                dump_ms = (perf_counter_ns() - start) / 1e6
                after_dump = counters()
                for offset in range(0, len(keys), 256):
                    chunk = keys[offset:offset + 256]
                    deleted = store.online_read(config, view, chunk, fields)
                    kept = store.online_read(config, sibling, chunk, ["kept"])
                    assert deleted == [(None, None)] * len(chunk)
                    assert [values["kept"].int64_val for _, values in kept] == list(
                        range(offset, offset + len(chunk)))
                repetitions.append({"cleanup_ms": cleanup_ms, "checkpoint_ms": dump_ms,
                                    "checkpoint_index_bytes": index_bytes,
                                    "before_ack_counters": diff(before, after_cleanup),
                                    "after_checkpoint_counters": diff(before, after_dump)})
            finally:
                store.close()
        results[f"{method}_{width}"] = {"rows_per_trial": len(keys),
                                       "cleanup_p50_ms": median(item["cleanup_ms"] for item in repetitions),
                                       "trials": repetitions}
print(json.dumps(results, indent=2), flush=True)