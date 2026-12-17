"""Measure the Feast writer's stored timestamp lookup stage."""
import json
from statistics import median
from time import perf_counter_ns
import tracemalloc

from google.protobuf.timestamp_pb2 import Timestamp
from feast_temporalstore_command.client import decode_bytes
from feast_temporalstore_command.online_store import TemporalStoreCommandOnlineStore

keys = list(map(str, range(8192)))


class Client:
    def __init__(self, timestamps):
        self.timestamps = timestamps
        self.exhausted = False

    def iter_hash_multi_get(self, keys, fields):
        assert fields == ["event"]
        for offset in range(0, len(keys), 256):
            yield from [[self.timestamps[int(key)]] for key in keys[offset:offset + 256]]
        self.exhausted = True

    def batch_hash_multi_get(self, keys, fields):
        return list(self.iter_hash_multi_get(keys, fields))


def baseline(client, keys, field, timestamps):
    reads = client.batch_hash_multi_get(keys, [field])
    for key, values in zip(keys, reads):
        raw = decode_bytes(values[0]) if values else None
        if raw is not None:
            stored = Timestamp()
            stored.ParseFromString(raw)
            timestamps[key] = stored.seconds * 1_000_000_000 + stored.nanos


def compare(same):
    stamps = [None if i % 11 == 0 else
              Timestamp(seconds=1780000000 if same else 1780000000 + i).SerializeToString()
              for i in range(len(keys))]
    stamps[1] = b""  # The empty wire timestamp is the Unix epoch.
    client = Client(stamps)
    methods = [baseline, TemporalStoreCommandOnlineStore._read_stored_timestamps]
    expected = {}
    baseline(client, keys, "event", expected)
    samples = [[], []]
    for order in ((0, 1), (1, 0)) * 20:
        for index in order:
            client.exhausted = False
            actual = {}
            start = perf_counter_ns()
            methods[index](client, keys, "event", actual)
            samples[index].append((perf_counter_ns() - start) / 1e6)
            assert client.exhausted and actual == expected
    report = {}
    for index, label in enumerate(("baseline", "candidate")):
        peaks = []
        for _ in range(5):
            actual = {}
            tracemalloc.start()
            try:
                methods[index](client, keys, "event", actual)
                peaks.append(tracemalloc.get_traced_memory()[1])
            finally:
                tracemalloc.stop()
            assert actual == expected
        report[label] = {"p50_ms": median(samples[index]),
                         "p95_ms": sorted(samples[index])[37],
                         "peak_python_bytes": median(peaks)}
    return report


print(json.dumps({"shared-timestamp": compare(True), "unique-timestamps": compare(False)}, indent=2))