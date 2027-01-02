# SPDX-License-Identifier: Apache-2.0
"""What three metaservers do at a base size and at ten times it: how long a heartbeat and a table
lookup take, the leader's memory and the size of a backup. Data nodes are only registered
addresses that send heartbeats; nothing is stored on them. The numbers are printed, one line per
size; the bounds asserted are loose, to catch a collapse and not a slow machine.

Needs TSSTUDIO_SERVER and TS_BIN (with the metaserver). Linux only."""
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import test_metaserver_product as product
from test_metaserver_product import BIN, call, until
from test_platform import RUST

NODES = [
    {"name": "raft", "block": "meta-raft", "uses": []},
    {"name": "placement", "block": "shard-placement", "uses": [], "settings": {"distinct-hosts": False}},
    {"name": "meta", "block": "metaserver", "uses": ["raft", "placement"], "count": 3,
     "settings": {"stale-after-ms": 600000}},
]
METAS = ["127.0.0.1:17010", "127.0.0.1:17110", "127.0.0.1:17210"]
# (data nodes, shards); each shard has three copies.
SIZES = [(30, 300), (300, 3000)]
PER_TABLE = 100


def percentile(values, share):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(share * len(ordered)))]


def serving(shard, leader):
    """One shard as a data node reports it; the metaserver wants every field."""
    entry = dict.fromkeys(
        ("worker_index", "worker_threads", "load_version", "start_routing_bucket", "end_routing_bucket",
         "total_records", "storage_bytes", "cache_memory_bytes", "block_store_bytes_written", "wal_sequence",
         "dirty_object_count", "dirty_bucket_count"), 0)
    entry.update(shard_id=shard + 1, serving_state="serving", loaded=True, readonly=False, shard_uri="",
                 table_name=f"t{shard // PER_TABLE}",
                 raft_role={"term": 1, "is_leader": leader, "is_learner": False})
    return entry


@unittest.skipUnless(RUST and BIN, "needs the Rust server and the engine binaries")
class LoadTests(product.MetaserverProductTests):
    # The metaserver tests are the base class's own; do not run them again here.
    test_metadata_stays_writable_when_the_leader_is_lost = None
    test_a_table_placed_on_three_data_nodes_survives_losing_its_leader = None

    def test_latency_and_memory_at_ten_times_the_size(self):
        self.launch(NODES)
        environment = Path(f"/proc/{(self.run_path / 'meta-1.pid').read_text().strip()}/environ").read_bytes()
        token = dict(entry.split("=", 1) for entry in environment.decode().split("\0") if "=" in entry)[
            "TS_META_ADMIN_TOKEN"]

        def address(number):
            return f"127.0.0.1:{20000 + number}"

        def memory(leader):
            name = f"meta-{METAS.index(leader) + 1}"
            status = Path(f"/proc/{(self.run_path / f'{name}.pid').read_text().strip()}/status").read_text()
            return int(status.split("VmRSS:")[1].split()[0]) // 1024

        try:
            nodes, shards = 0, 0
            for target_nodes, target_shards in SIZES:
                leader = until("a leader", lambda: self.leader(METAS, token))

                def send(path, body=None):
                    started = time.monotonic()
                    answer = call(leader, path, body, token)
                    return (time.monotonic() - started) * 1000, answer

                def accepted(path, body):
                    answer = send(path, body)[1]
                    self.assertTrue(answer and answer["status"]["ok"], f"{path}: {answer}")

                if not nodes:
                    accepted("/namespaces", {"namespace": "load"})
                for number in range(nodes, target_nodes):
                    accepted("/servers/register", {"server_addr": address(number), "node_id": number + 1})
                while shards < target_shards:
                    accepted("/tables", {"namespace": "load", "table_name": f"t{shards // PER_TABLE}",
                                         "first_shard_id": shards + 1, "shard_count": PER_TABLE,
                                         "replica_count": 3})
                    shards += PER_TABLE
                nodes = target_nodes

                held = {number: [] for number in range(nodes)}
                for shard in range(shards):
                    for copy in range(3):
                        held[(shard + copy) % nodes].append(serving(shard, copy == 0))

                def heartbeat(number):
                    return send("/servers/heartbeat",
                                {"server_addr": address(number), "shard_states": held[number]})

                def lookup(table):
                    return send("/tables/topology", {"namespace": "load", "table_name": f"t{table}"})

                figures = {}
                with ThreadPoolExecutor(16) as pool:
                    for label, work, items in (("heartbeat", heartbeat, list(range(nodes)) * 3),
                                               ("lookup", lookup, list(range(shards // PER_TABLE)) * 10)):
                        started = time.monotonic()
                        results = list(pool.map(work, items))
                        elapsed = time.monotonic() - started
                        failed = [answer for _, answer in results if not (answer and answer["status"]["ok"])]
                        self.assertFalse(failed, f"{label}: {len(failed)} of {len(results)} failed: {failed[:2]}")
                        times = [taken for taken, _ in results]
                        figures[label] = percentile(times, 0.99)
                        print(f"load {nodes} nodes {shards} shards: {label} p50 {percentile(times, 0.5):.1f} ms "
                              f"p99 {figures[label]:.1f} ms, {len(results) / elapsed:.0f}/s", flush=True)

                elapsed, snapshot = send("/meta/snapshot")
                self.assertTrue(snapshot and snapshot["status"]["ok"], "no backup")
                print(f"load {nodes} nodes {shards} shards: leader memory {memory(leader)} MB, backup "
                      f"{len(str(snapshot['snapshot'])) // 1024} KB in {elapsed:.0f} ms", flush=True)
                # A restore is the whole of the metadata in one log entry.
                elapsed, restored = send("/meta/snapshot", snapshot["snapshot"])
                self.assertTrue(restored and restored["status"]["ok"], f"restore: {restored}")
                print(f"load {nodes} nodes {shards} shards: restore in {elapsed:.0f} ms", flush=True)
                until("changes after the restore", lambda: (call(self.leader(METAS, token) or leader, "/servers/register",
                                                           {"server_addr": address(0), "node_id": 1}, token) or {})
                      .get("status", {}).get("ok"), 60)
                for label, p99 in figures.items():
                    self.assertLess(p99, 2000, f"{label} p99 at {shards} shards")
        except AssertionError as error:
            raise AssertionError(f"{error}\n{self.logs()}") from None


if __name__ == "__main__":
    unittest.main()
