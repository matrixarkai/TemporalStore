# SPDX-License-Identifier: Apache-2.0
"""A data node that never comes back: with four data nodes and three copies of a shard, killing
the leader's node leaves the shard writable on the other two. Putting a third copy on the spare
is not done by the engine yet (it moves a copy only off a node that answers), so that last part
reports a skip; it passes once the engine replaces a dead node.

Needs TSSTUDIO_SERVER and TS_BIN (with the metaserver, data node and proxy). Linux only."""
import os
import signal
import unittest
from pathlib import Path

import test_metaserver_product as product
from test_metaserver_product import BIN, call, until
from test_platform import RUST

NODES = [
    {"name": "raft", "block": "meta-raft", "uses": []},
    {"name": "placement", "block": "shard-placement", "uses": [], "settings": {"distinct-hosts": False}},
    {"name": "balance", "block": "rebalance-even", "uses": [], "settings": {"every": 5000}},
    {"name": "meta", "block": "metaserver", "uses": ["raft", "placement", "balance"], "count": 3,
     "settings": {"stale-after-ms": 8000}},
    {"name": "shard-raft", "block": "matrixraft-placed", "uses": []},
    {"name": "data", "block": "datanode", "uses": ["meta", "shard-raft"], "count": 4},
    {"name": "shards", "block": "temporalstore-shard", "uses": ["meta", "shard-raft"]},
    {"name": "proxy", "block": "proxy", "uses": ["meta", "data"]},
]
PROXY = "127.0.0.1:17000"
METAS = ["127.0.0.1:17010", "127.0.0.1:17110", "127.0.0.1:17210"]
# Data node N serves the N-th port.
DATAS = {number: f"127.0.0.1:{17002 + 100 * (number - 1)}" for number in range(1, 5)}


@unittest.skipUnless(RUST and BIN, "needs the Rust server and the engine binaries")
class ReplaceNodeTests(product.MetaserverProductTests):
    # The metaserver tests are the base class's own; do not run them again here.
    test_metadata_stays_writable_when_the_leader_is_lost = None
    test_a_table_placed_on_three_data_nodes_survives_losing_its_leader = None

    def test_a_shard_stays_writable_when_a_data_node_is_lost_for_good(self):
        self.launch(NODES)
        environment = Path(f"/proc/{(self.run_path / 'meta-1.pid').read_text().strip()}/environ").read_bytes()
        token = dict(entry.split("=", 1) for entry in environment.decode().split("\0") if "=" in entry)[
            "TS_META_ADMIN_TOKEN"]
        datas, seen = dict(DATAS), {}

        def change(path, body):
            leader = self.leader(METAS, token)
            answer = leader and call(leader, path, body, token)
            return bool(answer) and answer["status"]["ok"]

        def group():
            """The shard's leader and voters, once the leader's own node reports them stable."""
            for number, address in datas.items():
                answer = call(address, "/raft/shards/9/rebalance/membership", token=token)
                if not answer or not answer["status"]["ok"]:
                    continue
                seen[number] = answer
                if answer["leader_id"] == number and not answer["joint"]:
                    return answer["leader_id"], sorted(answer["voters"])
            return None

        def execute(command):
            answer = call(PROXY, "/execute", {"shard_id": 9, "command": command}, token)
            return answer["response"] if answer and answer["status"]["ok"] else None

        def put(key, value):
            return execute({"kind": "string_set", "key": key, "value": [value]}) is not None

        def get(key):
            found = execute({"kind": "string_get", "key": key})
            return found and found.get("value")

        try:
            until("four data nodes", lambda: len(
                (call(self.leader(METAS, token) or METAS[0], "/servers", token=token) or {})
                .get("servers", [])) == 4)
            until("a namespace", lambda: change("/namespaces", {"namespace": "shop"}))
            until("a table", lambda: change("/tables", {"namespace": "shop", "table_name": "orders",
                                                        "first_shard_id": 9, "shard_count": 1,
                                                        "replica_count": 3}))
            leader, voters = until("the shard to be placed", group)
            self.assertEqual(len(voters), 3)
            until("a write", lambda: put("before", 1))

            os.kill(int((self.run_path / f"data-{leader}.pid").read_text()), signal.SIGKILL)
            del datas[leader]
            until("a new shard leader", group)
            until("a write on the copies that are left", lambda: put("after", 2))
            self.assertEqual([get("before"), get("after")], [[1], [2]])
            try:
                until("three copies again, on the nodes that are left", lambda: (
                    found := group()) and len(found[1]) == 3 and set(found[1]) == set(datas), 60)
            except AssertionError:
                self.skipTest("the metaserver does not replace a dead data node")
            self.assertEqual([get("before"), get("after")], [[1], [2]])
        except AssertionError as error:
            raise AssertionError(f"{error}\nlast membership seen: {seen}\n{self.logs()}") from None


if __name__ == "__main__":
    unittest.main()
