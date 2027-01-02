# SPDX-License-Identifier: Apache-2.0
"""TemporalStore as one distributed graph: three metaservers, a table shard placed on three data
nodes, and a proxy in front. A client that only talks to the proxy keeps writing after the shard
leader and then the metaserver leader are killed.

Needs TSSTUDIO_SERVER and TS_BIN (with the metaserver, data node and proxy). Linux only."""
import os
import signal
import unittest
from pathlib import Path

import test_metaserver_product as product
from test_metaserver_product import BIN, call, until
from test_platform import RUST

NODES = product.PLACED + [{"name": "proxy", "block": "proxy", "uses": ["meta", "data"]}]
PROXY = "127.0.0.1:17000"
METAS = ["127.0.0.1:17010", "127.0.0.1:17110", "127.0.0.1:17210"]
# Data node N serves the N-th port.
DATAS = {number: f"127.0.0.1:{17002 + 100 * (number - 1)}" for number in (1, 2, 3)}


@unittest.skipUnless(RUST and BIN, "needs the Rust server and the engine binaries")
class TemporalStoreGraphTests(product.MetaserverProductTests):
    # The metaserver tests are the base class's own; do not run them again here.
    test_metadata_stays_writable_when_the_leader_is_lost = None
    test_a_table_placed_on_three_data_nodes_survives_losing_its_leader = None

    def test_writes_through_the_proxy_survive_losing_leaders(self):
        self.launch(NODES)
        environment = Path(f"/proc/{(self.run_path / 'meta-1.pid').read_text().strip()}/environ").read_bytes()
        token = dict(entry.split("=", 1) for entry in environment.decode().split("\0") if "=" in entry)[
            "TS_META_ADMIN_TOKEN"]
        metas, datas = list(METAS), dict(DATAS)

        def change(path, body):
            leader = self.leader(metas, token)
            answer = leader and call(leader, path, body, token)
            return bool(answer) and answer["status"]["ok"]

        def group_leader():
            seen = [call(address, "/raft/shards/9/rebalance/membership", token=token)
                    for address in datas.values()]
            leaders = {answer.get("leader_id") for answer in seen if answer}
            return leaders.pop() if len(leaders) == 1 and leaders <= set(datas) else None

        def execute(command):
            answer = call(PROXY, "/execute", {"shard_id": 9, "command": command}, token)
            return answer["response"] if answer and answer["status"]["ok"] else None

        def put(key, value):
            return execute({"kind": "string_set", "key": key, "value": [value]}) is not None

        def get(key):
            found = execute({"kind": "string_get", "key": key})
            return found and found.get("value")

        def kill(name):
            os.kill(int((self.run_path / f"{name}.pid").read_text()), signal.SIGKILL)

        try:
            until("a metaserver leader", lambda: self.leader(metas, token))
            until("three data nodes", lambda: len(
                (call(self.leader(metas, token) or metas[0], "/servers", token=token) or {})
                .get("servers", [])) == 3)
            until("a namespace", lambda: change("/namespaces", {"namespace": "shop"}))
            until("a table", lambda: change("/tables", {"namespace": "shop", "table_name": "orders",
                                                        "first_shard_id": 9, "shard_count": 1,
                                                        "replica_count": 3}))
            first = until("the shard to be placed", group_leader)
            until("a write through the proxy", lambda: put("before", 1))
            self.assertEqual(get("before"), [1])

            kill(f"data-{first}")
            del datas[first]
            until("a new shard leader", group_leader)
            until("a write after the shard leader is lost", lambda: put("after-shard", 2))
            self.assertEqual(get("before"), [1])

            lost = until("a metaserver leader", lambda: self.leader(metas, token))
            kill(f"meta-{metas.index(lost) + 1}")
            # Names follow the original order, so look the next one up before shortening the list.
            metas.remove(lost)
            until("a new metaserver leader", lambda: self.leader(metas, token))
            until("a write after the metaserver leader is lost", lambda: put("after-meta", 3))
            self.assertEqual([get("before"), get("after-shard"), get("after-meta")], [[1], [2], [3]])
        except AssertionError as error:
            raise AssertionError(f"{error}\n{self.logs()}") from None


if __name__ == "__main__":
    unittest.main()
