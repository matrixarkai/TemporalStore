# SPDX-License-Identifier: Apache-2.0
"""A namespace and its data nodes move from one three-copy metaserver group to another while a
writer keeps writing: each group loses its leader part way through, every acknowledged write is
still there, and the new group notices a moved node dying.

Needs TSSTUDIO_SERVER and TS_BIN. Linux only."""
import json
import os
import signal
import threading
import time
import unittest

import move_namespaces
import test_metaserver_product as product
import test_partitions
from split_documents import Group
from test_metaserver_product import BIN, call, until
from test_platform import RUST

NODES = [
    {"name": "raft-a", "block": "meta-raft", "uses": []},
    {"name": "a", "block": "metaserver", "uses": ["raft-a"], "count": 3},
    {"name": "raft-b", "block": "meta-raft", "uses": []},
    {"name": "b", "block": "metaserver", "uses": ["raft-b"], "count": 3},
    {"name": "data", "block": "datanode", "uses": ["a"], "count": 3},
]
# Data node N serves the N-th port.
DATAS = [f"127.0.0.1:{17002 + 100 * number}" for number in range(3)]


@unittest.skipUnless(RUST and BIN, "needs the Rust server and the engine binaries")
class MoveTests(product.MetaserverProductTests):
    # The metaserver tests are the base class's own; do not run them again here.
    test_metadata_stays_writable_when_the_leader_is_lost = None
    test_a_table_placed_on_three_data_nodes_survives_losing_its_leader = None
    # Only these two helpers: importing the class by name would run its tests again here.
    addresses = test_partitions.PartitionTests.addresses
    kill_leader = test_partitions.PartitionTests.kill_leader

    def servers(self, group):
        """The group's data nodes, by address."""
        return {found["server_addr"]: found for found in group.call("/servers")["servers"]}

    def test_a_namespace_moves_while_its_data_node_keeps_serving(self):
        self.launch(NODES)
        a = Group(self.addresses("a"))
        b = Group(self.addresses("b"))
        acknowledged, failures, stop = [0], [], threading.Event()

        def execute(command):
            answer = call(DATAS[0], "/execute", {"shard_id": 1, "command": command})
            return answer["response"] if answer and answer["status"]["ok"] else None

        def write():
            counter = 0
            while not stop.is_set():
                counter += 1
                wrote = execute({"kind": "string_set", "key": f"k{counter}", "value": [counter % 256]})
                if wrote is None:
                    failures.append(counter)
                else:
                    acknowledged[0] = counter
                time.sleep(0.02)

        writer = threading.Thread(target=write, daemon=True)
        try:
            until("both groups", lambda: a.call("/namespaces") and b.call("/namespaces"))
            until("three data nodes", lambda: set(DATAS) <= set(self.servers(a)))
            for name in ("stays", "moves"):
                move_namespaces.accepted(a, "/namespaces", {"namespace": name})
            move_namespaces.accepted(a, "/tables", {"namespace": "moves", "table_name": "orders",
                                                    "first_shard_id": 1, "shard_count": 1,
                                                    "replica_count": 1})
            writer.start()
            until("writes before the move", lambda: acknowledged[0] > 10)

            def step(stop_after=None):
                move_namespaces.move(a, b, ["moves"], DATAS, stop_after=stop_after)

            step("mute")
            self.kill_leader(a, "a")
            step("install")
            self.kill_leader(b, "b")
            step("release")
            step()

            self.assertEqual(move_namespaces.namespaces_of(a), {"stays"})
            self.assertEqual(move_namespaces.namespaces_of(b), {"moves"})
            self.assertEqual(self.servers(a), {})
            table = {"namespace": "moves", "table_name": "orders"}
            self.assertTrue(b.call("/tables/topology", table)["status"]["ok"])
            # Each node has been sent to the new group and is reporting to it.
            beat = {address: found["last_heartbeat_ms"] for address, found in self.servers(b).items()}
            self.assertEqual(set(beat), set(DATAS))
            until("every node to report to the new group", lambda: all(
                found["last_heartbeat_ms"] > beat[address] for address, found in self.servers(b).items()))

            moved = acknowledged[0]
            until("writes after the move", lambda: acknowledged[0] > moved + 10)
            stop.set()
            writer.join(60)
            self.assertEqual(failures, [], "the data node never stopped serving")
            for counter in range(1, acknowledged[0] + 1):
                found = execute({"kind": "string_get", "key": f"k{counter}"})
                self.assertEqual(found.get("value"), [counter % 256], counter)

            os.kill(int((self.run_path / "data-2.pid").read_text()), signal.SIGKILL)
            until("the new group to freeze the lost node",
                  lambda: json.dumps(self.servers(b)[DATAS[1]]["state"]).lower() == '"frozen"', 150)
        except (AssertionError, RuntimeError) as error:
            raise AssertionError(f"{error}\n{self.logs()}") from None
        finally:
            stop.set()


if __name__ == "__main__":
    unittest.main()
