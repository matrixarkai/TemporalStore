# SPDX-License-Identifier: Apache-2.0
"""A metadata partition splits and moves while in use: two three-copy metaserver groups, a writer
that never stops, a split that is interrupted twice by killing a leader, and every acknowledged
write still there afterwards.

Needs TSSTUDIO_SERVER and TS_BIN (with matrixark_rust_metaserver). Linux only."""
import json
import os
import signal
import threading
import time
import unittest

import split_documents
import test_metaserver_product as product
from test_metaserver_product import BIN, until
from test_platform import RUST

NODES = [
    {"name": "raft-a", "block": "meta-raft", "uses": []},
    {"name": "a", "block": "metaserver", "uses": ["raft-a"], "count": 3},
    {"name": "raft-b", "block": "meta-raft", "uses": []},
    {"name": "b", "block": "metaserver", "uses": ["raft-b"], "count": 3},
]
NAMES = ["app-1", "app-2", "zoo-1", "zoo-2"]


@unittest.skipUnless(RUST and BIN, "needs the Rust server and the engine binaries")
class PartitionTests(product.MetaserverProductTests):
    # The metaserver tests are the base class's own; do not run them again here.
    test_metadata_stays_writable_when_the_leader_is_lost = None
    test_a_table_placed_on_three_data_nodes_survives_losing_its_leader = None

    def addresses(self, node):
        """The ports Studio gave a node's copies, read from the launch file."""
        lines = (self.run_path / "launch.sh").read_text().splitlines()
        return [f"127.0.0.1:{line.split()[2]}" for line in lines
                if line.startswith("start ") and line.split()[1].rsplit("-", 1)[0] == node]

    def kill_leader(self, group, node):
        leader = group.call("/meta/raft/leader")["addr"]
        number = self.addresses(node).index(leader) + 1
        os.kill(int((self.run_path / f"{node}-{number}.pid").read_text()), signal.SIGKILL)

    def test_a_partition_splits_while_a_writer_keeps_writing(self):
        self.launch(NODES)
        a = split_documents.Group(self.addresses("a"))
        b = split_documents.Group(self.addresses("b"))
        acknowledged = {name: 0 for name in NAMES}
        stop = threading.Event()
        failures = []

        def owner(name):
            held = a.read()[1].get(split_documents.MAP)
            if not held:
                return a
            ranges = json.loads(held["body"])["ranges"]
            chosen = [r for r in ranges if name >= r["from"]][-1]
            return a if chosen["group"] == a.addresses else b

        def write():
            counter = 0
            try:
                while not stop.is_set():
                    counter += 1
                    name = NAMES[counter % len(NAMES)]
                    group = owner(name)
                    found = group.read()[1].get(name)
                    status = group.put(name, str(counter), found["version"] if found else 0)
                    if status["ok"]:
                        acknowledged[name] = counter
                    time.sleep(0.02)
            except Exception as error:  # reported by the test's thread
                failures.append(repr(error))

        writer = threading.Thread(target=write, daemon=True)
        try:
            until("both groups", lambda: a.read() and b.read())
            writer.start()
            until("every name to be written", lambda: all(acknowledged.values()))

            split_documents.split(a, b, "m", stop_after="seal")
            self.kill_leader(a, "a")
            split_documents.split(a, b, "m", stop_after="copy")
            self.kill_leader(b, "b")
            split_documents.split(a, b, "m")

            moved = dict(acknowledged)
            until("writes to both halves after the move",
                  lambda: all(acknowledged[name] > moved[name] for name in NAMES))
            stop.set()
            writer.join(60)
            self.assertEqual(failures, [])

            for name in NAMES:
                holder, other = (b, a) if name >= "m" else (a, b)
                self.assertGreaterEqual(int(holder.read()[1][name]["body"]), acknowledged[name], name)
                self.assertNotIn(name, other.read()[1])
                self.assertEqual(other.put(name, "0", 0)["code"], "wrong_partition")
        except (AssertionError, RuntimeError) as error:
            raise AssertionError(f"{error}\n{failures}\n{self.logs()}") from None
        finally:
            stop.set()


if __name__ == "__main__":
    unittest.main()
