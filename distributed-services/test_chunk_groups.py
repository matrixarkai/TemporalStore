# SPDX-License-Identifier: Apache-2.0
"""Chunk groups end to end: three metaservers keep the group table and four chunk nodes keep
erasure-coded objects. A node is killed, its chunks are rebuilt elsewhere, and then a second node
is killed, which the objects survive only if the redundancy really was restored.

Needs TSSTUDIO_SERVER and TS_BIN (with matrixark_rust_metaserver and ts_chunk_node). Linux only."""
import json
import os
import signal
import unittest
import urllib.error
import urllib.request

import split_documents
import test_metaserver_product as product
from test_metaserver_product import BIN, until
from test_platform import RUST

NODES = [
    {"name": "raft", "block": "meta-raft", "uses": []},
    {"name": "meta", "block": "metaserver", "uses": ["raft"], "count": 3},
    {"name": "store", "block": "chunk-node", "uses": ["meta"], "count": 4,
     "settings": {"first-table-nodes": 4}},
    {"name": "groups", "block": "chunk-group", "uses": ["meta"]},
    # An empty second group, for the chunk nodes' documents to be split off to.
    {"name": "raft-b", "block": "meta-raft", "uses": []},
    {"name": "spare-meta", "block": "metaserver", "uses": ["raft-b"], "count": 3},
]
# Node store-N serves the N-th port.
STORES = {number: f"127.0.0.1:{17300 + 100 * (number - 1)}" for number in (1, 2, 3, 4)}


def send(address, method, path, body=None):
    """The answer's bytes, or None for anything but success."""
    request = urllib.request.Request(f"http://{address}{path}", body, method=method)
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            return response.read()
    except (OSError, urllib.error.URLError):
        return None


@unittest.skipUnless(RUST and BIN, "needs the Rust server and the engine binaries")
class ChunkGroupTests(product.MetaserverProductTests):
    # The metaserver tests are the base class's own; do not run them again here.
    test_metadata_stays_writable_when_the_leader_is_lost = None
    test_a_table_placed_on_three_data_nodes_survives_losing_its_leader = None

    def members(self, alive):
        """Every address named by any group, once the given nodes agree on the table."""
        tables = [send(STORES[n], "GET", "/table") for n in alive]
        if any(table is None for table in tables) or len(set(tables)) != 1:
            return None
        return {address for group in json.loads(tables[0])["groups"] for address in group}

    def metadata(self, node):
        """The addresses Studio gave a metaserver node's copies, read from the launch file."""
        lines = (self.run_path / "launch.sh").read_text().splitlines()
        return [f"127.0.0.1:{line.split()[2]}" for line in lines
                if line.startswith("start ") and line.split()[1].rsplit("-", 1)[0] == node]

    def test_a_lost_node_is_rebuilt_and_another_loss_is_then_survived(self):
        self.launch(NODES)
        objects = {f"object-{i}": os.urandom(1000 + 977 * i) for i in range(20)}

        def kill(number):
            os.kill(int((self.run_path / f"store-{number}.pid").read_text()), signal.SIGKILL)

        def readable(number):
            return all(send(STORES[number], "GET", f"/object/{name}") == value for name, value in objects.items())

        try:
            until("a chunk table naming all four", lambda: len(self.members(STORES) or ()) == 4)
            for name, value in objects.items():
                until(f"a write of {name}",
                      lambda: send(STORES[1], "PUT", f"/object/{name}", value) is not None)
            self.assertTrue(readable(2))

            # Move the chunk nodes' documents to the second group; the repair below must follow.
            first = split_documents.Group(self.metadata("meta"))
            second = split_documents.Group(self.metadata("spare-meta"))
            until("the second group", second.read)
            split_documents.split(first, second, "c")
            moved = second.read()[1]["chunk-table"]["version"]
            self.assertNotIn("chunk-table", first.read()[1])

            kill(4)
            self.assertTrue(readable(1), "three of the four still hold two chunks of every object")
            survivors = [1, 2, 3]
            until("the lost node to leave every group",
                  lambda: (found := self.members(survivors)) and STORES[4] not in found, 120)
            self.assertGreater(second.read()[1]["chunk-table"]["version"], moved)
            self.assertNotIn("chunk-table", first.read()[1])

            # Without the rebuild, groups that had both this node and the first would now be short.
            kill(3)
            self.assertTrue(readable(1))
            self.assertTrue(readable(2))
        except AssertionError as error:
            raise AssertionError(f"{error}\n{self.logs()}") from None


if __name__ == "__main__":
    unittest.main()
