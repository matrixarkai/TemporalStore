# SPDX-License-Identifier: Apache-2.0
"""MatrixObject in a Studio graph, beside the metaserver: Studio writes the launch file, a real
cluster starts from it, and objects stay readable and writable after a chunk server is killed.

Needs TSSTUDIO_SERVER and TS_BIN (with the metaserver, the MatrixObject programs and
matrixobject_cluster). Linux only."""
import os
import signal
import unittest
import urllib.error
import urllib.request
from pathlib import Path

import test_metaserver_product as product
from test_metaserver_product import BIN, until
from test_platform import RUST

NODES = [
    {"name": "raft", "block": "meta-raft", "uses": []},
    {"name": "meta", "block": "metaserver", "uses": ["raft"], "count": 3},
    {"name": "objects", "block": "matrixobject-cluster", "uses": []},
]
GATEWAY = "127.0.0.1:19400"


def send(method, path, body=None):
    """The answer's bytes, or None for anything but success."""
    request = urllib.request.Request(f"http://{GATEWAY}{path}", body, method=method)
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            return response.read()
    except (OSError, urllib.error.URLError):
        return None


@unittest.skipUnless(RUST and BIN and Path(BIN or "", "matrixobject_cluster").exists(),
                     "needs the Rust server, the engine binaries and MatrixObject")
class MatrixObjectTests(product.MetaserverProductTests):
    # The metaserver tests are the base class's own; do not run them again here.
    test_metadata_stays_writable_when_the_leader_is_lost = None
    test_a_table_placed_on_three_data_nodes_survives_losing_its_leader = None

    def stop(self):
        # The block's own processes first: killing its script would leave them running.
        for pid_file in self.run_path.glob("*/*.pid"):
            try:
                os.kill(int(pid_file.read_text()), signal.SIGKILL)
            except (ProcessLookupError, ValueError):
                pass
        super().stop()

    def logs(self):
        own = "\n".join(f"--- {path.name}\n{path.read_text(errors='replace')[-3000:]}"
                        for path in sorted(self.run_path.glob("*/*.log")))
        return super().logs() + "\n" + own

    def test_objects_survive_losing_a_chunk_server(self):
        self.launch(NODES)
        objects = {f"object-{i}": os.urandom(1000 + 40000 * i) for i in range(6)}

        def readable():
            return all(send("GET", f"/studio/{name}") == value for name, value in objects.items())

        try:
            for name, value in objects.items():
                until(f"a write of {name}", lambda: send("PUT", f"/studio/{name}", value) is not None)
            self.assertTrue(readable())

            os.kill(int(next(self.run_path.glob("*/chunk3.pid")).read_text()), signal.SIGKILL)
            until("reads from the two that are left", readable)
            objects["after"] = os.urandom(5000)
            until("a write with one chunk server lost",
                  lambda: send("PUT", "/studio/after", objects["after"]) is not None)
            self.assertTrue(readable())
        except AssertionError as error:
            raise AssertionError(f"{error}\n{self.logs()}") from None


if __name__ == "__main__":
    unittest.main()
