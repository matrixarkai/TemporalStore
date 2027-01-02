# SPDX-License-Identifier: Apache-2.0
"""Every process of the TemporalStore graph is killed at once and started again from the same
launch file: the metadata and the acknowledged writes are still there.

Needs TSSTUDIO_SERVER and TS_BIN (with the metaserver, data node and proxy). Linux only."""
import os
import subprocess
import time
import unittest
from pathlib import Path

import test_metaserver_product as product
import test_temporalstore_graph as graph
from test_metaserver_product import BIN, call, until
from test_platform import RUST


@unittest.skipUnless(RUST and BIN, "needs the Rust server and the engine binaries")
class RestartTests(product.MetaserverProductTests):
    # The metaserver tests are the base class's own; do not run them again here.
    test_metadata_stays_writable_when_the_leader_is_lost = None
    test_a_table_placed_on_three_data_nodes_survives_losing_its_leader = None

    def start_again(self):
        output = self.run_path / "launch-again.out"
        with output.open("w") as out:
            done = subprocess.run(["bash", str(self.run_path / "launch.sh")], stdout=out,
                                  stderr=subprocess.STDOUT, timeout=300,
                                  env=dict(os.environ, RUN=str(self.run_path), TS_BIN=os.path.abspath(BIN)))
        self.assertEqual(done.returncode, 0, output.read_text() + self.logs())

    def token(self):
        environment = Path(f"/proc/{(self.run_path / 'meta-1.pid').read_text().strip()}/environ").read_bytes()
        return dict(entry.split("=", 1) for entry in environment.decode().split("\0") if "=" in entry)[
            "TS_META_ADMIN_TOKEN"]

    def test_the_cluster_comes_back_with_its_data(self):
        self.launch(graph.NODES)
        token = [self.token()]

        def leader():
            return self.leader(graph.METAS, token[0])

        def change(path, body):
            found = leader()
            answer = found and call(found, path, body, token[0])
            return bool(answer) and answer["status"]["ok"]

        def execute(command):
            answer = call(graph.PROXY, "/execute", {"shard_id": 9, "command": command}, token[0])
            return answer["response"] if answer and answer["status"]["ok"] else None

        def get(key):
            found = execute({"kind": "string_get", "key": key})
            return found and found.get("value")

        def nodes():
            found = leader()
            return len((call(found, "/servers", token=token[0]) or {}).get("servers", [])) if found else 0

        try:
            until("three data nodes", lambda: nodes() == 3)
            until("a namespace", lambda: change("/namespaces", {"namespace": "shop"}))
            until("a table", lambda: change("/tables", {"namespace": "shop", "table_name": "orders",
                                                        "first_shard_id": 9, "shard_count": 1,
                                                        "replica_count": 3}))
            written = {f"k{i}": [i] for i in range(20)}
            for key, value in written.items():
                until(f"a write of {key}",
                      lambda: execute({"kind": "string_set", "key": key, "value": value}) is not None)

            self.stop()
            time.sleep(2)
            self.start_again()
            token[0] = self.token()

            until("a metaserver leader again", leader)
            self.assertIn("shop", {row["namespace"] for row in
                                   call(leader(), "/namespaces", token=token[0])["namespaces"]})
            for key, value in written.items():
                until(f"{key} to be readable again", lambda: get(key) == value, 120)
            until("a write after the restart",
                  lambda: execute({"kind": "string_set", "key": "after", "value": [1]}) is not None)
        except AssertionError as error:
            raise AssertionError(f"{error}\n{self.logs()}") from None


if __name__ == "__main__":
    unittest.main()
