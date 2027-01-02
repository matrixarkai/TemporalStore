# SPDX-License-Identifier: Apache-2.0
"""The metadata is lost and brought back from a backup: take `GET /meta/snapshot`, stop every
metaserver and delete its store, start them empty, and send the snapshot to `POST /meta/snapshot`.
Data nodes and the proxy keep running throughout.

Needs TSSTUDIO_SERVER and TS_BIN (with the metaserver, data node and proxy). Linux only."""
import os
import shutil
import signal
import subprocess
import time
import unittest
from pathlib import Path

import test_metaserver_product as product
import test_temporalstore_graph as graph
from test_metaserver_product import BIN, call, until
from test_platform import RUST

METAS = ["meta-1", "meta-2", "meta-3"]


@unittest.skipUnless(RUST and BIN, "needs the Rust server and the engine binaries")
class RestoreTests(product.MetaserverProductTests):
    # The metaserver tests are the base class's own; do not run them again here.
    test_metadata_stays_writable_when_the_leader_is_lost = None
    test_a_table_placed_on_three_data_nodes_survives_losing_its_leader = None

    def stop_and_forget(self, name):
        """Stop one metaserver, delete its store, and return what is needed to start it again."""
        pid = int((self.run_path / f"{name}.pid").read_text())
        proc = Path(f"/proc/{pid}")
        arguments = [part.decode() for part in (proc / "cmdline").read_bytes().split(b"\0") if part]
        environment = dict(entry.split("=", 1) for entry in
                           (proc / "environ").read_bytes().decode().split("\0") if "=" in entry)
        directory = os.readlink(proc / "cwd")
        os.kill(pid, signal.SIGKILL)
        deadline = time.monotonic() + 15
        while proc.exists() and (proc / "cmdline").read_bytes():
            self.assertLess(time.monotonic(), deadline, f"{name} did not stop")
            time.sleep(0.1)
        store = Path(environment["TS_META_RAFT_STORE_DIR"])
        if not store.is_absolute():
            store = Path(directory) / store
        shutil.rmtree(store)
        return name, arguments, environment, directory

    def start(self, name, arguments, environment, directory):
        with (self.run_path / f"{name}.log").open("a") as log:
            process = subprocess.Popen(arguments, env=environment, cwd=directory, stdout=log,
                                       stderr=subprocess.STDOUT)
        (self.run_path / f"{name}.pid").write_text(str(process.pid))
        self.addCleanup(process.wait, 10)
        self.addCleanup(process.kill)

    def test_metadata_comes_back_from_a_backup(self):
        self.launch(graph.NODES)
        environment = Path(f"/proc/{(self.run_path / 'meta-1.pid').read_text().strip()}/environ").read_bytes()
        token = dict(entry.split("=", 1) for entry in environment.decode().split("\0") if "=" in entry)[
            "TS_META_ADMIN_TOKEN"]

        def ask(path, body=None):
            leader = self.leader(graph.METAS, token)
            answer = leader and call(leader, path, body, token)
            return answer if answer and answer["status"]["ok"] else None

        def execute(command):
            answer = call(graph.PROXY, "/execute", {"shard_id": 9, "command": command}, token)
            return answer["response"] if answer and answer["status"]["ok"] else None

        def get(key):
            found = execute({"kind": "string_get", "key": key})
            return found and found.get("value")

        def held():
            """What a backup has to bring back."""
            namespaces, tables, documents = ask("/namespaces"), ask("/tables"), ask("/meta/documents")
            if not (namespaces and tables and documents):
                return None
            return (sorted(found["namespace"] for found in namespaces["namespaces"]),
                    sorted((t["namespace"], t["table_name"], t["first_shard_id"], t["shard_count"])
                           for t in tables["tables"]),
                    documents["documents"])

        try:
            until("three data nodes", lambda: len((ask("/servers") or {}).get("servers", [])) == 3)
            until("a namespace", lambda: ask("/namespaces", {"namespace": "shop"}))
            until("a table", lambda: ask("/tables", {"namespace": "shop", "table_name": "orders",
                                                     "first_shard_id": 9, "shard_count": 1,
                                                     "replica_count": 3}))
            until("a document", lambda: ask("/meta/documents",
                                            {"name": "notes", "body": "kept", "if_version": 0}))
            until("a write", lambda: execute({"kind": "string_set", "key": "before", "value": [1]}) is not None)
            before = held()
            backup = until("a backup", lambda: ask("/meta/snapshot"))["snapshot"]

            stopped = [self.stop_and_forget(name) for name in METAS]
            for process in stopped:
                self.start(*process)
            until("an empty metaserver group", lambda: (ask("/namespaces") or {}).get("namespaces") == [], 90)

            until("the backup to be accepted", lambda: ask("/meta/snapshot", backup))
            until("the same namespaces, tables and documents", lambda: held() == before)
            until("three data nodes again", lambda: len((ask("/servers") or {}).get("servers", [])) == 3)
            until("the value written before", lambda: get("before") == [1])
            until("a new write", lambda: execute({"kind": "string_set", "key": "after", "value": [2]}) is not None)
            self.assertEqual(get("after"), [2])
            # Metadata takes changes again.
            until("a second table", lambda: ask("/tables", {"namespace": "shop", "table_name": "carts",
                                                            "first_shard_id": 20, "shard_count": 1,
                                                            "replica_count": 3}))
        except AssertionError as error:
            raise AssertionError(f"{error}\n{self.logs()}") from None


if __name__ == "__main__":
    unittest.main()
