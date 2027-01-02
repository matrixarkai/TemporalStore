# SPDX-License-Identifier: Apache-2.0
"""The metaserver product, end to end: Studio writes the launch file, three real metaservers start
from it, and the metadata stays writable after the leader is killed.

Needs TSSTUDIO_SERVER and TS_BIN (a directory with matrixark_rust_metaserver and
matrixark_rust_datanode). Linux only."""
import json
import os
import signal
import subprocess
import tempfile
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from test_platform import RUST
from test_tenancy import Base

BIN = os.environ.get("TS_BIN")
NODES = [
    {"name": "raft", "block": "meta-raft", "uses": []},
    {"name": "meta", "block": "metaserver", "uses": ["raft"], "count": 3},
    {"name": "data", "block": "datanode", "uses": ["meta"]},
]


PLACED = [
    {"name": "raft", "block": "meta-raft", "uses": []},
    # Every process here is on one machine.
    {"name": "placement", "block": "shard-placement", "uses": [], "settings": {"distinct-hosts": False}},
    {"name": "meta", "block": "metaserver", "uses": ["raft", "placement"], "count": 3},
    {"name": "shard-raft", "block": "matrixraft-placed", "uses": []},
    {"name": "data", "block": "datanode", "uses": ["meta", "shard-raft"], "count": 3},
    {"name": "shards", "block": "temporalstore-shard", "uses": ["meta", "shard-raft"]},
]


def call(address, path, body=None, token=None):
    """One request to a server, or None when it does not answer."""
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(f"http://{address}{path}",
                                     None if body is None else json.dumps(body).encode(), headers)
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            return json.load(response)
    except (OSError, urllib.error.URLError, ValueError):
        return None


def until(what, probe, seconds=60):
    deadline = time.monotonic() + seconds
    while True:
        found = probe()
        if found:
            return found
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        time.sleep(0.5)


@unittest.skipUnless(RUST and BIN, "needs the Rust server and the engine binaries")
class MetaserverProductTests(Base):
    def setUp(self):
        super().setUp()
        self.run_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.run_directory.cleanup)
        self.run_path = Path(self.run_directory.name)
        self.addCleanup(self.stop)

    def stop(self):
        for pid_file in self.run_path.glob("*.pid"):
            try:
                os.kill(int(pid_file.read_text()), signal.SIGKILL)
            except (ProcessLookupError, ValueError):
                pass

    def logs(self):
        return "\n".join(f"--- {path.name}\n{path.read_text(errors='replace')[-3000:]}"
                         for path in sorted(self.run_path.glob("*.log")))

    def launch(self, nodes=NODES):
        document = self.app.admin("graph-document")
        plan = self.app.admin("graph-plan", {"base_revision": document["revision"], "links": [],
                                             "infrastructure": nodes})
        self.app.admin("graph-apply", {"plan_id": plan["plan_id"]})
        script = self.run_path / "launch.sh"
        script.write_text(self.app.admin("graph-files")["files"]["launch.sh"])
        output = self.run_path / "launch.out"
        with output.open("w") as out:
            done = subprocess.run(["bash", str(script)], stdout=out, stderr=subprocess.STDOUT, timeout=300,
                                  env=dict(os.environ, RUN=str(self.run_path), TS_BIN=os.path.abspath(BIN)))
        self.assertEqual(done.returncode, 0, output.read_text() + self.logs())

    def leader(self, addresses, token=None):
        """The address every given metaserver agrees is the leader, once one of them is it."""
        answers = [call(address, "/meta/raft/leader", token=token) for address in addresses]
        if any(not answer or not answer["status"]["ok"] for answer in answers):
            return None
        named = {answer["addr"] for answer in answers}
        return named.pop() if len(named) == 1 and named <= set(addresses) else None

    def add_namespace(self, address, name):
        answer = call(address, "/namespaces", {"namespace": name})
        return bool(answer) and answer["status"]["ok"]

    def names(self, address):
        answer = call(address, "/namespaces")
        return {found["namespace"] for found in answer["namespaces"]} if answer else set()

    def registered(self, address):
        answer = call(address, "/servers")
        return bool(answer) and "127.0.0.1:17002" in json.dumps(answer)

    def test_metadata_stays_writable_when_the_leader_is_lost(self):
        self.launch()
        copies = ["127.0.0.1:17010", "127.0.0.1:17110", "127.0.0.1:17210"]
        try:
            first = until("a leader", lambda: self.leader(copies))
            until("a write", lambda: self.add_namespace(first, "before"))
            until("the data node to register", lambda: self.registered(first))

            # Copy meta-N serves the N-th port.
            lost = self.run_path / f"meta-{copies.index(first) + 1}.pid"
            os.kill(int(lost.read_text()), signal.SIGKILL)
            survivors = [address for address in copies if address != first]
            second = until("a new leader", lambda: self.leader(survivors))
            self.assertNotEqual(second, first)
            # The launch file stored the graph; it is still there without its first leader.
            stored = until("the stored graph", lambda: (call(second, "/meta/documents") or {})
                           .get("documents", {}).get("studio-graph"))
            self.assertEqual(sorted(n["name"] for n in json.loads(stored["body"])["infrastructure"]),
                             ["data", "meta", "raft"])
            until("a write after the loss", lambda: self.add_namespace(second, "after"))
            for address in survivors:
                until(f"both namespaces on {address}",
                      lambda: {"before", "after"} <= self.names(address))
        except AssertionError as error:
            raise AssertionError(f"{error}\n{self.logs()}") from None


    def test_a_table_placed_on_three_data_nodes_survives_losing_its_leader(self):
        self.launch(PLACED)
        metas = ["127.0.0.1:17010", "127.0.0.1:17110", "127.0.0.1:17210"]
        # Data node N serves the N-th port.
        datas = {number: f"127.0.0.1:{17002 + 100 * (number - 1)}" for number in (1, 2, 3)}
        # The launch file made the token; the metaserver holds it.
        environment = Path(f"/proc/{(self.run_path / 'meta-1.pid').read_text().strip()}/environ").read_bytes()
        token = dict(entry.split("=", 1) for entry in environment.decode().split("\0") if "=" in entry)[
            "TS_META_ADMIN_TOKEN"]

        def change(path, body):
            leader = self.leader(metas_alive, token)
            answer = leader and call(leader, path, body, token)
            return bool(answer) and answer["status"]["ok"]

        def group_leader(alive):
            seen = [call(datas[n], "/raft/shards/9/rebalance/membership", token=token) for n in alive]
            leaders = {answer.get("leader_id") for answer in seen if answer}
            return leaders.pop() if len(leaders) == 1 and leaders <= set(alive) else None

        def execute(number, command):
            answer = call(datas[number], "/execute", {"shard_id": 9, "command": command}, token)
            return answer["response"] if answer and answer["status"]["ok"] else None

        def routed_to(number):
            leader = self.leader(metas_alive, token)
            answer = leader and call(leader, "/tables/topology",
                                     {"namespace": "shop", "table_name": "orders"}, token)
            entry = next((row for row in (answer or {}).get("shards", []) if row["shard_id"] == 9), {})
            endpoint = (entry.get("raft_route") or {}).get("endpoint") or {}
            return endpoint.get("server_addr") == datas[number]

        metas_alive = metas
        try:
            until("a metaserver leader", lambda: self.leader(metas, token))
            until("three data nodes", lambda: len(
                (call(self.leader(metas, token) or metas[0], "/servers", token=token) or {}).get("servers", [])) == 3)
            until("a namespace", lambda: change("/namespaces", {"namespace": "shop"}))
            until("a table", lambda: change("/tables", {"namespace": "shop", "table_name": "orders",
                                                        "first_shard_id": 9, "shard_count": 1,
                                                        "replica_count": 3}))
            first = until("the shard to be placed", lambda: group_leader(datas))
            until("the route to the shard", lambda: routed_to(first))
            until("a write", lambda: execute(first, {"kind": "string_set", "key": "k", "value": [7]}) is not None)

            os.kill(int((self.run_path / f"data-{first}.pid").read_text()), signal.SIGKILL)
            survivors = [number for number in datas if number != first]
            second = until("a new shard leader", lambda: group_leader(survivors))
            found = until("the value on the new leader",
                          lambda: execute(second, {"kind": "string_get", "key": "k"}))
            self.assertEqual(found.get("value"), [7])
            until("the route to move", lambda: routed_to(second))
        except AssertionError as error:
            raise AssertionError(f"{error}\n{self.logs()}") from None


if __name__ == "__main__":
    unittest.main()
