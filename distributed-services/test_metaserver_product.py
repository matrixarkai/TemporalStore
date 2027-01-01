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


def call(address, path, body=None):
    """One request to a metaserver, or None when it does not answer."""
    request = urllib.request.Request(f"http://{address}{path}",
                                     None if body is None else json.dumps(body).encode(),
                                     {"Content-Type": "application/json"})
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

    def launch(self):
        document = self.app.admin("graph-document")
        plan = self.app.admin("graph-plan", {"base_revision": document["revision"], "links": [],
                                             "infrastructure": NODES})
        self.app.admin("graph-apply", {"plan_id": plan["plan_id"]})
        script = self.run_path / "launch.sh"
        script.write_text(self.app.admin("graph-files")["files"]["launch.sh"])
        output = self.run_path / "launch.out"
        with output.open("w") as out:
            done = subprocess.run(["bash", str(script)], stdout=out, stderr=subprocess.STDOUT, timeout=300,
                                  env=dict(os.environ, RUN=str(self.run_path), TS_BIN=os.path.abspath(BIN)))
        self.assertEqual(done.returncode, 0, output.read_text() + self.logs())

    def leader(self, addresses):
        """The address every given metaserver agrees is the leader, once one of them is it."""
        answers = [call(address, "/meta/raft/leader") for address in addresses]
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
            until("a write after the loss", lambda: self.add_namespace(second, "after"))
            for address in survivors:
                until(f"both namespaces on {address}",
                      lambda: {"before", "after"} <= self.names(address))
        except AssertionError as error:
            raise AssertionError(f"{error}\n{self.logs()}") from None


if __name__ == "__main__":
    unittest.main()
