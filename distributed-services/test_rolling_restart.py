# SPDX-License-Identifier: Apache-2.0
"""Every process of the TemporalStore graph is restarted, one at a time, while a client keeps
writing through the proxy: the order an upgrade would take. No acknowledged write is lost and
writes resume after each step.

Needs TSSTUDIO_SERVER and TS_BIN (with the metaserver, data node and proxy). Linux only."""
import os
import signal
import subprocess
import threading
import time
import unittest
from pathlib import Path

import test_metaserver_product as product
import test_temporalstore_graph as graph
from test_metaserver_product import BIN, call, until
from test_platform import RUST

# Data nodes first, then metaservers, then the proxy.
ORDER = ["data-1", "data-2", "data-3", "meta-1", "meta-2", "meta-3", "proxy"]


@unittest.skipUnless(RUST and BIN, "needs the Rust server and the engine binaries")
class RollingRestartTests(product.MetaserverProductTests):
    # The metaserver tests are the base class's own; do not run them again here.
    test_metadata_stays_writable_when_the_leader_is_lost = None
    test_a_table_placed_on_three_data_nodes_survives_losing_its_leader = None

    def restart(self, name):
        """Stop one process and start it again with the same program, arguments and variables."""
        pid_file = self.run_path / f"{name}.pid"
        pid = int(pid_file.read_text())
        proc = Path(f"/proc/{pid}")
        arguments = [part.decode() for part in (proc / "cmdline").read_bytes().split(b"\0") if part]
        environment = dict(entry.split("=", 1) for entry in
                           (proc / "environ").read_bytes().decode().split("\0") if "=" in entry)
        directory = os.readlink(proc / "cwd")
        os.kill(pid, signal.SIGTERM)
        deadline = time.monotonic() + 15
        # The launch script has exited, so the process is not a child of this one.
        while proc.exists() and (proc / "cmdline").read_bytes():
            if time.monotonic() > deadline:
                os.kill(pid, signal.SIGKILL)
            time.sleep(0.2)
        with (self.run_path / f"{name}.log").open("a") as log:
            process = subprocess.Popen(arguments, env=environment, cwd=directory, stdout=log,
                                       stderr=subprocess.STDOUT)
        pid_file.write_text(str(process.pid))
        self.addCleanup(process.wait, 10)
        self.addCleanup(process.kill)

    def test_a_rolling_restart_loses_no_acknowledged_write(self):
        self.launch(graph.NODES)
        environment = Path(f"/proc/{(self.run_path / 'meta-1.pid').read_text().strip()}/environ").read_bytes()
        token = dict(entry.split("=", 1) for entry in environment.decode().split("\0") if "=" in entry)[
            "TS_META_ADMIN_TOKEN"]
        acknowledged, stop = [], threading.Event()

        def change(path, body):
            leader = self.leader(graph.METAS, token)
            answer = leader and call(leader, path, body, token)
            return bool(answer) and answer["status"]["ok"]

        def execute(command):
            answer = call(graph.PROXY, "/execute", {"shard_id": 9, "command": command}, token)
            return answer["response"] if answer and answer["status"]["ok"] else None

        def write():
            counter = 0
            while not stop.is_set():
                counter += 1
                if execute({"kind": "string_set", "key": f"k{counter}", "value": [counter % 256]}) is not None:
                    acknowledged.append(counter)
                time.sleep(0.05)

        def settled():
            """The metaservers agree on a leader and all three data nodes lead or follow the shard."""
            if not self.leader(graph.METAS, token):
                return False
            seen = [call(address, "/raft/shards/9/rebalance/membership", token=token)
                    for address in graph.DATAS.values()]
            if any(not answer or not answer["status"]["ok"] for answer in seen):
                return False
            return len({answer["leader_id"] for answer in seen}) == 1

        writer = threading.Thread(target=write, daemon=True)
        try:
            until("three data nodes", lambda: len(
                (call(self.leader(graph.METAS, token) or graph.METAS[0], "/servers", token=token) or {})
                .get("servers", [])) == 3)
            until("a namespace", lambda: change("/namespaces", {"namespace": "shop"}))
            until("a table", lambda: change("/tables", {"namespace": "shop", "table_name": "orders",
                                                        "first_shard_id": 9, "shard_count": 1,
                                                        "replica_count": 3}))
            until("the shard to be placed", settled)
            writer.start()
            until("writes", lambda: len(acknowledged) > 10)

            for name in ORDER:
                self.restart(name)
                until(f"the cluster to settle after restarting {name}", settled, 120)
                before = len(acknowledged)
                until(f"writes after restarting {name}", lambda: len(acknowledged) > before + 5, 120)

            stop.set()
            writer.join(60)
            for counter in acknowledged:
                until(f"write {counter} to be readable",
                      lambda: (execute({"kind": "string_get", "key": f"k{counter}"}) or {})
                      .get("value") == [counter % 256], 10)
        except AssertionError as error:
            raise AssertionError(f"{error}\n{self.logs()}") from None
        finally:
            stop.set()


if __name__ == "__main__":
    unittest.main()
