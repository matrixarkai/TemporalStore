#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify a metadata leader change while two shard moves are in joint consensus."""

import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time

from test_rebalance_failover import admin_token, request, wait_for


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("datanode", type=Path)
    parser.add_argument("metaserver", type=Path)
    args = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix="rebalance-round-"))
    print(f"Logs at {root}", flush=True)
    with ExitStack() as sockets:
        addresses = {}
        for node in range(1, 12):
            reserved = sockets.enter_context(socket.socket())
            reserved.bind(("127.0.0.1", 0))
            addresses[node] = f"127.0.0.1:{reserved.getsockname()[1]}"

    def peers(nodes):
        return ",".join(f"{node}={addresses[node]}" for node in nodes)

    processes = {}
    meta_nodes = (9, 10, 11)
    groups = {14: (1, 2, 3, 4), 28: (5, 6, 7, 8)}

    def start(node, binary, **settings):
        directory = root / str(node)
        directory.mkdir()
        config = dict(os.environ, TS_META_ADMIN_TOKEN=admin_token, **settings)
        config.pop("TS_SERVER_GRPC_BIND_ADDR", None)
        config.pop("TS_META_GRPC_BIND_ADDR", None)
        with (directory / "process.log").open("wb") as log:
            process = subprocess.Popen([binary.resolve()], env=config, cwd=directory,
                                       stdout=log, stderr=subprocess.STDOUT)
        processes[node] = process

    def leader():
        for node in meta_nodes:
            if processes[node].poll() is not None:
                continue
            try:
                if request(addresses[node], "/meta/raft/leader").get("is_local"):
                    return node
            except OSError:
                continue

    def mutate(path, payload):
        def submit():
            node = leader()
            if node is None:
                return
            response = request(addresses[node], path, payload)
            if response["status"]["ok"]:
                return response
        return wait_for(f"metadata mutation {path}", submit)

    def membership(nodes, joint):
        old, new = list(nodes[:3]), [*nodes[:2], nodes[3]]
        expected = dict(old_voters=old, new_voters=new) if joint else None
        return all(
            (result := request(addresses[node], "/raft/rebalance/membership"))["joint"] == expected
            and result["voters"] == (old if joint else new)
            for node in nodes
        )

    def write_probe(nodes):
        for node in nodes[:3]:
            try:
                result = request(addresses[node], "/raft/propose",
                                 dict(command=dict(kind="string_set", key="round-probe", value=[42])))
                if result["status"]["ok"]:
                    return True
            except OSError:
                continue
        return False

    try:
        for shard, nodes in groups.items():
            for node in nodes:
                addr = addresses[node]
                start(node, args.datanode, TS_SERVER_RAFT="true", TS_RAFT_NODE_ID=str(node),
                      TS_RAFT_SHARD_ID=str(shard), TS_SHARD_ID=str(shard), TS_RAFT_NODES=peers(nodes),
                      TS_SERVER_NODE_ID=str(node), TS_RAFT_INITIAL_LEARNERS=str(nodes[-1]),
                      TS_RAFT_WAL_DIR=str(root / str(node) / "raft"), TS_SERVER_BIND_ADDR=addr,
                      TS_SERVER_ADDR=addr, TS_SERVER_JOIN_EMPTY=str(node == nodes[-1]).lower())
        for shard, nodes in groups.items():
            wait_for(f"acknowledged write on shard {shard}", lambda: write_probe(nodes))
        for node in meta_nodes:
            start(node, args.metaserver, TS_META_RAFT="true", TS_META_BIND_ADDR=addresses[node],
                  TS_META_RAFT_NODES=peers(meta_nodes), TS_META_RAFT_NODE_ID=str(node),
                  TS_META_RAFT_PEER_TOKEN=admin_token, TS_META_AUTO_REBALANCE_INTERVAL_MS="4000",
                  TS_META_REBALANCE_MAX_MOVES_PER_ROUND="1")
        mutate("/namespaces", dict(namespace="round"))
        for shard, nodes in groups.items():
            location = f"zone-{shard}"
            for node in nodes:
                mutate("/servers/register", dict(server_addr=addresses[node], node_id=node, location=location))
            owners = [nodes[0]] * 3 + [nodes[1]] * 3 + [nodes[2]] * 8
            for part, owner in enumerate(owners, start=shard - 13):
                mutate("/register_shard", dict(shard_id=part, server_addr=addresses[owner]))
            mutate("/tables", dict(namespace="round", table_name=f"table-{shard}",
                                   first_shard_id=shard - 13, shard_count=14, replica_count=3,
                                   serving_options=dict(preferred_location=location)))
        wait_for("two shards in joint consensus simultaneously",
                 lambda: all(membership(nodes, True) for nodes in groups.values()))
        original = wait_for("active metadata leader", leader)
        failure_started = time.monotonic()
        processes[original].kill()
        processes[original].wait(timeout=10)
        successor = wait_for("successor metadata leader", leader)
        successor_ready = time.monotonic()
        assert successor != original
        for shard, nodes in groups.items():
            wait_for(f"committed replacement voters for shard {shard}", lambda: membership(nodes, False))
            wait_for(f"source unload for shard {shard}",
                     lambda: not request(addresses[nodes[2]], f"/get_info/{shard}")["status"]["ok"])
            route = request(addresses[successor], f"/shards/{shard}")["location"]["server_addr"]
            assert route in {addresses[node] for node in (*nodes[:2], nodes[3])}, route
            serving_voter = next(node for node in nodes if addresses[node] == route)

            def retained_probe():
                result = request(route, "/raft/read", dict(
                    node_id=serving_voter, command=dict(kind="string_get", key="round-probe"),
                ))
                return result["status"]["ok"] and result["response"].get("value") == [42]

            wait_for(f"acknowledged value survives on shard {shard}", retained_probe)
        print(f"Metadata leader {successor} completed both moves after leader {original} stopped.", flush=True)
        print(f"successor_ms={(successor_ready - failure_started) * 1000:.1f} "
              f"both_verified_ms={(time.monotonic() - failure_started) * 1000:.1f}", flush=True)
    finally:
        for process in processes.values():
            if process.poll() is None:
                process.terminate()
        for process in processes.values():
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


if __name__ == "__main__":
    main()
