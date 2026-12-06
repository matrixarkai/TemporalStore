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
    parser.add_argument("--interval-ms", type=int, default=4000)
    parser.add_argument("--task-interval-ms", type=int)
    parser.add_argument("--verify-default-planning-delay", action="store_true",
                        help="unset the planning override and check that no move starts immediately")
    parser.add_argument("--fail-on-first-joint", action="store_true",
                        help="stop the leader as soon as either shard reaches joint consensus")
    parser.add_argument("--offline-owners", action="store_true",
                        help="add enough unavailable shard owners to exhaust a shared planner budget")
    parser.add_argument("--reported-replicas", action="store_true",
                        help="balance a reported follower even though registered owners are balanced")
    args = parser.parse_args()
    if args.interval_ms <= 0:
        parser.error("--interval-ms must be positive")
    if args.task_interval_ms is not None and args.task_interval_ms <= 0:
        parser.error("--task-interval-ms must be positive")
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
    retired = {nodes: nodes[2] for nodes in groups.values()}

    def start(node, binary, **settings):
        directory = root / str(node)
        directory.mkdir()
        config = dict(os.environ, TS_META_ADMIN_TOKEN=admin_token, **settings)
        if args.verify_default_planning_delay:
            config.pop("TS_META_AUTO_REBALANCE_INTERVAL_MS", None)
            config.pop("TS_META_REBALANCE_TASK_INTERVAL_MS", None)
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
        old = list(nodes[:3])
        new = [node for node in nodes if node != retired[nodes]]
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
            if args.reported_replicas:
                data_leader = request(addresses[nodes[0]], "/raft/rebalance/membership")["leader_id"]
                retired[nodes] = next(node for node in reversed(nodes[:3]) if node != data_leader)
        metadata_spawned = time.monotonic()
        for node in meta_nodes:
            planning = {} if args.verify_default_planning_delay else {
                "TS_META_AUTO_REBALANCE_INTERVAL_MS": str(args.interval_ms),
            }
            start(node, args.metaserver, TS_META_RAFT="true", TS_META_BIND_ADDR=addresses[node],
                  TS_META_RAFT_NODES=peers(meta_nodes), TS_META_RAFT_NODE_ID=str(node),
                  TS_META_RAFT_PEER_TOKEN=admin_token,
                  TS_META_REBALANCE_TASK_INTERVAL_MS=str(args.task_interval_ms or args.interval_ms),
                  TS_META_PROVISION_HOST_DEDUPLICATE="false",
                  TS_META_REBALANCE_MAX_MOVES_PER_ROUND="1", **planning)
        mutate("/namespaces", dict(namespace="round"))
        if args.offline_owners:
            for shard in range(100, 164):
                mutate("/register_shard", dict(shard_id=shard, server_addr="127.0.0.1:1"))
        for shard, nodes in groups.items():
            location = f"zone-{shard}"
            for node in nodes:
                mutate("/servers/register", dict(server_addr=addresses[node], node_id=node, location=location))
            owners = [nodes[0]] * 3 + [nodes[1]] * 3 + [nodes[2]] * 8
            if args.reported_replicas:
                route_owner = next(node for node in nodes[:3] if node != retired[nodes])
                owners = [owner for owner in nodes[:3] for _ in range(4)] + [nodes[3], route_owner]
                owners.remove(route_owner)
                owners.insert(-1, nodes[3])
            first = shard - 13
            for part, owner in enumerate(owners, start=first):
                mutate("/register_shard", dict(shard_id=part, server_addr=addresses[owner]))
            if args.reported_replicas:
                for node in nodes:
                    parts = range(first, shard + 1) if node == retired[nodes] else [shard]
                    mutate("/servers/heartbeat", dict(server_addr=addresses[node], shard_states=[
                        dict(shard_id=part, loaded=True, readonly=False, serving_state="serving",
                             worker_index=0, worker_threads=1, load_version=1, table_name=f"table-{shard}",
                             shard_uri="", start_routing_bucket=0, end_routing_bucket=255,
                             total_records=0, storage_bytes=0, cache_memory_bytes=0,
                             block_store_bytes_written=0, wal_sequence=0,
                             dirty_object_count=0, dirty_bucket_count=0,
                             raft_role=dict(term=1, is_leader=False, is_learner=node == nodes[-1]))
                        for part in parts
                    ]))
            mutate("/tables", dict(namespace="round", table_name=f"table-{shard}",
                                   first_shard_id=shard - 13, shard_count=14, replica_count=3,
                                   serving_options=dict(preferred_location=location)))
        if args.verify_default_planning_delay:
            first_allowed = metadata_spawned + 300
            next_heartbeat = 0
            while time.monotonic() < first_allowed:
                active = leader()
                assert active is not None, "metadata leader disappeared during startup-delay test"
                if time.monotonic() >= next_heartbeat:
                    for nodes in groups.values():
                        for node in nodes:
                            mutate("/servers/heartbeat", dict(server_addr=addresses[node]))
                    next_heartbeat = time.monotonic() + 5
                for shard, nodes in groups.items():
                    result = request(addresses[nodes[0]], "/raft/rebalance/membership")
                    assert result["joint"] is None and result["voters"] == list(nodes[:3]), result
                    route = request(addresses[active], f"/shards/{shard}")["location"]["server_addr"]
                    assert route == addresses[nodes[2]], route
                time.sleep(min(0.5, max(0, first_allowed - time.monotonic())))
            for shard, nodes in groups.items():
                wait_for(f"replacement voters after the default interval for shard {shard}",
                         lambda: membership(nodes, False))
            elapsed = time.monotonic() - metadata_spawned
            print(f"Both shards kept their original routes and voters until the default interval. "
                  f"Replacement voters observed after {elapsed:.2f} seconds.", flush=True)
            return
        joint_condition = any if args.fail_on_first_joint else all
        try:
            original = wait_for(
                "metadata leader with the requested joint consensus state",
                lambda: leader() if joint_condition(membership(nodes, True) for nodes in groups.values()) else None,
                poll_interval=0.025,
            )
        except RuntimeError:
            for shard, nodes in groups.items():
                result = request(addresses[nodes[0]], "/raft/rebalance/membership")
                print(f"shard={shard} voters={result['voters']} joint={result['joint']}", flush=True)
            raise
        failure_started = time.monotonic()
        processes[original].kill()
        processes[original].wait(timeout=10)
        successor = wait_for("successor metadata leader", leader)
        successor_ready = time.monotonic()
        assert successor != original
        for shard, nodes in groups.items():
            wait_for(f"committed replacement voters for shard {shard}", lambda: membership(nodes, False))
            wait_for(f"source unload for shard {shard}",
                     lambda: not request(addresses[retired[nodes]], f"/get_info/{shard}")["status"]["ok"])
            route = request(addresses[successor], f"/shards/{shard}")["location"]["server_addr"]
            assert route in {addresses[node] for node in nodes if node != retired[nodes]}, route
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
