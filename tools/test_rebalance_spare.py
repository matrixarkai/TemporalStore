#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Measure live placement with eight Raft groups on four shared datanode endpoints."""

import argparse
from collections import Counter
from contextlib import ExitStack
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import time

from test_rebalance_failover import admin_token, request, wait_for


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("datanode", type=Path)
    parser.add_argument("metaserver", type=Path)
    parser.add_argument("--planning-interval-ms", type=int, default=500)
    parser.add_argument("--max-moves-per-round", type=int, default=8)
    parser.add_argument("--fail-spare-after-move", action="store_true")
    parser.add_argument("--provision-failover", action="store_true",
                        help="provision a new shard across a metaserver leader failure")
    args = parser.parse_args()
    if args.planning_interval_ms <= 0:
        parser.error("planning interval must be positive")
    if args.max_moves_per_round <= 0:
        parser.error("moves per round must be positive")
    root = Path(tempfile.mkdtemp(prefix="rebalance-spare-"))
    print(f"Logs at {root}", flush=True)
    with ExitStack() as sockets:
        addresses = {}
        for node in range(1, 8):
            reserved = sockets.enter_context(socket.socket())
            host = f"127.0.0.{node}" if args.provision_failover else "127.0.0.1"
            reserved.bind((host, 0))
            addresses[node] = f"{host}:{reserved.getsockname()[1]}"

    shards = range(1, 9)
    data_nodes = (1, 2, 3, 4)
    meta_nodes = (5, 6, 7)
    processes = {}

    def start(node, binary, **settings):
        directory = root / str(node)
        directory.mkdir(exist_ok=True)
        config = dict(os.environ, TS_META_ADMIN_TOKEN=admin_token, **settings)
        for key in ("TS_SERVER_GRPC_BIND_ADDR", "TS_META_GRPC_BIND_ADDR"):
            config.pop(key, None)
        with (directory / "process.log").open("wb") as log:
            processes[node] = subprocess.Popen([binary.resolve()], env=config, cwd=directory,
                                               stdout=log, stderr=subprocess.STDOUT)

    def peers(nodes):
        return ",".join(f"{node}={addresses[node]}" for node in nodes)

    def meta_leader():
        for node in meta_nodes:
            try:
                if request(addresses[node], "/meta/raft/leader").get("is_local"):
                    return addresses[node]
            except OSError:
                continue

    def mutate(path, payload):
        def submit():
            address = meta_leader()
            if address:
                response = request(address, path, payload)
                if response["status"]["ok"]:
                    return response
        return wait_for(f"metadata mutation {path}", submit)

    def start_data(node):
        start(node, args.datanode, TS_SERVER_RAFT="true", TS_RAFT_SHARD_SCOPED_RPC="true",
              TS_RAFT_NODE_ID=str(node), TS_RAFT_SHARD_ID="1", TS_SHARD_ID="1",
              TS_RAFT_ADDITIONAL_SHARD_IDS="2,3,4,5,6,7,8", TS_RAFT_NODES=peers(data_nodes),
              TS_RAFT_INITIAL_LEARNERS="4", TS_SERVER_JOIN_EMPTY="true",
              TS_RAFT_WAL_DIR=str(root / str(node) / "raft"), TS_SERVER_NODE_ID=str(node),
              TS_SERVER_BIND_ADDR=addresses[node], TS_SERVER_ADDR=addresses[node],
              TS_SERVER_LOCATION={1: "zone1", 2: "zone2", 3: "zone3", 4: "zone1"}[node],
              TS_META_ADDR=meta_addr, TS_SERVER_HEARTBEAT_INTERVAL_MS="250",
              TS_META_HTTP_ENDPOINTS=",".join(addresses[node] for node in meta_nodes)
              if args.provision_failover else "")

    def group(shard, nodes):
        observed = [request(addresses[node], f"/raft/shards/{shard}/rebalance/membership")
                    for node in nodes]
        voters = observed[0]["voters"]
        if any(item["shard_id"] != shard or item["joint"] is not None or item["voters"] != voters
               for item in observed):
            return None
        return voters

    def placement(nodes):
        membership = {shard: group(shard, nodes) for shard in shards}
        if all(membership.values()):
            return membership

    def execute(shard, command):
        path = f"/raft/shards/{shard}/rebalance/membership"
        leader = request(addresses[2], path)["leader_id"]
        if leader in addresses:
            result = request(addresses[leader], "/execute", dict(shard_id=shard, command=command))
            if result["status"]["ok"]:
                return result["response"]

    try:
        for node in meta_nodes:
            start(node, args.metaserver, TS_META_RAFT="true", TS_META_BIND_ADDR=addresses[node],
                  TS_META_RAFT_NODES=peers(meta_nodes), TS_META_RAFT_NODE_ID=str(node),
                  TS_META_RAFT_PEER_TOKEN=admin_token,
                  TS_META_AUTO_PROVISION_SHARDS=str(args.provision_failover).lower(),
                  TS_META_AUTO_REBALANCE_INTERVAL_MS=str(args.planning_interval_ms),
                  TS_META_REBALANCE_TASK_INTERVAL_MS="500",
                  TS_META_REBALANCE_MAX_MOVES_PER_ROUND=str(1 if args.provision_failover
                                                           else args.max_moves_per_round))
        meta_addr = wait_for("metadata leader", meta_leader)
        for node in data_nodes[:3]:
            start_data(node)
        for node in data_nodes[:3]:
            addr = addresses[node]
            for shard in shards:
                def load():
                    response = request(addr, "/load", dict(
                        shard_id=shard, local_node_id=node, load_version=1, shard_uri="",
                        start_routing_bucket=0, end_routing_bucket=255, readonly=False,
                        table_name="balanced"))
                    if response["status"]["ok"]:
                        return response
                wait_for(f"load shard {shard} on node {node}", load)
        mutate("/namespaces", dict(namespace="round"))
        for shard in shards:
            mutate("/register_shard", dict(shard_id=shard, server_addr=addresses[2]))
        mutate("/tables", dict(namespace="round", table_name="balanced", first_shard_id=1,
                              shard_count=8, replica_count=3,
                              serving_options=dict(preferred_location="zone1")))
        initial = wait_for("eight stable groups on three datanodes", lambda: placement(data_nodes[:3]))
        assert all(voters == [1, 2, 3] for voters in initial.values()), initial
        if args.provision_failover:
            new_shard = 9
            wait_for("three servers registered", lambda: (
                {row["node_id"] for row in request(meta_leader(), "/servers")["servers"]}
                >= set(data_nodes[:3])))
            unavailable_shard = 10
            mutate("/tables", dict(namespace="round", table_name="blocked-location",
                                  first_shard_id=unavailable_shard, shard_count=1, replica_count=3,
                                  serving_options=dict(preferred_location="unavailable")))
            time.sleep(1.25)
            missing = request(meta_leader(), f"/shards/{unavailable_shard}")
            assert missing.get("location") is None, missing
            for node in data_nodes[:3]:
                manifest = root / str(node) / "raft" / "online-shards" / "assignments.json"
                assert not manifest.exists(), manifest

            mutate("/namespaces", dict(namespace="provision"))
            paused = processes[3]
            paused.send_signal(signal.SIGSTOP)
            try:
                mutate("/tables", dict(namespace="provision", table_name="new-table", first_shard_id=new_shard,
                                      shard_count=1, replica_count=3,
                                      serving_options=dict(preferred_location="zone3")))
                wait_for("assignment on first datanode", lambda: (
                    root / "1" / "raft" / "online-shards" / "assignments.json").exists())
                owner = request(meta_leader(), f"/shards/{new_shard}")
                assert owner.get("location") is None, owner
                topology = request(meta_leader(), "/tables/topology",
                                   dict(namespace="provision", table_name="new-table"))
                assert topology["status"]["ok"], topology
                unpublished_version = topology["table"]["topology_version"]
                unpublished = topology["shards"][0]
                assert unpublished["primary"] is None and unpublished["primary_endpoint"] is None, unpublished
                assert not unpublished["replicas"] and not unpublished.get("raft_route"), unpublished
                mutate("/namespaces/freeze", dict(namespace="provision"))
                former = meta_leader()
                leader_node = next(node for node in meta_nodes if addresses[node] == former)
                processes[leader_node].terminate()
                processes[leader_node].wait(timeout=15)
                meta_nodes = tuple(node for node in meta_nodes if node != leader_node)
                replacement = wait_for("successor metaserver", meta_leader)
                assert replacement != former
            finally:
                paused.send_signal(signal.SIGCONT)
            time.sleep(1.1)
            frozen = request(meta_leader(), f"/shards/{new_shard}")
            assert frozen.get("location") is None, frozen
            serving = root / "1" / "raft" / "online-shards" / str(new_shard) / "serving.json"
            assert not serving.exists(), serving
            mutate("/namespaces/unfreeze", dict(namespace="provision"))
            resumed = time.monotonic()

            def published():
                response = request(meta_leader(), f"/shards/{new_shard}")
                return response.get("location")

            route = wait_for("successor publishes provisioned shard", published)
            assert route["server_addr"] == addresses[3], route
            manifest = root / "1" / "raft" / "online-shards" / "assignments.json"
            assignment = json.loads(manifest.read_text())[str(new_shard)]
            conflicting = dict(assignment, table_id=assignment["table_id"] + 1)
            response = request(addresses[1], "/raft/bootstrap_shard", conflicting)
            assert response["code"] == "bootstrap_conflict", response
            assert json.loads(manifest.read_text())[str(new_shard)] == assignment
            assert wait_for("three independent voters", lambda: group(new_shard, data_nodes[:3])) == [1, 2, 3]

            def elected_sdk_route():
                membership = request(addresses[2], f"/raft/shards/{new_shard}/rebalance/membership")
                leader = membership.get("leader_id")
                if leader not in data_nodes[:3]:
                    return False
                topology = request(meta_leader(), "/tables/topology",
                                   dict(namespace="provision", table_name="new-table",
                                        old_topology_version=unpublished_version))
                if topology.get("unchanged"):
                    return False
                entry = next((row for row in topology.get("shards", []) if row["shard_id"] == new_shard), {})
                sdk_route = entry.get("raft_route") or {}
                endpoint = sdk_route.get("endpoint") or {}
                return endpoint.get("server_addr") == addresses[leader] and sdk_route.get("load_version") == 1

            wait_for("SDK route on the elected voter", elected_sdk_route)
            print(f"Provisioning resumed and routed in {time.monotonic() - resumed:.3f}s.", flush=True)
            assert wait_for("write newly provisioned shard", lambda: execute(
                new_shard, dict(kind="string_set", key="new-key", value=[9])))
            result = wait_for("read newly provisioned shard", lambda: execute(
                new_shard, dict(kind="string_get", key="new-key")))
            assert result.get("value") == [9], result
            changed = request(addresses[1], "/raft/load_initial_shard", dict(
                shard_id=new_shard, local_node_id=1, load_version=2, shard_uri="",
                start_routing_bucket=0, end_routing_bucket=1023, readonly=False, table_name="new-table"))
            assert not changed["status"]["ok"], changed
            assert placement(data_nodes[:3]) == initial
            print("The successor completed the reserved assignment, published the elected owner, and served a committed write and read.", flush=True)
            for node in data_nodes[:3]:
                processes[node].terminate()
            for node in data_nodes[:3]:
                processes[node].wait(timeout=15)
                start_data(node)
            wait_for("restored SDK route without a manual load", elected_sdk_route)
            recovered = wait_for("read committed value after every datanode restarts", lambda: execute(
                new_shard, dict(kind="string_get", key="new-key")))
            assert recovered.get("value") == [9], recovered
            print("All datanodes restarted and restored the SDK route and committed value.", flush=True)
            source = 1
            serving_file = root / str(source) / "raft" / "online-shards" / str(new_shard) / "serving.json"
            token = dict(task_id=1, shard_id=new_shard, operation="unload", load_version=2, generation=1)
            stale = request(addresses[source], "/shards/unload_rebalance_source", token)
            assert stale["status"]["code"] == "lifecycle_token_mismatch", stale
            assert serving_file.is_file()
            token["load_version"] = 1
            removed = request(addresses[source], "/shards/unload_rebalance_source", token)
            assert removed["status"]["ok"] and not serving_file.exists(), removed
            processes[source].terminate()
            processes[source].wait(timeout=15)
            start_data(source)
            state = wait_for("former source answers after restart", lambda: request(
                addresses[source], f"/get_info/{new_shard}"))
            assert not (state.get("info") or {}).get("loaded"), state
            print("A stale unload left the serving record intact, and the matching unload survived restart.", flush=True)
            return
        for shard in shards:
            wait_for(f"write on shard {shard}", lambda: execute(
                shard, dict(kind="string_set", key="spare-probe", value=[shard])) is not None)
        print("Initial placement has 24 voters, eight on each of three endpoints.", flush=True)
        started = time.monotonic()
        start_data(4)
        wait_for("spare serves all eight Raft groups", lambda: all(
            request(addresses[4], f"/raft/shards/{shard}/status") for shard in shards))
        ready = time.monotonic()

        def converged():
            membership = placement(data_nodes)
            if not membership:
                return
            counts = Counter(node for voters in membership.values() for node in voters)
            if counts == {1: 4, 2: 8, 3: 8, 4: 4}:
                return membership

        try:
            final = wait_for("four replacements on the spare with all 24 voters", converged)
        except RuntimeError:
            for shard in shards:
                for node in data_nodes:
                    try:
                        observation = request(addresses[node], f"/raft/shards/{shard}/rebalance/membership")
                        print(f"Shard {shard}, node {node}: {observation}", flush=True)
                    except OSError as error:
                        print(f"Shard {shard}, node {node}: {error}", flush=True)
            raise
        membership_committed = time.monotonic()
        moved = [shard for shard, voters in final.items() if 4 in voters]
        assert len(moved) == 4 and all(final[shard] == [2, 3, 4] for shard in moved), final
        for shard in moved:
            path = f"/get_info/{shard}"
            wait_for(f"retire shard {shard} on node 1 and load it on the spare", lambda: (
                not request(addresses[1], path)["status"]["ok"]
                and request(addresses[4], path)["status"]["ok"]))
        elapsed = time.monotonic() - started
        for shard in shards:
            value = wait_for(f"readback on shard {shard}", lambda: execute(
                shard, dict(kind="string_get", key="spare-probe")))
            assert value["value"] == [shard], value
            path = f"/get_info/{shard}"
            source = request(addresses[1], path)
            target = request(addresses[4], path)
            if shard in moved:
                assert source["status"]["code"] == "shard_not_found", (shard, source)
                assert target["info"]["load_version"] == 2, (shard, target)
            else:
                assert source["info"]["load_version"] == 1, (shard, source)
                assert target["status"]["code"] == "shard_not_found", (shard, target)
        print(f"Moved shards {moved} in {elapsed:.3f}s after spare launch and verified all eight values.")
        print(f"Spare ready at {ready - started:.3f}s, voters converged at "
              f"{membership_committed - started:.3f}s, and lifecycle converged at {elapsed:.3f}s.")
        if args.fail_spare_after_move:
            processes[4].terminate()
            processes[4].wait(timeout=5)

            def surviving_route(shard):
                path = f"/raft/shards/{shard}/rebalance/membership"
                observations = [request(addresses[node], path) for node in (2, 3)]
                leader = observations[0]["leader_id"]
                term = observations[0]["term"]
                if leader not in (2, 3) or any(
                    observation["leader_id"] != leader or observation["term"] != term
                    for observation in observations
                ):
                    return
                metadata = meta_leader()
                if not metadata:
                    return
                topology = request(metadata, "/tables/topology",
                                   dict(namespace="round", table_name="balanced"))
                entry = next((row for row in topology.get("shards", []) if row["shard_id"] == shard), {})
                route = entry.get("raft_route") or {}
                endpoint = route.get("endpoint") or {}
                return endpoint.get("server_addr") == addresses[leader] and route.get("load_version") == 1

            for shard in moved:
                wait_for(f"SDK route on surviving leader for shard {shard}",
                         lambda: surviving_route(shard))
                value = wait_for(f"readback after spare loss for shard {shard}", lambda: execute(
                    shard, dict(kind="string_get", key="spare-probe")))
                assert value["value"] == [shard], value
            print("Verified SDK routes and readbacks on all four moved shards after spare loss.")
    finally:
        for proc in processes.values():
            if proc.poll() is None:
                proc.terminate()
        for proc in processes.values():
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)


if __name__ == "__main__":
    main()
