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
from urllib.error import HTTPError

from test_rebalance_failover import admin_token, request, wait_for


def _wire_fields(buf):
    """The (field number, value) pairs of one protobuf message; a varint is an int, anything else bytes."""
    i, out = 0, []
    while i < len(buf):
        key, i = _varint(buf, i)
        number, wire = key >> 3, key & 7
        if wire == 0:
            value, i = _varint(buf, i)
        elif wire == 2:
            size, i = _varint(buf, i)
            value, i = buf[i:i + size], i + size
        else:
            raise AssertionError(f"unexpected wire type {wire} in a bootstrap record")
        out.append((number, value))
    return out


def _varint(buf, i):
    result, shift = 0, 0
    while True:
        byte = buf[i]
        i += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result, i
        shift += 7


def read_assignments(path):
    """The shard assignments a data server persisted: shard id -> the assignment request body.

    The file is a protobuf message behind one container byte, so it is decoded here by field number
    (`BfBootstrapAssignments`: map<shard id, `BfLocalAssignment`>).
    """
    data = Path(path).read_bytes()
    assert data[:1] == b"\x01", f"not a protobuf bootstrap file: {data[:8]!r}"
    out = {}
    for number, entry in _wire_fields(data[1:]):
        assert number == 1, number
        shard_id = assignment = None
        for entry_number, value in _wire_fields(entry):
            if entry_number == 1:
                shard_id = value
            elif entry_number == 2:
                assignment = value
        body = {"nodes": []}
        for local_number, value in _wire_fields(assignment):
            if local_number != 1:
                continue
            for field, item in _wire_fields(value):
                if field == 1:
                    body["shard_id"] = item
                elif field == 2:
                    body["table_id"] = item
                elif field == 3:
                    node = dict(_wire_fields(item))
                    body["nodes"].append({"node_id": node[1], "addr": node.get(2, b"").decode()})
        out[shard_id] = body
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("datanode", type=Path)
    parser.add_argument("metaserver", type=Path)
    parser.add_argument("--planning-interval-ms", type=int, default=500)
    parser.add_argument("--scheduler-task-interval-ms", type=int,
                        help="override the metaserver task polling interval")
    parser.add_argument("--max-moves-per-round", type=int, default=8)
    parser.add_argument("--fail-spare-after-move", action="store_true")
    parser.add_argument("--secondary-zone-spare", action="store_true",
                        help="add the spare in zone 2 while keeping the table preference in zone 1")
    parser.add_argument("--distinct-hosts", action="store_true",
                        help="give local processes distinct loopback host addresses")
    parser.add_argument("--reject-same-host-spare", action="store_true",
                        help="verify an unconfigured spare cannot share a retained voter host")
    parser.add_argument("--unconfigured-spare", action="store_true",
                        help="add a spare that is absent from every table shard's initial peers")
    parser.add_argument("--verify-raft-replica-publication", action="store_true",
                        help="verify routing before spare admission and after voter reports disappear")
    parser.add_argument("--delay-registered-spare", action="store_true",
                        help="register the spare before starting its Raft listener")
    parser.add_argument("--fail-meta-after-learner-bootstrap", action="store_true",
                        help="stop the metaserver leader once the new spare opens a learner")
    parser.add_argument("--provision-failover", action="store_true",
                        help="provision a new shard across a metaserver leader failure")
    args = parser.parse_args()
    retiring_node = 2 if args.secondary_zone_spare else 1
    surviving_nodes = [node for node in (1, 2, 3) if node != retiring_node]
    if args.planning_interval_ms <= 0:
        parser.error("planning interval must be positive")
    if args.scheduler_task_interval_ms is not None and args.scheduler_task_interval_ms <= 0:
        parser.error("task interval must be positive")
    if args.max_moves_per_round <= 0:
        parser.error("moves per round must be positive")
    if args.reject_same_host_spare and not args.unconfigured_spare:
        parser.error("--reject-same-host-spare requires --unconfigured-spare")
    if args.fail_meta_after_learner_bootstrap and not args.unconfigured_spare:
        parser.error("learner bootstrap failover requires an unconfigured spare")
    if args.delay_registered_spare and not args.unconfigured_spare:
        parser.error("delayed startup requires an unconfigured spare")
    root = Path(tempfile.mkdtemp(prefix="rebalance-spare-"))
    print(f"Logs at {root}", flush=True)
    distinct_hosts = args.distinct_hosts or args.provision_failover or args.reject_same_host_spare
    with ExitStack() as sockets:
        addresses = {}
        for node in range(1, 8):
            reserved = sockets.enter_context(socket.socket())
            host_node = 2 if args.reject_same_host_spare and node == 4 else node
            host = f"127.0.0.{host_node}" if distinct_hosts else "127.0.0.1"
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
        with (directory / "process.log").open("ab") as log:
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
        unconfigured = args.unconfigured_spare or args.verify_raft_replica_publication
        new_spare = unconfigured and node == 4
        startup_shard = "99" if new_spare else "1"
        startup_peers = (4,) if new_spare else data_nodes[:3] if unconfigured else data_nodes
        spare_zone = "zone4" if args.verify_raft_replica_publication else f"zone{retiring_node}"
        start(node, args.datanode, TS_SERVER_RAFT="true", TS_RAFT_SHARD_SCOPED_RPC="true",
              TS_RAFT_NODE_ID=str(node), TS_RAFT_SHARD_ID=startup_shard, TS_SHARD_ID=startup_shard,
              TS_RAFT_ADDITIONAL_SHARD_IDS="" if new_spare else "2,3,4,5,6,7,8",
              TS_RAFT_NODES=peers(startup_peers),
              TS_RAFT_INITIAL_LEARNERS="" if unconfigured else "4",
              TS_SERVER_JOIN_EMPTY="true",
              TS_RAFT_WAL_DIR=str(root / str(node) / "raft"), TS_SERVER_NODE_ID=str(node),
              TS_SERVER_BIND_ADDR=addresses[node], TS_SERVER_ADDR=addresses[node],
              TS_SERVER_LOCATION={1: "zone1", 2: "zone2", 3: "zone3", 4: spare_zone}[node],
              TS_META_ADDR=meta_addr, TS_SERVER_HEARTBEAT_INTERVAL_MS="250",
              TS_META_HTTP_ENDPOINTS=",".join(addresses[node] for node in meta_nodes)
              if args.provision_failover or args.fail_meta_after_learner_bootstrap else "")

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
                  TS_META_PROVISION_HOST_DEDUPLICATE=str(distinct_hosts).lower(),
                  TS_META_AUTO_PROVISION_SHARDS=str(args.provision_failover).lower(),
                  TS_META_AUTO_REBALANCE_INTERVAL_MS=str(args.planning_interval_ms),
                  TS_META_REBALANCE_TASK_INTERVAL_MS=str(args.scheduler_task_interval_ms or ""),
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
                manifest = root / str(node) / "raft" / "online-shards" / "assignments.pb"
                assert not manifest.exists(), manifest

            mutate("/namespaces", dict(namespace="provision"))
            paused = processes[3]
            paused.send_signal(signal.SIGSTOP)
            try:
                mutate("/tables", dict(namespace="provision", table_name="new-table", first_shard_id=new_shard,
                                      shard_count=1, replica_count=3,
                                      serving_options=dict(preferred_location="zone3")))
                wait_for("assignment on first datanode", lambda: (
                    root / "1" / "raft" / "online-shards" / "assignments.pb").exists())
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
            serving = root / "1" / "raft" / "online-shards" / str(new_shard) / "serving.pb"
            assert not serving.exists(), serving
            mutate("/namespaces/unfreeze", dict(namespace="provision"))
            resumed = time.monotonic()

            def published():
                response = request(meta_leader(), f"/shards/{new_shard}")
                return response.get("location")

            route = wait_for("successor publishes provisioned shard", published)
            assert route["server_addr"] == addresses[3], route
            manifest = root / "1" / "raft" / "online-shards" / "assignments.pb"
            assignment = read_assignments(manifest)[new_shard]
            conflicting = dict(assignment, table_id=assignment["table_id"] + 1)
            response = request(addresses[1], "/raft/bootstrap_shard", conflicting)
            assert response["code"] == "bootstrap_conflict", response
            assert read_assignments(manifest)[new_shard] == assignment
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
            serving_file = root / str(source) / "raft" / "online-shards" / str(new_shard) / "serving.pb"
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
        if args.delay_registered_spare:
            mutate("/servers/register", dict(server_addr=addresses[4], grpc_addr=None, node_id=4,
                   location=f"zone{retiring_node}", binary_version="", numa_nodes=[], registered_at_ms=0))
            time.sleep(1.25)
            print("Registered the spare before starting its Raft listener.", flush=True)
        started = time.monotonic()
        start_data(4)
        wait_for("spare registers with metadata", lambda: any(
            server["node_id"] == 4 for server in request(meta_leader(), "/servers")["servers"]))
        ready = time.monotonic()
        if args.verify_raft_replica_publication:
            wait_for("cross-zone spare is eligible for placement", lambda: any(
                server["node_id"] == 4 and server["state"] == "normal"
                for server in request(meta_leader(), "/servers")["servers"]
            ))

            def table_routes():
                address = meta_leader()
                if not address:
                    return
                result = request(address, "/tables/topology",
                                 dict(namespace="round", table_name="balanced"))
                entries = result.get("shards", [])
                if result["status"]["ok"] and len(entries) == len(shards):
                    return entries

            expected = {addresses[node] for node in data_nodes[:3]}
            wait_for("metadata publishes only the three serving voters for every shard", lambda: (
                (entries := table_routes()) and all(
                    entry.get("raft_route") and set(entry["replicas"]) == expected for entry in entries
                )
            ))
            assert placement(data_nodes[:3]) == initial
            print("Metadata excluded the unassigned cross-zone spare from all eight shard routes.")
            for node in data_nodes[:3]:
                processes[node].terminate()
                processes[node].wait(timeout=5)
                mutate("/servers/register", dict(server_addr=addresses[node], grpc_addr=None,
                       node_id=node, location=f"zone{node}", binary_version="", numa_nodes=[],
                       registered_at_ms=0))
            withdrawn = wait_for("table topology after voter reports disappear", table_routes)
            assert all(
                not entry["replicas"] and entry["primary"] is None and entry.get("raft_route")
                and entry["raft_route"]["endpoint"] is None for entry in withdrawn
            ), withdrawn
            print("Metadata withdrew all Raft shard routes after the last voter report disappeared.")
            return
        if args.unconfigured_spare:
            wait_for("spare HTTP listener is ready", lambda: request(addresses[4], "/health"))
            for node, path in ((4, "/raft/rebalance/bootstrap_learner"),
                               (1, "/raft/rebalance/register_peer")):
                try:
                    request(addresses[node], path, {}, authenticate=False)
                except HTTPError as error:
                    assert error.code == 401, (path, error)
                else:
                    raise AssertionError(f"{path} accepted an unauthenticated request")
        if args.fail_meta_after_learner_bootstrap:
            def bootstrapped_learner():
                for shard in shards:
                    try:
                        membership = request(addresses[4], f"/raft/shards/{shard}/rebalance/membership")
                    except OSError:
                        continue
                    if (membership.get("bootstrap_learner") and membership["voters"] == [1, 2, 3]
                            and membership["joint"] is None):
                        return shard

            learner = wait_for("spare opens a learner before joining the voter set",
                               bootstrapped_learner, poll_interval=0.05)
            leader_addr = wait_for("metadata leader before learner failover", meta_leader)
            leader_node = next(node for node in meta_nodes if addresses[node] == leader_addr)
            processes[leader_node].terminate()
            processes[leader_node].wait(timeout=5)
            wait_for("new metadata leader after learner bootstrap", meta_leader)
            print(f"Stopped metadata leader after learner bootstrap on shard {learner}.", flush=True)

        if args.reject_same_host_spare:
            wait_for("same-host spare is eligible for placement", lambda: any(
                server["node_id"] == 4 and server["state"] == "normal"
                for server in request(meta_leader(), "/servers")["servers"]
            ))
            deadline = time.monotonic() + max(6, 3 * args.planning_interval_ms / 1000)
            while time.monotonic() < deadline:
                assert placement(data_nodes[:3]) == initial
                for shard in shards:
                    reply = request(addresses[4], f"/get_info/{shard}")
                    assert not reply["status"]["ok"], (shard, reply)
                time.sleep(0.25)
            for shard in shards:
                reply = execute(shard, dict(kind="string_get", key="spare-probe"))
                assert reply["value"] == [shard], (shard, reply)
            print("The registered same-host spare received no shard and all original values remained readable.")
            return

        def converged():
            membership = {}
            for shard in shards:
                voters = group(shard, data_nodes[:3])
                if voters is None:
                    return
                if 4 in voters and group(shard, data_nodes) != voters:
                    return
                membership[shard] = voters
            counts = Counter(node for voters in membership.values() for node in voters)
            if counts == {retiring_node: 4, **dict.fromkeys(surviving_nodes, 8), 4: 4}:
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
        replacement_voters = surviving_nodes + [4]
        assert len(moved) == 4 and all(final[shard] == replacement_voters for shard in moved), final
        for shard in moved:
            path = f"/get_info/{shard}"
            wait_for(f"retire shard {shard} on node {retiring_node} and load it on the spare", lambda: (
                not request(addresses[retiring_node], path)["status"]["ok"]
                and request(addresses[4], path)["status"]["ok"]))
        elapsed = time.monotonic() - started
        for shard in shards:
            value = wait_for(f"readback on shard {shard}", lambda: execute(
                shard, dict(kind="string_get", key="spare-probe")))
            assert value["value"] == [shard], value
            path = f"/get_info/{shard}"
            source = request(addresses[retiring_node], path)
            target = request(addresses[4], path)
            if shard in moved:
                assert source["status"]["code"] == "shard_not_found", (shard, source)
                assert target["info"]["load_version"] == 2, (shard, target)
            else:
                assert source["info"]["load_version"] == 1, (shard, source)
                assert target["status"]["code"] == "shard_not_found", (shard, target)
        print(f"Moved shards {moved} in {elapsed:.3f}s after spare launch and verified all eight values.")
        print(f"Spare registered at {ready - started:.3f}s, voters converged at "
              f"{membership_committed - started:.3f}s, and lifecycle converged at {elapsed:.3f}s.")
        if args.unconfigured_spare:
            processes[4].terminate()
            processes[4].wait(timeout=5)
            start_data(4)
            for shard in moved:
                info = wait_for(f"spare restores serving shard {shard}", lambda: (
                    request(addresses[4], f"/get_info/{shard}").get("info")
                ))
                assert info["loaded"] and info["load_version"] == 2, info
            assert wait_for("replacement voters recover after restart", converged) == final
            print("Verified all moved shards remained serving after the spare restarted.")
        if args.fail_spare_after_move:
            processes[4].terminate()
            processes[4].wait(timeout=5)

            def surviving_route(shard):
                path = f"/raft/shards/{shard}/rebalance/membership"
                observations = [request(addresses[node], path) for node in surviving_nodes]
                leader = observations[0]["leader_id"]
                term = observations[0]["term"]
                if leader not in surviving_nodes or any(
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
        if args.unconfigured_spare:
            processes[2].terminate()
            processes[2].wait(timeout=5)
            start_data(2)
            wait_for("existing voter restores the admitted peer after restart",
                     lambda: placement(data_nodes[:3]) == final)
            print("Verified an original voter restored the new voter endpoint after restart.")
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
