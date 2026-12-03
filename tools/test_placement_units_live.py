#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise two placement units through a replicated metadata leader."""

import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import socket
import subprocess
import tempfile

from temporalstore.v1 import temporalstore_pb2 as pb
from temporalstore_sdk import ProxyCommandClient, ProxyTableClient, TableClient
from temporalstore_sdk.metadata import MetadataClient

from test_rebalance_failover import admin_token, request, wait_for


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("datanode", type=Path)
    parser.add_argument("metaserver", type=Path)
    parser.add_argument("proxy", type=Path)
    args = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix="placement-units-"))
    print(f"Logs at {root}", flush=True)
    data_nodes = range(1, 8)
    meta_nodes = (8, 9, 10)
    proxy_nodes = (11, 12)
    with ExitStack() as sockets:
        addresses = {}
        grpc_addresses = {}
        for node in (*data_nodes, *meta_nodes, *proxy_nodes):
            host = f"127.0.0.{node}"
            reservation = sockets.enter_context(socket.socket())
            reservation.bind((host, 0))
            addresses[node] = f"{host}:{reservation.getsockname()[1]}"
            grpc_reservation = sockets.enter_context(socket.socket())
            grpc_reservation.bind((host, 0))
            grpc_addresses[node] = f"{host}:{grpc_reservation.getsockname()[1]}"

    processes = {}

    def start(node, binary, **settings):
        directory = root / str(node)
        directory.mkdir()
        config = {**os.environ, **settings, "TS_META_ADMIN_TOKEN": admin_token}
        with (directory / "process.log").open("wb") as log:
            processes[node] = subprocess.Popen(
                [binary.resolve()], cwd=directory, env=config, stdout=log, stderr=subprocess.STDOUT,
            )

    def leader():
        for node in meta_nodes:
            try:
                if request(addresses[node], "/meta/raft/leader").get("is_local"):
                    return addresses[node]
            except OSError:
                continue

    def start_data(node, zone, metadata):
        sentinel = str(100 + node)
        address = addresses[node]
        start(node, args.datanode, TS_SERVER_RAFT="true", TS_RAFT_SHARD_SCOPED_RPC="true",
              TS_RAFT_NODE_ID=str(node), TS_RAFT_SHARD_ID=sentinel, TS_SHARD_ID=sentinel,
              TS_RAFT_NODES=f"{node}={address}", TS_SERVER_NODE_ID=str(node),
              TS_SERVER_JOIN_EMPTY="true", TS_RAFT_WAL_DIR=str(root / str(node) / "raft"),
              TS_SERVER_BIND_ADDR=address, TS_SERVER_ADDR=address, TS_SERVER_LOCATION=f"zone{zone}",
              TS_SERVER_GRPC_BIND_ADDR=grpc_addresses[node], TS_DATA_RAFT_READ_MODE="leader",
              TS_META_ADDR=metadata, TS_SERVER_HEARTBEAT_INTERVAL_MS="250",
              TS_META_HTTP_ENDPOINTS=",".join(addresses[n] for n in meta_nodes))

    def topology(location):
        endpoint = leader()
        if not endpoint:
            return
        result = request(endpoint, "/tables/topology", {
            "namespace": "units", "table_name": "layout", "client_location": location,
        })
        shards = result.get("shards", [])
        if len(shards) == 8 and all(
            len(shard["replicas"]) == 3 and (shard.get("raft_route") or {}).get("endpoint") for shard in shards
        ):
            return shards

    def execute(shard, command):
        endpoint = shard["raft_route"]["endpoint"]["server_addr"]
        result = request(endpoint, "/execute", {"shard_id": shard["shard_id"], "command": command})
        if result["status"]["ok"]:
            return result["response"]

    try:
        peers = ",".join(f"{node}={addresses[node]}" for node in meta_nodes)
        for node in meta_nodes:
            start(node, args.metaserver, TS_META_RAFT="true", TS_META_BIND_ADDR=addresses[node],
                  TS_META_GRPC_BIND_ADDR=grpc_addresses[node],
                  TS_META_RAFT_NODES=peers, TS_META_RAFT_NODE_ID=str(node), TS_META_RAFT_PEER_TOKEN=admin_token,
                  TS_META_AUTO_PROVISION_SHARDS="true", TS_META_PROVISION_HOST_DEDUPLICATE="true",
                  TS_META_AUTO_REBALANCE_INTERVAL_MS="4000", TS_META_REBALANCE_TASK_INTERVAL_MS="500")
        metadata = wait_for("metadata leader", leader)
        for node in range(1, 7):
            start_data(node, node, metadata)
        wait_for("six registered datanodes", lambda: len(request(leader(), "/servers")["servers"]) == 6)
        response = request(leader(), "/tables", {
            "namespace": "units", "table_name": "layout", "first_shard_id": 1, "shard_count": 8,
            "placement_units": [
                {"partition_count": 3, "placement_set": [f"zone{i}" for i in locations],
                 "storage_pool_uri": "file:///data", "primary_preference": f"zone{locations[0]}"}
                for locations in ((1, 2, 3), (4, 5, 6))
            ],
        })
        assert response["status"]["ok"], response
        east = wait_for("east placement-unit routes", lambda: topology("zone1"))
        west = wait_for("west placement-unit routes", lambda: topology("zone4"))
        assert {row["shard_id"] for row in east}.isdisjoint(row["shard_id"] for row in west)
        listing = request(leader(), "/shards")["shards"]
        listed_groups = {row["shard_id"]: (row["namespace"], row["table_name"]) for row in listing}
        for row in (*east, *west):
            group_id = row["shard_id"]
            assert listed_groups[group_id] == ("units", "layout"), (group_id, listed_groups[group_id])
            listing = request(leader(), "/shards/list", {"after_shard_id": group_id - 1, "limit": 1})
            listed, = listing["shards"]
            assert (listed["shard_id"], listed["namespace"], listed["table_name"]) == (
                group_id, "units", "layout",
            ), listed
        for routes, nodes, marker in [(east, (1, 2, 3), 1), (west, (4, 5, 6), 2)]:
            assert all(set(row["replicas"]) == {addresses[node] for node in nodes} for row in routes)
            for row in routes:
                wait_for("committed write", lambda: execute(
                    row, {"kind": "string_set", "key": "unit", "value": [marker]},
                ) is not None)

        former = leader()
        former_node = next(node for node in meta_nodes if addresses[node] == former)
        processes[former_node].terminate()
        processes[former_node].wait(timeout=15)
        successor = wait_for("metadata successor after replicated table creation", leader)
        assert successor != former
        east_after_failover = wait_for("east routes on the metadata successor", lambda: topology("zone1"))
        west_after_failover = wait_for("west routes on the metadata successor", lambda: topology("zone4"))
        assert [row["shard_id"] for row in east_after_failover] == [row["shard_id"] for row in east]
        assert [row["shard_id"] for row in west_after_failover] == [row["shard_id"] for row in west]

        start_data(7, 2, successor)

        def moved_routes():
            routes = topology("zone1")
            if routes and sum(addresses[7] in row["replicas"] for row in routes) == 4:
                return routes

        try:
            east = wait_for("four secondary replacements in the east placement unit", moved_routes)
        except RuntimeError:
            current = request(leader(), "/tables/topology", {
                "namespace": "units", "table_name": "layout", "client_location": "zone1",
            })
            print("Placement at timeout:", [
                (row["shard_id"], row["replicas"]) for row in current.get("shards", [])
            ], flush=True)
            print("Registered endpoints:", [
                (row["node_id"], row["location"], row["state"])
                for row in request(leader(), "/servers")["servers"]
            ], flush=True)
            raise
        for row in east:
            if addresses[7] in row["replicas"]:
                assert set(row["replicas"]) == {addresses[1], addresses[3], addresses[7]}
                path = f"/get_info/{row['shard_id']}"
                wait_for("old secondary is unloaded", lambda: (
                    request(addresses[2], path)["status"]["code"] == "shard_not_found"
                ))
        after_west = topology("zone4")
        assert after_west is not None
        assert [(row["shard_id"], set(row["replicas"])) for row in after_west] == [
            (row["shard_id"], set(row["replicas"])) for row in west
        ]
        for routes, marker in [(east, 1), (after_west, 2)]:
            for row in routes:
                value = wait_for("read after rebalance", lambda: execute(row, {"kind": "string_get", "key": "unit"}))
                assert value["value"] == [marker], value
        metadata_client = MetadataClient(
            ",".join(grpc_addresses[node] for node in meta_nodes),
            require_grpc=True, timeout_seconds=3, credential_provider=lambda: admin_token,
        )
        with ExitStack() as clients:
            clients.callback(metadata_client.close)
            tables = [clients.enter_context(TableClient(
                metadata_client, "units", "layout", location=location, timeout_seconds=5,
            )) for location in ("zone1", "zone4")]
            for table, marker in zip(tables, (b"east", b"west")):
                reply = table.execute(pb.Command(string_set=pb.StringSet(key="sdk-unit", value=marker)))
                assert reply.status.ok, reply
            for table, marker in zip(tables, (b"east", b"west")):
                reply = table.execute(pb.Command(string_get=pb.StringGet(key="sdk-unit")))
                assert reply.status.ok and reply.response.value == marker, reply
            metadata_target = ",".join(grpc_addresses[node] for node in meta_nodes if node != former_node)
            for node, location, marker in zip(proxy_nodes, ("zone1", "zone4"), (b"east", b"west")):
                start(node, args.proxy, TS_META_ADDR=successor, TS_META_GRPC_TARGET=metadata_target,
                      TS_PROXY_NAMESPACE="units", TS_PROXY_LOCATION=location,
                      TS_PROXY_BIND_ADDR=addresses[node], TS_PROXY_GRPC_BIND_ADDR=grpc_addresses[node])
                wait_for(f"proxy in {location}", lambda: request(addresses[node], "/health"))
                proxy = ProxyCommandClient(grpc_addresses[node])
                clients.callback(proxy.close)
                table = clients.enter_context(ProxyTableClient(metadata_client, proxy, "units", "layout"))
                reply = table.execute(pb.Command(string_get=pb.StringGet(key="sdk-unit")))
                assert reply.status.ok and reply.response.value == marker, reply
        print("Verified 16 groups across metadata failover, four east replacements, and SDK and proxy routes in both locations.", flush=True)
    finally:
        for process in processes.values():
            if process.poll() is None:
                process.terminate()
        for process in processes.values():
            try:
                process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


if __name__ == "__main__":
    main()
