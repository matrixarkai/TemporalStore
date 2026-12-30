#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI

"""Start local Raft processes and verify voter replacement and failover."""

import argparse
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request


admin_token = secrets.token_urlsafe(24)


def request(addr, path, payload=None, authenticate=True):
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(f"http://{addr}{path}", data=data)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    if authenticate:
        req.add_header("Authorization", f"Bearer {admin_token}")
    with urllib.request.urlopen(req, timeout=5) as response:
        return json.load(response)


def wait_for(description, poll, poll_interval=0.2):
    deadline = time.monotonic() + 50
    last = None
    while time.monotonic() < deadline:
        try:
            if result := poll():
                return result
        except (OSError, urllib.error.URLError, ValueError) as error:
            last = error
        time.sleep(poll_interval)
    raise RuntimeError(f"{description}: {last}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("datanode", type=Path, help="path to the datanode binary")
    parser.add_argument("--metaserver", type=Path, help="exercise automatic rebalance through this binary")
    parser.add_argument("--fail-meta", action="store_true", help="stop the metaserver leader during joint consensus")
    parser.add_argument("--mute-meta", action="store_true", help="pause metadata changes during joint consensus")
    parser.add_argument("--scoped-raft-rpc", action="store_true", help="use shard-scoped datanode peer RPCs")
    parser.add_argument("--extra-raft-shard", action="store_true", help="exercise a second data Raft group on the same endpoints")
    parser.add_argument("--secondary-move-only", action="store_true", help="replace a voter in the second group before starting metadata")
    parser.add_argument("--retire-secondary-leader", action="store_true", help="replace the leader of the second group")
    parser.add_argument("--mixed-secondary-handoff", action="store_true",
                        help="hand off from a single-group peer to a multi-group peer")
    parser.add_argument("--window-proxy", type=Path,
                        help="verify ranked windows across a data leader kill using two service proxies")
    parser.add_argument("--aggregate-oracle", type=Path,
                        help="run a live snapshot with a varied 4096-row C++ reducer fixture")
    parser.add_argument("--aggregate-sha256", help="expected SHA-256 of the reducer fixture")
    parser.add_argument("--aggregate-cases", type=int, help="prefix of 256 to 4096 cases (default 4096)")
    args = parser.parse_args()
    sweep = None
    if args.aggregate_oracle is not None:
        if not args.window_proxy or not args.aggregate_sha256:
            parser.error("--aggregate-oracle requires --window-proxy and --aggregate-sha256")
        if args.aggregate_cases is not None and not 256 <= args.aggregate_cases <= 4096:
            parser.error("--aggregate-cases must be between 256 and 4096")
    elif args.aggregate_sha256 is not None or args.aggregate_cases is not None:
        parser.error("aggregate options require --aggregate-oracle")
    if args.window_proxy:
        if not args.metaserver or args.secondary_move_only:
            parser.error("--window-proxy requires the metaserver rebalance scenario")
        if not __debug__:
            parser.error("assertions must be enabled")
        args.window_proxy = args.window_proxy.resolve(strict=True)
    if (args.fail_meta or args.mute_meta) and args.metaserver is None:
        parser.error("--fail-meta and --mute-meta require --metaserver")
    if args.secondary_move_only and not args.extra_raft_shard:
        parser.error("--secondary-move-only requires --extra-raft-shard")
    if args.mixed_secondary_handoff and not (
            args.secondary_move_only and args.retire_secondary_leader and not args.scoped_raft_rpc):
        parser.error("--mixed-secondary-handoff requires a secondary-only leader move with default peer routing")
    binary = args.datanode.resolve()
    metaserver = args.metaserver.resolve() if args.metaserver else None
    stop_meta_during_move = args.fail_meta
    mute_during_move = args.mute_meta
    shard_id = 14 if metaserver else 1
    extra_shard = shard_id + 1
    root = Path(tempfile.mkdtemp(prefix="rebalance-voter-processes-"))
    print(f"Logs at {root}", flush=True)
    sockets = [socket.socket() for _ in range(7 if metaserver else 4)]
    for reserved in sockets:
        reserved.bind(("127.0.0.1", 0))
    allocated = {node: f"127.0.0.1:{reserved.getsockname()[1]}"
                 for node, reserved in enumerate(sockets, start=1)}
    addresses = {node: allocated[node] for node in range(1, 5)}
    meta_addresses = {node: addr for node, addr in allocated.items() if node > 4}
    for reserved in sockets:
        reserved.close()
    peers = ",".join(f"{node}={addr}" for node, addr in addresses.items())
    old_voters, new_voters = [1, 2, 3], [1, 2, 4]
    extra_old_voters, extra_learner = [1, 2, 4], 3
    processes = {}

    def start(node):
        data = root / str(node)
        data.mkdir(exist_ok=True)
        config = dict(os.environ, TS_SERVER_RAFT="true", TS_RAFT_NODE_ID=str(node),
                      TS_RAFT_SHARD_SCOPED_RPC="true" if args.scoped_raft_rpc else "false",
                      TS_RAFT_SHARD_ID=str(shard_id), TS_SHARD_ID=str(shard_id),
                      TS_RAFT_NODES=peers, TS_SERVER_NODE_ID=str(node),
                      TS_RAFT_INITIAL_LEARNERS="4", TS_RAFT_WAL_DIR=str(data / "raft"),
                      TS_SERVER_BIND_ADDR=addresses[node], TS_SERVER_ADDR=addresses[node],
                      TS_META_ADMIN_TOKEN=admin_token, TS_RAFT_AUTH_TOKEN=admin_token)
        if args.window_proxy:
            config.update(TS_META_ADDR=control, TS_STANDALONE="0", TS_SERVER_ADVERTISE_ADDR=addresses[node])
        if args.aggregate_oracle is not None:
            config.update(TS_RAFT_ENABLE_LOCAL_ADMIN="1", TS_RAFT_MAX_APPLIED_LOG_BYTES="16384",
                          TS_RAFT_SNAPSHOT_CHECK_INTERVAL_MS="0")
        config.pop("TS_SERVER_GRPC_BIND_ADDR", None)
        config["TS_RAFT_ADDITIONAL_SHARD_IDS"] = str(extra_shard) if args.extra_raft_shard else ""
        if args.extra_raft_shard:
            config[f"TS_RAFT_NODES_{extra_shard}"] = peers
            config[f"TS_RAFT_INITIAL_LEARNERS_{extra_shard}"] = str(extra_learner)
        if args.mixed_secondary_handoff and node == 1:
            config.update(TS_RAFT_SHARD_ID=str(extra_shard), TS_SHARD_ID=str(extra_shard),
                          TS_RAFT_ADDITIONAL_SHARD_IDS="")
        if args.mixed_secondary_handoff:
            config["RUST_LOG"] = "warn,matrixark_rust_datanode=debug"
        if metaserver and node == 4:
            config["TS_SERVER_JOIN_EMPTY"] = "true"
        with (data / "datanode.log").open("ab") as log:
            processes[node] = subprocess.Popen([binary], env=config, cwd=data,
                                               stdout=log, stderr=subprocess.STDOUT)

    def start_meta(node):
        directory = root / f"meta-{node}"
        directory.mkdir(exist_ok=True)
        group = ",".join(f"{member}={addr}" for member, addr in meta_addresses.items())
        interval = "1500" if stop_meta_during_move or mute_during_move else "250"
        config = dict(os.environ, TS_META_RAFT="true", TS_META_BIND_ADDR=meta_addresses[node],
                      TS_META_RAFT_NODES=group, TS_META_RAFT_NODE_ID=str(node),
                      TS_META_RAFT_PEER_TOKEN="rebalance-process-fixture",
                      TS_META_ADMIN_TOKEN=admin_token,
                      TS_META_PROVISION_HOST_DEDUPLICATE="false",
                      TS_META_AUTO_REBALANCE_INTERVAL_MS=interval,
                      TS_META_REBALANCE_TASK_INTERVAL_MS=interval)
        config.pop("TS_META_GRPC_BIND_ADDR", None)
        with (directory / "metaserver.log").open("ab") as log:
            processes[node] = subprocess.Popen([metaserver], env=config, cwd=directory,
                                               stdout=log, stderr=subprocess.STDOUT)

    def meta_leader():
        for node, addr in meta_addresses.items():
            if processes[node].poll() is not None:
                continue
            try:
                response = request(addr, "/meta/raft/leader")
                if response["status"]["ok"] and response["is_local"]:
                    return addr
            except OSError:
                continue

    def mutate_meta(path, payload):
        def submit():
            addr = meta_leader()
            if addr:
                response = request(addr, path, payload)
                if response["status"]["ok"]:
                    return response
        return wait_for(f"metadata mutation {path}", submit)

    def observe(voters, joint=None, excluded=None, voters_only=False):
        observations = [request(addr, "/raft/rebalance/membership")
                        for node, addr in addresses.items()
                        if node != excluded and (not voters_only or node in voters)]
        if any(item["voters"] != voters or item["joint"] != joint for item in observations):
            return None
        leaders = {(item["leader_id"], item["term"]) for item in observations}
        if len(leaders) == 1:
            return leaders.pop()

    def change(leader, term, finalize):
        result = request(addresses[leader], "/raft/rebalance/change_voters",
                         dict(shard_id=shard_id, leader_id=leader, term=term, finalize=finalize,
                              old_voters=old_voters, new_voters=new_voters))
        return result["ok"]

    def attempt(voters, joint, finalize):
        observed = observe(voters, joint)
        return observed is not None and change(*observed, finalize)

    key = "rebalance-durability-probe"
    initial_value = [17, 33, 255]

    def write_to(node, value):
        result = request(addresses[node], "/raft/propose",
                         dict(command=dict(kind="string_set", key=key, value=value)))
        return result["status"]["ok"]

    def verifies_value(node, value):
        result = request(addresses[node], "/raft/read",
                         dict(node_id=node, command=dict(kind="string_get", key=key)))
        return result["status"]["ok"] and result["response"].get("value") == value

    def observe_extra(voters, joint=None):
        observations = [request(addresses[node], f"/raft/shards/{extra_shard}/rebalance/membership")
                        for node in voters]
        if any(item["shard_id"] != extra_shard or item["voters"] != voters or item["joint"] != joint
               for item in observations):
            return None
        leaders = {(item["leader_id"], item["term"]) for item in observations}
        if len(leaders) == 1:
            return leaders.pop()

    def extra_execute(command, voters=extra_old_voters):
        observed = observe_extra(voters)
        if observed is not None:
            leader, _ = observed
            result = request(addresses[leader], "/execute", dict(shard_id=extra_shard, command=command))
            if result["status"]["ok"]:
                return result

    def verify_legacy_vote_route(leader, term):
        target = next(node for node in extra_old_voters if node != leader)
        status = request(addresses[leader], f"/raft/shards/{extra_shard}/status")
        local = next(node for node in status["nodes"] if node["node_id"] == leader)
        vote = dict(
            shard_id=extra_shard, candidate_id=leader, target_id=target, term=term + 1,
            last_log_index=local["last_log_index"], last_log_term=term, pre_vote=True,
            rpc=dict(auth_token=admin_token, deadline_ms=1000, request_id="legacy-shard-vote"))
        if not request(addresses[target], "/raft/request_vote", vote)["vote_granted"]:
            return False
        vote["rpc"]["auth_token"] = "invalid-test-token"
        try:
            request(addresses[target], "/raft/request_vote", vote)
        except urllib.error.HTTPError as error:
            assert error.code == 403
        else:
            raise AssertionError("unscoped peer vote accepted with invalid authentication")
        return True

    def replace_extra_voter():
        leader, _ = wait_for("second group leader", lambda: observe_extra(extra_old_voters))
        try:
            request(addresses[leader], f"/raft/shards/{extra_shard}/control/accept_leadership",
                    dict(node_id=leader), authenticate=False)
        except urllib.error.HTTPError as error:
            assert error.code == 401
        else:
            raise AssertionError("leadership handoff accepted without peer authentication")
        retired = leader if args.retire_secondary_leader else next(
            node for node in reversed(extra_old_voters) if node != leader)
        extra_voters = sorted((set(extra_old_voters) - {retired}) | {extra_learner})
        extra_joint = dict(old_voters=extra_old_voters, new_voters=extra_voters)

        def submit(finalize):
            if observe_extra(extra_voters):
                return finalize
            observed = observe_extra(extra_old_voters, extra_joint if finalize else None)
            if observed is not None:
                leader, term = observed
                result = request(addresses[leader], "/raft/rebalance/change_voters",
                                 dict(shard_id=extra_shard, leader_id=leader, term=term,
                                      finalize=finalize, **extra_joint))
                if not result["ok"]:
                    raise ValueError(result)
                return not finalize

        wait_for("enter joint consensus in the second group", lambda: submit(False))
        wait_for("finalize the second group's voter replacement", lambda: submit(True))
        moved = wait_for("second group still serves its value", lambda: extra_execute(
            dict(kind="string_get", key=key), extra_voters))
        assert moved["response"]["value"] == [123]
        print(f"Shard {extra_shard} independently replaced peer {retired} with peer {extra_learner}.")
        return extra_voters

    try:
        if args.window_proxy:
            for node in meta_addresses:
                start_meta(node)
            control = wait_for("metadata leader before starting data nodes", meta_leader)
        for node in addresses:
            start(node)
        if args.extra_raft_shard:
            wait_for("second group writes an independent value", lambda: extra_execute(
                dict(kind="string_set", key=key, value=[123])))
            assert wait_for("second group reads its value", lambda: extra_execute(
                dict(kind="string_get", key=key)))["response"]["value"] == [123]
            def legacy_vote():
                observed = observe_extra(extra_old_voters)
                return observed is not None and verify_legacy_vote_route(*observed)

            wait_for("unscoped peer vote reaches the secondary group", legacy_vote)
            leader, term = wait_for("secondary leader before stale handoff",
                                    lambda: observe_extra(extra_old_voters))
            follower = next(node for node in extra_old_voters if node != leader)
            def follower_term():
                status = request(addresses[follower], f"/raft/shards/{extra_shard}/status")
                return next(node["current_term"] for node in status["nodes"] if node["node_id"] == follower)

            before = follower_term()
            stale = request(addresses[follower], f"/raft/shards/{extra_shard}/control/accept_leadership",
                            dict(node_id=follower, leader_id=leader, term=term - 1))
            assert not stale["ok"], f"stale handoff was accepted: {stale}"
            assert follower_term() == before, "stale handoff raised the follower term"
            assert observe_extra(extra_old_voters) == (leader, term), "stale handoff changed leadership"
        if args.mixed_secondary_handoff:
            def primary_signature():
                peers = [request(addresses[node], f"/raft/shards/{shard_id}/rebalance/membership")
                         for node in (2, 3, 4)]
                if any(peer["voters"] != old_voters or peer["joint"] is not None for peer in peers):
                    return None
                leaders = {(peer["leader_id"], peer["term"]) for peer in peers}
                if len(leaders) == 1:
                    leader, term = leaders.pop()
                    if leader in (2, 3):
                        status = request(addresses[leader], f"/raft/shards/{shard_id}/status")
                        local = next(peer for peer in status["nodes"] if peer["node_id"] == leader)
                        if local["role"] == "Leader" and local["current_term"] == term:
                            return leader, term

            def lead_from_single_group():
                observed = observe_extra(extra_old_voters)
                if observed is None:
                    return
                if observed[0] == 1:
                    return True
                request(addresses[1], f"/raft/shards/{extra_shard}/control/accept_leadership",
                        dict(node_id=1, leader_id=observed[0], term=observed[1]))

            wait_for("single-group datanode leads the secondary shard", lead_from_single_group)
            primary_before = wait_for("stable primary group before handoff", primary_signature)
            extra_voters = replace_extra_voter()
            assert extra_voters == [2, 3, 4], extra_voters
            assert primary_signature() == primary_before, "secondary handoff changed the primary term"
            scoped_path = f"/raft/shards/{extra_shard}/control/accept_leadership"
            assert any(scoped_path in (root / str(node) / "datanode.log").read_text()
                       for node in (2, 3, 4)), "single-group sender did not use a scoped handoff"
            return
        original_leader, original_term = wait_for("initial voter configuration", lambda: observe(old_voters))
        if args.secondary_move_only:
            extra_voters = replace_extra_voter()
            processes[extra_learner].terminate()
            processes[extra_learner].wait(timeout=10)
            start(extra_learner)
            wait_for("promoted voter keeps the secondary membership after restart",
                     lambda: observe_extra(extra_voters))
            assert observe(old_voters), "second group replacement affected the first group"
            return
        leader_address = addresses[original_leader]
        scoped = request(leader_address, f"/raft/shards/{shard_id}/rebalance/membership")
        assert scoped["shard_id"] == shard_id
        assert scoped["leader_id"] == original_leader
        status = request(leader_address, f"/raft/shards/{shard_id}/status")
        assert status["leader_id"] == original_leader
        for endpoint in ("status", "rebalance/membership"):
            try:
                request(leader_address, f"/raft/shards/{shard_id + 999}/{endpoint}")
            except urllib.error.HTTPError as error:
                assert error.code == 409
            else:
                raise AssertionError(f"wrong shard accepted for {endpoint}")
        for endpoint in ("append_entries", "request_vote", "install_snapshot", "install_snapshot_chunk"):
            for requested_shard, expected_status in ((shard_id, 403), (shard_id + 999, 409)):
                try:
                    request(leader_address, f"/raft/shards/{requested_shard}/{endpoint}", {},
                            authenticate=False)
                except urllib.error.HTTPError as error:
                    assert error.code == expected_status
                else:
                    raise AssertionError(f"invalid request accepted for {endpoint}")
        try:
            request(addresses[original_leader], "/raft/rebalance/change_voters", {}, authenticate=False)
        except urllib.error.HTTPError as error:
            assert error.code == 401, error
        else:
            raise AssertionError("voter change endpoint accepted a request without authorization")
        assert not change(original_leader, original_term + 1, False), (
            "voter change endpoint accepted a request for the wrong election term"
        )
        def write_initial_value():
            observed = observe(old_voters)
            return observed is not None and write_to(observed[0], initial_value)

        wait_for("write before rebalance", write_initial_value)
        if metaserver:
            if not args.window_proxy:
                for node in meta_addresses:
                    start_meta(node)
            for node, addr in addresses.items():
                mutate_meta("/servers/register", dict(server_addr=addr, node_id=node))
            for shard, owner in enumerate([1] * 3 + [2] * 3 + [3] * 8, start=1):
                mutate_meta("/register_shard", dict(shard_id=shard, server_addr=addresses[owner]))
            mutate_meta("/namespaces", dict(namespace="rebalance"))
            mutate_meta("/tables", dict(namespace="rebalance", table_name="table",
                                        first_shard_id=1, shard_count=14, replica_count=3))
            stopped_meta = None
            if stop_meta_during_move or mute_during_move:
                joint = dict(old_voters=old_voters, new_voters=new_voters)
                wait_for("joint configuration before metaserver interruption",
                         lambda: observe(old_voters, joint))
                active_meta = wait_for("metaserver leader before failure", meta_leader)
                before = request(active_meta, f"/shards/{shard_id}")["location"]["server_addr"]
                assert before == addresses[3], before
            if mute_during_move:
                mutate_meta("/meta/mute", {})
            if stop_meta_during_move:
                stopped_meta = next(node for node, addr in meta_addresses.items() if addr == active_meta)
                processes[stopped_meta].kill()
                processes[stopped_meta].wait(timeout=10)
                successor = wait_for("successor metaserver leader", meta_leader)
                assert successor != active_meta
                print(f"Stopped metaserver {stopped_meta} during joint consensus. Successor at {successor}.", flush=True)
            if mute_during_move:
                deadline = time.monotonic() + 3.5
                while time.monotonic() < deadline:
                    assert observe(old_voters, joint), "rebalance advanced while metadata was muted"
                    assert request(addresses[3], f"/get_info/{shard_id}")["status"]["ok"]
                    current_meta = meta_leader()
                    route = request(current_meta, f"/shards/{shard_id}")["location"]["server_addr"]
                    assert route == addresses[3], "shard route changed while metadata was muted"
                    time.sleep(0.2)
                mutate_meta("/meta/resume", {})
                print("Joint consensus stayed in place while metadata was muted.", flush=True)
            wait_for("metaserver replaces data voters", lambda: observe(new_voters))

            def source_unloaded():
                return not request(addresses[3], f"/get_info/{shard_id}")["status"]["ok"]

            wait_for("metaserver unloads the retired source", source_unloaded)
            route = request(meta_leader(), f"/shards/{shard_id}")["location"]["server_addr"]
            assert route in {addresses[voter] for voter in new_voters}, route
            serving_voter = next(node for node, addr in addresses.items() if addr == route)
            wait_for("acknowledged value survives metaserver rebalance",
                     lambda: verifies_value(serving_voter, initial_value))
            if stopped_meta is not None:
                start_meta(stopped_meta)
                wait_for("restarted metaserver sees the replacement route",
                         lambda: request(meta_addresses[stopped_meta], f"/shards/{shard_id}")
                         .get("location", {}).get("server_addr") == route)
            if args.extra_raft_shard:
                retained = wait_for("second Raft group retained its voters and its value",
                                    lambda: extra_execute(dict(kind="string_get", key=key)))
                assert retained["response"]["value"] == [123]
                print(f"Shard {extra_shard} kept voters {extra_old_voters} and its independent value.")
                replace_extra_voter()
                assert observe(new_voters), "second group replacement affected the first group"
            if args.window_proxy:
                import base64

                rows = json.loads(Path(__file__).with_name("window_failover.json").read_text())

                def command(i, read):
                    key, samples = rows[i]
                    if not read:
                        points = [
                            dict(timestamp_ms=t, value=list(base64.b64decode(v)))
                            for t, v in zip([100, 99, 101], samples)
                        ]
                        return dict(
                            kind="feature_append_with_policy",
                            key=key,
                            points=points,
                            policy="merge_reduce",
                            retry_token=None,
                        )
                    spec = dict(
                        window={"between": dict(start_ms=100, end_ms=101)},
                        score={"ratio": dict(numerator="impressions", denominator="clicks")},
                        top_k=10,
                        filters=[],
                        project=[],
                    )
                    return dict(kind="window_reduce_rank", key=key, spec=spec)

                import contextlib

                with contextlib.ExitStack() as stack:
                    proxies = []
                    for slot in range(2):
                        with socket.socket() as listener:
                            listener.bind(("127.0.0.1", 0))
                            addr = f"127.0.0.1:{listener.getsockname()[1]}"
                        folder = root / f"proxy-{slot}"
                        folder.mkdir()
                        log = stack.enter_context(open(folder / "server.log", "wb"))
                        config = dict(
                            os.environ,
                            TS_PROXY_BIND_ADDR=addr,
                            TS_META_ADDR=meta_leader(),
                            TS_PROXY_NAMESPACE="rebalance",
                            TS_META_ADMIN_TOKEN=admin_token,
                            TS_RAFT_AUTH_TOKEN=admin_token,
                        )
                        proc = subprocess.Popen(
                            [args.window_proxy], cwd=folder, env=config, stdout=log, stderr=subprocess.STDOUT
                        )
                        stack.callback(proc.wait)
                        stack.callback(proc.kill)
                        proxies.append(addr)

                        def ready():
                            try:
                                with socket.create_connection(
                                    ("127.0.0.1", int(addr.split(":")[1])), timeout=0.2
                                ):
                                    return True
                            except OSError:
                                return False

                        wait_for("proxy started", ready)

                    def operation(i, read, copies=1):
                        body = dict(shard_id=shard_id, command=command(i, read))
                        t = time.monotonic()
                        # Cross the single-command and batch paths in both directions.
                        proxy = proxies[(i + int(read)) % 2]
                        if (i + int(read)) % 2:
                            batch = request(proxy, "/batch_execute", dict(
                                shard_id=shard_id, commands=[body["command"]]
                            ))
                            if batch["status"]["ok"]:
                                assert len(batch["responses"]) == 1, batch
                                r = batch["responses"][0]
                            else:
                                r = batch
                        else:
                            r = request(proxy, "/execute", body)
                        print(
                            "proxy",
                            i,
                            read,
                            round(1000 * (time.monotonic() - t), 2),
                            r["status"]["code"],
                            flush=True,
                        )
                        if not r["status"]["ok"] and not read:
                            time.sleep(0.5)
                            # The published route may still name the killed leader.
                            # Keep the original failure and probe each voter independently.
                            for voter in new_voters:
                                if processes[voter].poll() is not None:
                                    continue
                                try:
                                    check = request(addresses[voter], "/raft/read", dict(
                                        node_id=voter, command=command(i, True)))
                                except (OSError, ValueError) as error:
                                    check = repr(error)
                                print("read-back after failed write", i, voter, check, flush=True)
                        assert r["status"]["ok"], r
                        out = r["response"]
                        if read:
                            rank = out["ranked"]
                            assert (
                                rank["samples"] == 2 and len(rank["rows"]) == 2 and not rank.get("refused")
                            ), rank
                            for row, mid, total in zip(
                                rank["rows"], [i + 5001, i + 1], [2, 3 * ((i + 1) % 39 + 1)]
                            ):
                                assert (
                                    row["lanes"] == [200 * copies, total * copies]
                                    and row["member"] == {"u64": mid}
                                    and row["score"] == 200 // total
                                    and row["last_ms"] == 101
                                ), row
                        else:
                            assert (
                                out["samples_written"] == 3
                                and out["cells_created"] == 6
                                and out["cells_merged"] == 0
                            ), out
                        return out

                    expected = {}
                    for i in range(12):
                        operation(i, False)
                        expected[i] = operation(i, True)
                    leader, term = wait_for(
                        "leader before kill", lambda: observe(new_voters, voters_only=True)
                    )
                    if args.aggregate_oracle is not None:
                        from aggregate_maintenance import Sweep
                        sweep = Sweep(request, proxies, shard_id, args.aggregate_oracle,
                                      args.aggregate_sha256, args.aggregate_cases or 4096)
                        sweep.online(leader, addresses[leader])
                        sweep.verify("before-kill")
                    stream = None
                    if os.getenv("TEST_WINDOW_CONTINUITY") == "1":
                        from window_continuity import Continuity
                        stream = Continuity(stack, request, proxies, shard_id, command, expected[0])
                    print("killing data leader", leader, term, "route voter", serving_voter, flush=True)
                    began = time.monotonic()
                    processes[leader].kill()
                    processes[leader].wait(timeout=10)
                    killed = time.monotonic()
                    if stream:
                        stream.leader_stopped.set()

                    def successor():
                        result = observe(new_voters, excluded=leader, voters_only=True)
                        return result if result and result[0] != leader and result[1] > term else None

                    elected, _ = wait_for("new majority", successor, 0.05)
                    print("election", elected, round(time.monotonic() - began, 3), flush=True)
                    for i, want in expected.items():
                        reply = request(
                            addresses[elected], "/raft/read", dict(node_id=elected, command=command(i, True))
                        )
                        assert reply["status"]["ok"] and reply["response"] == want, reply
                    print("successor verified 12 acknowledged keys", flush=True)
                    errors = {}

                    def recovered():
                        r = request(proxies[0], "/execute", dict(shard_id=shard_id, command=command(0, True)))
                        if not r["status"]["ok"]:
                            code = r["status"]["code"]
                            errors[code] = errors.get(code, 0) + 1
                            if errors[code] in (1, 10, 50, 100, 250):
                                print(
                                    "proxy unavailable",
                                    r["status"],
                                    errors,
                                    request(meta_leader(), f"/shards/{shard_id}"),
                                    flush=True,
                                )
                            return False
                        assert r["response"] == expected[0], r
                        return True

                    wait_for("proxy continuity", recovered, 0.05)
                    print(
                        "first proxy recovery seconds", round(time.monotonic() - began, 3), errors, flush=True
                    )
                    copies = stream.finish(began, killed) if stream else 1
                    if stream:
                        expected[23] = operation(23, True, copies)
                    for i in range(12, 23 if stream else 24):
                        operation(i, False)
                        expected[i] = operation(i, True)
                    if sweep is not None:
                        sweep.verify("after-kill")
                        sweep.inspect_stopped_leader(root, leader)
                    start(leader)
                    wait_for("rejoin", lambda: observe(new_voters, voters_only=True))
                    for i, want in expected.items():
                        assert operation(i, True, copies if i == 23 else 1) == want

                        def caught_up():
                            r = request(
                                addresses[leader],
                                "/raft/read",
                                dict(node_id=leader, command=command(i, True)),
                            )
                            return r["status"]["ok"] and r["response"] == want

                        wait_for("restarted replica catchup", caught_up)
                    if stream:
                        print("verified stream after restart", json.dumps(dict(
                            key=23, first_token=100000, last_token=99999 + copies,
                            copies=copies, rows=expected[23]["ranked"]["rows"])), flush=True)
                    if sweep is not None:
                        sweep.verify("rejoined-voter", (leader, addresses[leader]))
                        sweep.check_progress()
                    print("PASS 24 cross-proxy rankings, leader kill and restart")

            print(f"Metaserver moved shard {shard_id}, published route {route}, and unloaded peer 3.")
            return
        wait_for("commit joint configuration", lambda: attempt(old_voters, None, False))
        joint = dict(old_voters=old_voters, new_voters=new_voters)
        wait_for("joint configuration on every peer", lambda: observe(old_voters, joint))
        wait_for("finalize replacement", lambda: attempt(old_voters, joint, True))
        wait_for("replacement configuration on every peer", lambda: observe(new_voters))
        processes[3].terminate()
        processes[3].wait(timeout=10)
        start(3)
        leader, _ = wait_for("replacement configuration after peer restart", lambda: observe(new_voters))
        print(f"Restarted retired peer 3. Stopping leader {leader}.", flush=True)
        processes[leader].terminate()
        processes[leader].wait(timeout=10)

        def new_leader():
            result = observe(new_voters, excluded=leader, voters_only=True)
            return result if result and result[0] != leader else None

        elected, _ = wait_for("leader election with replacement voters", new_leader)
        wait_for("acknowledged value survives data leader loss",
                 lambda: verifies_value(elected, initial_value))
        updated_value = [19, 31, 253]
        wait_for("successor leader accepts a new write", lambda: write_to(elected, updated_value))
        start(leader)
        wait_for("replacement survives leader restart", lambda: observe(new_voters))
        wait_for("restarted peer catches up to the successor write",
                 lambda: verifies_value(leader, updated_value))
        print(f"Committed {old_voters} to {new_voters}, restarted peer 3, and elected peer {elected} after stopping peer {leader}.")
    except Exception:
        if metaserver:
            for node, addr in meta_addresses.items():
                process = processes.get(node)
                if process is not None and process.poll() is None:
                    try:
                        leader = request(addr, "/meta/raft/leader")
                        location = request(addr, f"/shards/{shard_id}")
                        owner = (location.get("location") or {}).get("server_addr")
                        print(f"metadata peer {node}: leader={leader.get('is_local')}, "
                              f"shard={shard_id}, owner={owner}, "
                              f"status={(location.get('status') or {}).get('code')}", flush=True)
                    except (OSError, ValueError) as error:
                        print(f"metadata peer {node}: {error}", flush=True)
        for node, process in processes.items():
            if node in addresses and process.poll() is None:
                try:
                    print(node, request(addresses[node], "/raft/status"), flush=True)
                    print(node, request(addresses[node], "/raft/rebalance/membership"), flush=True)
                    info_reply = request(addresses[node], f"/get_info/{shard_id}")
                    info = info_reply.get("info") or {}
                    fields = ("loaded", "recovering", "local_node_id", "shard_id")
                    readiness = {field: info.get(field) for field in fields}
                    print(f"datanode {node}: shard admission fields {readiness}", flush=True)
                    if args.extra_raft_shard:
                        print(node, request(addresses[node],
                                           f"/raft/shards/{extra_shard}/rebalance/membership"), flush=True)
                except (OSError, ValueError):
                    pass
        raise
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
