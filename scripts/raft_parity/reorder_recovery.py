"""Replay a full five-entry ranking prefix after 160 out-of-order heartbeats.

Run with the data node binary as argv[1] and generated Python proto modules
on PYTHONPATH. All three voters run on private loopback addresses.
"""

import json
import sys
import time
from pathlib import Path

from audit_aggregate_wal import Command, read_log
from isolated_restart import assert_ranking
from partition_rank import PeerLinks
from temporalstore.v1.temporalstore_pb2 import FEATURE_WRITE_POLICY_MERGE_REDUCE
from window_batch import command
from window_lost_reply import submit

import live

links = PeerLinks()


def run(root, children, addrs, leader, start):
    lead = leader()
    follower = next(i for i in addrs if i != lead)

    def status(n):
        return live.rpc(addrs[n], "/raft/status")

    def read(n, i):
        return live.rpc(
            addrs[n], "/raft/read", {"node_id": n, "command": command(i, True)}
        )

    assert submit(addrs[lead], 0, False)["cells_created"] == 6
    deadline = time.monotonic() + 10
    while status(follower)["commit_index"] < status(lead)["commit_index"]:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    for pair, link in links.links.items():
        if follower in pair:
            link.cut.set()
    time.sleep(0.05)
    for i in range(1, 6):
        assert submit(addrs[lead], i, False)["cells_created"] == 6
    s = status(lead)
    tip = s["commit_index"]
    term = s["current_term"]
    assert status(follower)["commit_index"] < tip
    # Keep the real link down so an intervening valid heartbeat cannot drain the depth.
    for i in range(160):
        r = live.rpc(
            addrs[follower],
            "/raft/append_entries",
            {
                "rpc": {
                    "auth_token": live.token,
                    "deadline_ms": 2000,
                    "request_id": f"gap-{i}",
                },
                "shard_id": 1,
                "leader_id": lead,
                "target_id": follower,
                "term": term,
                "entries": [],
                "prev_log_index": tip,
                "prev_log_term": term,
                "leader_commit": tip,
            },
        )
        assert (
            not r["success"] and r["reject_reason"] == "out_of_order_append_queued"
        ), r
    print(
        json.dumps(
            {
                "lead": lead,
                "follower": follower,
                "tip": tip,
                "term": term,
                "prior": status(follower)["commit_index"],
                "gaps": 160,
            }
        ),
        flush=True,
    )
    path = root / str(lead) / "raft" / "shard-1" / f"node-{lead}.segments"
    (wal,) = path.glob("*.wal")
    entries, _ = read_log(wal, 1, tip)
    prior = status(follower)["commit_index"]
    assert tip - prior == 5 and prior > 0
    batch = []
    for i, e in enumerate(entries[prior:], 1):
        cmd = Command.FromString(e.command.sdk_command).feature_append_with_policy
        body = dict(command(i), retry_token=(i + 1) * 991)
        assert cmd.key == body["key"] and cmd.retry_token == body["retry_token"]
        assert cmd.policy == FEATURE_WRITE_POLICY_MERGE_REDUCE
        assert body["points"] == [
            {"timestamp_ms": p.timestamp_ms, "value": list(p.value)} for p in cmd.points
        ]
        batch.append(
            {
                "term": e.term,
                "index": e.index,
                "shard_id": e.shard_id,
                "command": body,
                "leader_time_ms": e.leader_time_ms,
            }
        )
    prefix = {
        "rpc": {
            "auth_token": live.token,
            "deadline_ms": 2000,
            "request_id": "deliver-prefix",
        },
        "shard_id": 1,
        "leader_id": lead,
        "target_id": follower,
        "term": term,
        "entries": batch,
        "prev_log_index": prior,
        "prev_log_term": entries[prior - 1].term,
        "leader_commit": tip,
    }
    begin = time.monotonic()
    reply = live.rpc(addrs[follower], "/raft/append_entries", prefix)
    print(json.dumps(reply), flush=True)
    assert reply["success"] and reply["match_index"] == tip, reply
    assert status(follower)["commit_index"] == tip
    for link in links.links.values():
        link.cut.clear()
        link.healed.set()
    assert submit(addrs[lead], 6, False)["cells_created"] == 6
    final = status(lead)["commit_index"]
    assert final > tip
    while status(follower)["commit_index"] < final:
        assert time.monotonic() - begin < 8, (status(follower)["commit_index"], final)
        time.sleep(0.01)
    elapsed = time.monotonic() - begin
    for node in addrs:
        for i in range(7):
            assert_ranking(read(node, i), i)
    print(
        json.dumps(
            {
                "recovery_s": elapsed,
                "final": final,
                "reads": 21,
                "term": status(lead)["current_term"],
            }
        ),
        flush=True,
    )
    assert status(lead)["current_term"] == term and elapsed < 1


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("requires assertions")
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    links = PeerLinks()
    try:
        live.cluster(
            run,
            peer_map=links.peers,
            extra_flags={
                "RAFT_ELECTION_TICK_MS": 400,
                "RAFT_HEARTBEAT_INTERVAL_MS": 100,
            },
        )
    finally:
        links.close()
