"""A former leader must promptly reject displaced writes after a partition heals."""

import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import live
from isolated_restart import assert_ranking
from partition_rank import PeerLinks
from window_batch import command

COUNT = 8


def wait_until(check, seconds):
    deadline = time.monotonic() + seconds
    while not check():
        if time.monotonic() >= deadline:
            raise TimeoutError("voter progress deadline exceeded")
        time.sleep(0.01)


def exercise(links, addrs, leader, originals):
    def local(node):
        status = live.rpc(addrs[node], "/raft/status")
        return next(row for row in status["nodes"] if row["node_id"] == node)

    def write(node, key):
        request = dict(command(key), retry_token=(key + 1) * 991)
        reply = live.rpc(addrs[node], "/raft/propose", {"command": request})
        return time.monotonic(), reply

    def submit(node, key):
        _, reply = write(node, key)
        assert reply["status"]["ok"], reply
        assert not reply["response"].get("replayed", False), reply
        assert reply["response"]["cells_created"] == 6, reply
        assert key not in originals
        originals[key] = reply["response"]

    def read(node, key):
        return live.rpc(
            addrs[node], "/raft/read", {"node_id": node, "command": command(key, True)}
        )

    def applied(nodes, index):
        return all(local(node)["applied_index"] == index for node in nodes)

    old = leader()
    submit(old, 0)
    wait_until(lambda: applied(addrs, 1), 8)
    assert_ranking(read(old, 0), 0)
    old_term = local(old)["current_term"]
    majority = sorted(set(addrs) - {old})
    cut = [link for pair, link in links.links.items() if old in pair]
    assert len(cut) == 4
    for link in cut:
        link.cut.set()

    with ThreadPoolExecutor(COUNT) as pool:
        pending = [pool.submit(write, old, key) for key in range(1, COUNT + 1)]
        try:
            wait_until(lambda: local(old)["last_log_index"] == COUNT + 1, 2)
            assert local(old)["commit_index"] == 1
            wait_until(
                lambda: any(local(n)["role"].lower() == "leader" for n in majority), 3
            )
            new = next(n for n in majority if local(n)["role"].lower() == "leader")
            new_term = local(new)["current_term"]
            assert new_term > old_term
            for key in range(COUNT + 1, 2 * COUNT + 1):
                submit(new, key)
            wait_until(lambda: applied(majority, COUNT + 1), 1)
            assert not any(f.done() for f in pending)
        finally:
            healed = time.monotonic()
            for link in cut:
                link.cut.clear()
                link.healed.set()
        wait_until(lambda: applied([old], COUNT + 1), 8)
        apply_delay = time.monotonic() - healed
        replies = [f.result() for f in pending]

    delay = max(t for t, _ in replies) - healed
    statuses = [r["status"] for _, r in replies]
    print(
        f"Local apply observed after {apply_delay:.3f}s, last response after {delay:.3f}s",
        flush=True,
    )
    assert all(not s["ok"] and s["code"] == "raft_error" for s in statuses), statuses
    slots = []
    for status in statuses:
        match = re.fullmatch(
            rf"proposal at index (\d+) in term {old_term} was replaced by a committed entry from term {new_term}",
            status["message"],
        )
        assert match, status
        slots.append(int(match[1]))
    assert sorted(slots) == list(range(2, COUNT + 2))
    assert 0 <= delay < 1, delay

    for node in addrs:
        for key in [0, *range(COUNT + 1, 2 * COUNT + 1)]:
            assert_ranking(read(node, key), key)
        for key in range(1, COUNT + 1):
            reply = read(node, key)
            assert reply["status"]["ok"] and not reply["response"]["ranked"]["rows"], (
                reply
            )
    for key in range(1, COUNT + 1):
        submit(new, key)
    wait_until(lambda: applied(addrs, 2 * COUNT + 1), 8)
    for node in addrs:
        for key in range(2 * COUNT + 1):
            assert_ranking(read(node, key), key)
    print("Verified eight displaced writes and 102 replica reads")


def verify_recovery(addrs, leader, originals):
    node = leader()
    assert sorted(originals) == list(range(2 * COUNT + 1))
    for key, receipt in originals.items():
        request = dict(command(key), retry_token=(key + 1) * 991)
        reply = live.rpc(addrs[node], "/raft/propose", {"command": request})
        assert reply["status"]["ok"], reply
        assert reply["response"] == dict(receipt, replayed=True), reply
    for voter in addrs:
        for key in originals:
            query = {"node_id": voter, "command": command(key, True)}
            assert_ranking(live.rpc(addrs[voter], "/raft/read", query), key)
    print(
        f"Verified {len(originals)} replay receipts and all replica ranks after recovery"
    )


def main():
    if not __debug__:
        raise RuntimeError("requires assertions")
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    links = PeerLinks()
    originals = {}
    seed = None

    def partition(root, children, addrs, leader, start):
        nonlocal seed
        exercise(links, addrs, leader, originals)
        seed = root

    try:
        live.cluster(
            partition,
            peer_map=links.peers,
            extra_flags={
                "RAFT_ELECTION_TICK_MS": 70,
                "RAFT_HEARTBEAT_INTERVAL_MS": 35,
                "RAFT_RPC_RETRIES": 0,
                "RAFT_RPC_DEADLINE_MS": 150,
                "RAFT_GROUP_REDUCER_WRITES": 1,
                "RAFT_ELECTION_MARKER": 0,
            },
        )
    finally:
        links.close()

    assert seed is not None
    # Restore only the durable logs in fresh voter directories, with new ports.
    live.cluster(
        lambda root, children, addrs, leader, start: verify_recovery(
            addrs, leader, originals
        ),
        seed_wal=seed,
        extra_flags={"RAFT_GROUP_REDUCER_WRITES": 1, "RAFT_ELECTION_TICK_MS": 150},
    )


if __name__ == "__main__":
    main()
