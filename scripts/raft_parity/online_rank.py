"""Run continuous ranked reads and mutations through an RF3 snapshot and recovery."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import sys
from threading import Event, Lock
import time

import live
from isolated_restart import assert_ranking
from rank_wire import HEADER, field, uint
from window_batch import command as fixture_command, rows


def cell(member, clicks, previous=0):
    lanes = uint(200) + uint(2*clicks)
    return field(1, b"\x08" + uint(member - previous) + field(3, uint(member % 7)) + field(4, lanes))


def command(i, read=False):
    # Give every key two unique members so a reply from another entity cannot pass.
    cmd = fixture_command(0, read)
    cmd["key"] = f"cells\x1ft0005:shown\x1fu{i+1:016x}\x1fh0003\x1fh0002"
    if not read:
        for point, factor in zip(cmd["points"], (2, 50, 1), strict=True):
            cells = cell(i+1, ((i+1) % 39 + 1)*factor) + cell(i+5001, 1, previous=i+1)
            point["value"] = list(HEADER + field(2, b"\x10\x01" + cells))
        if i < len(rows):
            assert cmd == fixture_command(i)
        cmd["retry_token"] = (i+1)*991
    return cmd


def measure(samples, begin, finish):
    completed = sorted(end for _, end, _ in samples)
    assert completed[0] < begin < finish < completed[-1]
    assert all(sent < end for sent, end, _ in samples)
    overlap = sum(sent < finish and end > begin for sent, end, _ in samples)
    assert overlap, "no request overlapped the snapshot"
    latency = sorted((end-sent+999)//1000 for sent,end,_ in samples)
    return dict(ops=len(samples), max_us=max(latency), overlap=overlap,
                completed_during=sum(begin <= end <= finish for end in completed),
                p99_us=latency[(len(latency)*99-1)//100],
                max_gap_us=(max(b-a for a,b in zip(completed,completed[1:]))+999)//1000)


def verify(root, children, addrs, leader, start):
    primary = leader()
    addr = addrs[primary]
    stop = Event()
    lock = Lock()
    receipts = []
    events = {"write": [], "read": []}

    def write(i):
        sent = time.monotonic_ns()
        result = live.rpc(addr, "/execute", dict(shard_id=1, command=command(i)))
        assert result["status"]["ok"], result
        reply = result["response"]
        end = time.monotonic_ns()
        assert reply["cells_created"] == 6 and not reply.get("replayed"), reply
        with lock:
            receipts.append(i)
            events["write"].append((sent, end, i))

    def writer(worker):
        for i in range(1+worker, count+1, 4):
            write(i)

    def reader(worker):
        while not stop.is_set():
            with lock:
                key = receipts[-1] if worker else 0
            sent = time.monotonic_ns()
            reply = live.rpc(addr, "/execute", dict(shard_id=1, command=command(key, True)))
            end = time.monotonic_ns()
            assert_ranking(reply, key)
            with lock:
                events["read"].append((sent, end, key))

    write(0)
    with ThreadPoolExecutor(6) as pool:
        readers = [pool.submit(reader, n) for n in range(2)]
        writers = [pool.submit(writer, n) for n in range(4)]
        try:
            deadline = time.monotonic()+30
            while True:
                with lock:
                    ready = len(receipts) >= count//3 and len(events["read"]) >= 2
                if ready:
                    break
                for job in writers + readers:
                    if job.done():
                        job.result()
                assert time.monotonic()<deadline
                time.sleep(.002)
            holds = []
            while True:
                begin = time.monotonic_ns()
                result = live.rpc(addr, "/raft/control/trigger_snapshot", dict(node_id=primary))
                finish = time.monotonic_ns()
                assert result["status"]["ok"], result
                report = result["report"]
                if report["triggered"]:
                    break
                assert report["reason"] == "held_for_a_follower_still_catching_up", result
                holds.append((begin, finish, report["applied_index"]))
                assert not all(job.done() for job in writers), ("no online snapshot", holds)
                assert time.monotonic() < deadline, holds
                time.sleep(.005)
            print(json.dumps(dict(snapshot=report, holds=holds)), flush=True)
            for job in writers:
                job.result()
        finally:
            stop.set()
        for job in readers:
            job.result()

    assert sorted(receipts) == list(range(count+1))
    assert 0 < result["report"]["applied_index"] < len(receipts)
    (root/"timeline.json").write_text(json.dumps(dict(events=events, snapshot=[begin, finish], holds=holds)))
    metrics = {name: measure(samples, begin, finish) for name,samples in events.items()}
    print(json.dumps(metrics), flush=True)
    for child in children.values():
        child.kill()
    for child in children.values():
        child.wait(timeout=10)
    for n in addrs:
        start(n)
    leader()
    deadline = time.monotonic()+20
    for n in addrs:
        while True:
            status = live.rpc(addrs[n], "/raft/status")
            local = next(s for s in status["nodes"] if s["node_id"] == n)
            if local["applied_index"] >= len(receipts):
                break
            assert time.monotonic()<deadline, status
            time.sleep(.02)
    def check(pair):
        n, key = pair
        reply = live.rpc(addrs[n], "/raft/read", dict(node_id=n, command=command(key, True)))
        assert_ranking(reply, key)
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(check, ((n,key) for n in addrs for key in receipts)))
    print("verified after restart",len(receipts)*len(addrs),flush=True)
    assert all(max(m["max_us"],m["max_gap_us"]) <= 1_000_000 for m in metrics.values()), metrics


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    count = int(sys.argv[2])
    assert 32 <= count < 5000
    os.environ["TEST_SNAPSHOT_ADMIN"] = "1"
    os.environ["TS_RAFT_MAX_APPLIED_LOG_BYTES"] = "1"
    live.cluster(verify, extra_flags={"RAFT_SNAPSHOT_CHECK_INTERVAL_MS": 0})
