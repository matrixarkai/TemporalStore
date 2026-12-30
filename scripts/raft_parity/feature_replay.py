"""Check every feature fixture on private copies of all three Raft WALs."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sys
import time
from queue import SimpleQueue

import live


def run(root, children, addrs, leader, start):
    def check(node, case, timings):
        for query, expected in zip(case["queries"], case["expected"], strict=True):
            lo, hi, count = query
            cmd = dict(kind="feature_query", key=case["key"], start_ms=lo,
                       end_ms=hi, count=count)
            sent = time.monotonic_ns()
            reply = live.rpc(addrs[node], "/raft/read", dict(node_id=node, command=cmd))
            timings.put((time.monotonic_ns()-sent)//1000)
            if not reply["status"]["ok"]:
                yield ("refused", node, case["key"], query, reply["status"])
                continue
            points = [[p["timestamp_ms"], bytes(p["value"]).decode()]
                      for p in reply["response"]["points"]]
            if points != expected:
                yield ("stale_or_incorrect", node, case["key"], query, expected, points)

    def audit(phase, voters):
        begin = time.monotonic()
        def state():
            return {n: live.rpc(addrs[n], "/raft/status")["commit_index"] for n in voters}
        before = state()
        timings = SimpleQueue()
        with ThreadPoolExecutor(12) as pool:
            tasks = [(n, c) for c in cases for n in voters]
            failures = [err for errors in pool.map(lambda a: list(check(*a, timings)), tasks)
                        for err in errors]
        after = state()
        samples = sorted(timings.get() for _ in range(timings.qsize()))
        assert len(samples) == len(voters)*sum(len(c["queries"]) for c in cases)
        stalls = sum(t > 1_000_000 for t in samples)
        (root / f"{phase}.json").write_text(json.dumps(failures))
        print(json.dumps(dict(phase=phase, queries=len(voters)*sum(len(c["queries"]) for c in cases),
                              max_us=max(samples), p99_us=samples[(99*len(samples)-1)//100],
                              over_one_second=stalls, errors=Counter(x[0] for x in failures), before=before, after=after,
                              seconds=time.monotonic()-begin)), flush=True)
        return not failures and not stalls and before == after

    first = leader()
    ok = audit("cold", sorted(addrs))
    # Keep probing both surviving SDK endpoints across the election. Do not
    # silently retry refusals or turn a successful stale result into a timeout.
    case = next(c for c in cases if c["expected"][0])
    lo, hi, count = case["queries"][0]
    cmd = dict(kind="feature_query", key=case["key"], start_ms=lo, end_ms=hi, count=count)
    voters = sorted(set(addrs) - {first})

    def probe(n):
        reply = live.rpc(addrs[n], "/execute", dict(shard_id=1, command=cmd))
        if not reply["status"]["ok"]:
            return n, reply["status"]["code"], None
        points = [[p["timestamp_ms"], bytes(p["value"]).decode()]
                  for p in reply["response"]["points"]]
        return n, "ok", points == case["expected"][0]

    assert probe(first) == (first, "ok", True)
    stopped = time.monotonic()
    children[first].kill()
    children[first].wait(timeout=10)
    events = []
    with ThreadPoolExecutor(2) as pool:
        while time.monotonic()-stopped < 10:
            responses = list(pool.map(probe, voters))
            events.append(dict(elapsed_s=time.monotonic()-stopped, responses=responses))
            if any(match is True for _, _, match in responses):
                break
            time.sleep(.01)
    (root / "election.json").write_text(json.dumps(events))
    stale = sum(match is False for e in events for _, _, match in e["responses"])
    restored = any(match is True for _, _, match in events[-1]["responses"])
    elapsed = events[-1]["elapsed_s"]
    print(json.dumps(dict(primary_read_restored=restored, elapsed_s=elapsed, stale=stale,
                          statuses=Counter(code for e in events for _, code, _ in e["responses"]))),
          flush=True)
    ok &= restored and not stale and elapsed <= 1
    second = leader()
    assert second != first
    print(json.dumps(dict(old=first, successor=second, leader_observed_s=time.monotonic()-stopped)), flush=True)
    ok &= audit("successor", sorted(set(addrs)-{first}))
    start(first)
    leader()
    deadline = time.monotonic()+10
    while True:
        try:
            status = live.rpc(addrs[first], "/raft/status")
            local = next(r for r in status["nodes"] if r["node_id"] == first)
            if local["applied_index"] >= live.rpc(addrs[second], "/raft/status")["commit_index"]:
                break
        except OSError:
            pass
        assert time.monotonic() < deadline
        time.sleep(.02)
    ok &= audit("rejoined", sorted(addrs))
    assert ok, root


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    cases = [json.loads(line) for line in Path(sys.argv[2]).read_text().splitlines()]
    assert cases and all(c["queries"] for c in cases)
    live.cluster(run, seed_wal=Path(sys.argv[3]).resolve(strict=True))
