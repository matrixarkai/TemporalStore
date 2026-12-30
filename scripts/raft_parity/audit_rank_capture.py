"""Read a stopped window_raft_scale capture on six private replica copies."""
import argparse
import concurrent.futures
import json
import os
from pathlib import Path
import secrets
import shutil
import struct
import subprocess
import tempfile
import time

import live
from window_batch import command


def receipts(root, shard, offset):
    ids = []
    for worker in range(20):
        data = (root / f"ack-{shard-1}-{worker}.le64").read_bytes()
        previous = -1
        for (key,) in struct.iter_unpack("<Q", data):
            assert key >> 32 == shard << 16 | worker
            seq = (key & 0xffffffff) - offset
            assert previous < seq < 2500
            previous = seq
            ids.append(key)
    assert ids and len(ids) == len(set(ids))
    return ids


def check(addr, node, keys):
    failures = []
    for key in keys:
        ranking = command(0, True)
        ranking["key"] = f"cells\x1ft0005:shown\x1fu{key:016x}\x1fh0003\x1fh0002"
        try:
            result = live.rpc(addr, "/raft/read", dict(node_id=node, command=ranking))
            assert result["status"]["ok"], result
            rank = result["response"]["ranked"]
            assert not rank.get("refused") and rank["samples"] == 2, rank
            row, = rank["rows"]
            clicks = 3 * min(40, 1 + key % 97)
            assert row["member"] == {"u64": key} and row["last_ms"] == 101, row
            assert row["lanes"] == [200, clicks] and row["score"] == 200 // clicks, row
        except Exception as error:
            failures.append((key, repr(error)[:300]))
    return failures


def audit(args, directory, shard):
    ids = receipts(args.capture, shard, args.offset)
    root = directory / f"shard-{shard}"
    shutil.copytree((args.wal_source or args.capture) / root.name, root)
    addrs = {n: f"127.0.0.1:{args.port+10*shard+n}" for n in range(1, 4)}
    peers = ",".join(f"{n}={addr}" for n, addr in addrs.items())
    started = time.monotonic()
    children = []
    try:
        for node, addr in addrs.items():
            env = dict(os.environ, TS_RAFT_NODE_ID=str(node), TS_RAFT_SHARD_ID=str(shard),
                       TS_RAFT_BIND_ADDR=addr, TS_RAFT_NODES=peers,
                       TS_RAFT_WAL_DIR=str(root / f"node-{node}-wal"),
                       TS_RAFT_AUTH_TOKEN=live.token, TS_RAFT_ALLOW_PLAINTEXT="true",
                       TS_RAFT_HEARTBEAT_INTERVAL_MS="200", TS_RAFT_ELECTION_TICK_MS=str(args.election_tick_ms),
                       TS_RAFT_RPC_DEADLINE_MS="5000", TS_RAFT_RPC_RETRIES="5")
            with (root / f"audit-{node}.log").open("wb") as log:
                children.append(subprocess.Popen([args.binary], cwd=root, env=env,
                                                 stdout=log, stderr=subprocess.STDOUT))
        deadline = time.monotonic() + 120
        while True:
            assert all(p.poll() is None for p in children), root
            assert time.monotonic() < deadline, root
            try:
                states = {n: live.rpc(a, "/raft/status") for n, a in addrs.items()}
                local = [next(x for x in s["nodes"] if x["node_id"] == n)
                         for n, s in states.items()]
                leaders = {s["leader_id"] for s in states.values()}
                ready = (len(leaders) == 1 and all(s["leader_lease_valid"] for s in states.values())
                         and any(x["node_id"] in leaders and x["role"].lower() == "leader" for x in local))
                print("readiness", shard, round(time.monotonic()-started, 3),
                      [(s["leader_id"], s["current_term"], s["leader_lease_valid"]) for s in states.values()],
                      flush=True)
                if (ready or not args.require_lease) and all(
                        x["applied_index"] == x["commit_index"] >= len(ids) for x in local):
                    break
            except OSError:
                pass
            time.sleep(.2)
        print(shard, len(ids), [(s["leader_id"], s["current_term"]) for s in states.values()],
              [x["commit_index"] for x in local], flush=True)
        if args.sample:
            assert args.sample <= len(ids)
            ids = [ids[i * len(ids) // args.sample] for i in range(args.sample)]
        errors = 0
        for node, addr in addrs.items():
            sample = check(addr, node, ids[:1])
            if sample:
                print("first read", sample, flush=True)
                if "KeyError" in sample[0][1] or "RuntimeError" in sample[0][1]:
                    raise RuntimeError(sample)
            images = sorted((f.name, f.stat().st_size) for f in
                            (root / f"node-{node}-wal").rglob("image-*.bin"))
            pid = children[node-1].pid
            def cpu_seconds():
                fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
                return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
            before = cpu_seconds()
            begin = time.monotonic()
            with concurrent.futures.ThreadPoolExecutor(8) as pool:
                batches = pool.map(lambda part: check(addr, node, part),
                                   [ids[i::8] for i in range(8)])
                failed = [item for batch in batches for item in batch]
            elapsed = time.monotonic() - begin
            cpu = cpu_seconds() - before
            (root / f"failures-{node}.json").write_text(json.dumps(failed))
            print(json.dumps(dict(shard=shard, replica=node, checked=len(ids),
                                  elapsed_s=elapsed, cpu_s=cpu, images=images,
                                  successful_qps=(len(ids)-len(failed))/elapsed,
                                  failed=len(failed), examples=failed[:2])), flush=True)
            errors += len(failed)
        return errors
    finally:
        for p in children:
            p.kill()
        for p in children:
            p.wait()


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("requires assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    parser.add_argument("capture", type=Path)
    parser.add_argument("--port", type=int, default=36700)
    parser.add_argument("--offset", type=int, default=1012500)
    parser.add_argument("--election-tick-ms", type=int, default=2000)
    parser.add_argument("--require-lease", action="store_true")
    parser.add_argument("--wal-source", type=Path, help="Stopped replay directory with shard WALs")
    parser.add_argument("--sample", type=int, help="Evenly spaced keys per shard for timing only")
    parser.add_argument("--shard", type=int, choices=(1, 2))
    args = parser.parse_args()
    if args.sample is not None and args.sample < 1:
        parser.error("sample must be positive")
    args.binary = args.binary.resolve(strict=True)
    directory = Path(tempfile.mkdtemp(dir=Path.cwd(), prefix="rank-audit."))
    print(directory, flush=True)
    live.token = secrets.token_hex(24)
    shards = (args.shard,) if args.shard else (1, 2)
    assert sum(audit(args, directory, shard) for shard in shards) == 0
    if args.sample or args.shard:
        print("PASS selected rankings on all replicas")
        raise SystemExit(0)
    print("PASS all acknowledged rankings on all replicas")
