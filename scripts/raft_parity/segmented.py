"""Run distinct RF3 window workloads in bounded segments, retaining every ledger and WAL."""

import argparse
import gzip
import hashlib
import json
import os
import shutil
import signal
import struct
import subprocess
import time
from pathlib import Path

GIB = 1024**3


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def compress_verified(directory):
    """Save space only on stopped WALs in a newly created, validated segment."""
    for path in sorted((directory / "window-raft").glob("shard-*/node-*-wal/shard-*/node-*.segments/*.wal")):
        if path.is_symlink() or not path.resolve().is_relative_to(directory.resolve()):
            raise ValueError(path)
        target = path.with_suffix(".wal.gz")
        expected = digest(path)
        with target.open("xb") as raw:
            with gzip.GzipFile(fileobj=raw, mode="wb", compresslevel=1) as dest, path.open("rb") as src:
                shutil.copyfileobj(src, dest)
            raw.flush()
            os.fsync(raw.fileno())
        h = hashlib.sha256()
        with gzip.open(target, "rb") as src:
            for chunk in iter(lambda: src.read(1024 * 1024), b""):
                h.update(chunk)
        if h.hexdigest() != expected or digest(path) != expected:
            raise ValueError(f"WAL changed or compression failed: {path}")
        fd = os.open(path.parent, os.O_DIRECTORY)
        try:
            os.fsync(fd)
            path.unlink()
            os.fsync(fd)
        finally:
            os.close(fd)


def capacity(root):
    stats = {
        line.split(":")[0]: int(line.split()[1]) * 1024
        for line in Path("/proc/meminfo").read_text().splitlines()
        if line.startswith(("MemAvailable:", "SwapFree:"))
    }
    stats["disk"] = shutil.disk_usage(root).free
    if Path("/mnt/c").is_mount():
        stats["disk"] = min(stats["disk"], shutil.disk_usage("/mnt/c").free)
    return stats


def run_monitored(argv, *, cwd, env, stdout, stderr):
    """Stop this segment's process group if other workloads consume the reserve."""
    with subprocess.Popen(
        argv, cwd=cwd, env=env, stdout=stdout, stderr=stderr, start_new_session=True
    ) as child:
        try:
            while True:
                try:
                    status = child.wait(timeout=0.5)
                except subprocess.TimeoutExpired:
                    stats = capacity(cwd)
                    if stats["disk"] < 4 * GIB:
                        raise RuntimeError(("disk reserve breached during segment", stats))
                    continue
                if status:
                    raise subprocess.CalledProcessError(status, argv)
                return
        finally:
            # On cancellation the launcher cannot run its Rust Drop handler.
            # Its new session contains only this workload and its replicas.
            if child.poll() is None:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass


def validate(directory, args, offset):
    summary = json.loads((directory / "summary.json").read_text())
    check = (
        summary["shards"] == args.shards
        and summary["raft_node_processes"] == 3 * args.shards
        and summary["restarted"]
        and summary["replication_factor"] == 3
        and summary["workload"] == ("temporal_aggregate_cpp" if args.oracle_dir else "window_rank")
        and summary["key_offset"] == offset
        and summary["applied_by_shard"] == [True] * args.shards
        and summary["threads_per_shard"] == args.workers
    )
    if not check:
        raise ValueError("wrong topology or failed convergence")
    gates = {}
    for phase in ("write_phase", "read_phase"):
        row = summary[phase]
        if (
            row["successful_ops"] != args.shards * args.workers * args.per_worker
            or row["failed_ops"]
            or len(row["max_gap_us_by_shard"]) != args.shards
            or row["target_qps"] != args.qps
        ):
            raise ValueError((phase, row))
        gates[phase] = dict(
            qps=row["ops_per_sec"],
            p99_us=row["latency"]["p99_us"],
            max_gap_us=max(row["max_gap_us_by_shard"]),
            meets_rate=row["ops_per_sec"] >= args.qps,
            progress_ok=max(row["max_gap_us_by_shard"]) <= 1000000,
        )
    for shard in range(args.shards):
        for worker in range(args.workers):
            f = directory / "window-raft" / f"ack-{shard}-{worker}.le64"
            data = f.read_bytes()
            if len(data) != 8 * args.per_worker:
                raise ValueError(f)
            prefix = ((shard + 1) << 48) | (worker << 32)
            for seq, (identity,) in enumerate(struct.iter_unpack("<Q", data)):
                if identity != (prefix | (offset + seq)):
                    raise ValueError((f, seq, identity))
    return gates


def oracle_pin(path, writes, seen):
    """Pin the same bytes checked for capacity and repeated 4096-case sets."""
    file_hash = hashlib.sha256()
    block_hash = hashlib.sha256()
    rows = 0
    with path.open("rb") as source:
        for rows, line in enumerate(source, 1):
            file_hash.update(line)
            block_hash.update(line.rstrip(b"\r\n") + b"\n")
            if rows % 4096 == 0:
                pin = block_hash.digest()
                if pin in seen:
                    raise ValueError("duplicate oracle sets")
                seen.add(pin)
                block_hash = hashlib.sha256()
    if not rows or rows % 4096 or writes > 4 * rows:
        raise ValueError("need complete 4096-row oracle sets with one row per four writes")
    return file_hash.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument(
        "--binary", type=Path, default=Path("target/release/window_raft_scale")
    )
    parser.add_argument("--shards", type=int, default=2)
    parser.add_argument("--workers", type=int, default=20, help="Client workers per shard")
    parser.add_argument("--segments", type=int, default=20)
    parser.add_argument("--per-worker", type=int, default=6250)
    parser.add_argument("--offset", type=int, default=1000000)
    parser.add_argument("--base-port", type=int, default=32600)
    parser.add_argument("--qps", type=int, default=10000)
    parser.add_argument("--compress-wal", action="store_true",
                        help="gzip validated segment WALs. Decompress before replay.")
    parser.add_argument("--oracle-dir", type=Path, help="One or more concatenated 4096-row C++ sets per segment")
    args = parser.parse_args()
    if args.shards < 1 or args.base_port < 1 or args.base_port + 10 * args.shards + 3 > 65535:
        parser.error("invalid shard count or port range")
    if not 1 <= args.workers <= 65536:
        parser.error("worker ID must fit the 16-bit ledger field")
    writes = args.shards * args.workers * args.per_worker
    fixtures = {}
    if args.oracle_dir:
        if args.offset % 4 or args.per_worker % 4:
            parser.error("aggregate offsets and lengths must align to four, with no case reuse")
        seen = set()
        for i in range(args.segments):
            try:
                path = (args.oracle_dir / f"oracle-{i:03d}.tsv").resolve(strict=True)
                fixtures[path] = oracle_pin(path, writes, seen)
            except (OSError, ValueError) as error:
                parser.error(f"invalid oracle for segment {i}: {error}")
    if (
        min(args.segments, args.per_worker, args.qps) <= 0
        or args.offset < 0
        or args.offset + args.per_worker * args.segments > 2**32
    ):
        parser.error("invalid workload size or key range")
    binary = args.binary.resolve(strict=True)
    root = args.root.resolve()
    root.mkdir(exist_ok=False)
    pins = {p.name: digest(p) for p in (binary, binary.with_name("raft_node"))}
    (root / "config.json").write_text(
        json.dumps(dict(arguments=vars(args), binaries=pins, election_tick_ms=os.getenv("TS_SCALE_ELECTION_TICK_MS", "2000"), apply_limit=os.getenv("TS_RAFT_MAX_INFLIGHTS_APPLY_TASK")), default=str, indent=2)
    )
    env = dict(os.environ, TS_WINDOW_RESTART="1")
    env.pop("TS_AGG_ORACLE", None)
    env.pop("TS_REPLAY_CAPTURE", None)
    if fixtures:
        (root / "fixtures.json").write_text(json.dumps({p.name: h for p,h in fixtures.items()}, indent=2))
    gates_pass = True
    for segment in range(args.segments):
        d = root / f"segment-{segment:03d}"
        d.mkdir()
        stats = capacity(root)
        (d / "capacity.json").write_text(json.dumps(stats))
        if (
            # For 100k writes, six WALs measured 246 MB raw and 24 MB compressed.
            # Allow 1 GiB transient space above a 4 GiB floor, rechecked each segment.
            stats["disk"] < (5 if args.compress_wal and writes <= 100000 else 10) * GIB
            or stats["MemAvailable"] + stats["SwapFree"]
            < 2 * GIB + writes * 20 * 1024 + max(0, args.shards - 2) * 192 * 1024**2 + max(0, args.workers * args.shards - 40) * 2 * 1024**2
        ):
            raise RuntimeError(("capacity below reserve before launch", stats))
        for name, expected in pins.items():
            if digest(binary.with_name(name)) != expected:
                raise RuntimeError("binary changed")
        if fixtures:
            source = (args.oracle_dir / f"oracle-{segment:03d}.tsv").resolve(strict=True)
            snapshot = d / "oracle.tsv"
            shutil.copyfile(source, snapshot)
            if digest(snapshot) != fixtures[source]:
                raise ValueError("oracle changed")
            env["TS_AGG_ORACLE"] = str(snapshot)
        offset = args.offset + segment * args.per_worker
        print("starting segment", segment, "key offset", offset, flush=True)
        start = time.monotonic()
        with (d / "summary.json").open("w") as out, (d / "run.log").open("w") as err:
            run_monitored(
                [
                    binary,
                    "--shards",
                    str(args.shards),
                    "--threads-per-shard",
                    str(args.workers),
                    "--ops-per-thread",
                    str(args.per_worker),
                    "--target-qps",
                    str(args.qps),
                    "--key-offset",
                    str(offset),
                    "--base-port",
                    str(args.base_port),
                ],
                cwd=d,
                env=env,
                stdout=out,
                stderr=err,
            )
        gates = validate(d, args, offset)
        if args.compress_wal:
            compress_verified(d)
        gates_pass &= all(x["meets_rate"] and x["progress_ok"] for x in gates.values())
        line = json.dumps(
            dict(
                segment=segment,
                operations=2 * writes,
                offset=offset,
                elapsed_s=time.monotonic() - start,
                gates=gates,
            )
        )
        print(line, flush=True)
        with (root / "results.jsonl").open("a") as f:
            f.write(line + "\n")
            f.flush()
            os.fsync(f.fileno())
    print(
        "verified operations",
        args.segments * writes * 2,
        "performance gates passed",
        gates_pass,
        flush=True,
    )
    return 0 if gates_pass else 2


if __name__ == "__main__":
    raise SystemExit(main())
