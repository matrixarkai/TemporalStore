"""Run distinct RF3 window workloads in bounded segments, retaining every ledger and WAL."""

import argparse
import gzip
import hashlib
import json
import os
import shutil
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


def validate(directory, args, offset):
    summary = json.loads((directory / "summary.json").read_text())
    check = (
        summary["shards"] == 2
        and summary["restarted"]
        and summary["replication_factor"] == 3
        and summary["workload"] == "window_rank"
        and summary["key_offset"] == offset
        and summary["applied_by_shard"] == [True, True]
        and summary["threads_per_shard"] == 20
    )
    if not check:
        raise ValueError("wrong topology or failed convergence")
    gates = {}
    for phase in ("write_phase", "read_phase"):
        row = summary[phase]
        if (
            row["successful_ops"] != 40 * args.per_worker
            or row["failed_ops"]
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
    for shard in range(2):
        for worker in range(20):
            f = directory / "window-raft" / f"ack-{shard}-{worker}.le64"
            data = f.read_bytes()
            if len(data) != 8 * args.per_worker:
                raise ValueError(f)
            prefix = ((shard + 1) << 48) | (worker << 32)
            for seq, (identity,) in enumerate(struct.iter_unpack("<Q", data)):
                if identity != (prefix | (offset + seq)):
                    raise ValueError((f, seq, identity))
    return gates


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument(
        "--binary", type=Path, default=Path("target/release/window_raft_scale")
    )
    parser.add_argument("--segments", type=int, default=20)
    parser.add_argument("--per-worker", type=int, default=6250)
    parser.add_argument("--offset", type=int, default=1000000)
    parser.add_argument("--base-port", type=int, default=32600)
    parser.add_argument("--qps", type=int, default=10000)
    parser.add_argument("--compress-wal", action="store_true",
                        help="gzip validated segment WALs. Decompress before replay.")
    args = parser.parse_args()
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
        json.dumps(dict(arguments=vars(args), binaries=pins, apply_limit=os.getenv("TS_RAFT_MAX_INFLIGHTS_APPLY_TASK")), default=str, indent=2)
    )
    env = dict(os.environ, TS_WINDOW_RESTART="1")
    env.pop("TS_AGG_ORACLE", None)
    gates_pass = True
    for segment in range(args.segments):
        d = root / f"segment-{segment:03d}"
        d.mkdir()
        stats = capacity(root)
        (d / "capacity.json").write_text(json.dumps(stats))
        if (
            # For 100k writes, six WALs measured 246 MB raw and 24 MB compressed.
            # Allow 1 GiB transient space above a 4 GiB floor, rechecked each segment.
            stats["disk"] < (5 if args.compress_wal and args.per_worker <= 2500 else 10) * GIB
            or stats["MemAvailable"] + stats["SwapFree"]
            < 2 * GIB + args.per_worker * 800 * 1024
        ):
            raise RuntimeError(("capacity below reserve before launch", stats))
        for name, expected in pins.items():
            if digest(binary.with_name(name)) != expected:
                raise RuntimeError("binary changed")
        offset = args.offset + segment * args.per_worker
        print("starting segment", segment, "key offset", offset, flush=True)
        start = time.monotonic()
        with (d / "summary.json").open("w") as out, (d / "run.log").open("w") as err:
            subprocess.run(
                [
                    binary,
                    "--shards",
                    "2",
                    "--threads-per-shard",
                    "20",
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
                check=True,
            )
        gates = validate(d, args, offset)
        if args.compress_wal:
            compress_verified(d)
        gates_pass &= all(x["meets_rate"] and x["progress_ok"] for x in gates.values())
        line = json.dumps(
            dict(
                segment=segment,
                operations=80 * args.per_worker,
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
        args.segments * args.per_worker * 80,
        "performance gates passed",
        gates_pass,
        flush=True,
    )
    return 0 if gates_pass else 2


if __name__ == "__main__":
    raise SystemExit(main())
