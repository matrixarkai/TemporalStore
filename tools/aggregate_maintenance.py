"""Validate exact C++ aggregates across a snapshot, voter loss and rejoin."""

import hashlib
import itertools
import json
import struct
import threading
import time
from concurrent import futures


class Sweep:
    def __init__(self, request, proxies, shard, fixture, sha256, cases):
        self.request = request
        self.proxies = proxies
        self.shard = shard
        source = fixture.read_bytes()
        assert hashlib.sha256(source).hexdigest() == sha256
        lines = source.splitlines()
        assert len(set(lines)) == len(lines) == 4096
        self.rows = [list(map(int, l.split())) for l in lines[:cases]]
        assert 256 <= cases <= 4096 and len(self.rows) == cases
        assert all(
            len(r) == 27 and 0 <= r[0] < 4 and r[13] > 0 and 0 <= r[26] < 16
            for r in self.rows
        )
        self.lock = threading.Lock()
        self.events = {"write": [], "read": []}

    def call(self, i, j, query, replica=None):
        row = self.rows[i]
        width = row[13]
        payload = {
            "kind": "temporal_aggregate_" + ("query" if query else "incr"),
            "key": f"maintenance-{i}",
            "metric": "events",
            "dimensions": [["tenant", str(i % 7)]],
            "bucket_width_ms": width,
            "op": ["count", "sum", "min", "max"][row[0]],
        }
        if query:
            payload.update(start_ms=row[18 + j], end_ms=row[22 + j])
            expected = (row[9 + j], bool(row[26] & (1 << j)), 0)
        else:
            stamp = row[14 + j]
            payload.update(timestamp_ms=stamp, value=row[1 + 2 * j])
            expected = (row[2 + 2 * j], True, stamp // width * width)
        start = time.monotonic_ns()
        if replica:
            node, addr = replica
            reply = self.request(
                addr, "/raft/read", {"node_id": node, "command": payload}
            )
        else:
            addr = self.proxies[(i + j + int(query)) % 2]
            reply = self.request(
                addr, "/execute", {"shard_id": self.shard, "command": payload}
            )
        end = time.monotonic_ns()
        assert reply["status"]["ok"], (i, j, query, reply)
        value = reply["response"]
        actual = (value["value"], value["has_value"], value["bucket_start_ms"])
        assert (
            value["kind"] == "temporal_aggregate"
            and not value["truncated"]
            and actual == expected
        ), (i, j, query, expected, reply)
        with self.lock:
            self.events["read" if query else "write"].append((start, end, i, j))

    def write(self, i):
        for j in range(4):
            self.call(i, j, False)

    def online(self, primary, addr):
        origin = time.monotonic_ns()
        origin_unix_us = time.time_ns() // 1000
        self.write(0)
        stop = threading.Event()

        def read():
            n = 0
            while not stop.is_set():
                self.call(0, n % 4, True)
                n += 1

        with futures.ThreadPoolExecutor(17) as pool:
            reader = pool.submit(read)

            def checked_write(i):
                for j in range(4):
                    try:
                        self.call(i, j, False)
                    except Exception as exc:
                        # Report every failed step, including workers still running
                        # when another future raises. Never replay an ambiguous sum.
                        print(
                            "aggregate_write_error",
                            json.dumps(
                                {
                                    "case": i,
                                    "step": j,
                                    "proxy": (i + j) % 2,
                                    "unix_us": time.time_ns() // 1000,
                                    "error": str(exc)[:256],
                                }
                            ),
                            flush=True,
                        )
                        raise

            jobs = [pool.submit(checked_write, i) for i in range(1, len(self.rows))]
            try:
                limit = time.monotonic() + 60
                while (
                    len(self.events["write"]) < len(self.rows)
                    or len(self.events["read"]) < 2
                ):
                    if reader.done():
                        reader.result()
                    assert time.monotonic() < limit and not all(f.done() for f in jobs)
                    time.sleep(0.005)
                holds = []
                while True:
                    start = time.monotonic_ns()
                    try:
                        r = self.request(
                            addr,
                            "/raft/control/trigger_snapshot",
                            {"node_id": primary},
                        )
                    finally:
                        now = time.monotonic_ns()
                        with self.lock:
                            progress = {}
                            for k, events in self.events.items():
                                times = (
                                    [start]
                                    + sorted(
                                        e[1] for e in events if start < e[1] <= now
                                    )
                                    + [now]
                                )
                                progress[k] = {
                                    "completed": len(times) - 2,
                                    "gap_ms": max(
                                        b - a for a, b in itertools.pairwise(times)
                                    )
                                    / 1e6,
                                }
                            print(
                                "snapshot_window",
                                json.dumps(
                                    {
                                        "elapsed_ms": (now - start) / 1e6,
                                        "progress": progress,
                                    }
                                ),
                                flush=True,
                            )
                    end = now
                    assert r["status"]["ok"], r
                    report = r["report"]
                    if report["triggered"]:
                        break
                    assert report["reason"] in (
                        "held_for_a_follower_still_catching_up",
                        "below_threshold",
                    ), report
                    holds.append(report["reason"])
                    assert time.monotonic() < limit and not all(
                        f.done() for f in jobs
                    ), holds
                    time.sleep(0.01)
                for job in jobs:
                    job.result()
            finally:
                stop.set()
            reader.result()
        assert len(self.events["write"]) == 4 * len(self.rows)
        summary = {}
        for k, events in self.events.items():
            ts = sorted(e[1] for e in events)
            overlap = sum(a < end and b > start for a, b, _, _ in events)
            assert ts[0] < start < end < ts[-1] and any(
                start <= x <= end for x in ts
            ), (k, ts[0], start, end, ts[-1])
            left, right = max(
                itertools.pairwise(ts), key=lambda pair: pair[1] - pair[0]
            )
            summary[k] = {
                "count": len(ts),
                "overlap": overlap,
                "completed": sum(start <= t <= end for t in ts),
                "gap_ms": (right - left) / 1e6,
                "gap_start_from_snapshot_ms": (left - start) / 1e6,
                "gap_start_unix_us": origin_unix_us + (left - origin) // 1000,
            }
        print(
            "maintenance",
            json.dumps(
                {
                    "summary": summary,
                    "report": report,
                    "holds": holds,
                    "snapshot_ms": (end - start) / 1e6,
                }
            ),
            flush=True,
        )

        self.summary = summary
        self.primary = primary
        self.minimum_index = max(
            report["applied_index"], report["last_snapshot_index"] + 1
        )

    def inspect_stopped_leader(self, root, leader):
        # The trigger can return successfully even if every installation target
        # advanced during the build. Require the WAL itself to prove installation.
        from audit_aggregate_wal import WalEnvelope, crc32c

        assert leader == self.primary
        folder = (
            root
            / str(leader)
            / "raft"
            / f"shard-{self.shard}"
            / f"node-{leader}.segments"
        )
        previous = None
        marker = 0
        for path in sorted(folder.glob("*.wal")):
            with path.open("rb") as stream:
                while header := stream.read(8):
                    size, checksum = struct.unpack("<II", header)
                    assert 0 < size <= 64 * 1024 * 1024
                    data = stream.read(size)
                    assert len(data) == size and crc32c(data) == checksum, path
                    frame = WalEnvelope.FromString(data)
                    assert previous is None or frame.sequence == previous + 1
                    previous = frame.sequence
                    record = frame.record
                    assert record.membership.shard_id == self.shard
                    if not frame.HasField("delta"):
                        marker = 0
                    if record.HasField("installed_snapshot"):
                        snap = record.installed_snapshot
                        assert (
                            snap.shard_id == self.shard
                            and snap.state_image_externalized
                        )
                        marker = snap.last_included_index
                        assert marker <= record.hard_state.commit_index
        self.marker = marker
        self.image_present = (
            marker > 0 and (folder / f"image-{marker:020}.bin").stat().st_size > 0
        )
        print(
            "stopped leader snapshot", marker, "minimum", self.minimum_index, flush=True
        )

    def check_progress(self):
        assert self.marker >= self.minimum_index and self.image_present, (
            "missing snapshot on stopped leader",
            self.marker,
            self.minimum_index,
        )
        # Preserve the failure, but collect all three durability sweeps first.
        assert all(flow["gap_ms"] < 1000 for flow in self.summary.values()), (
            self.summary
        )

    def verify(self, stage, replica=None):
        def check(i):
            for j in range(4):
                self.call(i, j, True, replica)

        with futures.ThreadPoolExecutor(12) as pool:
            list(pool.map(check, range(len(self.rows))))
        print("verified aggregate", stage, 4 * len(self.rows), flush=True)
