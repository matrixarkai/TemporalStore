import subprocess
import json
import tempfile
import struct
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import segmented


class CapacityTests(unittest.TestCase):
    def exercise(self, available, result, exception=None):
        with (
            patch.object(segmented.subprocess, "Popen") as popen,
            patch.object(segmented, "capacity", return_value={"disk": available}),
            patch.object(segmented.os, "killpg", create=True) as stop,
            patch.object(segmented.signal, "SIGKILL", 9, create=True),
        ):
            child = popen.return_value.__enter__.return_value
            child.pid = 321
            child.wait.side_effect = [subprocess.TimeoutExpired("runner", 0.5), result]
            child.poll.return_value = result
            def run():
                segmented.run_monitored(["runner"], cwd=".", env={}, stdout=None, stderr=None)
            if exception:
                with self.assertRaises(exception):
                    run()
            else:
                run()
            self.assertTrue(popen.call_args.kwargs["start_new_session"])
            if result is None:
                stop.assert_called_once_with(321, 9)
            else:
                stop.assert_not_called()

    def test_abort_during_segment(self):
        self.exercise(4 * segmented.GIB - 1, None, RuntimeError)

    def test_normal_exit(self):
        self.exercise(4 * segmented.GIB, 0)

    def test_preserve_workload_error(self):
        self.exercise(5 * segmented.GIB, 101, subprocess.CalledProcessError)

    def test_reject_wrong_workload_and_duplicate_ack(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            args = SimpleNamespace(shards=2, oracle_dir=root, per_worker=4, qps=10000, workers=3)
            phase = dict(successful_ops=24, failed_ops=0, target_qps=10000,
                         ops_per_sec=8000, latency={"p99_us": 500},
                         max_gap_us_by_shard=[1500000, 100])
            summary = dict(shards=2, raft_node_processes=6, restarted=True, replication_factor=3,
                           workload="temporal_aggregate_cpp", key_offset=8,
                           applied_by_shard=[True, True], threads_per_shard=3,
                           write_phase=phase, read_phase=phase)
            (root / "summary.json").write_text(json.dumps(summary))
            wal = root / "window-raft"
            wal.mkdir()
            for shard in range(2):
                for worker in range(args.workers):
                    path = wal / f"ack-{shard}-{worker}.le64"
                    prefix = ((shard + 1) << 48) | (worker << 32)
                    path.write_bytes(struct.pack("<4Q", *(prefix | i for i in range(8, 12))))
            gates = segmented.validate(root, args, 8)
            self.assertFalse(gates["read_phase"]["progress_ok"])
            self.assertFalse(gates["write_phase"]["meets_rate"])
            args.oracle_dir = None
            with self.assertRaisesRegex(ValueError, "topology"):
                segmented.validate(root, args, 8)
            args.oracle_dir = root
            path.write_bytes(struct.pack("<4Q", *(prefix | i for i in [8, 9, 10, 10])))
            with self.assertRaises(ValueError):
                segmented.validate(root, args, 8)

    def test_duplicate_sets_rejected_before_launch(self):
        with tempfile.TemporaryDirectory() as tmp:
            for n in range(2):
                (Path(tmp) / f"oracle-{n:03d}.tsv").write_text("identical\n" * 4096)
            with patch("sys.argv", ["runner", "unused", "--oracle-dir", tmp, "--segments",
                                    "2", "--per-worker", "400"]), patch("sys.stderr"):
                with self.assertRaises(SystemExit) as error:
                    segmented.main()
                self.assertEqual(error.exception.code, 2)

    def test_reject_worker_overflow_before_launch(self):
        for workers, per_worker in [(0, 4), (65537, 4), (100, 84)]:
            with self.subTest(workers=workers), patch("sys.argv", [
                "runner", "unused", "--workers", str(workers),
                "--per-worker", str(per_worker), "--oracle-dir", "unused",
            ]), patch("sys.stderr"):
                with self.assertRaises(SystemExit) as error:
                    segmented.main()
                self.assertEqual(error.exception.code, 2)

    def test_multi_set_oracle_checks_size_and_overlap(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "fixture.tsv"
            a, b = b"a\n" * 4096, b"b\n" * 4096
            path.write_bytes(a + b)
            seen = set()
            self.assertEqual(segmented.oracle_pin(path, 32768, seen), segmented.digest(path))
            for bad in [b"", a, a + b[:-2]]:
                path.write_bytes(bad)
                with self.assertRaisesRegex(ValueError, "complete 4096"):
                    segmented.oracle_pin(path, 32768, set())
            path.write_bytes(a + a)
            with self.assertRaisesRegex(ValueError, "duplicate"):
                segmented.oracle_pin(path, 32768, set())
            path.write_bytes(b"b\r\n" * 4096)
            with self.assertRaisesRegex(ValueError, "duplicate"):
                segmented.oracle_pin(path, 16384, seen)
