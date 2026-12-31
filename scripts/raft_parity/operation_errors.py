"""Exercise repeated negative responses and a clean restart on isolated RF3."""
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile


def check(binary, port, bad):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        row = "1 5 5 0 0 3 3 9 9 3 8 17 17"
        if bad:
            row = "1 5 6 0 0 3 4 9 9 3 8 17 17"
        oracle = root / "fixture.tsv"
        oracle.write_text((row + "\n") * 4096)
        result = subprocess.run(
            [binary, "--shards", "1", "--threads-per-shard", "1",
             "--ops-per-thread", "4", "--base-port", str(port)],
            env=dict(os.environ, TS_AGG_ORACLE=str(oracle), TS_WINDOW_RESTART="1"),
            cwd=root, text=True, capture_output=True, timeout=90,
        )
        lines = result.stderr.splitlines()
        errors = [json.loads(s.split(" ", 1)[1]) for s in lines
                  if s.startswith("operation_failure ")]
        base = 1 << 48
        assert errors == [dict(id=str(base + i), shard=1, phase="write",
                               reason="response_mismatch")
                          for i in ([0, 2] if bad else [])], result.stderr
        ledger = root / "window-raft/ack-0-0.le64"
        assert ledger.read_bytes() == b"".join(
            struct.pack("<Q", base + i) for i in ([1, 3] if bad else range(4)))
        if bad:
            assert result.returncode != 0
            summary, = [json.loads(s.split(" ", 1)[1]) for s in lines
                        if s.startswith("failed_write_phase ")]
            assert (summary["attempted_ops"], summary["failed_ops"]) == (4, 2)
        else:
            assert result.returncode == 0, result.stderr
        print("PASS", "partial ledger" if bad else "clean restart", errors)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("assertions required")
    for i in range(2):
        check(Path(sys.argv[1]).resolve(), int(sys.argv[2]) + 20 * i, i == 0)
