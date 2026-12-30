"""Sample Linux pressure, process counters and flushed ledger lengths for a segmented run."""
import json
import sys
import time
from pathlib import Path


def children(proc):
    try:
        ids = (proc / 'task' / proc.name / 'children').read_text().split()
        return [Path('/proc') / n for n in ids]
    except (FileNotFoundError, ProcessLookupError):
        return []


def counters(proc):
    stat = (proc / 'stat').read_text().split()
    io = dict(line.split(': ') for line in (proc / 'io').read_text().splitlines())
    return [int(stat[i]) for i in (13, 14, 23)] + [int(io[k]) for k in ('syscw', 'write_bytes')]


def sample(parent, root):
    cmd = (parent / 'cmdline').read_bytes()
    if not any(arg.endswith((b'segmented.py', b'resume-candidate.py')) for arg in cmd.split(b'\0')):
        raise ValueError("Expected a segmented workload")
    while parent.exists() and (parent / 'cmdline').read_bytes() == cmd:
        start = time.monotonic()
        for worker in children(parent):
            try:
                cwd = (worker / 'cwd').resolve(strict=True)
                if cwd.parent != root or not cwd.name.startswith('segment-'):
                    continue
                row = dict(unix=time.time(), monotonic=start, segment=cwd.name, nodes={})
                for kind in ['cpu', 'memory', 'io']:
                    line = (Path('/proc/pressure') / kind).read_text().splitlines()[0]
                    row[kind + '_some_us'] = int(line.split('total=')[1])
                for shard in range(2):
                    files = (cwd / 'window-raft').glob(f'ack-{shard}-*.le64')
                    row[f'ack{shard}'] = sum(f.stat().st_size // 8 for f in files)
                for node in children(worker):
                    if (node / 'exe').resolve(strict=True).name == 'raft_node':
                        row['nodes'][node.name] = counters(node)
                print(json.dumps(row), flush=True)
            except (FileNotFoundError, ProcessLookupError):
                continue
        time.sleep(max(0.05, 0.5 - (time.monotonic() - start)))


if __name__ == '__main__':
    sample(Path('/proc') / str(int(sys.argv[1])), Path(sys.argv[2]).resolve(strict=True))
