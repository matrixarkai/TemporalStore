"""Measure idle replication after a committed feature write on Linux."""
import json
import sys
import time
import urllib.request
from pathlib import Path

import live
from window_lost_reply import submit


def verify(root, children, addrs, leader, start):
    n = leader()
    def appends():
        req = urllib.request.Request("http://" + addrs[n] + "/metrics",
                                    headers={"Authorization": "Bearer " + live.token})
        with urllib.request.urlopen(req, timeout=5) as response:
            counts = [int(line.rsplit(" ", 1)[1]) for line in response.read().decode().splitlines()
                      if line.startswith("temporalstore_raft_matrixraft_peer_append_requests{")]
        assert len(counts) == len(addrs), counts
        return sum(counts)

    quiet = appends()
    time.sleep(2)
    baseline = (appends() - quiet) / 2
    assert submit(addrs[n], 1, False)['cells_created'] == 6
    time.sleep(1)

    def sample():
        states = {i: live.rpc(addr, '/raft/status') for i, addr in addrs.items()}
        local = [next(r for r in s['nodes'] if r['node_id'] == i) for i, s in states.items()]
        view = states[n]['nodes']
        assert all(s['leader_id'] == n for s in states.values())
        assert all(r['commit_index'] == r['applied_index'] == states[n]['commit_index'] > 0
                   for r in local), local
        io = {}
        for i, p in children.items():
            data = (Path('/proc') / str(p.pid) / 'io').read_text()
            io[i] = {k: int(v) for k, v in (line.split(': ') for line in data.splitlines())}
        print(json.dumps(dict(leader=n, local=[r['applied_index'] for r in local],
                              leader_view={r['node_id']: r['commit_index'] for r in view})), flush=True)
        return io, view

    before, _ = sample()
    initial = appends()
    then = time.monotonic()
    time.sleep(3)
    after, view = sample()
    count = appends() - initial
    elapsed = time.monotonic() - then
    print("idle appends/s before", baseline, "after", round(count / elapsed, 2), flush=True)
    print(json.dumps(dict(seconds=elapsed, per_second={
        i: {k: round((after[i][k] - before[i][k]) / elapsed, 1)
            for k in ('syscw', 'wchar', 'write_bytes')} for i in children})), flush=True)
    assert all(r['commit_index'] == view[0]['commit_index'] for r in view), 'stale peer commit'
    assert count / elapsed <= max(50, baseline * 2), 'unbounded idle replication'
    print('PASS leader view matches durable commits')


if __name__ == '__main__':
    if not __debug__:
        raise RuntimeError('Assertions required')
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    live.cluster(verify)
