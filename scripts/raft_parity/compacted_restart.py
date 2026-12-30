"""Replay copies of the three WAL directories left by the RF3 snapshot-hole test."""
import sys
import time
from pathlib import Path

import live
from window_batch import command


def verify(root, children, addrs, leader, start):
    deadline = time.monotonic() + 30
    statuses = {}
    while time.monotonic() < deadline:
        for n, p in children.items():
            if n in statuses:
                continue
            if p.poll() is not None:
                log = (root/str(n)/'server.log').read_text(errors='replace')
                assert n == 3 and 'noncontiguous recovered' in log, (n, p.returncode, log[-350:])
                statuses[n] = 'refused incomplete WAL'
                continue
            try:
                state = live.rpc(addrs[n], '/raft/status')
            except OSError:
                continue
            here = next(r for r in state['nodes'] if r['node_id'] == n)
            if here['commit_index'] == here['applied_index'] >= 13:
                statuses[n] = here['applied_index']
        if len(statuses) == len(addrs):
            break
        time.sleep(.1)
    print('recovery', statuses, flush=True)
    assert len(statuses) == len(addrs)
    errors = {}
    for n, status in statuses.items():
        if isinstance(status, str):
            continue
        for i in range(12):
            r = live.rpc(addrs[n], '/raft/read', dict(node_id=n, command=command(i, True)))
            assert r['status']['ok'], r
            rank = r['response']['ranked']
            if rank['samples'] != 2 or len(rank['rows']) != 2 or rank.get('refused'):
                errors.setdefault(n, []).append(i)
                continue
            for row, member, clicks in zip(rank['rows'], (5001+i, 1+i), (2, 3*(i+2))):
                assert row['member'] == {'u64': member} and row['lanes'] == [200, clicks], row
                assert row['last_ms'] == 101 and row['score'] == 200 // clicks, row
    print('missing or malformed rankings', errors, flush=True)
    assert not errors
    if '--replace' in sys.argv:
        assert statuses[3] == 'refused incomplete WAL', statuses
        # Only move the private, temporary test copy. The captured original
        # stays untouched and can be used for a second forensic replay.
        (root/'3').rename(root/'refused-3')
        start(3)
        elected = leader()
        print('replacement leader', elected, flush=True)
        deadline = time.monotonic() + 45
        while True:
            state = live.rpc(addrs[3], '/raft/status')
            here = next(r for r in state['nodes'] if r['node_id'] == 3)
            if here['applied_index'] == here['commit_index'] >= 13:
                break
            assert time.monotonic() < deadline, here
            time.sleep(.1)
        for i in range(12):
            def result(node):
                reply = live.rpc(addrs[node], '/raft/read', dict(node_id=node, command=command(i, True)))
                assert reply['status']['ok'], reply
                return reply['response']['ranked']
            assert result(3) == result(1) == result(2), i
        print('PASS fresh replacement caught up with both healthy replicas', flush=True)
    print('PASS no incomplete replica served')


if __name__ == '__main__':
    if not __debug__:
        raise RuntimeError('Assertions required')
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    live.cluster(verify, seed_wal=Path(sys.argv[2]).resolve(strict=True))
