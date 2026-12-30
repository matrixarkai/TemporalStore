"""Measure idle traffic and verify local ranking state after lag and leader loss."""
import json
import os
import sys
import time
import urllib.request
from pathlib import Path

import live
from window_batch import command
from window_lost_reply import submit


def verify(root, children, addrs, leader, start):
    receipts = {}
    observations = []

    def stop(node):
        children[node].kill()
        children[node].wait(timeout=10)

    def append_count(node):
        req = urllib.request.Request('http://' + addrs[node] + '/metrics',
                                     headers={'Authorization': 'Bearer ' + live.token})
        with urllib.request.urlopen(req, timeout=5) as r:
            counts = [int(line.rsplit(' ', 1)[1]) for line in r.read().decode().splitlines()
                      if line.startswith('temporalstore_raft_matrixraft_peer_append_requests{')]
        assert len(counts) == len(addrs), counts
        return sum(counts)

    def read(node, i):
        r = live.rpc(addrs[node], '/raft/read', dict(node_id=node, command=command(i, True)))
        assert r['status']['ok'], r
        rank = r['response']['ranked']
        assert not rank.get('refused') and rank['samples'] == 2 and len(rank['rows']) == 2, rank
        for row, member, clicks in zip(rank['rows'], (5001+i, 1+i), (2, 3*(i+2))):
            assert row['member'] == {'u64': member} and row['last_ms'] == 101, row
            assert row['lanes'] == [200, clicks] and row['score'] == 200//clicks, row

    def verify_all(label):
        n = leader()
        deadline = time.monotonic() + 30
        while True:
            states = {node: live.rpc(addr, '/raft/status') for node, addr in addrs.items()}
            local = [next(r for r in s['nodes'] if r['node_id'] == node) for node, s in states.items()]
            floor = states[n]['commit_index']
            if floor >= len(receipts) and all(r['applied_index'] == r['commit_index'] == floor for r in local):
                break
            assert time.monotonic() < deadline, local
            time.sleep(.05)
        failures = {}
        for node in addrs:
            for i in receipts:
                try:
                    read(node, i)
                except AssertionError as err:
                    failures.setdefault(node, []).append((i, str(err)[:220]))
        if failures:
            print('rank failures', {n: [i for i, _ in rows] for n, rows in failures.items()},
                  'local applied', [r['applied_index'] for r in local], flush=True)
            raise AssertionError(next(iter(failures.values()))[0])
        count = append_count(n)
        t = time.monotonic()
        time.sleep(1.5)
        rate = (append_count(n) - count)/(time.monotonic() - t)
        state = live.rpc(addrs[n], '/raft/status')
        assert state['leader_id'] == n and state['commit_index'] == floor, state
        row = dict(phase=label, leader=n, committed=floor, verified=len(receipts)*len(addrs),
                   view={r['node_id']: r['commit_index'] for r in state['nodes']},
                   idle_appends_per_second=round(rate, 2))
        print(json.dumps(row), flush=True)
        observations.append(row)
        if set(row['view'].values()) != {floor} or rate > 25*(len(addrs)-1):
            (root/f"{label}-stale.json").write_text(json.dumps(state))
            print("stale leader view", root, flush=True)

    def installed(node):
        req = urllib.request.Request('http://' + addrs[node] + '/metrics',
                                     headers={'Authorization': 'Bearer ' + live.token})
        with urllib.request.urlopen(req, timeout=5) as r:
            values = [int(line.rsplit(' ', 1)[1]) for line in r.read().decode().splitlines()
                      if line.startswith('temporalstore_raft_matrixraft_peer_snapshot_installed_index{')
                      and f'node_id="{node}"' in line]
        assert len(values) == 1, values
        return values[0]

    original = leader()
    lagging = max(i for i in addrs if i != original)
    for phase in range(2):
        stop(lagging)
        n = leader()
        before = live.rpc(addrs[n], '/raft/status')['commit_index']
        for i in range(phase*12, phase*12+12):
            r = submit(addrs[n], i, i%2 == 0)
            assert not r.get('replayed') and r['cells_created'] == 6, r
            receipts[i] = r
        state = live.rpc(addrs[n], '/raft/status')
        shadow = next(r for r in state['nodes'] if r['node_id'] == lagging)
        assert shadow['commit_index'] <= before < state['commit_index'], state
        compact = '--snapshot' in sys.argv and phase == 0
        if compact:
            deadline = time.monotonic() + 10
            while True:
                reply = live.rpc(addrs[n], '/raft/control/trigger_snapshot', dict(node_id=n))
                print('snapshot', reply, flush=True)
                assert reply['status']['ok'], reply
                report = reply['report']
                if report['triggered']:
                    break
                assert time.monotonic() < deadline, report
                time.sleep(.5)
            assert report['applied_index'] == state['commit_index']
            # This write is newer than the compacted boundary.
            assert submit(addrs[n], 0, True) == dict(receipts[0], replayed=True)
        start(lagging)
        verify_all('catchup-' + str(phase))
        if compact:
            idx = installed(lagging)
            print('follower installed', idx, flush=True)
            assert idx >= report['applied_index'], (idx, report)
        if phase == 0:
            stop(n)
            successor = leader()
            assert successor != n
            for i, r in receipts.items():
                assert submit(addrs[successor], i, i%2 != 0) == dict(r, replayed=True)
                read(successor, i)
            start(n)
            verify_all('former-leader-rejoined')
            lagging = n
    for node in addrs:
        stop(node)
    for node in addrs:
        start(node)
    verify_all('restart')
    (root/'observations.json').write_text(json.dumps(observations))
    assert all(set(row['view'].values()) == {row['committed']} for row in observations), 'stale view'
    assert all(row['idle_appends_per_second'] <= 25*(len(addrs)-1) for row in observations), 'idle spin'
    print('PASS RF', len(addrs), 'catchup, leader loss, restart and idle traffic')


if __name__ == '__main__':
    if not __debug__:
        raise RuntimeError('Assertions required')
    if '--snapshot' in sys.argv:
        os.environ['TEST_SNAPSHOT_ADMIN'] = '1'
        os.environ['TS_RAFT_MAX_APPLIED_LOG_BYTES'] = '1'
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    live.cluster(verify, int(sys.argv[2]))
