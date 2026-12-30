"""C++ hash object and length-prefixed aggregate field isolation checks."""
import sys
import time
from pathlib import Path

import live


def verify(root, children, addrs, leader, start):
    errors = []

    def check(key, expected, metric='m', dims=(), value=None, **fields):
        query = value is None
        fields.update(dict(start_ms=0, end_ms=200) if query else dict(timestamp_ms=100, value=value))
        command = dict(kind='temporal_aggregate_' + ('query' if query else 'incr'),
                       key=key, metric=metric, dimensions=dims, op='sum',
                       bucket_width_ms=100, **fields)
        reply = live.rpc(addrs[leader()], '/execute', dict(shard_id=1, command=command))
        assert reply['status']['ok'], reply
        result = reply['response']
        actual = result['value'] if result['has_value'] else None
        if actual != expected:
            errors.append((command, expected, actual))
        print(key, metric, dims, expected, actual, flush=True)

    cases = [('user:a', 'b', []), ('user', 'a:b', []),
             ('d', 'm', [['x=y', 'z']]), ('d', 'm', [['x', 'y=z']]),
             ('d', 'm', [['a', 'b\x1fc=d']]), ('d', 'm', [['a', 'b'], ['c', 'd']])]
    for i, (key, metric, dims) in enumerate(cases, 1):
        check(key, i, metric, dims, i)
    for i, (key, metric, dims) in enumerate(cases, 1):
        check(key, i, metric, dims[::-1])
    check('zero', 3, value=3, ttl_ms=0)
    check('expiry', 5, metric='other', value=5)
    check('expiry:child', 8, value=8)
    check('expiry', 9, value=9, ttl_ms=800)
    check('expiry', 2, metric='late:field', value=2, ttl_ms=0)
    check('expiry', 5, metric='other')
    time.sleep(1.1)
    check('zero', 3)
    check('expiry', None, metric='other')
    check('expiry', None, metric='late:field')
    check('expiry:child', 8)
    check('expiry', 1, value=1, ttl_ms=60000)
    check('expiry', None, metric='other')
    check('expiry', None, metric='late:field')
    check('expiry', 1)
    def replicas(phase):
        deadline = time.monotonic() + 30
        while True:
            states = {n: live.rpc(a, '/raft/status') for n, a in addrs.items()}
            floor = max(s['commit_index'] for s in states.values())
            local = [next(x for x in s['nodes'] if x['node_id'] == n) for n, s in states.items()]
            if all(x['applied_index'] == x['commit_index'] == floor for x in local):
                break
            assert time.monotonic() < deadline, local
            time.sleep(.05)
        for node, address in addrs.items():
            values = []
            for metric in ['m', 'other', 'late:field']:
                cmd = dict(kind='temporal_aggregate_query', key='expiry', metric=metric,
                           dimensions=[], op='sum', bucket_width_ms=100, start_ms=0, end_ms=200)
                r = live.rpc(address, '/raft/read', dict(node_id=node, command=cmd))
                assert r['status']['ok'], r
                values.append(r['response']['value'] if r['response']['has_value'] else None)
            print('replica', phase, node, 'leader', states[node]['leader_id'], floor, values, flush=True)
            if values != [1, None, None]:
                errors.append((phase, node, values))

    replicas('before')
    for child in children.values():
        child.kill()
    for child in children.values():
        child.wait()
    for node in addrs:
        start(node)
    for i, (key, metric, dims) in enumerate(cases, 1):
        check(key, i, metric, dims)
    check('zero', 3)
    check('expiry', 1)
    check('expiry', None, metric='other')
    check('expiry', None, metric='late:field')
    check('expiry:child', 8)
    replicas('after')
    if errors:
        raise RuntimeError(errors)
    print('PASS aggregate identity and TTL')


if __name__ == '__main__':
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    live.cluster(verify)
