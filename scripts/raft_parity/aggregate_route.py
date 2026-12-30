"""Exercise deployed RF3 aggregate routing and overflow across a full restart."""
import sys
from pathlib import Path

import live


def verify(root, children, addrs, leader, start):
    maximum = 2**63 - 1
    def check(path, expected=None, overflow=False, **fields):
        node = leader()
        address = addrs[node]
        query = 'start_ms' in fields
        command = dict(kind='temporal_aggregate_' + ('query' if query else 'incr'),
                       key='probe', metric='sales', op='sum', dimensions=[],
                       bucket_width_ms=100, **fields)
        body = dict(node_id=node) if path == '/raft/read' else dict(shard_id=1)
        def index():
            return live.rpc(address, '/raft/status')['commit_index']
        before = index()
        reply = live.rpc(address, path, dict(body, command=command))
        delta = index() - before
        print(path, fields, delta, reply['status']['code'], flush=True)
        if delta != int(not query):
            raise RuntimeError(('unexpected log growth', delta, command))
        status = reply['status']
        if status['ok'] != (not overflow) or status['code'] != ('out_of_range' if overflow else 'ok'):
            raise RuntimeError(reply)
        if not overflow:
            result = reply['response']
            if not result['has_value'] or result['value'] != expected:
                raise RuntimeError((reply, expected))
    check('/execute', maximum, timestamp_ms=100, value=maximum)
    check('/execute', maximum, start_ms=100, end_ms=200)
    check('/execute', 1, timestamp_ms=200, value=1)
    for path in ['/raft/read', '/execute']:
        check(path, overflow=True, start_ms=100, end_ms=300)
    check('/execute', overflow=True, timestamp_ms=100, value=1)
    check('/execute', maximum, start_ms=100, end_ms=200)
    check('/execute', maximum-1, timestamp_ms=100, value=-1)
    for child in children.values():
        child.kill()
    for child in children.values():
        child.wait()
    for node in addrs:
        start(node)
    check('/execute', maximum-1, start_ms=100, end_ms=200)
    check('/execute', maximum, start_ms=100, end_ms=300)
    print('PASS RF3 aggregate routing, overflow, continued writes and recovery')

if __name__ == '__main__':
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    live.cluster(verify)
