"""Compare RF3 filtered queries against filter_oracle.py, including full point bytes."""
import json
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import live
from filter_oracle import OPS


def verify(root, children, addrs, leader, start):
    def process(case, write):
        points = [dict(timestamp_ms=100+i, value=list(bytes.fromhex(v)))
                  for i, v in enumerate(case['points'])]
        if write:
            commands = [dict(kind='feature_append_with_policy', key=case['key'],
                             points=points, policy='upsert')]
        else:
            commands = [dict(kind='feature_query_filtered', key=case['key'],
                             start_ms=lo, end_ms=hi, count=count,
                             filters=[dict(field=k, op=OPS[o], value=v) for k, o, v in filters])
                        for lo, hi, count, filters in case['queries']]
        r = live.rpc(addr, '/batch_execute', dict(shard_id=1, commands=commands))
        assert r['status']['ok'] and len(r['responses']) == len(commands), r
        errors = []
        for i, item in enumerate(r['responses']):
            assert item['status']['ok'], item
            if write:
                continue
            actual = item['response']['points']
            expected = [points[t-100] for t in case['expected'][i]]
            if actual != expected:
                errors.append(dict(key=case['key'], index=i, expected=expected, actual=actual))
        return errors

    with ThreadPoolExecutor(8) as pool:
        addr = addrs[leader()]
        list(pool.map(lambda c: process(c, True), cases))
        for p in children.values():
            p.kill()
        for p in children.values():
            p.wait()
        for n in addrs:
            start(n)
        addr = addrs[leader()]
        before = live.rpc(addr, '/raft/status')['commit_index']
        errors = [e for group in pool.map(lambda c: process(c, False), cases) for e in group]
        growth = live.rpc(addr, '/raft/status')['commit_index'] - before
    (root / 'diff.json').write_text(json.dumps(errors))
    print('writes', len(cases), 'queries', sum(len(c['queries']) for c in cases),
          'errors', len(errors), 'by query', dict(Counter(e['index'] for e in errors)),
          'read log growth', growth)
    if errors or growth:
        raise SystemExit(1)


if __name__ == '__main__':
    if not __debug__:
        raise RuntimeError('Assertions required')
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    cases = [json.loads(line) for line in Path(sys.argv[2]).read_text().splitlines()]
    assert cases
    live.cluster(verify)
