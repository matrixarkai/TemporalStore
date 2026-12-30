"""Compare deployed Raft feature queries to the generated C++ policy/range fixture."""

import json
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import live


def run(root, children, addrs, leader, start):
    def process(case, write):
        key = case["key"]
        if write:
            cmds = [
                dict(
                    kind="feature_append_with_policy",
                    key=key,
                    policy={0: "upsert", 2: "insert_if_absent", 3: "replace_existing"}[
                        p
                    ],
                    points=[
                        dict(timestamp_ms=t, value=list(v.encode())) for t, v in pts
                    ],
                )
                for p, pts in case["writes"]
            ]
        else:
            cmds = [
                dict(kind="feature_query", key=key, start_ms=lo, end_ms=hi, count=k)
                for lo, hi, k in case["queries"]
            ]
        r = live.rpc(addr, "/batch_execute", dict(shard_id=1, commands=cmds))
        if not r["status"]["ok"] or len(r["responses"]) != len(cmds):
            raise ValueError(str(r)[:300])
        errors = []
        for j, item in enumerate(r["responses"]):
            if not item["status"]["ok"]:
                raise ValueError(item)
            if write:
                continue
            actual = [
                [p["timestamp_ms"], bytes(p["value"]).decode()]
                for p in item["response"]["points"]
            ]
            expected = case["expected"][j]
            if actual != expected:
                end = cmds[j]["end_ms"]
                reason = (
                    "exclusive_end"
                    if actual and actual[-1][0] == end and actual[:-1] == expected
                    else "other"
                )
                errors.append(
                    dict(
                        key=key,
                        query=case["queries"][j],
                        expected=expected,
                        actual=actual,
                        reason=reason,
                    )
                )
        return errors

    with ThreadPoolExecutor(8) as pool:
        addr = addrs[leader()]
        list(pool.map(lambda c: process(c, True), cases))
        print(
            "writes",
            3 * len(cases),
            "commit",
            live.rpc(addr, "/raft/status")["commit_index"],
            flush=True,
        )
        for p in children.values():
            p.kill()
        for p in children.values():
            p.wait()
        for n in addrs:
            start(n)
        addr = addrs[leader()]
        before = live.rpc(addr, "/raft/status")["commit_index"]
        failures = [
            error
            for group in pool.map(lambda c: process(c, False), cases)
            for error in group
        ]
        after = live.rpc(addr, "/raft/status")["commit_index"]
        (root / "diff.json").write_text(json.dumps(failures))
        print(
            "queries",
            len(cases) * 6,
            "mismatches",
            len(failures),
            "categories",
            dict(Counter(f["reason"] for f in failures)),
            "read log growth",
            after - before,
        )
        for error in failures[:2]:
            print(error)
        if failures or after != before:
            raise SystemExit(1)


if __name__ == "__main__":
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    cases = [json.loads(line) for line in Path(sys.argv[2]).read_text().splitlines()]
    if len(sys.argv) > 3:
        cases = cases[: int(sys.argv[3])]
    if not cases:
        raise ValueError("empty fixture")
    live.cluster(run)
