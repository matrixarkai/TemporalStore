"""Verify completed async jobs, not just acceptance into the local queue."""

import sys
import time
from pathlib import Path

import live
from window_batch import command


def verify(root, children, addrs, leader, start):
    owner = leader()
    a = addrs[owner]
    other = next(n for n in addrs if n != owner)
    version = live.rpc(a, "/get_info/1")["info"]["load_version"]
    cases = [
        (owner, None, "ok"),
        (owner, version, "ok"),
        (owner, version + 1, "load_version_mismatch"),
        (other, None, "raft_write_not_started"),
    ]
    for i, (node, fence, code) in enumerate(cases):
        before = live.rpc(a, "/raft/status")["commit_index"]
        body = dict(shard_id=1, command=command(i))
        path = "/async_execute"
        if fence is not None:
            body["load_version"] = fence
            path += "_checked"
        addr = addrs[node]
        job = live.rpc(addr, path, body)
        assert job["status"]["ok"], job
        deadline = time.monotonic() + 15
        while True:
            result = live.rpc(addr, "/jobs/" + str(job["job_id"]))
            if result["finished_at_ms"] is not None:
                break
            assert time.monotonic() < deadline, result
            time.sleep(0.01)
        delta = live.rpc(a, "/raft/status")["commit_index"] - before
        print(node, path, result["status"]["code"], "commit delta", delta, flush=True)
        assert delta == int(code == "ok") and result["status"]["code"] == code, result
        output = result["output"]["Execute" if fence is None else "CheckedExecute"]
        assert output["status"]["code"] == code, output
        if code == "ok":
            reply = (
                output["response"] if fence is None else output["response"]["response"]
            )
            assert reply["samples_written"] == 3 and reply["cells_created"] == 6, reply

    def check():
        n = leader()
        for i in range(len(cases)):
            reply = live.rpc(
                addrs[n], "/raft/read", dict(node_id=n, command=command(i, True))
            )
            assert reply["status"]["ok"], reply
            rank = reply["response"]["ranked"]
            if i < 2:
                assert rank["samples"] == 2 and len(rank["rows"]) == 2, rank
                assert [row["lanes"] for row in rank["rows"]] == [
                    [200, 2],
                    [200, 3 * (i + 2)],
                ], rank
            else:
                assert not rank["rows"] and rank["samples"] == 0, rank
        print("verified committed jobs and rejected keys on leader", n, flush=True)

    children[owner].kill()
    children[owner].wait()
    check()
    for child in children.values():
        child.kill()
    for child in children.values():
        child.wait()
    for node in addrs:
        start(node)
    check()
    print("PASS async RF3 failover and recovery")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions are required")
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    live.cluster(verify)
