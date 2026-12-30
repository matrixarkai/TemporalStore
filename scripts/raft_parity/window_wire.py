"""Compile the checked-in protobuf schema and probe an isolated RF3 server over HTTP."""

import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

import live
from window_batch import command

schema = Path(__file__).resolve().parents[2] / "proto"
with tempfile.TemporaryDirectory() as generated:
    subprocess.run(
        [
            "protoc",
            "--experimental_allow_proto3_optional",
            "-I",
            str(schema),
            "--python_out=" + generated,
            "temporalstore/v1/temporalstore.proto",
        ],
        check=True,
    )
    sys.path.insert(0, generated)
    from temporalstore.v1 import temporalstore_pb2 as pb

    sys.path.pop(0)


def request(addr, message, path="/batch_execute_protobuf"):
    req = urllib.request.Request(
        "http://" + addr + path,
        message.SerializeToString(),
        headers={
            "Content-Type": "application/x-protobuf",
            "Authorization": "Bearer " + live.token,
        },
    )
    with urllib.request.urlopen(req, timeout=10) as f:
        if path == "/batch_write_protobuf":
            return pb.BatchWriteOutcome.FromString(f.read())
        return pb.BatchExecuteResponse.FromString(f.read())


def verify(root, children, addrs, leader, start):
    l = leader()
    a = addrs[l]
    version = live.rpc(a, "/get_info/1")["info"]["load_version"]

    def merge(i, fence):
        batch = pb.BatchExecuteRequest(shard_id=1, load_version=fence)
        c = command(i)
        m = batch.commands.add().feature_append_with_policy
        m.key = c["key"]
        m.policy = pb.FEATURE_WRITE_POLICY_MERGE_REDUCE
        for p in c["points"]:
            m.points.add(timestamp_ms=p["timestamp_ms"], value=bytes(p["value"]))
        return batch

    def index():
        return live.rpc(a, "/raft/status")["commit_index"]

    before = index()
    receipt = request(a, merge(0, version))
    assert (
        receipt.status.ok
        and len(receipt.responses) == 1
        and receipt.responses[0].status.ok
    ), receipt
    assert (
        receipt.responses[0].count == 3 and receipt.responses[0].cells_created == 6
    ), receipt
    assert index() == before + 1
    print("merge committed", flush=True)
    values = pb.BatchExecuteRequest(shard_id=1)
    append = values.commands.add().feature_append
    append.key = "wire-count"
    for ts in (100, 99, 101):
        append.points.add(timestamp_ms=ts, value=b"1")
    r = request(a, values)
    assert r.status.ok and r.responses[0].status.ok and index() == before + 2, r

    def read(addr):
        q = pb.SharedFeatureAggregateRequest(
            shard_id=1, load_version=version, aggregator="count"
        )
        q.keys.keys.append("wire-count")
        q.keys.window.start_ms = 90
        q.keys.window.end_ms = 110
        result = request(addr, q, "/batch_feature_aggregate_protobuf")
        assert (
            result.status.ok
            and result.responses[0].status.ok
            and result.responses[0].integer == 3
        ), result
        print("stream aggregate", result.responses[0].integer, flush=True)

    read(a)
    assert index() == before + 2
    stale = request(a, merge(1, version + 1))
    print(
        "stale request",
        stale.status.code,
        "commit delta",
        index() - before - 2,
        flush=True,
    )
    assert stale.status.code == "load_version_mismatch" and index() == before + 2
    write_path = "/batch_write_protobuf"
    bad = request(a, merge(1, version + 1), write_path)
    assert bad.status.code == "load_version_mismatch" and bad.applied == 0, bad
    assert index() == before + 2
    ok = request(a, merge(2, version), write_path)
    assert ok.status.ok and ok.applied == 1 and not ok.errors, ok
    assert index() == before + 3
    print("write-only endpoint rejected stale version and applied one valid write")
    children[l].kill()
    children[l].wait()
    n = leader()
    read(addrs[n])
    for i in range(3):
        reply = live.rpc(
            addrs[n], "/raft/read", dict(node_id=n, command=command(i, True))
        )
        assert reply["status"]["ok"] and reply["response"]["ranked"]["samples"] == (
            2 if i != 1 else 0
        ), reply
    print(
        "PASS protobuf merge, generation fencing and streaming aggregate after leader loss"
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions are required")
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    live.cluster(verify)
