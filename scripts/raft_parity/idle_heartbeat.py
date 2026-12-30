"""Exercise leader heartbeats with the timing used by window_raft_scale."""
import json
from pathlib import Path
import sys
import time
import urllib.request

import live


def test(root, children, addrs, leader, start):
    initial = leader()
    t0 = time.monotonic()
    history = []
    for _ in range(40):
        state = live.rpc(addrs[initial], "/raft/status")
        request = urllib.request.Request("http://" + addrs[initial] + "/metrics",
                                         headers={"Authorization": "Bearer " + live.token})
        with urllib.request.urlopen(request, timeout=3) as response:
            counts = [int(line.rsplit(" ", 1)[1]) for line in response.read().decode().splitlines()
                      if line.startswith("temporalstore_raft_matrixraft_peer_append_requests{")]
        assert len(counts) == 3, counts
        here = next(n for n in state["nodes"] if n["node_id"] == initial)
        history.append([round(time.monotonic()-t0, 3), state["leader_id"], here["role"], sum(counts)])
        print(json.dumps(history[-1]), flush=True)
        time.sleep(.25)
    rate = (history[-1][3]-history[0][3])/(history[-1][0]-history[0][0])
    print("leader", initial, "peer append requests/s", rate, flush=True)
    assert all(n == initial and str(role).lower() == "leader" for _, n, role, _ in history)
    assert 6 <= rate <= 14, rate


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("requires assertions")
    live.binary = Path(sys.argv[1]).resolve(strict=True)
    live.cluster(test, extra_flags=dict(RAFT_HEARTBEAT_INTERVAL_MS=200,
                                        RAFT_ELECTION_TICK_MS=2000,
                                        RAFT_RPC_DEADLINE_MS=5000,
                                        RAFT_RPC_RETRIES=5))
