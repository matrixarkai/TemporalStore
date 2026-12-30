# Live Raft window maintenance

Run this test on an isolated host with local ports available. It starts a metadata quorum, data voters and two proxies. The harness enables local snapshot control on its test nodes. It kills and restarts the data leader after checking a snapshot under load.

Use the varied fixture generator from PR #4989. The original 13-column fixture lacks bucket widths, query bounds and the presence mask. The commands below use a fixed revision and a fresh directory. Set CPP_ARCHIVE to the absolute path of the C++ source archive expected by the generator. Set BIN to the directory containing the three Rust executables.

```bash
set -eu
work=$(mktemp -d)
git fetch origin refs/pull/4989/head
git show 47a3b9bee19ccda86830b48e50602cbcf4739e78:scripts/window_cpp_oracle.py > "$work/oracle.py"
(cd "$work" && python3 oracle.py "$CPP_ARCHIVE" --sets 4 --varied)
protoc --experimental_allow_proto3_optional -Iproto --python_out="$work" proto/temporalstore/v1/temporalstore.proto
export PYTHONPATH="$work:$PWD/scripts/raft_parity"
TS_RAFT_ELECTION_TICK_MS=50 TS_RAFT_HEARTBEAT_INTERVAL_MS=75 TS_PROXY_IO_TIMEOUT_MS=1500 \
python3 tools/test_rebalance_failover.py "$BIN/matrixark_rust_datanode" \
  --metaserver "$BIN/matrixark_rust_metaserver" \
  --window-proxy "$BIN/matrixark_rust_service_proxy" \
  --scoped-raft-rpc --extra-raft-shard \
  --aggregate-oracle "$work/oracle-003.tsv" \
  --aggregate-sha256 0b1442e2e42676f4b066e2d5e627d8f421db3d086f72a8882d3a107628606129
```

Install the Python protobuf runtime and protoc first. The harness inspects the stopped leader’s Raft WAL before restart. It verifies frame checksums, sequence continuity, the installed snapshot index and its external image file. A successful trigger alone is insufficient.

The default sweep checks four writes per case and four interval queries per case at each of three stages. The first two query sweeps go through both proxies before and after leader loss. The third goes directly to the returning voter. A 256-case smoke run is available with `--aggregate-cases 256`.

The test checks the C++ reducer results, presence flags, bucket starts and truncation. During the snapshot it repeatedly queries one completed series while other series receive writes. Each stream must complete operations during the successful trigger, and consecutive completions during the online sweep must stay less than one second apart. This measures progress per stream, not an upper bound on individual requests.

Each trigger attempt prints a `snapshot_window` record, even on a request timeout. The record reports completion counts and the longest gap including the two edges of the request interval. A held snapshot can retry while traffic remains active. A timeout fails the run. The ordinary leader failover and ranking checks still apply.
