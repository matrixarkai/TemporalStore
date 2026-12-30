#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
fixture=$(realpath "${1:?supply oracle.tsv}")
cd "${2:?supply existing isolated run directory}"
bin="$root/target/release/window_raft_scale"
run=$(mktemp -d "$PWD/series.XXXXXX")
echo "$run"
git -C "$root" rev-parse HEAD > "$run/revision"
sha256sum "$bin" "$(dirname "$bin")/raft_node" > "$run/binaries"
mkdir "$run/aggregate"
(
    cd "$run/aggregate"
    cp "$fixture" .
    sha256sum oracle.tsv > fixture.sha256
    TS_AGG_ORACLE=oracle.tsv TS_WINDOW_RESTART=1 "$bin" --base-port 32300 --shards 2 --threads-per-shard 8 --ops-per-thread 1024 --target-qps 1000 >summary.json 2>run.log
    python3 - <<'PY'
import json
d=json.load(open('summary.json'))
assert d['workload']=='temporal_aggregate_cpp' and d['restarted']
for k in ('write_phase','read_phase'):
    assert d[k]['successful_ops']==16384 and d[k]['failed_ops']==0
    assert max(d[k]['max_gap_us_by_shard'])<=1000000
    print(k,d[k])
PY
)
for spec in 1000:125 10000:1250 50000:1250 10000:12500; do
    rate=${spec%:*}
    n=${spec#*:}
    phase="$run/$rate-$n"
    mkdir "$phase"
    cd "$phase"
    free -b > memory.before
    df -B1 . > disk.before
    echo "Starting $((80*n)) operations at $rate offered requests/s"
    "$bin" --base-port 32100 --shards 2 --threads-per-shard 20 --ops-per-thread "$n" --target-qps "$rate" >summary.json 2>run.log
    python3 - "$n" <<'PY'
import json,sys
data=json.load(open('summary.json'))
for phase in ('write_phase','read_phase'):
    d=data[phase]
    print(phase,d,flush=True)
    if d['successful_ops']!=int(sys.argv[1])*40 or d['failed_ops'] or max(d['max_gap_us_by_shard'])>1000000:
        raise SystemExit('Investigate progress or correctness before advancing')
PY
done
python3 "$root/scripts/raft_parity/segmented.py" "$run/segmented-10m" --binary "$bin" --segments 50 --per-worker 2500
