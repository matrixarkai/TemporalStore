#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
export CARGO_TERM_COLOR=never
unset RUST_TEST_NOCAPTURE MATRIXARK_BULK_INGEST TS_TEST_STORE TS_ASYNC_STREAM_CRASH_DIRECTORY
: "${RUNNER_TEMP:?RUNNER_TEMP must name the test output directory}"
mkdir -p "$RUNNER_TEMP/async-wal-admission"
count=0
for t in \
    engine::async_stream_tests::async_writes_share_the_existing_admission_buffer \
    engine::async_stream_tests::async_tail_is_committed_without_another_client_write \
    engine::async_stream_tests::explicit_dump_commits_the_pending_tail_and_reopens \
    engine::async_stream_tests::synchronous_write_keeps_its_durable_barrier \
    engine::async_stream_tests::crash_child \
    engine::async_stream_tests::killed_process_recovers_only_the_committed_prefix \
    engine::async_stream_tests::maintenance_stats_do_not_drain_the_async_tail
do
    log="$RUNNER_TEMP/async-wal-admission/test-$count.log"
    cargo test --locked --release -p temporalstore-rust --lib --features alloc-probe "$t" \
        -- --exact --include-ignored --test-threads=1 --color never 2>&1 | tee "$log"
    [ "$(grep -Ec '^running [0-9]+ tests?$' "$log" || true)" = 1 ]
    [ "$(grep -Fxc 'running 1 test' "$log" || true)" = 1 ]
    [ "$(grep -Ec '^test .* \.\.\. ' "$log" || true)" = 1 ]
    [ "$(grep -Fxc "test $t ... ok" "$log" || true)" = 1 ]
    [ "$(grep -Ec '^test result:' "$log" || true)" = 1 ]
    [ "$(grep -Ec '^test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured; [0-9]+ filtered out; finished in [0-9]+(\.[0-9]+)?s$' "$log" || true)" = 1 ]
    count=$((count + 1))
done
[ "$count" = 7 ]
