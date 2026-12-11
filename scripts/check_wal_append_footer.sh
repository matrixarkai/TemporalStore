#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
export CARGO_TERM_COLOR=never
unset RUST_TEST_NOCAPTURE MATRIXARK_BULK_INGEST TS_WAL_SEGMENT_BYTES TS_WAL_PREALLOCATE
: "${RUNNER_TEMP:?RUNNER_TEMP must name the test output directory}"
mkdir -p "$RUNNER_TEMP/wal-append-footer"
count=0
for t in \
    wal::append_footer_tests::append_only_footer_keeps_the_short_zero_tail \
    wal::append_footer_tests::append_only_footer_accepts_the_maximum_short_tail \
    wal::append_footer_tests::append_only_footer_accepts_an_exact_data_boundary \
    wal::append_footer_tests::local_footer_has_the_same_zero_tail \
    wal::append_footer_tests::append_only_footer_keeps_a_delimited_frame_remainder \
    wal::append_footer_tests::local_footer_keeps_a_delimited_frame_remainder \
    wal::append_footer_tests::invalid_footer_positions_do_not_mutate_the_append_only_file \
    wal::append_footer_tests::served_wal_frames_survive_multiple_pieces_and_owner_reopen
do
    log="$RUNNER_TEMP/wal-append-footer/test-$count.log"
    cargo test --locked --release -p temporalstore-rust --lib --features alloc-probe "$t" \
        -- --exact --test-threads=1 --color never 2>&1 | tee "$log"
    [ "$(grep -Ec '^running [0-9]+ tests?$' "$log" || true)" = 1 ]
    [ "$(grep -Fxc 'running 1 test' "$log" || true)" = 1 ]
    [ "$(grep -Ec '^test .* \.\.\. ' "$log" || true)" = 1 ]
    [ "$(grep -Fxc "test $t ... ok" "$log" || true)" = 1 ]
    [ "$(grep -Ec '^test result:' "$log" || true)" = 1 ]
    [ "$(grep -Ec '^test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured; [0-9]+ filtered out; finished in [0-9]+(\.[0-9]+)?s$' "$log" || true)" = 1 ]
    count=$((count + 1))
done
[ "$count" = 8 ]
