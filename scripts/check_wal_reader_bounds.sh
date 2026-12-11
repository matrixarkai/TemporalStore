#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
export CARGO_TERM_COLOR=never
unset RUST_TEST_NOCAPTURE MATRIXARK_BULK_INGEST TS_TEST_STORE
: "${RUNNER_TEMP:?RUNNER_TEMP must name the test output directory}"
mkdir -p "$RUNNER_TEMP/wal-reader-bounds"
count=0
for t in \
    wal::header_prefix_tests::object_header_probe_does_not_fetch_record_payloads \
    wal::header_prefix_tests::object_header_probe_completes_short_reads \
    wal::header_prefix_tests::bounded_object_header_probe_still_refuses_bad_checksums \
    wal::packed_frames::reservation_tests::transport_reader_reserves_headers_and_footers \
    wal::packed_frames::reservation_tests::logical_reader_keeps_the_logical_reservation \
    wal::packed_frames::reservation_tests::initial_reservation_keeps_the_existing_untrusted_length_bound \
    wal::packed_frames::reservation_tests::reserved_transport_still_refuses_corrupt_and_incomplete_frames \
    wal::packed_frames::reservation_tests::growth_stops_at_the_complete_large_frame_size \
    wal::packed_frames::reservation_tests::growth_requires_observed_chunks_and_refuses_invalid_layouts
do
    log="$RUNNER_TEMP/wal-reader-bounds/test-$count.log"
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
[ "$count" = 9 ]
