#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI

set -euo pipefail
export CARGO_TERM_COLOR=never
unset RUST_TEST_NOCAPTURE MATRIXARK_BULK_INGEST TS_TEST_STORE
mkdir -p "$RUNNER_TEMP/dump-selected-completion"
count=0
for t in \
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::selected_wal_rows_take_owned_node_storage_without_copying_it_again \
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::a_dirty_string_record_does_not_reverify_clean_values_in_the_same_owner \
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::completing_one_dirty_string_verifies_one_frame_and_reopens_all_clean_values \
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::completing_a_dirty_string_refuses_a_tampered_frame_before_clearing_and_retries \
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::selected_string_completion_keeps_an_unselected_physical_owner_live \
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::selected_string_completion_does_not_clear_a_later_same_owner_write
do
  log="$RUNNER_TEMP/dump-selected-completion/test-$count.log"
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
[ "$count" = 6 ]
