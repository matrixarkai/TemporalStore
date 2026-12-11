#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
export CARGO_TERM_COLOR=never
unset RUST_TEST_NOCAPTURE
out="${RUNNER_TEMP:-/tmp}/index-bucket-batch-controls"
mkdir -p "$out"
cargo test --locked --release -p temporalstore-rust --lib --features alloc-probe --no-run --message-format=json \
  2>&1 | tee "$out/compile.jsonl"
binary=$(python3 - "$out/compile.jsonl" <<'PY'
import json, sys
paths = set()
for line in open(sys.argv[1]):
    try: row = json.loads(line)
    except json.JSONDecodeError: continue
    if row.get('reason') == 'compiler-artifact' and row.get('executable') and row.get('profile', {}).get('test') and row['target']['name'] == 'temporalstore_rust':
        paths.add(row['executable'])
assert len(paths) == 1, paths
print(paths.pop())
PY
)
"$binary" --list --format terse | tee "$out/list.txt"
tests=(
  index_log::index_log_bucket_batch_tests::bucket_dump_batches_preserve_exact_frames_and_reopen
  index_log::index_log_bucket_batch_tests::served_bucket_dump_uses_aggregate_append_requests
  index_log::index_log_bucket_batch_tests::dump_encoding_and_writes_release_the_selected_writer
  index_log::index_log_bucket_batch_tests::bucket_batches_keep_existing_roll_boundaries
  index_log::index_log_bucket_batch_tests::partial_bucket_write_restores_the_prefix_and_keeps_reserved_order
  index_log::index_log_bucket_batch_tests::failed_bucket_barrier_never_publishes_the_ledger_and_repairs_before_new_writes
  index_log::index_log_bucket_batch_tests::conditional_bucket_append_still_compares_the_completed_ledger
  index_log::index_log_bucket_batch_tests::bucket_sequence_exhaustion_refuses_before_reservation_or_write
  index_log::index_log_bucket_batch_tests::bucket_dump_barrier_survives_process_kill
  index_log::index_log_group_write_tests::a_record_nothing_waits_on_is_numbered_and_queued_not_written
  index_log::index_log_group_write_tests::a_reader_finishes_the_queue_first_and_it_is_one_write_in_order
  index_log::index_log_group_write_tests::a_record_that_asks_to_be_durable_is_written_after_what_is_queued
  index_log::index_log_group_write_tests::dropping_the_store_writes_the_tail_and_the_next_store_continues_the_numbering
  index_log::index_log_group_write_tests::a_failed_batch_is_retried_whole_and_never_duplicated
  index_log::index_log_group_write_tests::a_write_that_stops_part_way_is_cut_back_so_the_retry_leaves_no_torn_record
  index_log::index_log_group_write_tests::appenders_on_many_threads_share_writes_and_no_record_is_lost_or_reordered
  index_log::index_log_group_write_tests::with_the_switch_off_every_record_is_written_at_once
  index_log::index_log_group_write_tests::a_queue_nobody_reads_is_written_by_the_loop_flusher
  index_log::index_log_group_write_tests::pending_budget_spans_failed_streams_and_an_in_flight_batch
  index_log::index_log_group_write_tests::pending_encode_discard_and_terminal_drop_release_exact_charges
  index_log::index_log_group_write_tests::old_index_barrier_cannot_cover_a_ticket_registered_after_roll
  index_log::index_log_group_write_tests::failed_index_truncation_fences_ack_and_retries_only_the_original_file
  index_log::index_log_group_write_tests::a_flush_encodes_without_the_stream_lock_so_a_writer_to_the_same_stream_is_not_held
  index_log::index_log_group_write_tests::a_flush_that_encodes_under_the_lock_holds_a_writer_back
  index_log::index_log_group_write_tests::a_flush_writes_without_the_stream_lock_and_a_reader_waits_for_the_batch_in_flight
  index_log::index_log_group_write_tests::a_flush_that_writes_under_the_lock_holds_a_writer_back
  index_log::index_log_group_write_tests::a_write_that_fails_outside_the_lock_is_retried_whole_before_a_record_queued_meanwhile
  index_log::index_log_group_write_tests::a_partial_frame_at_the_tail_after_a_kill_inside_the_write_is_cut_and_appends_continue
  index_log::index_log_group_write_tests::a_commit_returns_only_after_the_batch_in_flight_is_on_disk
)
[[ ${#tests[@]} -eq 29 ]]
[[ $(grep -c '^index_log::index_log_bucket_batch_tests::.*: test$' "$out/list.txt") -eq 9 ]]
[[ $(grep -c '^index_log::index_log_group_write_tests::.*: test$' "$out/list.txt") -eq 20 ]]
passed=0
for test in "${tests[@]}"; do
  [[ $(grep -Fxc "$test: test" "$out/list.txt") -eq 1 ]]
  log="$out/exact-$passed.log"
  "$binary" "$test" --exact --test-threads=1 2>&1 | tee "$log"
  [[ $(grep -Fxc "test $test ... ok" "$log") -eq 1 ]]
  grep -Eq '^test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured;' "$log"
  passed=$((passed+1))
done
[[ $passed -eq 29 ]]
printf 'INDEX_BUCKET_BATCH_CONTROLS passed=%s\n' "$passed"
