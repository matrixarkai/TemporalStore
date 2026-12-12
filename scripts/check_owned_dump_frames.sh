#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
export CARGO_TERM_COLOR=never
unset RUST_TEST_NOCAPTURE MATRIXARK_BULK_INGEST TS_TEST_STORE
: "${RUNNER_TEMP:?RUNNER_TEMP must name the test output directory}"
mkdir -p "$RUNNER_TEMP/owned-dump-frame-decoding"
count=0
for t in \
    wal_proto::dump_view::tests::dump_view_matches_replay_for_all_payload_encodings \
    wal_proto::dump_view::tests::dump_view_raw_blocks_keep_the_original_frame_allocation \
    wal_proto::dump_view::tests::dump_view_restores_omitted_command_keys_and_block_identities \
    wal_proto::dump_view::tests::dump_view_preserves_commands_and_atomic_metadata \
    wal_proto::dump_view::tests::dump_view_keeps_command_errors_and_complete_message_validation \
    wal_proto::dump_view::tests::dump_view_keeps_frame_integrity_and_unknown_encoding_refusal \
    wal_proto::dump_view::tests::dump_view_does_not_allocate_a_second_staged_payload \
    engine::dump_wal_dependencies::tests::a_scoped_proof_still_refuses_a_replaced_frame_of_a_selected_bucket \
    engine::dump_wal_dependencies::tests::preparation_reads_no_frames_and_verification_refuses_later_tampering \
    engine::dump_wal_dependencies::tests::committed_packed_hash_checks_each_field_and_reopens_exactly \
    engine::dump_wal_dependencies::tests::periodic_string_dump_keeps_the_wal_frame_and_writes_no_blocks \
    wal::packed_frames::dump_projection_tests::projection_reuses_the_payload_allocation_and_restores_every_transport_byte \
    wal::packed_frames::dump_projection_tests::an_unpacked_projection_borrows_its_original_bytes \
    wal::packed_frames::dump_projection_tests::projection_refuses_changed_transport_headers_and_footers \
    wal::packed_frames::dump_projection_tests::projection_refuses_truncated_and_extra_transport_bytes \
    wal::packed_frames::dump_projection_tests::binding_decode_keeps_staged_bytes_in_the_projected_frame \
    wal::packed_frames::dump_projection_tests::binding_projection_still_rejects_an_inner_checksum_failure \
    wal::packed_frames::dump_projection_tests::projection_refuses_a_second_transport_envelope
do
    log="$RUNNER_TEMP/owned-dump-frame-decoding/test-$count.log"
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
[ "$count" = 18 ]
