#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
export CARGO_TERM_COLOR=never
unset RUST_TEST_NOCAPTURE
out="${RUNNER_TEMP:-/tmp}/dump-record-bindings"
mkdir -p "$out"
tests=(
  wal::packed_frames::dump_projection_tests::projection_reuses_the_payload_allocation_and_restores_every_transport_byte
  wal::packed_frames::dump_projection_tests::an_unpacked_projection_borrows_its_original_bytes
  wal::packed_frames::dump_projection_tests::unpacked_frame_visits_reuse_the_supplied_allocation_and_keep_exact_bytes
  wal::packed_frames::dump_projection_tests::projection_refuses_changed_transport_headers_and_footers
  wal::packed_frames::dump_projection_tests::projection_refuses_truncated_and_extra_transport_bytes
  wal::packed_frames::dump_projection_tests::binding_decode_keeps_staged_bytes_in_the_projected_frame
  wal::packed_frames::dump_projection_tests::binding_projection_still_rejects_an_inner_checksum_failure
  wal::packed_frames::dump_projection_tests::projection_refuses_a_second_transport_envelope
  wal::frame_visit_tests::adjacent_frame_reads_reuse_one_block_buffer_for_actual_file_reads
  wal::frame_visit_tests::nearby_sparse_frames_reuse_already_prefetched_bytes
  wal::frame_visit_tests::sparse_frame_reads_seek_without_scanning_the_gaps
  wal::frame_visit_tests::buffered_prefetch_stays_inside_the_captured_extent_while_the_writer_grows_it
  wal::frame_visit_tests::a_truncated_captured_file_is_not_a_successful_buffered_visit
  wal::frame_visit_tests::ordered_frame_visit_reuses_one_open_extent_and_keeps_exact_bytes_and_ends
  wal::frame_visit_tests::ordered_frame_visit_refuses_foreign_shard_and_unordered_inputs_and_reports_missing_frames
  wal::frame_visit_tests::ordered_frame_visit_preserves_callback_errors_without_reading_the_remaining_payloads
  wal::frame_visit_tests::ordered_frame_visit_keeps_its_original_descriptor_while_the_writer_rolls
  wal::frame_visit_tests::ordered_frame_visit_reads_only_selected_piece_headers_across_bounded_holds
  wal::frame_visit_tests::ordered_frame_visit_does_not_open_an_unselected_piece_header
  wal::frame_visit_tests::ordered_frame_visit_falls_back_for_a_legacy_piece_name_with_its_original_header
  wal::frame_visit_tests::ordered_frame_visit_keeps_later_piece_identity_when_an_earlier_file_has_padding
  wal::frame_visit_tests::ordered_frame_visit_keeps_the_established_cold_observer_layout_reader
  engine::dump_wal_dependencies::tests::atomic_dump_proof_binds_every_record_and_rejects_a_cut_group
  engine::dump_wal_dependencies::tests::atomic_dump_proof_stops_at_the_physical_end_of_a_packed_carrier
  engine::dump_wal_dependencies::tests::atomic_resident_manifest_keeps_the_group_through_reclaim_and_reopen
  engine::dump_wal_dependencies::tests::unused_direct_dump_wal_locator_is_rejected
  engine::dump_wal_dependencies::tests::resident_feature_proof_keeps_the_live_subset_of_each_packed_frame
  engine::dump_wal_dependencies::tests::resident_zset_proof_rejects_wrong_score_for_the_same_member_and_page
  engine::dump_wal_dependencies::tests::resident_hash_tombstone_is_portable_without_its_wal_payload
  engine::dump_wal_dependencies::tests::a_batch_record_binds_its_blocks_in_work_linear_in_the_batch
  engine::dump_wal_dependencies::tests::a_nameless_context_entry_binds_by_exact_address_and_only_once
  engine::dump_wal_dependencies::tests::resident_list_push_files_one_outcome_and_old_identical_pairs_still_bind
  engine::dump_wal_dependencies::tests::periodic_string_dump_keeps_the_wal_frame_and_writes_no_blocks
  engine::dump_wal_dependencies::tests::resident_create_refuses_unbound_capture_without_advancing_dump
  engine::dump_wal_dependencies::tests::resident_hash_frames_are_verified_without_registry_mutation
  engine::dump_wal_dependencies::tests::committed_packed_hash_checks_each_field_and_reopens_exactly
  engine::dump_wal_dependencies::tests::mixed_released_packed_dump_preserves_ttl_tombstones_and_encoded_inventory
  engine::dump_wal_dependencies::tests::a_scoped_proof_reads_only_the_selected_buckets_frames_and_keeps_the_whole_floor
  engine::dump_wal_dependencies::tests::a_scoped_proof_still_refuses_a_replaced_frame_of_a_selected_bucket
  engine::dump_wal_dependencies::tests::a_whole_shard_completing_dump_keeps_log_pages_and_proves_every_frame
  engine::dump_wal_dependencies::tests::an_empty_bucket_selection_still_refuses_a_tampered_resident_frame
  engine::dump_wal_dependencies::tests::prepared_inputs_outlive_the_capture_and_keep_original_wal_sources
  engine::dump_wal_dependencies::tests::preparation_reads_no_frames_and_verification_refuses_later_tampering
  engine::dump_wal_dependencies::tests::prepared_inputs_allow_same_owner_writes_before_frame_verification
  engine::dump_wal_dependencies::tests::prepared_inputs_keep_only_selected_scores_and_share_captured_key_handles
  engine::dump_wal_dependencies::tests::selected_hash_names_are_owned_before_the_capture_is_dropped
  engine::dump_wal_dependencies::tests::container_selector_inventory_borrows_owner_and_hash_field_bytes
  engine::dump_wal_dependencies::tests::resident_inventory_validation_borrows_captured_owner_names
  engine::dump_wal_dependencies::record_binding_tests::a_single_outcome_does_not_build_address_indexes
  engine::dump_wal_dependencies::record_binding_tests::a_single_carrier_binding_matches_the_full_address_inventory
  engine::dump_wal_dependencies::record_binding_tests::record_bindings_verify_real_frames_without_export_digests
  engine::dump_wal_dependencies::record_binding_tests::record_bindings_still_refuse_a_replaced_physical_frame
  engine::dump_wal_dependencies::record_binding_tests::committed_image_proof_cannot_use_record_only_verification
  engine::dump_wal_dependencies::record_binding_tests::atomic_record_bindings_check_every_group_member_without_hashes
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::selected_record_capture_owns_real_rows_and_metadata_without_unselected_models
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::selected_record_capture_refuses_unreconstructed_and_pins_unknown_inputs_without_publication
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::selected_record_capture_rejects_a_retired_same_id_owner_handle
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::selected_record_capture_does_not_allocate_the_full_model_snapshot
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::selected_wal_rows_take_owned_node_storage_without_copying_it_again
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::a_dirty_string_record_does_not_reverify_clean_values_in_the_same_owner
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::completing_one_dirty_string_verifies_one_frame_and_reopens_all_clean_values
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::completing_a_dirty_string_refuses_a_tampered_frame_before_clearing_and_retries
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::selected_string_completion_keeps_an_unselected_physical_owner_live
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::selected_string_completion_reads_parent_metadata_without_copying_its_image
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::selected_string_completion_does_not_clear_a_later_same_owner_write
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::selected_wal_rows_match_the_scoped_verifier_and_keep_sources_after_owner_drop
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::dense_selected_wal_verification_reuses_the_open_extent_and_still_refuses_tampering
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::selected_wal_rows_refuse_a_later_frame_replacement_without_publishing
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::selected_listing_builds_one_owned_inversion_with_one_complete_cold_fallback
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::completing_records_keep_frame_validation_without_export_digests
  engine::bucket_dump_manifest_methods::selected_dump_record_capture::tests::selected_record_bindings_check_mixed_models_without_export_hashes
  engine::tests::a_dump_writes_its_records_without_a_frontier::a_hash_in_a_bucket_dumped_while_another_buckets_claim_is_unknown_survives_a_trim_and_a_reopen
  engine::tests::a_dump_writes_its_records_without_a_frontier::a_dump_planted_to_write_its_records_only_with_a_frontier_loses_the_hash
  engine::tests::a_dump_writes_its_records_without_a_frontier::a_dump_whose_record_append_fails_leaves_its_buckets_dirty
  engine::tests::a_dump_writes_its_records_without_a_frontier::a_dump_planted_to_append_after_the_clear_leaves_its_buckets_clean_with_no_record
  engine::tests::a_dump_writes_its_records_without_a_frontier::a_failed_record_append_followed_by_another_dump_and_a_trim_loses_nothing
  engine::tests::a_dump_writes_its_records_without_a_frontier::a_dump_planted_to_append_after_the_clear_loses_the_hash_when_another_dump_and_a_trim_follow
  engine::bucket_dump_manifest_methods::wal_inventory_tests::a_completing_dump_reuses_the_current_wal_inventory
  engine::bucket_dump_manifest_methods::wal_inventory_tests::an_invalidated_inventory_rebuilds_from_the_current_capture
  engine::bucket_dump_manifest_methods::wal_inventory_tests::a_completing_dump_reuses_its_verified_whole_image_floor
  engine::bucket_dump_manifest_methods::wal_inventory_tests::an_unproved_physical_dump_keeps_its_image_floor_scan
)
[[ ${#tests[@]} -eq 81 ]]
cargo test --locked -r -p temporalstore-rust --features alloc-probe --lib \
  -- --list --color never 2>&1 | tee "$out/list.log"
for test in "${tests[@]}"; do
  [[ $(grep -Fxc "$test: test" "$out/list.log") -eq 1 ]]
done
passed=0
failed=0
index=0
for test in "${tests[@]}"; do
  log="$out/exact-$index.log"
  if cargo test --locked -r -p temporalstore-rust --features alloc-probe --lib "$test" \
    -- --exact --test-threads=1 --color never 2>&1 | tee "$log"; then
    if [[ $(grep -Fxc "test $test ... ok" "$log") -eq 1 ]] && \
      grep -Eq '^test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured;' "$log"; then
      passed=$((passed+1))
    else
      failed=$((failed+1))
    fi
  else
    failed=$((failed+1))
  fi
  index=$((index+1))
done
printf 'DUMP_RECORD_BINDINGS passed=%s failed=%s expected=%s\n' "$passed" "$failed" "${#tests[@]}"
[[ $failed -eq 0 && $passed -eq ${#tests[@]} ]]
