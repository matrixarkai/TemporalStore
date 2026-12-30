// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

// THE TEST-MODULE LIST. Nothing but module declarations and the comments that describe them.
//
// This file is `merge=union` in `.gitattributes`: when two branches each add a module, git keeps
// BOTH lines instead of raising a conflict. That is only safe while this file stays a flat list --
// union keeps both sides of an EDITED line too, so a declaration edited on two branches becomes a
// duplicate `mod`, which is a compile error rather than silent corruption. Put code, `use` items
// or anything with structure in `engine_regression_tests.rs`, never here.
//
// This file is `include!`d by `engine_regression_tests.rs` and is NOT a module of its own.

#[path = "tests/engine_tests_conformance.rs"]
mod conformance;
#[path = "tests/concurrent_commit.rs"]
mod concurrent_commit;
#[path = "tests/raft_apply_coalesce.rs"]
mod raft_apply_coalesce;
#[path = "tests/phase1_flat.rs"]
mod phase1_flat;
#[path = "tests/storage_maintenance_and_compaction.rs"]
mod part1;
#[path = "tests/cache_tiers_and_command_execution.rs"]
mod part2;
#[path = "tests/engine_tests_quota.rs"]
mod quota;
#[path = "tests/stream_reads_and_shard_controls.rs"]
mod part3;
#[path = "tests/persistence_recovery_and_accounting.rs"]
mod part4;
#[path = "tests/expiry_scale.rs"]
mod expiry_scale;
#[path = "tests/a_default_write_appends_an_empty_index_record.rs"]
mod a_default_write_appends_an_empty_index_record;
#[path = "tests/a_precision_is_part_of_a_bucket_identity.rs"]
mod a_precision_is_part_of_a_bucket_identity;
#[path = "tests/a_bucket_is_cut_on_the_local_clock.rs"]
mod a_bucket_is_cut_on_the_local_clock;
#[path = "tests/a_distinct_write_is_stored_at_two_levels.rs"]
mod a_distinct_write_is_stored_at_two_levels;

#[path = "tests/deadline_source_guards.rs"]
mod deadline_source_guards;
#[path = "tests/a_container_write_asks_its_own_slot.rs"]
mod a_container_write_asks_its_own_slot;
#[path = "tests/reclaim_dump.rs"]
mod reclaim_dump;
#[path = "tests/claim_stamp_hold.rs"]
mod claim_stamp_hold;
#[path = "tests/a_resp_hash_write_asks_the_field_map.rs"]
mod a_resp_hash_write_asks_the_field_map;
#[path = "tests/a_set_command_can_name_many_members.rs"]
mod a_set_command_can_name_many_members;
#[path = "tests/a_sorted_set_command_can_name_many_members.rs"]
mod a_sorted_set_command_can_name_many_members;
#[path = "tests/a_list_command_can_name_many_elements.rs"]
mod a_list_command_can_name_many_elements;
#[path = "tests/command_surface.rs"]
mod command_surface;
#[path = "tests/expiry_command_boundaries.rs"]
mod expiry_command_boundaries;
#[path = "tests/address_footprint.rs"]
mod address_footprint;
#[path = "tests/address_word_footprint.rs"]
mod address_word_footprint;
#[path = "tests/serving_read_guard.rs"]
mod serving_read_guard;
#[path = "tests/poison_shard_guard.rs"]
mod poison_shard_guard;
#[path = "tests/restore_serving_gate.rs"]
mod restore_serving_gate;
#[path = "tests/page_and_block_counter_ratio.rs"]
mod page_and_block_counter_ratio;
#[path = "tests/page_and_block_name_one_tier.rs"]
mod page_and_block_name_one_tier;
#[path = "tests/manifest_restore_model_maps.rs"]
mod manifest_restore_model_maps;
#[path = "tests/round_scale.rs"]
mod round_scale;
#[path = "tests/round_stage_cost.rs"]
mod round_stage_cost;
#[path = "tests/round_backlog_cost.rs"]
mod round_backlog_cost;
#[path = "tests/round_walk_scope.rs"]
mod round_walk_scope;
#[path = "tests/sparse_routing_feasibility_prototype.rs"]
mod sparse_routing_feasibility_prototype;
#[path = "tests/delta_dump_absence_proof_feasibility_prototype.rs"]
mod delta_dump_absence_proof_feasibility_prototype;
#[path = "tests/bucket_filing_range.rs"]
mod bucket_filing_range;
#[path = "tests/inner_range.rs"]
mod inner_range;
#[path = "tests/shard_carried_range.rs"]
mod shard_carried_range;
#[path = "tests/shard_carried_identity.rs"]
mod shard_carried_identity;
#[path = "tests/index_bytes_per_key.rs"]
mod index_bytes_per_key;
#[path = "tests/where_an_objects_refs_could_live.rs"]
mod where_an_objects_refs_could_live;
#[path = "tests/sibling_handles.rs"]
mod sibling_handles;
#[path = "tests/level_two_value.rs"]
mod level_two_value;
#[path = "tests/log_resident_is_derived.rs"]
mod log_resident_is_derived;
#[path = "tests/fold_hash_map_completeness.rs"]
mod fold_hash_map_completeness;
#[path = "tests/recorded_map_invariant.rs"]
mod recorded_map_invariant;
#[path = "tests/a_rewrite_asks_once_whether_two_elements_share_a_block.rs"]
mod a_rewrite_asks_once_whether_two_elements_share_a_block;
#[path = "tests/set_install_census.rs"]
mod set_install_census;
#[path = "tests/model_number_agreement.rs"]
mod model_number_agreement;
#[path = "tests/model_slot_is_a_position.rs"]
mod model_slot_is_a_position;
#[path = "tests/dump_scale.rs"]
mod dump_scale;
#[path = "tests/dump_release_scale.rs"]
mod dump_release_scale;
#[path = "tests/what_a_heap_trim_costs_a_writer.rs"]
mod what_a_heap_trim_costs_a_writer;
#[path = "tests/index_write_amplification.rs"]
mod index_write_amplification;
#[path = "tests/restore_scale.rs"]
mod restore_scale;
#[path = "tests/restore_large_scale.rs"]
mod restore_large_scale;
#[path = "tests/promote_precondition.rs"]
mod promote_precondition;
#[path = "tests/alloc_class_scale.rs"]
mod alloc_class_scale;
#[path = "tests/evict_scale.rs"]
mod evict_scale;
#[path = "tests/resident_size_cache.rs"]
mod resident_size_cache;
#[path = "tests/reclaiming_space_is_its_own_pass.rs"]
mod reclaiming_space_is_its_own_pass;
#[path = "tests/cache_read_cost.rs"]
mod cache_read_cost;
#[path = "tests/a_timestamped_point_names_itself_once.rs"]
mod a_timestamped_point_names_itself_once;
#[path = "tests/a_hash_write_files_only_what_it_wrote.rs"]
mod a_hash_write_files_only_what_it_wrote;
#[path = "tests/a_write_names_only_the_blocks_of_the_objects_it_touched.rs"]
mod a_write_names_only_the_blocks_of_the_objects_it_touched;
#[path = "tests/a_delete_names_only_the_blocks_of_its_own_bucket.rs"]
mod a_delete_names_only_the_blocks_of_its_own_bucket;
#[path = "tests/a_plan_learns_a_log_tail_from_its_appenders.rs"]
mod a_plan_learns_a_log_tail_from_its_appenders;
#[path = "tests/a_removal_states_no_block_rows.rs"]
mod a_removal_states_no_block_rows;
#[path = "tests/a_hash_delete_files_nothing.rs"]
mod a_hash_delete_files_nothing;
#[path = "tests/a_sequence_write_states_the_rows_it_wrote.rs"]
mod a_sequence_write_states_the_rows_it_wrote;
#[path = "tests/a_cached_feature_query_sees_a_sequence_add.rs"]
mod a_cached_feature_query_sees_a_sequence_add;
#[path = "tests/a_sequence_query_decodes_each_row_where_it_sits.rs"]
mod a_sequence_query_decodes_each_row_where_it_sits;
#[path = "tests/a_compaction_does_not_lose_a_dirty_objects_dump.rs"]
mod a_compaction_does_not_lose_a_dirty_objects_dump;
#[path = "tests/a_counter_increment_writes_its_series_when_due.rs"]
mod a_counter_increment_writes_its_series_when_due;
#[path = "tests/a_control_state_series_reopens_after_a_dump_and_a_crash.rs"]
mod a_control_state_series_reopens_after_a_dump_and_a_crash;
#[path = "tests/a_family_key_shares_its_base_keys_bucket.rs"]
mod a_family_key_shares_its_base_keys_bucket;
#[path = "tests/a_manifest_is_fingerprinted_once_not_once_per_plan.rs"]
mod a_manifest_is_fingerprinted_once_not_once_per_plan;
#[path = "tests/a_retained_manifest_set_is_computed_once_per_list.rs"]
mod a_retained_manifest_set_is_computed_once_per_list;
#[path = "tests/a_hash_get_all_shares_its_block_keys.rs"]
mod a_hash_get_all_shares_its_block_keys;
#[path = "tests/a_feature_sum_reads_each_point_in_place.rs"]
mod a_feature_sum_reads_each_point_in_place;
#[path = "tests/feature_serving_key_work.rs"]
mod feature_serving_key_work;
#[path = "tests/warm_read_decomposition.rs"]
mod warm_read_decomposition;
#[path = "tests/wal_reclaim_frame_boundary.rs"]
mod wal_reclaim_frame_boundary;
#[path = "tests/blocks_per_bucket.rs"]
mod blocks_per_bucket;
#[path = "tests/bucket_fill.rs"]
mod bucket_fill;
#[path = "tests/routing_range_default.rs"]
mod routing_range_default;
#[path = "tests/context_node_survives_reload.rs"]
mod context_node_survives_reload;
#[path = "tests/durable_outranks_derived.rs"]
mod durable_outranks_derived;
#[path = "tests/per_item_byte_budget.rs"]
mod per_item_byte_budget;
#[path = "tests/flat_block_list.rs"]
mod flat_block_list;
#[path = "tests/range_free_bucket_id.rs"]
mod range_free_bucket_id;
#[path = "tests/container_member_shadow.rs"]
mod container_member_shadow;
#[path = "tests/element_ordinal_reuse.rs"]
mod element_ordinal_reuse;
#[path = "tests/block_entry_names.rs"]
mod block_entry_names;
#[path = "tests/block_entry_handles.rs"]
mod block_entry_handles;
#[path = "tests/a_feature_point_with_an_empty_value_is_filed_like_any_other.rs"]
mod a_feature_point_with_an_empty_value_is_filed_like_any_other;
#[path = "tests/bucket_sequence_budget.rs"]
mod bucket_sequence_budget;
#[path = "tests/bucket_node_arms.rs"]
mod bucket_node_arms;
#[path = "tests/bucket_node_container_header.rs"]
mod bucket_node_container_header;
#[path = "tests/bucket_flag_masks.rs"]
mod bucket_flag_masks;
#[path = "tests/the_dirty_buckets_are_a_set_the_map_keeps.rs"]
mod the_dirty_buckets_are_a_set_the_map_keeps;
#[path = "tests/a_dump_clear_asks_only_the_buckets_it_names.rs"]
mod a_dump_clear_asks_only_the_buckets_it_names;
#[path = "tests/inline_arm_trade.rs"]
mod inline_arm_trade;
#[path = "tests/layout_arm_selection.rs"]
mod layout_arm_selection;
#[path = "tests/entry_object_identity.rs"]
mod entry_object_identity;
#[path = "tests/bucket_tombstone_budget.rs"]
mod bucket_tombstone_budget;
#[path = "tests/entry_count_versus_block_count.rs"]
mod entry_count_versus_block_count;
#[path = "tests/block_entry_name_pointer.rs"]
mod block_entry_name_pointer;
#[path = "tests/bucket_mark_in_place_budget.rs"]
mod bucket_mark_in_place_budget;
#[path = "tests/bucket_dirty_share_under_dumps.rs"]
mod bucket_dirty_share_under_dumps;
#[path = "tests/model_map_container_cost.rs"]
mod model_map_container_cost;
#[path = "tests/container_block_ordinal.rs"]
mod container_block_ordinal;
#[path = "tests/what_a_new_container_element_scans.rs"]
mod what_a_new_container_element_scans;
#[path = "tests/block_entry_element_naming.rs"]
mod block_entry_element_naming;
#[path = "tests/index_resident_truth.rs"]
mod index_resident_truth;
#[path = "tests/carried_block_identity.rs"]
mod carried_block_identity;
#[path = "tests/campaign_end_to_end.rs"]
mod campaign_end_to_end;
#[path = "tests/length_answer_and_listing_agree.rs"]
mod length_answer_and_listing_agree;
#[path = "tests/set_listing_block_reads.rs"]
mod set_listing_block_reads;
#[path = "tests/set_scan.rs"]
mod set_scan;
#[path = "tests/zset_count_adjust.rs"]
mod zset_count_adjust;
#[path = "tests/hash_batch_ordinals.rs"]
mod hash_batch_ordinals;
#[path = "tests/object_is_a_key_not_an_element.rs"]
mod object_is_a_key_not_an_element;
#[path = "tests/container_block_element_key.rs"]
mod container_block_element_key;
#[path = "tests/the_entry_cannot_name_its_object_by_slot.rs"]
mod the_entry_cannot_name_its_object_by_slot;
#[path = "tests/the_entry_cannot_point_at_the_object_list.rs"]
mod the_entry_cannot_point_at_the_object_list;
#[path = "tests/resident_map_readers.rs"]
mod resident_map_readers;
#[path = "tests/container_blocks_are_batched.rs"]
mod container_blocks_are_batched;
#[path = "tests/view_rebuild_block_read_failures.rs"]
mod view_rebuild_block_read_failures;
#[path = "tests/folded_block_membership.rs"]
mod folded_block_membership;
#[path = "tests/container_tombstone_collection.rs"]
mod container_tombstone_collection;
#[path = "tests/container_tombstone_entry.rs"]
mod container_tombstone_entry;
#[path = "tests/tombstone_reload_path.rs"]
mod tombstone_reload_path;
#[path = "tests/the_dump_door_reads_the_index_stamp.rs"]
mod the_dump_door_reads_the_index_stamp;
#[path = "tests/no_door_delivers_a_sequence_map.rs"]
mod no_door_delivers_a_sequence_map;
#[path = "tests/hash_container_reload_authority.rs"]
mod hash_container_reload_authority;
#[path = "tests/a_shard_load_refuses_a_slab_another_shard_owns.rs"]
mod a_shard_load_refuses_a_slab_another_shard_owns;
#[path = "tests/every_key_reads_back_whichever_order_the_shards_load_in.rs"]
mod every_key_reads_back_whichever_order_the_shards_load_in;
#[path = "tests/decoded_index_packing.rs"]
mod decoded_index_packing;
#[path = "tests/two_level_resident_shape.rs"]
mod two_level_resident_shape;
#[path = "tests/adopting_the_ported_index_log_record.rs"]
mod adopting_the_ported_index_log_record;
#[path = "tests/reconcile_allocation.rs"]
mod reconcile_allocation;
#[path = "tests/an_encode_allocates_once.rs"]
mod an_encode_allocates_once;
#[path = "tests/hash_read_union_divergence.rs"]
mod hash_read_union_divergence;
// `packed_element_scan_cost` WAS DECLARED HERE AND THE FILE IS DELETED.
//
// It priced two arms in nanoseconds at occupancies from one element to four hundred: ARM A, the
// per-element level of the resident lookup -- `ObjectBlockRefs::position`, a binary search whose
// comparison dereferenced an `Option<Arc<str>>` into a separate allocation and compared the name
// -- against ARM B, `select_container_element`'s packed linear scan. Its own words: "Arm A is the
// cost that goes; arm B is the cost that stays."
//
// ARM A IS GONE, so the trade it measured is settled rather than open. `ObjectBlockRefs`,
// `ElementNameList` and `ElementNameBlocks` are deleted and an object maps straight to its
// `BlockRefs`; there is no per-element level left to price and no `position` to call.
//
// IT COULD NOT BE REPAIRED MECHANICALLY, AND ITS OWN DOC SAID NOT TO TRY. The fixture built the
// per-element level BY HAND -- `occupancy` distinct `Some(name)` entries under one object, a state
// the producer could not reach even before the collapse, since `insert_object_block_lookup` wrote
// `element_name: None` as a literal. And on keeping arm B alone it is explicit: "A measurement that
// priced B alone would be pricing the status quo." Arm B is the shipped selector and both read
// doors already call it unconditionally, so nothing it measured about the scan has changed.
//
// WHAT IT ESTABLISHED, KEPT ON THE RECORD because it is the reasoning the collapse rests on: the
// recorded 3.0-17.8x that read as a refutation was a ratio over a different denominator -- a scan
// of one of 1,024 fixed routing buckets, whose length grows with the corpus -- while the scan it
// was being compared against walks the elements of ONE OBJECT, whose length is a property of the
// data shape and not of the corpus. The two numbers answer different questions and the first never
// bounded the second.
//
// THE ELEMENT-NAME BRANCH'S LAST CHANGE TO IT WAS A WIDTH RESTATEMENT, AND THAT IS WHY THIS
// DELETION IS A MERGE DECISION AND NOT ONLY THIS BRANCH'S. `ea2b26bb7` restated one pin inside
// `resident_bytes_per_object` -- `size_of::<BlockIndex>()` from 56 to 40, with a note that the
// arithmetic MULTIPLIES it so a stale width scales the whole column. That pin's subject survives;
// the arithmetic it fed does not, because the column priced the chain `ObjectBlockRefs ->
// ElementNameList -> ElementNameBlocks -> BlockRefs` per object and three of those four are deleted.
// The 40 is not lost with the file: it is a `const _` beside `BlockIndex` in `engine_storage_state.rs` and is
// re-asserted in `block_entry_handles`, `blocks_per_bucket`, `per_item_byte_budget`,
// `block_entry_element_naming` and `the_entry_cannot_name_its_object_by_slot`.
#[path = "tests/set_listing_source.rs"]
mod set_listing_source;
#[path = "tests/projection_names_a_block.rs"]
mod projection_names_a_block;
#[path = "tests/authority_check_cost.rs"]
mod authority_check_cost;
#[path = "tests/sweep_keeps_the_collapse.rs"]
mod sweep_keeps_the_collapse;
#[path = "tests/ordinal_under_the_gate.rs"]
mod ordinal_under_the_gate;
#[path = "tests/gated_removal.rs"]
mod gated_removal;
#[path = "tests/replay_under_the_gate.rs"]
mod replay_under_the_gate;
#[path = "tests/removal_the_index_can_find.rs"]
mod removal_the_index_can_find;
#[path = "tests/gated_listing_folds_the_blocks.rs"]
mod gated_listing_folds_the_blocks;
#[path = "tests/the_slot_survives_a_reload.rs"]
mod the_slot_survives_a_reload;
#[path = "tests/the_handle_is_computed_at_the_bucket.rs"]
mod the_handle_is_computed_at_the_bucket;
#[path = "tests/gated_corpus_across_a_store_boundary.rs"]
mod gated_corpus_across_a_store_boundary;
#[path = "tests/write_after_fold.rs"]
mod write_after_fold;
#[path = "tests/collapse_for_list.rs"]
mod collapse_for_list;
#[path = "tests/zset_element_name_drops_the_score.rs"]
mod zset_element_name_drops_the_score;
#[path = "tests/entry_width_at_each_step.rs"]
mod entry_width_at_each_step;
#[path = "tests/an_assigned_durable_id_defeats_ground_one_only.rs"]
mod an_assigned_durable_id_defeats_ground_one_only;
#[path = "tests/where_the_characters_are_durable_per_kind.rs"]
mod where_the_characters_are_durable_per_kind;
#[path = "tests/what_an_assigned_id_costs_the_object_lookup.rs"]
mod what_an_assigned_id_costs_the_object_lookup;
#[path = "tests/what_the_core_index_puts_on_the_wire.rs"]
mod what_the_core_index_puts_on_the_wire;
#[path = "tests/the_write_path_leaves_the_bucket_ttl_alone.rs"]
mod the_write_path_leaves_the_bucket_ttl_alone;
#[path = "tests/marking_an_object_dirty_reaches_its_blocks.rs"]
mod marking_an_object_dirty_reaches_its_blocks;
#[path = "tests/one_key_one_allocation.rs"]
mod one_key_one_allocation;
#[path = "tests/a_block_reading_read_takes_the_shared_lock.rs"]
mod a_block_reading_read_takes_the_shared_lock;
#[path = "tests/string_keyed_holders.rs"]
mod string_keyed_holders;
#[path = "tests/one_record_per_object.rs"]
mod one_record_per_object;
#[path = "tests/the_expiry_pair_shares_one_allocation.rs"]
mod the_expiry_pair_shares_one_allocation;
#[path = "tests/one_key_two_kinds.rs"]
mod one_key_two_kinds;
#[path = "tests/context_node_map_arrival.rs"]
mod context_node_map_arrival;
#[path = "tests/context_node_arrival_with_no_base_index.rs"]
mod context_node_arrival_with_no_base_index;
#[path = "tests/where_the_control_state_values_can_live.rs"]
mod where_the_control_state_values_can_live;
#[path = "tests/the_consolidated_object_map.rs"]
mod the_consolidated_object_map;
#[path = "tests/no_signature_names_the_series.rs"]
mod no_signature_names_the_series;
#[path = "tests/a_field_that_stops_being_written.rs"]
mod a_field_that_stops_being_written;
#[path = "tests/one_map_for_both_distinct_shapes.rs"]
mod one_map_for_both_distinct_shapes;
#[path = "tests/the_write_back_door_and_the_block_ordinal.rs"]
mod the_write_back_door_and_the_block_ordinal;
#[path = "tests/what_a_series_representation_costs_per_key.rs"]
mod what_a_series_representation_costs_per_key;
#[path = "tests/the_event_series_on_the_owned_array.rs"]
mod the_event_series_on_the_owned_array;
#[path = "tests/the_object_keyed_field_count_is_checked.rs"]
mod the_object_keyed_field_count_is_checked;
#[path = "tests/the_side_table_codec_resolves_shape_from_spelling.rs"]
mod the_side_table_codec_resolves_shape_from_spelling;
#[path = "tests/the_record_machinery_is_not_wired.rs"]
mod the_record_machinery_is_not_wired;
#[path = "tests/the_payload_on_all_three_media.rs"]
mod the_payload_on_all_three_media;
#[path = "tests/how_many_keys_a_cached_frame_serves.rs"]
mod how_many_keys_a_cached_frame_serves;
#[path = "tests/what_the_frame_layer_saves_under_eviction.rs"]
mod what_the_frame_layer_saves_under_eviction;
#[path = "tests/the_live_and_stale_shares_are_a_partition.rs"]
mod the_live_and_stale_shares_are_a_partition;
#[path = "tests/the_published_stale_record_accounts_for_itself.rs"]
mod the_published_stale_record_accounts_for_itself;
#[path = "tests/what_the_durable_byte_encodings_cost.rs"]
mod what_the_durable_byte_encodings_cost;
#[path = "tests/a_point_read_fills_the_physical_tier.rs"]
mod a_point_read_fills_the_physical_tier;
#[path = "tests/the_payload_is_cached_under_one_key.rs"]
mod the_payload_is_cached_under_one_key;
#[path = "tests/what_the_two_cache_keys_are.rs"]
mod what_the_two_cache_keys_are;
#[path = "tests/what_a_cache_key_costs.rs"]
mod what_a_cache_key_costs;
#[path = "tests/what_a_synchronous_write_leaves_pending.rs"]
mod what_a_synchronous_write_leaves_pending;
#[path = "tests/the_block_bit_answers_the_dirty_bucket_question.rs"]
mod the_block_bit_answers_the_dirty_bucket_question;
#[path = "tests/the_best_candidate_is_at_least_the_average.rs"]
mod the_best_candidate_is_at_least_the_average;
#[path = "tests/the_comparison_counterparts_still_exist.rs"]
mod the_comparison_counterparts_still_exist;
#[path = "tests/the_reclaim_path_has_one_participant.rs"]
mod the_reclaim_path_has_one_participant;
#[path = "tests/a_space_ratio_whose_numerator_falls.rs"]
mod a_space_ratio_whose_numerator_falls;
#[path = "tests/every_published_ratio_is_rederivable.rs"]
mod every_published_ratio_is_rederivable;
#[path = "tests/the_index_log_under_rewrite.rs"]
mod the_index_log_under_rewrite;
#[path = "tests/what_the_collector_sees_after_a_rewrite.rs"]
mod what_the_collector_sees_after_a_rewrite;
#[path = "tests/the_amplification_set_under_rewrite.rs"]
mod the_amplification_set_under_rewrite;
#[path = "tests/the_write_window_closes_at_compaction.rs"]
mod the_write_window_closes_at_compaction;
#[path = "tests/what_a_live_user_bytes_denominator_would_cost.rs"]
mod what_a_live_user_bytes_denominator_would_cost;
#[path = "tests/the_published_set_against_its_envelope.rs"]
mod the_published_set_against_its_envelope;
#[path = "tests/the_user_byte_write_ratio.rs"]
mod the_user_byte_write_ratio;
#[path = "tests/whether_a_dead_slab_can_be_reclaimed.rs"]
mod whether_a_dead_slab_can_be_reclaimed;
#[path = "tests/the_overwrite_records_what_it_retired.rs"]
mod the_overwrite_records_what_it_retired;
#[path = "tests/the_live_total_follows_every_charge.rs"]
mod the_live_total_follows_every_charge;
#[path = "tests/the_payload_cache_per_user_byte.rs"]
mod the_payload_cache_per_user_byte;
#[path = "tests/the_repack_brings_no_table_into_being.rs"]
mod the_repack_brings_no_table_into_being;
#[path = "tests/what_an_absent_key_costs.rs"]
mod what_an_absent_key_costs;
#[path = "tests/the_two_eviction_arms_disagree_on_the_dirty_count.rs"]
mod the_two_eviction_arms_disagree_on_the_dirty_count;
#[path = "tests/what_one_visibility_publish_writes.rs"]
mod what_one_visibility_publish_writes;
#[path = "tests/a_checkpoint_publish_into_a_log_with_an_anchor_lands.rs"]
mod a_checkpoint_publish_into_a_log_with_an_anchor_lands;
#[path = "tests/a_deferred_publish_checkpoint_still_reloads_with_the_published_values.rs"]
mod a_deferred_publish_checkpoint_still_reloads_with_the_published_values;
#[path = "tests/what_one_shard_load_writes.rs"]
mod what_one_shard_load_writes;
#[path = "tests/whether_a_bucket_can_count_its_own_dirty_objects.rs"]
mod whether_a_bucket_can_count_its_own_dirty_objects;
#[path = "tests/what_the_mutation_counter_and_the_dirty_container_each_count.rs"]
mod what_the_mutation_counter_and_the_dirty_container_each_count;
#[path = "tests/which_record_the_dirty_bucket_consumers_read.rs"]
mod which_record_the_dirty_bucket_consumers_read;
#[path = "tests/whether_the_reclaim_checks_can_read_the_bucket_node.rs"]
mod whether_the_reclaim_checks_can_read_the_bucket_node;
#[path = "tests/the_index_log_retain_floor.rs"]
mod the_index_log_retain_floor;
#[path = "tests/where_an_object_keys_characters_are_written.rs"]
mod where_an_object_keys_characters_are_written;
#[path = "tests/what_the_slot_index_is_made_of.rs"]
mod what_the_slot_index_is_made_of;
#[path = "tests/the_key_a_block_is_filed_under_inverts_exactly.rs"]
mod the_key_a_block_is_filed_under_inverts_exactly;
#[path = "tests/what_each_maintenance_bound_costs_per_round.rs"]
mod what_each_maintenance_bound_costs_per_round;
#[path = "tests/what_one_hash_field_write_costs_durably.rs"]
mod what_one_hash_field_write_costs_durably;
#[path = "tests/what_a_feature_point_costs_durably_against_the_captured_oplog.rs"]
mod what_a_feature_point_costs_durably_against_the_captured_oplog;
#[path = "tests/a_reconstruct_prunes_the_refs_it_invalidates.rs"]
mod a_reconstruct_prunes_the_refs_it_invalidates;
#[path = "tests/a_windowed_aggregate_must_be_current_and_bounded.rs"]
mod a_windowed_aggregate_must_be_current_and_bounded;
#[path = "tests/a_trim_records_one_boundary.rs"]
mod a_trim_records_one_boundary;
#[path = "tests/one_series_two_commands_one_ceiling.rs"]
mod one_series_two_commands_one_ceiling;
#[path = "tests/the_two_other_feature_arms_hold_the_ceiling.rs"]
mod the_two_other_feature_arms_hold_the_ceiling;
#[path = "tests/what_a_cold_set_listing_reads.rs"]
mod what_a_cold_set_listing_reads;
#[path = "tests/does_the_durable_map_answer_what_the_fold_answers.rs"]
mod does_the_durable_map_answer_what_the_fold_answers;
#[path = "tests/component_is_retired.rs"]
mod component_is_retired;
#[path = "tests/bucket_dump_binary_shape.rs"]
mod bucket_dump_binary_shape;
#[path = "tests/what_an_element_name_writes_to_disk_and_the_wire.rs"]
mod what_an_element_name_writes_to_disk_and_the_wire;
#[path = "tests/routing_range_stamp_binary.rs"]
mod routing_range_stamp_binary;
#[path = "tests/the_config_log_is_framed_only.rs"]
mod the_config_log_is_framed_only;
#[path = "tests/the_served_index_encoder_has_no_json_fallback.rs"]
mod the_served_index_encoder_has_no_json_fallback;
#[path = "tests/the_control_state_block_is_protobuf_only.rs"]
mod the_control_state_block_is_protobuf_only;
#[path = "tests/the_sequence_row_is_protobuf_only.rs"]
mod the_sequence_row_is_protobuf_only;
#[path = "tests/a_block_ref_is_filed_only_through_the_owners_door.rs"]
mod a_block_ref_is_filed_only_through_the_owners_door;
#[path = "tests/a_plan_lists_the_shards_blocks_once.rs"]
mod a_plan_lists_the_shards_blocks_once;
#[path = "tests/a_feature_append_merges_cells_by_lane_reducer.rs"]
mod a_feature_append_merges_cells_by_lane_reducer;
#[path = "tests/a_validated_merge_plan_is_taken_by_execution.rs"]
mod a_validated_merge_plan_is_taken_by_execution;
#[path = "tests/a_retried_merge_append_answers_its_first_receipt.rs"]
mod a_retried_merge_append_answers_its_first_receipt;
#[path = "tests/a_logged_retry_token_is_installed_on_replay.rs"]
mod a_logged_retry_token_is_installed_on_replay;
#[path = "tests/a_sample_tails_are_forgotten_with_their_key.rs"]
mod a_sample_tails_are_forgotten_with_their_key;
#[path = "tests/a_reader_of_a_cell_sample_sees_its_fold.rs"]
mod a_reader_of_a_cell_sample_sees_its_fold;
#[path = "tests/a_merge_write_into_a_stored_sample_rides_as_a_tail.rs"]
mod a_merge_write_into_a_stored_sample_rides_as_a_tail;
#[path = "tests/a_tail_goes_with_the_sample_it_belongs_to.rs"]
mod a_tail_goes_with_the_sample_it_belongs_to;
#[path = "tests/a_tail_survives_a_crash_at_every_record_it_could_end_at.rs"]
mod a_tail_survives_a_crash_at_every_record_it_could_end_at;
#[path = "tests/a_random_command_order_matches_an_engine_that_writes_whole.rs"]
mod a_random_command_order_matches_an_engine_that_writes_whole;
#[path = "tests/a_tokened_append_is_recovered_with_its_token.rs"]
mod a_tokened_append_is_recovered_with_its_token;
#[path = "tests/a_newest_rows_window_reads_stored_rows.rs"]
mod a_newest_rows_window_reads_stored_rows;
#[path = "tests/a_read_can_say_which_samples_it_used.rs"]
mod a_read_can_say_which_samples_it_used;
#[path = "tests/a_window_reduce_ranked_read_is_a_command.rs"]
mod a_window_reduce_ranked_read_is_a_command;
#[path = "tests/a_window_reduce_rollup_is_a_command.rs"]
mod a_window_reduce_rollup_is_a_command;
#[path = "tests/a_window_reduce_removal_is_a_command.rs"]
mod a_window_reduce_removal_is_a_command;
#[path = "tests/a_shard_reopens_from_its_log_after_a_rollup_a_removal_or_a_delete.rs"]
mod a_shard_reopens_from_its_log_after_a_rollup_a_removal_or_a_delete;
#[path = "tests/a_shard_reopens_after_random_commands_and_restarts.rs"]
mod a_shard_reopens_after_random_commands_and_restarts;
#[path = "tests/a_tail_goes_where_its_shard_goes.rs"]
mod a_tail_goes_where_its_shard_goes;
#[path = "tests/a_tail_write_is_accepted_and_refused_as_a_whole_write_is.rs"]
mod a_tail_write_is_accepted_and_refused_as_a_whole_write_is;
#[path = "tests/a_whole_container_read_shares_its_work.rs"]
mod a_whole_container_read_shares_its_work;
#[path = "tests/a_worked_example_of_window_reduce.rs"]
mod a_worked_example_of_window_reduce;
#[path = "tests/a_reopen_after_capped_dumps_and_wal_reclaim_finds_every_acknowledged_key.rs"]
mod a_reopen_after_capped_dumps_and_wal_reclaim_finds_every_acknowledged_key;
#[path = "tests/the_wal_trims_past_a_value_once_fill.rs"]
mod the_wal_trims_past_a_value_once_fill;
#[path = "tests/a_reopen_after_a_lost_truncation_mark.rs"]
mod a_reopen_after_a_lost_truncation_mark;
#[path = "tests/every_write_path_marks_the_blocks_it_wrote_dirty.rs"]
mod every_write_path_marks_the_blocks_it_wrote_dirty;
#[path = "tests/a_move_after_capture_keeps_the_buckets_log_claim.rs"]
mod a_move_after_capture_keeps_the_buckets_log_claim;
#[path = "tests/the_index_collection_floor_comes_from_the_claims.rs"]
mod the_index_collection_floor_comes_from_the_claims;
#[path = "tests/the_index_collector_reads_the_frontier_the_dump_recorded.rs"]
mod the_index_collector_reads_the_frontier_the_dump_recorded;
#[path = "tests/the_log_floor_moves_off_the_start_in_every_write_family.rs"]
mod the_log_floor_moves_off_the_start_in_every_write_family;
#[path = "tests/a_collection_round_lists_no_dump_manifests.rs"]
mod a_collection_round_lists_no_dump_manifests;
#[path = "tests/a_dump_records_its_frontier_in_the_index_log.rs"]
mod a_dump_records_its_frontier_in_the_index_log;

#[path = "tests/a_container_point_read_searches_without_building_its_key.rs"]
mod a_container_point_read_searches_without_building_its_key;
#[path = "tests/the_undumped_byte_figure_survives_one_claimless_bucket.rs"]
mod the_undumped_byte_figure_survives_one_claimless_bucket;
#[path = "tests/a_window_reduce_read_over_several_keys.rs"]
mod a_window_reduce_read_over_several_keys;
#[cfg(feature = "alloc-probe")]
#[path = "tests/the_window_reduce_allocations_are_counted_per_operation.rs"]
mod the_window_reduce_allocations_are_counted_per_operation;
#[path = "tests/the_window_reduce_bytes_are_counted_per_operation.rs"]
mod the_window_reduce_bytes_are_counted_per_operation;
#[path = "tests/a_ranked_cell_read_takes_the_shared_shard_lock.rs"]
mod a_ranked_cell_read_takes_the_shared_shard_lock;
#[path = "tests/a_window_reduce_removal_does_not_allocate_a_value_per_cell.rs"]
mod a_window_reduce_removal_does_not_allocate_a_value_per_cell;
#[path = "tests/a_batch_and_a_fan_in_read_take_the_shared_shard_lock.rs"]
mod a_batch_and_a_fan_in_read_take_the_shared_shard_lock;
#[path = "tests/a_window_reduce_rollup_folds_one_bucket_a_call.rs"]
mod a_window_reduce_rollup_folds_one_bucket_a_call;
#[path = "tests/a_string_increment_and_append_are_one_step.rs"]
mod a_string_increment_and_append_are_one_step;
#[path = "tests/a_set_length_and_membership_read_the_member_map.rs"]
mod a_set_length_and_membership_read_the_member_map;
#[path = "tests/an_expiry_sweep_that_fails_is_counted.rs"]
mod an_expiry_sweep_that_fails_is_counted;
#[path = "tests/a_real_slab_block_lost_after_the_ack_is_read_from_its_log_record.rs"]
mod a_real_slab_block_lost_after_the_ack_is_read_from_its_log_record;
#[path = "tests/the_dirty_only_reclaim_plan_equals_the_whole_plan.rs"]
mod the_dirty_only_reclaim_plan_equals_the_whole_plan;
#[path = "tests/a_released_hash_bucket_reloads_exactly.rs"]
mod a_released_hash_bucket_reloads_exactly;
#[path = "tests/a_released_set_or_zset_bucket_reloads_exactly.rs"]
mod a_released_set_or_zset_bucket_reloads_exactly;
#[path = "tests/the_reclaim_plan_listing_holds_the_shard_for_a_bounded_slice.rs"]
mod the_reclaim_plan_listing_holds_the_shard_for_a_bounded_slice;
#[path = "tests/the_reclaim_plan_listing_in_reads_matches_one_read.rs"]
mod the_reclaim_plan_listing_in_reads_matches_one_read;
#[path = "tests/the_shard_gauges_equal_the_shard_without_its_guard.rs"]
mod the_shard_gauges_equal_the_shard_without_its_guard;
#[path = "tests/the_figure_after_a_dump_is_the_bytes_appended_since_it.rs"]
mod the_figure_after_a_dump_is_the_bytes_appended_since_it;
#[path = "tests/a_hash_field_presence_is_read_from_its_row.rs"]
mod a_hash_field_presence_is_read_from_its_row;
#[path = "tests/sync_value_once.rs"]
mod sync_value_once;
#[path = "tests/a_write_into_a_live_series_borrows_its_key.rs"]
mod a_write_into_a_live_series_borrows_its_key;
#[path = "tests/a_distinct_count_compares_its_members_where_they_are.rs"]
mod a_distinct_count_compares_its_members_where_they_are;
#[path = "tests/a_counter_window_read_reduces_where_it_sits.rs"]
mod a_counter_window_read_reduces_where_it_sits;
#[path = "tests/a_set_door_asks_one_member_not_the_set.rs"]
mod a_set_door_asks_one_member_not_the_set;
#[path = "tests/a_set_pop_and_random_member_read_the_first_members.rs"]
mod a_set_pop_and_random_member_read_the_first_members;
#[path = "tests/a_container_add_does_not_pay_for_the_elements_it_already_has.rs"]
mod a_container_add_does_not_pay_for_the_elements_it_already_has;
#[path = "tests/a_series_at_its_cap_trims_without_a_victim_list.rs"]
mod a_series_at_its_cap_trims_without_a_victim_list;
#[path = "tests/a_string_set_does_not_copy_the_value_it_replaces.rs"]
mod a_string_set_does_not_copy_the_value_it_replaces;
#[path = "tests/the_block_cache_holds_only_blocks_reads_fetched.rs"]
mod the_block_cache_holds_only_blocks_reads_fetched;
#[path = "tests/only_reads_fill_the_block_cache.rs"]
mod only_reads_fill_the_block_cache;
#[path = "tests/block_cache_hit_rate.rs"]
mod block_cache_hit_rate;
#[path = "tests/a_feature_range_read_decodes_each_point_where_it_sits.rs"]
mod a_feature_range_read_decodes_each_point_where_it_sits;
#[path = "tests/an_outcome_kind_holds_a_known_kind_without_allocating.rs"]
mod an_outcome_kind_holds_a_known_kind_without_allocating;
#[path = "tests/a_delta_manifest_is_never_read_as_a_whole_image.rs"]
mod a_delta_manifest_is_never_read_as_a_whole_image;
#[path = "tests/a_feature_series_at_its_cap_files_only_what_changed.rs"]
mod a_feature_series_at_its_cap_files_only_what_changed;
#[path = "tests/a_dump_manifest_lists_the_shard_once.rs"]
mod a_dump_manifest_lists_the_shard_once;
#[path = "tests/a_string_length_and_range_do_not_copy_the_value.rs"]
mod a_string_length_and_range_do_not_copy_the_value;
#[path = "tests/a_latency_and_throughput_harness.rs"]
mod a_latency_and_throughput_harness;
#[cfg(feature = "alloc-probe")]
#[path = "tests/a_window_reduce_scale_measurement.rs"]
mod a_window_reduce_scale_measurement;
// GATED, AND SO IS EVERY FILE THAT IMPORTS IT. `scale_measurement_support` hands out `timed_ops`
// and `Probe`, which read the counting allocator, so it carries the feature that installs it. A
// file doing `use super::scale_measurement_support::..` therefore CANNOT compile without that
// feature unless its own `#[path]` declaration here carries the same attribute.
//
// That is a constraint on files which do not exist yet, and nothing announces it to whoever writes
// the next measurement harness. `a_feature_and_temporal_aggregate_scale_measurement` was added
// while this gate was in review: correct in itself, correct here in itself, and the combination
// left `main` unable to build without the feature.
#[cfg(feature = "alloc-probe")]
#[path = "tests/scale_measurement_support.rs"]
mod scale_measurement_support;
#[cfg(feature = "alloc-probe")]
#[path = "tests/a_container_scale_measurement.rs"]
mod a_container_scale_measurement;
#[cfg(feature = "alloc-probe")]
#[path = "tests/a_control_state_scale_measurement.rs"]
mod a_control_state_scale_measurement;
#[cfg(feature = "alloc-probe")]
#[path = "tests/a_feature_and_temporal_aggregate_scale_measurement.rs"]
mod a_feature_and_temporal_aggregate_scale_measurement;
#[path = "tests/a_hash_and_string_point_read_takes_the_shared_lock.rs"]
mod a_hash_and_string_point_read_takes_the_shared_lock;
#[path = "tests/a_feature_range_read_takes_the_shared_lock.rs"]
mod a_feature_range_read_takes_the_shared_lock;
#[path = "tests/a_restating_write_names_one_bucket_not_the_shard.rs"]
mod a_restating_write_names_one_bucket_not_the_shard;
#[path = "tests/a_resident_map_read_takes_the_shared_lock.rs"]
mod a_resident_map_read_takes_the_shared_lock;
#[path = "tests/the_key_state_blob_is_protobuf.rs"]
mod the_key_state_blob_is_protobuf;
#[path = "tests/a_rewritten_context_node_replaces_its_block.rs"]
mod a_rewritten_context_node_replaces_its_block;
#[path = "tests/a_list_position_and_removal_answer_what_a_walk_answered.rs"]
mod a_list_position_and_removal_answer_what_a_walk_answered;
#[path = "tests/a_sequence_read_takes_the_shared_lock.rs"]
mod a_sequence_read_takes_the_shared_lock;
#[path = "tests/a_sorted_set_range_and_pop_select_the_first_members.rs"]
mod a_sorted_set_range_and_pop_select_the_first_members;
#[path = "tests/an_apply_lists_the_shard_once_for_its_report.rs"]
mod an_apply_lists_the_shard_once_for_its_report;
#[path = "tests/a_feature_series_drops_points_past_its_age_cut.rs"]
mod a_feature_series_drops_points_past_its_age_cut;
#[path = "tests/a_model_read_takes_the_shared_lock.rs"]
mod a_model_read_takes_the_shared_lock;
#[path = "tests/the_tally_names_the_walks_slabs_in_every_model.rs"]
mod the_tally_names_the_walks_slabs_in_every_model;
#[path = "tests/a_tally_dead_slab_is_confirmed_in_bucket_slices.rs"]
mod a_tally_dead_slab_is_confirmed_in_bucket_slices;
#[path = "tests/the_kept_slab_table_equals_the_walk.rs"]
mod the_kept_slab_table_equals_the_walk;
#[path = "tests/a_slab_is_destroyed_by_the_kept_live_count.rs"]
mod a_slab_is_destroyed_by_the_kept_live_count;
#[path = "tests/a_confirmation_pass_resumes_across_rounds.rs"]
mod a_confirmation_pass_resumes_across_rounds;
#[path = "tests/a_destroyed_slab_is_never_named_by_a_durable_image.rs"]
mod a_destroyed_slab_is_never_named_by_a_durable_image;
#[path = "tests/every_maintenance_step_queues_behind_a_command.rs"]
mod every_maintenance_step_queues_behind_a_command;
#[path = "tests/a_scalar_reporter_visits_at_most_its_cap_at_every_scale.rs"]
mod a_scalar_reporter_visits_at_most_its_cap_at_every_scale;
#[path = "tests/shard_lock_holds_are_attributed_by_call_site.rs"]
mod shard_lock_holds_are_attributed_by_call_site;
#[path = "tests/a_removal_retires_its_vacated_block_by_naming_it.rs"]
mod a_removal_retires_its_vacated_block_by_naming_it;

#[path = "tests/a_block_key_spells_its_numbers_without_the_formatter.rs"]
mod a_block_key_spells_its_numbers_without_the_formatter;
#[path = "tests/a_list_write_records_its_block_once.rs"]
mod a_list_write_records_its_block_once;
#[path = "tests/a_feature_aggregate_takes_a_typed_reducer.rs"]
mod a_feature_aggregate_takes_a_typed_reducer;
#[path = "tests/the_distinct_bound_is_the_keys_not_one_buckets.rs"]
mod the_distinct_bound_is_the_keys_not_one_buckets;
#[path = "tests/the_object_table_is_an_ordered_tree.rs"]
mod the_object_table_is_an_ordered_tree;
#[path = "tests/the_maintenance_mirror_is_read_without_a_lock.rs"]
mod the_maintenance_mirror_is_read_without_a_lock;
#[path = "tests/a_dump_chain_resolves_exactly_its_links.rs"]
mod a_dump_chain_resolves_exactly_its_links;
#[path = "tests/a_command_on_an_unlimited_engine_takes_no_quota_lock.rs"]
mod a_command_on_an_unlimited_engine_takes_no_quota_lock;
#[path = "tests/a_command_reads_its_config_without_a_lock.rs"]
mod a_command_reads_its_config_without_a_lock;
#[path = "tests/a_value_moved_after_its_dump_survives_a_log_reclaim_and_a_crash.rs"]
mod a_value_moved_after_its_dump_survives_a_log_reclaim_and_a_crash;
#[path = "tests/compaction_leaves_the_cache_to_reads.rs"]
mod compaction_leaves_the_cache_to_reads;
#[path = "tests/a_capped_maintenance_hold_does_not_grow_with_the_store.rs"]
mod a_capped_maintenance_hold_does_not_grow_with_the_store;
#[path = "tests/a_dump_moves_every_kind_of_log_resident_block.rs"]
mod a_dump_moves_every_kind_of_log_resident_block;
#[path = "tests/a_hash_write_keeps_its_value_in_the_log.rs"]
mod a_hash_write_keeps_its_value_in_the_log;
#[path = "tests/a_dump_leaves_strings_in_the_log.rs"]
mod a_dump_leaves_strings_in_the_log;
#[path = "tests/the_registered_bytes_follow_every_registration.rs"]
mod the_registered_bytes_follow_every_registration;
#[path = "tests/a_set_with_a_live_member_always_lists_it.rs"]
mod a_set_with_a_live_member_always_lists_it;
#[path = "tests/a_compaction_pass_pins_the_bound_slabs_without_listing_the_root.rs"]
mod a_compaction_pass_pins_the_bound_slabs_without_listing_the_root;
#[path = "tests/a_dump_selection_lists_no_shard.rs"]
mod a_dump_selection_lists_no_shard;
#[path = "tests/a_round_plan_does_not_list_the_shard_to_report_it.rs"]
mod a_round_plan_does_not_list_the_shard_to_report_it;
#[path = "tests/a_relocation_dump_refreshes_a_slice_per_round.rs"]
mod a_relocation_dump_refreshes_a_slice_per_round;

#[path = "tests/what_a_point_read_costs_without_a_kept_answer.rs"]
mod what_a_point_read_costs_without_a_kept_answer;
#[path = "tests/an_unknown_retention_floor_trims_nothing.rs"]
mod an_unknown_retention_floor_trims_nothing;
#[path = "tests/a_dump_writes_its_records_without_a_frontier.rs"]
mod a_dump_writes_its_records_without_a_frontier;
#[path = "tests/a_clean_bucket_is_re_recorded_by_compare_and_append.rs"]
mod a_clean_bucket_is_re_recorded_by_compare_and_append;
#[path = "tests/a_write_already_in_a_dump_record_is_not_replayed_twice.rs"]
mod a_write_already_in_a_dump_record_is_not_replayed_twice;
#[path = "tests/the_index_log_reader_refuses_a_sequence_jump.rs"]
mod the_index_log_reader_refuses_a_sequence_jump;
#[path = "tests/an_index_round_re_records_the_buckets_that_pin_the_log.rs"]
mod an_index_round_re_records_the_buckets_that_pin_the_log;
#[path = "tests/a_base_install_refuses_a_shard_that_has_an_index_log.rs"]
mod a_base_install_refuses_a_shard_that_has_an_index_log;
#[path = "tests/a_context_node_restored_by_replay_survives_a_dump_and_a_trim.rs"]
mod a_context_node_restored_by_replay_survives_a_dump_and_a_trim;
#[path = "tests/a_string_relocated_by_compaction_is_served_at_its_new_address.rs"]
mod a_string_relocated_by_compaction_is_served_at_its_new_address;
#[path = "tests/the_index_log_collector_keeps_a_relocation_record.rs"]
mod the_index_log_collector_keeps_a_relocation_record;
#[path = "tests/a_container_move_claims_the_records_it_moved_from.rs"]
mod a_container_move_claims_the_records_it_moved_from;
#[path = "tests/a_moved_value_claims_its_source_record.rs"]
mod a_moved_value_claims_its_source_record;
#[path = "tests/every_key_reads_back_wherever_a_slab_comes_from.rs"]
mod every_key_reads_back_wherever_a_slab_comes_from;
#[path = "tests/the_index_log_is_protobuf_only.rs"]
mod the_index_log_is_protobuf_only;
#[path = "tests/every_model_survives_a_dump_a_log_trim_and_a_reopen.rs"]
mod every_model_survives_a_dump_a_log_trim_and_a_reopen;
#[path = "tests/a_context_vector_is_held_to_the_query_vector_bound.rs"]
mod a_context_vector_is_held_to_the_query_vector_bound;
#[path = "tests/the_latest_summary_is_served_past_a_hundred_versions.rs"]
mod the_latest_summary_is_served_past_a_hundred_versions;
#[path = "tests/a_batch_of_ids_is_bounded_and_a_zero_limit_is_the_default.rs"]
mod a_batch_of_ids_is_bounded_and_a_zero_limit_is_the_default;
#[path = "tests/an_entity_value_is_served_to_sixteen_kib_and_refused_past_it.rs"]
mod an_entity_value_is_served_to_sixteen_kib_and_refused_past_it;
#[path = "tests/the_newest_children_are_read_without_decoding_the_rest.rs"]
mod the_newest_children_are_read_without_decoding_the_rest;
#[path = "tests/the_manager_names_a_bucket_by_its_start_and_reads_the_distinct_store.rs"]
mod the_manager_names_a_bucket_by_its_start_and_reads_the_distinct_store;
#[path = "tests/a_bucketed_index_ref_is_isolated_from_the_untagged_series.rs"]
mod a_bucketed_index_ref_is_isolated_from_the_untagged_series;
#[path = "tests/a_temporal_aggregate_bucket_folds_under_its_own_op.rs"]
mod a_temporal_aggregate_bucket_folds_under_its_own_op;
#[path = "tests/a_cardinality_read_is_a_protobuf_message_and_comes_back_field_for_field.rs"] mod a_cardinality_read_is_a_protobuf_message_and_comes_back_field_for_field;
#[path = "tests/a_read_command_is_a_protobuf_message_and_comes_back_field_for_field.rs"] mod a_read_command_is_a_protobuf_message_and_comes_back_field_for_field;
#[path = "tests/the_manager_del_op_removes_named_entries_durably.rs"] mod the_manager_del_op_removes_named_entries_durably;
#[path = "tests/a_control_state_extremum_write_keeps_the_min_or_max_durably.rs"] mod a_control_state_extremum_write_keeps_the_min_or_max_durably;
#[path = "tests/a_control_state_change_count_keeps_its_last_value_durably.rs"] mod a_control_state_change_count_keeps_its_last_value_durably;
#[path = "tests/a_repeated_uuid_on_a_plain_control_state_write_counts_once.rs"] mod a_repeated_uuid_on_a_plain_control_state_write_counts_once;
#[path = "tests/a_distinct_member_list_and_pin_are_durable.rs"] mod a_distinct_member_list_and_pin_are_durable;
#[path = "tests/a_manager_counter_question_sees_a_plain_increments_series.rs"] mod a_manager_counter_question_sees_a_plain_increments_series;
#[path = "tests/a_context_compress_events_scan_is_bounded_not_the_whole_window.rs"] mod a_context_compress_events_scan_is_bounded_not_the_whole_window;
#[path = "tests/a_too_many_entity_hashes_or_predicates_is_refused.rs"] mod a_too_many_entity_hashes_or_predicates_is_refused;

#[path = "tests/temporal_aggregate_cpp_parity.rs"]
mod temporal_aggregate_cpp_parity;
