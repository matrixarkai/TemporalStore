// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use tempfile::tempdir;

#[path = "tests/data_node_test_support.rs"]
mod helpers;
#[allow(unused_imports)]
use helpers::*;
#[path = "tests/worker_lifecycle_and_streaming.rs"]
mod part1;
#[path = "tests/admission_and_unload_ordering.rs"]
mod part2;
#[path = "tests/maintenance_and_lifecycle_recovery.rs"]
mod part3;
#[path = "tests/exported_storage_terms.rs"]
mod exported_storage_terms;
#[path = "tests/evict_live.rs"]
mod evict_live;
#[path = "tests/loop_report.rs"]
mod loop_report;
#[path = "tests/prepare_refreshes_the_index_meta_once_a_second.rs"]
mod prepare_refreshes_the_index_meta_once_a_second;
#[path = "tests/each_loaded_shard_ticks_on_its_own_loop.rs"]
mod each_loaded_shard_ticks_on_its_own_loop;
#[path = "tests/a_slot_round_counts_no_skip_for_another_slots_stage.rs"]
mod a_slot_round_counts_no_skip_for_another_slots_stage;
#[path = "tests/the_log_gate_answers_from_counters_after_a_reopen.rs"]
mod the_log_gate_answers_from_counters_after_a_reopen;
#[path = "tests/one_maintenance_actor_per_shard.rs"]
mod one_maintenance_actor_per_shard;
#[path = "tests/evict_dump_drop.rs"]
mod evict_dump_drop;
#[path = "tests/the_wal_reclaim_stage_waits_for_the_byte_gate.rs"]
mod the_wal_reclaim_stage_waits_for_the_byte_gate;
#[path = "tests/a_clean_shards_idle_ticks_walk_and_grow_the_same_each_time.rs"]
mod a_clean_shards_idle_ticks_walk_and_grow_the_same_each_time;
#[path = "tests/a_restart_after_loop_rounds_finds_every_value.rs"]
mod a_restart_after_loop_rounds_finds_every_value;
#[path = "tests/a_reopen_after_rounds_with_deadlines_serves_every_key_and_list_element.rs"]
mod a_reopen_after_rounds_with_deadlines_serves_every_key_and_list_element;
#[path = "tests/the_loop_reports_its_backlog_and_its_dumps.rs"]
mod the_loop_reports_its_backlog_and_its_dumps;
#[path = "tests/a_sync_value_once_survives_the_loop.rs"]
mod a_sync_value_once_survives_the_loop;
#[path = "tests/the_oldest_log_segment_goes_once_a_dump_covers_it.rs"]
mod the_oldest_log_segment_goes_once_a_dump_covers_it;
#[path = "tests/the_oldest_wal_piece_moves_its_live_values_into_slabs.rs"]
mod the_oldest_wal_piece_moves_its_live_values_into_slabs;
#[path = "tests/an_idle_collection_round_does_not_walk_the_shard.rs"]
mod an_idle_collection_round_does_not_walk_the_shard;
#[path = "tests/the_purge_commits_the_index_before_it_destroys.rs"]
mod the_purge_commits_the_index_before_it_destroys;
#[path = "tests/a_purge_destroys_only_its_own_shards_quarantined_slabs.rs"]
mod a_purge_destroys_only_its_own_shards_quarantined_slabs;
#[path = "tests/slab_collection_empties_one_slab_at_a_time.rs"]
mod slab_collection_empties_one_slab_at_a_time;
#[path = "tests/page_gc_resumes_behind_its_window.rs"]
mod page_gc_resumes_behind_its_window;
#[path = "tests/reclaim_page_reports_its_time_per_phase.rs"]
mod reclaim_page_reports_its_time_per_phase;

#[path = "tests/the_shared_wal_sink_is_read_without_a_lock.rs"]
mod the_shared_wal_sink_is_read_without_a_lock;
#[path = "tests/the_shard_leadership_source_is_read_without_a_lock.rs"]
mod the_shard_leadership_source_is_read_without_a_lock;
#[path = "tests/a_write_checks_the_shard_lifecycle_without_a_lock.rs"]
mod a_write_checks_the_shard_lifecycle_without_a_lock;
#[path = "tests/the_evict_stage_runs_the_cache_budget.rs"]
mod the_evict_stage_runs_the_cache_budget;
#[path = "tests/no_writer_leaves_a_dirty_bucket_without_a_log_claim.rs"]
mod no_writer_leaves_a_dirty_bucket_without_a_log_claim;
#[path = "tests/a_restart_after_releasing_dirty_containers_finds_every_element.rs"]
mod a_restart_after_releasing_dirty_containers_finds_every_element;
#[path = "tests/the_log_stage_dumps_at_most_the_cap_each_round.rs"]
mod the_log_stage_dumps_at_most_the_cap_each_round;

#[test]
fn checkpoint_position_skips_busy_stripes_and_stale_generations() {
    let runtime = DataNodeRuntime::new_without_workers_for_test(TemporalEngine::default(), 4);
    let sample = |id, version| runtime.try_shared_position(id, version, || Some(42u64));
    assert_eq!(sample(1, 7), None);
    for shard_id in [1, 2] {
        let request = LoadShardRequest {
            shard_id, load_version: 7, local_node_id: None, shard_uri: String::new(),
            start_routing_bucket: 0, end_routing_bucket: u32::MAX, readonly: false, table_name: String::new(),
        };
        assert!(runtime.load_shard_with(request).status.ok);
    }
    assert_eq!(sample(1, 6), None);
    assert_eq!(sample(1, 7), Some(42));
    let reject = || {
        assert_eq!(runtime.try_shared_position::<u64>(1, 7, || panic!("busy sample")), None);
        assert_eq!(sample(2, 7), Some(42));
    };
    let generation = runtime.inner.shard_generation_lock(1).write().unwrap();
    reject();
    drop(generation);
    let publication = runtime.inner.shared_wal_order[1].lock().unwrap();
    reject();
    drop(publication);
    assert_eq!(sample(1, 7), Some(42));
}
