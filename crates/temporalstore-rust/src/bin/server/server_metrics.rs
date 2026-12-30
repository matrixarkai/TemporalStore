// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

// Prometheus metrics appenders (runtime/storage-manager/ingestion), split from
// server.rs (textual include!, shared flat scope + use-imports; no mod wrapper).

/// Escape a string for use as a Prometheus label value.
///
/// The reason is free text assembled from paths and endpoint URLs, so it can contain a backslash or
/// a quote. An unescaped one produces a line Prometheus rejects, which would take the whole scrape
/// down rather than just this series -- a worse outcome than not publishing it at all.
fn escape_label_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            _ => out.push(ch),
        }
    }
    out
}

fn append_storage_backend_metric(
    out: &mut String,
    backend: &temporalstore_rust::StorageBackend,
    reason: &str,
) {
    use temporalstore_rust::StorageBackend;
    let (kind, replication) = match backend {
        StorageBackend::MatrixObject { .. } => ("matrixobject", "shared_store"),
        StorageBackend::SharedPath { .. } => ("shared_path", "shared_store"),
        StorageBackend::RaftReplication => ("raft", "raft"),
    };
    out.push_str(
        "# HELP temporalstore_storage_backend Selected distributed storage backend (1 = active).\n",
    );
    out.push_str("# TYPE temporalstore_storage_backend gauge\n");
    out.push_str(&format!(
        "temporalstore_storage_backend{{backend=\"{kind}\",replication=\"{replication}\"}} 1\n"
    ));
    // Why, not just which. The outcome above cannot distinguish a backend that was asked for from
    // one that was fallen back to, and those are the cases an operator is actually chasing.
    out.push_str(
        "# HELP temporalstore_storage_backend_info Why this node selected its storage backend.\n",
    );
    out.push_str("# TYPE temporalstore_storage_backend_info gauge\n");
    out.push_str(&format!(
        "temporalstore_storage_backend_info{{backend=\"{kind}\",reason=\"{reason}\"}} 1\n",
        kind = kind,
        reason = escape_label_value(reason)
    ));
    // What served roots have sent to the store. All zero while no root is served.
    let counters = temporalstore_rust::served_storage_counters();
    for (name, help, value) in [
        ("temporalstore_served_storage_append_requests_total", "Appends sent to a served root's store.", counters.append_requests),
        ("temporalstore_served_storage_append_bytes_total", "Bytes those appends carried.", counters.append_bytes),
        ("temporalstore_served_storage_sync_writes_total", "Syncs of a batched root that wrote held appends; appends per sync is append_requests over this.", counters.sync_writes),
        ("temporalstore_served_storage_directory_swaps_total", "Conditional replacements of a served root's directory record.", counters.directory_swaps),
        ("temporalstore_served_storage_object_creates_total", "New objects put, one per extent opened.", counters.object_creates),
        ("temporalstore_served_storage_seal_appends_total", "Seals appended to open extents when a root was loaded.", counters.seal_appends),
    ] {
        out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} counter\n{name} {value}\n"));
    }
    let root_requests = "temporalstore_served_storage_root_requests_total";
    out.push_str(&format!(
        "# HELP {root_requests} Completed shared-store requests by root and operation.\n# TYPE {root_requests} counter\n"
    ));
    for (role, path, counters) in temporalstore_rust::served_roots::active_root_counters() {
        let path = escape_label_value(&path);
        for (operation, value) in [
            ("append", counters.append_requests),
            ("directory_swap", counters.directory_swaps),
            ("object_create", counters.object_creates),
            ("seal_append", counters.seal_appends),
        ] {
            out.push_str(&format!(
                "{root_requests}{{role=\"{role}\",path=\"{path}\",operation=\"{operation}\"}} {value}\n"
            ));
        }
    }
    // The roots this node serves from the shared store: none on a node that keeps its own disk.
    out.push_str("# HELP temporalstore_served_storage_root A root this node serves from the shared store (1 = served).\n");
    out.push_str("# TYPE temporalstore_served_storage_root gauge\n");
    for (role, path) in temporalstore_rust::served_roots::active_roots() {
        out.push_str(&format!(
            "temporalstore_served_storage_root{{role=\"{role}\",path=\"{}\"}} 1\n",
            escape_label_value(&path)
        ));
    }
}

fn append_runtime_metrics(out: &mut String, runtime: &DataNodeRuntime) {
    let stats = runtime.stats();
    out.push_str("# HELP temporalstore_slow_requests_total Foreground requests that took at least the slow-request threshold.\n");
    out.push_str("# TYPE temporalstore_slow_requests_total counter\n");
    out.push_str(&format!(
        "temporalstore_slow_requests_total {}\n",
        temporalstore_rust::data_node::slow_requests_total()
    ));
    out.push_str("# HELP temporalstore_slow_request_threshold_microseconds The latency at or above which a request counts as slow.\n");
    out.push_str("# TYPE temporalstore_slow_request_threshold_microseconds gauge\n");
    out.push_str(&format!(
        "temporalstore_slow_request_threshold_microseconds {}\n",
        temporalstore_rust::data_node::slow_request_threshold_us_in_force()
    ));
    out.push_str("# HELP temporalstore_data_node_runtime_jobs_total Data node runtime job counters by kind.\n");
    out.push_str("# TYPE temporalstore_data_node_runtime_jobs_total counter\n");
    for (kind, value) in [
        ("submitted", stats.submitted_total),
        ("completed", stats.completed_total),
        ("rejected", stats.rejected_total),
        ("rejected_background", stats.rejected_background_total),
        ("timed_out", stats.timed_out_total),
        ("dump", stats.dump_runs),
        ("dump_failed", stats.storage_dump_failures),
        ("expiry_sweep_failed", stats.expiry_sweep_failures),
        ("compaction", stats.compaction_runs),
        ("gc", stats.gc_runs),
        ("storage_manager", stats.storage_manager_runs),
    ] {
        out.push_str("temporalstore_data_node_runtime_jobs_total{kind=\"");
        out.push_str(kind);
        out.push_str("\"} ");
        out.push_str(&value.to_string());
        out.push('\n');
    }
    out.push_str("# HELP temporalstore_storage_manager_stage_seconds_total Time spent in each storage manager stage, summed over rounds.
");
    out.push_str("# TYPE temporalstore_storage_manager_stage_seconds_total counter
");
    out.push_str("# HELP temporalstore_storage_manager_stage_rounds_total Rounds that ran each storage manager stage.
");
    out.push_str("# TYPE temporalstore_storage_manager_stage_rounds_total counter
");
    out.push_str("# HELP temporalstore_storage_manager_stage_max_seconds Longest single run of each storage manager stage.
");
    out.push_str("# TYPE temporalstore_storage_manager_stage_max_seconds gauge
");
    for (stage, timing) in &stats.storage_manager_stage_timing {
        out.push_str(&format!(
            "temporalstore_storage_manager_stage_seconds_total{{stage=\"{stage}\"}} {}
",
            timing.total_us as f64 / 1e6
        ));
        out.push_str(&format!(
            "temporalstore_storage_manager_stage_rounds_total{{stage=\"{stage}\"}} {}
",
            timing.rounds_executed
        ));
        out.push_str(&format!(
            "temporalstore_storage_manager_stage_max_seconds{{stage=\"{stage}\"}} {}
",
            timing.max_us as f64 / 1e6
        ));
    }
    out.push_str("# HELP temporalstore_storage_manager_round_seconds_total Wall time of storage manager rounds, summed; one round per tick on the tick loop.\n");
    out.push_str("# TYPE temporalstore_storage_manager_round_seconds_total counter\n");
    out.push_str(&format!(
        "temporalstore_storage_manager_round_seconds_total {}\n",
        stats.storage_manager_round_us_total as f64 / 1e6
    ));
    out.push_str("# HELP temporalstore_storage_manager_rounds_total Storage manager rounds run, an idle tick included.\n");
    out.push_str("# TYPE temporalstore_storage_manager_rounds_total counter\n");
    out.push_str(&format!(
        "temporalstore_storage_manager_rounds_total {}\n",
        stats.storage_manager_round_runs
    ));
    out.push_str("# HELP temporalstore_storage_manager_round_max_seconds Longest single storage manager round.\n");
    out.push_str("# TYPE temporalstore_storage_manager_round_max_seconds gauge\n");
    out.push_str(&format!(
        "temporalstore_storage_manager_round_max_seconds {}\n",
        stats.storage_manager_round_us_max as f64 / 1e6
    ));
    out.push_str("# HELP temporalstore_storage_manager_stage_skips_total Stages a round declined to run, by the reason it gave.
");
    out.push_str("# TYPE temporalstore_storage_manager_stage_skips_total counter
");
    for (reason, count) in &stats.storage_manager_stage_skip_reasons {
        out.push_str(&format!(
            "temporalstore_storage_manager_stage_skips_total{{reason=\"{reason}\"}} {count}
"
        ));
    }
    out.push_str("# HELP temporalstore_block_gc_slab_confirm_passes_total Sliced confirmations of the slabs the live tally calls dead.
");
    out.push_str("# TYPE temporalstore_block_gc_slab_confirm_passes_total counter
");
    out.push_str(&format!(
        "temporalstore_block_gc_slab_confirm_passes_total {}
",
        temporalstore_rust::engine::slab_confirm_passes()
    ));
    out.push_str("# HELP temporalstore_block_gc_slab_confirm_disagreements_total Slabs the live tally called dead that a bucket still referenced; each kept its round from naming any slab dead.
");
    out.push_str("# TYPE temporalstore_block_gc_slab_confirm_disagreements_total counter
");
    out.push_str(&format!(
        "temporalstore_block_gc_slab_confirm_disagreements_total {}
",
        temporalstore_rust::engine::slab_confirm_disagreements()
    ));
    // Cumulative counts a loop-only server never had: the stage timers above say how long expire
    // and evict ran, not how much they did. Rate of the first against the rate of writes that
    // carry a deadline says whether expiry keeps up.
    out.push_str("# HELP temporalstore_storage_manager_expired_records_total Keys the expire stage has removed.\n");
    out.push_str("# TYPE temporalstore_storage_manager_expired_records_total counter\n");
    out.push_str(&format!(
        "temporalstore_storage_manager_expired_records_total {}\n",
        stats.expired_records_removed
    ));
    out.push_str("# HELP temporalstore_storage_manager_evict_runs_total Rounds in which the evict stage ran.\n");
    out.push_str("# TYPE temporalstore_storage_manager_evict_runs_total counter\n");
    out.push_str(&format!(
        "temporalstore_storage_manager_evict_runs_total {}\n",
        stats.storage_manager_evict_runs
    ));
    for (name, help, kind, value) in [
        (
            "temporalstore_storage_manager_evict_buckets_released_total",
            "Buckets the evict stage released.",
            "counter",
            stats.storage_manager_evict_buckets_released,
        ),
        (
            "temporalstore_storage_manager_evict_blocks_released_total",
            "Blocks the evict stage's releases dropped from memory.",
            "counter",
            stats.storage_manager_evict_blocks_released,
        ),
        (
            "temporalstore_storage_manager_evict_release_refused_total",
            "Victim buckets a release refused.",
            "counter",
            stats.storage_manager_evict_release_refused,
        ),
        (
            "temporalstore_storage_manager_evict_objects_total",
            "Victim buckets the evict stage took, one object per bucket.",
            "counter",
            stats.storage_manager_evict_objects,
        ),
        (
            "temporalstore_storage_manager_evict_limit_bytes",
            "The resident bucket index bound the last evict round was held to; 0 is no limit.",
            "gauge",
            stats.storage_manager_evict_limit_bytes_last,
        ),
        (
            "temporalstore_storage_manager_evict_dropped_objects_total",
            "Records the evict stage deleted; relieving memory deletes nothing, so this stays 0.",
            "counter",
            stats.storage_manager_evict_dropped_objects,
        ),
        (
            "temporalstore_storage_manager_evict_resident_bytes",
            "The shard's resident bucket index bytes after the last round that ran the evict stage.",
            "gauge",
            stats.storage_manager_evict_resident_bytes_last,
        ),
    ] {
        out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}\n"));
    }
    out.push_str("# HELP temporalstore_data_node_runtime_queue_depth Current data node runtime queue depth.\n");
    out.push_str("# TYPE temporalstore_data_node_runtime_queue_depth gauge\n");
    out.push_str("temporalstore_data_node_runtime_queue_depth ");
    out.push_str(&stats.queue_depth.to_string());
    out.push('\n');
    out.push_str("# HELP temporalstore_data_node_runtime_background_queue_depth Current background data node queue depth.\n");
    out.push_str("# TYPE temporalstore_data_node_runtime_background_queue_depth gauge\n");
    out.push_str("temporalstore_data_node_runtime_background_queue_depth ");
    out.push_str(&stats.background_queue_depth.to_string());
    out.push('\n');
    out.push_str("# HELP temporalstore_data_node_runtime_queued_shards Current shard queues with pending work.\n");
    out.push_str("# TYPE temporalstore_data_node_runtime_queued_shards gauge\n");
    out.push_str("temporalstore_data_node_runtime_queued_shards ");
    out.push_str(&stats.queued_shard_count.to_string());
    out.push('\n');
    out.push_str("# HELP temporalstore_data_node_runtime_running_shards Current shard lanes executing work.\n");
    out.push_str("# TYPE temporalstore_data_node_runtime_running_shards gauge\n");
    out.push_str("temporalstore_data_node_runtime_running_shards ");
    out.push_str(&stats.running_shard_count.to_string());
    out.push('\n');
    // The name is kept for dashboards; the figure is dirty routing BUCKETS summed over loaded
    // shards, read from the engine (the data node keeps no per-key dirty set).
    out.push_str("# HELP temporalstore_data_node_dirty_objects Dirty routing bucket count across loaded shards.\n");
    out.push_str("# TYPE temporalstore_data_node_dirty_objects gauge\n");
    out.push_str("temporalstore_data_node_dirty_objects ");
    out.push_str(&stats.dirty_object_count.to_string());
    out.push('\n');
    out.push_str("# HELP temporalstore_data_node_dirty_shards Loaded shards holding a dirty routing bucket.\n");
    out.push_str("# TYPE temporalstore_data_node_dirty_shards gauge\n");
    out.push_str("temporalstore_data_node_dirty_shards ");
    out.push_str(&stats.dirty_shard_count.to_string());
    out.push('\n');
    let lifecycle_persistence = runtime.lifecycle_persistence_report();
    out.push_str("# HELP temporalstore_data_node_lifecycle_snapshot_enabled Whether automatic lifecycle snapshot persistence is enabled.\n");
    out.push_str("# TYPE temporalstore_data_node_lifecycle_snapshot_enabled gauge\n");
    out.push_str("temporalstore_data_node_lifecycle_snapshot_enabled ");
    out.push_str(if lifecycle_persistence.enabled {
        "1"
    } else {
        "0"
    });
    out.push('\n');
    out.push_str("# HELP temporalstore_data_node_lifecycle_snapshot_events_total Lifecycle snapshot persistence events.\n");
    out.push_str("# TYPE temporalstore_data_node_lifecycle_snapshot_events_total counter\n");
    for (kind, value) in [
        (
            "restore_success",
            lifecycle_persistence.restore_success_total,
        ),
        (
            "restore_failure",
            lifecycle_persistence.restore_failure_total,
        ),
        (
            "persist_success",
            lifecycle_persistence.persist_success_total,
        ),
        (
            "persist_failure",
            lifecycle_persistence.persist_failure_total,
        ),
    ] {
        out.push_str("temporalstore_data_node_lifecycle_snapshot_events_total{kind=\"");
        out.push_str(kind);
        out.push_str("\"} ");
        out.push_str(&value.to_string());
        out.push('\n');
    }
    append_storage_manager_loop_metrics(out, &stats);
    if let Some(report) = runtime.last_storage_manager_cycle_report() {
        append_storage_manager_cycle_metrics(out, &report);
    }
}

/// What the shipped loop reports each round, from the runtime's own counters. The on-demand cycle
/// report below carries the same backlog signals, but a running server never runs one, so a scrape
/// could not say how close the log was to the dump gate or what a dump cost.
fn append_storage_manager_loop_metrics(out: &mut String, stats: &temporalstore_rust::DataNodeRuntimeStats) {
    out.push_str("# HELP temporalstore_storage_manager_pressure_loop Backlog the periodic loop read on its last round that ran, by signal. A round that does not run (a shard still replaying its log) leaves the value unchanged, and the loop covers every shard in turn, so this is the last shard it ran, not a sum.\n");
    out.push_str("# TYPE temporalstore_storage_manager_pressure_loop gauge\n");
    for (signal, value) in [
        ("wal_bytes", stats.storage_manager_loop_wal_bytes),
        ("undumped_wal_records", stats.storage_manager_loop_undumped_wal_records),
        ("dirty_slots", stats.storage_manager_loop_dirty_buckets),
        ("index_log_bytes", stats.storage_manager_loop_index_log_bytes),
    ] {
        out.push_str(&format!(
            "temporalstore_storage_manager_pressure_loop{{signal=\"{signal}\"}} {value}\n"
        ));
    }
    for (name, help, kind, value) in [
        (
            "temporalstore_storage_manager_dump_buckets_total",
            "Buckets covered by the loop's dumps.",
            "counter",
            stats.storage_manager_dump_buckets as f64,
        ),
        (
            "temporalstore_storage_manager_dump_logical_bytes_total",
            "Logical bytes of the buckets the loop's dumps covered.",
            "counter",
            stats.storage_manager_dump_logical_bytes as f64,
        ),
        (
            "temporalstore_storage_manager_dump_seconds_total",
            "Time inside the loop's dump call, summed over dumps.",
            "counter",
            stats.storage_manager_dump_us_total as f64 / 1e6,
        ),
        (
            "temporalstore_storage_manager_dump_max_seconds",
            "Longest single dump the loop took.",
            "gauge",
            stats.storage_manager_dump_us_max as f64 / 1e6,
        ),
    ] {
        out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}\n"));
    }
}

fn append_storage_manager_cycle_metrics(out: &mut String, report: &StorageManagerCycleReport) {
    out.push_str("# HELP temporalstore_storage_manager_pressure Pressure snapshot of the last on-demand storage cycle, by signal. The periodic loop reports its own in temporalstore_storage_manager_pressure_loop.\n");
    out.push_str("# TYPE temporalstore_storage_manager_pressure gauge\n");
    let pressure = &report.pressure_snapshot;
    for (signal, value) in [
        ("dirty_slots", pressure.dirty_bucket_count as u64),
        ("undumped_wal_records", pressure.undumped_wal_records),
        ("wal_bytes", pressure.wal_bytes),
        ("index_log_bytes", pressure.index_log_bytes),
        ("stale_block_bytes", pressure.stale_block_bytes),
        ("live_block_bytes", pressure.live_block_bytes),
        (
            "page_segment_stale_density_basis_points",
            pressure.block_slab_stale_density_basis_points,
        ),
        ("memory_cache_bytes", pressure.memory_cache_bytes),
        ("disk_cache_bytes", pressure.disk_cache_bytes),
        (
            "memory_cache_pressure_score",
            pressure.memory_cache_pressure_score,
        ),
        // The only memory signal in this list that is not the cache. Published separately rather
        // than folded into one of the others so an operator can tell an index-heavy shard from a
        // cache-heavy one -- they need different relief and only this one can be evicted.
        (
            "bucket_index_resident_bytes",
            pressure.bucket_index_resident_bytes,
        ),
        // Published BESIDE the debt: 0 debt with this at 0 means the round never counted, and
        // 0 debt with this at 1 means it counted none.
        (
            "live_block_summaries_measured",
            u64::from(pressure.live_block_summaries_measured),
        ),
        (
            "expired_slot_object_scan_debt",
            pressure.expired_bucket_object_scan_debt as u64,
        ),
        (
            "delayed_destroy_segments",
            pressure.delayed_destroy_slab_count as u64,
        ),
        ("delayed_destroy_bytes", pressure.delayed_destroy_bytes),
        (
            "follower_cursor_retention_blockers",
            pressure.follower_cursor_retention_blockers as u64,
        ),
        (
            "raft_snapshot_retention_blockers",
            pressure.raft_snapshot_retention_blockers as u64,
        ),
        (
            "compaction_debt_models",
            pressure.compaction_debt_model_count as u64,
        ),
        ("compaction_debt_score", pressure.compaction_debt_score),
        ("total_pressure_score", pressure.total_pressure_score),
    ] {
        out.push_str("temporalstore_storage_manager_pressure{shard_id=\"");
        out.push_str(&report.shard_id.to_string());
        out.push_str("\",signal=\"");
        out.push_str(signal);
        out.push_str("\"} ");
        out.push_str(&value.to_string());
        out.push('\n');
    }

    out.push_str("# HELP temporalstore_storage_manager_phase_enabled Last StorageManager phase enabled state.\n");
    out.push_str("# TYPE temporalstore_storage_manager_phase_enabled gauge\n");
    out.push_str("# HELP temporalstore_storage_manager_phase_applied Last StorageManager phase applied state.\n");
    out.push_str("# TYPE temporalstore_storage_manager_phase_applied gauge\n");
    out.push_str("# HELP temporalstore_storage_manager_phase_skipped Last StorageManager phase skipped state.\n");
    out.push_str("# TYPE temporalstore_storage_manager_phase_skipped gauge\n");
    out.push_str("# HELP temporalstore_storage_manager_phase_duration_ms Last StorageManager phase duration.\n");
    out.push_str("# TYPE temporalstore_storage_manager_phase_duration_ms gauge\n");
    out.push_str("# HELP temporalstore_storage_manager_phase_duration_us Last StorageManager phase duration in microseconds.\n");
    out.push_str("# TYPE temporalstore_storage_manager_phase_duration_us gauge\n");
    out.push_str("# HELP temporalstore_storage_manager_phase_pressure Last StorageManager phase pressure counters by kind.\n");
    out.push_str("# TYPE temporalstore_storage_manager_phase_pressure gauge\n");
    out.push_str("# HELP temporalstore_storage_manager_phase_work Last StorageManager phase work counters by kind.\n");
    out.push_str("# TYPE temporalstore_storage_manager_phase_work gauge\n");
    out.push_str("# HELP temporalstore_storage_manager_phase_bytes Last StorageManager phase bytes by kind.\n");
    out.push_str("# TYPE temporalstore_storage_manager_phase_bytes gauge\n");
    out.push_str("# HELP temporalstore_storage_manager_phase_floors Last StorageManager phase retention floors by kind.\n");
    out.push_str("# TYPE temporalstore_storage_manager_phase_floors gauge\n");
    out.push_str("# HELP temporalstore_storage_manager_phase_errors Last StorageManager phase error count.\n");
    out.push_str("# TYPE temporalstore_storage_manager_phase_errors gauge\n");

    for stage in &report.stages {
        append_storage_manager_phase_bool(
            out,
            "temporalstore_storage_manager_phase_enabled",
            report.shard_id,
            &stage.stage,
            stage.enabled,
        );
        append_storage_manager_phase_bool(
            out,
            "temporalstore_storage_manager_phase_applied",
            report.shard_id,
            &stage.stage,
            stage.applied,
        );
        append_storage_manager_phase_bool(
            out,
            "temporalstore_storage_manager_phase_skipped",
            report.shard_id,
            &stage.stage,
            stage.skipped,
        );
        append_storage_manager_phase_value(
            out,
            "temporalstore_storage_manager_phase_duration_ms",
            report.shard_id,
            &stage.stage,
            stage.duration_ms,
        );
        // Beside the millisecond gauge, not instead of it: a sub-millisecond stage reads 0
        // there, which is why the round could not name the stage that paid.
        append_storage_manager_phase_value(
            out,
            "temporalstore_storage_manager_phase_duration_us",
            report.shard_id,
            &stage.stage,
            stage.duration_us,
        );
        for (kind, value) in [
            ("score", stage.pressure_score),
            ("threshold", stage.pressure_threshold),
            ("before", stage.pressure_before),
            ("after", stage.pressure_after),
            ("retention_blockers", stage.retention_blockers as u64),
            ("eviction_before", stage.eviction_pressure_before),
            ("eviction_after", stage.eviction_pressure_after),
        ] {
            append_storage_manager_phase_kind_value(
                out,
                "temporalstore_storage_manager_phase_pressure",
                report.shard_id,
                &stage.stage,
                kind,
                value,
            );
        }
        for (kind, value) in [
            ("candidates", stage.candidate_count as u64),
            ("skipped", stage.skipped_count as u64),
            ("selected_slots", stage.selected_buckets.len() as u64),
            (
                "selected_block_segments",
                stage.selected_block_slab_ids.len() as u64,
            ),
            ("dirty_slots", stage.dirty_bucket_count as u64),
            ("dumped_slots", stage.dumped_bucket_count as u64),
            // The evict stage's actuator, which had no exported row at all. Named "buckets"
            // rather than following the older "slots" spelling beside it: these are new series
            // and the vocabulary is bucket.
            ("eviction_buckets_released", stage.eviction_buckets_released as u64),
            ("eviction_blocks_released", stage.eviction_blocks_released as u64),
            ("eviction_release_refused", stage.eviction_release_refused as u64),
            ("wal_records_removed", stage.wal_records_removed as u64),
            (
                // AN UPPER BOUND, not an exact count, and published as one on purpose.
                //
                // A round reclaims the index log two ways: it rewrites the piece being written,
                // where it knows exactly what it dropped, and it unlinks whole earlier pieces,
                // where it reads only the name. A piece's name spells the sequence span it
                // covers, and a piece sealed after a post-dump sweep spans more sequences than it
                // holds records -- that sweep keeps an interior subset of the piece it rewrites.
                // So this number never understates the records reclaimed and can overstate them.
                //
                // Making it exact means opening every unlinked piece: measured at 17.033 ms
                // against 0.014 ms over 14 pieces of 917,718 bytes, on the path whose whole
                // design is that a piece goes by `stat` and `unlink`. Alert on the direction, not
                // on the last digit; `bytes_reclaimed` beside it is exact.
                "index_log_records_removed",
                stage.index_log_records_removed as u64,
            ),
            (
                "expired_records_removed",
                stage.expired_records_removed as u64,
            ),
            ("cache_entries_removed", stage.cache_entries_removed as u64),
            ("dropped_objects", stage.dropped_object_count as u64),
            (
                "page_segments_reclaimed",
                stage.block_slabs_reclaimed as u64,
            ),
            ("blocks_compacted", stage.blocks_compacted as u64),
            ("rewritten_block_refs", stage.rewritten_block_refs as u64),
            ("manifest_pruned", stage.manifest_pruned_count as u64),
            ("metrics_slots", stage.metrics_bucket_count as u64),
            ("metrics_block_refs", stage.metrics_block_ref_count),
        ] {
            append_storage_manager_phase_kind_value(
                out,
                "temporalstore_storage_manager_phase_work",
                report.shard_id,
                &stage.stage,
                kind,
                value,
            );
        }
        for (kind, value) in [
            ("before", stage.before_bytes),
            ("after", stage.after_bytes),
            ("live", stage.live_bytes),
            ("stale", stage.stale_bytes),
            ("reclaimed", stage.bytes_reclaimed),
            ("block_reclaimed", stage.block_bytes_reclaimed),
            ("cache_disk_removed", stage.cache_disk_bytes_removed),
        ] {
            append_storage_manager_phase_kind_value(
                out,
                "temporalstore_storage_manager_phase_bytes",
                report.shard_id,
                &stage.stage,
                kind,
                value,
            );
        }
        for (kind, value) in [
            ("wal", stage.wal_floor_sequence),
            ("index_log", stage.index_log_floor_sequence),
            ("retain_from_wal", stage.retain_from_wal_sequence),
            (
                "retain_from_index_log",
                stage.retain_from_index_log_sequence,
            ),
        ] {
            append_storage_manager_phase_kind_value(
                out,
                "temporalstore_storage_manager_phase_floors",
                report.shard_id,
                &stage.stage,
                kind,
                value,
            );
        }
        append_storage_manager_phase_value(
            out,
            "temporalstore_storage_manager_phase_errors",
            report.shard_id,
            &stage.stage,
            stage.errors.len() as u64,
        );
    }
}

fn append_storage_manager_phase_bool(
    out: &mut String,
    name: &str,
    shard_id: u64,
    phase: &str,
    value: bool,
) {
    append_storage_manager_phase_value(out, name, shard_id, phase, u64::from(value));
}

fn append_storage_manager_phase_value(
    out: &mut String,
    name: &str,
    shard_id: u64,
    phase: &str,
    value: u64,
) {
    out.push_str(name);
    out.push_str("{shard_id=\"");
    out.push_str(&shard_id.to_string());
    out.push_str("\",phase=\"");
    out.push_str(phase);
    out.push_str("\"} ");
    out.push_str(&value.to_string());
    out.push('\n');
}

fn append_storage_manager_phase_kind_value(
    out: &mut String,
    name: &str,
    shard_id: u64,
    phase: &str,
    kind: &str,
    value: u64,
) {
    out.push_str(name);
    out.push_str("{shard_id=\"");
    out.push_str(&shard_id.to_string());
    out.push_str("\",phase=\"");
    out.push_str(phase);
    out.push_str("\",kind=\"");
    out.push_str(kind);
    out.push_str("\"} ");
    out.push_str(&value.to_string());
    out.push('\n');
}

fn append_ingestion_metrics(out: &mut String, engine: &TemporalEngine) {
    let report = engine.ingestion_state_report();
    out.push_str(
        "# HELP temporalstore_ingestion_records_total Ingestion record counters by kind.\n",
    );
    out.push_str("# TYPE temporalstore_ingestion_records_total counter\n");
    for (kind, value) in [
        ("accepted", report.stats.accepted_total),
        ("failed", report.stats.failed_total),
        ("duplicate", report.stats.duplicate_total),
        ("dead_letter", report.stats.dead_letter_total),
        ("kafka_committed", report.stats.kafka_committed_total),
    ] {
        out.push_str("temporalstore_ingestion_records_total{kind=\"");
        out.push_str(kind);
        out.push_str("\"} ");
        out.push_str(&value.to_string());
        out.push('\n');
    }
    out.push_str(
        "# HELP temporalstore_ingestion_kafka_max_lag Max observed Kafka ingestion lag.\n",
    );
    out.push_str("# TYPE temporalstore_ingestion_kafka_max_lag gauge\n");
    out.push_str("temporalstore_ingestion_kafka_max_lag ");
    out.push_str(&report.stats.max_kafka_lag.max(0).to_string());
    out.push('\n');
    out.push_str(
        "# HELP temporalstore_ingestion_kafka_ledgers Current Kafka offset ledger entries.\n",
    );
    out.push_str("# TYPE temporalstore_ingestion_kafka_ledgers gauge\n");
    out.push_str("temporalstore_ingestion_kafka_ledgers ");
    out.push_str(&report.kafka_offsets.len().to_string());
    out.push('\n');
    out.push_str("# HELP temporalstore_ingestion_dead_letters Current persisted ingestion dead-letter records.\n");
    out.push_str("# TYPE temporalstore_ingestion_dead_letters gauge\n");
    out.push_str("temporalstore_ingestion_dead_letters ");
    out.push_str(&report.dead_letters.len().to_string());
    out.push('\n');
    out.push_str("# HELP temporalstore_ingestion_flink_checkpoints Current Flink checkpoint states by status.\n");
    out.push_str("# TYPE temporalstore_ingestion_flink_checkpoints gauge\n");
    for status in [
        FlinkCheckpointStatus::Precommitted,
        FlinkCheckpointStatus::Committed,
        FlinkCheckpointStatus::Aborted,
    ] {
        let label = match status {
            FlinkCheckpointStatus::Precommitted => "precommitted",
            FlinkCheckpointStatus::Committed => "committed",
            FlinkCheckpointStatus::Aborted => "aborted",
        };
        let count = report
            .flink_checkpoints
            .iter()
            .filter(|checkpoint| checkpoint.status == status)
            .count();
        out.push_str("temporalstore_ingestion_flink_checkpoints{status=\"");
        out.push_str(label);
        out.push_str("\"} ");
        out.push_str(&count.to_string());
        out.push('\n');
    }
}

fn start_heartbeat_loop(
    engine: TemporalEngine,
    runtime: DataNodeRuntime,
    raft_groups: Option<Arc<ServerRaftGroups>>,
    meta_control: DatanodeMetadata,
    server_addr: String,
    binary_version: String,
    interval_ms: u64,
    boot_time_ms: u64,
) {
    if interval_ms == 0 {
        return;
    }
    std::thread::spawn(move || {
        let interval = std::time::Duration::from_millis(interval_ms);
        let mut generation = temporalstore_rust::raft::local_election_generation();
        loop {
            let _ = send_heartbeat(
                &engine,
                &runtime,
                raft_groups.as_deref(),
                &meta_control,
                &server_addr,
                &binary_version,
                boot_time_ms,
            );
            if raft_groups.is_some() {
                generation = temporalstore_rust::raft::wait_for_local_election(generation, interval);
            } else {
                std::thread::sleep(interval);
            }
        }
    });
}

