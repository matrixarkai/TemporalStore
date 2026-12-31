// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Test part 3, split from tests.rs.
#![allow(clippy::all)]
use super::*;
use super::helpers::*;

/// Every maintenance phase is on under the options a server actually starts with.
///
/// The server passes `StorageManagerOptions::default()` and prints a banner naming seven phases.
/// The banner is a string; this checks the report.
///
/// Asserted on the SUFFIX rather than against a list of names, because the failure this guards
/// against is a default going quiet, and the worst version of that is a phase added later whose
/// default is off -- which a fixed list would not mention. Any stage the runtime records as
/// `<name>_disabled` fails this, including one that does not exist yet.
///
/// The second half is the other way to be wrong: a phase that stops reporting at all. A stage
/// missing from both lists is not "off", it is absent, and the first assertion cannot see it.
#[test]
fn every_maintenance_phase_is_enabled_under_the_shipped_default() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    // Real content, so a phase that declines for want of work is distinguishable from one that
    // declines because it is switched off.
    for index in 0..64 {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("phase-{index:03}"),
                value: vec![b'v'; 64],
            },
        });
    }
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );

    let report = runtime.run_storage_manager_once(1, StorageManagerOptions::default());

    let disabled = report
        .skipped_stages
        .iter()
        .filter(|stage| stage.ends_with("_disabled"))
        .cloned()
        .collect::<Vec<_>>();
    assert!(disabled.is_empty(),
        "phases disabled under shipped options: {disabled:?}");
    let eviction = report.eviction.as_ref().expect("enabled eviction reports its decision");
    assert_eq!(eviction.skipped_reason, "index_resident_below_bound");
    assert!(!eviction.pressure_gate_open);
    assert!(eviction.selected_victims.is_empty());
    assert_eq!(eviction.bucket_index_buckets_released, 0);

    // Every phase must have reported SOMETHING -- ran, or declined for a reason that is not
    // "disabled". A phase in neither list has gone missing from the cycle.
    for phase in [
        "prepare",
        "reclaim_wal",
        "expire",
        "reclaim_page",
        "compact_pages",
        "reclaim_index",
        "reap_metrics",
        "evict",
    ] {
        let ran = report.executed_stages.iter().any(|stage| stage == phase);
        let declined = report
            .skipped_stages
            .iter()
            .any(|stage| stage.starts_with(phase));
        assert!(
            ran || declined,
            "{phase} appears in neither list, so the cycle no longer reports it \
             (executed: {:?}, skipped: {:?})",
            report.executed_stages,
            report.skipped_stages
        );
    }
}

/// A dump actually happens under the shipped default, once enough has accumulated to be worth
/// one.
///
/// Being ENABLED is not being REACHED. A guard that only checked the phase flags would pass on a
/// store that never dumps, which is the state this whole line of work started from -- and a gate
/// whose only trigger were unreachable would be exactly that, so this is the test that refuses it.
///
/// THE THRESHOLD IT CROSSES IS THE BYTE ONE, and that is what changed here. The default used to
/// hold a dump back until `min_undumped_wal_records` = 1,000 records were undumped, and this
/// fixture wrote 1,256 tiny records to cross it. The record arm now ships off
/// (`WAL_DUMP_RECORD_TRIGGER_OFF`), so those 1,256 records would prove nothing: they are a few
/// tens of kilobytes against a 128 MiB byte threshold, and the dump would correctly be delayed.
/// So the fixture writes the bytes instead. The claim is unchanged -- the shipped gate is
/// REACHABLE, not merely configured -- and it is now made against the trigger that is actually
/// armed.
///
/// So: write past the shipped BYTE threshold, assert the log really took those bytes, run one
/// round with the options a server ships with, and require that buckets were actually selected
/// and a manifest written.
#[test]
fn a_dump_fires_under_the_shipped_default_once_the_threshold_is_crossed() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    // Every default except the dump cap, which this fixture pins on purpose.
    //
    // A data-node round calls `apply_storage_lifecycle` more than once, and only the first one
    // that finds undumped records dumps -- the rest correctly see a threshold the dump reset.
    // So WHICH apply carries `dump_manifest` depends on how many buckets the first one covered,
    // and with the cap off the first one covers them all and the reported apply has nothing
    // left to do. Pinning the cap keeps this a test of the RECORD THRESHOLD, which is what its
    // name is about; `the_shipped_dump_cap_still_lets_the_log_be_reclaimed` is where the cap's
    // own behaviour is pinned.
    let options = StorageManagerOptions {
        max_dump_buckets_per_round: 64,
        ..StorageManagerOptions::default()
    };
    // Past the coalescing delay, and not by one: the threshold counts UNDUMPED bytes, so a round
    // that dumps resets it, and a fixture sitting exactly on the line would be deciding the test
    // on an off-by-one in the counter rather than on whether a dump happens.
    //
    // THE VALUES ARE PSEUDO-RANDOM, NOT A REPEATED BYTE, and that is not decoration.
    // `undumped_len_since_dump` counts the bytes the log actually took, and a run of identical
    // bytes is the one input a compressing writer gives back for free -- a `vec![b'v'; n]` fixture
    // could cross the threshold on paper while putting almost nothing on disk, and would then be
    // measuring the arithmetic rather than the log. The generator is a fixed-seed xorshift, so the
    // fixture is still deterministic.
    const VALUE_BYTES: usize = 64 * 1024;
    let writes = (options.min_undumped_wal_bytes as usize / VALUE_BYTES) + 64;
    let mut seed = 0x9E37_79B9_7F4A_7C15u64;
    let mut value = vec![0u8; VALUE_BYTES];
    for index in 0..writes {
        for word in value.chunks_exact_mut(8) {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            word.copy_from_slice(&seed.to_le_bytes());
        }
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("dumped-{index:05}"),
                value: value.clone(),
            },
        });
    }
    // THE DENOMINATOR, read from the log rather than assumed from the loop above. Without this the
    // test passes on a gate that was released for some other reason, and says nothing about
    // whether the shipped byte threshold is reachable at all.
    let undumped_bytes = engine.write_ahead_log_store().undumped_len_since_dump(1);
    assert!(
        undumped_bytes >= options.min_undumped_wal_bytes,
        "the fixture put {undumped_bytes} B of undumped log on disk against a shipped threshold of \
         {} B, so whatever the round below does is not this threshold firing",
        options.min_undumped_wal_bytes
    );

    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let report = runtime.run_storage_manager_once(1, options);

    assert!(
        !report.lifecycle_plan.dump_delayed,
        "past {writes} writes and {undumped_bytes} undumped bytes the dump is still being \
         delayed, so the shipped byte threshold cannot be reached: {:?} undumped records",
        report.lifecycle_plan.undumped_wal_records
    );
    assert!(
        !report.lifecycle_plan.selected_dump_buckets.is_empty(),
        "the round selected no buckets to dump, so nothing was going to be written"
    );
    let lifecycle = report
        .lifecycle_report
        .as_ref()
        .expect("a round that selected buckets must report what it did with them");
    let manifest = lifecycle
        .dump_manifest
        .as_ref()
        .expect("selected buckets must produce a dump manifest");
    assert!(
        !manifest.bucket_ids.is_empty(),
        "the manifest names no buckets, so the dump captured nothing"
    );
}

/// A big log dumps on its SIZE, while the record count is still saying wait.
///
/// The record threshold cannot bound a log. A thousand hundred-byte records is a hundred
/// kilobytes and a thousand megabyte records is a gigabyte, and neither reaches 1000 records any
/// sooner than the other -- so a workload with large values holds the dump off across an
/// arbitrarily large log, and reclaim only follows a dump.
///
/// The fixture is the case the record count is blind to: FAR fewer records than the record
/// threshold, but past the byte threshold. If the byte threshold did nothing, the record count
/// alone would still be delaying, which is what the first assertion states.
#[test]
fn a_large_log_dumps_on_bytes_while_the_record_count_still_says_wait() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);

    // A byte threshold small enough to reach in a test, and a record threshold far out of reach,
    // so only the byte one can release the dump.
    //
    // 2 KiB, not the 64 KiB this asked for originally. The threshold now counts the bytes the
    // log has TAKEN since its last dump; it used to read `persistent_bytes`, which on a
    // preallocated segment is 262,144 from the very first record and never moves. So the old
    // 64 KiB was cleared by the preallocation, not by anything written -- the fixture below
    // holds about 3.7 KiB of records, and would have passed with no writes at all.
    let options = StorageManagerOptions {
        min_undumped_wal_records: 1_000_000,
        min_undumped_wal_bytes: 2 * 1024,
        ..StorageManagerOptions::default()
    };

    let records = 48;
    for index in 0..records {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("fat-{index:03}"),
                value: vec![b'v'; 4 * 1024],
            },
        });
    }
    assert!(
        (records as u64) < options.min_undumped_wal_records,
        "the fixture must stay far below the record threshold, or it proves nothing"
    );

    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let report = runtime.run_storage_manager_once(1, options.clone());

    assert!(
        !report.lifecycle_plan.dump_delayed,
        "the log is past {} bytes and still delayed, so the byte threshold did nothing",
        options.min_undumped_wal_bytes
    );
    assert!(
        !report.lifecycle_plan.selected_dump_buckets.is_empty(),
        "released, but no bucket was selected, so nothing would be written"
    );

    // The control: the same store, the same records, with only the byte threshold taken away.
    // Now nothing can release the dump and it must be delayed -- which is what proves the first
    // assertion was the BYTE threshold's doing and not the record count quietly being satisfied.
    let without_bytes = StorageManagerOptions {
        min_undumped_wal_bytes: 0,
        ..options.clone()
    };
    let control = runtime.run_storage_manager_once(1, without_bytes);
    assert!(
        control.lifecycle_plan.dump_delayed,
        "with no byte threshold the record count alone must still be delaying this dump"
    );

    // And the half that was missing: the threshold must track HOW MUCH, not merely that a log
    // exists. Set it above what this fixture wrote and the dump has to go back to being delayed.
    // Without this the test passes on any reading that is large for an unrelated reason -- which
    // is exactly how the preallocated segment size passed it before.
    let above_what_was_written = StorageManagerOptions {
        min_undumped_wal_bytes: 64 * 1024,
        ..options.clone()
    };
    let still_delayed = runtime.run_storage_manager_once(1, above_what_was_written);
    assert!(
        still_delayed.lifecycle_plan.dump_delayed,
        "a threshold above what the log has taken must delay the dump; releasing here means the \
         byte reading is not measuring this shard's log growth"
    );
}

/// The log's size threshold is set in the options a server actually starts with.
///
/// The test that proves the byte threshold WORKS passes its own options, so it cannot see the
/// shipped default at all -- zeroing that default left it green. This is the half that watches
/// production: a threshold nothing sets is a threshold that does not exist, which is the exact
/// shape of the seven round bounds that were implemented, enforced, tested and left at zero.
#[test]
fn the_shipped_default_bounds_the_log_by_size() {
    let options = StorageManagerOptions::default();
    // An EXACT pin, not a range, so that moving the shipped default has to come here and say
    // so. It did its job: the default moved to 128 MiB and this went red.
    assert_eq!(options.min_undumped_wal_bytes, 128 * 1024 * 1024);
    assert!(
        options.min_undumped_wal_bytes > 0,
        "with no byte threshold the record count alone decides, and a record count does not \
         bound a file"
    );
    // AND THE RECORD THRESHOLD IS OFF. This is the half that was retired, deliberately, and it
    // used to assert the opposite: "both thresholds are set, because each bounds something the
    // other cannot". They did not share the work. At the 1,000 records the record arm shipped at,
    // a shard under ordinary traffic crossed it continuously, so the byte threshold above never
    // got a turn and every maintenance round took a dump. What the byte threshold alone now bounds
    // is BOTH things: when a dump is taken, and how much log a restart replays -- up to 128 MiB of
    // it, where the record arm used to cut that to a few hundred kilobytes on a small-record
    // workload. That is the cost of this, and it is stated here rather than left to be discovered.
    //
    // Asserted against the SENTINEL rather than as a range, because `> 0` is satisfied by
    // `u64::MAX` -- the old assertion would still have passed here and said nothing.
    assert_eq!(
        options.min_undumped_wal_records,
        crate::data_node::WAL_DUMP_RECORD_TRIGGER_OFF,
        "the record arm is back in the shipped gate, so the byte threshold above is no longer what \
         decides a dump and the replay window is no longer what this test documents"
    );
}

/// Switching WAL reclaim off stops the reclaim, however large the log is.
///
/// The two thresholds are alternatives for WHEN to dump, not for WHETHER to reclaim. With the
/// byte threshold crossed and reclaim disabled, no WAL reclaim may run.
///
/// Each arm gets its OWN store, because a round changes what the next round sees. Sharing one
/// failed twice, in opposite directions: with the disabled arm second it inherited an
/// already-reclaimed log and declined for want of work, so deleting the flag check changed
/// nothing; with it first, its own prepare consumed the dump pressure -- the dump is not gated
/// by this flag on this path -- and the control then had nothing left to reclaim. Two
/// experiments, two fixtures.
#[test]
fn switching_reclaim_off_stops_the_reclaim_however_large_the_log() {
    fn store_past_the_byte_threshold(
        dir: &tempfile::TempDir,
    ) -> DataNodeRuntime {
        let engine = TemporalEngine::with_local_dirs(
            1 << 20,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..48 {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("suppressed-{index:03}"),
                    value: vec![b'v'; 4 * 1024],
                },
            });
        }
        DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        )
    }

    // Past the byte threshold and far short of the record one, so only the byte threshold can
    // release the dump that reclaim follows.
    // 2 KiB for the same reason as the test above: the byte threshold counts what the log has
    // taken since its last dump, and this fixture writes about 3.7 KiB of records. The 64 KiB
    // this asked for originally was cleared by the segment's preallocated size, not by writes.
    let reclaiming = StorageManagerOptions {
        min_undumped_wal_records: 1_000_000,
        min_undumped_wal_bytes: 2 * 1024,
        ..StorageManagerOptions::default()
    };
    let not_reclaiming = StorageManagerOptions {
        enable_wal_reclaim: false,
        ..reclaiming.clone()
    };

    let control_dir = tempfile::tempdir().unwrap();
    let control = store_past_the_byte_threshold(&control_dir)
        .run_storage_manager_once(1, reclaiming);
    assert!(
        !control.lifecycle_plan.dump_delayed,
        "the byte threshold must release this dump, or nothing below is demonstrated"
    );
    assert!(
        control.executed_stages.iter().any(|stage| stage == "reclaim_wal"),
        "the control must actually reclaim: {:?}",
        control.executed_stages
    );

    let suppressed_dir = tempfile::tempdir().unwrap();
    let suppressed = store_past_the_byte_threshold(&suppressed_dir)
        .run_storage_manager_once(1, not_reclaiming);
    assert!(
        !suppressed.executed_stages.iter().any(|stage| stage == "reclaim_wal"),
        "reclaim is off, so no WAL reclaim may run however large the log: {:?}",
        suppressed.executed_stages
    );
    assert!(
        suppressed
            .skipped_stages
            .iter()
            .any(|stage| stage == "reclaim_wal_disabled"),
        "and it must say it was disabled rather than silently doing nothing: {:?}",
        suppressed.skipped_stages
    );
}

/// The RUNNING scheduler reaches every maintenance phase, not just one round of it.
///
/// The guard beside this one proves a single round enables every phase. That is not the same
/// claim: a loop that ran once, or only ever visited its first shard, or died on the first error,
/// would satisfy it. This starts the scheduler the server starts, lets it tick, and requires that
/// every per-phase counter moved.
///
/// Asserted as "at least once each" rather than "once per loop". Measured over four loops:
/// prepare 4, reclaim_wal 1, expire 4, reclaim_page 4, compact 4, index_gc 4 -- reclaim_wal ran
/// once because after it reclaimed there was nothing left. Pinning it to the loop count would pin
/// this fixture's luck.
#[test]
fn the_running_scheduler_reaches_every_phase() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        256 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    // THE RECORD TRIGGER, PUT BACK EXPLICITLY, because this fixture writes kilobytes and the
    // shipped gate is denominated in 128 MiB of bytes (`min_undumped_wal_records` ships at
    // `WAL_DUMP_RECORD_TRIGGER_OFF`). Under the bare default this fixture's dump would correctly
    // never be released and `reclaim_wal` would decline for want of one -- which is not the claim
    // this test makes. The claim is that the LOOP reaches every phase, so the fixture names a
    // trigger it can reach. That the field is still read on the shipped path is pinned separately,
    // by `the_shipped_dump_gate_decides_on_bytes_and_the_record_trigger_is_still_configurable`.
    let options = StorageManagerOptions {
        min_undumped_wal_records: 1_000,
        ..StorageManagerOptions::default()
    };
    // Pressure of several kinds, so a phase that declines for want of work is distinguishable
    // from one the loop never reaches: volume for the dump threshold, overwrites for stale
    // blocks, deletes for tombstones, and a small cache so memory pressure is reachable.
    let writes = options.min_undumped_wal_records as usize + 256;
    for index in 0..writes {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("periodic-{index:05}"),
                value: vec![b'v'; 64],
            },
        });
    }
    for index in 0..(writes * 3 / 4) {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("periodic-{index:05}"),
                value: vec![b'w'; 96],
            },
        });
    }
    for index in 0..(writes / 4) {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::CommonDelete { key: format!("periodic-{index:05}") },
        });
    }

    engine.block_store().roll_slab_for_shard(1).unwrap();
    assert!(engine.block_store().pick_reclaim_victim(1,
        options.compaction_space_utility_threshold_basis_points,
    ).victim.is_some());
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let scheduler = runtime.start_storage_manager_scheduler_for_all_shards(
        std::time::Duration::from_millis(5),
        options,
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while std::time::Instant::now() < deadline {
        if runtime.stats().storage_manager_loops >= 4 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let stats = runtime.stats();
    drop(scheduler);

    assert!(
        stats.storage_manager_loops >= 4,
        "the scheduler only completed {} rounds, so nothing below is about periodic behaviour",
        stats.storage_manager_loops
    );
    for (phase, runs) in [
        ("prepare", stats.storage_manager_prepare_runs),
        ("reclaim_wal", stats.storage_manager_reclaim_wal_runs),
        ("expire", stats.storage_manager_expire_runs),
        ("reclaim_page", stats.storage_manager_reclaim_block_runs),
        ("compact", stats.storage_manager_compact_runs),
        ("index_gc", stats.storage_manager_index_gc_runs),
    ] {
        assert!(
            runs > 0,
            "{phase} never ran across {} scheduler rounds",
            stats.storage_manager_loops
        );
    }
}

#[test]
fn runtime_enforces_authorized_lifecycle_token_when_installed() {
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        TemporalEngine::default(),
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    runtime.require_lifecycle_token(SchedulerLifecycleToken {
        task_id: 12,
        shard_id: 7,
        operation: "load".to_string(),
        load_version: 43,
        generation: 900,
    });

    let stale = runtime.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 7,
        table_name: "tbl".to_string(),
        shard_uri: "local://tbl/stale".to_string(),
        start_routing_bucket: 10,
        end_routing_bucket: 19,
        readonly: false,
        load_version: 42,
        local_node_id: Some(3),
    });
    assert_eq!(stale.status.code, "lifecycle_token_mismatch");
    let failed = runtime.lifecycle_report();
    assert_eq!(failed.failed_count, 1);
    assert_eq!(failed.transitions[0].scheduler_task_id, Some(12));
    assert_eq!(failed.transitions[0].scheduler_generation, Some(900));

    let load = runtime.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 7,
        table_name: "tbl".to_string(),
        shard_uri: "local://tbl/7".to_string(),
        start_routing_bucket: 10,
        end_routing_bucket: 19,
        readonly: false,
        load_version: 43,
        local_node_id: Some(3),
    });
    assert!(load.status.ok, "{load:?}");
    let lifecycle = runtime.lifecycle_report();
    assert_eq!(lifecycle.failed_count, 0);
    assert_eq!(lifecycle.transitions[0].state, "serving");
    assert_eq!(lifecycle.transitions[0].scheduler_task_id, Some(12));
    assert_eq!(lifecycle.transitions[0].scheduler_generation, Some(900));

    let mut unload = SchedulerLifecycleToken {
        task_id: 13,
        shard_id: 7,
        operation: "unload".to_string(),
        load_version: 42,
        generation: 901,
    };
    assert_eq!(
        runtime.unload_rebalance_source(unload.clone()).status.code,
        "lifecycle_token_mismatch",
    );
    assert_eq!(runtime.engine().get_info(7).info.unwrap().load_version, 43);
    unload.load_version = 43;
    assert!(runtime.unload_rebalance_source(unload.clone()).status.ok);
    assert!(runtime.unload_rebalance_source(unload).status.ok);
    assert!(!runtime.engine().get_info(7).status.ok);
}

#[test]
fn runtime_lifecycle_snapshot_restores_transitions_and_tokens() {
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        TemporalEngine::default(),
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    runtime.require_lifecycle_token(SchedulerLifecycleToken {
        task_id: 21,
        shard_id: 7,
        operation: "load".to_string(),
        load_version: 42,
        generation: 700,
    });
    runtime.require_lifecycle_token(SchedulerLifecycleToken {
        task_id: 22,
        shard_id: 7,
        operation: "reload".to_string(),
        load_version: 43,
        generation: 701,
    });
    let load = runtime.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 7,
        table_name: "tbl".to_string(),
        shard_uri: "local://tbl/7".to_string(),
        start_routing_bucket: 10,
        end_routing_bucket: 19,
        readonly: false,
        load_version: 42,
        local_node_id: Some(3),
    });
    assert!(load.status.ok, "{load:?}");
    let reload = runtime.reload_shard_with(crate::control::LoadShardRequest {
        shard_id: 7,
        table_name: "tbl".to_string(),
        shard_uri: "local://tbl/7".to_string(),
        start_routing_bucket: 10,
        end_routing_bucket: 19,
        readonly: true,
        load_version: 43,
        local_node_id: Some(3),
    });
    assert!(reload.status.ok, "{reload:?}");

    let snapshot = runtime.lifecycle_snapshot();
    assert_eq!(snapshot.format_version, 1);
    assert_eq!(snapshot.tokens.len(), 2);
    assert_eq!(snapshot.transitions.len(), 1);
    assert_eq!(snapshot.transitions[0].operation, "reload");
    assert_eq!(snapshot.transitions[0].state, "readonly");
    assert_eq!(snapshot.transitions[0].scheduler_task_id, Some(22));

    let restored = DataNodeRuntime::new_without_workers_with_options(
        TemporalEngine::default(),
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    assert!(restored.restore_lifecycle_snapshot(snapshot.clone()).ok);
    assert_eq!(restored.lifecycle_snapshot(), snapshot);
    assert_eq!(restored.lifecycle_tokens(), snapshot.tokens);
    let lifecycle = restored.lifecycle_report();
    assert_eq!(lifecycle.loaded_shard_count, 0);
    assert_eq!(lifecycle.failed_count, 0);
    assert_eq!(lifecycle.max_load_version, 43);
    assert_eq!(lifecycle.transitions[0].operation, "reload");
    assert_eq!(lifecycle.transitions[0].state, "readonly");

    let stale_reload = restored.reload_shard_with(crate::control::LoadShardRequest {
        shard_id: 7,
        table_name: "stale".to_string(),
        shard_uri: "local://tbl/stale".to_string(),
        start_routing_bucket: 10,
        end_routing_bucket: 19,
        readonly: true,
        load_version: 42,
        local_node_id: Some(3),
    });
    assert_eq!(stale_reload.status.code, "lifecycle_token_mismatch");

    let good_reload = restored.reload_shard_with(crate::control::LoadShardRequest {
        shard_id: 7,
        table_name: "tbl-restored".to_string(),
        shard_uri: "local://tbl/restored".to_string(),
        start_routing_bucket: 10,
        end_routing_bucket: 19,
        readonly: true,
        load_version: 43,
        local_node_id: Some(3),
    });
    assert!(good_reload.status.ok, "{good_reload:?}");
    let lifecycle = restored.lifecycle_report();
    assert_eq!(lifecycle.readonly_count, 1);
    assert_eq!(lifecycle.failed_count, 0);
    assert_eq!(lifecycle.transitions[0].scheduler_task_id, Some(22));
}

#[test]
fn runtime_auto_persists_lifecycle_snapshot_across_transitions() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("data-node-lifecycle.json");
    let runtime = DataNodeRuntime::new_without_workers_with_options_and_lifecycle_snapshot_path(
        TemporalEngine::default(),
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
        Some(path.clone()),
    );

    runtime.require_lifecycle_token(SchedulerLifecycleToken {
        task_id: 31,
        shard_id: 8,
        operation: "load".to_string(),
        load_version: 42,
        generation: 800,
    });
    let saved: DataNodeLifecycleSnapshot =
        crate::data_node::decode_lifecycle_snapshot_file(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved.tokens.len(), 1);
    assert!(saved.transitions.is_empty());
    let report = runtime.lifecycle_persistence_report();
    assert!(report.enabled);
    assert_eq!(report.path.as_deref(), Some(path.to_str().unwrap()));
    assert_eq!(report.persist_success_total, 1);
    assert_eq!(report.persist_failure_total, 0);
    assert_eq!(report.last_persist_status.as_ref().unwrap().code, "ok");

    let load = runtime.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 8,
        table_name: "storage_lifecycle".to_string(),
        shard_uri: "local://storage-lifecycle/8".to_string(),
        start_routing_bucket: 10,
        end_routing_bucket: 19,
        readonly: false,
        load_version: 42,
        local_node_id: Some(3),
    });
    assert!(load.status.ok, "{load:?}");
    let saved: DataNodeLifecycleSnapshot =
        crate::data_node::decode_lifecycle_snapshot_file(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved.transitions[0].operation, "load");
    assert_eq!(saved.transitions[0].state, "serving");
    assert_eq!(saved.transitions[0].scheduler_task_id, Some(31));
    assert!(runtime.lifecycle_persistence_report().persist_success_total >= 3);

    let restored = DataNodeRuntime::new_without_workers_with_options_and_lifecycle_snapshot_path(
        TemporalEngine::default(),
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
        Some(path.clone()),
    );
    assert_eq!(restored.lifecycle_snapshot(), saved);
    assert_eq!(restored.lifecycle_report().transitions[0].operation, "load");
    let report = restored.lifecycle_persistence_report();
    assert_eq!(report.restore_success_total, 1);
    assert_eq!(report.restore_failure_total, 0);
    assert_eq!(report.last_restore_status.as_ref().unwrap().code, "ok");

    restored.require_lifecycle_token(SchedulerLifecycleToken {
        task_id: 32,
        shard_id: 8,
        operation: "reload".to_string(),
        load_version: 43,
        generation: 801,
    });
    let reload = restored.reload_shard_with(crate::control::LoadShardRequest {
        shard_id: 8,
        table_name: "storage_lifecycle_reloaded".to_string(),
        shard_uri: "local://storage-lifecycle/8-reload".to_string(),
        start_routing_bucket: 10,
        end_routing_bucket: 19,
        readonly: true,
        load_version: 43,
        local_node_id: Some(3),
    });
    assert!(reload.status.ok, "{reload:?}");
    let saved: DataNodeLifecycleSnapshot =
        crate::data_node::decode_lifecycle_snapshot_file(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved.transitions[0].operation, "reload");
    assert_eq!(saved.transitions[0].state, "readonly");
    assert_eq!(saved.transitions[0].scheduler_task_id, Some(32));

    restored.require_lifecycle_token(SchedulerLifecycleToken {
        task_id: 33,
        shard_id: 8,
        operation: "unload".to_string(),
        load_version: 43,
        generation: 802,
    });
    let unload = restored.unload_shard_with(crate::control::UnloadShardRequest { shard_id: 8 });
    assert!(unload.status.ok, "{unload:?}");
    let saved: DataNodeLifecycleSnapshot =
        crate::data_node::decode_lifecycle_snapshot_file(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved.tokens.len(), 3);
    assert_eq!(saved.transitions[0].operation, "unload");
    assert_eq!(saved.transitions[0].state, "unloaded");
    assert_eq!(saved.transitions[0].scheduler_task_id, Some(33));
}

#[test]
fn runtime_reports_bad_lifecycle_snapshot_restore_in_preflight() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("bad-data-node-lifecycle.json");
    fs::write(&path, b"{not json").unwrap();

    let runtime = DataNodeRuntime::new_without_workers_with_options_and_lifecycle_snapshot_path(
        TemporalEngine::default(),
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
        Some(path.clone()),
    );
    let report = runtime.lifecycle_persistence_report();
    assert!(report.enabled);
    assert_eq!(report.restore_success_total, 0);
    assert_eq!(report.restore_failure_total, 1);
    assert_eq!(
        report.last_restore_status.as_ref().unwrap().code,
        "bad_lifecycle_snapshot"
    );

    let preflight = runtime.preflight_report();
    assert_eq!(preflight.status.code, "degraded");
    assert!(preflight
        .degraded_reasons
        .contains(&"lifecycle_snapshot_restore_failed".to_string()));
    assert_eq!(preflight.lifecycle_persistence, report);
}

#[test]
fn runtime_lifecycle_snapshot_rejects_unknown_format() {
    let runtime = DataNodeRuntime::new_without_workers_for_test(TemporalEngine::default(), 4);
    let status = runtime.restore_lifecycle_snapshot(DataNodeLifecycleSnapshot {
        format_version: 99,
        transitions: Vec::new(),
        tokens: Vec::new(),
    });
    assert_eq!(status.code, "bad_lifecycle_snapshot");
}

#[test]
fn runtime_async_lifecycle_jobs_report_progress_and_outputs() {
    let runtime = DataNodeRuntime::new(
        TemporalEngine::default(),
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 4,
        },
    );

    let submitted = runtime.submit_load(
        crate::control::LoadShardRequest {
            shard_id: 7,
            table_name: "tbl".to_string(),
            shard_uri: "local://tbl/7".to_string(),
            start_routing_bucket: 10,
            end_routing_bucket: 19,
            readonly: false,
            load_version: 42,
            local_node_id: Some(3),
        },
        RequestController { timeout_ms: 1000 },
    );
    assert!(submitted.status.ok, "{submitted:?}");
    assert_eq!(submitted.kind, DataNodeTaskKind::Load);
    assert!(submitted.finished_at_ms.is_none());

    let finished = wait_for_job(&runtime, submitted.job_id);
    assert!(finished.status.ok, "{finished:?}");
    let Some(DataNodeTaskOutput::Load(output)) = finished.output else {
        panic!("expected load output");
    };
    assert!(output.status.ok, "{output:?}");
    let lifecycle = runtime.lifecycle_report();
    assert_eq!(lifecycle.serving_count, 1);
    assert_eq!(lifecycle.transitions[0].operation, "load");
    assert_eq!(lifecycle.transitions[0].state, "serving");

    let reloaded = runtime.submit_reload(
        crate::control::LoadShardRequest {
            shard_id: 7,
            table_name: "tbl-new".to_string(),
            shard_uri: "local://tbl/7-new".to_string(),
            start_routing_bucket: 10,
            end_routing_bucket: 19,
            readonly: true,
            load_version: 43,
            local_node_id: Some(3),
        },
        RequestController { timeout_ms: 1000 },
    );
    let reloaded = wait_for_job(&runtime, reloaded.job_id);
    let Some(DataNodeTaskOutput::Reload(output)) = reloaded.output else {
        panic!("expected reload output");
    };
    assert!(output.status.ok, "{output:?}");
    assert_eq!(runtime.lifecycle_report().readonly_count, 1);

    let unloaded = runtime.submit_unload(
        crate::control::UnloadShardRequest { shard_id: 7 },
        RequestController { timeout_ms: 1000 },
    );
    let unloaded = wait_for_job(&runtime, unloaded.job_id);
    let Some(DataNodeTaskOutput::Unload(output)) = unloaded.output else {
        panic!("expected unload output");
    };
    assert!(output.status.ok, "{output:?}");
    assert_eq!(runtime.lifecycle_report().loaded_shard_count, 0);
}

#[test]
fn runtime_rejects_foreground_writes_during_lifecycle_transition() {
    let runtime = DataNodeRuntime::new_without_workers_for_test(TemporalEngine::default(), 8);
    let load = runtime.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 7,
        table_name: "tbl".to_string(),
        shard_uri: "local://tbl/7".to_string(),
        start_routing_bucket: 10,
        end_routing_bucket: 19,
        readonly: false,
        load_version: 42,
        local_node_id: Some(3),
    });
    assert!(load.status.ok, "{load:?}");
    let seed = runtime.execute(ExecuteRequest {
        shard_id: 7,
        command: Command::StringSet {
            key: "k".to_string(),
            value: b"v".to_vec(),
        },
    });
    assert!(seed.status.ok, "{seed:?}");

    record_lifecycle_state_inner(&runtime.inner, 7, "reloading", "reload", 43, None);

    let write = runtime.execute(ExecuteRequest {
        shard_id: 7,
        command: Command::StringSet {
            key: "k".to_string(),
            value: b"blocked".to_vec(),
        },
    });
    assert_eq!(write.status.code, "lifecycle_write_blocked");
    let checked = runtime.execute_checked(CheckedExecuteRequest {
        shard_id: 7,
        load_version: 42,
        command: Command::StringDelete {
            key: "k".to_string(),
        },
    });
    assert_eq!(checked.status.code, "lifecycle_write_blocked");
    let batch = runtime.batch_execute(BatchExecuteRequest {
        shard_id: 7,
        commands: vec![Command::HashSet {
            key: "h".to_string(),
            field: "f".to_string(),
            value: b"v".to_vec(),
        }],
    });
    assert_eq!(batch.status.code, "lifecycle_write_blocked");

    let read = runtime.execute(ExecuteRequest {
        shard_id: 7,
        command: Command::StringGet {
            key: "k".to_string(),
        },
    });
    assert!(read.status.ok, "{read:?}");
    assert_eq!(
        read.response,
        CommandResponse::Bytes {
            value: Some(b"v".to_vec())
        }
    );
}

#[test]
fn runtime_rejects_queued_foreground_write_during_lifecycle_transition() {
    let runtime = DataNodeRuntime::new_without_workers_for_test(TemporalEngine::default(), 8);
    let load = runtime.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 7,
        table_name: "tbl".to_string(),
        shard_uri: "local://tbl/7".to_string(),
        start_routing_bucket: 10,
        end_routing_bucket: 19,
        readonly: false,
        load_version: 42,
        local_node_id: Some(3),
    });
    assert!(load.status.ok, "{load:?}");
    record_lifecycle_state_inner(&runtime.inner, 7, "unloading", "unload", 42, None);
    let submitted = runtime.submit_execute(
        ExecuteRequest {
            shard_id: 7,
            command: Command::StringSet {
                key: "queued".to_string(),
                value: b"v".to_vec(),
            },
        },
        RequestController { timeout_ms: 1000 },
    );
    let task = runtime
        .inner
        .queue
        .lock()
        .expect("runtime queue lock poisoned")
        .pop_ready()
        .expect("queued write should be ready");
    assert_eq!(task.job_id, submitted.job_id);

    let output = execute_task(&runtime.inner, &task);
    let DataNodeTaskOutput::Execute(response) = output else {
        panic!("expected execute output");
    };
    assert_eq!(response.status.code, "lifecycle_write_blocked");
}

#[test]
fn runtime_dump_can_flush_only_selected_dirty_buckets() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let mut key_a = String::new();
    let mut key_b = String::new();
    let mut bucket_a = 0;
    for index in 0..128 {
        let key = format!("slot-key-{index}");
        let bucket = engine.routing_bucket_for_key(1, &key);
        if key_a.is_empty() {
            key_a = key;
            bucket_a = bucket;
        } else if bucket != bucket_a {
            key_b = key;
            break;
        }
    }
    assert!(!key_b.is_empty(), "test needs two distinct routing slots");
    let runtime = DataNodeRuntime::new(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 8,
        },
    );
    for key in [&key_a, &key_b] {
        let job = runtime.submit_execute(
            ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: key.to_string(),
                    value: key.as_bytes().to_vec(),
                },
            },
            RequestController { timeout_ms: 1000 },
        );
        assert!(wait_for_job(&runtime, job.job_id).status.ok);
    }
    assert!(
        runtime.engine().dirty_bucket_count(1) > 0,
        "CONTROL: the writes left no dirty bucket"
    );

    let dump = runtime.submit_dump(
        DumpShardRequest {
            shard_id: 1,
            selected_routing_buckets: vec![bucket_a],
        },
        RequestController { timeout_ms: 1000 },
    );
    let finished = wait_for_job(&runtime, dump.job_id);
    let Some(DataNodeTaskOutput::Dump(output)) = finished.output else {
        panic!("expected dump output");
    };
    assert!(output.status.ok);
    assert_eq!(
        output.bucket_dump_manifest.as_ref().unwrap().bucket_ids,
        vec![bucket_a]
    );
}

#[test]
fn previously_misclassified_writes_mark_shard_dirty() {
    // The data_node write classifier delegates to the engine's authoritative one, so writes it
    // used to omit (context / control-state change+fol / conditional
    // string) now correctly mark the shard dirty (and hit the lifecycle write gate). Regression:
    // a ControlStateSelectionSet -- previously classified READ here -- must mark the shard dirty.
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 8,
        },
    );
    let job = runtime.submit_execute(
        ExecuteRequest {
            shard_id: 1,
            command: Command::ControlStateSelectionSet {
                key: "k".to_string(),
                value: b"v".to_vec(),
                occur_time_ms: 1,
                ttl_ms: 0,
                selection_type: crate::types::ControlStateSelectionType::First,
            },
        },
        RequestController { timeout_ms: 1000 },
    );
    assert!(wait_for_job(&runtime, job.job_id).status.ok);
    assert_eq!(
        runtime.dirty_shards(),
        vec![1],
        "a control-state FOL write must be classified as a write and mark the shard dirty"
    );
}

#[test]
fn gc_does_not_clear_the_dirty_scheduling_tracker() {
    // GC (block/index reclaim) never touches the engine's dirty-bucket set -- a bucket leaves it
    // only via a completed dump/replay that clears its dirty flag. GC must not drop that state,
    // or the dump stage would stop selecting those still-undumped buckets.
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 8,
        },
    );
    let write = runtime.submit_execute(
        ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "k".to_string(),
                value: b"v".to_vec(),
            },
        },
        RequestController { timeout_ms: 1000 },
    );
    assert!(wait_for_job(&runtime, write.job_id).status.ok);
    assert_eq!(runtime.dirty_shards(), vec![1]);

    let gc = runtime.submit_gc(
        GcRequest {
            shard_id: 1,
            retain_wal_from_sequence: None,
            retain_index_log_from_sequence: None,
            retain_block_slabs_from_id: None,
            block_gc_delayed_destroy: false,
            block_gc_invalidate_removed_slabs_only: false,
            block_gc_max_destroy_slabs_per_round: 0,
            block_gc_max_destroy_physical_bytes_per_round: 0,
            block_gc_min_slab_garbage_basis_points: 0,
            block_gc_shared_store_cursors: Vec::new(),
            block_gc_raft_snapshot_refs: Vec::new(),
            block_gc_checkpoint_floor_slab_id: None,
            block_gc_raft_install_floor_slab_id: None,
            block_gc_max_scan_slabs_per_round: 0,
            block_gc_scan_after_slab_id: None,
            include_lifecycle_plan: false,
        },
        RequestController { timeout_ms: 1000 },
    );
    assert!(wait_for_job(&runtime, gc.job_id).status.ok);
    assert_eq!(
        runtime.dirty_shards(),
        vec![1],
        "GC must not clear the engine's dirty buckets (only a completed dump does)"
    );
}

#[test]
fn runtime_preflight_reports_dirty_backlog_and_queue_degradation() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 1,
            max_background_queue_depth: 1,
        },
    );
    // A real write leaves the shard dirty in the engine; that is what preflight reports.
    assert!(runtime
        .execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "dirty-key".to_string(),
                value: b"v".to_vec(),
            },
        })
        .status
        .ok);
    let first = runtime.submit_execute(
        ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "queued".to_string(),
                value: b"v".to_vec(),
            },
        },
        RequestController { timeout_ms: 1000 },
    );
    assert!(first.status.ok);
    let rejected = runtime.submit_execute(
        ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet {
                key: "queued".to_string(),
            },
        },
        RequestController { timeout_ms: 1000 },
    );
    assert_eq!(rejected.status.code, "queue_full");

    let preflight = runtime.preflight_report();

    assert!(!preflight.status.ok);
    assert!(preflight
        .degraded_reasons
        .contains(&"foreground_queue_full".to_string()));
    assert!(preflight
        .degraded_reasons
        .contains(&"rejected_requests".to_string()));
    assert_eq!(preflight.stats.queue_depth, 1);
    assert_eq!(preflight.queued_workers.len(), 1);
    assert_eq!(preflight.dirty_shards, vec![1]);
    assert_eq!(preflight.dirty_objects.len(), 1);
    assert_eq!(preflight.dirty_objects[0].shard_id, 1);
    assert!(preflight.dirty_objects[0].dirty_buckets > 0);
}

#[test]
fn runtime_builds_style_server_load_report() {
    let engine = TemporalEngine::default();
    assert!(
        engine
            .load_shard_with(crate::control::LoadShardRequest {
                shard_id: 7,
                table_name: "tbl".to_string(),
                shard_uri: "local://tbl/7".to_string(),
                start_routing_bucket: 10,
                end_routing_bucket: 19,
                readonly: false,
                load_version: 42,
                local_node_id: Some(3),
            })
            .status
            .ok
    );
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine.clone(),
        DataNodeRuntimeOptions {
            worker_threads: 4,
            max_queue_depth: 2,
            max_background_queue_depth: 1,
        },
    );
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 7,
                command: Command::StringSet {
                    key: "k".to_string(),
                    value: b"v".to_vec(),
                },
            })
            .status
            .ok
    );
    let queued = runtime.submit_execute(
        ExecuteRequest {
            shard_id: 7,
            command: Command::StringGet {
                key: "k".to_string(),
            },
        },
        RequestController { timeout_ms: 1000 },
    );
    assert!(queued.status.ok);

    let load = runtime.server_runtime_load();
    assert_eq!(load.queue_depth, 1);
    assert_eq!(load.queued_shard_count, 1);
    // The dirty figure is the engine's dirty routing-bucket count for the written shard.
    assert!(engine.dirty_bucket_count(7) > 0, "CONTROL: the write left no dirty bucket");
    assert_eq!(load.dirty_object_count as u64, engine.dirty_bucket_count(7));
    assert_eq!(load.last_meta_topology_version, 0);
    runtime.record_metaserver_heartbeat(&ServerHeartbeatResponse {
        status: Status::error("resource_frozen", "server frozen"),
        forbid_auto_register: true,
        topology_version: 99,
        server_state: "frozen".to_string(),
        cache_budgets: Vec::new(),
    });
    let preflight = runtime.preflight_report();
    assert_eq!(preflight.metaserver.last_topology_version, 99);
    assert_eq!(preflight.metaserver.last_server_state, "frozen");
    assert_eq!(preflight.metaserver.consecutive_failures, 1);
    assert!(preflight
        .degraded_reasons
        .contains(&"metaserver_heartbeat_failed".to_string()));
    assert!(preflight
        .degraded_reasons
        .contains(&"metaserver_forbid_auto_register".to_string()));
    let load = runtime.server_runtime_load();
    assert_eq!(load.last_meta_topology_version, 99);
    assert_eq!(load.meta_heartbeat_consecutive_failures, 1);
    assert!(load.meta_forbid_auto_register);
    runtime.record_metaserver_heartbeat(&ServerHeartbeatResponse {
        status: Status::ok(),
        forbid_auto_register: false,
        topology_version: 100,
        server_state: "normal".to_string(),
        cache_budgets: vec![ShardCacheBudget {
            shard_id: 7,
            table_id: 4,
            load_version: 2,
            raft_term: 3,
            bytes: 1_024,
        }],
    });
    let recovered = runtime.preflight_report();
    assert_eq!(recovered.metaserver.consecutive_failures, 0);
    assert_eq!(recovered.metaserver.last_topology_version, 100);
    assert_eq!(recovered.metaserver.cache_budgets[0].bytes, 1_024);
    runtime.record_metaserver_heartbeat(&ServerHeartbeatResponse {
        status: Status::error("heartbeat_failed", "lost metaserver"),
        forbid_auto_register: false,
        topology_version: 0,
        server_state: String::new(),
        cache_budgets: Vec::new(),
    });
    assert!(runtime.metaserver_heartbeat_report().cache_budgets.is_empty());
    assert_eq!(
        recovered.topology_validation.last_meta_topology_version,
        100
    );
    assert_eq!(recovered.topology_validation.loaded_shards, vec![7]);
    assert!(recovered.topology_validation.validation_limited);
    let topology = TableTopologyResponse {
        status: Status::ok(),
        table: Some(crate::meta::TableMetaInfo {
            table_id: 1,
            namespace: "ns".to_string(),
            table_name: "tbl".to_string(),
            state: crate::meta::MetaEntityState::Normal,
            topology_version: 100,
            first_shard_id: 7,
            shard_count: 1,
            replica_count: 1,
            partition_version: 0,
            serving_options: crate::meta::TableServingOptions::default(),
        }),
        shards: vec![crate::meta::TableShard {
            raft_route: None,
            load_version: 0,
            shard_id: 7,
            start_bucket: 10,
            end_bucket: 19,
            primary: Some("server-a".to_string()),
            replicas: vec!["server-a".to_string()],
            primary_endpoint: None,
            replica_endpoints: Vec::new(),
        }],
        unchanged: false,
    };
    let validated = runtime.validate_topology_against_metaserver("server-a", &[topology]);
    assert!(validated.validated_against_metaserver);
    assert!(!validated.validation_limited);
    assert_eq!(validated.authoritative_topology_version, 100);
    assert_eq!(validated.mismatch_count, 0);
    let mismatch_topology = TableTopologyResponse {
        status: Status::ok(),
        table: None,
        shards: vec![crate::meta::TableShard {
            raft_route: None,
            load_version: 0,
            shard_id: 7,
            start_bucket: 0,
            end_bucket: 9,
            primary: Some("server-b".to_string()),
            replicas: vec!["server-b".to_string()],
            primary_endpoint: None,
            replica_endpoints: Vec::new(),
        }],
        unchanged: false,
    };
    let mismatched = runtime.validate_topology_against_metaserver("server-a", &[mismatch_topology]);
    assert!(mismatched.mismatch_count >= 2);
    let shard_states = runtime.shard_serving_states();
    assert_eq!(shard_states.len(), 1);
    let shard = &shard_states[0];
    assert_eq!(shard.shard_id, 7);
    assert_eq!(shard.serving_state, "queued");
    assert_eq!(shard.worker_index, 0);
    assert_eq!(shard.worker_threads, 1);
    assert!(!shard.readonly);
    assert_eq!(shard.load_version, 42);
    assert_eq!(shard.table_name, "tbl");
    assert_eq!(shard.dirty_object_count, engine.dirty_bucket_count(7));
    assert!(shard.dirty_object_count > 0);
    assert_eq!(shard.wal_sequence, 1);
}

#[test]
fn runtime_storage_lifecycle_scheduler_runs_periodically() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 8,
        },
    );
    let job = runtime.submit_execute(
        ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "lifecycle-scheduler".to_string(),
                value: b"v".to_vec(),
            },
        },
        RequestController { timeout_ms: 1000 },
    );
    assert!(wait_for_job(&runtime, job.job_id).status.ok);
    let scheduler = runtime.start_storage_lifecycle_scheduler(
        Duration::from_millis(5),
        StorageLifecycleRequest {
            item_amplification_full_dump_ppm: 0,
            shard_id: 1,
            selected_dump_buckets: Vec::new(),
            max_dump_buckets_per_round: 0,
            max_dump_objects_per_round: 0,
            min_undumped_wal_records: 0,
            min_undumped_wal_bytes: 0,
            purge_delayed_destroy: false,
            purge_delayed_destroy_slab_ids: None,
            prune_bucket_dump_manifests: false,
            roll_forward_bucket_dump_installs: false,
            follower_replay_cursors: Vec::new(),
            block_gc_shared_store_cursors: Vec::new(),
            block_gc_raft_snapshot_refs: Vec::new(),
            block_gc_checkpoint_floor_slab_id: None,
            block_gc_raft_install_floor_slab_id: None,
            block_gc_delayed_destroy_grace_ms: 0,
            warm_cache: true,
        },
    );
    wait_until(Duration::from_secs(1), || {
        runtime.stats().storage_lifecycle_runs >= 1
    });
    scheduler.stop();
    assert!(runtime.stats().storage_lifecycle_runs >= 1);
}

#[test]
// shared-corpus: storage_dump_load_recovery storage_cache_refill;
fn runtime_storage_manager_loop_runs_style_pressure_stages() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine.clone(), 8);

    // Seal an underutilized slab with a live survivor. The open writer
    // slab is never a relocation victim, even with stale records.
    for generation in 0..8u8 {
        let write = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "manager-survivor".into(),
                value: vec![generation; 4096],
            },
        });
        assert!(write.status.ok);
    }
    engine.block_store().roll_slab_for_shard(1).unwrap();
    assert!(engine.block_store().pick_reclaim_victim(1,
        StorageManagerOptions::default().compaction_space_utility_threshold_basis_points,
    ).victim.is_some());

    for (key, value) in [
        ("manager-a", b"old".to_vec()),
        ("manager-a", b"new".to_vec()),
        ("manager-b", b"two".to_vec()),
    ] {
        let response = runtime.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: key.to_string(),
                value,
            },
        });
        assert!(response.status.ok, "{response:?}");
    }
    let ttl = runtime.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSetEx {
            key: "manager-ttl".to_string(),
            value: b"gone".to_vec(),
            ttl_ms: 1,
        },
    });
    assert!(ttl.status.ok, "{ttl:?}");
    let cached = runtime.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet {
            key: "manager-a".to_string(),
        },
    });
    assert!(cached.status.ok, "{cached:?}");
    std::thread::sleep(Duration::from_millis(2));

    let report = runtime.run_storage_manager_once(
        1,
        StorageManagerOptions {
            max_dump_buckets_per_round: 16,
            min_undumped_wal_records: 1,
            stale_block_slab_pressure: 1,
            reclaimable_physical_bytes_pressure: 1,
            ..StorageManagerOptions::default()
        },
    );

    assert!(report.status.ok, "{report:?}");
    for stage in [
        "prepare",
        "reclaim_wal",
        "expire",
        "reclaim_page",
        "reclaim_page_relocate",
        "reclaim_index",
        "reap_metrics",
    ] {
        assert!(
            report
                .executed_stages
                .iter()
                .any(|executed| executed == stage),
            "missing stage {stage}: {report:?}"
        );
    }
    assert!(report.pressure.dirty_bucket_count >= 1);
    assert!(report.pressure.undumped_wal_records >= 1);
    // Cache budget is a signal within eviction. Check the full decision
    // sequence so duplicates cannot conceal a missing phase.
    let decisions: Vec<_> = report.pressure_decisions.iter().map(|d| d.stage.as_str()).collect();
    assert_eq!(decisions, [
        "prepare", "reclaim_wal", "expire", "evict", "reclaim_page_relocate",
        "reclaim_page", "reclaim_index", "compact_pages", "reap_metrics",
    ]);
    for stage in [
        "prepare",
        "reclaim_wal",
        "expire",
        "reclaim_page",
        "reclaim_page_relocate",
        "reclaim_index",
        "reap_metrics",
    ] {
        let decision = report
            .pressure_decisions
            .iter()
            .find(|decision| decision.stage == stage)
            .unwrap_or_else(|| panic!("missing pressure decision {stage}: {report:?}"));
        assert!(decision.enabled, "{decision:?}");
        assert!(decision.executed, "{decision:?}");
        assert!(!decision.signals.is_empty(), "{decision:?}");
        assert!(decision.skip_reason.is_none(), "{decision:?}");
    }
    let reclaim_wal = report
        .pressure_decisions
        .iter()
        .find(|decision| decision.stage == "reclaim_wal")
        .unwrap();
    assert!(reclaim_wal.pressure_active, "{reclaim_wal:?}");
    assert!(reclaim_wal
        .signals
        .iter()
        .any(|signal| signal.name == "undumped_wal_records" && signal.over_threshold));
    assert!(reclaim_wal
        .trigger_reasons
        .iter()
        .any(|reason| reason == "undumped_wal_pressure"));
    let compact_blocks = report
        .pressure_decisions
        .iter()
        .find(|decision| decision.stage == "reclaim_page_relocate")
        .unwrap();
    assert!(compact_blocks
        .signals
        .iter()
        .any(|signal| signal.name == "reclaimable_physical_bytes"));
    let reclaim_index = report
        .pressure_decisions
        .iter()
        .find(|decision| decision.stage == "reclaim_index")
        .unwrap();
    // The stage's one input is its own log's length against the collection floor; manifest prune
    // and install roll-forward are the reclaim_wal stage's.
    assert!(reclaim_index
        .signals
        .iter()
        .any(|signal| signal.name == "index_log_bytes"));
    assert!(!reclaim_index
        .signals
        .iter()
        .any(|signal| signal.name == "manifest_prune_reasons"
            || signal.name == "install_roll_forward_reasons"));
    assert!(!report.lifecycle_plan.reclaim_candidates.is_empty());
    assert!(report.lifecycle_report.is_some());
    assert!(report.compaction_report.as_ref().unwrap().status.ok);
    assert!(report.gc_report.as_ref().unwrap().status.ok);
    assert!(report.expired_records_removed >= 1);
    assert!(runtime.dirty_objects().is_empty());

    let stats = runtime.stats();
    assert_eq!(stats.storage_manager_loops, 1);
    assert_eq!(stats.storage_manager_prepare_runs, 1);
    assert_eq!(stats.storage_manager_reclaim_wal_runs, 1);
    assert_eq!(stats.storage_manager_expire_runs, 1);
    assert_eq!(stats.storage_manager_reclaim_block_runs, 1);
    assert_eq!(stats.storage_manager_compact_runs, 1);
    assert_eq!(stats.storage_manager_index_gc_runs, 1);
}

/// THE RECLAIM_INDEX STAGE DUMPS ONLY FOR ITS OWN LOG, NEVER UNDER THE WRITE-AHEAD LOG'S GATE. With
/// the reclaim_wal stage capped at one bucket a round, the dirty buckets it leaves stay dirty for
/// its next round: the index stage, whose log is far below the forced floor, writes no dump. It
/// used to dump them all, uncapped, under the WAL gate, which made it a second, unbounded owner of
/// WAL-driven dumps that won the shared gate and starved the reclaim_wal stage. The reclaim_wal
/// stage still dumps (capped), and every skipped stage is counted under its reason. Both runs open
/// the WAL gate with a one-byte threshold: the shipped 128 MiB would keep every stage from
/// dumping, and nothing would be tested. Planted fault: giving the index stage the WAL gate back
/// makes it write the WAL-gated dump again, which turns this red.
#[test]
fn the_index_stage_counts_a_dump_under_the_reason_that_issued_it() {
    let run = |wal_stage_cap: usize| {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_for_test(engine.clone(), 8);
        for i in 0..32 {
            let response = runtime.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("reason-{i:02}"), value: vec![7; 16] },
            });
            assert!(response.status.ok, "{response:?}");
        }
        let report = runtime.run_storage_manager_once(1, StorageManagerOptions {
            max_dump_buckets_per_round: wal_stage_cap,
            min_undumped_wal_records: 1,
            min_undumped_wal_bytes: 1,
            ..StorageManagerOptions::default()
        });
        assert!(report.status.ok, "{report:?}");
        assert!(report.pressure.dirty_bucket_count >= 2, "the round must start with several dirty buckets");
        assert!(report.executed_stages.iter().any(|stage| stage == "reclaim_index"), "{report:?}");
        runtime.stats()
    };

    // The reclaim_index stage asks for no dump at all; a debug assertion in the stage fails the
    // round if one is written anyway, so these rounds prove it with the stage running.
    let capped = run(1);
    assert_eq!(capped.storage_manager_reclaim_wal_runs, 1,
               "control: the reclaim_wal stage saw the gate open and dumped");
    let metrics = crate::data_node::data_node_storage_lifecycle_metrics(&capped);
    for retired in ["storage_manager_index_dump_wal_gate_count", "storage_manager_index_dump_forced_index_log_count"] {
        assert!(!metrics.contains_key(retired), "{retired} counts dumps the index stage no longer writes");
    }
    assert_eq!(
        capped.storage_manager_stage_skip_reasons.values().sum::<u64>(),
        capped.storage_manager_stage_skips,
        "every skipped stage is counted under a reason: {:?}",
        capped.storage_manager_stage_skip_reasons
    );

    let uncapped = run(4096);
    assert!(uncapped.storage_manager_reclaim_wal_runs >= 1, "control: the uncapped reclaim_wal stage dumped");
}

/// PLANT for the guard below: the dump gate's old count, which read the bytes AFTER the oldest
/// claim's record and the records since the manifest's stamp only. A capped dump stamps the current
/// WAL sequence and puts a byte mark there, so once the only dirty bucket left is the one holding
/// the newest write, both arms read 0 and `dump_gate_delays` holds it with nothing else to write.
/// Under that count the same rounds must leave a bucket dirty; if they drain, the guard below is
/// not exercising the count at all.
#[test]
fn under_the_exclusive_count_the_last_dirty_bucket_is_held_for_good() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine.clone(), 8);
    for i in 0..32 {
        let response = runtime.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("reason-{i:02}"), value: vec![7; 16] },
        });
        assert!(response.status.ok, "{response:?}");
    }
    let options = || StorageManagerOptions {
        max_dump_buckets_per_round: 1,
        min_undumped_wal_records: 1,
        min_undumped_wal_bytes: 1,
        ..StorageManagerOptions::default()
    };
    let _plant = crate::engine::PlantExclusiveClaimCount::on();
    let mut report = runtime.run_storage_manager_once(1, options());
    let start = report.pressure.dirty_bucket_count;
    assert!(start >= 4, "the first round must start with several dirty buckets: {start}");
    let mut dirty = vec![start];
    for _ in 0..(start * 2 + 8) {
        report = runtime.run_storage_manager_once(1, options());
        dirty.push(report.pressure.dirty_bucket_count);
        if report.pressure.dirty_bucket_count == 0 {
            break;
        }
    }
    assert_eq!(
        dirty.last().copied(),
        Some(1),
        "under the exclusive count the newest write's bucket must stay dirty: {dirty:?}"
    );
}

/// A dirty set the WAL gate releases is dumped by the capped stages, a bounded number of buckets a
/// round, and never by the reclaim_index stage, which no longer dumps at all (every dump is the
/// capped reclaim_wal stage's, including the one the index log forces). Its WAL-gated dump used to share
/// the WAL-bytes gate with reclaim_wal, and being uncapped it took the whole dirty set first: a
/// long run showed reclaim_wal at zero rounds while every dump came from the index stage.
///
/// The gate is opened at one byte and one record so the dirty set is released at all; the shipped
/// 128 MiB would hold every stage back and the assertions would pass with nothing dumped. The
/// rounds run until nothing is dirty, so the test also proves the capped stages finish the work
/// the index stage no longer does.
///
/// It is also the guard on the dump gate's count. The last bucket left holds the newest write, and
/// it is released only because the gate counts the oldest claim's own record and counts records
/// from that claim; the plant above restores the old count and holds that bucket for good.
#[test]
fn a_wal_gated_dirty_set_dumps_from_the_capped_stages_and_never_from_reclaim_index() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine.clone(), 8);
    for i in 0..32 {
        let response = runtime.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("reason-{i:02}"), value: vec![7; 16] },
        });
        assert!(response.status.ok, "{response:?}");
    }
    let options = || StorageManagerOptions {
        max_dump_buckets_per_round: 1,
        min_undumped_wal_records: 1,
        min_undumped_wal_bytes: 1,
        ..StorageManagerOptions::default()
    };
    let mut report = runtime.run_storage_manager_once(1, options());
    let start = report.pressure.dirty_bucket_count;
    assert!(start >= 4, "the first round must start with several dirty buckets: {start}");
    // `pressure` is read at the START of a round, so round N's report shows what round N-1 left.
    let mut dirty = vec![start];
    for round in 0..(start * 2 + 8) {
        // Each round runs the reclaim_index stage, whose debug assertion fails the round if it
        // writes a dump.
        assert!(report.status.ok, "round {round}: {report:?}");
        report = runtime.run_storage_manager_once(1, options());
        dirty.push(report.pressure.dirty_bucket_count);
        if report.pressure.dirty_bucket_count == 0 {
            break;
        }
    }
    assert_eq!(dirty.last().copied(), Some(0), "the capped stages must drain the dirty set: {dirty:?}");
    // Bounded: no new writes, so the set only shrinks, and by at most two capped buckets per round.
    for pair in dirty.windows(2) {
        assert!(pair[1] <= pair[0] && pair[0] - pair[1] <= 2,
                "a round dumped more than the two capped stages allow: {dirty:?}");
    }
    let stats = runtime.stats();
    assert!(stats.storage_manager_reclaim_wal_runs >= 1, "reclaim_wal must have run: {dirty:?}");
}
#[test]
// shared-corpus: storage_manager_pressure_scale_evidence;
fn runtime_storage_manager_scale_repeats_style_pressure_stages() {
    let dir = tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        512,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(17);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine, 8);
    let mut reports = Vec::new();

    for round in 0..4 {
        // Give the collector a sealed slab with both live and stale bytes.
        for generation in 0..64u8 {
            let response = runtime.execute(ExecuteRequest {
                shard_id: 17,
                command: Command::StringSet {
                    key: format!("manager-survivor-{round}"),
                    value: vec![generation; 4096],
                },
            });
            assert!(response.status.ok);
        }
        runtime.engine().block_store().roll_slab_for_shard(17).unwrap();
        let pick = runtime.engine().block_store().pick_reclaim_victim(17,
            StorageManagerOptions::default().compaction_space_utility_threshold_basis_points,
        );
        assert!(pick.victim.is_some(), "round {round}, {pick:?}");
        for key_index in 0..16 {
            let key = format!("manager-scale-{round}-{key_index}");
            let first = runtime.execute(ExecuteRequest {
                shard_id: 17,
                command: Command::StringSet {
                    key: key.clone(),
                    value: vec![round as u8; 128 + key_index],
                },
            });
            assert!(first.status.ok, "{first:?}");
            let second = runtime.execute(ExecuteRequest {
                shard_id: 17,
                command: Command::StringSet {
                    key: key.clone(),
                    value: vec![(round + 1) as u8; 192 + key_index],
                },
            });
            assert!(second.status.ok, "{second:?}");
            let cached = runtime.execute(ExecuteRequest {
                shard_id: 17,
                command: Command::StringGet { key },
            });
            assert!(cached.status.ok, "{cached:?}");
        }
        let ttl_key = format!("manager-scale-ttl-{round}");
        let ttl = runtime.execute(ExecuteRequest {
            shard_id: 17,
            command: Command::StringSetEx {
                key: ttl_key,
                value: b"expire-me".repeat(16),
                ttl_ms: 1,
            },
        });
        assert!(ttl.status.ok, "{ttl:?}");
        std::thread::sleep(Duration::from_millis(3));

        let report = runtime.run_storage_manager_once(
            17,
            StorageManagerOptions {
                max_dump_buckets_per_round: 64,
                min_undumped_wal_records: 1,
                stale_block_slab_pressure: 1,
                reclaimable_physical_bytes_pressure: 1,
                ..StorageManagerOptions::default()
            },
        );
        assert!(report.status.ok, "{report:?}");
        reports.push(report);
    }

    let required_stages = [
        "prepare",
        "reclaim_wal",
        "expire",
        "reclaim_page",
        // Slab emptying is slab collection's, and reports its own decision.
        "reclaim_page_relocate",
        "reclaim_index",
        "reap_metrics",
    ];
    for report in &reports {
        for stage in required_stages {
            assert!(
                report
                    .pressure_decisions
                    .iter()
                    .any(|decision| decision.stage == stage
                        && decision.enabled
                        && decision.executed
                        && !decision.signals.is_empty()),
                "missing executed pressure decision {stage}: {report:?}"
            );
        }
        assert!(report.pressure.dirty_bucket_count >= 1, "{report:?}");
        assert!(report.pressure.undumped_wal_records >= 1, "{report:?}");
        assert!(report.lifecycle_report.is_some(), "{report:?}");
        assert!(
            report.gc_report.as_ref().is_some_and(|gc| gc.status.ok),
            "{report:?}"
        );
        assert!(
            report
                .compaction_report
                .as_ref()
                .is_some_and(|compaction| compaction.status.ok),
            "{report:?}"
        );
    }

    assert!(reports
        .iter()
        .any(|report| report.expired_records_removed >= 1));
    assert!(reports.iter().any(|report| {
        report
            .pressure_decisions
            .iter()
            .any(|decision| decision.stage == "reclaim_page_relocate" && decision.pressure_active)
    }));
    assert!(runtime.dirty_objects().is_empty());

    let stats = runtime.stats();
    assert_eq!(stats.storage_manager_loops, reports.len() as u64);
    assert_eq!(stats.storage_manager_prepare_runs, reports.len() as u64);
    assert_eq!(
        stats.storage_manager_reclaim_wal_runs,
        reports.len() as u64
    );
    assert_eq!(stats.storage_manager_expire_runs, reports.len() as u64);
    assert_eq!(
        stats.storage_manager_reclaim_block_runs,
        reports.len() as u64
    );
    assert_eq!(stats.storage_manager_compact_runs, reports.len() as u64);
    assert_eq!(stats.storage_manager_index_gc_runs, reports.len() as u64);
}

/// The all-shards loop visits EVERY loaded shard, and picks up one loaded after it started.
///
/// The per-shard scheduler beside this one has to be told which shard it serves, which is why
/// nothing in the server ever started one -- a server does not know its shards up front. This
/// asks the engine each tick, so the thing worth asserting is not that it ran, but that it
/// reached a shard nobody named when it was started.
///
/// Asserted through the SHARD ID the last round recorded, not through a loop counter. The first
/// version of this counted `storage_manager_loops` and waited for it to climb, which at a 5 ms
/// interval it does whatever the loop visits -- so it measured the clock, and BOTH mutations
/// (visit only the first shard; snapshot the shard list at startup) passed it. A count per tick
/// cannot see which shard a tick chose. The report's shard id can.
#[test]
fn the_all_shards_scheduler_reaches_a_shard_loaded_after_it_started() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new(
        engine.clone(),
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 8,
        },
    );
    let response = runtime.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "all-shards-1".to_string(),
            value: b"v".to_vec(),
        },
    });
    assert!(response.status.ok, "{response:?}");

    let scheduler = runtime.start_storage_manager_scheduler_for_all_shards(
        Duration::from_millis(5),
        StorageManagerOptions::default(),
    );
    wait_until(Duration::from_secs(2), || {
        runtime.stats().storage_manager_last_shard_id == Some(1)
    });
    assert_eq!(
        runtime.stats().storage_manager_last_shard_id,
        Some(1),
        "the loop never ran for the shard it started with"
    );

    // A shard the scheduler was never told about, loaded while it is already running.
    engine.load_shard(2);
    let response = runtime.execute(ExecuteRequest {
        shard_id: 2,
        command: Command::StringSet {
            key: "all-shards-2".to_string(),
            value: b"v".to_vec(),
        },
    });
    assert!(response.status.ok, "{response:?}");
    assert!(
        engine.loaded_shard_ids().contains(&2),
        "the engine must be holding the second shard for this to prove anything"
    );

    // The report has to name shard 2 at some point, which only happens if a tick chose it.
    wait_until(Duration::from_secs(5), || {
        runtime.stats().storage_manager_last_shard_id == Some(2)
    });
    let reached = runtime.stats().storage_manager_last_shard_id;
    scheduler.stop();
    assert_eq!(
        reached,
        Some(2),
        "the loop never reached the shard loaded after it started; last report was for {reached:?}"
    );
}

#[test]
// rust-internal: validates periodic runtime scheduling for the storage-manager loop
fn runtime_storage_manager_scheduler_runs_continuous_loop() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 8,
        },
    );
    let response = runtime.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "manager-scheduler".to_string(),
            value: b"v".to_vec(),
        },
    });
    assert!(response.status.ok, "{response:?}");

    let scheduler = runtime.start_storage_manager_scheduler(
        Duration::from_millis(5),
        1,
        StorageManagerOptions::default(),
    );
    wait_until(Duration::from_secs(1), || {
        runtime.stats().storage_manager_loops >= 1
    });
    scheduler.stop();
    assert!(runtime.stats().storage_manager_loops >= 1);
}

#[test]
fn runtime_expiry_sweep_scheduler_removes_expired_records() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new(
        engine.clone(),
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 8,
        },
    );
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSetEx {
                    key: "ttl".to_string(),
                    value: b"gone".to_vec(),
                    ttl_ms: 1,
                },
            })
            .status
            .ok
    );
    let scheduler = runtime.start_expiry_sweep_scheduler(Duration::from_millis(5));
    wait_until(Duration::from_secs(1), || {
        runtime.stats().expired_records_removed >= 1
    });
    scheduler.stop();
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: "ttl".to_string()
                },
            })
            .response,
        CommandResponse::Bytes { value: None }
    );
    assert!(runtime.stats().expiry_sweeps >= 1);
}

#[test]
fn runtime_rejects_when_queue_is_full() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 1,
            max_background_queue_depth: 1,
        },
    );
    let _first = runtime.submit_execute(
        ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "a".to_string(),
                value: b"1".to_vec(),
            },
        },
        RequestController { timeout_ms: 1000 },
    );
    let rejected = runtime.submit_execute(
        ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "b".to_string(),
                value: b"2".to_vec(),
            },
        },
        RequestController { timeout_ms: 1000 },
    );
    if !rejected.status.ok {
        assert_eq!(rejected.status.code, "queue_full");
    }
}

#[test]
fn runtime_cancel_reports_not_found_and_already_finished_jobs() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new(engine, DataNodeRuntimeOptions::default());

    assert_eq!(runtime.cancel_job(42).status.code, "job_not_found");

    let submitted = runtime.submit_execute(
        ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "k".to_string(),
                value: b"v".to_vec(),
            },
        },
        RequestController { timeout_ms: 1000 },
    );
    let finished = wait_for_job(&runtime, submitted.job_id);
    assert!(finished.status.ok);
    assert_eq!(
        runtime.cancel_job(submitted.job_id).status.code,
        "job_already_finished"
    );
}

#[test]
fn runtime_compaction_rewrites_live_blocks_and_reports_stale_slabs() {
    let _physical = crate::engine::value_once_in_test(false);
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for (key, value) in [
        ("a", b"old".to_vec()),
        ("a", b"one".to_vec()),
        ("b", b"two".to_vec()),
    ] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: key.to_string(),
                value,
            },
        });
        assert!(response.status.ok);
    }
    let original_slabs = engine.live_block_slab_ids(1);
    assert_eq!(original_slabs.len(), 1);
    let source_slab = original_slabs[0];
    // The sliced pass drains sealed sources into the current writer.
    let roll = engine.block_store().roll_slab_for_shard(1).unwrap();
    assert_eq!(roll.previous_block_slab_id, source_slab);

    let runtime = DataNodeRuntime::new(
        engine.clone(),
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 8,
        },
    );
    let submitted = runtime.submit_compaction(
        CompactionRequest { shard_id: 1 },
        RequestController { timeout_ms: 1000 },
    );
    assert!(submitted.status.ok, "{submitted:?}");
    let finished = wait_for_job(&runtime, submitted.job_id);
    let Some(DataNodeTaskOutput::Compact(output)) = finished.output else {
        panic!("expected compaction output");
    };
    assert!(output.status.ok);
    assert_eq!(output.compacted_objects, 2);
    // The task itself did not roll the writer.
    assert_eq!(output.previous_block_slab_id, 0);
    assert_eq!(output.compacted_block_slab_id, roll.new_block_slab_id);
    assert!(output.compacted_block_slab_id > source_slab);
    assert_eq!(output.stale_block_slab_ids, vec![source_slab]);
    assert_eq!(output.before.total_block_count, 3);
    assert_eq!(output.before.live_block_refs, 2);
    assert_eq!(output.before.stale_block_estimate, 1);
    assert_eq!(output.before.live_ref_density_basis_points, 6_666);
    assert_eq!(output.after.total_block_count, 2);
    assert_eq!(output.after.live_block_refs, 2);
    assert_eq!(output.after.stale_block_estimate, 0);
    assert_eq!(output.after.live_ref_density_basis_points, 10_000);
    assert_eq!(engine.live_block_slab_ids(1), vec![output.compacted_block_slab_id]);
    let destination = engine.block_store().slab_descriptors().into_iter()
        .find(|slab| slab.block_slab_id == output.compacted_block_slab_id)
        .expect("compaction destination must be catalogued");
    assert_eq!(destination.owner_shard_id, Some(1));
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: "a".to_string()
                },
            })
            .response,
        CommandResponse::Bytes {
            value: Some(b"one".to_vec())
        }
    );
}

#[test]
fn runtime_gc_reclaims_log_tails_and_reports_counts() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for key in ["a", "b", "c"] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: key.to_string(),
                value: key.as_bytes().to_vec(),
            },
        });
        assert!(response.status.ok);
    }
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: "a".to_string()
                },
            })
            .response,
        CommandResponse::Bytes {
            value: Some(b"a".to_vec())
        }
    );
    let serving_slabs = engine.live_block_slab_ids(1);
    assert_eq!(serving_slabs.len(), 1);
    let blocks = engine.block_store();
    let stale = blocks.append_block_of_object_for_shard(99, b"old", None, None, 0).unwrap();
    let roll = blocks.roll_slab_for_shard(99).unwrap();
    assert_eq!(roll.previous_block_slab_id, stale.block_slab_id());
    let retained = blocks.append_block_of_object_for_shard(99, b"new", None, None, 1).unwrap();
    assert_eq!(retained.block_slab_id(), roll.new_block_slab_id);
    assert!(!serving_slabs.contains(&stale.block_slab_id()));
    let mut expected_slabs = blocks.slab_ids().unwrap();
    assert!(expected_slabs.contains(&stale.block_slab_id()));
    expected_slabs.retain(|id| *id != stale.block_slab_id());
    let index_sequence_before_gc = engine.index_log_store().stats(1).last_sequence;
    let index_records_before_gc = engine.index_log_store()
        .scan(1, 0, u64::MAX, u64::MAX).expect("read the pre-GC Index prefix");
    assert!(index_sequence_before_gc >= 3);

    let runtime = DataNodeRuntime::new(
        engine.clone(),
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 8,
        },
    );
    let submitted = runtime.submit_gc(
        GcRequest {
            shard_id: 1,
            retain_wal_from_sequence: Some(3),
            retain_index_log_from_sequence: Some(2),
            retain_block_slabs_from_id: Some(roll.new_block_slab_id),
            block_gc_delayed_destroy: false,
            block_gc_invalidate_removed_slabs_only: false,
            block_gc_max_destroy_slabs_per_round: 0,
            block_gc_max_destroy_physical_bytes_per_round: 0,
            block_gc_min_slab_garbage_basis_points: 0,
            block_gc_shared_store_cursors: Vec::new(),
            block_gc_raft_snapshot_refs: Vec::new(),
            block_gc_checkpoint_floor_slab_id: None,
            block_gc_raft_install_floor_slab_id: None,
            block_gc_max_scan_slabs_per_round: 0,
            block_gc_scan_after_slab_id: None,
            include_lifecycle_plan: false,
        },
        RequestController { timeout_ms: 1000 },
    );
    let finished = wait_for_job(&runtime, submitted.job_id);
    let Some(DataNodeTaskOutput::Gc(output)) = finished.output else {
        panic!("expected gc output");
    };
    assert!(output.status.ok);
    // NO CACHE ENTRY GOES. A collection drops nothing from a cache: the block the `StringGet`
    // above read is a block, keyed by an address no rewrite reuses, and the engine cache holds
    // only resident values. KEPT EXACT, so a collection that starts dropping entries again fails.
    assert_eq!(output.cache_entries_removed, 0);
    assert_eq!(output.cache_disk_bytes_removed, 0);
    // NO WAL RECORD GOES. The three writes above register their blocks against the log, and a
    // truncation takes the retention floor from those registrations. This used to expect 2
    // records removed, because the /gc path truncated against whatever floor was last stored --
    // nothing here -- and freed records that live registrations still pointed into.
    assert_eq!(output.wal_records_removed, 0);
    // NO INDEX-LOG RECORD GOES EITHER. This shard has never dumped, so nothing durable proves any
    // index-log record replaceable: the log is the only record of where these values live. This
    // used to expect 1 removed, because an operator reclaim on a never-dumped shard was trusted
    // rather than proven; it is now clamped to keep everything, and says so.
    assert_eq!(output.index_log_records_removed, 0);
    assert!(output.index_log_gc_clamped_by_durable_index, "{output:?}");
    assert_eq!(output.block_slabs_removed, 1);
    assert!(output.block_slabs_removed_physical_bytes > 0);
    assert!(output.block_slabs_retained_physical_bytes > 0);
    assert_eq!(output.block_slabs_retained_live, 1);
    assert!(output.block_slabs_retained_live_physical_bytes > 0);
    assert_eq!(engine.write_ahead_log_store().stats(1).last_sequence, 3);
    // Retirement publishes the pending and completed physical namespace.
    // Check the original bytes and both metadata frames independently.
    assert_eq!(engine.index_log_store().stats(1).last_sequence, index_sequence_before_gc + 2);
    let after = engine.index_log_store().scan(1, 0, u64::MAX, u64::MAX)
        .expect("read the retained Index prefix");
    assert!(after.starts_with(&index_records_before_gc));
    let suffix = &after[index_records_before_gc.len()..];
    assert_eq!(suffix.len(), 2);
    let mut namespaces = Vec::new();
    for (i, (_, raw)) in suffix.iter().enumerate() {
        let payload = crate::log_framing::decode_line(raw).unwrap();
        let record: crate::index_log::IndexDeltaRecord = crate::index_log::decode_index_payload(payload).unwrap();
        assert_eq!(record.shard_id, 1);
        assert_eq!(record.sequence, index_sequence_before_gc + 1 + i as u64);
        assert!(record.items.is_empty() && record.key_states.is_empty()
            && record.relocated_from.is_empty() && record.relocated_elements.is_empty());
        assert_eq!(record.applied_wal_sequence, None);
        let meta = record.meta.unwrap();
        assert_eq!((meta.dumped_wal_sequence, meta.dumped_index_sequence), (0, 0));
        assert!(!meta.physical_namespace.is_empty());
        namespaces.push(meta.physical_namespace);
    }
    assert_ne!(namespaces[0], namespaces[1]);
    assert_eq!(blocks.slab_ids().unwrap(), expected_slabs);
    assert_eq!(blocks.read(&retained).unwrap(), b"new");
    assert_eq!(engine.live_block_slab_ids(1), serving_slabs);
    assert_eq!(engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet { key: "a".to_string() },
    }).response, CommandResponse::Bytes { value: Some(b"a".to_vec()) });
}

#[test]
fn operator_gc_retains_slabs_referenced_by_dump_manifest() {
    // The /gc operator RPC must not delete a block slab a durable bucket-dump manifest still
    // references, even when retain_block_slabs_from_id would sweep it and it is no longer in
    // the resident live set. Deleting it makes the manifest uninstallable and loses data on
    // a lagging follower's replay / snapshot-install. The gated storage-manager cycle blocks
    // this via storage_block_gc_dependency_plan; the operator path must mirror the guard.
    const SHARD: ShardId = 1;
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(SHARD);
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::StringSet {
            key: "gc-key".to_string(),
            value: b"v1".to_vec(),
        },
    });
    assert!(response.status.ok, "initial write failed: {response:?}");
    let original_slabs = engine.live_block_slab_ids(SHARD);
    assert_eq!(original_slabs.len(), 1, "v1 must have one owned slab");
    // The manifest must capture the owned slab that actually holds v1.
    let manifest = engine.create_bucket_dump_manifest(SHARD, Vec::new()).unwrap();
    assert!(
        !manifest.block_slab_ids.is_empty(),
        "dump manifest should reference the slab holding v1"
    );
    assert_eq!(manifest.block_slab_ids, original_slabs);
    // Roll the same shard's writer before overwriting so the manifest alone pins v1.
    let roll = engine.block_store().roll_slab_for_shard(SHARD).unwrap();
    assert_eq!(roll.previous_block_slab_id, original_slabs[0]);
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::StringSet {
            key: "gc-key".to_string(),
            value: b"v2".to_vec(),
        },
    });
    assert!(response.status.ok, "overwrite failed: {response:?}");
    let live = engine.live_block_slab_ids(SHARD);
    assert_eq!(live, vec![roll.new_block_slab_id]);
    assert!(
        !manifest.block_slab_ids.iter().any(|s| live.contains(s)),
        "manifest slab must be stale (not live) to exercise the guard; live={live:?}"
    );

    let runtime = DataNodeRuntime::new(
        engine.clone(),
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 8,
        },
    );
    // Aggressive operator sweep that would delete the stale manifest slab.
    let submitted = runtime.submit_gc(
        GcRequest {
            shard_id: SHARD,
            retain_wal_from_sequence: None,
            retain_index_log_from_sequence: None,
            retain_block_slabs_from_id: Some(u64::MAX),
            block_gc_delayed_destroy: false,
            block_gc_invalidate_removed_slabs_only: false,
            block_gc_max_destroy_slabs_per_round: 0,
            block_gc_max_destroy_physical_bytes_per_round: 0,
            block_gc_min_slab_garbage_basis_points: 0,
            block_gc_shared_store_cursors: Vec::new(),
            block_gc_raft_snapshot_refs: Vec::new(),
            block_gc_checkpoint_floor_slab_id: None,
            block_gc_raft_install_floor_slab_id: None,
            block_gc_max_scan_slabs_per_round: 0,
            block_gc_scan_after_slab_id: None,
            include_lifecycle_plan: false,
        },
        RequestController { timeout_ms: 1000 },
    );
    let finished = wait_for_job(&runtime, submitted.job_id);
    let Some(DataNodeTaskOutput::Gc(output)) = finished.output else {
        panic!("expected gc output");
    };
    assert!(output.status.ok, "{:?}", output.status);
    let remaining = engine.block_store().slab_ids().unwrap();
    for slab in &manifest.block_slab_ids {
        assert!(
            remaining.contains(slab),
            "operator /gc deleted slab {slab} still referenced by a dump manifest \
             (remaining={remaining:?})"
        );
    }
}

#[test]
fn runtime_cancels_queued_job_before_worker_executes_it() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine, 8);

    let submitted = runtime.submit_execute(
        ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "queued".to_string(),
                value: b"v".to_vec(),
            },
        },
        RequestController { timeout_ms: 1000 },
    );
    let canceled = runtime.cancel_job(submitted.job_id);
    assert_eq!(canceled.status.code, "job_canceled");
    assert_eq!(runtime.stats().canceled_total, 1);
    assert_eq!(runtime.stats().queue_depth, 0);
}

#[test]
fn runtime_cancels_queued_lifecycle_job_before_execution() {
    let runtime = DataNodeRuntime::new_without_workers_for_test(TemporalEngine::default(), 8);

    let submitted = runtime.submit_load(
        crate::control::LoadShardRequest {
            shard_id: 7,
            table_name: "tbl".to_string(),
            shard_uri: "local://tbl/7".to_string(),
            start_routing_bucket: 10,
            end_routing_bucket: 19,
            readonly: false,
            load_version: 42,
            local_node_id: Some(3),
        },
        RequestController { timeout_ms: 1000 },
    );
    assert!(submitted.status.ok, "{submitted:?}");

    let canceled = runtime.cancel_job(submitted.job_id);
    assert_eq!(canceled.status.code, "job_canceled");
    assert_eq!(canceled.kind, DataNodeTaskKind::Load);
    assert_eq!(runtime.stats().canceled_total, 1);
    assert_eq!(runtime.stats().queue_depth, 0);
    assert_eq!(runtime.lifecycle_report().loaded_shard_count, 0);
}

#[test]
fn runtime_marks_inflight_cancellation_requested_before_worker_finishes() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine, 8);

    let submitted = runtime.submit_dump(
        DumpShardRequest {
            shard_id: 1,
            selected_routing_buckets: Vec::new(),
        },
        RequestController { timeout_ms: 1000 },
    );
    let task = runtime
        .inner
        .queue
        .lock()
        .expect("runtime queue lock poisoned")
        .pop_ready()
        .expect("task should be marked running");
    assert_eq!(task.job_id, submitted.job_id);

    let cancel_requested = runtime.cancel_job(submitted.job_id);
    assert_eq!(cancel_requested.status.code, "job_cancel_requested");
    assert_eq!(
        runtime.job_status(submitted.job_id).unwrap().status.code,
        "job_cancel_requested"
    );
    assert_eq!(runtime.stats().canceled_total, 0);

    let output = execute_task(&runtime.inner, &task);
    let DataNodeTaskOutput::Dump(response) = output else {
        panic!("expected dump output");
    };
    assert_eq!(response.status.code, "job_canceled");
    assert!(take_canceled(&runtime.inner, submitted.job_id));
}

#[test]
fn runtime_honors_inflight_cancellation_before_dump_side_effects() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "dirty".to_string(),
            value: b"v".to_vec(),
        },
    });
    assert!(response.status.ok);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine, 8);
    assert_eq!(runtime.dirty_shards(), vec![1], "CONTROL: the write left shard 1 clean");
    let task = QueuedTask {
        job_id: 99,
        kind: DataNodeTaskKind::Dump,
        deadline: Instant::now() + Duration::from_secs(60),
        submitted_at_ms: now_ms(),
        request: TaskRequest::Dump(DumpShardRequest {
            shard_id: 1,
            selected_routing_buckets: Vec::new(),
        }),
    };
    runtime
        .inner
        .canceled
        .lock()
        .expect("runtime cancellation lock poisoned")
        .insert(task.job_id);

    let output = execute_task(&runtime.inner, &task);
    let DataNodeTaskOutput::Dump(response) = output else {
        panic!("expected dump output");
    };
    assert_eq!(response.status.code, "job_canceled");
    assert_eq!(response.shard_id, 1);
    assert_eq!(runtime.dirty_objects().len(), 1);
}


/// AN OPERATOR RECLAIM ON A SHARD WITH NO PROVEN FRONTIER REMOVES NOTHING. The shard has never
/// dumped, so nothing durable could replace a log record. A delete is a write-ahead record with no
/// block registration, so the retention floor does not hold it: only the frontier clamp keeps it.
/// Asking to retain from the end of both logs must leave every record of both, and say it was
/// clamped rather than report a smaller reclaim that succeeded.
#[test]
fn an_operator_reclaim_without_a_durable_frontier_keeps_both_logs() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for key in ["kept-a", "kept-b", "kept-c"] {
        assert!(engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: key.to_string(), value: key.as_bytes().to_vec() },
            })
            .status
            .ok);
    }
    assert!(engine
        .execute(ExecuteRequest {
            shard_id: 1,
            command: Command::CommonDelete { key: "kept-b".to_string() },
        })
        .status
        .ok);
    let wal_before = engine.write_ahead_log_store().scan(1, 0, u64::MAX, u64::MAX).unwrap();
    assert!(wal_before.len() >= 4, "the writes and the delete are in the log: {}", wal_before.len());
    let index_log_last = engine.index_log_store().stats(1).last_sequence;

    let runtime = DataNodeRuntime::new(
        engine.clone(),
        DataNodeRuntimeOptions { worker_threads: 1, max_queue_depth: 8, max_background_queue_depth: 8 },
    );
    let submitted = runtime.submit_gc(
        GcRequest {
            shard_id: 1,
            retain_wal_from_sequence: Some(u64::MAX),
            retain_index_log_from_sequence: Some(u64::MAX),
            retain_block_slabs_from_id: None,
            block_gc_delayed_destroy: false,
            block_gc_invalidate_removed_slabs_only: true,
            block_gc_max_destroy_slabs_per_round: 0,
            block_gc_max_destroy_physical_bytes_per_round: 0,
            block_gc_min_slab_garbage_basis_points: 0,
            block_gc_shared_store_cursors: Vec::new(),
            block_gc_raft_snapshot_refs: Vec::new(),
            block_gc_checkpoint_floor_slab_id: None,
            block_gc_raft_install_floor_slab_id: None,
            block_gc_max_scan_slabs_per_round: 0,
            block_gc_scan_after_slab_id: None,
            include_lifecycle_plan: false,
        },
        RequestController { timeout_ms: 1000 },
    );
    let finished = wait_for_job(&runtime, submitted.job_id);
    let Some(DataNodeTaskOutput::Gc(output)) = finished.output else {
        panic!("expected gc output");
    };
    assert!(output.status.ok, "{output:?}");
    assert!(!output.gc_durable_index_backed, "a never-dumped shard proves nothing: {output:?}");
    assert_eq!(output.wal_records_removed, 0, "{output:?}");
    assert_eq!(output.index_log_records_removed, 0, "{output:?}");
    assert!(output.wal_gc_clamped_by_durable_index, "{output:?}");
    assert!(output.index_log_gc_clamped_by_durable_index, "{output:?}");
    assert_eq!(
        engine.write_ahead_log_store().scan(1, 0, u64::MAX, u64::MAX).unwrap(),
        wal_before,
        "the reclaim changed the log it reported clamped"
    );
    assert_eq!(engine.index_log_store().stats(1).last_sequence, index_log_last);
}

#[test]
fn runtime_honors_inflight_cancellation_before_gc_side_effects() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for key in ["a", "b"] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: key.to_string(),
                value: key.as_bytes().to_vec(),
            },
        });
        assert!(response.status.ok);
    }
    let index = engine.index_log_store();
    let before = index.scan(1, 0, u64::MAX, u64::MAX).unwrap();
    let end = index.stats(1).last_sequence;
    let deltas = index.read_delta_records(1, 0).unwrap();
    assert_eq!(deltas.iter().filter(|record| record.meta.is_none()).count(), 2);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine.clone(), 8);
    assert_eq!(runtime.dirty_shards(), vec![1], "CONTROL: the writes left shard 1 clean");
    let task = QueuedTask {
        job_id: 100,
        kind: DataNodeTaskKind::Gc,
        deadline: Instant::now() + Duration::from_secs(60),
        submitted_at_ms: now_ms(),
        request: TaskRequest::Gc(GcRequest {
            shard_id: 1,
            retain_wal_from_sequence: Some(2),
            retain_index_log_from_sequence: Some(2),
            retain_block_slabs_from_id: None,
            block_gc_delayed_destroy: false,
            block_gc_invalidate_removed_slabs_only: false,
            block_gc_max_destroy_slabs_per_round: 0,
            block_gc_max_destroy_physical_bytes_per_round: 0,
            block_gc_min_slab_garbage_basis_points: 0,
            block_gc_shared_store_cursors: Vec::new(),
            block_gc_raft_snapshot_refs: Vec::new(),
            block_gc_checkpoint_floor_slab_id: None,
            block_gc_raft_install_floor_slab_id: None,
            block_gc_max_scan_slabs_per_round: 0,
            block_gc_scan_after_slab_id: None,
            include_lifecycle_plan: false,
        }),
    };
    runtime
        .inner
        .canceled
        .lock()
        .expect("runtime cancellation lock poisoned")
        .insert(task.job_id);

    let output = execute_task(&runtime.inner, &task);
    let DataNodeTaskOutput::Gc(response) = output else {
        panic!("expected gc output");
    };
    assert_eq!(response.status.code, "job_canceled");
    assert_eq!(response.shard_id, 1);
    assert_eq!(runtime.dirty_objects().len(), 1);
    assert_eq!(engine.write_ahead_log_store().stats(1).last_sequence, 2);
    assert_eq!(index.stats(1).last_sequence, end);
    assert_eq!(
        engine
            .write_ahead_log_store()
            .scan(1, 0, u64::MAX, u64::MAX)
            .unwrap()
            .len(),
        2
    );
    assert_eq!(index.scan(1, 0, u64::MAX, u64::MAX).unwrap(), before);
}

#[test]
fn runtime_queues_are_shard_affine_and_parallel_across_shards() {
    let mut queues = RuntimeQueues::default();
    queues.push(queued_string_set(1, 1, "a"));
    queues.push(queued_string_set(2, 1, "b"));
    queues.push(queued_string_set(3, 2, "c"));

    let first = queues.pop_ready().expect("shard 1 should be ready");
    assert_eq!(first.job_id, 1);
    assert_eq!(queues.queued_total, 2);
    assert!(queues.running_shards.contains(&1));

    let second = queues
        .pop_ready()
        .expect("shard 2 should run while shard 1 is busy");
    assert_eq!(second.job_id, 3);
    assert_eq!(second.request.shard_id(), 2);
    assert!(queues.pop_ready().is_none());

    queues.finish_shard(1);
    let third = queues
        .pop_ready()
        .expect("next shard 1 task should run after lane release");
    assert_eq!(third.job_id, 2);
    queues.finish_shard(2);
    queues.finish_shard(1);
    assert_eq!(queues.queued_total, 0);
    assert!(queues.by_shard.is_empty());
    assert!(queues.running_shards.is_empty());
}

/// A worker pinned to its own residue (shard_id % worker_count) only ever takes shards matching
/// it, and never takes, drops, or reorders a shard meant for a different worker -- that shard is
/// still exactly where it was for whichever worker DOES match it. The production counterpart of
/// `feat/runtime-queues-worker-pinning-prototype`'s validated test, now exercising the real
/// (non-test-gated) `pop_ready_for_worker`. Planted fault: scanning with `pop_front` (removing
/// whatever it looks at) instead of a position-based scan would drop shard 2's task here and turn
/// this red.
#[test]
fn pop_ready_for_worker_only_takes_its_own_shards_and_leaves_others_untouched() {
    let mut queues = RuntimeQueues::default();
    queues.push(queued_string_set(1, 1, "a")); // shard 1 -> worker 1 % 2 == 1
    queues.push(queued_string_set(2, 2, "b")); // shard 2 -> worker 2 % 2 == 0
    queues.push(queued_string_set(3, 1, "c")); // shard 1 again, queued behind job 1

    let worker0_first = queues.pop_ready_for_worker(0, 2).expect("shard 2 belongs to worker 0");
    assert_eq!(worker0_first.request.shard_id(), 2);
    assert!(queues.pop_ready_for_worker(0, 2).is_none(), "worker 0 has nothing else ready");

    let worker1_first = queues.pop_ready_for_worker(1, 2).expect("shard 1 belongs to worker 1");
    assert_eq!(worker1_first.job_id, 1);
    assert_eq!(worker1_first.request.shard_id(), 1);
    assert!(
        queues.pop_ready_for_worker(1, 2).is_none(),
        "shard 1 is running: its second queued job must wait, not jump to another worker"
    );

    queues.finish_shard(1);
    let worker1_second = queues
        .pop_ready_for_worker(1, 2)
        .expect("shard 1's second job runs once the first finishes");
    assert_eq!(worker1_second.job_id, 3);
    queues.finish_shard(1);
    queues.finish_shard(2);
    assert_eq!(queues.queued_total, 0);
}

#[test]
fn runtime_scheduler_prioritizes_foreground_over_background() {
    let mut queues = RuntimeQueues::default();
    queues.push(queued_dump(1, 1));
    queues.push(queued_string_set(2, 1, "foreground"));
    queues.push(queued_dump(3, 2));

    let first = queues.pop_ready().expect("foreground work should be ready");
    assert_eq!(first.job_id, 2);
    assert_eq!(first.request.priority(), TaskPriority::Foreground);
    queues.finish_shard(1);

    let second = queues.pop_ready().expect("background shard should run");
    assert_eq!(second.request.priority(), TaskPriority::Background);
    assert_eq!(queues.background_queued_total, 1);
}

#[test]
fn runtime_rejects_background_work_when_background_queue_is_full() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 8,
            max_background_queue_depth: 1,
        },
    );

    let accepted = runtime.submit_dump(
        DumpShardRequest {
            shard_id: 1,
            selected_routing_buckets: Vec::new(),
        },
        RequestController { timeout_ms: 1000 },
    );
    assert!(accepted.status.ok);
    let rejected = runtime.submit_gc(
        GcRequest {
            shard_id: 1,
            retain_wal_from_sequence: None,
            retain_index_log_from_sequence: None,
            retain_block_slabs_from_id: None,
            block_gc_delayed_destroy: false,
            block_gc_invalidate_removed_slabs_only: false,
            block_gc_max_destroy_slabs_per_round: 0,
            block_gc_max_destroy_physical_bytes_per_round: 0,
            block_gc_min_slab_garbage_basis_points: 0,
            block_gc_shared_store_cursors: Vec::new(),
            block_gc_raft_snapshot_refs: Vec::new(),
            block_gc_checkpoint_floor_slab_id: None,
            block_gc_raft_install_floor_slab_id: None,
            block_gc_max_scan_slabs_per_round: 0,
            block_gc_scan_after_slab_id: None,
            include_lifecycle_plan: false,
        },
        RequestController { timeout_ms: 1000 },
    );
    assert_eq!(rejected.status.code, "background_queue_full");
    assert_eq!(runtime.stats().rejected_background_total, 1);
    assert_eq!(runtime.stats().background_queue_depth, 1);
}

// shared-corpus: storage_matrixraft_dump_load_atomicity storage_matrixraft_cache_refill_pressure
/// A stage that reports itself as executed has to have executed something.
///
/// The reap used to push "reap_metrics" onto the executed list and stop there, so a cycle said
/// the stage ran while nothing was gathered and nothing published. The WAL counters are the
/// clearest case: incremented on every append and barrier, and read by nothing outside the
/// module that owns them.
#[test]
fn a_metrics_reap_collects_the_counters_it_says_it_did() {
    // A hang here blocks the whole library suite, so the body runs on its own thread and this test
    // waits for it a bounded time. A hang then fails by name and says which step it was in.
    use std::sync::atomic::{AtomicU8, Ordering};
    use std::sync::mpsc::RecvTimeoutError;
    let step = std::sync::Arc::new(AtomicU8::new(0));
    let body_step = std::sync::Arc::clone(&step);
    let (done, finished) = std::sync::mpsc::channel();
    let body = std::thread::spawn(move || {
        a_metrics_reap_collects_the_counters_it_says_it_did_body(&body_step);
        let _ = done.send(());
    });
    match finished.recv_timeout(std::time::Duration::from_secs(120)) {
        Ok(()) => body.join().expect("the reap test body panicked after it finished"),
        Err(RecvTimeoutError::Timeout) => panic!(
            "the metrics reap test did not finish in 120 s; it was in step {} \
             (0 = building the runtime, 1 = writing three keys, 2 = the round with the reap on, \
             3 = the round with the reap off)",
            step.load(Ordering::SeqCst)
        ),
        // The body panicked before it could send: hand its own assertion message on.
        Err(RecvTimeoutError::Disconnected) => match body.join() {
            Err(panic) => std::panic::resume_unwind(panic),
            Ok(()) => unreachable!("the body finished without sending"),
        },
    }
}

fn a_metrics_reap_collects_the_counters_it_says_it_did_body(step: &std::sync::atomic::AtomicU8) {
    use std::sync::atomic::Ordering;
    step.store(0, Ordering::SeqCst);
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 8,
        },
    );
    step.store(1, Ordering::SeqCst);
    for key in ["reap-a", "reap-b", "reap-c"] {
        assert!(
            runtime
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: key.to_string(),
                        value: b"v".to_vec(),
                    },
                })
                .status
                .ok
        );
    }

    step.store(2, Ordering::SeqCst);
    let report = runtime.run_storage_manager_once(
        1,
        StorageManagerOptions {
            enable_metrics_reap: true,
            ..StorageManagerOptions::default()
        },
    );
    assert!(
        report
            .executed_stages
            .iter()
            .any(|stage| stage == "reap_metrics"),
        "the stage should report itself executed: {:?}",
        report.executed_stages
    );
    let reaped = report
        .metrics_reap
        .expect("the stage ran, so the report carries what it read");
    assert!(
        reaped.wal.last_sequence >= 3,
        "the WAL counters have to be THIS shard's, and three writes went in: {reaped:?}"
    );
    assert_eq!(
        reaped.durability_barriers_total,
        reaped.durability_barriers.values().copied().sum::<u64>(),
        "the total has to be the sum of what was attributed"
    );

    // Disabled: nothing collected, and the cycle says which it was.
    step.store(3, Ordering::SeqCst);
    let off = runtime.run_storage_manager_once(
        1,
        StorageManagerOptions {
            enable_metrics_reap: false,
            ..StorageManagerOptions::default()
        },
    );
    assert!(off.metrics_reap.is_none());
    assert!(
        off.skipped_stages
            .iter()
            .any(|stage| stage == "reap_metrics_disabled"),
        "{:?}",
        off.skipped_stages
    );
}

#[test]
fn storage_manager_cycle_runs_as_bounded_background_data_node_task() {
    let dir = tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        256,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    let runtime = DataNodeRuntime::new(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 2,
        },
    );
    assert!(
        runtime
            .load_shard_with(crate::control::LoadShardRequest {
                shard_id: 1,
                table_name: "storage-manager".to_string(),
                shard_uri: "local://storage-manager/1".to_string(),
                start_routing_bucket: 0,
                end_routing_bucket: 16_383,
                readonly: false,
                load_version: 1,
                local_node_id: Some(1),
            })
            .status
            .ok
    );
    assert!(
        runtime
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "storage-manager-background".to_string(),
                    value: b"value".to_vec(),
                },
            })
            .status
            .ok
    );

    let submitted = runtime.submit_storage_manager_cycle(
        StorageManagerCycleRequest {
            shard_id: 1,
            max_dump_buckets_per_round: 8,
            warm_cache: true,
            ..StorageManagerCycleRequest::default()
        },
        RequestController { timeout_ms: 30_000 },
    );
    assert!(submitted.status.ok, "{submitted:?}");

    let finished = wait_for_job(&runtime, submitted.job_id);
    assert!(finished.status.ok, "{finished:?}");
    let Some(DataNodeTaskOutput::StorageManager(response)) = finished.output else {
        panic!("expected storage manager output: {finished:?}");
    };
    assert!(response.status.ok, "{response:?}");
    assert!(response.report.completed, "{:#?}", response.report);
    assert!(
        response.report.production_parity_slice,
        "{:#?}",
        response.report
    );
    assert_eq!(
        response.report.native_stage_order,
        vec![
            "prepare",
            "reclaim_wal",
            "expire",
            "evict",
            "reclaim_page",
            "index_gc",
            "compact",
            "reap_metrics",
        ]
    );
    assert!(response
        .report
        .stages
        .iter()
        .any(|stage| stage.stage == "reclaim_wal" && stage.dumped_bucket_count >= 1));
    assert_eq!(runtime.stats().storage_manager_runs, 1);
    assert_eq!(runtime.stats().background_queue_depth, 0);
}

// shared-corpus: storage_matrixraft_dump_load_atomicity storage_matrixraft_cache_refill_pressure
#[test]
fn storage_manager_scheduler_submits_deduplicated_background_cycles() {
    let dir = tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        512,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    let runtime = DataNodeRuntime::new(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 1,
        },
    );
    assert!(
        runtime
            .load_shard_with(crate::control::LoadShardRequest {
                shard_id: 1,
                table_name: "storage-manager-scheduler".to_string(),
                shard_uri: "local://storage-manager-scheduler/1".to_string(),
                start_routing_bucket: 0,
                end_routing_bucket: 16_383,
                readonly: false,
                load_version: 1,
                local_node_id: Some(1),
            })
            .status
            .ok
    );
    runtime.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "storage-manager-scheduler".to_string(),
            value: b"value".to_vec(),
        },
    });

    let scheduler = runtime.start_storage_manager_cycle_scheduler(
        Duration::from_millis(5),
        StorageManagerCycleRequest {
            shard_id: 1,
            max_dump_buckets_per_round: 8,
            warm_cache: true,
            ..StorageManagerCycleRequest::default()
        },
        RequestController { timeout_ms: 30_000 },
    );

    wait_until(Duration::from_secs(5), || {
        runtime.stats().storage_manager_runs >= 1
    });
    scheduler.stop();
    assert!(runtime.stats().storage_manager_runs >= 1);
    assert_eq!(runtime.stats().rejected_background_total, 0);
}

// shared-corpus: storage_manager_continuous_background_runtime
#[test]
fn storage_manager_runtime_collects_the_report_of_a_cycle_that_outlived_its_wait() {
    // A completed cycle's report must reach the runtime report even when the cycle takes longer
    // than the short in-loop wait.
    //
    // It did not. The loop tracked the outstanding cycle in a single slot: the top-of-tick poll
    // saw the cycle still running, the cycle finished later in that same tick, `has_pending` then
    // went false so a new cycle was submitted, and submitting OVERWROTE the slot before anything
    // polled the finished job again. Every cycle was abandoned exactly one tick before it
    // completed. Measured on the unfixed code: 432 collection attempts across 45 cycles, 47 of
    // which finished with a valid report, and not one was ever collected.
    //
    // The visible cost is that `last_completed_cycle` stays None forever, and with it every
    // derived figure -- bytes reclaimed, pressure after, the WAL and index-log floors -- reads
    // zero while the storage manager is doing real work. That is the operator's evidence that
    // reclaim ran, and reclaim is the only thing that recovers the disk growth from repeated
    // dumps.
    let dir = tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        256,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    let runtime = DataNodeRuntime::new(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 2,
        },
    );
    assert!(
        runtime
            .load_shard_with(crate::control::LoadShardRequest {
                shard_id: 9,
                table_name: "storage-manager-collect".to_string(),
                shard_uri: "local://storage-manager-collect/9".to_string(),
                start_routing_bucket: 0,
                end_routing_bucket: 16_383,
                readonly: false,
                load_version: 1,
                local_node_id: Some(1),
            })
            .status
            .ok
    );
    for index in 0..32 {
        runtime.execute(ExecuteRequest {
            shard_id: 9,
            command: Command::StringSet {
                key: format!("collect-{index}"),
                value: vec![b'v'; 64],
            },
        });
    }

    let manager = runtime.start_storage_manager_runtime(StorageManagerRuntimeOptions {
        // A 5ms interval against cycles that take far longer is the case that broke: the wait
        // budget is tied to the interval, so essentially every cycle outlives it.
        interval_ms: 5,
        jitter_percent: 50,
        initial_backoff_ms: 3,
        max_backoff_ms: 40,
        request: StorageManagerCycleRequest {
            shard_id: 9,
            max_dump_buckets_per_round: 3,
            enable_prepare: true,
            enable_wal_reclaim: true,
            enable_evict: true,
            enable_block_reclaim: true,
            enable_index_gc: true,
            ..StorageManagerCycleRequest::default()
        },
        controller: RequestController { timeout_ms: 30_000 },
    });

    wait_until(Duration::from_secs(15), || {
        manager.report().last_completed_cycle.is_some()
    });
    let report = manager.report();
    manager.stop();

    assert!(
        report.rounds_submitted >= 1,
        "expected at least one submitted cycle, got {report:?}"
    );
    assert!(
        report.last_completed_cycle.is_some(),
        "a finished cycle's report was never collected: {report:?}"
    );
    assert_eq!(
        report.submit_failures, 0,
        "cycles should submit cleanly: {report:?}"
    );
}

#[test]
fn storage_manager_runtime_supports_stop_pause_resume_jitter_backoff_and_phase_flags() {
    let dir = tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        256,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    let runtime = DataNodeRuntime::new(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 2,
        },
    );
    assert!(
        runtime
            .load_shard_with(crate::control::LoadShardRequest {
                shard_id: 8,
                table_name: "storage-manager-runtime".to_string(),
                shard_uri: "local://storage-manager-runtime/8".to_string(),
                start_routing_bucket: 0,
                end_routing_bucket: 16_383,
                readonly: false,
                load_version: 1,
                local_node_id: Some(1),
            })
            .status
            .ok
    );
    runtime.execute(ExecuteRequest {
        shard_id: 8,
        command: Command::StringSet {
            key: "runtime-live".to_string(),
            value: b"value".to_vec(),
        },
    });
    runtime.execute(ExecuteRequest {
        shard_id: 8,
        command: Command::StringSet {
            key: "runtime-live".to_string(),
            value: b"value-newer".repeat(32),
        },
    });
    runtime.execute(ExecuteRequest {
        shard_id: 8,
        command: Command::StringGet {
            key: "runtime-live".to_string(),
        },
    });
    // `runtime-live` is 352 bytes and this engine's memory tier is 256, so reading it back
    // spills straight to disk and leaves the memory cache empty -- the pressure snapshot then
    // reports cache_memory_bytes = 0 no matter how warm the shard actually is. Touch a value
    // that fits, so the assertion below measures a warm memory tier rather than the tier size.
    runtime.execute(ExecuteRequest {
        shard_id: 8,
        command: Command::StringSet {
            key: "runtime-small".to_string(),
            value: b"s".to_vec(),
        },
    });
    runtime.execute(ExecuteRequest {
        shard_id: 8,
        command: Command::StringGet {
            key: "runtime-small".to_string(),
        },
    });

    // Seed a portable manifest for the lagging readers. The periodic
    // dump publishes bucket records and need not create this file.
    let captured = runtime.engine().create_bucket_dump_manifest(8, []).unwrap();
    assert!(captured.wal_sequence > 1);
    runtime.engine().store_bucket_dump_manifest(&captured).unwrap();
    assert!(!runtime.engine().list_bucket_dump_manifests(8).is_empty());
    // A slab read can populate only the block cache. Warm a shard-owned
    // resident entry as well and check the counter the cycle reports.
    runtime.engine().cache().put_memory_only(
        matrixcache::CacheKey {
            shard_id: 8,
            namespace: "runtime-warm".into(),
            record_key: "runtime-small".into(),
            selector: "".into(),
        },
        vec![b's'; 16],
    );
    assert!(runtime.engine().cache().stats().memory_bytes > 0);
    let manager = runtime.start_storage_manager_runtime(StorageManagerRuntimeOptions {
        interval_ms: 5,
        jitter_percent: 50,
        initial_backoff_ms: 3,
        max_backoff_ms: 40,
        request: StorageManagerCycleRequest {
            shard_id: 8,
            min_undumped_wal_records: 1,
            max_dump_buckets_per_round: 3,
            enable_prepare: true,
            enable_wal_reclaim: true,
            enable_expire: false,
            enable_evict: true,
            enable_block_reclaim: true,
            enable_block_compaction: false,
            enable_index_gc: true,
            warm_cache: true,
            follower_replay_cursors: vec![crate::engine::reports::BucketDumpFollowerReplayCursor {
                follower_id: "follower-lagging-runtime".to_string(),
                shard_id: 8,
                wal_sequence: 1,
                index_log_sequence: 1,
            }],
            raft_snapshot_refs: vec![crate::engine::reports::BucketDumpRaftSnapshotRef {
                snapshot_id: "raft-snapshot-runtime".to_string(),
                shard_id: 8,
                last_included_index: 1,
                last_included_term: 1,
                wal_sequence: 1,
                index_log_sequence: 1,
            }],
            block_gc_raft_install_floor_slab_id: Some(1),
            ..StorageManagerCycleRequest::default()
        },
        controller: RequestController { timeout_ms: 30_000 },
    });

    // Wait for a cycle that saw the state these assertions describe, instead of whichever
    // snapshot happened to be first.
    //
    // Two of the conditions pull against each other. The pressure plan is computed at the TOP of
    // a cycle, so the first cycle sees no dump manifest and a replay cursor has nothing to anchor
    // on -- zero retention blockers is the correct answer there, not a defect. But by the time a
    // manifest exists, the writes made before the runtime started have been dumped and nothing is
    // dirty. A shard with a lagging follower AND outstanding work is a shard still being written
    // to, so keep writing while waiting.
    //
    // The predicate SELECTS a cycle; it does not stand in for the assertions. It looks at two
    // fields, and the block below verifies the whole snapshot.
    let mut churn = 0u64;
    let mut selected_round = None;
    wait_until(Duration::from_secs(15), || {
        churn += 1;
        runtime.execute(ExecuteRequest {
            shard_id: 8,
            command: Command::StringSet {
                key: format!("runtime-churn-{churn}"),
                value: b"c".to_vec(),
            },
        });
        let report = manager.report();
        let ready = report.rounds_submitted >= 2
            && runtime.stats().storage_manager_runs >= 2
            && report.last_completed_cycle.is_some()
            && report.last_pressure_snapshot.as_ref().is_some_and(|pressure| {
                pressure.dirty_bucket_count >= 1
                    && pressure.follower_cursor_retention_blockers >= 1
            });
        if ready {
            selected_round = Some(report);
        }
        ready
    });
    let running = selected_round.expect("selected completed cycle");
    assert!(running.running);
    assert!(!running.paused);
    assert!(!running.stopped);
    assert_eq!(running.interval_ms, 5);
    assert_eq!(running.jitter_percent, 50);
    assert!(running.last_delay_ms >= 5);
    assert!(running.last_delay_ms <= 7);
    assert_eq!(running.bounded_max_dump_buckets_per_round, 3);
    assert!(running.phase_prepare_enabled);
    assert!(running.phase_wal_reclaim_enabled);
    assert!(!running.phase_expire_enabled);
    assert!(running.phase_evict_enabled);
    assert!(running.phase_block_gc_enabled);
    assert!(!running.phase_compaction_enabled);
    assert!(running.phase_index_gc_enabled);
    assert_eq!(running.configured_follower_cursor_count, 1);
    assert_eq!(running.configured_raft_snapshot_ref_count, 1);
    assert_eq!(
        running.configured_block_gc_raft_install_floor_slab_id,
        Some(1)
    );
    assert!(running.last_job_id.is_some());
    assert!(running.last_status.as_ref().is_some_and(|status| status.ok));
    assert!(running.last_completed_cycle.is_some());
    assert!(running.last_pressure_snapshot.is_some());
    let pressure = running.last_pressure_snapshot.as_ref().unwrap();
    assert!(pressure.dirty_bucket_count >= 1, "{pressure:?}");
    assert!(pressure.undumped_wal_records >= 1, "{pressure:?}");
    assert!(pressure.wal_bytes >= 1, "{pressure:?}");
    assert!(pressure.index_log_bytes >= 1, "{pressure:?}");
    assert!(pressure.cache_memory_bytes >= 1, "{pressure:?}");
    assert!(pressure.memory_cache_pressure_score >= pressure.cache_memory_bytes);
    assert!(pressure.follower_cursor_retention_blockers >= 1, "{pressure:?}");
    assert!(pressure.raft_snapshot_retention_blockers >= 1, "{pressure:?}");
    assert!(pressure.total_pressure_score >= pressure.wal_bytes);
    assert!(running.last_pressure_before >= running.last_pressure_after);
    assert!(!running.last_selected_buckets.is_empty());
    let cycle = running.last_completed_cycle.as_ref().expect("selected cycle");
    assert_eq!(pressure.cache_disk_bytes, cycle.pressure_snapshot.disk_cache_bytes);
    let charged_bytes = cycle.stages.iter().fold(0u64, |bytes, stage| {
        bytes
            .saturating_add(stage.bytes_reclaimed)
            .saturating_add(stage.block_bytes_reclaimed)
            .saturating_add(stage.cache_disk_bytes_removed)
            .saturating_add(stage.before_bytes.saturating_sub(stage.after_bytes))
    });
    assert_eq!(running.last_bytes_reclaimed, charged_bytes);
    let evict = cycle.stages.iter().find(|stage| stage.stage == "evict").expect("evict stage");
    assert_eq!(evict.cache_disk_bytes_removed, 0, "index eviction keeps cached pages");
    // This scenario configures a follower pinned at sequence 1 and a raft snapshot at sequence 1.
    // What a retention cursor imposes is a BOUND on how far reclaim may go, not a refusal; the
    // note below the binding says why, and what is asserted instead.
    let reclaim_page = running
        .last_phase_reports
        .iter()
        .find(|stage| stage.stage == "reclaim_page")
        .expect("the cycle ran physical log collection in reclaim_page");
    let index_gc = running.last_phase_reports.iter()
        .find(|stage| stage.stage == "index_gc")
        .expect("the cycle reported index collection separately");
    // The refusal this asserted was deliberately replaced by a CLAMP. A cursor at sequence 1
    // means everything at or below 1 is behind every reader, so reclaim may take exactly that
    // span and no more; refusing outright let one lagging follower pin the whole log for as long
    // as it lagged, and the log grew without bound underneath it (storage_lifecycle_methods.rs).
    // So the property worth asserting is the BOUND, not a refusal message -- and the bound is the
    // one a retention cursor exists to impose.
    //
    // Both cursors sit at sequence 1, and the wait above already required a retention blocker,
    // which needs 1 < durable_frontier. The floor over the cursors is therefore 1 and the plan
    // must retain from exactly 2. The exact value is the point: >= would also pass if the clamp
    // were dropped and reclaim ran all the way to the durable frontier, which is the regression
    // being guarded here.
    assert!(reclaim_page.enabled, "{reclaim_page:?}");
    if reclaim_page.skipped {
        assert!(reclaim_page.skipped_reason.contains("retained dependencies remain"),
            "{reclaim_page:?}");
    }
    assert_eq!(
        reclaim_page.retain_from_wal_sequence, 2,
        "reclaim must not advance past the slowest cursor: {reclaim_page:?}"
    );
    assert_eq!(
        index_gc.retain_from_index_log_sequence, 2,
        "index reclaim must not advance past the slowest cursor: {index_gc:?}"
    );
    assert_eq!(reclaim_page.retain_from_index_log_sequence, 0,
        "page collection must not claim index-log truncation");
    // Clamping instead of refusing did not stop the cursors being counted, nor the pressure
    // signal naming what is holding the logs.
    assert_eq!(reclaim_page.retention_blockers, 2, "{reclaim_page:?}");
    assert_eq!(index_gc.retention_blockers, 2, "{index_gc:?}");
    assert!(
        reclaim_page
            .pressure_signal
            .contains("dependency_retention"),
        "{reclaim_page:?}"
    );
    assert_eq!(
        running.last_wal_floor_sequence, reclaim_page.wal_floor_sequence,
        "the manager must report the floor the stage computed: {:?}",
        running.last_skipped_reasons
    );
    assert_eq!(
        running.last_index_log_floor_sequence,
        index_gc.index_log_floor_sequence
    );
    assert!(running.last_retention_blockers >= 1);
    assert!(running
        .last_phase_blockers
        .iter()
        .any(|blocker| blocker.contains("retention_blockers")));
    assert!(running
        .last_phase_reports
        .iter()
        .any(|stage| stage.stage == "prepare"
            && stage.pressure_signal.contains("dirty_slots")
            && stage.pressure_before >= stage.pressure_after));
    // The floor is the CLAMPED frontier, not zero: reclaim ran, and stopped at the slowest cursor.
    // The refusal was asserted TWICE in this test, in two blocks about sixty lines apart, so
    // correcting the first one only moved the failure down here. Both now say the same thing.
    assert_eq!(reclaim_page.wal_floor_sequence, 2, "{reclaim_page:?}");
    assert_eq!(index_gc.index_log_floor_sequence, 2, "{index_gc:?}");
    assert!(running.last_phase_reports.iter().any(|stage| {
        stage.stage == "reclaim_page"
            && (stage
                .skipped_reason
                .contains("retained dependencies remain")
                || stage.retention_blockers >= 1)
    }));
    assert!(running
        .last_phase_reports
        .iter()
        .any(|stage| stage.pressure_signal.contains("stale_density")
            || stage.pressure_signal.contains("cache_pressure")));
    assert!(
        running
            .last_phase_reports
            .iter()
            .any(|stage| stage.stage == "reclaim_wal"
                && stage.pressure_signal.contains("wal_bytes"))
    );
    assert!(!running.last_phase_reports.is_empty());

    manager.pause();
    let paused_before = manager.report().rounds_submitted;
    // Wait for a skipped round instead of sleeping 25ms and hoping one fits inside it. A round is
    // a delay PLUS a cycle, and a cycle on a busy machine outlasts that sleep -- so the assertion
    // measured how loaded the box was rather than whether pausing skips rounds. The properties
    // being checked are unchanged: while paused, rounds are skipped and none are submitted.
    wait_until(Duration::from_secs(5), || {
        manager.report().rounds_skipped_paused >= 1
    });
    let paused = manager.report();
    assert!(paused.paused);
    assert_eq!(paused.rounds_submitted, paused_before);
    assert!(paused.rounds_skipped_paused >= 1);

    manager.resume();
    runtime.execute(ExecuteRequest {
        shard_id: 8,
        command: Command::StringSet {
            key: "runtime-live-2".to_string(),
            value: b"value-2".to_vec(),
        },
    });
    wait_until(Duration::from_secs(5), || {
        manager.report().rounds_submitted > paused_before
    });
    assert!(!manager.report().paused);

    let stopped = manager.stop();
    assert!(!stopped.running);
    assert!(stopped.stopped);
    assert!(stopped.rounds_submitted >= 2);
    assert_eq!(stopped.submit_failures, 0);
}

// shared-corpus: storage_manager_continuous_background_runtime
#[test]
fn storage_manager_runtime_jitter_and_backoff_are_bounded() {
    let options = StorageManagerRuntimeOptions {
        interval_ms: 10,
        jitter_percent: 50,
        initial_backoff_ms: 4,
        max_backoff_ms: 16,
        request: StorageManagerCycleRequest {
            shard_id: 404,
            max_dump_buckets_per_round: 1,
            ..StorageManagerCycleRequest::default()
        },
        controller: RequestController { timeout_ms: 10 },
    };

    let first_delay = storage_manager_runtime_delay_ms(&options, 1, 4);
    assert!((10..=15).contains(&first_delay));
    assert_eq!(storage_manager_runtime_next_backoff_ms(0, 4, 16), 4);
    assert_eq!(storage_manager_runtime_next_backoff_ms(4, 4, 16), 8);
    assert_eq!(storage_manager_runtime_next_backoff_ms(8, 4, 16), 16);
    assert_eq!(storage_manager_runtime_next_backoff_ms(16, 4, 16), 16);

    let report = storage_manager_runtime_initial_report(&options);
    assert!(report.running);
    assert_eq!(report.current_backoff_ms, 4);
    assert_eq!(report.bounded_max_dump_buckets_per_round, 1);
    assert!(report.phase_prepare_enabled);
    assert!(report.phase_wal_reclaim_enabled);
    assert!(report.phase_expire_enabled);
    assert!(report.phase_evict_enabled);
    assert!(report.phase_block_gc_enabled);
    assert!(report.phase_compaction_enabled);
    assert!(report.phase_index_gc_enabled);
}

fn queued_string_set(job_id: u64, shard_id: ShardId, key: &str) -> QueuedTask {
    QueuedTask {
        job_id,
        kind: DataNodeTaskKind::Execute,
        deadline: Instant::now() + Duration::from_secs(60),
        submitted_at_ms: now_ms(),
        request: TaskRequest::Execute(ExecuteRequest {
            shard_id,
            command: Command::StringSet {
                key: key.to_string(),
                value: b"v".to_vec(),
            },
        }),
    }
}

fn queued_dump(job_id: u64, shard_id: ShardId) -> QueuedTask {
    QueuedTask {
        job_id,
        kind: DataNodeTaskKind::Dump,
        deadline: Instant::now() + Duration::from_secs(60),
        submitted_at_ms: now_ms(),
        request: TaskRequest::Dump(DumpShardRequest {
            shard_id,
            selected_routing_buckets: Vec::new(),
        }),
    }
}

/// Serializes any test that flips `TS_RUNTIME_QUEUE_WORKER_PINNING`, a process-global env var:
/// two such tests running in the same process (the crate's default parallel test threads) could
/// otherwise observe each other's setting. One lock per guard instance, held for its whole scope.
static PINNING_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct PinnedRoutingGuard<'a>(std::sync::MutexGuard<'a, ()>);

fn enable_runtime_queue_worker_pinning() -> PinnedRoutingGuard<'static> {
    let guard = PINNING_ENV_LOCK.lock().unwrap_or_else(|poison| poison.into_inner());
    unsafe { std::env::set_var("TS_RUNTIME_QUEUE_WORKER_PINNING", "1") };
    PinnedRoutingGuard(guard)
}

impl Drop for PinnedRoutingGuard<'_> {
    fn drop(&mut self) {
        unsafe { std::env::remove_var("TS_RUNTIME_QUEUE_WORKER_PINNING") };
    }
}

/// With pinning on, a push must wake EVERY worker, not just one: only one worker can take a
/// given shard's task, and `notify_one` could wake a different, idle worker that finds nothing
/// for itself and goes back to sleep -- leaving the task unserved, since nothing else ever
/// notifies this queue again. 8 single-job submissions across 2 workers, each independent (no
/// later push to accidentally re-wake a stuck one): with the bug (`notify_one` kept even when
/// pinned), the chance all 8 happen to wake the right worker by luck is 1 in 256; this either
/// passes solidly or hangs on the first stuck job's `wait_for_job` timeout, never flakes passing.
/// Planted fault: reverting the `notify_all` branch in the generic `submit` path to always
/// `notify_one` turns this red (it will time out, not merely slow down).
#[test]
fn a_pinned_worker_is_woken_by_a_push_that_is_not_its_own() {
    let _pinning = enable_runtime_queue_worker_pinning();
    let runtime = DataNodeRuntime::new(
        TemporalEngine::default(),
        DataNodeRuntimeOptions {
            worker_threads: 2,
            max_queue_depth: 32,
            max_background_queue_depth: 8,
        },
    );
    let mut job_ids = Vec::new();
    for shard_id in 0u64..8 {
        let submitted = runtime.submit_execute(
            ExecuteRequest {
                shard_id,
                command: Command::StringGet { key: "k".to_string() },
            },
            RequestController { timeout_ms: 5000 },
        );
        assert!(submitted.status.ok, "{submitted:?}");
        job_ids.push(submitted.job_id);
    }
    for job_id in job_ids {
        let finished = wait_for_job(&runtime, job_id);
        assert!(finished.finished_at_ms.is_some(), "{finished:?}");
    }
}

/// `submit_execute_and_wait` returns the actual command result, not just "finished" -- a write
/// followed by a read through the same blocking entry point must see its own write, and an
/// unloaded shard's error status must come back as the response, not as a hang or a generic
/// "no Execute output" fallback.
#[test]
fn submit_execute_and_wait_returns_the_real_command_result() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new(
        engine,
        DataNodeRuntimeOptions { worker_threads: 2, max_queue_depth: 8, max_background_queue_depth: 2 },
    );
    let set = runtime.submit_execute_and_wait(
        ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: "k".to_string(), value: b"v1".to_vec() },
        },
        RequestController { timeout_ms: 1000 },
    );
    assert!(set.status.ok, "{set:?}");

    let got = runtime.submit_execute_and_wait(
        ExecuteRequest { shard_id: 1, command: Command::StringGet { key: "k".to_string() } },
        RequestController { timeout_ms: 1000 },
    );
    assert!(got.status.ok, "{got:?}");
    assert_eq!(got.response, CommandResponse::Bytes { value: Some(b"v1".to_vec()) });

    let unloaded = runtime.submit_execute_and_wait(
        ExecuteRequest { shard_id: 9, command: Command::StringGet { key: "k".to_string() } },
        RequestController { timeout_ms: 1000 },
    );
    assert!(!unloaded.status.ok, "an unloaded shard must fail, not succeed: {unloaded:?}");
}

/// MEASUREMENT, not a regression gate (printed, not asserted on, same spirit as
/// `what_each_maintenance_stage_costs`): the added cost of a queue round trip
/// (`submit_execute_and_wait`, worker pinning on, 2 workers) against calling `engine.execute()`
/// directly, for the same command repeated many times on the same shard. This is the open
/// question the per-shard-affinity design doc flags before anyone routes the real `execute()`
/// path through the queue: how much does one more hop cost. Run manually with
/// `--ignored --nocapture`; not part of the default suite.
#[test]
#[ignore]
fn queue_round_trip_latency_against_direct_execute() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let _pinning = enable_runtime_queue_worker_pinning();
    let runtime = DataNodeRuntime::new(
        engine.clone(),
        DataNodeRuntimeOptions {
            worker_threads: 2,
            max_queue_depth: 256,
            max_background_queue_depth: 8,
        },
    );
    const ITERATIONS: usize = 2000;

    let direct_started = Instant::now();
    for index in 0..ITERATIONS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("k{index}"), value: vec![b'v'; 32] },
        });
        assert!(response.status.ok, "{response:?}");
    }
    let direct_elapsed = direct_started.elapsed();

    let queued_started = Instant::now();
    for index in 0..ITERATIONS {
        let response = runtime.submit_execute_and_wait(
            ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("k{index}"), value: vec![b'v'; 32] },
            },
            RequestController { timeout_ms: 5000 },
        );
        assert!(response.status.ok, "{response:?}");
    }
    let queued_elapsed = queued_started.elapsed();

    eprintln!(
        "  [queue-hop] {ITERATIONS} calls: direct {:>8.1} us/call, queued+pinned {:>8.1} us/call, delta {:>8.1} us/call",
        direct_elapsed.as_secs_f64() * 1_000_000.0 / ITERATIONS as f64,
        queued_elapsed.as_secs_f64() * 1_000_000.0 / ITERATIONS as f64,
        (queued_elapsed.as_secs_f64() - direct_elapsed.as_secs_f64()) * 1_000_000.0 / ITERATIONS as f64,
    );
}

fn wait_for_job(runtime: &DataNodeRuntime, job_id: u64) -> DataNodeTaskStatus {
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if let Some(status) = runtime.job_status(job_id) {
            if status.finished_at_ms.is_some() {
                return status;
            }
        }
        thread::sleep(Duration::from_millis(10));
    }
    panic!("job {job_id} did not finish");
}

fn wait_until(timeout: Duration, mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if predicate() {
            return;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        predicate(),
        "condition did not become true within {timeout:?}"
    );
}

#[test]
fn the_slot_index_metric_counts_resident_buckets_not_the_routing_range() {
    // `slot_index_entry_count` was built from `storage.bucket_entries`, which is the routing
    // RANGE. On a default shard that is u32::MAX, and `max(u32::MAX, anything)` is u32::MAX, so
    // the metric exported 4,294,967,295 per shard whatever the index held -- and these are SUMMED
    // across shards. Nothing asserted it, which is why it stayed that way.
    let shard = crate::meta::ServerShardServingState {
        raft_role: None,
        shard_id: 1,
        dirty_bucket_count: 3,
        storage: crate::control::ShardCanonicalStorageStats {
            // the routing range a default shard reports
            bucket_entries: u32::MAX as u64,
            bucket_index_resident_entries: 42,
            ..crate::control::ShardCanonicalStorageStats::default()
        },
        ..crate::meta::ServerShardServingState::default()
    };

    let mut metrics = std::collections::BTreeMap::new();
    super::super::apply_shard_storage_metrics(&mut metrics, std::slice::from_ref(&shard));

    assert_eq!(
        metrics.get("slot_index_entry_count").copied(),
        Some(42),
        "the metric must report resident buckets"
    );
    // The control: the field it used to read is still u32::MAX right here, so a regression to it
    // cannot pass by the numbers happening to agree.
    assert_eq!(shard.storage.bucket_entries, u32::MAX as u64);
}

/// What each maintenance stage costs on a realistic shard, by ablation.
///
///   cargo test --release -p temporalstore-rust --lib what_each_maintenance_stage_costs -- --ignored --nocapture --test-threads=1
///
/// The cycle is timed with everything on, then once per stage with that stage off. The difference
/// is that stage's cost. Ablation rather than instrumentation, so no stage has to be edited to be
/// measured, and a stage that declines for want of pressure shows up as ~0 rather than as absent.
///
/// Compaction was already measured directly at seconds per round
/// (`what_a_whole_shard_compaction_costs`); this is the rest of them, which had no number at all.
#[test]
#[ignore]
fn what_each_maintenance_stage_costs() {
    fn build(objects: usize) -> (tempfile::TempDir, DataNodeRuntime) {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..objects {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("stage-cost-{index:06}"),
                    value: vec![b'v'; 96],
                },
            });
        }
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        (dir, runtime)
    }

    fn time_once(objects: usize, options: StorageManagerOptions) -> f64 {
        let (_dir, runtime) = build(objects);
        let started = std::time::Instant::now();
        let report = runtime.run_storage_manager_once(1, options);
        let elapsed = started.elapsed().as_secs_f64() * 1000.0;
        let _ = report;
        elapsed
    }

    for objects in [5_000usize, 20_000] {
        let all_on = time_once(objects, StorageManagerOptions::default());
        eprintln!("  [stages] {objects:>6} objects, everything on -> {all_on:>9.1} ms");

        for (name, off) in [
            ("prepare", StorageManagerOptions { enable_prepare: false, ..Default::default() }),
            ("reclaim_wal", StorageManagerOptions { enable_wal_reclaim: false, ..Default::default() }),
            ("expire", StorageManagerOptions { enable_expire: false, ..Default::default() }),
            ("reclaim_page", StorageManagerOptions { enable_block_gc: false, ..Default::default() }),
            ("compact_pages", StorageManagerOptions { enable_block_compaction: false, ..Default::default() }),
            ("reclaim_index", StorageManagerOptions { enable_index_gc: false, ..Default::default() }),
            ("reap_metrics", StorageManagerOptions { enable_metrics_reap: false, ..Default::default() }),
        ] {
            let without = time_once(objects, off);
            eprintln!(
                "  [stages] {objects:>6}   without {name:<15} {without:>9.1} ms   (stage costs {:>9.1} ms)",
                all_on - without,
            );
        }
    }
}

#[test]
fn the_periodic_loop_can_evict_when_the_operator_asks() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for index in 0..64 {
        assert!(engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("evict-{index:04}"), value: vec![b'v'; 128],
            },
        }).status.ok);
    }
    let runtime = DataNodeRuntime::new_without_workers_with_options(engine,
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 });
    let default_report = runtime.run_storage_manager_once(1, StorageManagerOptions::default());
    assert!(default_report.status.ok, "{:?}", default_report.status);
    let default_eviction = default_report.eviction.as_ref().unwrap();
    assert_eq!(default_eviction.skipped_reason, "index_resident_below_bound");
    assert!(!default_eviction.pressure_gate_open);
    assert!(default_eviction.selected_victims.is_empty());
    assert_eq!(default_eviction.bucket_index_buckets_released, 0);

    let enabled = runtime.run_storage_manager_once(1, StorageManagerOptions {
        enable_evict: true,
        eviction_memory_pressure_threshold: 1,
        eviction_dump_before_evict: true,
        index_resident_limit_bytes: 0,
        ..Default::default()
    });
    assert!(enabled.status.ok, "{:?}", enabled.status);
    let eviction = enabled.eviction.as_ref().unwrap();
    assert_eq!(eviction.mode, "evict_cache");
    assert_eq!(eviction.memory_pressure_threshold, 1);
    assert!(eviction.pressure_gate_open, "{eviction:?}");
    assert!(eviction.bucket_index_buckets_released > 0, "{eviction:?}");
    assert_eq!(eviction.dropped_object_count, 0);
    assert_eq!(runtime.stats().storage_manager_evict_runs, 2);
}

#[test]
fn omitted_eviction_batches_use_the_default_while_explicit_zero_is_preserved() {
    let mut periodic = serde_json::to_value(StorageManagerOptions::default()).unwrap();
    periodic.as_object_mut().unwrap().remove("eviction_batch_limit");
    let decoded: StorageManagerOptions = serde_json::from_value(periodic.clone()).unwrap();
    assert_eq!(decoded.eviction_batch_limit, StorageManagerOptions::default().eviction_batch_limit);
    assert!(decoded.eviction_batch_limit > 0);
    periodic["eviction_batch_limit"] = serde_json::json!(0);
    let decoded: StorageManagerOptions = serde_json::from_value(periodic).unwrap();
    assert_eq!(decoded.eviction_batch_limit, 0);

    let mut cycle = serde_json::to_value(StorageManagerCycleRequest::default()).unwrap();
    cycle.as_object_mut().unwrap().remove("eviction_batch_limit");
    let decoded: StorageManagerCycleRequest = serde_json::from_value(cycle.clone()).unwrap();
    assert_eq!(decoded.eviction_batch_limit, StorageManagerCycleRequest::default().eviction_batch_limit);
    assert!(decoded.eviction_batch_limit > 0);
    cycle["eviction_batch_limit"] = serde_json::json!(0);
    let decoded: StorageManagerCycleRequest = serde_json::from_value(cycle).unwrap();
    assert_eq!(decoded.eviction_batch_limit, 0);
}

#[test]
fn the_eviction_count_budget_bounds_the_first_batch_and_zero_does_no_work() {
    for (pressure_limit, index_limit) in [(1, 0), (0, 1)] {
        for count_limit in [0, 1] {
            for batch_limit in [0, 64] {
                let dir = tempdir().unwrap();
                let engine = TemporalEngine::with_local_dirs(16 << 20,
                    dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"));
                engine.load_shard(1);
                for index in 0..64 {
                    assert!(engine.execute(ExecuteRequest {
                        shard_id: 1,
                        command: Command::StringSet {
                            key: format!("budget-{index:04}"), value: vec![b'v'; 128],
                        },
                    }).status.ok);
                }
                let runtime = DataNodeRuntime::new_without_workers_with_options(engine,
                    DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 });
                let resident = runtime.engine().bucket_index_resident_bytes(1);
                assert!(resident > 1);
                let frontier = runtime.engine().storage_dump_wal_sequence(1);
                let round = runtime.run_storage_manager_once(1, StorageManagerOptions {
                    enable_prepare: false, enable_wal_reclaim: false,
                    enable_expire: false, enable_block_gc: false, enable_index_gc: false,
                    enable_block_compaction: false, enable_metrics_reap: false,
                    enable_evict: true,
                    eviction_memory_pressure_threshold: pressure_limit,
                    index_resident_limit_bytes: index_limit,
                    eviction_count_limit: count_limit,
                    eviction_batch_limit: batch_limit,
                    ..Default::default()
                });
                assert!(round.status.ok, "{:?}", round.status);
                let report = round.eviction.as_ref().unwrap();
                assert!(report.pressure_gate_open);
                let expected_victims = count_limit.min(batch_limit);
                assert_eq!(report.selected_victims.len(), expected_victims);
                assert_eq!(report.bucket_index_buckets_released, expected_victims);
                assert_eq!(report.dropped_object_count, 0);
                assert_eq!(report.bucket_index_bytes_before, resident);
                if expected_victims == 0 {
                    assert_eq!(report.skipped_reason, if count_limit == 0 {
                        "eviction_count_limit"
                    } else {
                        "eviction_batch_limit"
                    });
                    assert!(report.dump_manifest_ids.is_empty());
                    assert_eq!(runtime.engine().storage_dump_wal_sequence(1), frontier);
                    assert_eq!(runtime.engine().bucket_index_resident_bytes(1), resident);
                } else {
                    assert!(report.skipped_reason.is_empty());
                    assert!(runtime.engine().bucket_index_resident_bytes(1) < resident);
                }
                drop(runtime);
                let reopened = TemporalEngine::with_local_dirs(16 << 20,
                    dir.path().join("cache-reopened"), dir.path().join("blocks"), dir.path().join("indexes"));
                reopened.load_shard(1);
                for index in 0..64 {
                    assert_eq!(reopened.execute(ExecuteRequest {
                        shard_id: 1,
                        command: Command::StringGet { key: format!("budget-{index:04}") },
                    }).response, CommandResponse::Bytes { value: Some(vec![b'v'; 128]) });
                }
            }
        }
    }
}

#[test]
fn a_cycle_with_zero_eviction_batch_does_no_work_under_pressure() {
    for (pressure_limit, index_limit) in [(1, 0), (0, 1)] {
        for batch_limit in [0, 1] {
            let dir = tempdir().unwrap();
            let engine = TemporalEngine::with_local_dirs(16 << 20,
                dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"));
            engine.load_shard(1);
            for index in 0..64 {
                assert!(engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet { key: format!("cycle-budget-{index:04}"), value: vec![b'v'; 128] },
                }).status.ok);
            }
            let resident = engine.bucket_index_resident_bytes(1);
            assert!(resident > 1);
            let frontier = engine.storage_dump_wal_sequence(1);
            let round = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
                shard_id: 1,
                enable_prepare: false, enable_wal_reclaim: false, enable_expire: false,
                enable_block_reclaim: false, enable_block_compaction: false, enable_index_gc: false,
                enable_evict: true, eviction_dump_before_evict: true,
                eviction_memory_pressure_threshold: pressure_limit,
                index_resident_limit_bytes: index_limit,
                eviction_batch_limit: batch_limit,
                ..Default::default()
            });
            assert!(round.completed, "{round:?}");
            let report = round.eviction_report.as_ref().unwrap();
            assert!(report.pressure_gate_open, "{report:?}");
            assert_eq!(report.selected_victims.len(), batch_limit);
            assert_eq!(report.bucket_index_buckets_released, batch_limit);
            assert_eq!(report.dropped_object_count, 0);
            if batch_limit == 0 {
                assert_eq!(report.skipped_reason, "eviction_batch_limit");
                assert!(report.dump_manifest_ids.is_empty());
                assert_eq!(engine.storage_dump_wal_sequence(1), frontier);
                assert_eq!(engine.bucket_index_resident_bytes(1), resident);
            } else {
                assert!(report.skipped_reason.is_empty());
                assert!(report.dump_manifest_ids.is_empty());
                assert_eq!(engine.storage_dump_wal_sequence(1), frontier);
                assert!(engine.bucket_index_resident_bytes(1) < resident);
            }
            drop(engine);
            let reopened = TemporalEngine::with_local_dirs(16 << 20,
                dir.path().join("cache-reopened"), dir.path().join("blocks"), dir.path().join("indexes"));
            reopened.load_shard(1);
            for index in 0..64 {
                assert_eq!(reopened.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet { key: format!("cycle-budget-{index:04}") },
                }).response, CommandResponse::Bytes { value: Some(vec![b'v'; 128]) });
            }
        }
    }
}

#[test]
fn the_periodic_expire_stage_takes_a_bounded_window_each_round() {
    // The periodic loop passed `ShardExpirySweepRequest::default()`, whose limits are 0 -- and the
    // window code says plainly that "zero limits mean no limit". So every tick walked the WHOLE
    // deadline map, hot and cold, for every loaded shard, while the on-demand cycle passed 128 and
    // carried a cursor. Measured by ablation, that stage was 201.5 ms at 20k objects.
    //
    // This test was originally built around a CURSOR, and that mechanism is gone.
    //
    // The sweep used to walk the deadlines in KEY order, so a window from the start landed on
    // whatever sorted first -- live or not -- and only a resuming cursor let later rounds reach
    // the expired tail. The fixture below still carries a live prefix sorted ahead of the expired
    // keys because of that.
    //
    // Since the deadlines gained a deadline-ordered view, the due keys ARE the front: the live
    // prefix is never examined, the walk stops at the first deadline in the future, and progress
    // needs no cursor because removing a due key shrinks the prefix. The live prefix is kept as a
    // control -- it must still be there afterwards, untouched -- rather than as the obstacle it
    // used to be.
    //
    // What remains worth asserting is the BOUND: one round must take at most its window, and
    // successive rounds must finish the job.
    const LIVE_PREFIX: usize = 20;
    const EXPIRED: usize = 20;
    const WINDOW: usize = 4;

    fn runtime_with_a_live_prefix() -> DataNodeRuntime {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        // Sorted before the expired ones, so they are what a window from the start lands on.
        for index in 0..LIVE_PREFIX {
            let key = format!("aaa-live-{index:04}");
            assert!(engine
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet { key: key.clone(), value: vec![b'v'; 32] },
                })
                .status
                .ok);
            assert!(engine
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::CommonExpire { key, ttl_ms: 10 * 60 * 1000 },
                })
                .status
                .ok);
        }
        for index in 0..EXPIRED {
            let key = format!("zzz-dead-{index:04}");
            assert!(engine
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet { key: key.clone(), value: vec![b'v'; 32] },
                })
                .status
                .ok);
            assert!(engine
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::CommonExpire { key, ttl_ms: 1 },
                })
                .status
                .ok);
        }
        std::thread::sleep(std::time::Duration::from_millis(30));
        DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        )
    }

    // CONTROL: the shipped default clears this fixture in one round -- because its bound is
    // LARGER than the fixture, not because it is unbounded.
    //
    // This wording is deliberate. When this test was written the default WAS 0, meaning no bound,
    // and the assertion below read as "the default is unbounded". It is not any more: the default
    // is now the cycle's 128 hot / 8 cold. The assertion still passes, but for a different reason
    // than it used to, and a control that passes for a reason it does not state is worth nothing.
    //
    // What it pins now is that the shipped bound comfortably exceeds a small store, so ordinary
    // expiry is not slowed by it -- which is the property that actually matters to a deployment,
    // and which a too-small default would break loudly here.
    let default_bound = StorageManagerOptions::default().max_expire_hot_buckets_per_round;
    assert!(
        default_bound > EXPIRED,
        "this control only means something while the default bound ({default_bound}) exceeds \
         the fixture ({EXPIRED}); raise the fixture or rewrite the control"
    );
    let unbounded = runtime_with_a_live_prefix();
    let cleared = unbounded.run_storage_manager_once(1, StorageManagerOptions::default());
    assert!(
        cleared.executed_stages.iter().any(|stage| stage == "expire"),
        "expire must run: {:?}",
        cleared.executed_stages
    );
    assert_eq!(
        unbounded.stats().expired_records_removed,
        EXPIRED as u64,
        "the shipped default must clear a store smaller than its own per-round bound"
    );

    // Bounded, ONE round: the window is what limits it.
    //
    // The old form of this assertion ran many rounds and required that they had NOT finished,
    // which only held because each round wasted its window on live keys it could not remove.
    // Now a round spends its whole window on due keys, so "not finished yet" is no longer a
    // statement about the bound -- the bound is what ONE round takes.
    let bounded = runtime_with_a_live_prefix();
    let options = StorageManagerOptions {
        max_expire_hot_buckets_per_round: WINDOW,
        max_expire_cold_buckets_per_round: WINDOW,
        // One slice a round: this test is about the key bound, not the time budget.
        expire_round_budget_micros: 0,
        ..StorageManagerOptions::default()
    };
    bounded.run_storage_manager_once(1, options.clone());
    let after_one = bounded.stats().expired_records_removed;
    assert!(
        after_one > 0,
        "a bounded round removed nothing, so the window is not reaching the expired keys at all"
    );
    assert!(
        after_one <= WINDOW as u64,
        "one bounded round removed {after_one} with a window of {WINDOW} -- the bound is not \
         binding"
    );

    // And successive rounds finish the job, so the bound paces the work without stalling it.
    let rounds = EXPIRED / WINDOW + 3;
    for _ in 0..rounds {
        bounded.run_storage_manager_once(1, options.clone());
    }
    let removed = bounded.stats().expired_records_removed;
    assert_eq!(
        removed, EXPIRED as u64,
        "after {rounds} further bounded rounds the sweep should have cleared all {EXPIRED} \
         expired keys, but removed {removed}"
    );

    // That equality is also the control on the live prefix: those {LIVE_PREFIX} keys carry no
    // deadline at all, so removing one would be counted here and push the total ABOVE
    // {EXPIRED}. Exactly {EXPIRED} means the sweep took the due keys and nothing else.
}

/// Does the PERIODIC loop -- the one `bin/server.rs` starts -- actually reclaim the logs?
///
///   cargo test -p temporalstore-rust --lib what_the_periodic_loop_reclaims -- --ignored --nocapture
///
/// `bin/server.rs` says the scheduler runs "Dump, WAL and index-log reclaim ... the same phases
/// the cycle endpoint runs", and its banner prints `phases=prepare,reclaim,...`. Reading the call
/// graph says otherwise: `gc_before_sequence` is the only thing that truncates either log, and
/// nothing the periodic loop calls reaches it. This measures rather than argues, and carries the
/// on-demand cycle as a POSITIVE CONTROL so "nothing moved" cannot be mistaken for "the fixture
/// had nothing to reclaim".
#[test]
#[ignore]
fn what_the_periodic_loop_reclaims() {
    fn first_record_offset(engine: &TemporalEngine, shard_id: crate::types::ShardId) -> u64 {
        engine
            .write_ahead_log_store()
            .scan(shard_id, 0, u64::MAX, u64::MAX)
            .expect("scan")
            .first()
            .map(|(offset, _)| *offset)
            .unwrap_or(0)
    }
    fn record_count(engine: &TemporalEngine, shard_id: crate::types::ShardId) -> usize {
        engine
            .write_ahead_log_store()
            .scan(shard_id, 0, u64::MAX, u64::MAX)
            .expect("scan")
            .len()
    }

    fn build(records: usize) -> TemporalEngine {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        for index in 0..records {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("reclaim-{index:06}"),
                    value: vec![b'v'; 64],
                },
            });
        }
        engine
    }

    // The record trigger, named explicitly: the shipped gate is byte-denominated at 128 MiB and
    // this fixture writes kilobytes, so under the bare default both arms would decline and the
    // probe would print two zeroes. See `the_running_scheduler_reaches_every_phase`.
    fn cadence() -> StorageManagerOptions {
        StorageManagerOptions {
            min_undumped_wal_records: 1_000,
            ..StorageManagerOptions::default()
        }
    }
    let records = cadence().min_undumped_wal_records as usize + 512;

    // ARM A: the periodic loop, run enough times that no threshold can be the explanation.
    let periodic_engine = build(records);
    let before_low = first_record_offset(&periodic_engine, 1);
    let before_count = record_count(&periodic_engine, 1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        periodic_engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    for _ in 0..6 {
        runtime.run_storage_manager_once(1, cadence());
    }
    let periodic_engine = runtime.engine();
    let after_low = first_record_offset(&periodic_engine, 1);
    let after_count = record_count(&periodic_engine, 1);

    // ARM B, the POSITIVE CONTROL: the same fixture through the on-demand cycle.
    let cycle_engine = build(records);
    let control_before = record_count(&cycle_engine, 1);
    for _ in 0..6 {
        cycle_engine.run_storage_manager_cycle(crate::engine::reports::StorageManagerCycleRequest {
            shard_id: 1,
            ..crate::engine::reports::StorageManagerCycleRequest::default()
        });
    }
    let control_after = record_count(&cycle_engine, 1);
    let control_low = first_record_offset(&cycle_engine, 1);

    eprintln!("  [periodic]  {before_count:>6} records (first offset {before_low}) -> {after_count:>6} (first offset {after_low})");
    eprintln!("  [cycle   ]  {control_before:>6} records -> {control_after:>6} (first offset {control_low})");
    eprintln!(
        "  periodic reclaimed {} records; the cycle reclaimed {}",
        before_count.saturating_sub(after_count),
        control_before.saturating_sub(control_after)
    );
}

#[test]
fn the_periodic_loop_actually_reclaims_the_write_ahead_log() {
    // The stage was named `reclaim_wal` and reclaimed nothing. `gc_before_sequence` is the only
    // thing that truncates the log, and its production callers were the cycle endpoint, an
    // explicit /gc request, and the embedded proxy's own thread -- none of them this loop. So a
    // server started as shipped grew its log for ever unless something outside asked.
    //
    // Measured before the fix, six rounds on 1,512 records: 0 reclaimed. Six rounds of the
    // on-demand cycle on the same fixture: 1,511.
    fn record_count(engine: &TemporalEngine) -> usize {
        engine
            .write_ahead_log_store()
            .scan(1, 0, u64::MAX, u64::MAX)
            .expect("scan")
            .len()
    }
    fn build(records: usize) -> TemporalEngine {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        for index in 0..records {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("reclaim-{index:06}"),
                    value: vec![b'v'; 64],
                },
            });
        }
        engine
    }
    fn run(engine: TemporalEngine, options: StorageManagerOptions) -> TemporalEngine {
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        for _ in 0..4 {
            runtime.run_storage_manager_once(1, options.clone());
        }
        runtime.engine()
    }

    // The record trigger, named explicitly: reclaim follows a DUMP, the shipped gate releases one
    // on 128 MiB of bytes, and this fixture writes kilobytes. Under the bare default no dump is
    // released, nothing is reclaimed, and this test would be asserting the gate rather than the
    // reclaim it is about. See `the_running_scheduler_reaches_every_phase`.
    fn cadence() -> StorageManagerOptions {
        StorageManagerOptions {
            min_undumped_wal_records: 1_000,
            ..StorageManagerOptions::default()
        }
    }
    let records = cadence().min_undumped_wal_records as usize + 256;

    // THE PERIODIC PASS DROPS ONLY WHOLE SEALED PIECES, oldest first, stopping at the first piece
    // that still holds a record the dump does not cover, and never rewrites the active piece. So the
    // fixture rolls small pieces: at the shipped 256 KiB roll these records sit in the active piece
    // alone, and there is nothing a whole-pieces pass may take. Records below the floor that share
    // the active piece with live ones wait for that piece to roll.
    //
    // This guard used to assert that the rounds shrink a log held entirely in the active piece,
    // which pinned the active-piece rewrite the periodic pass no longer does.
    crate::wal::set_wal_segment_bytes_for_test(Some(4 * 1024));
    let engine = build(records);
    let before = record_count(&engine);
    let sealed_before = engine.write_ahead_log_store().sealed_piece_last_sequences_for_test(1).len();
    assert!(sealed_before >= 2, "the fixture sealed only {sealed_before} pieces");
    let epoch_before = engine.write_ahead_log_store().gc_epoch_for_test(1);
    let engine = run(engine, cadence());
    let after = record_count(&engine);
    assert!(
        after < before,
        "the periodic loop must reclaim the sealed pieces the dump covers: {before} records before, {after} after"
    );
    let sealed_after = engine.write_ahead_log_store().sealed_piece_last_sequences_for_test(1).len();
    assert!(
        sealed_after < sealed_before,
        "no sealed piece was dropped: {sealed_before} sealed pieces before the rounds, {sealed_after} after"
    );
    // THE RETAIN POINT IS THE PLAN'S, NOT THE DUMP FRONTIER. The plan holds the log from the oldest
    // record a dirty bucket still needs, which can sit well below the newest dump's sequence; the
    // pass truncates to that point and no further. Measured on this fixture: frontier 1256, sealed
    // pieces ending 210..1230 correctly kept.
    let plan = engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
    assert!(plan.safe_to_reclaim, "the plan refused after the rounds: {:?}", plan.blocker_reasons);
    let retain = plan.retain_from_wal_sequence;
    let below: Vec<u64> = engine
        .write_ahead_log_store()
        .sealed_piece_last_sequences_for_test(1)
        .into_iter()
        .filter(|last| *last < retain)
        .collect();
    assert!(
        below.is_empty(),
        "every sealed piece wholly below the retain point {retain} must be dropped; left with last sequences {below:?}"
    );
    assert_eq!(
        engine.write_ahead_log_store().gc_epoch_for_test(1),
        epoch_before,
        "the periodic pass rewrote the active piece"
    );

    // CONTROL: the same rounds with the stage switched off must reclaim NOTHING. Without this,
    // the assertion above would also pass on any unrelated path that happened to shrink the log,
    // and it is the stage under test that has to be responsible.
    let control = build(records);
    let control_before = record_count(&control);
    let control = run(control, StorageManagerOptions { enable_block_gc: false, ..cadence() });
    let control_after = record_count(&control);
    assert_eq!(
        control_after, control_before,
        "with page collection disabled nothing may shrink the log: {control_before} -> {control_after}"
    );
    crate::wal::set_wal_segment_bytes_for_test(None);
}

/// A retention cursor handed to the loop a server actually starts must reach all three decisions.
///
/// The engine has honoured these cursors for some time, but only as ARGUMENTS.
/// `StorageManagerCycleRequest` carries the two lists and is reachable over the wire
/// (`POST /storage_manager/cycle`); `StorageManagerOptions` carried neither, and
/// `start_storage_manager_scheduler_for_all_shards` -- the loop server.rs starts unconditionally
/// every 30 s -- takes `StorageManagerOptions`. So the default entry point was the one that could
/// not be told about a reader, and all four of its lifecycle requests plus both of its plan calls
/// passed `Vec::new()` because there was nothing else to pass.
///
/// THE THREE HALVES ARE ASSERTED SEPARATELY, each behind its own denominator, because they are
/// three decisions reached in three files and they are not equally reversible. The write-ahead log
/// floor (`storage_wal_reclaim_plan` -> `gc_before_sequence`) drops records; the index-log floor
/// (`apply_periodic_index_gc` -> `gc_before_sequence_limited`) drops index-log records; the prune
/// (`bucket_dump_manifest_prune_plan_at`) deletes DUMPS, and a deleted dump is the thing a node
/// rebuilt through `POST /server/storage/dumps/install` would have restored from -- unlike a
/// reclaimed log record, nothing regenerates it.
///
/// A count across them reads full on any one, which is exactly the shape that let this sit unfed:
/// the mechanism was whole and well covered at the engine's own entry. The third half is here
/// because the mutation run PROVED it was needed -- with two halves this guard passed with
/// `apply_periodic_index_gc` reverted, one fix live and one silently unguarded.
///
/// Each half carries a CONTROL arm with no cursor, so "the cursor held it" cannot be satisfied by
/// a round that simply did no work.
#[test]
fn a_retention_cursor_reaches_the_loop_a_server_actually_starts() {
    fn build(dir: &std::path::Path, records: usize) -> TemporalEngine {
        let engine = TemporalEngine::with_local_dirs(
            1 << 20,
            dir.join("cache"),
            dir.join("blocks"),
            dir.join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..records {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("retention-{index:06}"),
                    value: vec![b'v'; 64],
                },
            });
        }
        engine
    }
    fn run(engine: TemporalEngine, options: StorageManagerOptions) -> TemporalEngine {
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        for _ in 0..4 {
            runtime.run_storage_manager_once(1, options.clone());
        }
        runtime.engine()
    }
    // The record trigger, named explicitly, and shared by BOTH arms so the cursor stays the only
    // difference between them. Every decision this test reaches is downstream of a dump, the
    // shipped gate releases one on 128 MiB of bytes, and these fixtures write kilobytes -- so
    // under the bare default both arms would decline and the controls would pass vacuously. See
    // `the_running_scheduler_reaches_every_phase`.
    fn cadence() -> StorageManagerOptions {
        StorageManagerOptions {
            min_undumped_wal_records: 1_000,
            ..StorageManagerOptions::default()
        }
    }
    // Sequence 1 in both logs: behind everything this fixture writes, and still above zero, so the
    // plan clamps to it rather than refusing outright (a zero floor reclaims nothing and would
    // make this pass for the wrong reason).
    fn pinned() -> StorageManagerOptions {
        StorageManagerOptions {
            follower_replay_cursors: vec![crate::engine::reports::BucketDumpFollowerReplayCursor {
                follower_id: "reader-held-behind".to_string(),
                shard_id: 1,
                wal_sequence: 1,
                index_log_sequence: 1,
            }],
            ..cadence()
        }
    }

    let records = cadence().min_undumped_wal_records as usize + 256;

    // ---- HALF ONE: the write-ahead log floor. Its own denominator and its own control. ----
    fn wal_records(engine: &TemporalEngine) -> usize {
        engine
            .write_ahead_log_store()
            .scan(1, 0, u64::MAX, u64::MAX)
            .expect("scan")
            .len()
    }

    let wal_control_dir = tempfile::tempdir().unwrap();
    let wal_control = build(wal_control_dir.path(), records);
    let wal_before = wal_records(&wal_control);
    assert!(
        wal_before > 0,
        "DENOMINATOR: the fixture must leave write-ahead log records to reclaim, got {wal_before}"
    );
    let wal_control = run(wal_control, cadence());
    let wal_control_after = wal_records(&wal_control);
    assert!(
        wal_control_after < wal_before,
        "CONTROL: with no cursor the loop must reclaim this log, or the treatment below proves \
         nothing: {wal_before} records before, {wal_control_after} after"
    );

    let wal_pinned_dir = tempfile::tempdir().unwrap();
    let wal_pinned = build(wal_pinned_dir.path(), records);
    let wal_pinned_before = wal_records(&wal_pinned);
    let wal_pinned = run(wal_pinned, pinned());
    let wal_pinned_after = wal_records(&wal_pinned);
    assert!(
        wal_pinned_after > wal_control_after,
        "a cursor at sequence 1 must hold the log the uncursored arm freed: cursored kept \
         {wal_pinned_after} of {wal_pinned_before}, uncursored kept {wal_control_after} of \
         {wal_before}"
    );

    // ---- HALF TWO: the bucket-dump manifest prune. Its own denominator and its own control. ----
    //
    // This half is the one the log counts above cannot see. It is reached through a DIFFERENT
    // request field on a DIFFERENT stage (`reclaim_index`, the only one of the four carrying
    // `prune_bucket_dump_manifests: true`), so half one can pass with this still unfed.
    fn manifest_count(engine: &TemporalEngine) -> usize {
        engine.list_bucket_dump_manifests(1).len()
    }
    fn build_with_dumps(dir: &std::path::Path) -> TemporalEngine {
        let engine = build(dir, 64);
        // Several generations, so there are older dumps for a prune to take. Each write dirties
        // the same bucket again, so each manifest sits above the last.
        for generation in 0..3 {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "retention-anchor".to_string(),
                    value: format!("generation-{generation}").into_bytes(),
                },
            });
            engine
                .create_bucket_dump_manifest(1, Vec::new())
                .expect("fixture dump manifest");
        }
        engine
    }

    let prune_control_dir = tempfile::tempdir().unwrap();
    let prune_control = build_with_dumps(prune_control_dir.path());
    let prune_before = manifest_count(&prune_control);
    assert!(
        prune_before >= 2,
        "DENOMINATOR: pruning is vacuous without older dumps to take, got {prune_before}"
    );
    let prune_control = run(prune_control, cadence());
    let prune_control_after = manifest_count(&prune_control);
    assert!(
        prune_control_after < prune_before,
        "CONTROL: with no cursor the loop must prune older dumps, or the treatment below proves \
         nothing: {prune_before} manifests before, {prune_control_after} after"
    );

    let prune_pinned_dir = tempfile::tempdir().unwrap();
    let prune_pinned = build_with_dumps(prune_pinned_dir.path());
    let prune_pinned_before = manifest_count(&prune_pinned);
    let prune_pinned = run(prune_pinned, pinned());
    let prune_pinned_after = manifest_count(&prune_pinned);
    assert!(
        prune_pinned_after > prune_control_after,
        "a cursor behind every dump must keep the one it would restore from: cursored kept \
         {prune_pinned_after} of {prune_pinned_before}, uncursored kept {prune_control_after} of \
         {prune_before}"
    );

    // ---- HALF THREE: the index-log floor, which neither count above can see. ----
    //
    // `apply_periodic_index_gc` is handed a `StorageLifecycleRequest` that CARRIES both lists and
    // built its reclaim plan with an empty pair anyway, so a caller that supplied a cursor had it
    // honoured by the prune in the same request and dropped for the truncation. One request, two
    // answers, disagreeing about who is still reading.
    //
    // Asserted on the FLOOR the report carries rather than on bytes removed. The floor is the
    // decision -- `storage_index_gc_report` hands it straight to `gc_before_sequence_limited`.
    // A round under the byte gate no longer builds the floor at all, so the gate is forced to 0
    // for this arm rather than growing the fixture to 16,000 records. Halves one and two both passed with this reverted,
    // which is why it needs its own arm rather than a shared count.
    let floor_dir = tempfile::tempdir().unwrap();
    let floor_engine = build_with_dumps(floor_dir.path());
    fn index_gc_request(
        cursors: Vec<crate::engine::reports::BucketDumpFollowerReplayCursor>,
    ) -> crate::engine::reports::StorageLifecycleRequest {
        crate::engine::reports::StorageLifecycleRequest {
            shard_id: 1,
            purge_delayed_destroy: true,
            prune_bucket_dump_manifests: true,
            roll_forward_bucket_dump_installs: true,
            follower_replay_cursors: cursors,
            ..crate::engine::reports::StorageLifecycleRequest::default()
        }
    }
    // PAST THE BYTE GATE, forced on this small fixture: a round under the gate builds no reclaim
    // plan and reports no floor, so the cursor plumbing is only visible where the floor is built.
    let floor_of = |cursors| {
        crate::engine::with_periodic_index_gc_bytes_threshold_for_test(0, || {
            floor_engine.apply_periodic_index_gc(
                index_gc_request(cursors),
                None,
                crate::engine::reports::DEFAULT_INDEX_GC_MAX_ENTRIES_PER_ROUND,
            )
        })
        .retain_from_index_log_sequence
        .expect("past the byte gate the collection computes its floor")
    };
    let uncursored_floor = floor_of(Vec::new());
    assert!(
        uncursored_floor > 2,
        "DENOMINATOR: with no cursor the floor must sit above the sequence the cursor below names, \
         or clamping to it cannot show: {uncursored_floor}"
    );
    let cursored_floor = floor_of(vec![
        crate::engine::reports::BucketDumpFollowerReplayCursor {
            follower_id: "reader-held-behind".to_string(),
            shard_id: 1,
            wal_sequence: 1,
            index_log_sequence: 1,
        },
    ]);
    assert!(
        cursored_floor < uncursored_floor,
        "the cursor on the request must clamp the index-log floor it is handed: cursored floor \
         {cursored_floor}, uncursored floor {uncursored_floor}"
    );
}

/// PLANT for the guard below: with the trigger weighing the bytes below the retain floor again,
/// the same loop must NOT reclaim -- a log whose every key was written and dumped once reads about
/// 82% live under that measure, and no round runs. Red by the guard's own message, so this passes
/// only if the guard fails for the reason the live-item trigger fixed.
#[test]
#[should_panic(expected = "the periodic loop must reclaim index-log records")]
fn the_periodic_loop_does_not_reclaim_when_the_trigger_weighs_bytes_below_the_floor() {
    use std::sync::atomic::Ordering;
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            crate::engine::PLANT_INDEX_GATE_WEIGHS_BYTES_BELOW_THE_FLOOR.store(false, Ordering::SeqCst);
        }
    }
    let _reset = Reset;
    crate::engine::PLANT_INDEX_GATE_WEIGHS_BYTES_BELOW_THE_FLOOR.store(true, Ordering::SeqCst);
    the_periodic_loop_actually_reclaims_the_index_log();
}

#[test]
fn the_periodic_loop_actually_reclaims_the_index_log() {
    // Collection needs superseded items, not merely empty sequence-claim records.
    // Default command records carry no items; one subsequent Dump then contains
    // the only item copy and correctly stays above the live-density trigger.
    // Use the existing full-record fixture mode for this collector control only.
    struct FullRecordReset(bool);
    impl Drop for FullRecordReset {
        fn drop(&mut self) {
            crate::engine::FULL_INDEX_RECORD_FOR_TEST.with(|cell| cell.set(self.0));
        }
    }
    let _full_records = FullRecordReset(
        crate::engine::FULL_INDEX_RECORD_FOR_TEST.with(|cell| cell.replace(true)),
    );
    // #1470 gave this loop its write-ahead log reclaim and left the index log open, because
    // `storage_index_gc_report` is engine-internal and takes a cycle request for its thresholds.
    // Until this, the index log was truncated only by the cycle endpoint, an explicit /gc request,
    // or the embedded proxy's own thread -- so a server started as shipped grew it for ever, the
    // same way it grew the write-ahead log.
    //
    // The fixture is large on purpose. The shipped gate needs BOTH triggers, ANDed: at least
    // `DEFAULT_INDEX_GC_INDEX_LOG_BYTES_THRESHOLD` of index log AND at least
    // `DEFAULT_INDEX_GC_USAGE_RATIO_TRIGGER_BASIS_POINTS` removable. Testing at a tuned-down
    // threshold would exercise a gate no deployment runs, so the fixture is sized to the shipped
    // one instead.
    //
    // The size is read off `what_the_index_gc_gate_says`, the ignored printer below, not computed
    // from a remembered record width. It prints, at 16,000 records:
    //
    //   bytes_before=893504 threshold=1048576 usage=0bp trigger=5000bp
    //
    // which was 55.84 B per index-log record. A fixed count sized from that went red twice for
    // reasons that had nothing to do with this test's subject: `16000 before, 16000 after` when
    // the trigger moved to 1 MiB, and a fixed count stays one record-width change from the same. So
    // the fixture now measures the log instead of counting records (see `runtime_with_records`),
    // and asserts the precondition before the rounds.
    fn index_log_records(engine: &TemporalEngine, shard_id: crate::types::ShardId) -> usize {
        engine
            .index_log_store()
            .scan(shard_id, 0, u64::MAX, u64::MAX)
            .map(|records| records.len())
            .unwrap_or(0)
    }

    // THE FIXTURE SIZES ITSELF. It used to write a fixed 24,000 records, sized from a measured
    // record width, so a narrower on-disk record would leave the log under the 1 MiB floor, the
    // stage would correctly do nothing, and the test would read `N before, N after` with nothing
    // to say why. Now it writes until the index log is a quarter past its collection floor,
    // and the CONTROL writes exactly as many records. Dump cadence is independent: the
    // byte-only default declines this small WAL, while this collector fixture explicitly opts
    // into the supported record trigger. Neither index-collection threshold is lowered.
    const WRITE_CHUNK: usize = 1_000;
    const MAX_RECORDS: usize = 400_000;
    fn write_records(engine: &TemporalEngine, from: usize, to: usize) {
        for index in from..to {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("index-gc-{index:06}"),
                    value: vec![b'v'; 64],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }
    }

    /// Write records until the index log is past `target` bytes (or exactly `records` when given),
    /// and return the runtime, the record count in the log, and how many records were written.
    fn runtime_with_records(sizing: Result<u64, usize>) -> (DataNodeRuntime, usize, usize) {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let written = match sizing {
            Ok(target) => {
                let mut written = 0;
                while engine.index_log_store().log_len_bytes(1) < target {
                    assert!(written < MAX_RECORDS,
                        "PRECONDITION: {MAX_RECORDS} records did not grow the index log past {target} bytes");
                    write_records(&engine, written, written + WRITE_CHUNK);
                    written += WRITE_CHUNK;
                }
                written
            }
            Err(records) => {
                write_records(&engine, 0, records);
                records
            }
        };
        let before = index_log_records(&engine, 1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        (runtime, before, written)
    }

    fn collector_cadence() -> StorageManagerOptions {
        StorageManagerOptions {
            min_undumped_wal_records: 1,
            min_undumped_wal_bytes: 0,
            ..StorageManagerOptions::default()
        }
    }

    fn physical_frames(path: &std::path::Path) -> usize {
        let mut reader = std::io::BufReader::new(std::fs::File::open(path).unwrap());
        let mut frames = 0;
        while crate::log_framing::read_frame(&mut reader).unwrap().is_some() {
            frames += 1;
        }
        frames
    }

    fn records_by_sequence(engine: &TemporalEngine) -> Vec<(u64, Vec<u8>)> {
        let records: Vec<_> = engine.index_log_store().scan(1, 0, u64::MAX, u64::MAX)
            .unwrap().into_iter().map(|(_, raw)| {
                let payload = crate::log_framing::decode_line(&raw).unwrap();
                let head: crate::index_log::IndexRecordHead = crate::index_log::decode_index_payload(payload).unwrap();
                assert_eq!(head.shard_id, 1);
                (head.sequence, raw)
            }).collect();
        assert!(records.windows(2).all(|pair| pair[0].0 < pair[1].0));
        records
    }

    // The index collector's shipped byte floor remains unchanged.
    let floor = StorageManagerCycleRequest::default().index_gc_index_log_bytes_threshold;
    assert!(floor > 0, "the shipped byte floor is what this test exercises");
    let target = floor + floor / 4;
    let (runtime, before, written) = runtime_with_records(Ok(target));
    assert!(before > 0, "the fixture must write index-log records, got {before}");
    let seeded_items = runtime.engine().index_log_store().appended_item_totals(1);
    assert!(seeded_items.items >= written as u64,
        "PRECONDITION: collector seed must contain real item copies: {seeded_items:?}, writes {written}");
    let original_records = records_by_sequence(&runtime.engine());
    assert_eq!(original_records.len(), before);
    let original_tail = original_records.last().unwrap().0;
    let first_piece = runtime.engine().index_log_store().validation_sealed_paths_for_test(1)
        .first().expect("the fixture must seal an original piece").clone();
    let first_piece_bytes = std::fs::metadata(&first_piece).unwrap().len();
    {
        let engine = runtime.engine();
        let dump_at = floor;
        let log_bytes = engine.index_log_store().log_len_bytes(1);
        assert!(
            log_bytes > dump_at,
            "PRECONDITION: the index log ({log_bytes} bytes, {written} records) must be above \
             the 1 MiB floor = {dump_at} before the rounds, or the stage has nothing to do"
        );
    }
    let shipped = StorageManagerOptions::default();
    let undumped = runtime.engine().undumped_wal_bytes_above_oldest_dirty(1);
    assert!(shipped.min_undumped_wal_bytes > undumped,
        "PRECONDITION: the collector fixture must not cross the default Dump byte gate");
    let default_round = runtime.run_storage_manager_once(1, shipped);
    assert!(default_round.lifecycle_report.as_ref()
        .and_then(|lifecycle| lifecycle.dump_manifest.as_ref()).is_none(),
        "index-log pressure must not release a Dump below its default byte gate");
    assert!(index_log_records(&runtime.engine(), 1) >= before,
        "the unreflected fixture must not be reclaimed by the default round");
    // What each round did, kept for the failure message: which stages ran and what they dumped.
    // A sealed piece is read twice: complete typed validation, then survivor rewrite from the
    // same descriptor. Both passes spend the physical-frame budget. Count the actual first
    // piece rather than averaging pieces with differently sized records.
    //
    // AND HOW MANY THE DUMP NEEDS. The reclaim_index stage writes no dump: every dump is the
    // reclaim_wal stage's, capped at `max_dump_buckets_per_round` buckets a round, and the
    // collection's floor waits on the dirty buckets those dumps have not reached yet. So the
    // collecting rounds start after ceil(dirty buckets / cap) dumping rounds, read off the first
    // round's pressure (taken at the START of the round, so it is the fixture's own dirty set).
    let budget = crate::engine::reports::DEFAULT_INDEX_GC_MAX_ENTRIES_PER_ROUND;
    let dump_cap = StorageManagerOptions::default().max_dump_buckets_per_round.max(1);
    let per_piece = physical_frames(&first_piece);
    assert!(per_piece > 0);
    let rewrite_rounds = 2 * per_piece.div_ceil(budget.max(1));
    let mut due_by = rewrite_rounds + 2;
    let mut max_rounds = 64usize;
    let mut rounds = Vec::new();
    let mut reclaimed_at = None;
    let mut original_held = before;
    let mut post_dump_deadline = false;
    let mut round = 0usize;
    while round < max_rounds {
        let report = runtime.run_storage_manager_once(1, collector_cadence());
        if round == 0 {
            assert_eq!(report.pressure.dirty_bucket_count, default_round.pressure.dirty_bucket_count,
                "the below-byte-gate round must preserve the pending bucket set");
            let drain_rounds = report.pressure.dirty_bucket_count.div_ceil(dump_cap);
            assert!(drain_rounds > 0, "PRECONDITION: the fixture left no dirty bucket to dump");
            due_by += drain_rounds;
            max_rounds = max_rounds.max(due_by + 8);
        }
        let dumped = report
            .lifecycle_report
            .as_ref()
            .and_then(|lifecycle| lifecycle.dump_manifest.as_ref())
            .map(|manifest| manifest.bucket_ids.len());
        if !post_dump_deadline && dumped.is_none() && report.pressure.dirty_bucket_count == 0 {
            // Pressure preparation reads the fixed active extent before retirement can start.
            // Once Dumps drain, this fixture has no writer extending that extent. Its final
            // decode step yields; the next round consumes the completed scalar pressure view.
            let active = runtime.engine().index_log_store().active_validation_path_for_test(1);
            let pressure_rounds = physical_frames(&active).div_ceil(budget.max(1)) + 1;
            due_by = round + pressure_rounds + rewrite_rounds + 2;
            max_rounds = max_rounds.max(due_by + 1);
            post_dump_deadline = true;
        }
        let held_records = records_by_sequence(&runtime.engine());
        let held = held_records.len();
        original_held = held_records.iter().filter(|(offset, _)| *offset <= original_tail).count();
        let collection = super::super::runtime_storage::take_index_collection_result_for_test();
        rounds.push(format!(
            "round {round}: ran={:?} dumped_buckets={dumped:?} records={held} original_records={original_held} collection={collection:?}",
            report.executed_stages
        ));
        if original_held < before {
            let bytes = match std::fs::metadata(&first_piece) {
                Ok(metadata) => metadata.len(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
                Err(error) => panic!("original piece metadata: {error}"),
            };
            assert!(bytes < first_piece_bytes,
                "original records disappeared without shrinking their actual source piece");
            for record in held_records.iter().filter(|(offset, _)| *offset <= original_tail) {
                let original = original_records.binary_search_by_key(&record.0, |(offset, _)| *offset)
                    .expect("collection invented an original-prefix record");
                assert_eq!(record, &original_records[original], "collection changed a retained original record");
            }
            reclaimed_at = Some(round);
            break;
        }
        round += 1;
    }
    let runtime_engine = runtime.engine();
    let after = index_log_records(&runtime_engine, 1);
    if reclaimed_at.is_none() {
        // WHY THE COLLECTOR DECLINED, in the message itself, so a red run names the cause.
        // The same inputs the periodic collector decides from, read without changing anything:
        // the write-ahead plan's retain floor and verdict, and the log's gate summary against
        // that floor. The collector needs safe && removable > 0 && removable bytes >= the byte
        // threshold && removable share >= the usage trigger.
        let wal_plan = runtime_engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
        let gate = runtime_engine
            .index_log_store()
            .gate_summary(1, wal_plan.retain_from_index_log_sequence);
        let cycle = StorageManagerCycleRequest::default();
        let usage_bp = crate::engine::live_share_basis_points(gate.removable_bytes, gate.bytes);
        panic!(
            "the periodic loop must reclaim index-log records within {max_rounds} rounds: {before} before, \
             {after} after, {original_held} original records retained ({per_piece} physical frames a piece, two passes, budget {budget}, due by round {due_by})\n\
             {}\n\
             wal_plan: safe_to_reclaim={} retain_from_index_log_sequence={} blockers={:?}\n\
             index log: last_sequence={}\n\
             gate: {gate:?}\n\
             triggers: removable_bytes {} vs threshold {} -> {}; usage {usage_bp}bp vs {}bp -> {}",
            rounds.join("\n"),
            wal_plan.safe_to_reclaim,
            wal_plan.retain_from_index_log_sequence,
            wal_plan.blocker_reasons,
            runtime_engine.index_log_store().last_sequence_unflushed(1),
            gate.removable_bytes,
            cycle.index_gc_index_log_bytes_threshold,
            gate.removable_bytes >= cycle.index_gc_index_log_bytes_threshold,
            cycle.index_gc_usage_ratio_trigger_basis_points,
            crate::engine::live_share_at_most(
                gate.removable_bytes,
                gate.bytes,
                cycle.index_gc_usage_ratio_trigger_basis_points,
            ),
        );
    }
    let reclaimed_at = reclaimed_at.expect("the loop breaks only after original-prefix and source-byte removal");
    assert!(
        reclaimed_at <= due_by,
        "the first sealed piece went at round {reclaimed_at}, later than its budget allows \
         ({per_piece} physical frames a piece, two passes at {budget} a round, due by round {due_by}): the collector's \
         cursor is not resuming across rounds\n{}",
        rounds.join("\n")
    );

    // CONTROL: the same rounds with the stage switched off must reclaim NOTHING. Without it,
    // "the log shrank" could be the dump, the prune or the roll-forward, and the assertion above
    // would pass while proving nothing about index GC.
    let (control, control_before, _) = runtime_with_records(Err(written));
    let original_records = records_by_sequence(&control.engine());
    assert_eq!(original_records.len(), control_before);
    let original_tail = original_records.last().expect("positive original record denominator").0;
    for _ in 0..=reclaimed_at {
        control.run_storage_manager_once(
            1,
            StorageManagerOptions {
                enable_index_gc: false,
                ..collector_cadence()
            },
        );
    }
    let control_engine = control.engine();
    let control_after = index_log_records(&control_engine, 1);
    assert!(control_after >= control_before,
        "with index GC off the original prefix cannot shrink; Dumps may append their records");
    let retained_original = records_by_sequence(&control_engine).into_iter()
        .filter(|(offset, _)| *offset <= original_tail).collect::<Vec<_>>();
    assert_eq!(retained_original, original_records,
        "disabling index GC must retain every original record despite later Dump appends");
}


/// Why does the index-log reclaim decline? Prints the gate.
///
///   cargo test -p temporalstore-rust --lib what_the_index_gc_gate_says -- --ignored --nocapture
#[test]
#[ignore]
fn what_the_index_gc_gate_says() {
    for records in [16_000usize, 20_000, 24_000, 32_000] {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        for index in 0..records {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("gate-{index:06}"),
                    value: vec![b'v'; 64],
                },
            });
        }
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        // A round first, so the dump has run and the plan reflects it.
        runtime.run_storage_manager_once(1, StorageManagerOptions::default());
        let engine = runtime.engine();
        let wal_plan = engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
        eprintln!(
            "  {records:>6} records -> wal_safe={} blockers={:?}",
            wal_plan.safe_to_reclaim, wal_plan.blocker_reasons
        );
        let report = engine.apply_periodic_index_gc(
            crate::engine::reports::StorageLifecycleRequest {
                shard_id: 1,
                purge_delayed_destroy: true,
                purge_delayed_destroy_slab_ids: None,
                prune_bucket_dump_manifests: true,
                roll_forward_bucket_dump_installs: true,
                ..crate::engine::reports::StorageLifecycleRequest::default()
            },
            None,
            crate::engine::reports::DEFAULT_INDEX_GC_MAX_ENTRIES_PER_ROUND,
        );
        eprintln!(
            "  {records:>6} records -> enabled={} applied={} safe_dirty={} bytes_before={} \
             threshold={} usage={}bp trigger={}bp retain_from={:?} before={} after={}",
            report.enabled,
            report.applied,
            report.dirty_buckets_committed_before_truncate,
            report.bytes_before,
            report.bytes_threshold,
            report.usage_ratio_basis_points,
            report.usage_ratio_trigger_basis_points,
            report.retain_from_index_log_sequence,
            report.records_before,
            report.records_after,
        );
    }
}

/// What does the index-GC GATE cost when it cannot possibly fire? Prints.
///
///   cargo test --release -p temporalstore-rust --lib what_the_index_gc_gate_costs -- --ignored --nocapture
///
/// The gate needs BOTH triggers, ANDed: at least 1 MiB of index log AND at least 50% removable.
/// It establishes the second by scanning the WHOLE log and decoding every record -- and only then
/// checks the first, which is a file length. So every round below the byte threshold pays a full
/// scan to learn it was never eligible.
#[test]
#[ignore]
fn what_the_index_gc_gate_costs() {
    for records in [4_000usize, 8_000, 16_000] {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        for index in 0..records {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("gate-cost-{index:06}"),
                    value: vec![b'v'; 64],
                },
            });
        }
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        runtime.run_storage_manager_once(1, StorageManagerOptions::default());
        let engine = runtime.engine();
        let log_bytes = engine.index_log_store().log_len_bytes(1);

        let lifecycle_request = || crate::engine::reports::StorageLifecycleRequest {
            shard_id: 1,
            purge_delayed_destroy: true,
            purge_delayed_destroy_slab_ids: None,
            prune_bucket_dump_manifests: true,
            roll_forward_bucket_dump_installs: true,
            ..crate::engine::reports::StorageLifecycleRequest::default()
        };

        // Attribute the three pieces separately. Timing only the enclosing call cannot say which
        // of them costs, and the first guess -- the index-log scan -- turned out to be wrong.
        let started = std::time::Instant::now();
        for _ in 0..5 {
            let _ = engine.storage_lifecycle_plan(lifecycle_request());
        }
        let plan_ms = started.elapsed().as_micros() as f64 / 5.0 / 1000.0;

        let started = std::time::Instant::now();
        for _ in 0..5 {
            let _ = engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
        }
        let wal_plan_ms = started.elapsed().as_micros() as f64 / 5.0 / 1000.0;

        let started = std::time::Instant::now();
        let mut applied_any = false;
        for _ in 0..5 {
            let report = engine.apply_periodic_index_gc(lifecycle_request(), None, crate::engine::reports::DEFAULT_INDEX_GC_MAX_ENTRIES_PER_ROUND);
            applied_any |= report.applied;
        }
        let per_call = started.elapsed().as_micros() as f64 / 5.0 / 1000.0;

        eprintln!(
            "  [gate] {records:>6} records, log {log_bytes:>8} B -> whole {per_call:>7.1} ms = \
             plan {plan_ms:>7.1} + wal_plan {wal_plan_ms:>6.1} + rest \
             {:>6.1}, applied={applied_any}",
            per_call - plan_ms - wal_plan_ms
        );
    }
}

/// How many times does ONE maintenance round materialize EVERY live block? Prints.
///
///   cargo test --release -p temporalstore-rust --lib how_many_times_a_round_walks_every_live_block -- --ignored --nocapture
///
/// `collect_live_block_entries` builds a fresh `Vec<LiveBlockEntry>` holding every live block in the
/// shard. It has roughly twenty call sites, and a single periodic round reaches many of them:
/// `storage_wal_reclaim_plan` (via `bucket_storage_summaries`), `storage_lifecycle_plan`, the
/// compaction preamble, eviction victim selection, dump-manifest creation. None of them shares a
/// result with the next.
///
/// This is why the stage timings look the way they do. `what_the_index_gc_gate_costs` attributes
/// the index-GC stage as roughly 60% `storage_wal_reclaim_plan` and 30% `storage_lifecycle_plan`
/// at every corpus size, both scaling linearly with the record count -- 234 ms and 120 ms
/// respectively at 16,000 records, on a loop whose period is 30 s. Neither number is bounded by
/// anything the round was asked to do.
///
/// The multiplier below is the thing to fix, and it is the honest way to size it: not "this stage
/// is slow" but "the round walks the whole shard N times, and N is a property of how the stages
/// are wired rather than of how much work the round was asked to do".
#[test]
#[ignore]
fn how_many_times_a_round_walks_every_live_block() {
    for records in [2_000usize, 8_000] {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        for index in 0..records {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("walks-{index:06}"),
                    value: vec![b'v'; 64],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }

        // Measured BEFORE the runtime takes the engine, and before the counter is reset, so this
        // report's own walk is not counted against the round.
        let live_blocks: u64 = engine
            .bucket_storage_summaries(1)
            .iter()
            .map(|summary| summary.block_ref_count as u64)
            .sum();

        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );

        crate::engine::reset_live_block_scan_entries();
        let started = std::time::Instant::now();
        let report = runtime.run_storage_manager_once(1, StorageManagerOptions::default());
        let round_ms = started.elapsed().as_micros() as f64 / 1000.0;
        let scanned = crate::engine::live_block_scan_entries();

        // Denominators. A shard with no live blocks, or a round that walked nothing, would make
        // the ratio below meaningless rather than zero.
        assert!(live_blocks > 0, "fixture stored no live blocks");
        assert!(
            scanned > 0,
            "the round materialized no live-block entries, so it never reached the stages this measures",
        );

        eprintln!(
            "  [walks] {records:>6} records, {live_blocks:>6} live blocks -> round {round_ms:>8.1} ms \
materialized {scanned:>8} live-block entries = {:>5.1}x the shard, stages {:?}",
            scanned as f64 / live_blocks as f64,
            report.executed_stages,
        );
    }
}

/// WHICH stages do the walking? Attributes the round's live-block scan volume per stage. Prints.
///
///   cargo test --release -p temporalstore-rust --lib which_stages_walk_every_live_block -- --ignored --nocapture
///
/// `how_many_times_a_round_walks_every_live_block` establishes that one round materializes every
/// live block ~35x. That number says a fix is worth doing but not where to apply it. This names the
/// stages, by toggling each one off and diffing the scan counter -- the same subtract-one-stage
/// shape `what_each_maintenance_stage_costs` uses for time, so the two can be read together.
///
/// Read the DELTA (all-on minus without-this-stage), not the without-column. A stage that shares
/// its walks with another stage will under-report here, because switching it off leaves the other
/// one still walking -- so the deltas are a lower bound per stage and need not sum to the total.
/// That is a property worth seeing rather than hiding: where the deltas fall well short of the
/// total, the walking is SHARED, and hoisting one materialization helps more than removing any
/// single stage would.
#[test]
#[ignore]
fn which_stages_walk_every_live_block() {
    fn build(objects: usize) -> (tempfile::TempDir, DataNodeRuntime) {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..objects {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("stage-scan-{index:06}"),
                    value: vec![b'v'; 96],
                },
            });
        }
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        (dir, runtime)
    }

    fn scan_once(objects: usize, options: StorageManagerOptions) -> (u64, Vec<String>) {
        let (_dir, runtime) = build(objects);
        crate::engine::reset_live_block_scan_entries();
        let report = runtime.run_storage_manager_once(1, options);
        (crate::engine::live_block_scan_entries(), report.executed_stages)
    }

    for objects in [4_000usize] {
        let (all_on, stages) = scan_once(objects, StorageManagerOptions::default());
        assert!(
            all_on > 0,
            "the round materialized nothing, so this attributes nothing",
        );

        // WHY the two stages below walk so much: they rebuild the same plans. Both counters
        // already exist for exactly this question, and a COUNT is immune to whatever else is
        // running on the box, where a timing would not be.
        let (_dir, runtime) = build(objects);
        crate::engine::reset_storage_plan_build_counts();
        let _ = runtime.run_storage_manager_once(1, StorageManagerOptions::default());
        let (lifecycle_builds, wal_builds) = crate::engine::storage_plan_build_counts();
        eprintln!(
            "  [stage-scan] {objects:>6}   ONE round builds the lifecycle plan {lifecycle_builds} \
time(s) and the WAL reclaim plan {wal_builds} time(s); each walks the shard"
        );
        eprintln!(
            "  [stage-scan] {objects:>6} objects, everything on -> {all_on:>9} live-block entries \
= {:>5.1}x the shard, stages {stages:?}",
            all_on as f64 / objects as f64,
        );

        for (name, off) in [
            ("prepare", StorageManagerOptions { enable_prepare: false, ..Default::default() }),
            ("reclaim_wal", StorageManagerOptions { enable_wal_reclaim: false, ..Default::default() }),
            ("expire", StorageManagerOptions { enable_expire: false, ..Default::default() }),
            ("reclaim_page", StorageManagerOptions { enable_block_gc: false, ..Default::default() }),
            ("compact_pages", StorageManagerOptions { enable_block_compaction: false, ..Default::default() }),
            ("reclaim_index", StorageManagerOptions { enable_index_gc: false, ..Default::default() }),
            ("reap_metrics", StorageManagerOptions { enable_metrics_reap: false, ..Default::default() }),
        ] {
            // A stage that did not RUN in the all-on round contributes 0 here, and that zero
            // reads exactly like "this stage does no walking" while meaning "this row measured
            // nothing". Say which it is. `compact_pages` is the one that matters: it does not run
            // on this fixture, yet its preamble is six whole-shard passes when it does.
            let ran = stages.iter().any(|stage| stage == name);
            let (without, _) = scan_once(objects, off);
            eprintln!(
                "  [stage-scan] {objects:>6}   without {name:<15} {without:>9} \
(stage accounts for {:>9} entries, {:>5.1}x the shard){}",
                all_on.saturating_sub(without),
                all_on.saturating_sub(without) as f64 / objects as f64,
                if ran { "" } else { "   <- DID NOT RUN on this fixture; the zero measures nothing" },
            );
        }

        // `enable_evict` used to be the ONE stage flag that defaulted to false, so a subtract-one
        // row for it would have toggled nothing. It now defaults ON, and what is special about it
        // instead is its BOUND: the shipped `index_resident_limit_bytes` is the higher bar, so the
        // default round declines under it and the row above measures a refusal. This arm pins the
        // bound away, so it still measures what an ACTING evict stage walks.
        let (with_evict, evict_stages) = scan_once(
            objects,
            StorageManagerOptions {
                enable_evict: true,
                index_resident_limit_bytes: 0,
                ..Default::default()
            },
        );
        eprintln!(
            "  [stage-scan] {objects:>6}   evict ships ON but bounded; unbounded -> {with_evict:>9} \
(adds {:>9} entries, {:>5.1}x the shard), stages {evict_stages:?}",
            with_evict.saturating_sub(all_on),
            with_evict.saturating_sub(all_on) as f64 / objects as f64,
        );
    }
}

/// FOOTPRINT CADENCE: does every subsystem reach a steady state, or keep growing? Prints.
///
///   cargo test --release -p temporalstore-rust --lib the_footprint_cadence_over_many_rounds -- --ignored --nocapture
///
/// This is the shared measurement spine for the per-subsystem scale work. One fixture, many
/// maintenance rounds, and after EACH round every subsystem's footprint is recorded on one line,
/// so the question "is the cadence good" is answered by reading a column rather than by running
/// ten separate experiments that cannot be compared to each other.
///
/// WHAT A GOOD COLUMN LOOKS LIKE: it rises while the shard fills and then FLATTENS. A column that
/// climbs every round on a fixture that stops writing is the #1565 shape -- an idle shard grew a
/// slab every thirty seconds for ever, eleven after ten rounds, because a `min` over a set with an
/// immovable member froze the reclaim floor. That defect was invisible in any single round and
/// obvious in a column.
///
/// The write phase stops before the rounds begin ON PURPOSE. Growth under continuing writes is
/// expected and says nothing; growth with no writer is the signal.
///
/// Columns, and which subsystem each belongs to:
///
///   wal_bytes / wal_seq   WAL              -- persistent bytes and the sequence, so reclaim shows
///   idx_bytes             index log        -- file length; the collector should flatten it
///   slabs / slab_bytes    block/block store -- slab count is the #1565 signal
///   cache_mem             eviction         -- the only memory the evict gate can see
///   bkt_idx               (memory)         -- bucket index entries: never evicted, expect FLAT
///   manifests             dump             -- retained manifests; the prune policy should bound
///   dirty                 store manager    -- dirty buckets; should fall to 0 with no writer
#[test]
#[ignore]
fn the_footprint_cadence_over_many_rounds() {
    const RECORDS: usize = 8_000;
    const ROUNDS: usize = 12;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("cadence-{index:07}"),
                value: vec![b'v'; 128],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    // Overwrite a third, so there is genuine garbage for the collectors to reclaim. Without this
    // every collector correctly does nothing and a flat column proves only that nothing happened.
    for index in 0..RECORDS / 3 {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("cadence-{index:07}"),
                value: vec![b'w'; 192],
            },
        });
    }

    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let engine = runtime.engine();

    eprintln!(
        "  [cadence] {RECORDS} records written, then NO further writes -- any column that keeps \
climbing below is growth with no writer"
    );
    eprintln!(
        "  [cadence] {:>5} {:>11} {:>9} {:>6} {:>11} {:>10} {:>8} {:>9} {:>6}  stages",
        "round", "wal_bytes", "idx_bytes", "slabs", "slab_bytes", "cache_mem", "bkt_idx",
        "manifests", "dirty",
    );

    let mut first = None;
    let mut last = None;
    for round in 0..ROUNDS {
        let report = runtime.run_storage_manager_once(1, StorageManagerOptions::default());

        let wal = engine.write_ahead_log_store().stats(1);
        let idx_bytes = engine.index_log_store().log_len_bytes(1);
        let slab_ids = engine.block_store().slab_ids().unwrap_or_default();
        let slab_bytes: u64 = engine
            .block_store()
            .slab_block_counts()
            .unwrap_or_default()
            .iter()
            .map(|(_id, physical_bytes, _count)| *physical_bytes)
            .sum();
        let cache_mem = engine.cache().stats().memory_bytes;
        let summaries = engine.bucket_storage_summaries(1);
        let bkt_idx = summaries.len() as u64;
        let dirty = summaries
            .iter()
            .filter(|summary| summary.dirty_object_count > 0)
            .count();
        let manifests = engine.list_bucket_dump_manifests(1).len();

        let row = (
            wal.persistent_bytes,
            idx_bytes,
            slab_ids.len() as u64,
            slab_bytes,
            cache_mem,
            bkt_idx,
            manifests as u64,
        );
        if round == 0 {
            first = Some(row);
        }
        last = Some(row);

        eprintln!(
            "  [cadence] {round:>5} {:>11} {idx_bytes:>9} {:>6} {slab_bytes:>11} {cache_mem:>10} \
{bkt_idx:>8} {manifests:>9} {dirty:>6}  {:?}",
            wal.persistent_bytes,
            slab_ids.len(),
            report.executed_stages,
        );
    }

    let (first, last) = (first.expect("a round ran"), last.expect("a round ran"));
    // Denominator: a fixture where nothing was stored would print zeros in every column and every
    // "did not grow" assertion below would hold vacuously.
    assert!(
        last.5 > 0,
        "the shard holds no buckets, so every column below is trivially flat",
    );

    eprintln!(
        "  [cadence] first -> last:  wal {} -> {}   idx {} -> {}   slabs {} -> {}   cache {} -> {}",
        first.0, last.0, first.1, last.1, first.2, last.2, first.4, last.4,
    );
    eprintln!(
        "  [cadence] READ THE COLUMNS, not this line: a subsystem whose column climbs to the last \
round with no writer is the one to open a thread on."
    );

    // WHICH STAGE GROWS THE INDEX LOG? The column above climbs every round on a shard nobody is
    // writing to. `compact_pages` also runs every round on that shard, and compaction relocates
    // blocks and persists the resulting index -- so the obvious suspect is that the index log is
    // growing because compaction keeps rewriting it, not because anything changed.
    //
    // Obvious is not measured. A second fixture, identical except compaction is OFF, settles it:
    // if the growth persists with compaction disabled the suspect is wrong.
    let quiet = TemporalEngine::default();
    quiet.load_shard(1);
    for index in 0..RECORDS {
        quiet.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("cadence-{index:07}"),
                value: vec![b'v'; 128],
            },
        });
    }
    for index in 0..RECORDS / 3 {
        quiet.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("cadence-{index:07}"),
                value: vec![b'w'; 192],
            },
        });
    }
    let quiet_runtime = DataNodeRuntime::new_without_workers_with_options(
        quiet,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let quiet_engine = quiet_runtime.engine();
    let no_compaction = StorageManagerOptions {
        enable_block_compaction: false,
        ..StorageManagerOptions::default()
    };
    let mut quiet_first = 0u64;
    let mut quiet_last = 0u64;
    for round in 0..ROUNDS {
        let _ = quiet_runtime.run_storage_manager_once(1, no_compaction.clone());
        let idx = quiet_engine.index_log_store().log_len_bytes(1);
        if round == 0 {
            quiet_first = idx;
        }
        quiet_last = idx;
    }

    let with_compaction_growth = last.1.saturating_sub(first.1);
    let without_compaction_growth = quiet_last.saturating_sub(quiet_first);
    eprintln!(
        "  [cadence] index-log growth over {} rounds with NO writer: compaction ON {} bytes, \
compaction OFF {} bytes",
        ROUNDS - 1,
        with_compaction_growth,
        without_compaction_growth,
    );

    // Denominator: if the compaction-on arm did not grow either, this comparison is measuring
    // nothing and the attribution below would be read off two zeros.
    assert!(
        with_compaction_growth > 0,
        "the index log did not grow even with compaction on, so this arm attributes nothing",
    );
}

#[test]
fn the_dump_cap_bounds_a_stage_but_not_a_round() {
    // Two facts, and the second is the surprising one.
    //
    // `reclaim_wal` honours `max_dump_buckets_per_round` (64). `reclaim_index` does NOT, and that
    // is deliberate: `wal_plan.safe_to_reclaim` needs a durable manifest for every live
    // generation, and its whole-dirty-set dump is what produces one. Capping it was tried and
    // stopped index-log reclaim dead -- 16,000 records before a round, 16,000 after.
    //
    // So the option bounds a STAGE, not a round, and a default round still dumps everything. If
    // you came here because you capped that stage and this test failed, that is the reason, and
    // `the_periodic_loop_actually_reclaims_the_index_log` is what breaks next.
    let cap = StorageManagerOptions::default().max_dump_buckets_per_round;
    assert!(cap > 0, "this test is about a non-zero cap");
    let keys = cap * 20;

    // The record trigger, named explicitly. Both facts above are about what a DUMP drains, the
    // shipped gate releases one on 128 MiB of bytes (`min_undumped_wal_records` ships at
    // `WAL_DUMP_RECORD_TRIGGER_OFF`), and this fixture writes about 4,000 records of 64 B. Under
    // the bare default no dump is released and both arms drain nothing, which would make this a
    // test of the gate rather than of the cap. See `the_running_scheduler_reaches_every_phase`.
    fn cadence() -> StorageManagerOptions {
        StorageManagerOptions {
            min_undumped_wal_records: 1_000,
            ..StorageManagerOptions::default()
        }
    }

    fn dirty_after_one_round(keys: usize, options: StorageManagerOptions) -> (usize, usize) {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        for index in 0..keys {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("cap-{index:06}"),
                    value: vec![b'v'; 64],
                },
            });
        }
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        let first = runtime.run_storage_manager_once(1, options.clone());
        let second = runtime.run_storage_manager_once(1, options);
        (
            first.pressure.dirty_bucket_count,
            second.pressure.dirty_bucket_count,
        )
    }

    // The stage that honours the cap dumps exactly the cap.
    let (before, after) = dirty_after_one_round(
        keys,
        StorageManagerOptions {
            enable_index_gc: false,
            ..cadence()
        },
    );
    assert_eq!(
        before.saturating_sub(after),
        cap,
        "reclaim_wal alone must dump exactly its cap: {before} -> {after}"
    );

    // A whole round does not dump more: reclaim_index waits for its own gate instead of forcing
    // the rest of the dirty set out, so the round dumps the stage's cap and no more.
    let (before, after) = dirty_after_one_round(keys, cadence());
    assert_eq!(
        before.saturating_sub(after),
        cap,
        "a whole round must dump the stage's cap and leave the rest to the gate: {before} -> {after}"
    );
}

/// How many O(shard) plans does ONE round build? Prints.
///
///   cargo test -p temporalstore-rust --lib what_one_round_rebuilds -- --ignored --nocapture
///
/// #1496 attributed the index-GC stage: 95% of its 365 ms at 16k records is rebuilding a
/// lifecycle plan and a WAL reclaim plan, not the index-log work it exists to do. This asks the
/// wider question -- how many such plans a whole round builds -- because the answer decides
/// whether reuse is worth the correctness risk.
///
/// COUNTED, not timed. A count does not move when another build is running on the box, and the
/// question is how much duplicated work happens, which is a count. #1496's timings were taken on
/// a quiet box; these do not need one.
#[test]
#[ignore]
fn what_one_round_rebuilds() {
    for keys in [2_000usize, 8_000] {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        for index in 0..keys {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("plan-{index:06}"),
                    value: vec![b'v'; 64],
                },
            });
        }
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );

        crate::engine::reset_storage_plan_build_counts();
        runtime.run_storage_manager_once(1, StorageManagerOptions::default());
        let (lifecycle, wal) = crate::engine::storage_plan_build_counts();
        eprintln!(
            "  {keys:>6} keys -> one round built {lifecycle} lifecycle plans and {wal} wal \
             reclaim plans"
        );

        // And the same for the stage #1496 measured, on its own.
        crate::engine::reset_storage_plan_build_counts();
        let engine = runtime.engine();
        let _ = engine.apply_periodic_index_gc(
            crate::engine::reports::StorageLifecycleRequest {
                shard_id: 1,
                prune_bucket_dump_manifests: true,
                roll_forward_bucket_dump_installs: true,
                ..crate::engine::reports::StorageLifecycleRequest::default()
            },
            None,
            crate::engine::reports::DEFAULT_INDEX_GC_MAX_ENTRIES_PER_ROUND,
        );
        let (lifecycle, wal) = crate::engine::storage_plan_build_counts();
        eprintln!(
            "  {keys:>6} keys -> apply_periodic_index_gc alone built {lifecycle} lifecycle and \
             {wal} wal reclaim plans"
        );
    }
}

/// WHICH periodic stage truncates the logs, and what gates it? Prints.
///
///   cargo test -p temporalstore-rust --lib what_gates_the_periodic_truncation -- --ignored --nocapture
///
/// #1470 said the periodic scheduler reached none of `gc_before_sequence`'s production callers.
/// That was too strong, and this is the measurement that says so. `run_gc_inner` truncates BOTH
/// logs and the block-GC stage calls it -- but only when `stale_block_pressure` holds. #1470's
/// probe wrote 1,512 keys and never deleted, so there were no stale slabs, the gate was false,
/// and the stage never ran. "Six rounds reclaimed 0" was true for a WRITE-ONLY workload and I
/// generalised it into "the loop never truncates".
///
/// Two arms, identical except for the deletes, so the gate is the only difference between them.
#[test]
#[ignore]
fn what_gates_the_periodic_truncation() {
    fn wal_records(engine: &TemporalEngine, shard_id: crate::types::ShardId) -> usize {
        engine
            .write_ahead_log_store()
            .scan(shard_id, 0, u64::MAX, u64::MAX)
            .map(|records| records.len())
            .unwrap_or(0)
    }

    // A 2x2 on the two variables that differed between #1470's fixture and the first attempt
    // here -- record COUNT and value SIZE -- because changing both at once cannot say which one
    // decides. Plus the delete arm, which fails for a different and already-identified reason.
    for (label, delete_every, keys, value_bytes) in [
        ("1256 x 64", 0usize, 1_256usize, 64usize),
        ("1256 x 96", 0, 1_256, 96),
        ("2000 x 64", 0, 2_000, 64),
        ("2000 x 96", 0, 2_000, 96),
        ("2000 x 96 del", 2, 2_000, 96),
    ] {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        for index in 0..keys {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("gate-{index:06}"),
                    value: vec![b'v'; value_bytes],
                },
            });
        }
        if delete_every > 0 {
            for index in (0..keys).step_by(delete_every) {
                engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::CommonDelete {
                        key: format!("gate-{index:06}"),
                    },
                });
            }
        }
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        let engine_before = runtime.engine();
        let before = wal_records(&engine_before, 1);
        let mut report = runtime.run_storage_manager_once(1, StorageManagerOptions::default());
        let mut block_gc_rounds = 0;
        if report.executed_stages.iter().any(|stage| stage == "reclaim_page") {
            block_gc_rounds += 1;
        }
        for _ in 0..5 {
            report = runtime.run_storage_manager_once(1, StorageManagerOptions::default());
            if report.executed_stages.iter().any(|stage| stage == "reclaim_page") {
                block_gc_rounds += 1;
            }
        }
        let _ = block_gc_rounds;
        let engine_after = runtime.engine();
        let after = wal_records(&engine_after, 1);
        // Why did (or did not) it reclaim? The plan is the thing that decides.
        let plan = engine_after.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
        eprintln!(
            "  {label:>13}  plan: safe={} covered={} uncovered={} retain_from={} current={} \
             blockers={:?}",
            plan.safe_to_reclaim,
            plan.covered_bucket_count,
            plan.uncovered_bucket_count,
            plan.retain_from_wal_sequence,
            plan.current_wal_sequence,
            plan.blocker_reasons,
        );
        eprintln!(
            "  {label:>13}  log-resident blocks still registered: {}",
            engine_after.wal_resident_block_count(1)
        );
        // The clamp `gc_before_sequence` actually applies. A permissive plan still cannot drop
        // anything above this, so it is the field that explains a safe plan reclaiming nothing.
        eprintln!(
            "  {label:>13}  durable frontier: wal={} index_log={}",
            plan.durable_bucket_generation_frontier_wal_sequence,
            plan.durable_bucket_generation_frontier_index_log_sequence,
        );
        eprintln!(
            "  {label:>12}: stale_slabs={} reclaim_candidates={} reclaimable_bytes={} \
             page_gc_rounds={block_gc_rounds}/6 wal {before} -> {after}",
            report.pressure.stale_block_slab_count,
            report.pressure.reclaim_candidate_count,
            report.pressure.reclaimable_physical_bytes,
        );
    }
}

/// Do BOTH logs stay bounded while ingestion keeps going? Prints a per-round table.
///
///   cargo test -p temporalstore-rust --lib do_both_logs_stay_bounded_under_ingestion \
///       -- --ignored --nocapture --test-threads=1
///
/// Everything this session wired -- #1470 (WAL reclaim on the periodic loop), #1490 (index-log
/// reclaim), #1500 (the dump cap bounds a stage not a round), #1503 (the cycle's round bounds) --
/// was verified one stage at a time on a STATIC store: write everything, then run rounds. That is
/// not how a server runs. The question this answers is the one that actually matters: with writes
/// arriving continuously, do the logs reach a steady state, or do they grow for ever anyway?
///
/// The shape is deliberate. Each round writes a batch and THEN runs one maintenance round, which
/// is the real interleaving -- the dump, the reclaim and the next batch all racing the same shard
/// lock. A test that writes everything first cannot see a reclaim that is always one round behind
/// its own ingest.
#[test]
#[ignore]
fn do_both_logs_stay_bounded_under_ingestion() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);

    fn wal_records(engine: &TemporalEngine) -> usize {
        engine
            .write_ahead_log_store()
            .scan(1, 0, u64::MAX, u64::MAX)
            .map(|records| records.len())
            .unwrap_or(0)
    }
    fn index_records(engine: &TemporalEngine) -> usize {
        engine
            .index_log_store()
            .scan(1, 0, u64::MAX, u64::MAX)
            .map(|records| records.len())
            .unwrap_or(0)
    }

    const BATCH: usize = 2_000;
    const ROUNDS: usize = 12;

    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );

    eprintln!("  round   written      wal   index    wal_peak  index_peak");
    let mut written = 0usize;
    let mut wal_peak = 0usize;
    let mut index_peak = 0usize;
    for round in 1..=ROUNDS {
        let engine = runtime.engine();
        for index in 0..BATCH {
            let key = format!("soak-{:08}", written + index);
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key, value: vec![b'v'; 96] },
            });
            assert!(response.status.ok, "write failed: {:?}", response.status);
        }
        written += BATCH;

        // One maintenance round, exactly as the scheduler runs it.
        runtime.run_storage_manager_once(1, StorageManagerOptions::default());

        let engine = runtime.engine();
        let wal = wal_records(&engine);
        let index = index_records(&engine);
        wal_peak = wal_peak.max(wal);
        index_peak = index_peak.max(index);
        // WHY, per round. A log that never shrinks under ingestion is either being declined by
        // the plan or never reaching a threshold, and those want different fixes.
        let plan = engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
        eprintln!(
            "  {round:>5}   {written:>7}   {wal:>6}  {index:>6}   safe={} cov={} uncov={} \
             retain_wal={} retain_idx={} blockers={:?}",
            plan.safe_to_reclaim,
            plan.covered_bucket_count,
            plan.uncovered_bucket_count,
            plan.retain_from_wal_sequence,
            plan.retain_from_index_log_sequence,
            plan.blocker_reasons,
        );
    }

    let engine = runtime.engine();
    let wal = wal_records(&engine);
    let index = index_records(&engine);
    eprintln!(
        "  ingested {written}, wal ends at {wal} (peak {wal_peak}), index ends at {index} (peak {index_peak})"
    );
    // Deliberately no assertion yet: this prints first so the steady state can be READ off a real
    // interleaving before anything is pinned to a number picked from a static fixture.
}

/// How large must the index-GC round cap be to KEEP UP with ingestion? Prints.
///
///   cargo test -p temporalstore-rust --lib what_index_gc_cap_keeps_up \
///       -- --ignored --nocapture --test-threads=1
///
/// #1516 unfroze the reclaim floor and both logs started reclaiming. The WAL reaches a steady
/// state; the index log does not, because `index_gc_max_entries_per_round` removes 256 records a
/// round while ingest adds 2,000. This sweeps the cap on the same interleaved fixture -- write a
/// batch, run one maintenance round -- and reports whether the log converges or diverges.
///
/// 256 is the CYCLE's default, chosen for an on-demand call. A periodic loop racing live ingest
/// is a different workload, and the question is what value makes the log stop growing rather than
/// what value is tidy.
///
/// MEASURED -- and the answer is that no value does:
///
///      cap   ingested    index_log   verdict
///      256      16000        15488   diverging
///     1024      16000        13952   diverging
///     2048      16000        11904   diverging
///     4096      16000        11904   diverging
///
/// Removal rises with the cap up to 2,048 and then stops dead: 4,096 leaves the log at exactly the
/// same size, so on this workload, above 2,048 the cap is not what binds -- 512 records a round
/// against 2,000 arriving, and raising the constant does not reach it.
///
/// Two limits on how far to read that. This fixture writes 16,000 DISTINCT keys, so almost every
/// index record is the current version of a live key and there is legitimately little to reclaim:
/// "diverging" here is not by itself evidence of a defect. And `what_the_stage_order_buys`, whose
/// fixture overwrites a small key space so records actually become garbage, reclaims 1,765 records
/// a round rather than 64 on the same batch size. So what binds at 512 is specific to insert-only
/// traffic and is NOT identified here -- do not read this as a general ceiling upstream of the
/// knob. What it does establish is that this knob is not the lever on that shape of load, and a
/// future round of tuning should re-run the sweep rather than assume the cap was left too low.
#[test]
#[ignore]
fn what_index_gc_cap_keeps_up() {
    const BATCH: usize = 2_000;
    const ROUNDS: usize = 8;

    fn index_records(engine: &TemporalEngine) -> usize {
        engine
            .index_log_store()
            .scan(1, 0, u64::MAX, u64::MAX)
            .map(|records| records.len())
            .unwrap_or(0)
    }

    eprintln!("     cap   ingested    index_log   verdict");
    for cap in [256usize, 1_024, 2_048, 4_096] {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        let options = StorageManagerOptions {
            index_gc_max_entries_per_round: cap,
            ..StorageManagerOptions::default()
        };
        let mut written = 0usize;
        for _ in 0..ROUNDS {
            let engine = runtime.engine();
            for index in 0..BATCH {
                engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("cap-{:08}", written + index),
                        value: vec![b'v'; 96],
                    },
                });
            }
            written += BATCH;
            runtime.run_storage_manager_once(1, options.clone());
        }
        let engine = runtime.engine();
        let index = index_records(&engine);
        // Converging means the log is a bounded multiple of one batch rather than of the total.
        let verdict = if index < BATCH * 2 {
            "bounded"
        } else if index < written / 2 {
            "lagging"
        } else {
            "diverging"
        };
        eprintln!("  {cap:>6}   {written:>8}   {index:>10}   {verdict}");
    }
}

/// Does reclaiming the index log before rewriting blocks trim more of it per round? Prints.
///
///   cargo test -p temporalstore-rust --lib what_the_stage_order_buys \
///       -- --ignored --nocapture --test-threads=1
///
/// The round-cap sweep established that index-log removal saturates at 512 records a round no
/// matter how large the round cap is -- 2,048 and 4,096 leave the log at exactly the same size --
/// so the cap is not what binds. One candidate for what does: compaction rewrites live records
/// into fresh blocks and appends an index record for each, and it ran BEFORE the reclaim. Those
/// records sit above the floor the reclaim computed, so no round cap can touch them.
///
/// The fixture OVERWRITES a fixed key space rather than appending fresh keys. That matters: an
/// insert-only load leaves no stale blocks, so compaction never fires, and a first version of this
/// probe measured a run where `compact_pages` executed zero times out of eight -- a number that
/// looked like a clean result and was actually a measurement of nothing. The assertion below is
/// there so that can never pass silently again.
///
/// MEASURED, both arrangements, compaction firing in all eight rounds of each:
///
///     compact then reclaim (before)   ingested=16000  index_log=1873  per_round=1765
///     reclaim then compact (after)    ingested=16000  index_log=1873  per_round=1765
///
/// Identical. The candidate above is REFUTED: compaction's fresh records are above the floor the
/// reclaim computed, and a record above the floor is protected whichever order the stages run in,
/// so moving the reclaim earlier cannot collect them sooner. The stage order was changed to match
/// the intended sequence, not to buy throughput, and this probe exists so a later change that
/// claims otherwise has to produce a different pair of numbers.
///
/// Note the per-round figure against the round-cap sweep's 64: the difference is the WORKLOAD,
/// not the cap. Here records genuinely become garbage; there, 16,000 distinct keys meant almost
/// every record was the live version of a key and there was little to reclaim.
#[test]
#[ignore]
fn what_the_stage_order_buys() {
    const BATCH: usize = 2_000;
    const ROUNDS: usize = 8;
    // Smaller than BATCH, so every round rewrites keys earlier rounds wrote and the blocks
    // holding the old versions become garbage -- which is what compaction needs to trigger.
    const KEYSPACE: usize = 500;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let options = StorageManagerOptions::default();
    let mut written = 0usize;
    let mut compacted_rounds = 0usize;
    let mut reclaimed_rounds = 0usize;
    for _ in 0..ROUNDS {
        let engine = runtime.engine();
        for index in 0..BATCH {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("order-{:08}", (written + index) % KEYSPACE),
                    value: vec![b'v'; 96],
                },
            });
        }
        written += BATCH;
        let report = runtime.run_storage_manager_once(1, options.clone());
        if report
            .executed_stages
            .iter()
            .any(|stage| stage == "reclaim_page_relocate")
        {
            compacted_rounds += 1;
        }
        if report
            .executed_stages
            .iter()
            .any(|stage| stage == "reclaim_index")
        {
            reclaimed_rounds += 1;
        }
    }
    let engine = runtime.engine();
    let index = engine
        .index_log_store()
        .scan(1, 0, u64::MAX, u64::MAX)
        .map(|records| records.len())
        .unwrap_or(0);
    let removed = written.saturating_sub(index);
    eprintln!("  ingested={written} index_log={index} removed={removed} per_round={}",
        removed / ROUNDS);
    eprintln!("  rounds={ROUNDS} compact_pages_ran={compacted_rounds} reclaim_index_ran={reclaimed_rounds}");
    // The positive control. Where compaction never runs, the two stage orders are the same
    // program and the size above says nothing about either.
    assert!(
        compacted_rounds > 0,
        "compaction never ran, so this measures nothing about the stage order"
    );
}


/// WHAT THE MAINTAINED TALLY REMOVES, AND WHAT IT COSTS. Counts first.
///
///   cargo test -p temporalstore-rust --lib what_the_maintained_slab_tally_removes_and_costs \
///       -- --nocapture --test-threads=1
///
/// THE COST REMOVED is a whole-shard live-block walk per maintenance round per shard.
/// `storage_reclaim_slab_reports` builds the per-slab live/stale tally the reclaim planner reads,
/// and it built it by materializing every live block in the shard -- on a loop that ticks every
/// thirty seconds per shard for the life of the process. Both arms are measured HERE, in ONE
/// process against ONE corpus, by withholding the tally and asking the same question again:
/// anything else would be comparing two corpora.
///
/// THE COST ADDED is one map update per block charged or discharged, on the write path. Counted by
/// `BLOCK_SLAB_LIVE_CHARGES` rather than timed, because a count is what survives a busy box.
///
/// Durations are deliberately NOT asserted. This box cannot resolve a 15% effect and routinely
/// runs at a load average where a round-number timeout means saturation, not slowness. The counts
/// below are the measurement; a run with `--nocapture` prints them.
#[test]
fn what_the_maintained_slab_tally_removes_and_costs() {
    const RECORDS: usize = 8_000;
    const KEYSPACE: usize = 2_000;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        32 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);

    crate::engine::reset_block_slab_live_charges();
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("scale-{:06}", index % KEYSPACE),
                value: vec![b'v'; 96],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    let charges = crate::engine::block_slab_live_charges();
    let live_blocks = engine.live_block_count_for_test(1) as u64;
    let slabs = engine
        .block_slab_live_tallies(1)
        .expect("a derived tally")
        .len() as u64;

    // THE DENOMINATORS, before any ratio is taken.
    assert!(live_blocks > 0, "no live blocks, so nothing below measures anything");
    assert!(slabs > 0, "no slabs in the tally: {slabs}");

    // ARM A: the tally withheld, so the report falls back to the walk.
    engine.forget_block_slab_live_for_test(1);
    crate::engine::reset_live_block_scan_entries();
    let walked_reports = engine.storage_reclaim_slab_reports_for_test(1);
    let walked_entries = crate::engine::live_block_scan_entries();

    // ARM B: the tally restored, same shard, same question.
    let drift = engine.block_slab_live_drift_check(1);
    assert!(
        drift.is_clean(),
        "the tally had drifted before the measurement, so arm B is not the same answer: {drift:?}"
    );
    crate::engine::reset_live_block_scan_entries();
    let tallied_reports = engine.storage_reclaim_slab_reports_for_test(1);
    let tallied_entries = crate::engine::live_block_scan_entries();

    eprintln!("  records={RECORDS} keyspace={KEYSPACE} live_blocks={live_blocks} slabs={slabs}");
    eprintln!("  REMOVED: live block entries materialized by one reclaim report");
    eprintln!("    walked  = {walked_entries}");
    eprintln!("    tallied = {tallied_entries}");
    eprintln!("  ADDED: tally charges over the whole ingest");
    eprintln!(
        "    charges = {charges}  ({:.2} per record, {:.2} per live block)",
        charges as f64 / RECORDS as f64,
        charges as f64 / live_blocks as f64
    );

    // THE SAME ANSWER. A cheaper round that reports something else is not a saving.
    let walked_live: Vec<(u64, u64, u64)> = walked_reports
        .iter()
        .filter(|report| report.live_block_refs > 0 || report.live_physical_bytes > 0)
        .map(|report| {
            (
                report.block_slab_id,
                report.live_block_refs,
                report.live_physical_bytes,
            )
        })
        .collect();
    let tallied_live: Vec<(u64, u64, u64)> = tallied_reports
        .iter()
        .filter(|report| report.live_block_refs > 0 || report.live_physical_bytes > 0)
        .map(|report| {
            (
                report.block_slab_id,
                report.live_block_refs,
                report.live_physical_bytes,
            )
        })
        .collect();
    assert!(
        !tallied_live.is_empty(),
        "the tallied arm reported no live slabs at all, so the comparison is vacuous"
    );
    assert_eq!(
        walked_live, tallied_live,
        "the tally and the walk disagree about the shard's live slabs"
    );

    // AND IT IS THE WALK THAT WENT. This is the whole claim, and it is the one that can regress
    // silently: a fallback that fires on every round costs the old cost and changes nothing.
    assert_eq!(
        tallied_entries, 0,
        "the tallied arm still walked {tallied_entries} live block entries -- the fallback fired"
    );
    assert!(
        walked_entries >= live_blocks,
        "the walked arm materialized {walked_entries} entries for {live_blocks} live blocks, which \
         is fewer than one walk: this arm is not measuring the walk"
    );
    // The charge is per block written, not per block in the shard: a bounded cost on the write
    // path, against an unbounded one on the maintenance loop.
    assert!(
        charges <= (RECORDS as u64).saturating_mul(4),
        "{charges} charges for {RECORDS} records is more than four per write, which is not a \
         constant-per-write cost any more"
    );
}

/// Can the block-GC garbage floor ever exclude a slab IN A RUNNING STORE? It still cannot -- and
/// the reason has moved, which is the whole content of this update.
///
///   cargo test -p temporalstore-rust --lib can_the_block_gc_garbage_floor_bind \
///       -- --nocapture --test-threads=1
///
/// THE OLD REASON, now gone. `used_bytes` summed the file sizes of the slabs grouped under a
/// candidate's stored id that are NOT collectable. A stored id names exactly one slab and the
/// candidate filter is the exact negation of that test, so a candidate could not contribute to
/// its own used bytes. Every candidate read zero because two filters contradicted each other, not
/// because anything had been counted.
///
/// THE NEW REASON, which is a measurement. `used_bytes` is now the live block bytes on the slab
/// itself, from the tally the index maintains on its own mutation path and publishes into the
/// block store. A collector candidate is a slab that NO LIVE BLOCK POINTS AT -- `is_live` gates
/// candidacy, and gates removal again independently -- so its maintained live bytes are genuinely
/// zero. The figure is real, it is really zero, and the floor still excludes nothing.
///
/// SO THE OBSTACLE IS THE CANDIDATE PREDICATE, NOT THE ARITHMETIC. Nothing offers this floor a
/// partially-live slab, because a slab holding one live block is not a candidate at all. That is
/// the same all-or-nothing rule that lets one live block pin a whole slab, and widening it means
/// relocating the survivors first -- a compaction decision with its own measurement.
/// `a_published_live_tally_makes_used_bytes_mean_live_block_bytes` (block_store.rs) is the other
/// half: given a 90%-live candidate, the shipped 4,000 bp floor DOES exclude it. The knob is real
/// machinery now; what it is waiting for is a caller that presents it with a partially-live slab.
///
/// AND `utility_basis_points` IS NO LONGER UNIFORMLY ZERO ACROSS THE STORE, which is the change a
/// reader of the old note would most want to know. It is uniformly zero across the CANDIDATES,
/// necessarily. `slab_live_fractions` asks the same question of every slab, and the table below
/// prints the answer; the assertion under it is that the figure discriminates.
#[test]
fn can_the_block_gc_garbage_floor_bind() {
    let _physical = crate::engine::value_once_in_test(false);
    const BATCH: usize = 400;
    const ROUNDS: usize = 6;
    const KEYSPACE: usize = 100;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    // Leave the dead slabs available to the policy probe below.
    let options = StorageManagerOptions { enable_block_gc: false, ..StorageManagerOptions::default() };
    let mut written = 0usize;
    for _ in 0..ROUNDS {
        let engine = runtime.engine();
        for index in 0..BATCH {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("floor-{:06}", (written + index) % KEYSPACE),
                    value: vec![b'v'; 96],
                },
            });
        }
        written += BATCH;
        engine.block_store().roll_slab_for_shard(1).expect("seal the overwritten batch");
        runtime.run_storage_manager_once(1, options.clone());
    }

    let engine = runtime.engine();
    // Hand the store the tally before asking it anything. The maintenance rounds above publish on
    // their own; this makes the test say so rather than depend on it.
    let ready_shards = engine.publish_block_slab_live_bytes();
    assert_eq!(
        ready_shards, 1,
        "the shard's tally was never derived, so `used_bytes` would fall back to the old figure \
         and this test would measure the thing it used to measure"
    );
    let live = engine.live_block_slab_ids_all_shards();
    let plan = engine
        .block_store()
        .gc_policy_plan(
            u64::MAX,
            live.iter().copied(),
            &crate::block_store::BlockStoreGcPolicy::with_slab_garbage_floor(
                crate::engine::reports::DEFAULT_BLOCK_GC_MIN_SLAB_GARBAGE_BASIS_POINTS,
                None,
            ),
        )
        .expect("plan");

    eprintln!(
        "  candidates={} selected={} skipped_by_policy={}",
        plan.candidate_count,
        plan.selected_block_slab_ids.len(),
        plan.skipped_by_policy_count
    );
    eprintln!("     slab   total_b    used_b   utility_bp   garbage_bp   floor_keeps_it");
    for candidate in plan.candidates.iter() {
        let garbage = 10_000u64.saturating_sub(candidate.utility_basis_points);
        let kept = garbage < crate::engine::reports::DEFAULT_BLOCK_GC_MIN_SLAB_GARBAGE_BASIS_POINTS;
        eprintln!(
            "  {:>7}  {:>8}  {:>8}   {:>10}   {:>10}   {}",
            candidate.block_slab_id,
            candidate.total_bytes,
            candidate.used_bytes,
            candidate.utility_basis_points,
            garbage,
            kept
        );
    }
    eprintln!(
        "  VERDICT: the floor excluded {} of {} candidates",
        plan.skipped_by_policy_count, plan.candidate_count
    );

    // THE DENOMINATOR FIRST. A floor that excluded nothing because there was nothing to exclude
    // would satisfy every assertion below while saying nothing at all, and that is the failure
    // mode this test spent its whole life in: ignored, so zero candidates and zero exclusions
    // were indistinguishable from a working floor.
    assert!(
        plan.candidate_count > 0,
        "no candidates, so this measures nothing about the floor: {plan:?}"
    );
    assert!(
        crate::engine::reports::DEFAULT_BLOCK_GC_MIN_SLAB_GARBAGE_BASIS_POINTS > 0,
        "a floor of zero excludes nothing by definition and would make this vacuous"
    );

    for candidate in plan.candidates.iter() {
        assert_eq!(
            candidate.used_bytes, 0,
            "a collector candidate is a slab no live block points at, so its MAINTAINED live bytes \
             are zero -- counted, not inferred from two filters contradicting each other: \
             {candidate:?}"
        );
        assert_eq!(
            candidate.utility_basis_points, 0,
            "so its live fraction is zero: {candidate:?}"
        );
    }
    assert_eq!(
        plan.skipped_by_policy_count, 0,
        "every candidate is 10,000 bp garbage, so the shipped floor excludes none of them. If \
         this now fails, something has started offering the collector a PARTIALLY LIVE slab, and \
         the per-round budget question (PR #1719) is open again: {plan:?}"
    );
    assert_eq!(
        plan.selected_block_slab_ids.len(),
        plan.candidate_count,
        "and every candidate is selected: {plan:?}"
    );

    // THE OTHER HALF: the same question asked of EVERY slab, not just the collectable ones.
    let fractions = engine.block_store().slab_live_fractions().expect("fractions");
    eprintln!("     slab   physical   logical      live_b   live_bp   garbage_bp");
    for fraction in fractions.iter() {
        eprintln!(
            "  {:>7}  {:>9}  {:>8}  {:>10}  {:>8}  {:>11}",
            fraction.block_slab_id,
            fraction.physical_bytes,
            fraction.logical_bytes,
            fraction.live_bytes,
            fraction.live_basis_points,
            fraction.garbage_basis_points
        );
    }
    // DENOMINATOR FIRST, again. One slab cannot show a spread.
    assert!(
        fractions.len() > 1,
        "one slab in the store, so nothing here could discriminate: {fractions:?}"
    );
    let distinct = fractions
        .iter()
        .map(|fraction| fraction.live_basis_points)
        .collect::<std::collections::BTreeSet<_>>();
    assert!(
        distinct.iter().any(|points| *points > 0),
        "every slab in the store reads zero live bytes, which cannot be true of a store that is \
         serving reads -- the tally is not reaching the block store: {fractions:?}"
    );
    assert!(
        distinct.len() > 1,
        "the live fraction is the same for every slab, so it still carries no information; it is \
         supposed to separate the slabs holding live blocks from the ones that do not: \
         {fractions:?}"
    );
    eprintln!(
        "  VERDICT: the floor excluded {} of {} CANDIDATES, and the store holds {} distinct live \
         fractions over {} slabs",
        plan.skipped_by_policy_count,
        plan.candidate_count,
        distinct.len(),
        fractions.len()
    );
}

/// The reclaim_page stage quarantines the slabs it reclaims instead of unlinking them.
///
/// The stage reached `gc_slabs_before_with_live_refs`, which destroys immediately. The
/// storage-manager cycle has always reached the delayed-destroy entry, so a slab it reclaimed
/// stayed on disk until a later purge and could be recovered if the retain floor turned out to
/// have been computed too generously. The periodic loop had no such second chance.
///
/// Quarantined slabs are still collected -- `DELAYED_DESTROY_MIN_AGE_MS` is an hour, and the
/// prepare stage passes `purge_delayed_destroy` whenever block GC is on -- so this trades prompt
/// space for recoverability, it does not leak.
#[test]
fn the_periodic_reclaim_quarantines_what_it_collects() {
    let _physical = crate::engine::value_once_in_test(false);
    const BATCH: usize = 400;
    const ROUNDS: usize = 6;
    // Smaller than BATCH so later rounds overwrite earlier keys and whole slabs fall out of use.
    // With insert-only traffic every slab stays live, nothing is reclaimed at all, and the
    // assertions below would be measuring an empty run.
    const KEYSPACE: usize = 100;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let options = StorageManagerOptions::default();
    let mut written = 0usize;
    let mut removed = 0usize;
    for _ in 0..ROUNDS {
        let engine = runtime.engine();
        for index in 0..BATCH {
            let response = engine.execute_durable(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("quarantine-{:06}", (written + index) % KEYSPACE),
                    value: vec![b'v'; 96],
                },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
        written += BATCH;
        let roll = engine.block_store().roll_slab_for_shard(1)
            .expect("seal the physical overwrite batch");
        assert_ne!(roll.previous_block_slab_id, roll.new_block_slab_id);
        let report = runtime.run_storage_manager_once(1, options.clone());
        assert!(report.status.ok, "{:?}", report.status);
        if let Some(gc) = report.gc_report.as_ref() {
            removed = removed.saturating_add(gc.block_slabs_removed);
        }
    }

    // The denominator. Nothing below means anything if the stage reclaimed nothing.
    assert!(
        removed > 0,
        "the stage reclaimed no slabs, so this measures nothing about how it disposes of them"
    );

    // Purging with a zero minimum age reports exactly what the stage left in quarantine. The
    // loop's own purge cannot have taken them: it uses the one-hour minimum.
    let quarantined = runtime
        .engine()
        .block_store()
        .purge_delayed_destroy_slabs_older_than(0)
        .map(|report| report.purged_block_slab_ids.len())
        .unwrap_or(0);
    assert!(
        quarantined > 0,
        "reclaimed {removed} slabs and quarantined none of them -- the stage unlinked them outright"
    );
}

/// A slab the periodic loop quarantined is kept for 24 hours, not one.
///
/// The loop passed a grace of 0, which the purge raises to the store's one-hour floor, so a
/// quarantined slab was destroyed an hour after it was set aside. The bound is pinned from both
/// sides, just under and just over: at 23 hours old the shipped loop must still hold every
/// slab, and at 25 hours (the second backdate is cumulative) it must destroy at least one. A
/// probe at two hours alone would pass a grace of twelve; a probe at twenty-six would pass a
/// grace of twenty-five.
#[test]
fn the_periodic_loop_holds_a_quarantined_slab_for_a_day() {
    let _physical = crate::engine::value_once_in_test(false);
    const KEYSPACE: usize = 100;
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let options = StorageManagerOptions::default();
    let mut written = 0usize;
    for _ in 0..6 {
        let engine = runtime.engine();
        for index in 0..400usize {
            let response = engine.execute_durable(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("grace-{:06}", (written + index) % KEYSPACE),
                    value: vec![b'v'; 96],
                },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
        written += 400;
        let roll = engine.block_store().roll_slab_for_shard(1)
            .expect("seal the physical overwrite batch");
        assert_ne!(roll.previous_block_slab_id, roll.new_block_slab_id);
        let report = runtime.run_storage_manager_once(1, options.clone());
        assert!(report.status.ok, "{:?}", report.status);
    }
    let quarantined = |runtime: &DataNodeRuntime| {
        runtime
            .engine()
            .block_store()
            .delayed_destroy_slab_ids()
            .unwrap_or_default()
            .into_iter()
            .collect::<std::collections::BTreeSet<u64>>()
    };
    let before = quarantined(&runtime);
    assert!(!before.is_empty(), "nothing was quarantined, so the grace is unmeasured");

    let backdated = runtime
        .engine()
        .block_store()
        .backdate_delayed_destroy_stamps_for_test(23 * 60 * 60 * 1_000)
        .expect("backdating the quarantine stamps");
    assert!(backdated > 0, "nothing was backdated");
    runtime.run_storage_manager_once(1, options.clone());
    // A round may quarantine MORE slabs; what it must not do is destroy one of these.
    let after_23_hours = quarantined(&runtime);
    assert!(
        before.is_subset(&after_23_hours),
        "slabs 23 hours old were destroyed by the loop: the grace is shorter than 24 hours"
    );

    let backdated = runtime
        .engine()
        .block_store()
        .backdate_delayed_destroy_stamps_for_test(2 * 60 * 60 * 1_000)
        .expect("backdating the quarantine stamps");
    assert!(backdated > 0, "nothing was backdated");
    runtime.run_storage_manager_once(1, options.clone());
    let after_25_hours = quarantined(&runtime);
    assert!(
        before.iter().any(|id| !after_25_hours.contains(id)),
        "slabs 25 hours old were not destroyed: the grace is longer than 24 hours or the purge never fires"
    );
}

/// Loop options naming one retention owner at floor 0, so it pins every slab. "none" names nobody.
fn retention_owner_options(owner: &str) -> StorageManagerOptions {
    match owner {
        "cursor" => StorageManagerOptions {
            block_gc_shared_store_cursors: vec![crate::engine::reports::StorageBlockGcReplayCursor {
                cursor_id: "reader-1".to_string(),
                shard_id: 1,
                retain_from_block_slab_id: 0,
                reason: String::new(),
            }],
            ..StorageManagerOptions::default()
        },
        "checkpoint" => StorageManagerOptions {
            block_gc_checkpoint_floor_slab_id: Some(0),
            ..StorageManagerOptions::default()
        },
        "raft" => StorageManagerOptions {
            block_gc_raft_install_floor_slab_id: Some(0),
            ..StorageManagerOptions::default()
        },
        _ => StorageManagerOptions::default(),
    }
}

/// The periodic loop never destroys a quarantined slab that a retention owner still names.
///
/// The loop's options carried follower cursors and snapshot refs but nothing for a shared-store
/// reader, a checkpoint floor or a Raft install floor, and the loop passed none at every purge
/// site, so those owners could not protect a slab on the path a server runs. Each arm below
/// backdates every quarantined slab past the grace (so age cannot be what holds it) and runs the
/// shipped loop: with an owner set no slab may be destroyed (it stays quarantined or is restored);
/// with none set at least one must be, which keeps the arms from passing because nothing is ever
/// purged.
#[test]
fn the_periodic_loop_keeps_a_slab_a_retention_owner_names() {
    let _physical = crate::engine::value_once_in_test(false);
    fn quarantined(runtime: &DataNodeRuntime) -> std::collections::BTreeSet<u64> {
        runtime
            .engine()
            .block_store()
            .delayed_destroy_slab_ids()
            .unwrap_or_default()
            .into_iter()
            .collect()
    }
    let run_arm = |owner: &str| {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        let mut written = 0usize;
        for _ in 0..6 {
            let engine = runtime.engine();
            for index in 0..400usize {
                let response = engine.execute_durable(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("owner-{:06}", (written + index) % 100),
                        value: vec![b'v'; 96],
                    },
                });
                assert!(response.status.ok, "{:?}", response.status);
            }
            written += 400;
            let roll = engine.block_store().roll_slab_for_shard(1)
                .expect("seal the physical overwrite batch");
            assert_ne!(roll.previous_block_slab_id, roll.new_block_slab_id);
            let report = runtime.run_storage_manager_once(1, StorageManagerOptions::default());
            assert!(report.status.ok, "{:?}", report.status);
        }
        let before = quarantined(&runtime);
        assert!(!before.is_empty(), "arm {owner}: nothing was quarantined");
        let backdated = runtime
            .engine()
            .block_store()
            .backdate_delayed_destroy_stamps_for_test(26 * 60 * 60 * 1_000)
            .expect("backdating the quarantine stamps");
        assert!(backdated > 0, "arm {owner}: nothing was backdated");
        let options = retention_owner_options(owner);
        runtime.run_storage_manager_once(1, options);
        // A slab an owner names is restored to the store, not left in quarantine, so what must
        // survive is the union: still set aside, or back among the live slabs.
        let mut kept = quarantined(&runtime);
        kept.extend(runtime.engine().block_store().slab_ids().unwrap_or_default());
        (before, kept)
    };
    for owner in ["cursor", "checkpoint", "raft"] {
        let (before, after) = run_arm(owner);
        assert!(
            before.is_subset(&after),
            "arm {owner}: the loop destroyed a slab a retention owner names"
        );
    }
    let (before, after) = run_arm("none");
    assert!(
        before.iter().any(|id| !after.contains(id)),
        "control arm: with no owner the loop destroyed nothing, so the arms above prove nothing"
    );
}

/// The periodic loop does not even set aside a slab that a retention owner names.
///
/// Quarantine renames the slab file out of the store, so a reader that still needs the slab finds
/// it gone for the whole grace even though nothing has been destroyed. The owner is set from the
/// first round here, so the slabs it pins go stale with the owner already in place; the control arm
/// runs the same writes with no owner and must quarantine something, which keeps the arms from
/// passing because no slab ever goes stale.
#[test]
fn the_periodic_loop_does_not_quarantine_a_slab_a_retention_owner_names() {
    let _physical = crate::engine::value_once_in_test(false);
    let run_arm = |owner: &str| {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        let mut written = 0usize;
        for _ in 0..6 {
            let engine = runtime.engine();
            for index in 0..400usize {
                let response = engine.execute_durable(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("owner-{:06}", (written + index) % 100),
                        value: vec![b'v'; 96],
                    },
                });
                assert!(response.status.ok, "{:?}", response.status);
            }
            written += 400;
            let roll = engine.block_store().roll_slab_for_shard(1)
                .expect("seal the physical overwrite batch");
            assert_ne!(roll.previous_block_slab_id, roll.new_block_slab_id);
            let report = runtime.run_storage_manager_once(1, retention_owner_options(owner));
            assert!(report.status.ok, "{:?}", report.status);
        }
        runtime
            .engine()
            .block_store()
            .delayed_destroy_slab_ids()
            .unwrap_or_default()
    };
    for owner in ["cursor", "checkpoint", "raft"] {
        let quarantined = run_arm(owner);
        assert!(
            quarantined.is_empty(),
            "arm {owner}: the loop quarantined slabs {quarantined:?} that a retention owner names"
        );
    }
    assert!(
        !run_arm("none").is_empty(),
        "control arm: with no owner nothing was quarantined, so the arms above prove nothing"
    );
}

/// A slab set aside before any owner existed is pulled back when an owner comes to name it.
///
/// Quarantine renames the slab out of the store, so a reader the owner stands for cannot read it
/// until it is restored, and the purge that would restore it must not wait for the grace. The
/// slabs are quarantined by rounds that name no owner; the next round names one, and none of them
/// may still be quarantined. The control round names nobody and must leave them where they were,
/// which keeps the first half from passing because the purge restores everything.
#[test]
fn the_periodic_loop_restores_a_quarantined_slab_an_owner_comes_to_name() {
    let _physical = crate::engine::value_once_in_test(false);
    let run_arm = |owner: &str| {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        let mut written = 0usize;
        for _ in 0..6 {
            let engine = runtime.engine();
            for index in 0..400usize {
                let response = engine.execute_durable(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("late-{:06}", (written + index) % 100),
                        value: vec![b'v'; 96],
                    },
                });
                assert!(response.status.ok, "{:?}", response.status);
            }
            written += 400;
            let roll = engine.block_store().roll_slab_for_shard(1)
                .expect("seal the physical overwrite batch");
            assert_ne!(roll.previous_block_slab_id, roll.new_block_slab_id);
            let report = runtime.run_storage_manager_once(1, StorageManagerOptions::default());
            assert!(report.status.ok, "{:?}", report.status);
        }
        let quarantined = |runtime: &DataNodeRuntime| {
            runtime
                .engine()
                .block_store()
                .delayed_destroy_slab_ids()
                .unwrap_or_default()
                .into_iter()
                .collect::<std::collections::BTreeSet<u64>>()
        };
        let before = quarantined(&runtime);
        assert!(!before.is_empty(), "arm {owner}: nothing was quarantined");
        runtime.run_storage_manager_once(1, retention_owner_options(owner));
        (before, quarantined(&runtime))
    };
    for owner in ["cursor", "checkpoint", "raft"] {
        let (before, after) = run_arm(owner);
        assert!(
            before.is_disjoint(&after),
            "arm {owner}: slabs {:?} stayed quarantined after an owner named them",
            before.intersection(&after).collect::<Vec<_>>()
        );
    }
    let (before, after) = run_arm("none");
    assert!(
        before.is_subset(&after),
        "control arm: with no owner the round moved quarantined slabs, so the arms above prove nothing"
    );
}

/// The count of retention-owner inputs the loop was given is published, so a server that was told
/// of none is distinguishable from one that was.
#[test]
fn the_loop_publishes_how_many_retention_owner_inputs_it_was_given() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    runtime.run_storage_manager_once(1, StorageManagerOptions::default());
    assert_eq!(runtime.stats().storage_manager_retention_owners_configured, 0);
    runtime.run_storage_manager_once(
        1,
        StorageManagerOptions {
            block_gc_checkpoint_floor_slab_id: Some(0),
            block_gc_raft_install_floor_slab_id: Some(0),
            ..retention_owner_options("cursor")
        },
    );
    assert_eq!(runtime.stats().storage_manager_retention_owners_configured, 3);
}

/// A GC request names no owner in its fields, yet a reader registered with the engine still holds
/// the slabs it needs.
///
/// The collection step builds the dependency plan only when some owner is named, so the registry
/// has to count as one. Driven through the request directly: in the loop the purge restores a
/// slab in the same round it was set aside, which hides a collection step that ignored the
/// registry. The control is the same request after the lease is dropped, which must set the same
/// slabs aside, so the first half cannot pass because nothing was ever collectable.
#[test]
fn a_gc_request_with_no_owner_fields_still_honours_a_registered_reader() {
    let run = |hold: bool| {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        engine.block_store().install_slab(1, b"one").unwrap();
        engine.block_store().install_slab(2, b"two").unwrap();
        // Slab 2 is the newest and stays in either arm; slab 1 is the one that can be collected.
        let lease = hold.then(|| {
            engine.register_replay_reader(1, "follower-1", 0, std::time::Duration::from_secs(600))
        });
        let runtime = DataNodeRuntime::new(
            engine.clone(),
            DataNodeRuntimeOptions {
                worker_threads: 1,
                max_queue_depth: 8,
                max_background_queue_depth: 8,
            },
        );
        let submitted = runtime.submit_gc(
            GcRequest {
                shard_id: 1,
                retain_wal_from_sequence: None,
                retain_index_log_from_sequence: None,
                retain_block_slabs_from_id: Some(3),
                block_gc_delayed_destroy: false,
                block_gc_invalidate_removed_slabs_only: false,
                block_gc_max_destroy_slabs_per_round: 0,
                block_gc_max_destroy_physical_bytes_per_round: 0,
                block_gc_min_slab_garbage_basis_points: 0,
                block_gc_shared_store_cursors: Vec::new(),
                block_gc_raft_snapshot_refs: Vec::new(),
                block_gc_checkpoint_floor_slab_id: None,
                block_gc_raft_install_floor_slab_id: None,
                block_gc_max_scan_slabs_per_round: 0,
                block_gc_scan_after_slab_id: None,
                include_lifecycle_plan: false,
            },
            RequestController { timeout_ms: 1000 },
        );
        assert!(wait_for_job(&runtime, submitted.job_id).status.ok);
        drop(lease);
        engine.block_store().slab_ids().unwrap()
    };
    let held = run(true);
    assert!(
        held.contains(&1),
        "a registered reader's slab was collected: {held:?}"
    );
    let free = run(false);
    assert!(
        !free.contains(&1),
        "control: with no reader the slab was not collected, so the first half proves nothing: {free:?}"
    );
}

/// With the index stage off, the loop still destroys a quarantined slab once its grace has passed.
///
/// The purge ran only inside the index stage, so a server that turned that stage off quarantined
/// slabs and never collected them. The control arm leaves the index stage on, where the purge has
/// always run, and must also destroy: that keeps the first arm from passing because no slab is ever
/// old enough.
#[test]
fn the_loop_destroys_a_quarantined_slab_with_the_index_stage_off() {
    let _physical = crate::engine::value_once_in_test(false);
    let run_arm = |index_gc: bool| {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        let options = StorageManagerOptions {
            enable_index_gc: index_gc,
            ..StorageManagerOptions::default()
        };
        let mut written = 0usize;
        for _ in 0..6 {
            let engine = runtime.engine();
            for index in 0..400usize {
                engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("purge-{:06}", (written + index) % 100),
                        value: vec![b'v'; 96],
                    },
                });
            }
            written += 400;
            engine.block_store().roll_slab_for_shard(1).expect("seal the overwritten batch");
            runtime.run_storage_manager_once(1, options.clone());
        }
        let quarantined = |runtime: &DataNodeRuntime| {
            runtime
                .engine()
                .block_store()
                .delayed_destroy_slab_ids()
                .unwrap_or_default()
                .into_iter()
                .collect::<std::collections::BTreeSet<u64>>()
        };
        let before = quarantined(&runtime);
        assert!(!before.is_empty(), "index_gc {index_gc}: nothing was quarantined");
        runtime
            .engine()
            .block_store()
            .backdate_delayed_destroy_stamps_for_test(26 * 60 * 60 * 1_000)
            .expect("backdating the quarantine stamps");
        runtime.run_storage_manager_once(1, options);
        let mut kept = quarantined(&runtime);
        kept.extend(runtime.engine().block_store().slab_ids().unwrap_or_default());
        before.iter().any(|id| !kept.contains(id))
    };
    assert!(
        run_arm(false),
        "with the index stage off no quarantined slab was destroyed after its grace"
    );
    assert!(
        run_arm(true),
        "control arm: with the index stage on nothing was destroyed, so the arm above proves nothing"
    );
}

/// The block stage owns the quarantine purge; the index stage does not purge.
///
/// Slabs are quarantined by block collection and destroyed by the purge, so the purge is block
/// reclaim. The two arms differ only in which stage runs the round that follows the grace: the
/// block stage alone destroys the aged quarantine, the index stage alone leaves it untouched. The
/// first arm (block stage alone) is the control that something was destroyable at all.
#[test]
fn only_the_block_stage_destroys_an_aged_quarantine() {
    let _physical = crate::engine::value_once_in_test(false);
    let run_arm = |block_gc: bool| {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        let seed_options = StorageManagerOptions::default();
        let mut written = 0usize;
        for _ in 0..6 {
            let engine = runtime.engine();
            for index in 0..400usize {
                engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("purge-owner-{:06}", (written + index) % 100),
                        value: vec![b'v'; 96],
                    },
                });
            }
            written += 400;
            engine.block_store().roll_slab_for_shard(1).expect("seal the overwritten batch");
            runtime.run_storage_manager_once(1, seed_options.clone());
        }
        let quarantined = |runtime: &DataNodeRuntime| {
            runtime
                .engine()
                .block_store()
                .delayed_destroy_slab_ids()
                .unwrap_or_default()
                .into_iter()
                .collect::<std::collections::BTreeSet<u64>>()
        };
        let before = quarantined(&runtime);
        assert!(!before.is_empty(), "block_gc {block_gc}: nothing was quarantined");
        runtime
            .engine()
            .block_store()
            .backdate_delayed_destroy_stamps_for_test(26 * 60 * 60 * 1_000)
            .expect("backdating the quarantine stamps");
        // Only one of the two stages runs the round after the grace.
        runtime.run_storage_manager_once(
            1,
            StorageManagerOptions {
                enable_block_gc: block_gc,
                enable_index_gc: !block_gc,
                ..StorageManagerOptions::default()
            },
        );
        let mut kept = quarantined(&runtime);
        kept.extend(runtime.engine().block_store().slab_ids().unwrap_or_default());
        before.iter().any(|id| !kept.contains(id))
    };
    assert!(
        run_arm(true),
        "control: with the block stage running nothing aged was destroyed, so the arm below proves nothing"
    );
    assert!(
        !run_arm(false),
        "the index stage destroyed a quarantined slab: the purge is the block stage's"
    );
}

/// A reader registered with the engine holds its slabs against the periodic loop, with no option
/// set, and releasing the lease lets the next round collect them.
///
/// The loop's options are static, so a reader whose position moves cannot be expressed there. The
/// engine's own registry is read by the dependency plan every caller shares. The control is the
/// same runtime after the lease is dropped: the slabs that were held must then be quarantined, which
/// keeps the first half from passing because no slab ever went stale.
#[test]
fn a_registered_reader_holds_its_slabs_against_the_periodic_loop_until_it_is_dropped() {
    reader_holds_sealed_slabs(TemporalEngine::default());
}

#[test]
fn matrixobject_reader_holds_sealed_slabs_until_release() {
    use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
    struct Mount(SharedRoots);
    impl Drop for Mount {
        fn drop(&mut self) { stop_shared_roots(&self.0); }
    }
    let dir = tempdir().unwrap();
    let blocks = dir.path().join("blocks");
    let indexes = dir.path().join("indexes");
    let roots = SharedRoots::under(&indexes, &blocks);
    serve_shared_roots(&roots, crate::served_storage::tests::matrixobject(), "reader/").unwrap();
    let _mount = Mount(roots);
    reader_holds_sealed_slabs(TemporalEngine::with_local_dirs(
        1 << 20, dir.path().join("cache"), blocks, indexes,
    ));
}

fn reader_holds_sealed_slabs(engine: TemporalEngine) {
    let _physical = crate::engine::value_once_in_test(false);
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    // Isolate page collection. The normal grace keeps the quarantined
    // slab visible after the registered reader releases it.
    let no_purge = StorageManagerOptions {
        enable_index_gc: false,
        ..StorageManagerOptions::default()
    };
    let lease = runtime.engine().register_replay_reader(
        1,
        "follower-1",
        0,
        std::time::Duration::from_secs(600),
    );
    let quarantined = |runtime: &DataNodeRuntime| {
        runtime
            .engine()
            .block_store()
            .delayed_destroy_slab_ids()
            .unwrap_or_default()
    };
    let mut written = 0usize;
    for _ in 0..6 {
        let engine = runtime.engine();
        for index in 0..400usize {
            let result = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("reader-{:06}", (written + index) % 100),
                    value: vec![b'v'; 96],
                },
            });
            assert!(result.status.ok);
        }
        written += 400;
        engine.block_store().roll_slab_for_shard(1).expect("seal the overwritten batch");
        assert!(runtime.run_storage_manager_once(1, no_purge.clone()).status.ok);
    }
    assert!(
        quarantined(&runtime).is_empty(),
        "the loop quarantined slabs a registered reader holds: {:?}",
        quarantined(&runtime)
    );
    drop(lease);
    assert!(runtime.run_storage_manager_once(1, no_purge.clone()).status.ok);
    assert!(
        !quarantined(&runtime).is_empty(),
        "control: with the lease dropped nothing was quarantined, so the first half proves nothing"
    );
}

/// The maintenance round runs its stages in the intended order.
///
/// Every other assertion about stages in this suite asks whether one RAN -- `.any(|s| s == ..)` --
/// and none of them asks what ran before what, so the round could be reshuffled without a single
/// test noticing. Two stages have already been in the wrong place: the index reclaim ran after
/// compaction, and evict ran last of all, after the metrics reap.
///
/// Evict's position was the more interesting of the two. Expire drops what has died of old age and
/// evict drops what is merely cold; they are two halves of relieving memory and belong together,
/// ahead of the stages that rewrite blocks. Running evict last meant it chose victims from a state
/// compaction had just churned, and the memory it freed arrived too late to spare any of those
/// stages work.
///
/// This pins the sequence itself. It asserts relative order and not an exact list, so a new stage
/// can be added without editing it -- only MOVING one of these breaks it.
#[test]
fn the_maintenance_round_runs_its_stages_in_order() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    for index in 0..600usize {
        let engine = runtime.engine();
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("order-guard-{:06}", index % 100),
                value: vec![b'v'; 96],
            },
        });
    }
    // Every stage on, so the round has something to order. Eviction now ships ENABLED, so this
    // restates the shipped value rather than overriding it -- but the shipped BOUND is pinned
    // away, because at 64 MiB this fixture's evict stage declines on the bound and the order this
    // test is about is the order of stages that ran.
    let options = StorageManagerOptions {
        enable_evict: true,
        index_resident_limit_bytes: 0,
        ..StorageManagerOptions::default()
    };
    let report = runtime.run_storage_manager_once(1, options);
    let stages = report.executed_stages.clone();

    // The order the design intends. Some of these are pressure-gated and legitimately skip a
    // round, so the check is on the stages that RAN, in the order they ran. Requiring all of them
    // made the guard fail for a reason that had nothing to do with ordering.
    let expected = [
        "prepare",
        "reclaim_wal",
        // Expire then evict: the round's memory relief, before the stages that rewrite blocks.
        "expire",
        "evict",
        "reclaim_page",
        "reclaim_index",
        "compact_pages",
        "reap_metrics",
    ];
    let mut previous: Option<(&str, usize)> = None;
    for name in expected {
        let Some(position) = stages.iter().position(|stage| stage == name) else {
            continue;
        };
        if let Some((earlier, earlier_position)) = previous {
            assert!(
                earlier_position < position,
                "{earlier} must run before {name}, but the round executed {stages:?}"
            );
        }
        previous = Some((name, position));
    }

    // The denominator. Skipping absent stages is what makes the loop above robust, and it is
    // also what would let it pass a round that ran nothing worth ordering -- so require the
    // three this change is actually about.
    for required in ["expire", "evict", "reclaim_page"] {
        assert!(
            stages.iter().any(|stage| stage == required),
            "{required} did not run, so the order assertion above proved nothing: {stages:?}"
        );
    }
}


/// A block-GC round invalidates the slabs it reclaimed, not the whole shard's cache.
///
/// `run_gc_inner` opened by calling `invalidate_shard`, which empties every memory, pmem and disk
/// entry the shard holds. It runs BEFORE the collection, because at that point nothing knows what
/// will be reclaimed -- so it takes everything, including on a round that goes on to reclaim
/// nothing at all. The storage-manager cycle has always invalidated per reclaimed slab instead.
///
/// No earlier stage of the round drops the shard cache, so the cache block GC sees is the one the
/// fixture warmed.
///
/// The assertion is the invariant that separates them: a round that reclaimed NOTHING must
/// invalidate nothing. Measured, whole-shard drops 200-400 entries on such a round.
#[test]
fn a_block_gc_round_invalidates_only_what_it_reclaimed() {
    let _resident = crate::engine::value_once_in_test(true);
    const BATCH: usize = 300;
    const ROUNDS: usize = 6;
    const KEYSPACE: usize = 100;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let options = StorageManagerOptions {
        ..StorageManagerOptions::default()
    };

    let mut written = 0usize;
    let mut checked_rounds = 0usize;
    for _ in 0..ROUNDS {
        let engine = runtime.engine();
        for index in 0..BATCH {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("cachescope-{:06}", (written + index) % KEYSPACE),
                    value: vec![b'v'; 96],
                },
            });
        }
        written += BATCH;
        // Warm the cache before each round, so a whole-shard drop always has something to take.
        for key_index in 0..KEYSPACE {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: format!("cachescope-{:06}", key_index),
                },
            });
        }
        assert!(
            engine.cache().stats().memory_bytes > 0,
            "the cache held nothing after reading every key, so this round proves nothing"
        );

        let report = runtime.run_storage_manager_once(1, options.clone());
        let Some(gc) = report.gc_report.as_ref() else {
            continue;
        };
        if gc.block_slabs_removed == 0 {
            checked_rounds += 1;
            assert_eq!(
                gc.cache_entries_removed, 0,
                "a round that reclaimed no slabs invalidated {} cache entries -- that is the \
                 whole shard being dropped, not what this round collected",
                gc.cache_entries_removed
            );
        }
    }

    // The denominator. The assertion only fires on rounds that reclaimed nothing, so without one
    // of those it checked nothing at all.
    assert!(
        checked_rounds > 0,
        "no round reclaimed zero slabs, so the invariant was never exercised"
    );
}

/// Does a block-GC round's cost grow with the number of slabs the store holds? Prints.
///
///   cargo test -p temporalstore-rust --lib what_a_block_gc_round_walks \
///       -- --ignored --nocapture --test-threads=1
///
/// `gc_slabs_before_with_live_refs` lists every slab file under the block-store root and stats each
/// one, every round, with no bound and no cursor -- the report's retained + removed IS the walk.
/// The design it converges on does one zone per round and resumes an in-progress zone from a stored
/// cursor, so its per-round cost does not grow with the store.
///
/// This prints the walk width and the wall time of the call as slabs accumulate, so the question
/// "does it matter here" is answered with numbers rather than from the shape of the code.
#[test]
#[ignore]
fn what_a_block_gc_round_walks() {
    const BATCH: usize = 400;
    const ROUNDS: usize = 12;
    const KEYSPACE: usize = 200;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let options = StorageManagerOptions::default();

    eprintln!("  round  slabs_walked  retained  removed  gc_micros");
    let mut written = 0usize;
    for round in 0..ROUNDS {
        let engine = runtime.engine();
        for index in 0..BATCH {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("gcwalk-{:06}", (written + index) % KEYSPACE),
                    value: vec![b'v'; 96],
                },
            });
        }
        written += BATCH;
        runtime.run_storage_manager_once(1, options.clone());

        // Time the walk directly, with a floor that retains everything, so the measurement is the
        // SCAN and not the deletion: retain_from 0 makes every slab ineligible.
        let engine = runtime.engine();
        let started = std::time::Instant::now();
        let report = engine
            .block_store()
            .gc_slabs_before_with_live_refs(0, std::iter::empty())
            .expect("gc");
        let micros = started.elapsed().as_micros();
        let retained = report.retained_block_slab_ids.len();
        let removed = report.removed_block_slab_ids.len();
        let walked = retained + removed;
        eprintln!("  {round:>5}  {walked:>12}  {retained:>8}  {removed:>7}  {micros:>9}");
    }
}

/// How many rounds does eviction need to get back under its memory limit? Prints.
///
///   cargo test -p temporalstore-rust --lib how_long_eviction_takes_to_converge \
///       -- --ignored --nocapture --test-threads=1
///
/// `apply_storage_eviction` selects up to `eviction_batch_limit` victims, evicts them once, and
/// returns -- even when the pressure it just measured is still far above the threshold. It reports
/// `cooldown: pressure_after >= pressure_before`, so it knows when a round freed nothing, and
/// nothing acts on that. The design being followed loops instead, taking batches until usage is
/// back under the limit and stopping on a per-call count budget rather than on the first batch.
///
/// Each arm builds its OWN store. A first version shared one runtime across both arms, so the
/// second arm inherited a cache the first had already drained and reported zeros that meant
/// nothing.
///
/// WHY IT STALLS, which #1555 left open. Not pacing and not selection -- both of those match the
/// design being followed already:
///
///   - pacing: #1555 gave the stage a count budget, so it keeps taking batches while they help.
///   - selection: the sampler's cursor and pool live on the shard's registry owner (beside its
///     state, behind their own mutex), so they persist across calls for as long as that shard
///     incarnation is loaded. That is a persistent-iterator shape.
///
/// The ceiling WAS the MODE, and it has moved. In mode `evict_cache` -- which is the only mode a
/// memory-pressure round takes -- a victim used to be handled by
/// `cache.invalidate_slot(shard_id, routing_bucket)` and nothing else, so eviction could free
/// exactly what was CACHED. Once the cached blocks of the eligible buckets were gone another batch
/// freed nothing, `cooldown` was set, and the loop correctly stopped -- below the cached set, with
/// every bucket node still whole. Raising the budget, changing the sampler or looping harder could
/// not move it, because the missing piece was neither pacing nor selection but a per-bucket
/// load-back path: nothing could drop a bucket node and expect to read it again.
///
/// That path exists now -- `release_bucket_blocks` / `reload_released_bucket` -- and `evict_cache`
/// uses it: a victim is dumped, cleared, and has its block list RELEASED, while the node stays
/// routable and the next write through it loads the list back from the model maps. The gate counts
/// the resident bucket index as part of its pressure now, so a round can reduce the thing that
/// actually grows with the corpus. What this measurement is for has changed with it: the question
/// is no longer why it cannot converge but how many rounds it takes to.
#[test]
#[ignore]
fn how_long_eviction_takes_to_converge() {
    const KEYS: usize = 4_000;
    const ROUNDS: usize = 10;

    fn arm() {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        {
            let engine = runtime.engine();
            for index in 0..KEYS {
                engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("evictconv-{:08}", index),
                        value: vec![b'v'; 256],
                    },
                });
            }
            for index in 0..KEYS {
                engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: format!("evictconv-{:08}", index),
                    },
                });
            }
        }
        let start = runtime.engine().cache().stats().memory_bytes;
        let threshold = (start / 4).max(1);
        eprintln!(
            "  -- start={start}  threshold={threshold} --"
        );
        eprintln!("  round  gate_open  before  after  victims  cooldown  skipped");

        let options = StorageManagerOptions {
            enable_evict: true,
            eviction_memory_pressure_threshold: threshold,
            // The shipped bound pinned away: this fixture is about the WIDE gate's threshold.
            index_resident_limit_bytes: 0,
            ..StorageManagerOptions::default()
        };
        let mut converged: Option<usize> = None;
        for round in 0..ROUNDS {
            // Re-warm before each round, so the question is what EVICTION does with a warm cache
            // rather than what an earlier stage left behind.
            let engine = runtime.engine();
            for index in 0..KEYS {
                engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet {
                        key: format!("evictconv-{:08}", index),
                    },
                });
            }
            let report = runtime.run_storage_manager_once(1, options.clone());
            let Some(eviction) = report.eviction.as_ref() else {
                eprintln!("  {round:>5}  (evict stage did not run)");
                continue;
            };
            eprintln!(
                "  {round:>5}  {:>9}  {:>6}  {:>5}  {:>7}  {:>8}  {}",
                eviction.pressure_gate_open,
                eviction.pressure_before,
                eviction.pressure_after,
                eviction.selected_victims.len(),
                eviction.cooldown,
                if eviction.skipped_reason.is_empty() {
                    "-"
                } else {
                    eviction.skipped_reason.as_str()
                },
            );
            if eviction.pressure_after < threshold && converged.is_none() {
                converged = Some(round + 1);
            }
        }
        match converged {
            Some(n) => eprintln!("  VERDICT: under the limit after {n} round(s)"),
            None => eprintln!("  VERDICT: still OVER after {ROUNDS} rounds"),
        }
    }

    arm();
}

/// The round reports what eviction did, including when it declined to do anything.
///
/// Every other stage puts its report on `StorageManagerLoopReport`. The evict stage built a full
/// one -- victims, pressure before and after, `cooldown` for a round that freed nothing, and
/// `skipped_reason` for a round that never started -- and the loop dropped it, keeping only "did
/// it run" for `executed_stages`. So the one stage whose purpose is relieving memory was the one
/// stage whose outcome nobody could see.
///
/// That was not cosmetic. On the shipped configuration of the time this stage NEVER opened its
/// gate: a whole-shard cache invalidation ran earlier in the round, and eviction's threshold was
/// compared against exactly that cache, so it read 0 and skipped with
/// `memory_pressure_below_threshold` every time. Measured over ten rounds in
/// `how_long_eviction_takes_to_converge`. With the report discarded there was no way to learn this
/// from a running server -- `executed_stages` says "evict" either way.
#[test]
fn the_round_reports_what_eviction_did() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    for index in 0..400usize {
        let engine = runtime.engine();
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("evictreport-{:06}", index % 100),
                value: vec![b'v'; 96],
            },
        });
    }

    // Eviction now ships enabled, so the flag here restates the shipped value; the BOUND is
    // pinned away so the stage acts rather than declining under it on a fixture this size.
    let options = StorageManagerOptions {
        enable_evict: true,
        index_resident_limit_bytes: 0,
        ..StorageManagerOptions::default()
    };
    let report = runtime.run_storage_manager_once(1, options);

    assert!(
        report
            .executed_stages
            .iter()
            .any(|stage| stage == "evict"),
        "the evict stage did not run, so there is no report to carry: {:?}",
        report.executed_stages
    );
    let eviction = report
        .eviction
        .as_ref()
        .expect("the round ran the evict stage but carried no eviction report");

    // A skipped round must say why. `pressure_gate_open` and `skipped_reason` are the two fields
    // that distinguish "evicted nothing because there was nothing to evict" from "never looked",
    // and on the shipped configuration it is always the latter.
    assert!(
        eviction.pressure_gate_open || !eviction.skipped_reason.is_empty(),
        "eviction neither opened its gate nor said why it skipped -- the report cannot be acted on"
    );
    assert_eq!(
        eviction.shard_id, 1,
        "the report belongs to the shard the round ran for"
    );
}

/// What share of a maintenance round is the index-GC gate now? Prints.
///
///   cargo test -p temporalstore-rust --lib what_share_of_a_round_is_the_index_gate \
///       -- --ignored --nocapture --test-threads=1
///
/// `storage_index_gc_report` opens with `scan(shard, 0, u64::MAX, u64::MAX)` -- the WHOLE index
/// log -- and decodes every record twice to compute the ratio that decides whether GC should run
/// at all. The design being followed estimates the same ratio from a maintained item count and two
/// running averages: O(1), no scan, no decode.
///
/// That was measured once before, at 39 ms for 32,000 records, and DEFERRED -- because WAL reclaim
/// was costing 21,448 ms in the same round and 39 ms against that is noise. #1516 has since fixed
/// the frozen reclaim floor that made WAL reclaim cost what it did, so the denominator that
/// justified deferring is gone. This re-measures the gate as a SHARE of the round rather than in
/// isolation, because the share is what decides whether it is worth an exact counter.
///
/// The fixture deliberately does NOT run a round between writes: the gate's cost only shows on a
/// log that has been allowed to grow, which is the state it exists to detect.
#[test]
#[ignore]
fn what_share_of_a_round_is_the_index_gate() {
    eprintln!("  records  index_gc_on_ms  index_gc_off_ms  gate_share");
    for records in [2_000usize, 8_000, 32_000] {
        // Two stores built identically, so the only difference is whether the stage runs.
        let measure = |enable_index_gc: bool| -> u128 {
            let engine = TemporalEngine::default();
            engine.load_shard(1);
            let runtime = DataNodeRuntime::new_without_workers_with_options(
                engine,
                DataNodeRuntimeOptions {
                    worker_threads: 0,
                    max_queue_depth: 4,
                    max_background_queue_depth: 2,
                },
            );
            {
                let engine = runtime.engine();
                for index in 0..records {
                    engine.execute(ExecuteRequest {
                        shard_id: 1,
                        command: Command::StringSet {
                            key: format!("idxgate-{:08}", index),
                            value: vec![b'v'; 64],
                        },
                    });
                }
            }
            let options = StorageManagerOptions {
                enable_index_gc,
                ..StorageManagerOptions::default()
            };
            let started = Instant::now();
            runtime.run_storage_manager_once(1, options);
            started.elapsed().as_millis()
        };

        let on = measure(true);
        let off = measure(false);
        let share = if on == 0 {
            0.0
        } else {
            100.0 * (on.saturating_sub(off)) as f64 / on as f64
        };
        eprintln!("  {records:>7}  {on:>14}  {off:>15}  {share:>9.1}%");
    }
}

/// Can the reclaim_index dump be capped now that the reclaim floor is no longer frozen? Prints.
///
///   cargo test -p temporalstore-rust --lib can_the_index_dump_be_capped_now \
///       -- --ignored --nocapture --test-threads=1
///
/// The stage dumps the WHOLE dirty set every round, which `what_share_of_a_round_is_the_index_gate`
/// measures at ~68% of a round -- 14,579 ms of a 21,365 ms round on a 32,000-record log.
///
/// It is unbounded because #1500 tried capping it and index-log reclaim stopped dead: 16,000
/// records before a round and 16,000 after. The reason given was coverage --
/// `wal_plan.safe_to_reclaim` needs a durable manifest for every live generation, and the
/// whole-dirty-set dump is what produced one.
///
/// #1516 then fixed the frozen reclaim frontier: a clean bucket no longer pins the floor for ever,
/// and an unset floor no longer erases it. That is the mechanism that made a bounded dump fail to
/// advance anything, so the constraint recorded in #1500 may simply no longer hold. This sweeps
/// the cap and reports BOTH numbers that matter -- what the round costs, and whether the log still
/// reclaims. A cap that makes rounds cheap by not reclaiming is not a win.
#[test]
#[ignore]
fn can_the_index_dump_be_capped_now() {
    const BATCH: usize = 2_000;
    const ROUNDS: usize = 6;
    // Smaller than BATCH so later rounds overwrite earlier keys and index records actually become
    // garbage. A first version wrote 12,000 DISTINCT keys and every arm reported 12,000 records
    // left -- correctly, because with unique keys almost every record is the live version of a
    // key and there is nothing to reclaim. That fixture cannot tell a working cap from a broken
    // one.
    const KEYSPACE: usize = 500;

    fn index_records(engine: &TemporalEngine) -> usize {
        engine
            .index_log_store()
            .scan(1, 0, u64::MAX, u64::MAX)
            .map(|records| records.len())
            .unwrap_or(0)
    }

    eprintln!("     cap   ingested   index_log   round_ms   verdict");
    for cap in [0usize, 64, 256, 1_024] {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        // The index stage dumps through the shipped byte gate, so this fixture crosses it: the
        // property under test is that a capped dump reclaims, which needs a dump to happen.
        let options = StorageManagerOptions {
            index_gc_max_dump_buckets_per_round: cap,
            min_undumped_wal_bytes: 1,
            ..StorageManagerOptions::default()
        };
        let mut written = 0usize;
        let mut total_round_ms = 0u128;
        for _ in 0..ROUNDS {
            let engine = runtime.engine();
            for index in 0..BATCH {
                engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("dumpcap-{:08}", (written + index) % KEYSPACE),
                        value: vec![b'v'; 64],
                    },
                });
            }
            written += BATCH;
            let started = Instant::now();
            runtime.run_storage_manager_once(1, options.clone());
            total_round_ms += started.elapsed().as_millis();
        }
        let index = index_records(&runtime.engine());
        // Reclaiming means the log is a bounded multiple of one batch, not of the total.
        let verdict = if index < BATCH * 2 {
            "reclaims"
        } else if index < written / 2 {
            "lagging"
        } else {
            "STOPPED"
        };
        let per_round = total_round_ms / ROUNDS as u128;
        eprintln!("  {cap:>6}   {written:>8}   {index:>9}   {per_round:>8}   {verdict}");
    }
}

/// A capped reclaim_index dump still reclaims the index log.
///
/// #1500 capped this dump and index-log reclaim stopped dead -- 16,000 records before a round and
/// 16,000 after -- so the stage was left dumping the WHOLE dirty set with a comment saying not to
/// cap it. That is ~68% of a maintenance round: 14,579 ms of a 21,365 ms round on a 32,000-record
/// log.
///
/// The reason it broke was coverage: `wal_plan.safe_to_reclaim` needs a durable manifest for every
/// live generation, and the whole-dirty-set dump was what produced one. #1516 then fixed the
/// frozen reclaim frontier -- a clean bucket no longer pins the floor for ever, and an unset floor
/// no longer erases it -- which is the mechanism that made a bounded dump fail to advance
/// anything.
///
/// So the constraint recorded in #1500 no longer holds, and this is the guard that says so: a
/// capped dump reclaims as well as an unbounded one.
///
/// What it does NOT do, despite being the obvious thing to claim, is detect a re-frozen frontier.
/// That was checked rather than assumed: reverting #1516's `dirty_object_count > 0` condition
/// leaves this test PASSING. The fixture overwrites a 500-key space, so every bucket is dirty
/// every round, `dirty_object_count > 0` holds for all of them, and the condition being reverted
/// never applies. Catching that regression needs a fixture with CLEAN buckets -- buckets dumped
/// once and not written again -- which is the state where a clean bucket's stale manifest pins the
/// floor. Worth building; not built here, and this guard should not be read as covering it.
#[test]
fn a_capped_index_dump_still_reclaims() {
    const BATCH: usize = 2_000;
    const ROUNDS: usize = 24;
    // Overwrites, so records genuinely become garbage. With distinct keys almost every record is
    // the live version of a key, nothing is reclaimable, and both arms below would report the full
    // count while proving nothing.
    const KEYSPACE: usize = 500;

    fn run(cap: usize) -> (usize, usize) {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        // The index stage dumps through the shipped byte gate, so this fixture crosses it: the
        // property under test is that a capped dump reclaims, which needs a dump to happen.
        let options = StorageManagerOptions {
            index_gc_max_dump_buckets_per_round: cap,
            // The old trigger, on purpose: these rounds exist to reclaim a small fixture's log, which
            // the shipped byte gate would (correctly) leave alone.
            min_undumped_wal_bytes: 1,
            ..StorageManagerOptions::default()
        };
        let mut written = 0usize;
        let mut peak_index_bytes = 0u64;
        for _ in 0..ROUNDS {
            let engine = runtime.engine();
            for index in 0..BATCH {
                engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("dumpcapguard-{:08}", (written + index) % KEYSPACE),
                        value: vec![b'v'; 64],
                    },
                });
            }
            written += BATCH;
            peak_index_bytes = peak_index_bytes.max(runtime.engine().index_log_store().log_len_bytes(1));
            runtime.run_storage_manager_once(1, options.clone());
        }
        assert!(peak_index_bytes >= 1 << 20,
            "the fixture must cross the index collector's byte gate: peak {peak_index_bytes}");
        // Budget for pressure preparation, re-recording and bounded validation of each piece.
        for _ in 0..(3 * BATCH * ROUNDS / 200) {
            runtime.run_storage_manager_once(1, options.clone());
        }
        let remaining = runtime
            .engine()
            .index_log_store()
            .scan(1, 0, u64::MAX, u64::MAX)
            .map(|records| records.len())
            .expect("scan retained log");
        eprintln!("index cap={cap} peak_bytes={peak_index_bytes} written={written} retained={remaining}");
        runtime.engine().invalidate_shard_cache(1);
        for index in 0..KEYSPACE {
            let response = runtime.engine().execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: format!("dumpcapguard-{index:08}") },
            });
            assert!(response.status.ok, "cold read {index}: {:?}", response.status);
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![b'v'; 64]) });
        }
        (written, remaining)
    }

    let (written, unbounded) = run(0);
    let (_, capped) = run(64);
    // AND 200, the cap an A/B was run at. The shipped default is 0 because arming it makes
    // `reclaim_page` eligible and the round three to five times worse -- see the option's own
    // comment -- but the cap still has to RECLAIM, or the reason it is off would be wrong.
    let (_, shipped) = run(200);

    // The denominator: the unbounded arm has to reclaim, or "the capped arm matches it" is a
    // statement about two broken runs.
    assert!(
        unbounded < written / 2,
        "the UNBOUNDED arm did not reclaim ({unbounded} of {written} left), so this fixture cannot \
         tell whether the cap is what broke anything"
    );
    assert!(
        capped < written / 2,
        "a capped dump stopped index-log reclaim: {capped} of {written} records left, against \
         {unbounded} with no cap -- the reclaim floor is not advancing on the bounded path"
    );
    assert!(
        shipped < written / 2,
        "a 200-bucket cap stopped index-log reclaim: {shipped} of {written} records left, \
         against {unbounded} with no cap -- so the recorded reason this cap is off (it moves \
         work to reclaim_page, not that it breaks reclaim) is wrong"
    );
}

/// A bucket that stopped being written does not pin the reclaim floor for ever.
///
/// #1514 measured both logs growing linearly under continuous ingestion while the plan reported
/// safe=true, full coverage, no blockers -- and a frontier frozen at 2001 for twelve rounds.
/// #1516 fixed it: the floor is a minimum over DIRTY buckets only, and an unset floor means "no
/// constraint" rather than zero. It shipped as 14 lines in one file with NO test, which is why
/// this exists.
///
/// The bug needs CLEAN buckets to show itself -- buckets dumped once and never written again. A
/// dirty-everything fixture cannot reproduce it: every bucket constrains the floor legitimately,
/// so including clean ones changes nothing. That is not hypothetical; the guard beside this one
/// (`a_capped_index_dump_still_reclaims`) overwrites a small key space, and reverting #1516 leaves
/// it passing.
///
/// So: write widely, dump everything, then keep writing to a SMALL subset. The buckets left behind
/// are clean, and their manifests hold sequence numbers from the first phase. Before #1516 those
/// stale manifests pinned the floor and neither log could ever be reclaimed past them.
#[test]
fn a_bucket_that_went_quiet_does_not_pin_the_reclaim_floor() {
    const WIDE_KEYS: usize = 2_000;
    const HOT_KEYS: usize = 20;
    const ROUNDS: usize = 48;
    const BATCH: usize = 1_000;

    let dir = tempfile::tempdir().unwrap();
    let open = || {
        let engine = TemporalEngine::with_local_dirs(
            1 << 20, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
        );
        engine.load_shard(1);
        assert!(engine.list_bucket_dump_manifests(1).is_empty());
        engine
    };
    let engine = open();
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );

    // Phase one: write widely, so many buckets carry a sequence, then dump them all.
    {
        let engine = runtime.engine();
        for index in 0..WIDE_KEYS {
            assert!(engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("quiet-wide-{:08}", index),
                    value: vec![b'v'; 64],
                },
            }).status.ok);
        }
    }
    let gate_crossed = StorageManagerOptions {
        min_undumped_wal_bytes: 1,
        ..StorageManagerOptions::default()
    };
    runtime.run_storage_manager_once(1, gate_crossed.clone());

    // Phase two: keep writing, but only to a handful of keys. Every bucket the wide phase touched
    // and this one does not is now CLEAN, holding a manifest from phase one.
    let mut written = 0usize;
    let mut peak_index_bytes = 0u64;
    for generation in 0..ROUNDS {
        let engine = runtime.engine();
        for index in 0..BATCH {
            assert!(engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("quiet-hot-{:04}", (written + index) % HOT_KEYS),
                    value: vec![generation as u8; 64],
                },
            }).status.ok);
        }
        written += BATCH;
        peak_index_bytes = peak_index_bytes.max(runtime.engine().index_log_store().log_len_bytes(1));
        runtime.run_storage_manager_once(1, gate_crossed.clone());
    }

    assert!(peak_index_bytes >= 1 << 20,
        "the hot writes must cross the index collector's byte gate: peak {peak_index_bytes}");
    for _ in 0..(3 * BATCH * ROUNDS / 200) {
        runtime.run_storage_manager_once(1, gate_crossed.clone());
    }

    let engine = runtime.engine();
    let verify = |engine: &TemporalEngine| {
        for (key, expected) in (0..WIDE_KEYS).map(|i| (format!("quiet-wide-{i:08}"), b'v'))
            .chain((0..HOT_KEYS).map(|i| (format!("quiet-hot-{i:04}"), (ROUNDS - 1) as u8)))
        {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringGet { key: key.clone() },
            });
            assert!(response.status.ok, "cold read {key}: {:?}", response.status);
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![expected; 64]) }, "{key}");
        }
    };
    engine.invalidate_shard_cache(1);
    verify(&engine);
    let wal_records = engine
        .write_ahead_log_store()
        .scan(1, 0, u64::MAX, u64::MAX)
        .map(|records| records.len())
        .expect("scan retained log");
    let index_records = engine
        .index_log_store()
        .scan(1, 0, u64::MAX, u64::MAX)
        .map(|records| records.len())
        .expect("scan retained log");
    eprintln!("quiet buckets peak_bytes={peak_index_bytes} written={written} wal={wal_records} index={index_records}");

    // The denominator: phase two has to have written enough that a frozen floor is visible as
    // growth rather than lost in the noise of phase one.
    assert!(
        written >= BATCH * ROUNDS,
        "phase two wrote {written} records, too few to tell a frozen floor from a moving one"
    );
    // Neither log may hold everything phase two wrote. A floor pinned by the quiet buckets from
    // phase one cannot advance, and both logs then grow with the total.
    assert!(
        wal_records < written,
        "the write-ahead log holds {wal_records} records against {written} written -- a bucket \
         that went quiet is pinning the reclaim floor"
    );
    assert!(
        index_records < written,
        "the index log holds {index_records} records against {written} written -- a bucket that \
         went quiet is pinning the reclaim floor"
    );
    assert!(engine.list_bucket_dump_manifests(1).is_empty());
    drop(engine);
    drop(runtime);
    verify(&open());
}

/// Eviction opens its gate, because the cache it measures still exists when it looks.
///
/// `apply_storage_eviction` compares `eviction_memory_pressure_threshold` against the shard's
/// cache bytes. A blanket whole-shard cache invalidation stage used to run FIRST -- so eviction
/// read 0 and skipped with `memory_pressure_below_threshold` every round, whatever the threshold
/// was. Measured over ten rounds in #1536: the gate never opened once. Eviction had never evicted
/// anything on a default server, and `executed_stages` said "evict" either way.
///
/// That invalidation stage is gone: expire then evict is the whole of the round's memory relief.
#[test]
fn eviction_opens_its_gate_when_the_cache_is_still_there() {
    let _resident = crate::engine::value_once_in_test(true);
    const KEYS: usize = 1_000;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    {
        let engine = runtime.engine();
        for index in 0..KEYS {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("evictgate-{:06}", index),
                    value: vec![b'v'; 128],
                },
            });
        }
        // Read everything back, so there is a populated cache for the gate to measure.
        for index in 0..KEYS {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: format!("evictgate-{:06}", index),
                },
            });
        }
    }

    let warm = runtime.engine().cache().stats().memory_bytes;
    // The denominator. With an empty cache the gate is correct to stay shut and this proves
    // nothing about ordering.
    assert!(
        warm > 0,
        "the cache held nothing after reading every key back, so the gate has nothing to measure"
    );

    // A threshold below what the fixture actually built, so a gate reading the real cache must
    // open and a gate reading a zeroed one cannot.
    let options = StorageManagerOptions {
        enable_evict: true,
        eviction_memory_pressure_threshold: warm / 4,
        // The shipped bound pinned away: this fixture is about the WIDE gate's threshold.
        index_resident_limit_bytes: 0,
        ..StorageManagerOptions::default()
    };
    let report = runtime.run_storage_manager_once(1, options);
    let eviction = report
        .eviction
        .as_ref()
        .expect("the round ran the evict stage but carried no eviction report");

    assert!(
        eviction.pressure_gate_open,
        "eviction did not open its gate: it measured {} against a threshold of {} on a cache \
         holding {warm} bytes, and skipped with {:?} -- an earlier stage has zeroed what it reads",
        eviction.pressure_before,
        eviction.memory_pressure_threshold,
        eviction.skipped_reason,
    );
}

/// How long does an expired key survive when the keyspace is large? Prints.
///
///   cargo test -p temporalstore-rust --lib how_long_an_expired_key_survives \
///       -- --ignored --nocapture --test-threads=1
///
/// `expires_at_ms` is a `BTreeMap<String, u64>` -- keyed by KEY, with the deadline as the value --
/// and `expiry_window` walks it in KEY order from a cursor, bounded by a scan budget. The caller
/// then tests `expires_at <= now` on what came back. So a key whose deadline has passed is found
/// only when the cursor happens to reach it, and every key that is NOT due is walked and charged
/// against the same budget on the way.
///
/// That makes time-to-expire a function of how many keys carry deadlines, not of how many are
/// actually due. The design being followed stores TTLs per bucket and keeps a per-bucket MINIMUM,
/// so a whole bucket that cannot contain anything due is skipped in one comparison and never
/// loaded.
///
/// This measures the consequence directly: a handful of already-expired keys hidden in a large
/// keyspace of live ones, and how many maintenance rounds pass before they are actually removed.
/// At 30 s a round, a round count IS a latency.
#[test]
#[ignore]
fn how_long_an_expired_key_survives() {
    const DUE_KEYS: usize = 10;
    const MAX_ROUNDS: usize = 60;

    for live_keys in [1_000usize, 10_000, 40_000] {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        {
            let engine = runtime.engine();
            // Live keys with a long TTL: never due, but every one of them carries a deadline and
            // so sits in the map the sweep walks.
            for index in 0..live_keys {
                engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSetEx {
                        key: format!("live-{:08}", index),
                        value: vec![b'v'; 32],
                        ttl_ms: 3_600_000,
                    },
                });
            }
            // The keys under test, with a TTL that has already passed by the time the first round
            // runs. "zzz" so they sort AFTER the live ones -- the cursor has to walk the whole
            // live set to reach them, which is the cost being measured.
            for index in 0..DUE_KEYS {
                engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSetEx {
                        key: format!("zzz-due-{:04}", index),
                        value: vec![b'v'; 32],
                        ttl_ms: 1,
                    },
                });
            }
        }

        let options = StorageManagerOptions::default();
        // Count what the SWEEP removed, never a read.
        //
        // A `StringGet` on an expired key triggers lazy expiry (`remove_if_expired`), so probing
        // for presence would delete the very keys under measurement and make the sweep look as
        // though it had found them. The stat counts only what the sweep itself removed.
        let before = runtime.stats().expired_records_removed;
        let mut rounds_until_gone: Option<usize> = None;
        for round in 0..MAX_ROUNDS {
            runtime.run_storage_manager_once(1, options.clone());
            let removed = runtime
                .stats()
                .expired_records_removed
                .saturating_sub(before);
            if removed >= DUE_KEYS as u64 {
                rounds_until_gone = Some(round + 1);
                break;
            }
        }
        match rounds_until_gone {
            Some(rounds) => eprintln!(
                "  live_keys={live_keys:>6}  expired after {rounds:>3} round(s)  (~{}s at 30s/round)",
                rounds * 30
            ),
            None => eprintln!(
                "  live_keys={live_keys:>6}  STILL PRESENT after {MAX_ROUNDS} rounds (~{}s)",
                MAX_ROUNDS * 30
            ),
        }
    }
}

/// An expired key is removed in a bounded number of rounds, whatever the keyspace.
///
/// The sweep used to walk `expires_at_ms` in KEY order from a cursor, testing deadlines as it
/// went, so a key that was not due was still walked and charged against the round's scan budget.
/// Time-to-expire was therefore keyspace/scan_budget rounds: ten expired keys behind 10,000 live
/// ones survived more than sixty rounds, and behind 40,000 they survived just as long.
///
/// `expiry_by_bucket` orders the same deadlines by deadline, so the due keys are a PREFIX and
/// the walk stops at the first one in the future. Measured after the change: one round at 1,000,
/// 10,000 and 40,000 live keys alike.
///
/// This guards the property that matters -- that the bound does not depend on the keyspace -- by
/// hiding the due keys behind a large live set and sorting them AFTER it, which is exactly the
/// arrangement the key-ordered scan was worst at.
#[test]
fn an_expired_key_is_removed_in_a_bounded_number_of_rounds() {
    const LIVE_KEYS: usize = 5_000;
    const DUE_KEYS: usize = 5;
    // Generous next to the measured 1, so this fails on a return to keyspace-proportional
    // latency (which would need ~39 rounds at this size) and not on a round of slack.
    const ROUND_BUDGET: usize = 3;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    {
        let engine = runtime.engine();
        for index in 0..LIVE_KEYS {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSetEx {
                    key: format!("live-{index:08}"),
                    value: vec![b'v'; 16],
                    ttl_ms: 3_600_000,
                },
            });
        }
        // "zzz" so the due keys sort AFTER every live one: a key-ordered cursor has to traverse
        // the whole live set to reach them.
        for index in 0..DUE_KEYS {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSetEx {
                    key: format!("zzz-due-{index:04}"),
                    value: vec![b'v'; 16],
                    ttl_ms: 1,
                },
            });
        }
    }

    // Count what the SWEEP removed. A `StringGet` would expire the key lazily on the way through
    // and make the sweep look as though it had found it.
    let before = runtime.stats().expired_records_removed;
    let options = StorageManagerOptions::default();
    let mut rounds_used = 0usize;
    for round in 0..ROUND_BUDGET {
        runtime.run_storage_manager_once(1, options.clone());
        rounds_used = round + 1;
        if runtime
            .stats()
            .expired_records_removed
            .saturating_sub(before)
            >= DUE_KEYS as u64
        {
            break;
        }
    }

    let removed = runtime
        .stats()
        .expired_records_removed
        .saturating_sub(before);
    assert!(
        removed >= DUE_KEYS as u64,
        "the sweep removed {removed} of {DUE_KEYS} expired keys in {rounds_used} round(s) behind \
         {LIVE_KEYS} live ones -- time-to-expire is scaling with the keyspace again"
    );
}

/// Does a compaction round cost the SHARD or the WORK? Prints.
///
///   cargo test -p temporalstore-rust --lib what_a_compaction_round_costs \
///       -- --ignored --nocapture --test-threads=1
///
/// #1465 gave compaction a budget of 2,048 block refs a round, and the round CONTINUES on the same
/// slab rather than re-rolling, so the work each round does is bounded and makes progress. What
/// that does not bound is the SCAN: the relocation walks `shard.bucket_index.hashes`, `shard.bucket_index.zsets`,
/// `shard.bucket_index.lists` and `shard.bucket_index.sets` from the start every round, so a block already sitting on the
/// target slab is still visited before being skipped.
///
/// The design being followed bounds the scan too: it walks `page_compaction_max_slots_per_round`
/// buckets through a PERSISTENT iterator and resumes where it stopped.
///
/// TWO "SKIP THE ROUND" CONDITIONS WERE TRIED AND BOTH REVERTED. Both make this probe read 1 round
/// and 0 refs at every size -- 3,430 ms down to ~650 at 32,000 keys -- and both are wrong. The
/// suite is what refused them, and between them they map out why the check is harder than it looks.
///
///   1. "every live block is already on the newest slab" -- 14 tests fail. It reads slab
///      MEMBERSHIP, so it skips a shard whose single slab is mostly garbage.
///   2. "stale_block_estimate == 0 && live_block_slab_count <= 1" -- 3 tests fail, among them
///      `feature_compaction_rewrites_shared_packed_block_once`. It reads dead space and spread, and
///      still misses shards that are fully live, on one slab, and want REPACKING.
///
/// Compaction turns out to do three things, and a skip has to respect all of them:
///
///   - reclaim dead space inside slabs        (`stale_page_estimate`)
///   - consolidate so older slabs become dead (`live_block_slab_count`)
///   - repack block LAYOUT into shared blocks   (neither metric sees this)
///
/// The third is the one that defeats a cheap check: `feature_compaction_rewrites_shared_packed_block_once`
/// appends feature points that share a packed block and expects compaction to rewrite it once, with
/// nothing dead and everything on one slab. Any real fix needs a layout signal -- something like the
/// model layout reports compaction already produces -- not a density number.
///
/// The waste measured above is real and worth fixing. It is not fixable by asking a question about
/// space alone, which is what both attempts did.
///
/// WHERE THE ANSWER ACTUALLY LIVES, found later: the decision is PER OBJECT and belongs to the
/// MODEL, not to the shard. Their compactor asks one per object and skips on an empty answer:
///
///     auto res = ModelManager::CompactPagesHint(model_id, object_blocks[object_id]);
///     if (block_indexes.empty()) { continue; }   // no need compaction
///
/// and a single-block model answers empty unconditionally -- their string model's whole
/// implementation is `return {};` with the comment "we keep data in single block, so no need do
/// compaction".
///
/// That is why all three global conditions were refused. There is no shard-wide predicate for
/// "needs compacting", because two objects in the same shard, on the same slab, with the same
/// staleness, get different answers depending on their model. It also explains why
/// `feature_compaction_rewrites_shared_packed_block_once` survives a skip that a string would not:
/// feature objects are packed across blocks and genuinely have something to consolidate.
///
/// Ours has no such hint. `compact_shard_blocks_with_budgets` walks `strings`, `hashes`, `zsets`,
/// `lists` and `sets` and relocates every live block, so it rewrites single-block objects that
/// cannot benefit. Adding the hint is not a small change -- declining to relocate an object leaves
/// its blocks on the old slab, which keeps that slab live and changes what block GC may collect --
/// but it is the shape the answer has to take, and it is not the shape either attempt above tried.
///
/// This measures the difference the only way that separates them -- run compaction until there is
/// nothing left to move, then time one more round. Whatever that round costs is scan, not work. If
/// it grows with the shard, the scan is the cost; if it is flat, the budget already bounds
/// everything that matters and there is nothing to fix here.
#[test]
#[ignore]
fn what_a_compaction_round_costs() {
    eprintln!("  keys   converge_rounds   idle_round_ms   moved_on_idle_round");
    for keys in [2_000usize, 8_000, 32_000] {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        for index in 0..keys {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashSet {
                    key: format!("compactscan-{:08}", index),
                    field: "f".to_string(),
                    value: vec![b'v'; 64],
                },
            });
        }

        // Compact until a round moves nothing: that is convergence, and everything after it is
        // pure scan.
        let mut converge_rounds = 0usize;
        for _ in 0..64 {
            let report = engine
                .compact_shard_blocks(1)
                .expect("compaction should succeed");
            converge_rounds += 1;
            if report.rewritten_object_blocks == 0 {
                break;
            }
        }

        let started = Instant::now();
        let idle = engine
            .compact_shard_blocks(1)
            .expect("compaction should succeed");
        let idle_ms = started.elapsed().as_millis();
        eprintln!(
            "  {keys:>5}   {converge_rounds:>15}   {idle_ms:>13}   {:>19}",
            idle.rewritten_object_blocks
        );
    }
}

/// Does compaction keep re-triggering itself on the PERIODIC path? Prints.
///
///   cargo test -p temporalstore-rust --lib does_compaction_retrigger_itself \
///       -- --ignored --nocapture --test-threads=1
///
/// `what_a_compaction_round_costs` shows compaction never reaching a fixed point when called
/// directly: 64 rounds, every one relocating all 2,000 live block refs. The code says why --
/// "a round that relocated everything closes, and the next starts fresh" -- so a completed round
/// drops its continuation state and the next rolls a FRESH slab and moves everything again.
///
/// Called directly that is merely wasteful. The question that decides whether it matters is
/// whether the PERIODIC loop keeps reaching it, because that stage only runs under
/// `stale_block_pressure` -- and rolling a fresh slab is precisely what leaves the previous one
/// stale. If compaction manufactures the pressure that triggers compaction, the loop rewrites the
/// whole live set every round for ever; if the gate shuts after a round or two, the direct-call
/// behaviour is a curiosity and not a defect.
///
/// WRITES NOTHING after the fixture: every round below acts on a store that is not changing, so
/// any repeated work is the loop's own doing.
///
/// MEASURED, and the answer is that this probe CANNOT reach the behaviour: `compact_ran` is false
/// on every round, with an insert-only fixture and with an overwrite-heavy one alike. The gate
/// counts stale SLABS, not stale blocks, and a couple of thousand small records fit inside one
/// slab -- so no fixture of this size opens it.
///
/// What that establishes: the no-fixed-point behaviour `what_a_compaction_round_costs` measures is
/// reachable through a DIRECT call -- the on-demand cycle and the operator compact RPC -- and is
/// NOT demonstrated on the periodic loop. The hypothesis that compaction manufactures the
/// stale-block pressure that re-triggers compaction is UNPROVEN, not confirmed: reaching it needs a
/// store spanning several slabs, which this fixture deliberately does not build.
///
/// Left in place because the negative is worth keeping: anyone reading the direct-call numbers
/// will want to know whether the periodic path shares them, and the answer so far is that nobody
/// has shown it does.
#[test]
#[ignore]
fn does_compaction_retrigger_itself() {
    const KEYS: usize = 2_000;
    const ROUNDS: usize = 12;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    {
        let engine = runtime.engine();
        for index in 0..KEYS {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashSet {
                    key: format!("retrigger-{:08}", index),
                    field: "f".to_string(),
                    value: vec![b'v'; 64],
                },
            });
        }
    }

    eprintln!("  round  compact_ran  rewritten_block_refs  round_ms");
    let options = StorageManagerOptions::default();
    let mut rounds_that_compacted = 0usize;
    let mut total_rewritten = 0usize;
    for round in 0..ROUNDS {
        let started = Instant::now();
        let report = runtime.run_storage_manager_once(1, options.clone());
        let elapsed = started.elapsed().as_millis();
        let ran = report
            .executed_stages
            .iter()
            .any(|stage| stage == "reclaim_page_relocate");
        let rewritten = report
            .compaction_report
            .as_ref()
            .map(|compaction| compaction.rewritten_object_blocks)
            .unwrap_or(0);
        if ran {
            rounds_that_compacted += 1;
        }
        total_rewritten += rewritten;
        eprintln!("  {round:>5}  {ran:>11}  {rewritten:>19}  {elapsed:>8}");
    }
    eprintln!(
        "  VERDICT: compacted on {rounds_that_compacted} of {ROUNDS} rounds, \
         {total_rewritten} block refs rewritten in total, over a store of {KEYS} that never changed"
    );
}

/// The evict stage keeps taking batches while they still help.
///
/// The stage used to take ONE batch of `eviction_batch_limit` and return, however far the pressure
/// still was from the threshold: measured at 16 victims freeing about 4,800 bytes against a
/// 1,775,000-byte overage, roughly 370 rounds at a round every thirty seconds. The design being
/// followed loops until usage is back under the limit and stops on a per-call COUNT budget --
/// `evict_count_limit` 100 against a batch size of 10 -- rather than after the first batch.
///
/// `eviction_count_limit` is that budget. What this asserts is that a round actually spends more
/// than one batch when the pressure warrants it, and that the report describes the STAGE rather
/// than its final batch: returning the last report alone would show only the unproductive batch
/// that stopped the loop and hide every victim taken before it.
#[test]
fn the_evict_stage_keeps_going_while_batches_still_help() {
    let _resident = crate::engine::value_once_in_test(true);
    const KEYS: usize = 3_000;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    {
        let engine = runtime.engine();
        for index in 0..KEYS {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("evictloop-{index:08}"),
                    value: vec![b'v'; 128],
                },
            });
        }
        for index in 0..KEYS {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: format!("evictloop-{index:08}"),
                },
            });
        }
    }

    let warm = runtime.engine().cache().stats().memory_bytes;
    // The denominator: with an empty cache the gate stays shut and nothing below means anything.
    assert!(
        warm > 0,
        "the cache held nothing after reading every key back, so eviction has nothing to work on"
    );

    let options = StorageManagerOptions {
        enable_evict: true,
        // A threshold far below what the fixture built, so one batch cannot possibly reach it and
        // the loop has a reason to keep going.
        eviction_memory_pressure_threshold: warm / 8,
        // The shipped bound pinned away: this fixture is about the WIDE gate's threshold.
        index_resident_limit_bytes: 0,
        ..StorageManagerOptions::default()
    };
    let batch_limit = options.eviction_batch_limit;
    let report = runtime.run_storage_manager_once(1, options);
    let eviction = report
        .eviction
        .as_ref()
        .expect("the round ran the evict stage but carried no eviction report");

    assert!(
        eviction.pressure_gate_open,
        "eviction did not open its gate on a cache of {warm} bytes, so the loop never ran: {:?}",
        eviction.skipped_reason
    );
    assert!(
        eviction.selected_victims.len() > batch_limit,
        "the stage took {} victims with a batch limit of {batch_limit} -- it stopped after one \
         batch while the pressure was still {} against a threshold of {}",
        eviction.selected_victims.len(),
        eviction.pressure_after,
        eviction.memory_pressure_threshold,
    );
}

/// Does the PERIODIC loop reach compaction's wasted work? Prints.
///
///   cargo test -p temporalstore-rust --lib does_the_periodic_loop_reach_compaction \
///       -- --ignored --nocapture --test-threads=1
///
/// #1547 measured compaction never reaching a fixed point when called directly, and left one
/// question open: whether the PERIODIC loop ever gets there. Two fixtures failed to open the
/// stale-block gate and the answer was recorded as UNPROVEN.
///
/// This builds the condition deliberately instead of hoping for it. The gate wants a stale SLAB
/// and `stale_block_slab_pressure` is 1, but a slab is a GiB by default, so no fixture of a
/// reasonable size rolls one by writing. Rolling explicitly and then overwriting everything leaves
/// the first slab holding nothing live -- which is a stale slab, cheaply.
///
/// Then it runs rounds over a store nobody is writing to, and reports whether compaction keeps
/// firing. If it does, the direct-call waste is production behaviour and #1547's caveat can be
/// closed the other way.
#[test]
#[ignore]
fn does_the_periodic_loop_reach_compaction() {
    const KEYS: usize = 400;
    const ROUNDS: usize = 10;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    {
        let engine = runtime.engine();
        for index in 0..KEYS {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashSet {
                    key: format!("periodiccompact-{index:05}"),
                    field: "f".to_string(),
                    value: vec![b'v'; 64],
                },
            });
        }
        // Force a roll so the writes above sit on a slab that is no longer active, then rewrite
        // every key so that slab holds nothing live at all.
        engine
            .block_store()
            // The SHARD'S writer: shard 1 appends through its own writer, so rolling the store's
            // legacy writer would leave the writes above on the shard's still-open slab.
            .roll_slab_for_shard(1)
            .expect("rolling a slab should succeed");
        for index in 0..KEYS {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashSet {
                    key: format!("periodiccompact-{index:05}"),
                    field: "f".to_string(),
                    value: vec![b'w'; 72],
                },
            });
        }
    }

    eprintln!("  round  compact_ran  rewritten_block_refs  round_ms");
    let options = StorageManagerOptions::default();
    let mut rounds_that_compacted = 0usize;
    let mut total_rewritten = 0usize;
    for round in 0..ROUNDS {
        let started = Instant::now();
        let report = runtime.run_storage_manager_once(1, options.clone());
        let elapsed = started.elapsed().as_millis();
        let ran = report
            .executed_stages
            .iter()
            .any(|stage| stage == "reclaim_page_relocate");
        let rewritten = report
            .compaction_report
            .as_ref()
            .map(|compaction| compaction.rewritten_object_blocks)
            .unwrap_or(0);
        if ran {
            rounds_that_compacted += 1;
        }
        total_rewritten += rewritten;
        eprintln!("  {round:>5}  {ran:>11}  {rewritten:>19}  {elapsed:>8}");
    }
    // Does the collector take away the slab each round leaves behind? If it did, the stale
    // pressure would clear and the next round would have no reason to run. If the count has
    // climbed with the rounds, compaction is outrunning block GC and that is what sustains it.
    let slabs_at_end = runtime
        .engine()
        .block_store()
        .slab_ids()
        .map(|ids| ids.len())
        .unwrap_or(0);
    eprintln!(
        "  VERDICT: compacted on {rounds_that_compacted} of {ROUNDS} rounds, {total_rewritten} \
         block refs rewritten, over a store that stopped changing before round 0; \
         {slabs_at_end} slabs remain"
    );
    if rounds_that_compacted == 0 {
        eprintln!(
            "  NOTE: the gate still did not open, so this says nothing about the periodic path"
        );
    }
}

/// Does a bucket dump cost the BUCKETS it was asked for, or the whole shard? Prints.
///
///   cargo test -p temporalstore-rust --lib what_a_bucket_dump_costs \
///       -- --ignored --nocapture --test-threads=1
///
/// `create_bucket_dump_manifest` takes a list of buckets, and `max_dump_buckets_per_round` exists
/// to bound how many a round takes. But the manifest is built around `export_index_bytes(shard_id)`
/// -- the WHOLE shard index, serialised and hashed -- whatever that list contains.
///
/// The design being followed dumps per slot: `DumpSlotNotInMemory` reads that slot's marked blocks
/// and metas out of the index and writes them without materialising the bucket, so a dump of one
/// slot costs one slot.
///
/// If the cost here is flat in the number of buckets, then bounding the round by bucket count
/// bounds the wrong thing, and it is the same shape as the expiry scan and the compaction scan:
/// the WORK is bounded and the SCAN is not.
#[test]
#[ignore]
fn what_a_bucket_dump_costs() {
    const KEYS: usize = 20_000;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for index in 0..KEYS {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("dumpcost-{index:08}"),
                value: vec![b'v'; 64],
            },
        });
    }

    // Which buckets exist, so the counts below ask for real ones.
    let all_buckets = engine
        .bucket_storage_summaries(1)
        .into_iter()
        .map(|summary| summary.routing_bucket)
        .collect::<Vec<_>>();
    eprintln!("  keys={KEYS} buckets={}", all_buckets.len());
    eprintln!("  buckets_asked   dump_ms");

    for count in [1usize, 8, 64, 512] {
        if count > all_buckets.len() {
            continue;
        }
        let selected = all_buckets.iter().copied().take(count).collect::<Vec<_>>();
        let started = Instant::now();
        let manifest = engine
            .create_bucket_dump_manifest(1, selected)
            .expect("dump should succeed");
        let elapsed = started.elapsed().as_millis();
        eprintln!("  {count:>13}   {elapsed:>7}");
        // Keep the manifest alive so the work is not optimised away.
        assert!(!manifest.manifest_id.is_empty());
    }
}

/// Does an index-GC round cost the LOG or the records it removes? Prints.
///
///   cargo test -p temporalstore-rust --lib what_an_index_gc_round_costs \
///       -- --ignored --nocapture --test-threads=1
///
/// `index_gc_max_entries_per_round` bounds how many index-log records a round REMOVES -- 256 by
/// default, reachable since #1524. What it does not bound is the read: the report opens with
/// `scan(shard_id, 0, u64::MAX, u64::MAX)`, the whole log, every round, and there is no cursor
/// anywhere to resume from.
///
/// The design being followed keeps a persistent `gc_scan_iterator_` and advances it with `Next()`
/// for `index_gc_max_num_per_round` entries, so a round reads what it is budgeted for and the next
/// round continues from there rather than starting over.
///
/// If the cost here grows with the LOG while the removal stays capped, this is the same shape as
/// the expiry walk (#1545), the compaction scan (#1547) and the whole-shard dump (#1559): the work
/// is bounded, the scan is not, and the knob counts the bounded half.
#[test]
#[ignore]
fn what_an_index_gc_round_costs() {
    eprintln!("  index_records   round_ms   removed");
    for writes in [2_000usize, 8_000, 32_000] {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        {
            let engine = runtime.engine();
            // Overwrite a bounded key space so records genuinely become garbage and the stage has
            // something to remove; with distinct keys almost every record is the live version of a
            // key and the removal would be zero for reasons that say nothing about scan cost.
            for index in 0..writes {
                engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("idxscan-{:08}", index % 500),
                        value: vec![b'v'; 64],
                    },
                });
            }
        }
        let before = runtime
            .engine()
            .index_log_store()
            .scan(1, 0, u64::MAX, u64::MAX)
            .map(|records| records.len())
            .unwrap_or(0);

        // Only the index stage, so the number is this stage's and not a whole round's.
        let options = StorageManagerOptions {
            enable_prepare: false,
            enable_wal_reclaim: false,
            enable_expire: false,
            enable_block_gc: false,
            enable_block_compaction: false,
            enable_metrics_reap: false,
            ..StorageManagerOptions::default()
        };
        let started = Instant::now();
        runtime.run_storage_manager_once(1, options);
        let elapsed = started.elapsed().as_millis();

        let after = runtime
            .engine()
            .index_log_store()
            .scan(1, 0, u64::MAX, u64::MAX)
            .map(|records| records.len())
            .unwrap_or(0);
        eprintln!(
            "  {before:>13}   {elapsed:>8}   {:>7}",
            before.saturating_sub(after)
        );
    }
}

/// What does the block-GC retain floor authorise, round by round? Prints.
///
///   cargo test -p temporalstore-rust --lib what_the_retain_floor_authorises \
///       -- --ignored --nocapture --test-threads=1
///
/// #1563 measured eleven slabs left after ten idle rounds: compaction rolls one a round and block
/// GC removes none, so `stale_block_pressure` never closes and compaction re-triggers for ever.
///
/// THE SUSPICION BELOW WAS RIGHT, AND IT IS FIXED. The periodic stage used to compute the floor as
///
///     stale_block_slab_ids.iter().min().saturating_add(1)
///
/// and `stale_block_slab_ids` is every slab NOT in the live set -- so the floor is derived FROM
/// the stale set. Taking the minimum and adding one authorises deleting slabs strictly below the
/// OLDEST stale slab, which is at most that one slab, however many are stale.
///
/// `the_block_gc_budget_reaches_the_periodic_loop` measured exactly that: against 6 collectable
/// slabs a round bounded at one slab removed 1, and a round with NO bound also removed 1. The
/// reduction is now `max` over the non-manifest-pinned stale slabs, and the same fixture removes
/// 5 with no bound. This diagnostic is kept because the treadmill question it asks -- is the
/// collector keeping pace with compaction, round by round -- is still worth being able to print.
///
/// This prints, per round, how many slabs are stale, what floor that produces, and how many the
/// collector actually removed. If removed stays at zero while stale climbs, the floor is not the
/// whole story; if removed is one a round while compaction adds one, it is a treadmill.
#[test]
#[ignore]
fn what_the_retain_floor_authorises() {
    const KEYS: usize = 400;
    const ROUNDS: usize = 10;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    {
        let engine = runtime.engine();
        for index in 0..KEYS {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashSet {
                    key: format!("retainfloor-{index:05}"),
                    field: "f".to_string(),
                    value: vec![b'v'; 64],
                },
            });
        }
        engine
            .block_store()
            // The SHARD'S writer: shard 1 appends through its own writer, so rolling the store's
            // legacy writer would leave the writes above on the shard's still-open slab.
            .roll_slab_for_shard(1)
            .expect("rolling a slab should succeed");
        for index in 0..KEYS {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashSet {
                    key: format!("retainfloor-{index:05}"),
                    field: "f".to_string(),
                    value: vec![b'w'; 72],
                },
            });
        }
    }

    eprintln!("  round  slabs  stale  floor  gc_ran  removed");
    let options = StorageManagerOptions::default();
    for round in 0..ROUNDS {
        let plan = runtime
            .engine()
            .storage_lifecycle_plan(crate::engine::reports::StorageLifecycleRequest {
                shard_id: 1,
                ..Default::default()
            });
        let stale = plan.stale_block_slab_ids.len();
        let floor = plan
            .stale_block_slab_ids
            .iter()
            .max()
            .map(|id| id.saturating_add(1))
            .unwrap_or(0);
        let slabs = runtime
            .engine()
            .block_store()
            .slab_ids()
            .map(|ids| ids.len())
            .unwrap_or(0);

        let report = runtime.run_storage_manager_once(1, options.clone());
        let gc_ran = report
            .executed_stages
            .iter()
            .any(|stage| stage == "reclaim_page");
        let removed = report
            .gc_report
            .as_ref()
            .map(|gc| gc.block_slabs_removed)
            .unwrap_or(0);
        eprintln!("  {round:>5}  {slabs:>5}  {stale:>5}  {floor:>5}  {gc_ran:>6}  {removed:>7}");
    }
}

/// Why does a stale slab below the retain floor survive? Prints.
///
///   cargo test -p temporalstore-rust --lib why_a_stale_slab_below_the_floor_survives \
///       -- --ignored --nocapture --test-threads=1
///
/// #1564 measured the block-GC retain floor freezing at 2 while stale slabs climbed to nine and the
/// collector removed nothing. It froze because the floor was then `min(stale) + 1`, so it could not
/// rise past the oldest stale slab -- but that only explains the freeze if the oldest stale slab is
/// itself unremovable, and it sits BELOW the floor, which the formula did authorise.
///
/// The floor is now `max(unpinned stale) + 1`. At `min + 1` the candidate set could not exceed ONE
/// slab, so no per-round budget on this stage could bind at any setting: measured in
/// `the_block_gc_budget_reaches_the_periodic_loop` as 1 removed at a budget of one and 1 removed
/// with no budget, against 6 collectable.
///
/// `gc_slabs_before_with_live_refs_selected` keeps a slab below the floor for exactly two reasons,
/// and the report names both: it is the CURRENT slab, or it is LIVE. And the periodic stage widens
/// "live" beyond blocks -- `run_gc_inner` adds every slab named by a bucket dump manifest:
///
///     for manifest in inner.engine.list_bucket_dump_manifests(request.shard_id) {
///         live_block_slab_ids.extend(manifest.block_slab_ids.iter().copied());
///     }
///
/// So a manifest written before compaction relocated the blocks still names the OLD slabs. This
/// separates the three: live-by-block, live-by-manifest, and current.
#[test]
#[ignore]
fn why_a_stale_slab_below_the_floor_survives() {
    const KEYS: usize = 400;
    const ROUNDS: usize = 6;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    {
        let engine = runtime.engine();
        for index in 0..KEYS {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashSet {
                    key: format!("whysurvive-{index:05}"),
                    field: "f".to_string(),
                    value: vec![b'v'; 64],
                },
            });
        }
        engine
            .block_store()
            // The SHARD'S writer: shard 1 appends through its own writer, so rolling the store's
            // legacy writer would leave the writes above on the shard's still-open slab.
            .roll_slab_for_shard(1)
            .expect("rolling a slab should succeed");
        for index in 0..KEYS {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashSet {
                    key: format!("whysurvive-{index:05}"),
                    field: "f".to_string(),
                    value: vec![b'w'; 72],
                },
            });
        }
    }

    eprintln!("  round  slabs  floor  live_by_block  live_by_manifest  manifests  removed  ret_live  ret_current");
    let options = StorageManagerOptions::default();
    for round in 0..ROUNDS {
        let engine = runtime.engine();
        let plan = engine.storage_lifecycle_plan(crate::engine::reports::StorageLifecycleRequest {
            shard_id: 1,
            ..Default::default()
        });
        let floor = plan
            .stale_block_slab_ids
            .iter()
            .max()
            .map(|id| id.saturating_add(1))
            .unwrap_or(0);
        let live_by_block = engine.live_block_slab_ids_all_shards();
        let manifests = engine.list_bucket_dump_manifests(1);
        let live_by_manifest = manifests
            .iter()
            .flat_map(|manifest| manifest.block_slab_ids.iter().copied())
            .collect::<std::collections::BTreeSet<_>>();
        let slabs = engine
            .block_store()
            .slab_ids()
            .map(|ids| ids.len())
            .unwrap_or(0);

        let report = runtime.run_storage_manager_once(1, options.clone());
        let gc = report.gc_report.as_ref();
        let removed = gc.map(|g| g.block_slabs_removed).unwrap_or(0);
        let ret_live = gc.map(|g| g.block_slabs_retained_live).unwrap_or(0);
        eprintln!(
            "  {round:>5}  {slabs:>5}  {floor:>5}  {:>12}  {:>16}  {:>9}  {removed:>7}  {ret_live:>8}  {:>11}",
            live_by_block.len(),
            live_by_manifest.len(),
            manifests.len(),
            "-"
        );
    }
}

/// An idle shard stops accumulating slabs: the collector keeps pace with compaction.
///
/// The block-GC retain floor was a MIN over the stale slabs, and `run_gc_inner` treats every slab
/// named by a bucket dump manifest as live. So once a dump exists, the slab it names is stale (its
/// blocks have moved) and retained (the manifest needs it) -- and `min` sat on that slab for ever.
/// The floor never advanced, every slab compaction rolled afterwards was above it, and the store
/// grew a slab a round on a shard nobody was writing to: measured at eleven slabs after ten rounds,
/// with the collector removing nothing after the first.
///
/// Same shape as #1516, where a reclaim frontier taken as a min over every bucket was pinned by one
/// clean bucket. The floor now reduces over stale slabs that are NOT manifest-pinned, so it
/// advances past them; they stay protected by the `is_live` check that was already refusing them.
/// The reduction is `max`: excluding the pinned slabs from the SET is what stops one immovable
/// member freezing the floor, which leaves the reduction free to admit every collectable slab
/// rather than only the oldest.
///
/// This asserts the property that failed: an idle shard reaches a steady slab count instead of
/// climbing. It writes NOTHING after the fixture, so any growth is the loop's own doing.
#[test]
fn an_idle_shard_stops_accumulating_slabs() {
    const KEYS: usize = 400;
    const ROUNDS: usize = 10;

    let _physical = crate::engine::value_once_in_test(false);
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let sealed_source = {
        let engine = runtime.engine();
        for index in 0..KEYS {
            let response = engine.execute_durable(ExecuteRequest {
                shard_id: 1,
                command: Command::HashSet {
                    key: format!("idleslabs-{index:05}"),
                    field: "f".to_string(),
                    value: vec![b'v'; 64],
                },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
        let live = engine.live_block_slab_ids_all_shards();
        assert!(!live.is_empty(), "the idle-compaction seed needs actual physical blocks");
        assert!(live.iter().all(|id| !crate::wal_record::is_wal_resident(*id)),
            "the idle-compaction seed must not remain in the WAL");
        // Roll, then rewrite three quarters: keep live records to relocate while taking the
        // sealed slab strictly below the default 50% utility gate, not exactly onto its boundary.
        // The first slab is left holed -- some live blocks, some dead --
        // which is a stale slab for a few hundred records instead of the gigabyte a natural roll
        // would need, and is a slab compaction can still do something about.
        //
        // It used to rewrite ALL of them, leaving the first slab holding nothing live. That is a
        // slab only the COLLECTOR can act on: no object has a block there, so there is nothing for
        // compaction to relocate off it, and the relocation hint now correctly declines the round.
        // The assertion this test exists for is unchanged; its denominator
        // (`compacted_rounds > 0`) is what stopped being reachable on the old fixture.
        let rolled = engine
            .block_store()
            // The SHARD'S writer: shard 1 appends through its own writer, so rolling the store's
            // legacy writer would leave the writes above on the shard's still-open slab.
            .roll_slab_for_shard(1)
            .expect("rolling a slab should succeed");
        for index in 0..KEYS * 3 / 4 {
            let response = engine.execute_durable(ExecuteRequest {
                shard_id: 1,
                command: Command::HashSet {
                    key: format!("idleslabs-{index:05}"),
                    field: "f".to_string(),
                    value: vec![b'w'; 72],
                },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
        let live = engine.live_block_slab_ids_all_shards();
        assert!(live.contains(&rolled.previous_block_slab_id),
            "the sealed source must still contain live records to relocate");
        assert!(live.contains(&rolled.new_block_slab_id),
            "the overwritten records must occupy the successor slab");
        rolled.previous_block_slab_id
    };

    let slabs_before = runtime
        .engine()
        .block_store()
        .slab_ids()
        .map(|ids| ids.len())
        .unwrap_or(0);
    let options = StorageManagerOptions::default();
    let pick = runtime.engine().block_store().pick_reclaim_victim(
        1, options.compaction_space_utility_threshold_basis_points,
    );
    assert!(pick.gate.ready, "the fixture needs an actual live-byte tally: {pick:?}");
    assert!(pick.gate.due && pick.victim.is_some(),
        "the fixture must select a physical victim under the shipped utility gate: {pick:?}");
    assert_eq!(pick.victim, Some(sealed_source));
    let mut compacted_rounds = 0usize;
    for _ in 0..ROUNDS {
        let report = runtime.run_storage_manager_once(1, options.clone());
        assert!(report.status.ok, "{:?}; executed={:?}; skipped={:?}",
            report.status, report.executed_stages, report.skipped_stages);
        if report
            .executed_stages
            .iter()
            .any(|stage| stage == "reclaim_page_relocate")
        {
            let compacted = report.compaction_report.as_ref()
                .expect("the detailed relocation round must retain its actual compaction report");
            assert!(compacted.status.ok, "{:?}", compacted.status);
            if compacted.relocated_bytes > 0 && compacted.compacted_objects > 0 {
                compacted_rounds += 1;
            }
        }
    }
    let slabs_after = runtime
        .engine()
        .block_store()
        .slab_ids()
        .map(|ids| ids.len())
        .unwrap_or(0);

    // The denominator: if compaction never ran it rolled no slabs, and a flat count would say
    // nothing about whether the collector can keep up with it.
    assert!(
        compacted_rounds > 0,
        "compaction never ran, so nothing rolled a slab and this measures an idle collector"
    );
    // A slab a round would be {ROUNDS} more. Steady state is a small constant; the bound is
    // deliberately loose so this fails on GROWTH, not on one slab of slack.
    assert!(
        slabs_after <= slabs_before + 2,
        "an idle shard grew from {slabs_before} to {slabs_after} slabs over {ROUNDS} rounds \
         ({compacted_rounds} of them compacting) -- the collector is not keeping pace, so the \
         retain floor has stopped advancing again"
    );
}
/// The slab compaction vacated is COLLECTED, so an idle shard's candidate count returns to zero.
///
/// THE DEFECT THIS HOLDS SHUT, as measured. #1627 stopped compaction re-triggering itself and
/// reported this half open: once the drain settles, the emptied slab is never destroyed. In every
/// settled round, at 8,000 records and again at 80,000:
///
///     slabs 2, stale 1, reclaim_candidates 1, relocatable 0
///
/// Nothing grows, which is why it was correctly separated -- but the shard keeps a dead slab's
/// bytes for ever and the candidate count never returns to zero, so any gate keying on it reads a
/// permanently-open condition.
///
/// WHY IT SURVIVED, and it is not the retain floor. The collector RAN in every one of those
/// rounds and refused: `run_gc_inner` holds back every slab a bucket dump manifest names, and the
/// newest manifest still named the slab compaction had emptied. #1565 stopped exactly such a slab
/// freezing the retain FLOOR and said in as many words that it does not make the slab deletable.
/// A manifest is only ever replaced by a DUMP, a dump is selected from DIRTY buckets, and an idle
/// shard has none -- so the pin was permanent. `storage_lifecycle_plan` now asks for that dump,
/// which is the one place both copies of the maintenance round read.
///
/// WHAT THIS ASSERTS, IN ORDER. Both denominators first, because either one makes every later
/// assertion pass for a reason that has nothing to do with the defect: compaction must have run,
/// and a slab must actually have gone stale inside the window. Then the property -- no vacated
/// slab is left standing -- which is what a reverted fix breaks. Then by which mechanism, and
/// WHERE the bytes went: quarantine, not an unlink, which is the delayed-destroy contract the
/// reclaim stage is written to.
///
/// THE PURGE NEEDS ITS AGE INJECTED. Quarantine enforces a ONE HOUR minimum, so a fixture that
/// waits can only ever watch slabs ENTER delayed destroy; a "purged 0" column from a short run
/// says nothing BY CONSTRUCTION. The last section calls the age-parameterised purge with 0 rather
/// than sleeping, which is the same thing an hour later.
///
/// WRITES NOTHING after the fixture, so every round below acts on a store that is not changing.
#[test]
fn an_idle_shard_collects_the_slab_compaction_vacated() {
    const RECORDS: usize = 1_200;
    const ROUNDS: usize = 10;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("vacated-{index:07}"),
                value: vec![b'v'; 128],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    // Overwrite a third, so the slab compaction drains is genuinely holed and the round it spends
    // on it is real work rather than a proof that an empty store compacts cheaply.
    engine.block_store().roll_slab_for_shard(1).unwrap();
    for index in 0..RECORDS / 3 {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("vacated-{index:07}"),
                value: vec![b'w'; 192],
            },
        });
        assert!(response.status.ok, "overwrite {index}: {:?}", response.status);
    }

    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let engine = runtime.engine();
    let options = StorageManagerOptions {
        // The index stage dumps through the byte gate, so this fixture crosses it.
        compaction_space_utility_threshold_basis_points: 10_000,
        min_undumped_wal_bytes: 1,
        ..StorageManagerOptions::default()
    };

    let mut compacting_rounds = 0_usize;
    let mut went_stale = std::collections::BTreeSet::<u64>::new();
    let mut stale_by_round = Vec::new();
    let mut candidates_by_round = Vec::new();
    let mut slabs_by_round = Vec::new();
    let mut slab_bytes_by_round = Vec::new();
    for _ in 0..ROUNDS {
        let report = runtime.run_storage_manager_once(1, options.clone());
        if report
            .executed_stages
            .iter()
            .any(|stage| stage == "reclaim_page_relocate")
        {
            compacting_rounds += 1;
        }
        assert!(report.status.ok, "{:?}", report.status);
        went_stale.extend(report.lifecycle_plan.stale_block_slab_ids.iter().copied());
        stale_by_round.push(report.pressure.stale_block_slab_count);
        candidates_by_round.push(report.pressure.reclaim_candidate_count);
        slabs_by_round.push(engine.block_store().slab_ids().unwrap_or_default().len());
        slab_bytes_by_round.push(
            engine
                .block_store()
                .slab_block_counts()
                .unwrap_or_default()
                .iter()
                .map(|(_id, physical_bytes, _count)| *physical_bytes)
                .sum::<u64>(),
        );
    }

    // DENOMINATORS, all three, before anything below is read as clean.
    assert!(
        compacting_rounds > 0,
        "compaction never ran over {ROUNDS} rounds, so no slab was ever vacated and the clean \
         counts below are about an idle compactor, not a working collector. slabs per round: \
         {slabs_by_round:?}"
    );
    assert!(
        !went_stale.is_empty(),
        "no slab went stale over {ROUNDS} rounds ({compacting_rounds} of them compacting), so \
         there was nothing for the collector to destroy and a zero here is vacuous. stale per \
         round: {stale_by_round:?}; slabs per round: {slabs_by_round:?}"
    );
    // THE PROPERTY. The slab compaction emptied is gone from the store.
    let slab_ids_after = engine.block_store().slab_ids().unwrap_or_default();
    let still_standing = went_stale
        .iter()
        .copied()
        .filter(|block_slab_id| slab_ids_after.contains(block_slab_id))
        .collect::<Vec<_>>();
    assert!(
        still_standing.is_empty(),
        "slabs {still_standing:?} were vacated by compaction and are STILL in the store after \
         {ROUNDS} rounds with nobody writing. stale per round: {stale_by_round:?}; reclaim \
         candidates per round: {candidates_by_round:?}; slabs per round: {slabs_by_round:?}; slab \
         bytes per round: {slab_bytes_by_round:?}"
    );

    assert!(engine.list_bucket_dump_manifests(1).is_empty());
    assert!(engine.live_block_slab_ids(1).iter().all(|id| !went_stale.contains(id)));

    // WHERE THE BYTES WENT: quarantine, not an unlink. The reclaim stage asks for delayed
    // destroy so a reader holding a stale address has an hour to stop holding it, and a collector
    // that started deleting outright would pass the assertion above while breaking that.
    let quarantined = engine
        .block_store()
        .delayed_destroy_slab_ids()
        .unwrap_or_default();
    let unaccounted = went_stale
        .iter()
        .copied()
        .filter(|block_slab_id| !quarantined.contains(block_slab_id))
        .collect::<Vec<_>>();
    assert!(
        unaccounted.is_empty(),
        "slabs {unaccounted:?} left the store without passing through delayed destroy \
         (quarantine holds {quarantined:?}) -- they were unlinked instead of quarantined"
    );

    // THE PURGE, WITH ITS AGE INJECTED. Waiting cannot reach this: quarantine enforces an hour.
    let quarantined_bytes = engine
        .block_store()
        .delayed_destroy_slab_reports()
        .unwrap_or_default()
        .iter()
        .map(|report| report.physical_bytes)
        .sum::<u64>();
    assert!(
        quarantined_bytes > 0,
        "quarantine holds {quarantined:?} but zero bytes, so the purge below would release \
         nothing and prove nothing"
    );
    let purge = engine
        .block_store()
        .purge_delayed_destroy_slabs_older_than(0)
        .expect("purging quarantine should succeed");
    assert_eq!(
        purge.purged_physical_bytes, quarantined_bytes,
        "an aged purge released {} of the {quarantined_bytes} bytes quarantine was holding: \
         {purge:?}",
        purge.purged_physical_bytes,
    );

    let plan_after =
        engine.storage_lifecycle_plan(crate::engine::reports::StorageLifecycleRequest {
            shard_id: 1,
            ..Default::default()
        });
    assert!(
        plan_after.stale_block_slab_ids.is_empty(),
        "a settled idle shard still reports stale slabs {:?} after the vacated slab was purged",
        plan_after.stale_block_slab_ids,
    );
    assert!(
        plan_after.reclaim_candidates.is_empty(),
        "a settled idle shard still reports {} reclaim candidates after the vacated slab was \
         purged, so the count a future gate keys on never returns to zero: {:?}",
        plan_after.reclaim_candidates.len(),
        plan_after.reclaim_candidates,
    );
}

/// An idle shard stops growing its index log, because compaction stops running on it.
///
/// THE DEFECT THIS HOLDS SHUT, as measured. A cadence fixture that writes 8,000 records,
/// overwrites a third, STOPS WRITING and runs twelve maintenance rounds. `compact_pages` executed
/// in all twelve, on a shard nobody was touching, and the index log climbed 63 bytes every one of
/// them -- 693 bytes over eleven rounds, about 181 KB a day per idle shard at a thirty-second
/// cadence, unbounded. The same fixture with compaction disabled grew by ZERO bytes, which is what
/// attributes the growth: compaction relocates blocks and persists a fresh index record each round,
/// and it kept re-triggering itself because the slab it had just emptied was still a reclaim
/// candidate, and `stale_block_pressure` counts candidates.
///
/// So the index log is the INDEPENDENT witness here, and it is the reason this guard asserts on
/// bytes rather than on the stage list. A stage list can be made to look right by moving the name
/// out of it; the log only stops growing if the work actually stopped.
///
/// WRITES NOTHING after the fixture. Every round below acts on a store that is not changing, so
/// any growth is the loop's own doing.
#[test]
fn an_idle_shard_stops_growing_its_index_log() {
    const RECORDS: usize = 1_200;
    const SETTLE_ROUNDS: usize = 6;
    const IDLE_ROUNDS: usize = 6;

    let _target = crate::storage_config::slab_target_scope_for_test(8 * 1024);
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("idle-index-{index:07}"),
                value: vec![b'v'; 128],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    // Overwrite a third, so compaction has genuine garbage to reclaim and the settle rounds below
    // are doing real work rather than proving that an empty store compacts cheaply.
    for index in 0..RECORDS / 3 {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("idle-index-{index:07}"),
                value: vec![b'w'; 192],
            },
        });
        assert!(response.status.ok, "overwrite {index}: {:?}", response.status);
    }

    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let engine = runtime.engine();
    // The settle/idle rounds overwrite a third of the records at a slightly larger
    // size, which leaves this fixture at ~77% space utility -- real garbage, but above the
    // default 50% compaction gate (DEFAULT_RECLAIM_UTILITY_THRESHOLD_BASIS_POINTS), which
    // no overwrite fraction under 100% at this value-size ratio can cross. Set a threshold
    // that matches what this fixture actually produces, so the settle rounds can do the
    // reclaiming they're meant to prove.
    let options = StorageManagerOptions {
        compaction_space_utility_threshold_basis_points: 8_000,
        ..StorageManagerOptions::default()
    };

    // Let compaction do the work it legitimately has: drain the slab the overwrites left holed.
    // That work is bounded -- a round relocates at most COMPACTION_ROUND_BLOCK_REFS refs and this
    // fixture's live set fits inside one round -- so the settle window does not have to be
    // generous, only finite.
    let mut settle_compactions = 0_usize;
    for _ in 0..SETTLE_ROUNDS {
        let report = runtime.run_storage_manager_once(1, options.clone());
        if report
            .executed_stages
            .iter()
            .any(|stage| stage == "reclaim_page_relocate")
        {
            settle_compactions += 1;
        }
    }

    let index_log_before = engine.index_log_store().log_len_bytes(1);
    let mut idle_rounds_that_compacted = Vec::new();
    let mut index_log_by_round = Vec::new();
    let mut candidates_by_round = Vec::new();
    for round in 0..IDLE_ROUNDS {
        let report = runtime.run_storage_manager_once(1, options.clone());
        if report
            .executed_stages
            .iter()
            .any(|stage| stage == "reclaim_page_relocate")
        {
            idle_rounds_that_compacted.push(round);
        }
        candidates_by_round.push(report.pressure.reclaim_candidate_count);
        index_log_by_round.push(engine.index_log_store().log_len_bytes(1));
    }
    let index_log_after = engine.index_log_store().log_len_bytes(1);

    // DENOMINATORS. Both of these can make every assertion below hold for a reason that has
    // nothing to do with the defect.
    assert!(
        settle_compactions > 0,
        "compaction never ran even while the shard had a holed slab to drain, so the flat index \
         log below says nothing about compaction stopping -- it says the fixture never started it"
    );
    assert!(
        index_log_before > 0,
        "the index log is empty, so it cannot be observed not to grow"
    );

    assert_eq!(
        index_log_after,
        index_log_before,
        "the index log of an IDLE shard grew {} bytes over {IDLE_ROUNDS} rounds ({index_log_before} \
         -> {index_log_after}, {} a round), with nobody writing to it. Per round: \
         {index_log_by_round:?}; reclaim candidates per round: {candidates_by_round:?}; compaction \
         ran in rounds {idle_rounds_that_compacted:?}",
        index_log_after.saturating_sub(index_log_before),
        index_log_after.saturating_sub(index_log_before) / IDLE_ROUNDS as u64,
    );

    assert!(
        idle_rounds_that_compacted.is_empty(),
        "compaction ran again on an idle shard, in rounds {idle_rounds_that_compacted:?} of \
         {IDLE_ROUNDS}, after {settle_compactions} settling rounds had already drained it -- it is \
         re-triggering on its own residue"
    );
}

/// The hint the maintenance round takes off its plan is the same answer as asking every object.
///
/// The round does not walk the shard to decide whether to compact -- it sums `live_page_refs`
/// over the reclaim candidates it already built, which costs nothing. The NORMATIVE definition is
/// the per-object one: for each object, are any of its blocks on a slab someone wants emptied?
/// This holds the cheap form to the normative one, so a change that separates them fails here
/// rather than in a shipped round.
///
/// It also pins the distinction the whole fix rests on. After compaction has drained the holed
/// slab, that slab is still a reclaim candidate -- it is nothing but dead space until the
/// collector destroys it -- so `stale_block_pressure` is still open. The hint is nevertheless
/// zero, because no object has a block left there. That is the difference between "this shard has
/// stale blocks" and "there is something for compaction to move", and no shard-wide predicate can
/// express it.
#[test]
fn the_relocation_hint_agrees_with_the_plan_it_is_taken_from() {
    const RECORDS: usize = 400;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for index in 0..RECORDS {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("hint-agree-{index:05}"),
                value: vec![b'v'; 128],
            },
        });
    }
    engine.block_store().roll_slab_for_shard(1).unwrap();
    for index in 0..RECORDS / 2 {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("hint-agree-{index:05}"),
                value: vec![b'w'; 192],
            },
        });
    }
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let engine = runtime.engine();
    // Exercise victim selection even when the sealed slabs are nearly full.
    let options = StorageManagerOptions {
        compaction_space_utility_threshold_basis_points: 10_000,
        ..StorageManagerOptions::default()
    };

    let (_pressure, plan) = runtime.storage_manager_pressure_snapshot(1, &options);
    let from_plan = crate::engine::compaction_relocatable_block_refs(&plan.reclaim_candidates);
    let hint = engine.compaction_relocation_hint(1, &plan.reclaim_candidates);
    assert!(
        hint.examined_object_count > 0,
        "the hint saw no objects at all, so agreeing on zero proves nothing: {hint:?}"
    );
    assert!(
        from_plan > 0,
        "the fixture left nothing to relocate before compaction ran, so the two forms would agree \
         on zero for the wrong reason: {plan:?}"
    );
    assert_eq!(
        from_plan, hint.relocatable_block_refs,
        "the round's cheap form and the per-object walk disagree: {from_plan} against {hint:?}"
    );

    // Now drain it, and ask again.
    for _ in 0..4 {
        runtime.run_storage_manager_once(1, options.clone());
    }
    let (pressure_after, plan_after) = runtime.storage_manager_pressure_snapshot(1, &options);
    let from_plan_after =
        crate::engine::compaction_relocatable_block_refs(&plan_after.reclaim_candidates);
    let hint_after = engine.compaction_relocation_hint(1, &plan_after.reclaim_candidates);
    assert_eq!(
        from_plan_after, hint_after.relocatable_block_refs,
        "the two forms disagree once the shard is drained: {from_plan_after} against {hint_after:?}"
    );
    assert_eq!(
        hint_after.relocatable_block_refs, 0,
        "the shard was drained and nobody wrote to it, so no object should have a block on a slab \
         worth emptying: {hint_after:?}"
    );
    assert!(
        hint_after.examined_object_count > 0,
        "the objects vanished, so the zero above is not the one this test is about: {hint_after:?}"
    );
    let _ = pressure_after;
}

/// Does the idle shard settle at a corpus ten times bigger? Prints, and asserts. Release only.
///
///   cargo test --release -p temporalstore-rust --lib an_idle_shard_settles_at_both_corpus_sizes \
///       -- --ignored --nocapture --test-threads=1
///
/// WHY A SECOND SIZE. At 8,000 records a compaction round relocates the whole live set inside
/// COMPACTION_ROUND_BLOCK_REFS x 4 rounds, so the drain finishes fast and the shard reaches the
/// state where the self-retrigger is visible. At 80,000 it takes about forty rounds, and a run of
/// thirty-two never gets there: it shows source slab 0 -> destination slab 1 in every round, no
/// fully-stale slab in any round, nothing collected, and slab bytes climbing 60%.
///
/// THAT IS NOT A SECOND DEFECT AND THIS SAYS SO IN COLUMNS. It is ONE bounded relocation still in
/// progress. A round that spends its ref budget stays open and the next resumes onto the same
/// destination slab -- which is exactly why the source and destination do not advance -- and the
/// source slab cannot go stale until the last of its live blocks has moved. The peak footprint
/// while that happens is the live set twice over, once on each slab, and it comes back down when
/// the drain completes and the source is collected.
///
/// What the two sizes have in common is the END of the drain, and that is where the defect lives:
/// the round closes, the shard is as compact as this compactor can make it, and the next round
/// rolls a fresh slab and moves everything again. This runs each size until the drain is done and
/// then keeps going with NO WRITER, so the tail is what the assertions read.
#[test]
#[ignore]
fn an_idle_shard_settles_at_both_corpus_sizes() {
    for records in [8_000usize, 80_000usize] {
        settle_one_corpus(records);
    }
}

fn settle_one_corpus(records: usize) {
    // Enough rounds for the drain (records / COMPACTION_ROUND_BLOCK_REFS, about 40 at 80,000) plus
    // a tail. The loop stops early once the tail is established, so the cap only has to be big
    // enough not to cut the drain short.
    let max_rounds = records / 1_024 + 24;
    const TAIL: usize = 8;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for index in 0..records {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("settle-{index:07}"),
                value: vec![b'v'; 128],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    for index in 0..records / 3 {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("settle-{index:07}"),
                value: vec![b'w'; 192],
            },
        });
    }

    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let engine = runtime.engine();
    let options = StorageManagerOptions::default();

    eprintln!("  [settle] {records} records written, then NO further writes");
    eprintln!(
        "  [settle] {:>5} {:>7} {:>9} {:>9} {:>6} {:>12} {:>6} {:>11} {:>11} {:>10} {:>9} {:>10} \
{:>9} {:>13}",
        "round", "compact", "rewritten", "src->dst", "slabs", "slab_bytes", "stale", "candidates",
        "relocatable", "idx_bytes", "collected", "quarantine", "manifests", "manifest_slabs",
    );

    let mut rounds_that_compacted = 0usize;
    let mut last_compacting_round: Option<usize> = None;
    let mut index_log_by_round: Vec<u64> = Vec::new();
    let mut slab_bytes_by_round: Vec<u64> = Vec::new();
    let mut went_stale = std::collections::BTreeSet::<u64>::new();
    let mut rounds_run = 0usize;
    for round in 0..max_rounds {
        rounds_run = round + 1;
        let report = runtime.run_storage_manager_once(1, options.clone());
        let compacted = report
            .executed_stages
            .iter()
            .any(|stage| stage == "reclaim_page_relocate");
        if compacted {
            rounds_that_compacted += 1;
            last_compacting_round = Some(round);
        }
        let (rewritten, source, destination) = report
            .compaction_report
            .as_ref()
            .map(|compaction| {
                (
                    compaction.rewritten_object_blocks,
                    compaction.previous_block_slab_id,
                    compaction.compacted_block_slab_id,
                )
            })
            .unwrap_or((0, 0, 0));
        let slab_ids = engine.block_store().slab_ids().unwrap_or_default();
        let slab_bytes: u64 = engine
            .block_store()
            .slab_block_counts()
            .unwrap_or_default()
            .iter()
            .map(|(_id, physical_bytes, _count)| *physical_bytes)
            .sum();
        let relocatable = crate::engine::compaction_relocatable_block_refs(
            &report.lifecycle_plan.reclaim_candidates,
        );
        let index_log_bytes = engine.index_log_store().log_len_bytes(1);
        index_log_by_round.push(index_log_bytes);
        slab_bytes_by_round.push(slab_bytes);
        // What the COLLECTOR did with the slab compaction vacated, beside what compaction did.
        // `collected` is the reclaim stage's own count, `quarantine` is how many slabs are
        // sitting in delayed destroy, and the two manifest columns are what used to hold the
        // slab back: a bucket dump manifest names it, so `run_gc_inner` counts it as live.
        let collected = report
            .gc_report
            .as_ref()
            .map(|gc| gc.block_slabs_removed)
            .unwrap_or(0);
        let quarantined = engine
            .block_store()
            .delayed_destroy_slab_ids()
            .unwrap_or_default();
        let manifests = engine.list_bucket_dump_manifests(1);
        let manifest_slabs = manifests
            .iter()
            .flat_map(|manifest| manifest.block_slab_ids.iter().copied())
            .collect::<std::collections::BTreeSet<_>>();
        went_stale.extend(report.lifecycle_plan.stale_block_slab_ids.iter().copied());
        eprintln!(
            "  [settle] {round:>5} {compacted:>7} {rewritten:>9} {:>9} {:>6} {slab_bytes:>12} \
{:>6} {:>11} {relocatable:>11} {index_log_bytes:>10} {collected:>9} {:>10} {:>9} {:>13}",
            format!("{source}->{destination}"),
            slab_ids.len(),
            report.pressure.stale_block_slab_count,
            report.pressure.reclaim_candidate_count,
            quarantined.len(),
            manifests.len(),
            format!("{manifest_slabs:?}"),
        );
        if round + 1 >= TAIL
            && last_compacting_round
                .map(|last| round.saturating_sub(last) >= TAIL)
                .unwrap_or(false)
        {
            break;
        }
    }

    // DENOMINATOR. A run where compaction never fired says nothing about it settling.
    assert!(
        rounds_that_compacted > 0,
        "compaction never ran at {records} records, so this measures an idle collector and not a \
         settled compactor"
    );
    let last_compacting_round =
        last_compacting_round.expect("a compacting round, since one was counted");
    assert!(
        rounds_run.saturating_sub(last_compacting_round) > TAIL,
        "compaction was still running at round {last_compacting_round} of {rounds_run} at \
         {records} records -- the drain did not finish inside the cap, so the tail below is not a \
         settled shard. index log per round: {index_log_by_round:?}"
    );

    let tail_first_index_log = index_log_by_round[rounds_run - TAIL];
    let tail_last_index_log = index_log_by_round[rounds_run - 1];
    assert_eq!(
        tail_first_index_log,
        tail_last_index_log,
        "the index log of a SETTLED idle shard at {records} records grew {} bytes over the last \
         {TAIL} rounds, with nobody writing: {index_log_by_round:?}",
        tail_last_index_log.saturating_sub(tail_first_index_log),
    );
    let tail_first_slab_bytes = slab_bytes_by_round[rounds_run - TAIL];
    let tail_last_slab_bytes = slab_bytes_by_round[rounds_run - 1];
    assert!(
        tail_last_slab_bytes <= tail_first_slab_bytes,
        "slab bytes of a SETTLED idle shard at {records} records grew from {tail_first_slab_bytes} \
         to {tail_last_slab_bytes} over the last {TAIL} rounds: {slab_bytes_by_round:?}"
    );

    // THE COLLECTOR'S HALF, which #1627 measured open and left open: the slab compaction emptied
    // used to stand for ever, because two retained bucket dump manifests still named it and
    // `run_gc_inner` counts a manifest-named slab as live. Measured before the fix, in EVERY
    // settled round at both sizes: slabs 2, stale 1, candidates 1, collected 0, quarantine 0.
    //
    // Denominator first: a slab has to have gone stale inside the run, or "none left standing"
    // is a statement about a shard that never vacated one.
    assert!(
        !went_stale.is_empty(),
        "no slab went stale at {records} records over {rounds_run} rounds, so the collector had \
         nothing to destroy and the assertion below would hold vacuously"
    );
    let slab_ids_after = engine.block_store().slab_ids().unwrap_or_default();
    let still_standing = went_stale
        .iter()
        .copied()
        .filter(|block_slab_id| slab_ids_after.contains(block_slab_id))
        .collect::<Vec<_>>();
    assert!(
        still_standing.is_empty(),
        "slabs {still_standing:?} were vacated by compaction at {records} records and are STILL \
         in the store after {rounds_run} settled rounds with nobody writing. slab bytes per \
         round: {slab_bytes_by_round:?}"
    );
    // Quarantine holds them for an hour, so purge with the age INJECTED rather than waiting --
    // a short run can otherwise only ever watch slabs ENTER delayed destroy.
    let purge = engine
        .block_store()
        .purge_delayed_destroy_slabs_older_than(0)
        .expect("purging quarantine should succeed");
    let plan_after =
        engine.storage_lifecycle_plan(crate::engine::reports::StorageLifecycleRequest {
            shard_id: 1,
            ..Default::default()
        });
    eprintln!(
        "  [settle] {records} records: compacted in {rounds_that_compacted} rounds, last at \
{last_compacting_round}, then FLAT for {} rounds -- index log {tail_last_index_log} bytes, slab \
bytes {tail_last_slab_bytes}, vacated {went_stale:?}, purged {:?} releasing {} bytes, reclaim \
candidates now {}",
        rounds_run.saturating_sub(last_compacting_round + 1),
        purge.purged_block_slab_ids,
        purge.purged_physical_bytes,
        plan_after.reclaim_candidates.len(),
    );
    assert!(
        plan_after.reclaim_candidates.is_empty(),
        "a settled idle shard at {records} records still reports {} reclaim candidates once the \
         vacated slab is purged, so the count never returns to zero: {:?}",
        plan_after.reclaim_candidates.len(),
        plan_after.reclaim_candidates,
    );
}

/// A shard that has gone quiet must still be able to reclaim its log.
///
/// After the first maintenance round every slot is CLEAN -- the dump captured all of them -- and
/// a clean slot holds no undumped write, so nothing in the shard needs the log retained. The
/// plan must say so.
///
/// It used to say the opposite, and the OVERWRITE in this fixture is what makes it do so. An
/// overwrite gives the slot a new generation, so the manifest the dump just wrote no longer
/// matches its current generation fingerprint and no manifest covers it. That drops the slot into
/// the no-manifest branch, where its `first_dirty_wal_sequence` of 0 -- set to 0 precisely
/// BECAUSE the dump captured everything -- was read as "cannot name its claim", filed under
/// `missing_bucket_generations`, and blocked the whole plan with
/// `slot_generation_without_durable_dump`.
///
/// That is the shape #1516 removed from the manifest branch -- a slot that needs nothing deciding
/// what the log may drop -- surviving one branch over, where it refuses outright rather than
/// merely pinning the floor.
///
/// DENOMINATOR, and it has to be this one. `covered_bucket_count` counts BOTH branches, so it
/// cannot witness which branch ran: a write-only fixture of the same size reaches
/// `safe_to_reclaim` through the MANIFEST branch and passes every assertion below whatever the
/// no-manifest branch does. Measured -- 2,000 records with no overwrite: covered=2000,
/// uncovered=0, safe=true with this fix reverted. `retained_manifest_ids` is the honest witness:
/// the manifest branch records the manifest it matched, the no-manifest branch records nothing,
/// so an EMPTY set plus a non-zero covered count proves every slot took the branch under test.
#[test]
fn a_quiet_shard_with_every_bucket_clean_can_reclaim_its_log() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..2_000usize {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("quiet-{index:06}"),
                value: vec![b'v'; 64],
            },
        });
    }
    // The overwrite is load-bearing, not decoration. Without it no slot reaches the branch this
    // test exists for.
    for index in 0..2_000usize {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("quiet-{index:06}"),
                value: vec![b'w'; 64],
            },
        });
    }
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    // Exercise reclaim after a dump, independent of the production byte threshold.
    runtime.run_storage_manager_once(1, StorageManagerOptions {
        min_undumped_wal_records: 1,
        max_dump_buckets_per_round: 0,
        ..StorageManagerOptions::default()
    });
    let engine = runtime.engine();

    assert!(engine.storage_lifecycle_plan(StorageLifecycleRequest {
        shard_id: 1,
        ..StorageLifecycleRequest::default()
    }).dirty_buckets.is_empty(), "the fixture must durably dump every dirty bucket");

    let plan = engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());

    // DENOMINATOR, asserted before the property.
    assert!(
        plan.current_wal_sequence > 0,
        "the fixture must leave records in the log, got none: {plan:?}"
    );
    let classified = plan
        .covered_bucket_count
        .saturating_add(plan.uncovered_bucket_count);
    assert!(
        classified > 0,
        "the fixture must leave slots for the plan to classify, got none: {plan:?}"
    );
    assert!(
        plan.retained_manifest_ids.is_empty(),
        "every slot must reach the NO-MANIFEST branch for this test to mean anything, but {} \
         manifest(s) were matched -- the fixture has stopped exercising the branch under test \
         and would pass with the rule reverted: {:?}",
        plan.retained_manifest_ids.len(),
        plan.retained_manifest_ids,
    );

    assert!(
        !plan
            .blocker_reasons
            .iter()
            .any(|reason| reason == "slot_generation_without_durable_dump"),
        "every slot is clean and holds no undumped write, so none of them may be reported as \
         lacking a durable dump: blockers={:?} uncovered={} covered={}",
        plan.blocker_reasons,
        plan.uncovered_bucket_count,
        plan.covered_bucket_count,
    );
    assert_eq!(
        plan.uncovered_bucket_count, 0,
        "a clean slot needs nothing retained on its behalf, so it is not uncovered: {plan:?}"
    );
    assert!(
        plan.safe_to_reclaim,
        "a quiet shard whose every slot is dumped must be reclaimable: {plan:?}"
    );
}

/// Page collection must retire dumped log records on an idle shard. A memoized no-work
/// decision may skip later rounds, but the dump stage must not be needed for truncation.
///
/// The stage list is how an operator reads whether maintenance is alive, so the two cases it must
/// never confuse are "the log is at its floor" and "the stage stopped running". They look
/// identical from outside: flat `persistent_bytes` either way.
///
/// The trigger used to be dump pressure alone -- dirty slots, or undumped records -- which a
/// shard with no writer never has. So the stage ran in round 0 and never again, with the whole
/// log still on disk: measured on 8,000 records over twelve rounds, 0 of 10,666 records freed and
/// `persistent_bytes` flat at 1,344,852 for ever. With both halves fixed the same fixture falls
/// to 33,413 on the first idle round.
///
/// VACUITY. A round whose plan is not reclaimable says nothing about the gate, so the count of
/// reclaimable rounds is asserted before the gate is. Reverting the plan rule alone takes that
/// count to zero and kills this test there; reverting the gate alone kills it below.
#[test]
fn the_log_reclaim_stage_keeps_running_while_the_log_is_still_reclaimable() {
    const IDLE_ROUNDS: usize = 6;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..2_000usize {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("cadence-{index:06}"),
                value: vec![b'v'; 64],
            },
        });
    }
    // Same reason as the test above: without an overwrite the slots keep a matching manifest and
    // the quiet shard reclaims through the other branch entirely.
    for index in 0..666usize {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("cadence-{index:06}"),
                value: vec![b'w'; 64],
            },
        });
    }
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    // Round 0 dumps. After it the writer is gone and every later round is an idle one.
    //
    // ROUND 0 DUMPS EVERY BUCKET, so the cap is lifted to cover them all. Every dump is capped per
    // round, and at the shipped cap these writes leave more dirty buckets than the idle rounds
    // below can drain: the buckets not yet dumped hold the log's reclaim frontier at their claims,
    // so a round can be reclaimable and still free nothing. That is the capped dump drain, which
    // `the_footprint_columns_stay_bounded_on_an_idle_shard` measures; this test is about the
    // collection stage on a shard that has finished it. The planted switch
    // `TS_PLANT_CADENCE_SHIPPED_DUMP_CAP` keeps the shipped cap and must turn this red.
    let max_dump_buckets_per_round = if std::env::var_os("TS_PLANT_CADENCE_SHIPPED_DUMP_CAP").is_some() {
        StorageManagerOptions::default().max_dump_buckets_per_round
    } else {
        4_096
    };
    let options = StorageManagerOptions {
        min_undumped_wal_records: 1,
        max_dump_buckets_per_round,
        ..StorageManagerOptions::default()
    };
    let first = runtime.run_storage_manager_once(1, StorageManagerOptions {
        enable_block_gc: false,
        ..options.clone()
    });
    assert!(
        first
            .executed_stages
            .iter()
            .any(|stage| stage == "reclaim_wal"),
        "the first round must run the stage at all: {:?}",
        first.executed_stages
    );
    let bytes_after_first = runtime.engine().wal_store().stats(1).persistent_bytes;

    let mut reclaimable_rounds = 0usize;
    let mut rounds_missing_the_stage = Vec::new();
    let mut collection_rounds = 0usize;
    for round in 0..IDLE_ROUNDS {
        let engine = runtime.engine();
        let reclaimable = engine
            .storage_wal_reclaim_plan(1, Vec::new(), Vec::new())
            .safe_to_reclaim;
        drop(engine);
        let bytes_before = runtime.engine().wal_store().stats(1).persistent_bytes;
        let report = runtime.run_storage_manager_once(1, options.clone());
        let bytes_after = runtime.engine().wal_store().stats(1).persistent_bytes;
        if report.executed_stages.iter().any(|stage| stage == "reclaim_page") {
            collection_rounds += 1;
        }
        if !reclaimable {
            continue;
        }
        reclaimable_rounds += 1;
        if bytes_after < bytes_before && !report
            .executed_stages
            .iter()
            .any(|stage| stage == "reclaim_page")
        {
            rounds_missing_the_stage.push((round, report.skipped_stages.clone()));
        }
    }
    let bytes_at_end = runtime.engine().wal_store().stats(1).persistent_bytes;

    // DENOMINATOR, asserted before the property. Without it, a plan that never reports the log
    // reclaimable would make every round above vacuous and this test could not fail.
    assert!(
        reclaimable_rounds > 0,
        "no idle round reported a reclaimable log, so this test proves nothing about the gate -- \
         the plan, not the gate, is what broke"
    );
    assert!(
        rounds_missing_the_stage.is_empty(),
        "page collection was absent from {} rounds that physically reclaimed log bytes: {:?}",
        rounds_missing_the_stage.len(),
        rounds_missing_the_stage,
    );
    assert!(collection_rounds > 0, "the idle shard never ran page collection");
    // The stage running is the operator-visible half; the log shrinking is the point of it.
    assert!(
        bytes_at_end < bytes_after_first,
        "the idle rounds ran the stage but freed nothing: {bytes_after_first} bytes after the \
         first round, {bytes_at_end} after {IDLE_ROUNDS} idle ones"
    );
}

// ---------------------------------------------------------------------------------------------
// Eviction relieves the memory it can SEE. The bucket index was in none of the numbers that
// decide whether a shard needs relieving, so the shard that most needed it read as the emptiest.
// ---------------------------------------------------------------------------------------------

/// A shard whose value is INDEX, not cache, is reported as carrying that memory.
///
/// `ShardLoad.memory_bytes` -- the figure the metaserver sums per datanode and sorts placement on
/// -- was `cache.memory_bytes` alone. Drop the cache on a shard holding 400 records and that
/// figure reads ZERO while the index it cannot see is still fully resident. The balancer ranked
/// such a shard as the emptiest node in the fleet and kept sending it work, and the maintenance
/// round never saw a reason to ask it to evict.
///
/// The cache is dropped FIRST and asserted at zero before any claim is made, so the number that
/// moves below cannot be a cache number -- that is the whole point of the measurement.
#[test]
fn a_shard_whose_memory_is_index_not_cache_is_no_longer_reported_as_unloaded() {
    const KEYS: usize = 400;
    let dir = tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("indexload-{index:06}"),
                value: vec![b'v'; 96],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    // Drop the cache FIRST. Whatever is non-zero afterwards is the index.
    let _ = engine.cache().invalidate_shard(1);

    let stats = engine.get_stats(1).stats.expect("stats for a loaded shard");

    // DENOMINATORS, before any claim. Both halves of this test pass trivially on an empty shard:
    // nothing cached and nothing indexed reads exactly like the fix working.
    assert_eq!(
        stats.string_records, KEYS,
        "the fixture wrote {} of {KEYS} records, so the measurement below has no subject",
        stats.string_records
    );
    assert!(
        stats.storage.bucket_index_resident_entries > 0,
        "no resident buckets: {} -- there is no index here to be blind to",
        stats.storage.bucket_index_resident_entries
    );
    assert!(
        stats.storage.bucket_index_resident_bytes > 0,
        "no resident index bytes over {} buckets and {KEYS} records",
        stats.storage.bucket_index_resident_entries
    );

    // THE DEFECT, still visible: the cache-only figure reads zero on a shard holding 400 records.
    assert_eq!(
        stats.cache.memory_bytes, 0,
        "the cache did not drop, so the load figure below could be cache bytes rather than index \
         bytes and this test would prove nothing"
    );

    // THE FIX: the reported load is non-zero, and on this fixture it is exactly the index.
    assert!(
        stats.load_memory_bytes() > 0,
        "the shard still reports as holding no memory: cache={} index={}",
        stats.cache.memory_bytes,
        stats.storage.bucket_index_resident_bytes
    );
    assert_eq!(
        stats.load_memory_bytes(),
        stats.storage.bucket_index_resident_bytes,
        "with the cache at zero the reported load must be the index and nothing else"
    );
    // And it is the same quantity the eviction gate reads, not a second opinion about it.
    assert_eq!(
        stats.storage.bucket_index_resident_bytes,
        engine.bucket_index_resident_bytes(1),
        "the published number and the gate's number disagree, which is how two numbers with one \
         name drift apart"
    );

    // THE FLOOR AND THE PRESSURE READING ARE NOT THE SAME QUANTITY, and must not be.
    //
    // The floor counts NODES, which a release keeps; the pressure reading counts nodes AND the
    // per-block entries, which a release frees. Gate on the floor and eviction appears to free
    // nothing, so the gate re-fires for ever; publish only the pressure reading and an operator
    // loses the figure that does not move under maintenance. If these two are ever equal on a
    // shard with blocks, one of them has stopped being what it claims.
    assert!(
        stats.storage.bucket_index_resident_bytes
            > stats.storage.bucket_index_resident_bytes_floor,
        "the node-only floor ({}) and the moving pressure reading ({}) came out equal over {} \
         resident buckets, so they are no longer two different measurements",
        stats.storage.bucket_index_resident_bytes_floor,
        stats.storage.bucket_index_resident_bytes,
        stats.storage.bucket_index_resident_entries
    );

    // The maintenance round's own snapshot tells the same story.
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let options = StorageManagerOptions::default();
    let (pressure, _) = runtime.storage_manager_pressure_snapshot(1, &options);
    assert_eq!(
        pressure.cache_memory_bytes, 0,
        "the snapshot cache term is not zero, so the assertions below are not about the index"
    );
    assert_eq!(
        pressure.bucket_index_resident_bytes, stats.storage.bucket_index_resident_bytes,
        "the snapshot and the stats path report different index memory for one shard"
    );
    assert!(
        pressure.eviction_memory_pressure_bytes >= pressure.bucket_index_resident_bytes,
        "the eviction pressure figure ({}) does not even contain the index term ({})",
        pressure.eviction_memory_pressure_bytes,
        pressure.bucket_index_resident_bytes
    );
    assert!(
        pressure.total_pressure_score >= pressure.bucket_index_resident_bytes,
        "total pressure ({}) omits the index ({}), which is the term this change exists to add",
        pressure.total_pressure_score,
        pressure.bucket_index_resident_bytes
    );

    // `cache_memory_bytes` stays CACHE-ONLY on purpose: it is the cache's own figure, and the
    // index term belongs to the eviction gate.
    assert_ne!(
        pressure.cache_memory_bytes, pressure.eviction_memory_pressure_bytes,
        "the cache figure and the eviction gate have become one number"
    );
}

/// The `evict` decision reports the number it gates on, not a copy of its own threshold.
///
/// The signal was built as `signal("cache_memory_bytes", eviction_memory_pressure_threshold, 1)`
/// -- the THRESHOLD passed as the observed value, against a threshold of 1. So it read
/// `over_threshold` on every round for every shard, said nothing about the shard, and said it
/// under a name that was not what it held either. A readout that cannot distinguish a shard under
/// pressure from an empty one is the readiness-report-that-cannot-fail shape.
#[test]
fn the_evict_decision_reports_the_pressure_it_gates_on_not_its_own_threshold() {
    const KEYS: usize = 256;
    const THRESHOLD: u64 = 7_919; // A prime, so a signal echoing it is unmistakable.
    let dir = tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("decision-{index:06}"),
                value: vec![b'v'; 96],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let options = StorageManagerOptions {
        enable_evict: true,
        eviction_memory_pressure_threshold: THRESHOLD,
        // The shipped bound pinned away: the signal this reads is published against the WIDE
        // gate's threshold, and with the bound in force the published bar would be the bound.
        index_resident_limit_bytes: 0,
        ..StorageManagerOptions::default()
    };
    let (pressure, _) = runtime.storage_manager_pressure_snapshot(1, &options);
    // DENOMINATOR: the observed value has to be capable of differing from the threshold, or the
    // assertion below cannot fail whatever the code does.
    assert!(
        pressure.eviction_memory_pressure_bytes != THRESHOLD,
        "the fixture pressure happens to equal the threshold ({THRESHOLD}), so this test cannot \
         tell a reported observation from a reported threshold"
    );

    let report = runtime.run_storage_manager_once(1, options);
    let decision = report
        .pressure_decisions
        .iter()
        .find(|decision| decision.stage == "evict")
        .unwrap_or_else(|| {
            panic!(
                "no evict decision in {:?}",
                report
                    .pressure_decisions
                    .iter()
                    .map(|decision| decision.stage.clone())
                    .collect::<Vec<_>>()
            )
        });
    let signal = decision
        .signals
        .iter()
        .find(|signal| signal.name == "eviction_memory_pressure_bytes")
        .unwrap_or_else(|| {
            panic!(
                "no eviction_memory_pressure_bytes signal in {:?}",
                decision
                    .signals
                    .iter()
                    .map(|signal| signal.name.clone())
                    .collect::<Vec<_>>()
            )
        });
    assert_eq!(
        signal.threshold, THRESHOLD,
        "the evict signal is compared against something other than the eviction threshold"
    );
    assert_ne!(
        signal.observed, THRESHOLD,
        "the evict signal is still reporting its own threshold as the observation"
    );
    assert!(
        signal.observed > 0,
        "the evict signal observed nothing on a shard holding {KEYS} records"
    );
    let index_signal = decision
        .signals
        .iter()
        .find(|signal| signal.name == "bucket_index_resident_bytes")
        .expect("the index term must be reported on the one stage that can release it");
    assert!(
        index_signal.observed > 0,
        "the index term reads zero on a shard holding {KEYS} records"
    );
    assert!(
        signal.observed >= index_signal.observed,
        "the eviction pressure ({}) does not contain the index term ({})",
        signal.observed,
        index_signal.observed
    );
}

#[test]
fn enabling_eviction_without_a_limit_does_not_open_its_gate() {
    let defaults = StorageManagerOptions::default();
    assert!(defaults.enable_evict);
    assert_eq!(defaults.eviction_memory_pressure_threshold, 0);
    assert_eq!(defaults.index_resident_limit_bytes, 1_073_741_824);
    let dir = tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(16 << 20,
        dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"));
    engine.load_shard(1);
    for index in 0..64 {
        assert!(engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("zeropressure-{index:06}"), value: vec![b'v'; 32],
            },
        }).status.ok);
    }
    let runtime = DataNodeRuntime::new_without_workers_with_options(engine,
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 });
    let resident = runtime.engine().bucket_index_resident_bytes(1);
    assert!(resident > 1);
    for enabled in [false, true] {
        let round = runtime.run_storage_manager_once(1, StorageManagerOptions {
            enable_evict: enabled, index_resident_limit_bytes: 0, ..Default::default()
        });
        assert!(round.status.ok, "{:?}", round.status);
        if enabled {
            let report = round.eviction.as_ref().unwrap();
            assert_eq!(report.skipped_reason, "no_memory_limit");
            assert!(!report.pressure_gate_open);
            assert!(report.selected_victims.is_empty());
        } else {
            assert!(round.eviction.is_none());
        }
        assert_eq!(runtime.engine().bucket_index_resident_bytes(1), resident);
    }
    let pressured = runtime.run_storage_manager_once(1, StorageManagerOptions {
        index_resident_limit_bytes: 1, ..Default::default()
    });
    assert!(pressured.status.ok, "{:?}", pressured.status);
    let report = pressured.eviction.as_ref().unwrap();
    assert!(report.pressure_gate_open, "{report:?}");
    assert!(report.bucket_index_buckets_released > 0, "{report:?}");
    assert_eq!(report.dropped_object_count, 0);
}

/// What turning it on WOULD buy, and the bar it would have to clear: the periodic loop relieves
/// INDEX memory and still serves every key.
///
/// This is the half of the default decision that is not an objection. The mechanism works: given
/// a threshold below the shard's real pressure and dump-before-evict on, one round of the loop
/// releases buckets, the resident index falls, the node-only floor does NOT, and all 400 keys
/// still read back byte-for-byte through the released buckets.
///
/// The reads are COLD -- the cache is invalidated after the round -- because the first version of
/// the release served every warm read and returned `None` for every cold one. And each value is a
/// function of its key, so a read that resolved through the WRONG block fails here rather than
/// passing on a lucky length.
#[test]
fn the_periodic_loop_relieves_index_memory_and_still_serves_every_key() {
    const KEYS: usize = 400;
    const VALUE_LEN: usize = 96;

    fn keyed_value(index: usize) -> Vec<u8> {
        let mut value = format!("{index:06}:").into_bytes();
        value.resize(VALUE_LEN, b'v');
        value[VALUE_LEN - 1] = (index % 251) as u8;
        value
    }

    let dir = tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("loopevict-{index:06}"),
                value: keyed_value(index),
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let engine = runtime.engine();

    // Drop the cache FIRST, so the index bytes below are not cache bytes wearing a new label.
    let _ = engine.cache().invalidate_shard(1);
    let index_before = engine.bucket_index_resident_bytes(1);
    let floor_before = engine
        .get_stats(1)
        .stats
        .expect("stats for a loaded shard")
        .storage
        .bucket_index_resident_bytes_floor;
    // DENOMINATORS.
    assert!(
        index_before > 0,
        "the fixture left no resident index to relieve"
    );
    assert!(floor_before > 0, "the fixture left no resident nodes");
    assert!(
        engine.released_bucket_index_buckets(1).is_empty(),
        "the fixture started with buckets already released, so a release below proves nothing"
    );

    // A threshold BELOW the shard's real pressure, and dump-before-evict on -- the two settings
    // the shipped defaults do not have. The dump IS now a shipped default; the threshold of 1 is
    // not, and the shipped BOUND is pinned away because at 64 MiB this 400-key shard declines
    // under it and releases nothing, which is the opposite of what this test measures.
    let options = StorageManagerOptions {
        enable_evict: true,
        eviction_dump_before_evict: true,
        eviction_memory_pressure_threshold: 1,
        index_resident_limit_bytes: 0,
        ..StorageManagerOptions::default()
    };
    let report = runtime.run_storage_manager_once(1, options);
    assert!(
        report.executed_stages.iter().any(|stage| stage == "evict"),
        "the evict stage did not run: executed={:?} skipped={:?}",
        report.executed_stages,
        report.skipped_stages
    );

    let released = engine.released_bucket_index_buckets(1);
    assert!(
        !released.is_empty(),
        "one round of the loop released no buckets, so no index memory could have been relieved"
    );
    let index_after = engine.bucket_index_resident_bytes(1);
    assert!(
        index_after < index_before,
        "the round freed no INDEX memory: {index_before} -> {index_after} over {} released buckets",
        released.len()
    );

    // THE FLOOR DID NOT MOVE, which is exactly why the pressure reading has to be a different
    // number. Gate on the floor and this round would read as having freed nothing.
    let floor_after = engine
        .get_stats(1)
        .stats
        .expect("stats for a loaded shard")
        .storage
        .bucket_index_resident_bytes_floor;
    assert_eq!(
        floor_after, floor_before,
        "the node-only floor moved on a release, so it is no longer the stable measurement"
    );

    // COLD reads. The warm path served correctly even when the cold one did not.
    let _ = engine.cache().invalidate_shard(1);
    let mut read = 0usize;
    let mut matched = 0usize;
    for index in 0..KEYS {
        read += 1;
        let value = match runtime
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: format!("loopevict-{index:06}"),
                },
            })
            .response
        {
            CommandResponse::Bytes { value } => value,
            other => panic!("a string read answered {other:?}"),
        };
        assert_eq!(
            value,
            Some(keyed_value(index)),
            "key {index} did not read back through a released bucket"
        );
        matched += 1;
    }
    assert_eq!(read, KEYS, "the read-back loop did not run {KEYS} times");
    assert_eq!(matched, KEYS, "only {matched} of {read} keys matched");
    eprintln!(
        "  [evict-loop] released {} buckets; index {index_before} -> {index_after} bytes \
(floor unchanged at {floor_before}); {matched}/{read} keys read back cold",
        released.len()
    );
}



// ---------------------------------------------------------------------------
// A dump manifest must hold back every slab the index it installs will need.
// ---------------------------------------------------------------------------

/// Buckets the slabpin fixture spreads over. Small on purpose, for the same reason #1642's
/// fixture is: picking keys that land in one chosen bucket of the whole u32 routing space costs
/// millions of candidate hashes, and the question here is untouched by how finely the shard is
/// cut.
const SLABPIN_BUCKETS: u32 = 8;

fn slabpin_load(engine: &TemporalEngine, shard_id: ShardId) {
    engine.load_shard_with(LoadShardRequest {
        shard_id,
        load_version: 0,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 0,
        end_routing_bucket: SLABPIN_BUCKETS - 1,
        readonly: false,
        table_name: String::new(),
    });
}

/// Big enough that the block lives in a block slab rather than inside its log record. A value small
/// enough to ride in the log is served from the log whatever the slabs hold, which would make
/// every count below say nothing about slabs.
fn slabpin_value(key: &str) -> Vec<u8> {
    let mut value = format!("value-{key}-").into_bytes();
    value.resize(4096, b'v');
    value
}

fn slabpin_write(engine: &TemporalEngine, shard_id: ShardId, key: &str) {
    let response = engine.execute(ExecuteRequest {
        shard_id,
        command: Command::StringSet {
            key: key.to_string(),
            value: slabpin_value(key),
        },
    });
    assert!(response.status.ok, "write {key} failed: {response:?}");
}

fn slabpin_reads_back(engine: &TemporalEngine, shard_id: ShardId, key: &str) -> bool {
    let response = engine.execute(ExecuteRequest {
        shard_id,
        command: Command::StringGet {
            key: key.to_string(),
        },
    });
    response.response
        == (CommandResponse::Bytes {
            value: Some(slabpin_value(key)),
        })
}

/// Install `manifest` into a target holding the shared block slabs and nothing else, and count the
/// two halves separately. NOTHING IS READ BEFORE THE INSTALL: a read answers out of the per-key
/// response cache, so a probe taken while the shard is still empty caches a MISS for that key and
/// every read after the install returns it -- which reads exactly like a loss, on both halves at
/// once. That cost two wrong readings of this fixture.
fn slabpin_restore_counts(
    label: &str,
    dir: &std::path::Path,
    blocks_dir: &std::path::Path,
    manifest: &BucketDumpManifest,
    shard_id: ShardId,
    named_keys: &[String],
    outside_keys: &[String],
) -> (bool, usize, usize) {
    let restored = TemporalEngine::with_local_dirs(
        1024 * 1024,
        dir.join(format!("{label}-cache")),
        blocks_dir,
        dir.join(format!("{label}-indexes")),
    );
    assert!(
        restored.list_bucket_dump_manifests(shard_id).is_empty(),
        "the {label} restore target was handed a manifest it was supposed to recover without"
    );
    slabpin_load(&restored, shard_id);
    let installed = restored.install_bucket_dump_manifest(manifest).is_ok();
    let named = named_keys
        .iter()
        .filter(|key| slabpin_reads_back(&restored, shard_id, key))
        .count();
    let outside = outside_keys
        .iter()
        .filter(|key| slabpin_reads_back(&restored, shard_id, key))
        .count();
    (installed, named, outside)
}

// =================================================================================================
// LONG RUN: does any subsystem's footprint grow WITHOUT BOUND on a shard nobody writes to?
// =================================================================================================

/// Mirrors `engine::compaction::COMPACTION_ROUND_BLOCK_REFS`, which is `pub(super)` and so cannot
/// be named from here.
///
/// It is used for ONE thing: computing how many rounds the relocation still owes before a tail
/// can be read as a trend. A 32-round run of 40 rounds of work looks exactly like a stall, and
/// the denominator assertion below turns that mistake into a failure with the arithmetic in the
/// message instead of a wrong verdict in a report.
const LONG_RUN_COMPACTION_ROUND_BLOCK_REFS: usize = 2_048;

/// `StorageManagerRuntimeOptions::default().interval_ms`, the cadence a server actually runs the
/// storage manager at. Every per-day figure printed below is a per-round figure times this, and
/// the cadence is printed beside the figure so the extrapolation can be checked rather than
/// believed.
const LONG_RUN_SCHEDULER_INTERVAL_MS: u64 = 1_000;
const LONG_RUN_ROUNDS_PER_DAY: u64 = 24 * 60 * 60 * 1_000 / LONG_RUN_SCHEDULER_INTERVAL_MS;

/// What a single footprint column did across the tail of a run.
#[derive(Debug, Clone, PartialEq)]
enum FootprintVerdict {
    /// Never moved again after `flat_from`. The ceiling is the value it settled on.
    ///
    /// A column that climbs for the first N rounds and then stops is BOUNDED, not growing, and
    /// `flat_from` is the N.
    Bounded { flat_from: usize, ceiling: u64 },
    /// Fell at least once in the tail: the bytes are reclaimed, not accumulated. `period_rounds`
    /// is tail length over the number of falls, so it is the mean rounds between reclaims.
    Sawtooth {
        teeth: usize,
        period_rounds: f64,
        floor: u64,
        ceiling: u64,
    },
    /// Never fell in the tail and ended higher than it began. This is the #1565 / #1627 shape.
    Growing { per_round: f64, per_day: f64 },
}

impl FootprintVerdict {
    fn is_growing(&self) -> bool {
        matches!(self, FootprintVerdict::Growing { .. })
    }

    fn describe(&self) -> String {
        match self {
            FootprintVerdict::Bounded { flat_from, ceiling } => {
                format!("BOUNDED   flat from tail round {flat_from}, ceiling {ceiling}")
            }
            FootprintVerdict::Sawtooth {
                teeth,
                period_rounds,
                floor,
                ceiling,
            } => format!(
                "SAWTOOTH  {teeth} falls, period {period_rounds:.1} rounds, floor {floor}, \
                 ceiling {ceiling}"
            ),
            FootprintVerdict::Growing { per_round, per_day } => format!(
                "GROWING   {per_round:.1} per round -> {per_day:.0} per day at \
                 {LONG_RUN_SCHEDULER_INTERVAL_MS} ms/round"
            ),
        }
    }
}

/// Classify one column from the rounds AFTER the drain.
///
/// `tail` is already the post-drain slice, so nothing here can mistake a bounded relocation still
/// in progress for a trend -- that is the caller's denominator to establish, and it does.
fn classify_footprint_column(tail: &[u64]) -> FootprintVerdict {
    let ceiling = tail.iter().copied().max().unwrap_or(0);
    let floor = tail.iter().copied().min().unwrap_or(0);
    let mut last_change: Option<usize> = None;
    let mut falls = 0usize;
    for index in 1..tail.len() {
        if tail[index] != tail[index - 1] {
            last_change = Some(index);
        }
        if tail[index] < tail[index - 1] {
            falls += 1;
        }
    }
    let Some(last_change) = last_change else {
        return FootprintVerdict::Bounded {
            flat_from: 0,
            ceiling,
        };
    };
    if falls > 0 {
        return FootprintVerdict::Sawtooth {
            teeth: falls,
            period_rounds: tail.len() as f64 / falls as f64,
            floor,
            ceiling,
        };
    }
    // Rose and then stopped. "Stopped" has to be worth something, so it must hold still for a
    // quarter of the tail (at least four rounds) before this calls it flat rather than slow.
    let settled_margin = (tail.len() / 4).max(4);
    if tail.len().saturating_sub(1).saturating_sub(last_change) >= settled_margin {
        return FootprintVerdict::Bounded {
            flat_from: last_change,
            ceiling,
        };
    }
    let span = tail.len().saturating_sub(1).max(1) as f64;
    let per_round = (tail[tail.len() - 1] as f64 - tail[0] as f64) / span;
    FootprintVerdict::Growing {
        per_round,
        per_day: per_round * LONG_RUN_ROUNDS_PER_DAY as f64,
    }
}

struct LongFootprintRun {
    records: usize,
    rounds_run: usize,
    /// First round of the tail: the point past which the relocation cannot still owe work.
    tail_start: usize,
    /// The most dump manifests the run may hold at once: the newest, plus one per capped dump
    /// round needed to cover every bucket once (each such manifest is the only cover of the
    /// buckets it dumped, so retention keeps it until a newer dump covers them).
    manifest_bound: u64,
    columns: Vec<(&'static str, Vec<u64>)>,
    rounds_that_compacted: usize,
    last_compacting_round: Option<usize>,
    budget_drain_rounds: usize,
    buckets_at_end: u64,
    slabs_that_went_stale: usize,
    cumulative_removed: u64,
    cumulative_purged_by_schedule: u64,
    quarantined_at_end: usize,
    /// (slabs backdated, purged by the scheduled round, purged by a direct default-age call)
    injected_age_purge: Option<(usize, usize, usize)>,
}

impl LongFootprintRun {
    fn column(&self, name: &str) -> &[u64] {
        &self
            .columns
            .iter()
            .find(|(column, _)| *column == name)
            .unwrap_or_else(|| panic!("no column named {name}"))
            .1
    }

    fn tail(&self, name: &str) -> &[u64] {
        &self.column(name)[self.tail_start..]
    }

    fn verdict(&self, name: &str) -> FootprintVerdict {
        classify_footprint_column(self.tail(name))
    }
}

/// Write a corpus, stop writing, then run maintenance for a long time and record every
/// subsystem's footprint on every round.
///
/// `tail_rounds` is how many rounds run AFTER the relocation budget can possibly still owe work.
/// The drain itself is not part of the tail: peak footprint during a drain is the live set twice
/// over, once on each slab, and reading that as a trend is the error #1627 documented.
fn drive_long_footprint_run(records: usize, tail_rounds: usize, inject_age: bool) -> LongFootprintRun {
    // How many rounds does the relocation OWE? One round relocates at most
    // COMPACTION_ROUND_BLOCK_REFS block refs, and the corpus is about one block ref per record, so
    // the drain needs at least records / budget rounds. Doubled and padded, because a round that
    // also has to dump, reclaim and prune does not spend its whole ref budget on relocation.
    let budget_drain_rounds = records.div_ceil(LONG_RUN_COMPACTION_ROUND_BLOCK_REFS);
    let drain_cap = budget_drain_rounds * 2 + 8;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for index in 0..records {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("longrun-{index:07}"),
                value: vec![b'v'; 128],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    // SEAL THE CORPUS. Compaction is gated on the space utility of SEALED slabs, and a slab seals
    // only at the slab target (a gibibyte), so without this roll the whole corpus sits on the
    // writer's open slab, the gate reads nothing, and compaction never runs. The roll is the shard's
    // own writer, the one these writes went through.
    engine
        .block_store()
        .roll_slab_for_shard(1)
        .expect("sealing the corpus's slab should succeed");
    // Overwrite a third, so the collectors have genuine garbage. Without it every collector
    // correctly does nothing and a flat column proves only that nothing happened.
    for index in 0..records / 3 {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("longrun-{index:07}"),
                value: vec![b'w'; 192],
            },
        });
    }

    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let engine = runtime.engine();
    let options = StorageManagerOptions {
        // The index stage dumps through the byte gate, so this fixture crosses it.
        min_undumped_wal_bytes: 1,
        // The overwrites hole a third of the sealed corpus, leaving it about two thirds live: above
        // the default half, so the gate would stay closed. This run measures a compactor settling,
        // not where the threshold sits, so the gate is set where this corpus is due.
        compaction_space_utility_threshold_basis_points: 7_000,
        ..StorageManagerOptions::default()
    };
    // THE DUMP DRAIN IS A SECOND DRAIN. Every dump is capped per round, so the buckets the writes
    // left dirty are dumped `cap` at a time, one manifest per round, and the shard only goes idle
    // once the last of them is dumped. The tail therefore starts once BOTH drains are done: the
    // relocation's allowance above, and the round from which nothing is dirty and the manifest
    // count has stopped changing. Bounded, so a drain that never ends still reaches a verdict.
    let dump_cap = options.max_dump_buckets_per_round.max(1);
    let summaries_at_start = engine.bucket_storage_summaries(1);
    let dirty_at_start = summaries_at_start
        .iter()
        .filter(|summary| summary.dirty_object_count > 0)
        .count();
    let dump_drain_rounds = dirty_at_start.div_ceil(dump_cap) + 1;
    let max_rounds = drain_cap + dump_drain_rounds + tail_rounds;
    let manifest_bound = 1 + (summaries_at_start.len() as u64).div_ceil(dump_cap as u64);
    // Planted: the tail starts after the relocation's allowance alone, as it used to. On the
    // corpus below that tail begins mid dump drain, and the idle-shard verdicts must go red.
    let compaction_only_allowance = std::env::var_os("TS_PLANT_LONG_RUN_COMPACTION_ONLY_ALLOWANCE").is_some();

    // FROM HERE ON NOTHING WRITES. `objects` is carried as a column so that is checkable rather
    // than asserted in prose: a run whose object count moves had a writer, and every "did not
    // grow" verdict below would be about a different experiment.
    eprintln!(
        "  [longrun] {records} records written, then NO further writes. relocation budget \
{LONG_RUN_COMPACTION_ROUND_BLOCK_REFS} refs/round -> the drain owes at least \
{budget_drain_rounds} rounds; drain allowance {drain_cap}; {dirty_at_start} dirty buckets dump \
{dump_cap}/round, ~{dump_drain_rounds} rounds; tail {tail_rounds}; cap {max_rounds}"
    );
    eprintln!(
        "  [longrun] {:>5} {:>11} {:>8} {:>9} {:>6} {:>11} {:>10} {:>8} {:>9} {:>6} {:>8} {:>8} \
{:>8} {:>7}",
        "round",
        "wal_bytes",
        "wal_seq",
        "idx_bytes",
        "slabs",
        "slab_bytes",
        "cache_mem",
        "bkt_idx",
        "manifests",
        "dirty",
        "objects",
        "removed",
        "quarant",
        "purged",
    );

    let mut wal_bytes = Vec::new();
    let mut wal_seq = Vec::new();
    let mut idx_bytes = Vec::new();
    let mut slabs = Vec::new();
    let mut slab_bytes_series = Vec::new();
    let mut cache_mem_series = Vec::new();
    let mut bkt_idx_series = Vec::new();
    let mut manifests_series = Vec::new();
    let mut dirty_series = Vec::new();
    let mut objects_series = Vec::new();
    let mut removed_series = Vec::new();
    let mut quarantine_series = Vec::new();
    let mut purged_series = Vec::new();

    let mut rounds_that_compacted = 0usize;
    let mut last_compacting_round: Option<usize> = None;
    let mut went_stale = std::collections::BTreeSet::<u64>::new();
    let mut cumulative_removed = 0u64;
    let mut cumulative_purged = 0u64;
    let mut settled_at: Option<usize> = None;
    let mut rounds_run = 0usize;
    let mut tail_start = drain_cap;
    for round in 0..max_rounds {
        let quarantined_before = engine.block_store().delayed_destroy_slab_ids().unwrap();
        let report = runtime.run_storage_manager_once(1, options.clone());
        if report
            .executed_stages
            .iter()
            .any(|stage| stage == "reclaim_page_relocate")
        {
            rounds_that_compacted += 1;
            last_compacting_round = Some(round);
        }
        went_stale.extend(report.lifecycle_plan.stale_block_slab_ids.iter().copied());

        let wal = engine.write_ahead_log_store().stats(1);
        let index_log_bytes = engine.index_log_store().log_len_bytes(1);
        let slab_ids = engine.block_store().slab_ids().unwrap_or_default();
        let slab_bytes: u64 = engine
            .block_store()
            .slab_block_counts()
            .unwrap_or_default()
            .iter()
            .map(|(_id, physical_bytes, _count)| *physical_bytes)
            .sum();
        let cache_mem = engine.cache().stats().memory_bytes;
        let summaries = engine.bucket_storage_summaries(1);
        let bkt_idx = summaries.len() as u64;
        let objects: u64 = summaries.iter().map(|summary| summary.object_count).sum();
        let dirty = summaries
            .iter()
            .filter(|summary| summary.dirty_object_count > 0)
            .count() as u64;
        let manifests = engine.list_bucket_dump_manifests(1).len() as u64;
        let quarantined_ids = engine
            .block_store()
            .delayed_destroy_slab_ids()
            .unwrap();
        let quarantined = quarantined_ids.len() as u64;
        cumulative_removed += report
            .gc_report
            .as_ref()
            .map(|gc| gc.block_slabs_removed as u64)
            .unwrap_or(0);
        cumulative_purged += quarantined_before.iter()
            .filter(|id| !slab_ids.contains(id) && !quarantined_ids.contains(id))
            .count() as u64;

        eprintln!(
            "  [longrun] {round:>5} {:>11} {:>8} {index_log_bytes:>9} {:>6} {slab_bytes:>11} \
{cache_mem:>10} {bkt_idx:>8} {manifests:>9} {dirty:>6} {objects:>8} {cumulative_removed:>8} \
{quarantined:>8} {cumulative_purged:>7}",
            wal.persistent_bytes,
            wal.last_sequence,
            slab_ids.len(),
        );

        wal_bytes.push(wal.persistent_bytes);
        wal_seq.push(wal.last_sequence);
        idx_bytes.push(index_log_bytes);
        slabs.push(slab_ids.len() as u64);
        slab_bytes_series.push(slab_bytes);
        cache_mem_series.push(cache_mem);
        bkt_idx_series.push(bkt_idx);
        manifests_series.push(manifests);
        dirty_series.push(dirty);
        objects_series.push(objects);
        removed_series.push(cumulative_removed);
        quarantine_series.push(quarantined);
        purged_series.push(cumulative_purged);
        rounds_run = round + 1;
        // Settled: nothing dirty, and this round published no manifest the last one did not
        // have. A round that unsettles it restarts the count.
        let manifests_steady = manifests_series.len() >= 2
            && manifests_series[manifests_series.len() - 2] == manifests;
        if dirty == 0 && manifests_steady {
            settled_at.get_or_insert(round);
        } else {
            settled_at = None;
        }
        tail_start = if compaction_only_allowance {
            drain_cap
        } else {
            match settled_at {
                Some(settled) => drain_cap.max(settled),
                None => usize::MAX,
            }
        };
        if tail_start != usize::MAX && rounds_run >= tail_start + tail_rounds {
            break;
        }
    }
    // Never settled within the bound: judge the last `tail_rounds`, so the verdicts say so.
    if tail_start == usize::MAX || rounds_run < tail_start + tail_rounds {
        tail_start = rounds_run.saturating_sub(tail_rounds);
    }

    // Cross the shipped one-day grace without changing its policy. Count actual file removal:
    // a purge-only round does not build the optional full lifecycle report.
    let injected_age_purge = inject_age.then(|| {
        let before = engine.block_store().delayed_destroy_slab_ids().unwrap()
            .into_iter().collect::<std::collections::BTreeSet<_>>();
        let live = engine.live_block_slab_ids(1);
        assert!(before.iter().all(|id| !live.contains(id)),
            "the purge fixture must not require a live slab to be destroyed");
        assert!(engine.list_bucket_dump_manifests(1).iter()
            .all(|manifest| manifest.block_slab_ids.iter().all(|id| !before.contains(id))),
            "the purge fixture must not require a retained manifest's slab to be destroyed");
        let backdated = engine
            .block_store()
            .backdate_delayed_destroy_stamps_for_test(25 * 60 * 60 * 1_000)
            .expect("backdating the quarantine stamps");
        assert_eq!(backdated, before.len());
        let aged_round = runtime.run_storage_manager_once(1, options.clone());
        assert!(aged_round.status.ok);
        let active_after = engine.block_store().slab_ids().unwrap();
        let quarantined_after = engine.block_store().delayed_destroy_slab_ids().unwrap();
        let by_round = before.iter()
            .filter(|id| !active_after.contains(id) && !quarantined_after.contains(id))
            .count();
        let directly = engine
            .block_store()
            .purge_delayed_destroy_slabs_with_report()
            .map(|report| report.purged_block_slab_ids.len())
            .unwrap_or(0);
        engine.cache().invalidate_shard(1).unwrap();
        for index in 0..records {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: format!("longrun-{index:07}") },
            });
            assert!(response.status.ok, "post-purge read {index}: {:?}", response.status);
            let expected = if index < records / 3 { vec![b'w'; 192] } else { vec![b'v'; 128] };
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(expected) },
                "post-purge value {index}");
        }
        (backdated, by_round, directly)
    });

    let quarantined_at_end = engine
        .block_store()
        .delayed_destroy_slab_ids()
        .unwrap_or_default()
        .len();
    let buckets_at_end = engine.bucket_storage_summaries(1).len() as u64;

    LongFootprintRun {
        records,
        rounds_run,
        tail_start,
        manifest_bound,
        columns: vec![
            ("wal_bytes", wal_bytes),
            ("wal_seq", wal_seq),
            ("idx_bytes", idx_bytes),
            ("slabs", slabs),
            ("slab_bytes", slab_bytes_series),
            ("cache_mem", cache_mem_series),
            ("bkt_idx", bkt_idx_series),
            ("manifests", manifests_series),
            ("dirty", dirty_series),
            ("objects", objects_series),
            ("removed", removed_series),
            ("quarantine", quarantine_series),
            ("purged", purged_series),
        ],
        rounds_that_compacted,
        last_compacting_round,
        budget_drain_rounds,
        buckets_at_end,
        slabs_that_went_stale: went_stale.len(),
        cumulative_removed,
        cumulative_purged_by_schedule: cumulative_purged,
        quarantined_at_end,
        injected_age_purge,
    }
}

/// Every denominator this run's verdicts depend on, asserted BEFORE any verdict is read.
///
/// A zero from "did not run" and a zero from "ran and did nothing" are different results, and the
/// only way to keep them apart is to assert the run happened first.
fn assert_long_run_denominators(run: &LongFootprintRun) {
    let records = run.records;
    assert!(
        run.rounds_run > run.tail_start,
        "at {records} records the run was {} rounds and the drain allowance alone is {}: there is \
         no tail to read",
        run.rounds_run,
        run.tail_start,
    );
    assert!(
        run.buckets_at_end > 0,
        "the shard holds no buckets at {records} records, so every column is trivially flat and \
         every verdict below is vacuous",
    );
    assert!(
        run.rounds_that_compacted > 0,
        "compaction never ran at {records} records over {} rounds, so this measures an idle \
         collector rather than a settled compactor",
        run.rounds_run,
    );
    assert!(
        run.slabs_that_went_stale > 0,
        "no slab went stale at {records} records over {} rounds, so the collector had nothing to \
         reclaim and the reclaim columns are vacuous",
        run.rounds_run,
    );
    // THE ARITHMETIC THAT KEEPS A DRAIN FROM READING AS A STALL. The relocation owes
    // ceil(records / COMPACTION_ROUND_BLOCK_REFS) rounds at minimum; the tail starts past twice
    // that plus sixteen. If compaction is still firing there, the tail is drain and not trend.
    let last_compacting_round = run
        .last_compacting_round
        .expect("a compacting round, since one was counted");
    assert!(
        last_compacting_round < run.tail_start,
        "compaction was still firing at round {last_compacting_round} at {records} records, and \
         the tail starts at {}. The relocation owes at least {} rounds from the \
         {LONG_RUN_COMPACTION_ROUND_BLOCK_REFS}-ref budget; raise the allowance rather than \
         reading this tail, because a run shorter than the work is indistinguishable from a stall",
        run.tail_start,
        run.budget_drain_rounds,
    );
    // THE WRITER ACTUALLY STOPPED. Not prose: the object count is a column, and a run where it
    // moved had a writer.
    let objects = run.column("objects");
    let first = objects[0];
    let last = objects[objects.len() - 1];
    assert!(first > 0, "the shard holds no objects at {records} records");
    assert_eq!(
        first, last,
        "the live object count moved from {first} to {last} at {records} records: something WROTE \
         during the rounds, and growth under a writer says nothing",
    );
}

/// Print every column's verdict with the arithmetic behind it.
fn report_long_run_verdicts(run: &LongFootprintRun) {
    eprintln!(
        "  [longrun] ---- {} records, tail = rounds {}..{} ({} rounds), \
{LONG_RUN_ROUNDS_PER_DAY} rounds/day at {LONG_RUN_SCHEDULER_INTERVAL_MS} ms ----",
        run.records,
        run.tail_start,
        run.rounds_run,
        run.rounds_run - run.tail_start,
    );
    for (name, _) in &run.columns {
        let tail = run.tail(name);
        let verdict = classify_footprint_column(tail);
        eprintln!(
            "  [longrun] {name:>11}  tail {:>12} -> {:>12}  delta {:>12}   {}",
            tail[0],
            tail[tail.len() - 1],
            tail[tail.len() - 1] as i128 - tail[0] as i128,
            verdict.describe(),
        );
    }
    eprintln!(
        "  [longrun] cumulative removed {} / quarantined now {} / purged by the schedule {}",
        run.cumulative_removed, run.quarantined_at_end, run.cumulative_purged_by_schedule,
    );
    if let Some((backdated, by_round, directly)) = run.injected_age_purge {
        eprintln!(
            "  [longrun] INJECTED AGE: {backdated} quarantined slabs backdated 25 hours, then the \
             shipped one-day purge removed {by_round} in a scheduled round and {directly} on a \
             direct call",
        );
    }
}

/// THE LONG RUN. Release only, driven by hand.
///
///   cargo test --release -p temporalstore-rust --lib the_footprint_stays_bounded_over_a_long_run \
///       -- --ignored --nocapture --test-threads=1
///
/// WHAT THIS ADDS OVER `the_footprint_cadence_over_many_rounds`. That one runs twelve rounds, and
/// twelve rounds is shorter than the relocation drain at 80,000 records (which owes forty from its
/// 2,048-ref budget). So the twelve-round table cannot distinguish "growing" from "still moving
/// the live set", and it cannot reach any time-based threshold at all. This runs past the drain by
/// arithmetic and then keeps going long enough that a per-round slope is a trend rather than
/// noise, at BOTH corpus sizes, because #1623's healthy 8k slab column did not generalise to 80k.
///
/// WHAT IT DOES NOT DO: wait an hour. Quarantine's one-hour minimum age is crossed here by
/// backdating the arrival stamp, which proves the MECHANISM under the shipped gate. The SCHEDULE
/// -- that an unattended node eventually reaches the far side of that hour on its own -- is proved
/// by `a_quarantined_slab_is_purged_after_a_real_hour_of_wall_clock`, and they are different
/// claims. Both are here so neither is mistaken for the other.
#[test]
#[ignore]
fn the_footprint_stays_bounded_over_a_long_run() {
    for records in [8_000usize, 80_000usize] {
        let run = drive_long_footprint_run(records, 150, true);
        assert_long_run_denominators(&run);
        report_long_run_verdicts(&run);

        // The columns that must not grow on a shard with no writer. `slab_bytes` and `slabs` are
        // allowed to sawtooth -- that IS reclaim working -- but not to climb monotonically.
        for column in [
            "wal_bytes",
            "idx_bytes",
            "slabs",
            "slab_bytes",
            "cache_mem",
            "bkt_idx",
            "manifests",
        ] {
            let verdict = run.verdict(column);
            assert!(
                !verdict.is_growing(),
                "{column} at {records} records: {} over tail {:?}",
                verdict.describe(),
                run.tail(column),
            );
        }

        // The quarantine gate, under injected age. The denominator is the backdated count: a
        // purge of zero because nothing was backdated is not the same result as a purge of zero
        // because the gate is stuck.
        let (backdated, by_round, directly) = run
            .injected_age_purge
            .expect("the injected-age arm ran, since it was requested");
        assert!(
            backdated > 0,
            "nothing was in quarantine to backdate at {records} records, so the purge result \
             below is vacuous (cumulative removed {})",
            run.cumulative_removed,
        );
        assert!(
            by_round + directly > 0,
            "{backdated} slabs were 25 hours old and the shipped one-day purge removed none of \
             them, by the scheduled round or directly",
        );
    }
}

/// THE SCHEDULE, not the mechanism: left alone for longer than the quarantine minimum age, does a
/// node purge on its own? Takes over an hour of wall clock. Release only, driven by hand.
///
///   cargo test --release -p temporalstore-rust --lib \
///       a_quarantined_slab_is_purged_after_a_real_hour_of_wall_clock \
///       -- --ignored --nocapture --test-threads=1
///
/// Nothing else in this repo has ever run past `DELAYED_DESTROY_MIN_AGE_MS`, so "purged 0" has
/// been the only observation available and it has been uninformative by construction. This waits.
/// The corpus is deliberately small -- the question is a clock, not a scale -- and the rounds are
/// paced so the run is mostly idle rather than mostly CPU.
#[test]
#[ignore]
fn a_quarantined_slab_is_purged_after_a_real_hour_of_wall_clock() {
    const RECORDS: usize = 8_000;
    const PACE: std::time::Duration = std::time::Duration::from_secs(20);
    // Ten minutes past the gate, so a slow round near the boundary does not decide the result.
    let wait_for = std::time::Duration::from_millis(60 * 60 * 1_000 + 10 * 60 * 1_000);

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for index in 0..RECORDS {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("hour-{index:07}"),
                value: vec![b'v'; 128],
            },
        });
    }
    for index in 0..RECORDS / 3 {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("hour-{index:07}"),
                value: vec![b'w'; 192],
            },
        });
    }
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let engine = runtime.engine();
    let options = StorageManagerOptions::default();

    let started = std::time::Instant::now();
    let mut ever_quarantined = std::collections::BTreeSet::<u64>::new();
    let mut purged = std::collections::BTreeSet::<u64>::new();
    let mut rounds = 0usize;
    eprintln!(
        "  [hour] {RECORDS} records, then NO further writes. Running rounds every {:?} until {:?} \
has passed; the quarantine minimum age is one hour.",
        PACE, wait_for,
    );
    while started.elapsed() < wait_for {
        let report = runtime.run_storage_manager_once(1, options.clone());
        rounds += 1;
        ever_quarantined.extend(
            engine
                .block_store()
                .delayed_destroy_slab_ids()
                .unwrap_or_default(),
        );
        if let Some(lifecycle) = report.lifecycle_report.as_ref() {
            purged.extend(lifecycle.delayed_destroy_purged_slabs.iter().copied());
        }
        if rounds % 15 == 0 {
            eprintln!(
                "  [hour] {:>6.1} min, round {rounds}: quarantine {:?}, ever quarantined {:?}, \
purged {:?}",
                started.elapsed().as_secs_f64() / 60.0,
                engine.block_store().delayed_destroy_slab_ids().unwrap_or_default(),
                ever_quarantined,
                purged,
            );
        }
        std::thread::sleep(PACE);
    }

    // DENOMINATORS. The elapsed time, the rounds, and something to purge -- in that order,
    // because a "nothing was purged" from a run that never reached the hour, a run that ran no
    // rounds, and a run with an empty quarantine are three different findings.
    let elapsed = started.elapsed();
    assert!(
        elapsed.as_millis() as u64 > 60 * 60 * 1_000,
        "the run lasted {elapsed:?}, less than the one-hour quarantine minimum age, so a purge of \
         zero would be uninformative by construction",
    );
    assert!(rounds > 0, "no maintenance round ran in {elapsed:?}");
    assert!(
        !ever_quarantined.is_empty(),
        "no slab ever entered quarantine over {rounds} rounds and {elapsed:?}, so nothing could \
         be purged and the assertion below would hold vacuously",
    );
    eprintln!(
        "  [hour] {rounds} rounds over {:.1} min: ever quarantined {ever_quarantined:?}, purged \
{purged:?}, still in quarantine {:?}",
        elapsed.as_secs_f64() / 60.0,
        engine.block_store().delayed_destroy_slab_ids().unwrap_or_default(),
    );
    assert!(
        !purged.is_empty(),
        "{} slabs sat in quarantine for more than the one-hour minimum age over {rounds} \
         scheduled rounds and NONE was purged: {ever_quarantined:?}",
        ever_quarantined.len(),
    );
}

#[test]
fn purge_only_rounds_report_physical_work_with_both_index_modes() {
    for (index_stage, dirty_index) in [(false, false), (false, true), (true, false), (true, true)] {
        for retained in [false, true] {
            let engine = TemporalEngine::default();
            engine.load_shard(1);
            if dirty_index {
                assert!(engine.set_config(crate::SetConfigRequest {
                    shard_id: 1,
                    config: crate::Config { version: 2, async_storage: true, ..Default::default() },
                }).ok);
                assert!(engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet { key: "purge-report-live".into(), value: b"live".to_vec() },
                }).status.ok);
                assert!(engine.synthetic_address_count_for_test(1) > 0);
            }
            engine.block_store().install_slab(0, b"retained payload").unwrap();
            engine.block_store().install_slab(1, b"active").unwrap();
            engine.block_store().gc_slabs_before_with_live_refs_delayed_destroy(1, [1]).unwrap();
            let runtime = DataNodeRuntime::new_without_workers_with_options(
                engine,
                DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
            );
            let options = StorageManagerOptions {
                enable_prepare: false, enable_wal_reclaim: false,
                enable_expire: false, enable_evict: false, enable_block_compaction: false,
                enable_block_gc: true, enable_index_gc: index_stage, enable_metrics_reap: false,
                stale_block_slab_pressure: usize::MAX,
                reclaimable_physical_bytes_pressure: u64::MAX,
                block_gc_checkpoint_floor_slab_id: retained.then_some(0),
                ..StorageManagerOptions::default()
            };
            if !retained {
                let young = runtime.run_storage_manager_once(1, options.clone());
                assert!(young.status.ok, "{:?}", young.status);
                assert_eq!(runtime.engine().block_store().delayed_destroy_slab_ids().unwrap(), vec![0]);
                assert!(young.lifecycle_report.as_ref().is_none_or(|report|
                    report.delayed_destroy_purged_slabs.is_empty()));
            }
            runtime.engine().block_store().backdate_delayed_destroy_stamps_for_test(25 * 60 * 60 * 1_000).unwrap();
            let round = runtime.run_storage_manager_once(1, options);
            assert!(round.status.ok, "{:?}", round.status);
            assert!(round.executed_stages.iter().any(|stage| stage == "reclaim_page"));
            let report = round.lifecycle_report.expect("physical work must survive the purge-only route");
            assert_eq!(report.shard_id, 1);
            assert!(runtime.engine().block_store().delayed_destroy_slab_ids().unwrap().is_empty());
            if retained {
                assert!(report.delayed_destroy_purged_slabs.is_empty());
                assert_eq!(report.delayed_destroy_restored_slabs, vec![0]);
                assert!(report.delayed_destroy_restored_bytes > 0);
                assert_eq!(runtime.engine().block_store().read_slab(0).unwrap(), b"retained payload");
            } else {
                assert_eq!(report.delayed_destroy_purged_slabs, vec![0]);
                assert!(report.delayed_destroy_purged_bytes > 0);
                assert!(report.delayed_destroy_restored_slabs.is_empty());
                assert!(runtime.engine().block_store().read_slab(0).is_err());
            }
        }
    }
}

/// The in-suite form of the long run: same driver, same verdicts, a corpus small enough to run on
/// every commit.
///
/// WHAT THIS CATCHES that the long run cannot: a regression, today, without an operator
/// remembering to spend an hour. WHAT IT CANNOT CATCH: a slope too shallow to show inside a short
/// tail, which is exactly what the ignored long form is for. Both, or neither is worth having.
///
/// The quarantine gate is checked in BOTH directions off the one run, because each direction on
/// its own is passable by a broken store. "A backdated slab is purged" alone still passes if the
/// age check is deleted outright -- a purge that takes everything takes the backdated ones too --
/// and "a fresh slab is not purged" alone still passes if the purge never runs at all.
#[test]
fn the_footprint_columns_stay_bounded_on_an_idle_shard() {
    let run = drive_long_footprint_run(4_096, 12, true);
    assert_long_run_denominators(&run);
    report_long_run_verdicts(&run);

    for column in [
        "wal_bytes",
        "idx_bytes",
        "slabs",
        "slab_bytes",
        "cache_mem",
        "bkt_idx",
        "manifests",
    ] {
        let verdict = run.verdict(column);
        assert!(
            !verdict.is_growing(),
            "{column} on an idle shard: {} over tail {:?}",
            verdict.describe(),
            run.tail(column),
        );
    }

    // BOUNDED THROUGHOUT, not only flat at the end: no round, drain included, holds more manifests
    // than one per capped dump round plus the newest.
    let most_manifests = run.column("manifests").iter().copied().max().unwrap_or(0);
    assert!(
        most_manifests <= run.manifest_bound,
        "the run held {most_manifests} dump manifests at once, above the bound {} (the newest plus \
         one per capped dump round over {} buckets)",
        run.manifest_bound,
        run.buckets_at_end,
    );

    // The dirty set must reach zero and stay there: that is what "the writer stopped" means to the
    // store manager, and a non-zero dirty column would mean every reclaim above was being taken
    // against a moving target.
    let dirty_tail = run.tail("dirty");
    assert!(
        dirty_tail.iter().all(|dirty| *dirty == 0),
        "buckets stayed dirty with no writer: {dirty_tail:?}",
    );

    // DIRECTION ONE: a slab quarantined moments ago is NOT purged by the scheduled rounds. The
    // denominator is the quarantine column at the last round before any age was injected -- with
    // an empty quarantine the zero below is a statement about a shard that reclaimed nothing.
    let quarantine = run.column("quarantine");
    let quarantined_before_injection = quarantine[quarantine.len() - 1];
    assert!(
        quarantined_before_injection > 0,
        "nothing was in quarantine after {} rounds, so both directions of the age gate are \
         vacuous here (cumulative removed {})",
        run.rounds_run,
        run.cumulative_removed,
    );
    assert_eq!(
        run.cumulative_purged_by_schedule, 0,
        "slabs quarantined moments ago were purged over {} scheduled rounds: the one-day grace \
         age is not being enforced, and a reader holding a stale address dangles at a deleted slab",
        run.rounds_run,
    );

    // DIRECTION TWO: the same slab, aged past the shipped day, IS purged by the round itself.
    let (backdated, by_round, directly) = run
        .injected_age_purge
        .expect("the injected-age arm ran, since it was requested");
    assert!(
        backdated > 0,
        "nothing was backdated, so the purge result is vacuous (cumulative removed {})",
        run.cumulative_removed,
    );
    assert!(
        by_round > 0,
        "{backdated} slabs were 25 hours old and the scheduled one-day purge removed none \
         (the direct fallback removed {directly})",
    );
    assert_eq!(
        run.quarantined_at_end, 0,
        "quarantine still holds slabs after the aged purge: {backdated} backdated, {by_round} \
         purged by the round, {directly} purged directly",
    );
}

#[test]
#[ignore]
fn aged_quarantine_purges_and_preserves_twenty_thousand_values() {
    let run = drive_long_footprint_run(20_000, 4, true);
    assert_long_run_denominators(&run);
    let (backdated, by_round, directly) = run.injected_age_purge.unwrap();
    assert!(backdated > 0);
    assert!(by_round > 0, "the scheduled purge removed none; direct fallback removed {directly}");
    assert_eq!(run.cumulative_purged_by_schedule, 0, "young slabs must remain quarantined");
    assert_eq!(run.quarantined_at_end, 0);
}

/// The fixture the two rounds above and below are measured on: a shard spanning several slabs
/// with dead space on exactly ONE of them.
///
/// Returned as a runtime because every caller wants the maintenance round's plan, which is where
/// the drain set comes from. `holed_batch` names which batch gets overwritten.
#[cfg(test)]
fn drain_fixture(
    dir: &std::path::Path,
    batches: usize,
    keys_per_batch: usize,
    holed_keys: usize,
) -> (DataNodeRuntime, BTreeSet<u64>) {
    let engine = TemporalEngine::with_local_dirs(
        8 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    for batch in 0..batches {
        for index in 0..keys_per_batch {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("drain-{batch}-{index:05}"),
                    value: vec![b'v'; 256],
                },
            });
            assert!(
                response.status.ok,
                "write {batch}/{index}: {:?}",
                response.status
            );
        }
        // Roll the SHARD'S writer, which is the one its string writes go through. Rolling the
        // store-wide writer here left every batch on one slab, so the holed slab was the whole
        // shard and the fixture's own margin check failed.
        engine
            .block_store()
            .roll_slab_for_shard(1)
            .expect("rolling the shard's slab between batches should succeed");
    }
    let slabs = engine
        .live_block_slab_ids(1)
        .into_iter()
        .collect::<BTreeSet<_>>();
    // Hole ONE slab: an overwrite writes a fresh block on the CURRENT slab and leaves the old block
    // on batch 0's slab dead. Nothing else in the shard acquires dead space.
    for index in 0..holed_keys {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("drain-0-{index:05}"),
                value: vec![b'w'; 320],
            },
        });
        assert!(response.status.ok, "overwrite {index}: {:?}", response.status);
    }
    engine.block_store().roll_slab_for_shard(1).unwrap();
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    (runtime, slabs)
}

/// A DRAINING round moves the blocks on the slabs it was asked to empty, and leaves the rest.
///
/// This is the round the periodic loop now issues. The direct form above still relocates
/// everything -- an operator instruction is not a suggestion -- and the two are measured on the
/// SAME fixture so the difference is the selection rule and nothing else.
///
/// FOUR HALVES, ASSERTED SEPARATELY, because each of them going to zero looks like success in a
/// combined count: what the round moved, what it declined, what it left for want of budget, and
/// whether the holed slab actually went stale. A round that moved NOTHING would satisfy "moved no
/// more than the drain set" perfectly.
#[test]
fn a_draining_round_moves_only_the_blocks_on_the_slabs_it_was_asked_to_empty() {
    const BATCHES: usize = 6;
    const KEYS_PER_BATCH: usize = 200;
    const HOLED_KEYS: usize = 20;

    let dir = tempfile::tempdir().unwrap();
    let (runtime, slabs_before) =
        drain_fixture(dir.path(), BATCHES, KEYS_PER_BATCH, HOLED_KEYS);
    let engine = runtime.engine();
    let options = StorageManagerOptions::default();
    let (_pressure, plan) = runtime.storage_manager_pressure_snapshot(1, &options);
    let drain_slabs = crate::engine::compaction_drain_block_slab_ids(&plan.reclaim_candidates);
    let relocatable = crate::engine::compaction_relocatable_block_refs(&plan.reclaim_candidates);
    let live_block_refs = engine
        .bucket_storage_summaries(1)
        .iter()
        .map(|summary| summary.block_ref_count)
        .sum::<u64>();

    // DENOMINATORS. Each of these makes every count below trivially true for a reason that has
    // nothing to do with the selection rule.
    assert!(
        slabs_before.len() >= BATCHES,
        "the fixture rolled {} slab(s) for {BATCHES} batches ({slabs_before:?}); with one slab \
         the drain set IS the live set and there is nothing to select",
        slabs_before.len()
    );
    assert_eq!(
        drain_slabs.len(),
        1,
        "the overwrites holed {} slabs ({drain_slabs:?}) rather than one",
        drain_slabs.len()
    );
    assert!(
        relocatable > 0,
        "no object holds a block on the holed slab, so the round below has nothing to drain: \
         {plan:?}"
    );
    assert!(
        live_block_refs > relocatable * 2,
        "the shard holds {live_block_refs} live block refs and {relocatable} of them are on the \
         holed slab; without a wide margin, draining and relocating everything are the same act"
    );

    let report = engine
        .compact_shard_blocks_draining(1, drain_slabs.clone())
        .expect("a draining round should succeed");

    // HALF ONE: it moved the drain set, all of it, and nothing else.
    assert_eq!(
        report.rewritten_block_refs as u64, relocatable,
        "the draining round moved {} block refs where the plan named {relocatable} on the slabs it \
         was asked to empty ({drain_slabs:?})",
        report.rewritten_block_refs
    );
    // HALF TWO: it actually DECLINED blocks. Without this, moving the drain set and moving
    // everything are indistinguishable here.
    assert!(
        report.blocks_left_off_drain_set > 0,
        "the round declined no blocks at all, so it cannot be shown to have selected anything: it \
         moved {} of {live_block_refs} live refs",
        report.rewritten_block_refs
    );
    assert_eq!(
        report.blocks_left_off_drain_set as u64 + report.rewritten_block_refs as u64,
        live_block_refs,
        "the round moved {} and declined {}, which does not account for the shard's \
         {live_block_refs} live refs -- some block was neither considered nor moved",
        report.rewritten_block_refs,
        report.blocks_left_off_drain_set
    );
    // HALF THREE: declining is not "unfinished". A round kept open by blocks nobody will ever want
    // moved never closes, which is the termination hazard this ordering exists to avoid.
    assert_eq!(
        report.blocks_left_by_budget, 0,
        "the round reports {} blocks left for want of budget after declining {} off the drain set \
         -- the two are being counted together, and a round that reports unfinished for ever \
         re-runs for ever",
        report.blocks_left_by_budget, report.blocks_left_off_drain_set
    );

    // HALF FOUR: the point of the whole exercise -- the holed slab is now empty and the dense
    // ones are untouched.
    let slabs_after = engine
        .live_block_slab_ids(1)
        .into_iter()
        .collect::<BTreeSet<_>>();
    for drained in &drain_slabs {
        assert!(
            !slabs_after.contains(drained),
            "slab {drained} was drained but still holds live blocks ({slabs_after:?})"
        );
    }
    let untouched = slabs_before
        .iter()
        .filter(|slab| !drain_slabs.contains(slab))
        .filter(|slab| slabs_after.contains(slab))
        .count();
    assert!(
        untouched > 0,
        "every slab of the fixture was vacated, so the round did not leave the dense ones alone: \
         before {slabs_before:?}, drained {drain_slabs:?}, after {slabs_after:?}"
    );

    // AND IT TERMINATES. Nobody wrote to the shard, so a second plan must find nothing left to
    // relocate -- that is the gate the periodic loop reads, and a non-zero here is the
    // self-retrigger coming back in a new shape.
    let (_pressure_after, plan_after) = runtime.storage_manager_pressure_snapshot(1, &options);
    let relocatable_after =
        crate::engine::compaction_relocatable_block_refs(&plan_after.reclaim_candidates);
    assert_eq!(
        relocatable_after, 0,
        "after draining the only holed slab, {relocatable_after} block refs still sit on a slab \
         someone wants emptied, so the loop would compact again on an idle shard: {plan_after:?}"
    );

    // EVERY VALUE STILL READS, on both sides of the selection: the moved half and the declined
    // half. A selection rule that drops a block reads exactly like one that is simply cheaper.
    for index in 0..KEYS_PER_BATCH {
        let expected = if index < HOLED_KEYS {
            vec![b'w'; 320]
        } else {
            vec![b'v'; 256]
        };
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet {
                key: format!("drain-0-{index:05}"),
            },
        });
        assert_eq!(
            response.response,
            CommandResponse::Bytes {
                value: Some(expected)
            },
            "drain-0-{index:05} did not read back after the draining round"
        );
    }
    for batch in 1..BATCHES {
        for index in 0..KEYS_PER_BATCH {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: format!("drain-{batch}-{index:05}"),
                },
            });
            assert_eq!(
                response.response,
                CommandResponse::Bytes {
                    value: Some(vec![b'v'; 256])
                },
                "drain-{batch}-{index:05} did not read back after the draining round"
            );
        }
    }
}

/// The two selection rules driven to SETTLEMENT at both corpus sizes, in columns. Release only.
///
///   cargo test --release -p temporalstore-rust --lib \
///       what_the_two_selection_rules_move_at_both_corpus_sizes -- --ignored --nocapture \
///       --test-threads=1
///
/// PER ROUND IS THE WRONG UNIT and measuring it that way reads as no difference at all: a round
/// relocates at most COMPACTION_ROUND_BLOCK_REFS (2,048) refs whichever rule it uses, so at 8,000
/// records the direct round reports 2,048 and the draining round 980, and the direct arm looks
/// only twice as expensive. It is not twice -- it is 2,048 four times over against 980 once.
/// The comparable quantity is the TOTAL relocated to reach a settled shard, and the round count
/// each needs is arithmetic off the budget, not something to discover by watching for a zero.
///
/// WHY A SECOND SIZE. The amplification grows with the LIVE SET and not with the garbage: a
/// direct settlement rewrites every live block whatever the hole cost, so ten times the corpus is
/// ten times the work to recover the same twenty blocks, while the draining settlement is the size
/// of the holed slab either way. An 8,000-record reading would not have generalised.
///
/// Both arms build their OWN fixture, so the direct arm is never measuring a shard the draining
/// arm already drained.
#[test]
#[ignore]
fn what_the_two_selection_rules_move_at_both_corpus_sizes() {
    const BATCHES: usize = 8;
    const HOLED_KEYS: usize = 20;
    const BUDGET: u64 = 2_048;

    println!(
        "{:>8} {:>6} {:>6} {:>8} {:>9} {:>7} {:>9} {:>7} {:>7}",
        "records", "slabs", "drain", "onslab", "directref", "rounds", "drainref", "rounds", "ratio"
    );
    for records in [8_000_usize, 80_000_usize] {
        let keys_per_batch = records / BATCHES;
        let options = StorageManagerOptions::default();

        // ARM ONE: the direct rule, run until a round leaves nothing for want of budget. The
        // rounds it needs is ceil(live refs / budget), computed BEFORE the loop so a short run
        // cannot be mistaken for a settled one.
        let direct_dir = tempfile::tempdir().unwrap();
        let (direct_runtime, direct_slabs) =
            drain_fixture(direct_dir.path(), BATCHES, keys_per_batch, HOLED_KEYS);
        let direct_engine = direct_runtime.engine();
        let (_p, direct_plan) = direct_runtime.storage_manager_pressure_snapshot(1, &options);
        let drain_slabs =
            crate::engine::compaction_drain_block_slab_ids(&direct_plan.reclaim_candidates);
        let relocatable =
            crate::engine::compaction_relocatable_block_refs(&direct_plan.reclaim_candidates);
        let live_block_refs = direct_engine
            .bucket_storage_summaries(1)
            .iter()
            .map(|summary| summary.block_ref_count)
            .sum::<u64>();
        let direct_rounds_needed = live_block_refs.div_ceil(BUDGET).max(1);
        let mut direct_refs = 0_u64;
        let mut direct_rounds = 0_u64;
        loop {
            let round = direct_engine
                .compact_shard_blocks(1)
                .expect("a direct round should succeed");
            direct_refs += round.rewritten_block_refs as u64;
            direct_rounds += 1;
            if round.blocks_left_by_budget == 0 {
                break;
            }
            assert!(
                direct_rounds <= direct_rounds_needed + 2,
                "{records}: the direct arm ran {direct_rounds} rounds where the budget predicts \
                 {direct_rounds_needed} for {live_block_refs} live refs, so it is not converging"
            );
        }

        // ARM TWO: the draining rule, run until the plan has nothing left on a slab anyone wants
        // emptied. That zero is the gate the periodic loop reads, so reaching it IS settlement --
        // unlike the direct arm, which reports a full round's work on a settled shard for ever.
        let draining_dir = tempfile::tempdir().unwrap();
        let (draining_runtime, _) =
            drain_fixture(draining_dir.path(), BATCHES, keys_per_batch, HOLED_KEYS);
        let draining_engine = draining_runtime.engine();
        let draining_rounds_needed = relocatable.div_ceil(BUDGET).max(1);
        let mut draining_refs = 0_u64;
        let mut draining_rounds = 0_u64;
        loop {
            let (_p2, plan) = draining_runtime.storage_manager_pressure_snapshot(1, &options);
            let left = crate::engine::compaction_relocatable_block_refs(&plan.reclaim_candidates);
            if left == 0 {
                break;
            }
            let set = crate::engine::compaction_drain_block_slab_ids(&plan.reclaim_candidates);
            let round = draining_engine
                .compact_shard_blocks_draining(1, set)
                .expect("a draining round should succeed");
            draining_refs += round.rewritten_block_refs as u64;
            draining_rounds += 1;
            assert!(
                draining_rounds <= draining_rounds_needed + 2,
                "{records}: the draining arm ran {draining_rounds} rounds where the budget \
                 predicts {draining_rounds_needed} for {relocatable} refs on the holed slab, so \
                 it is not converging"
            );
        }

        println!(
            "{:>8} {:>6} {:>6} {:>8} {:>9} {:>7} {:>9} {:>7} {:>6.1}x",
            records,
            direct_slabs.len(),
            drain_slabs.len(),
            relocatable,
            direct_refs,
            direct_rounds,
            draining_refs,
            draining_rounds,
            direct_refs as f64 / (draining_refs.max(1) as f64),
        );

        // DENOMINATORS at each size, so a column of zeroes cannot read as a clean result.
        assert_eq!(
            drain_slabs.len(),
            1,
            "{records}: the fixture holed {} slabs rather than one",
            drain_slabs.len()
        );
        assert!(
            relocatable > 0 && direct_refs > 0 && draining_refs > 0,
            "{records}: an arm moved nothing -- on-slab {relocatable}, direct {direct_refs}, \
             draining {draining_refs}"
        );
        // THE CLAIM, at BOTH sizes and asserted as separate halves: the draining settlement costs
        // the size of the HOLE, and the direct settlement costs the size of the STORE.
        assert_eq!(
            draining_refs, relocatable,
            "{records}: draining settled at {draining_refs} refs where the holed slab carried \
             {relocatable}"
        );
        assert!(
            direct_refs >= live_block_refs,
            "{records}: the direct settlement moved {direct_refs} of {live_block_refs} live \
             refs, so it did not rewrite the whole live set and is not the rule being compared"
        );
        assert_eq!(
            direct_rounds, direct_rounds_needed,
            "{records}: the direct arm took {direct_rounds} rounds where the budget predicts \
             {direct_rounds_needed}"
        );
        assert_eq!(
            draining_rounds, draining_rounds_needed,
            "{records}: the draining arm took {draining_rounds} rounds where the budget \
             predicts {draining_rounds_needed}"
        );
    }
}

/// WHAT A DIRECT ROUND MOVES, MEASURED AGAINST WHAT MOVING IT RECOVERS.
///
/// A relocation recovers space only for the slab it VACATES. `compact_block_addresses` copies a
/// block's bytes verbatim and appends them elsewhere, so a block moved off a slab with no dead
/// space comes out byte for byte what it went in as, on a different slab -- and the slab it left
/// is now entirely dead. Same live bytes, one more emptied slab for the collector to destroy.
///
/// The set worth moving is already named: `compaction_drain_block_slab_ids` is the slabs carrying
/// dead space that objects still hold blocks on, and `compaction_relocatable_block_refs` counts the
/// blocks on them. `compact_shard_blocks` -- the operator RPC, the on-demand cycle and the suite --
/// does not consult it and relocates every live block, BY INSTRUCTION. This records that, and it
/// is the control for the draining round below.
///
/// At suite scale the distinction has been invisible, which is why it was never measured: a few
/// thousand small records fit in ONE slab against the 1 GiB target, so "every live block" and "the
/// blocks on the holed slab" are the same set. The fixture rolls between batches so the shard
/// spans slabs, and holes exactly one of them.
#[test]
fn a_direct_round_relocates_every_live_block_not_only_the_blocks_on_holed_slabs() {
    const BATCHES: usize = 6;
    const KEYS_PER_BATCH: usize = 200;
    const HOLED_KEYS: usize = 20;

    let dir = tempfile::tempdir().unwrap();
    let (runtime, slabs_before) = drain_fixture(dir.path(), BATCHES, KEYS_PER_BATCH, HOLED_KEYS);
    let engine = runtime.engine();
    let options = StorageManagerOptions::default();
    let (_pressure, plan) = runtime.storage_manager_pressure_snapshot(1, &options);
    let drain_slabs = crate::engine::compaction_drain_block_slab_ids(&plan.reclaim_candidates);
    let relocatable = crate::engine::compaction_relocatable_block_refs(&plan.reclaim_candidates);
    let live_block_refs = engine
        .bucket_storage_summaries(1)
        .iter()
        .map(|summary| summary.block_ref_count)
        .sum::<u64>();

    // DENOMINATORS, before any ratio: several slabs, exactly one of them holed, something on it.
    assert!(
        slabs_before.len() >= BATCHES,
        "the fixture rolled {} slab(s) for {BATCHES} batches ({slabs_before:?}), so the shard \
         does not span slabs and the two counts below cannot differ",
        slabs_before.len()
    );
    assert_eq!(
        drain_slabs.len(),
        1,
        "the overwrites holed {} slabs ({drain_slabs:?}) rather than one, so the ratio below is \
         not the one this test is about",
        drain_slabs.len()
    );
    assert!(
        relocatable > 0,
        "no object holds a block on the holed slab, so the round below has nothing to drain and \
         what it reports is about an idle compactor: {plan:?}"
    );
    assert!(
        live_block_refs > relocatable,
        "the shard holds {live_block_refs} live block refs and {relocatable} of them are on the \
         holed slab; with those equal, relocating everything and draining the holed slab are the \
         same act"
    );

    let report = engine
        .compact_shard_blocks(1)
        .expect("a compaction round should succeed");
    assert_eq!(
        report.blocks_left_by_budget, 0,
        "the round stopped on its budget, so what it moved is a budget artefact rather than its \
         selection rule"
    );

    // THE TWO HALVES, SEPARATELY. One says the round moved the whole live set; the other says the
    // set that moving recovers anything for is far smaller. A single ratio would hide either half
    // going to zero.
    assert!(
        report.rewritten_block_refs as u64 >= live_block_refs,
        "the direct form is documented to relocate every live block: it moved {} of \
         {live_block_refs}",
        report.rewritten_block_refs
    );
    assert_eq!(
        report.blocks_left_off_drain_set, 0,
        "a direct round declines nothing -- it was given no drain set -- yet it left {} blocks \
         off one",
        report.blocks_left_off_drain_set
    );
    assert!(
        report.rewritten_block_refs as u64 > relocatable * 2,
        "the round moved {} block refs where {relocatable} sit on the only slab that carries dead \
         space, across {} slabs. Equal counts would mean it is already moving just the drain set",
        report.rewritten_block_refs,
        slabs_before.len()
    );
}

/// The PERIODIC round is the one that drains. Without this the wiring is untested: both
/// selection rules exist and compile, and nothing says which one the loop actually issues.
///
/// The fixture is the one the two rounds above use, so the expected numbers are the same, and
/// the round here is driven through `run_storage_manager_once` -- the real maintenance path,
/// gate and all -- rather than by calling a compaction entry point directly.
///
/// HALVES SEPARATELY: that compaction RAN (a loop which skipped the stage leaves the dense slabs
/// alone for the wrong reason, and that is exactly what this would otherwise read as success),
/// that the holed slab was drained, and that the dense slabs were left where they were.
#[test]
fn the_periodic_round_drains_the_holed_slab_and_leaves_the_dense_ones() {
    const BATCHES: usize = 6;
    const KEYS_PER_BATCH: usize = 200;
    const HOLED_KEYS: usize = 20;

    let dir = tempfile::tempdir().unwrap();
    let (runtime, slabs_before) = drain_fixture(dir.path(), BATCHES, KEYS_PER_BATCH, HOLED_KEYS);
    let engine = runtime.engine();
    // Exercise victim selection even when the sealed slabs are nearly full.
    let options = StorageManagerOptions {
        compaction_space_utility_threshold_basis_points: 10_000,
        ..StorageManagerOptions::default()
    };
    let (_pressure, plan) = runtime.storage_manager_pressure_snapshot(1, &options);
    let drain_slabs = crate::engine::compaction_drain_block_slab_ids(&plan.reclaim_candidates);
    let relocatable = crate::engine::compaction_relocatable_block_refs(&plan.reclaim_candidates);
    let live_block_refs = engine
        .bucket_storage_summaries(1)
        .iter()
        .map(|summary| summary.block_ref_count)
        .sum::<u64>();
    assert_eq!(
        drain_slabs.len(),
        1,
        "the fixture holed {} slabs ({drain_slabs:?}) rather than one",
        drain_slabs.len()
    );
    assert!(
        relocatable > 0 && live_block_refs > relocatable * 2,
        "the fixture left {relocatable} refs on the holed slab of {live_block_refs} live, which is \
         not a wide enough margin for the counts below to mean anything"
    );

    let report = runtime.run_storage_manager_once(1, options.clone());

    // DENOMINATOR: the stage ran. A loop that skipped compaction leaves every dense slab alone
    // too, and would satisfy the second half below perfectly.
    assert!(
        report
            .executed_stages
            .iter()
            .any(|stage| stage == "reclaim_page_relocate"),
        "the maintenance round did not compact, so nothing below is about the selection rule: \
         executed {:?}, skipped {:?}",
        report.executed_stages,
        report.skipped_stages
    );
    let compaction = report
        .compaction_report
        .as_ref()
        .expect("the round reported running compaction, so it must carry its report");
    assert_eq!(
        compaction.compacted_objects as u64, relocatable,
        "the periodic round moved {} block refs where the plan named {relocatable} on the slab it \
         wanted emptied -- the loop is still issuing a whole-shard relocation",
        compaction.compacted_objects
    );

    // The dense slabs are still live; the holed one is not.
    let slabs_after = engine
        .live_block_slab_ids(1)
        .into_iter()
        .collect::<BTreeSet<_>>();
    for drained in &drain_slabs {
        assert!(
            !slabs_after.contains(drained),
            "the periodic round left slab {drained} holding live blocks ({slabs_after:?})"
        );
    }
    let untouched = slabs_before
        .iter()
        .filter(|slab| !drain_slabs.contains(slab))
        .filter(|slab| slabs_after.contains(slab))
        .count();
    assert!(
        untouched >= BATCHES - 1,
        "the periodic round vacated slabs it had no reason to: {untouched} of the {} dense slabs \
         are still live (before {slabs_before:?}, drained {drain_slabs:?}, after {slabs_after:?})",
        BATCHES - 1
    );
}

#[test]
// shared-corpus: storage_dump_load_recovery storage_cache_refill;
fn a_maintenance_round_counts_as_a_run_on_the_path_the_server_actually_uses() {
    // The scrape exports ONE number for storage-manager activity:
    // temporalstore_data_node_runtime_jobs_total{kind="storage_manager"}, which reads
    // `storage_manager_runs`. Two paths drive maintenance and they disagreed about that field.
    // The queued path counts a run AND a round; the periodic scheduler counted only a round.
    //
    // A server started as shipped drives maintenance from the scheduler and never queues a
    // storage-manager task, so the exported counter sat at zero while maintenance ran every
    // thirty seconds -- a number an operator cannot act on, because a working loop and a stopped
    // one both read zero.
    //
    // The two fields are asserted APART. Counting them together hid this: the pair moved, and it
    // was only ever the unexported one moving.
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine.clone(), 8);

    for (key, value) in [
        ("run-count-a", b"one".to_vec()),
        ("run-count-a", b"two".to_vec()),
        ("run-count-b", b"three".to_vec()),
    ] {
        let response = runtime.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: key.to_string(),
                value,
            },
        });
        assert!(response.status.ok, "{response:?}");
    }

    // ---- Denominator: nothing has run yet, so a later "it climbed" is not reading a head start.
    let before = runtime.stats();
    assert_eq!(
        before.storage_manager_runs, 0,
        "premise: no run counted before the first round"
    );
    assert_eq!(
        before.storage_manager_loops, 0,
        "premise: no round counted before the first round"
    );

    let options = StorageManagerOptions {
        max_dump_buckets_per_round: 16,
        min_undumped_wal_records: 1,
        ..StorageManagerOptions::default()
    };
    let report = runtime.run_storage_manager_once(1, options.clone());

    // ---- Denominator: the round did work, so counting it is counting something.
    assert!(report.status.ok, "{report:?}");
    assert!(
        !report.executed_stages.is_empty(),
        "premise: the round executed at least one stage, got {:?}",
        report.executed_stages
    );

    // ---- Half one: the EXPORTED field. This is the half that stood at zero.
    let after = runtime.stats();
    assert_eq!(
        after.storage_manager_runs, 1,
        "the scheduler ran a maintenance round and {} runs were counted -- this is the field the \
         scrape exports, so the only exported sign of maintenance would stay flat while it ran",
        after.storage_manager_runs
    );

    // ---- Half two: the UNEXPORTED field. This half was always right, and moving alone is what
    // made the surface look alive from inside the process and dead from outside it.
    assert_eq!(
        after.storage_manager_loops, 1,
        "the round counter must still count the round, got {}",
        after.storage_manager_loops
    );

    // ---- The two must not drift apart again across rounds.
    runtime.run_storage_manager_once(1, options.clone());
    runtime.run_storage_manager_once(1, options);
    let later = runtime.stats();
    assert_eq!(later.storage_manager_loops, 3, "three rounds were driven");
    assert_eq!(
        later.storage_manager_runs, later.storage_manager_loops,
        "every round on this path is a run of the storage manager: {} runs against {} rounds",
        later.storage_manager_runs, later.storage_manager_loops
    );

    // ---- And the export still reads the field this test just moved. The renderer lives in the
    // server binary, which this suite does not link, so the link is pinned by reading it. Without
    // this, someone could point the metric at a different field and both halves above would still
    // pass while the scrape went flat again.
    let renderer = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src")
        .join("bin")
        .join("server")
        // `server/metrics.rs` until #2406 renamed every file in this tree for its subsystem.
        // A path held in a string is invisible to a rename, so that PR left this reading a
        // file that no longer exists and this test went red -- in the one suite step that is
        // `continue-on-error`, so nothing reported it. It is pinned in the hard gate now.
        .join("server_metrics.rs");
    let text = std::fs::read_to_string(&renderer)
        .unwrap_or_else(|err| panic!("cannot read {}: {err}", renderer.display()));
    assert!(
        text.len() > 1000,
        "premise: read the renderer, not an empty file -- got {} bytes",
        text.len()
    );
    assert!(
        text.contains("temporalstore_data_node_runtime_jobs_total"),
        "premise: this is the file that renders the job counters"
    );
    assert!(
        text.contains("(\"storage_manager\", stats.storage_manager_runs)"),
        "the exported storage_manager job counter must read storage_manager_runs, the field the \
         scheduler increments; if this moved, the scrape no longer reports what this test proved"
    );
}

/// Every source path a test spells out must still name a file that is there.
///
/// `a_maintenance_round_counts_as_a_run_on_the_path_the_server_actually_uses` pins the link
/// between an exported metric and the field it reads by READING THE RENDERER'S SOURCE BY PATH.
/// #2406 renamed that file -- `src/bin/server/metrics.rs` to `server_metrics.rs`, an `R100`
/// pure rename -- and a path held in a string literal is invisible to a rename. No `mod`, no
/// `use`, nothing for the compiler to object to. The test had been failing with
/// `No such file or directory` ever since, in the one suite step that is `continue-on-error`.
///
/// So this walks the crate's own sources, collects every path built out of
/// `Path::new(env!("CARGO_MANIFEST_DIR")).join(..).join(..)`, and requires each to exist. It
/// is the general form of that break: cheap, and it fails at the rename rather than whenever
/// somebody next reads a timed-out log.
///
/// A `.join()` chain may carry COMMENT LINES between its links, so the collector steps over
/// comments and whitespace as trivia. It does NOT strip comments first: a `//` stripper eats a `"//..."`
/// inside a string literal and then pairs the surviving quote with one on another line.
#[test]
fn every_source_path_a_test_spells_out_still_names_a_file() {
    fn rust_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                rust_files(&path, out);
            } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
                out.push(path);
            }
        }
    }

    /// Step over whitespace and whole `//` comment lines -- the trivia that may sit between
    /// one `.join(..)` and the next.
    fn skip_trivia(bytes: &[u8], mut at: usize) -> usize {
        loop {
            while at < bytes.len() && bytes[at].is_ascii_whitespace() {
                at += 1;
            }
            if bytes[at..].starts_with(b"//") {
                while at < bytes.len() && bytes[at] != b'\n' {
                    at += 1;
                }
                continue;
            }
            return at;
        }
    }

    /// `.join("literal")` at `at`, if that is what is there.
    fn take_join(bytes: &[u8], at: usize) -> Option<(String, usize)> {
        let rest = &bytes[at..];
        let open = b".join(\"";
        if !rest.starts_with(open) {
            return None;
        }
        let from = at + open.len();
        let len = bytes[from..].iter().position(|&b| b == b'"')?;
        let text = std::str::from_utf8(&bytes[from..from + len]).ok()?.to_string();
        let after = from + len + 1;
        if !bytes[after..].starts_with(b")") {
            return None;
        }
        Some((text, after + 1))
    }

    let crate_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut sources = Vec::new();
    rust_files(&crate_root.join("src"), &mut sources);
    assert!(
        sources.len() > 100,
        "premise: walked the crate's sources, found only {}",
        sources.len()
    );

    const ANCHOR: &str = "CARGO_MANIFEST_DIR\")";
    // The chain this guard exists for; the denominator below demands it.
    const MUST_FIND: &str = "src/bin/server/server_metrics.rs";
    let mut checked = 0usize;
    let mut saw_must_find = false;
    let mut missing: Vec<String> = Vec::new();

    for source in &sources {
        let Ok(text) = std::fs::read_to_string(source) else {
            continue;
        };
        let bytes = text.as_bytes();
        let mut search = 0usize;
        while let Some(found) = text[search..].find(ANCHOR) {
            let mut at = search + found + ANCHOR.len();
            // the anchor may be wrapped in `Path::new(..)`, so allow one closing paren
            if bytes[at..].starts_with(b")") {
                at += 1;
            }
            let mut parts: Vec<String> = Vec::new();
            loop {
                let link_at = skip_trivia(bytes, at);
                match take_join(bytes, link_at) {
                    Some((part, next)) => {
                        parts.push(part);
                        at = next;
                    }
                    None => break,
                }
            }
            search = search + found + ANCHOR.len();
            if parts.is_empty() {
                continue;
            }
            let mut candidate = crate_root.to_path_buf();
            for part in &parts {
                candidate.push(part);
            }
            checked += 1;
            if parts.join("/") == MUST_FIND {
                saw_must_find = true;
            }
            if !candidate.exists() {
                let line = text[..search].matches('\n').count() + 1;
                missing.push(format!(
                    "{}:{} names {} which is not there",
                    source.strip_prefix(crate_root).unwrap_or(source).display(),
                    line,
                    parts.join("/"),
                ));
            }
        }
    }

    // ---- Denominator, as a KNOWN ANSWER rather than a count. "nothing missing" has to be
    // distinguishable from "found nothing", and from a collector that stops at the first
    // comment inside a chain and so only ever builds a directory name that happens to exist.
    // The first version of this scan, written outside the tree, reported zero missing while
    // failing in exactly that way; what caught it was demanding a path it had to find.
    //
    // That path is the one this guard exists for, and its chain is comment-interrupted, so
    // requiring it also pins the trivia-skipping above.
    assert!(
        saw_must_find,
        "premise: the collector did not find {MUST_FIND} among the {checked} paths it \
         collected, so it is not reading chains the way this crate writes them"
    );

    assert!(
        missing.is_empty(),
        "{} of {checked} spelled-out source paths no longer name a file -- a path in a string \
         literal is invisible to a rename:\n  {}",
        missing.len(),
        missing.join("\n  "),
    );
}

/// A stub role source, so a test can put the node in any one of the three states by hand.
#[derive(Debug)]
struct FixedShardLeadership(ShardLeadership);

impl ShardLeadershipSource for FixedShardLeadership {
    fn shard_leadership(&self, _shard_id: ShardId) -> ShardLeadership {
        self.0
    }
}

/// One arm of the role guard: a fixture that genuinely compacts, run under one leadership state.
///
/// Returns (rounds, rounds that ran `compact_pages`, page refs relocated, bytes relocated,
/// rounds whose skip list names the role). The denominators are returned rather than folded in,
/// because the two halves of this guard fail in opposite directions and a single combined count
/// can read full for one while the other is zero.
fn run_compaction_rounds_under_role(
    role: Option<ShardLeadership>,
    batch: usize,
    keyspace: usize,
    rounds: usize,
) -> (usize, usize, usize, u64, usize) {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    if let Some(role) = role {
        runtime.set_shard_leadership_source(Arc::new(FixedShardLeadership(role)));
    }
    let options = StorageManagerOptions {
        compaction_space_utility_threshold_basis_points: 10_000,
        ..StorageManagerOptions::default()
    };
    let mut written = 0usize;
    let mut compacted_rounds = 0usize;
    let mut relocated_refs = 0usize;
    let mut relocated_bytes = 0u64;
    let mut role_skipped_rounds = 0usize;
    for _ in 0..rounds {
        let engine = runtime.engine();
        for index in 0..batch {
            // Overwrites a fixed key space, so earlier versions become dead blocks. An
            // insert-only load leaves nothing stale and compaction never fires, which would
            // make every number below a measurement of nothing.
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("role-{:08}", (written + index) % keyspace),
                    value: vec![b'v'; 96],
                },
            });
        }
        written += batch;
        runtime.engine().block_store().roll_slab_for_shard(1).unwrap();
        let report = runtime.run_storage_manager_once(1, options.clone());
        if report
            .executed_stages
            .iter()
            .any(|stage| stage == "reclaim_page_relocate")
        {
            compacted_rounds += 1;
        }
        if report
            .skipped_stages
            .iter()
            .any(|stage| stage == "reclaim_page_relocate_not_leading")
        {
            role_skipped_rounds += 1;
        }
        if let Some(compaction) = report.compaction_report.as_ref() {
            // compacted_objects carries the shard report rewritten_block_refs.
            relocated_refs += compaction.compacted_objects;
            relocated_bytes += compaction.relocated_bytes;
        }
    }
    (
        rounds,
        compacted_rounds,
        relocated_refs,
        relocated_bytes,
        role_skipped_rounds,
    )
}

/// A node that does not lead a shard must not rewrite that shard's live set.
///
/// THREE STATES, ASSERTED SEPARATELY, EACH WITH ITS OWN DENOMINATOR. A guard that only checks
/// the follower half cannot tell "skipped because this node follows" from "compaction never ran
/// in this fixture at all" -- both read as zero -- so the leading half is what makes the zero
/// mean something, and the unknown half is what stops the fix from being worse than the waste
/// it removes.
///
///   leading      -> compacts. The positive control.
///   not leading  -> skips, and SAYS why. The behaviour being bought.
///   unknown      -> compacts. The failure mode this change risks: the storage maintenance
///                   scheduler is constructed before consensus is, and on a standalone node
///                   consensus is never constructed at all. A check that read "I cannot tell"
///                   as "I am a follower" would switch block compaction off everywhere, which is
///                   far more damage than the waste.
///
/// Mutation-verified, one mutation per half:
///   * gate loses `leadership_permits_compaction`  -> the not-leading half fails (compacted 8/8).
///   * gate becomes an unconditional skip           -> the leading half fails (compacted 0/8).
///   * `is_known_not_leading` also matches Unknown  -> the unknown half fails (compacted 0/8).
#[test]
fn a_node_that_does_not_lead_a_shard_does_not_rewrite_its_live_set() {
    const BATCH: usize = 2_000;
    const ROUNDS: usize = 8;
    // Smaller than BATCH, so every round overwrites keys earlier rounds wrote.
    const KEYSPACE: usize = 500;

    // No source attached at all is the same state the scheduler sees before consensus exists.
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let bare = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    assert_eq!(
        bare.shard_leadership(1),
        ShardLeadership::Unknown,
        "a runtime with no leadership source must answer Unknown, never NotLeading"
    );

    let (leading_rounds, leading_compacted, leading_refs, leading_bytes, leading_role_skips) =
        run_compaction_rounds_under_role(Some(ShardLeadership::Leading), BATCH, KEYSPACE, ROUNDS);
    let (
        follower_rounds,
        follower_compacted,
        follower_refs,
        follower_bytes,
        follower_role_skips,
    ) = run_compaction_rounds_under_role(
        Some(ShardLeadership::NotLeading),
        BATCH,
        KEYSPACE,
        ROUNDS,
    );
    let (unknown_rounds, unknown_compacted, unknown_refs, unknown_bytes, unknown_role_skips) =
        run_compaction_rounds_under_role(None, BATCH, KEYSPACE, ROUNDS);

    eprintln!(
        "  leading      compacted={leading_compacted}/{leading_rounds} refs={leading_refs} \
         bytes={leading_bytes} role_skips={leading_role_skips}"
    );
    eprintln!(
        "  not_leading  compacted={follower_compacted}/{follower_rounds} refs={follower_refs} \
         bytes={follower_bytes} role_skips={follower_role_skips}"
    );
    eprintln!(
        "  unknown      compacted={unknown_compacted}/{unknown_rounds} refs={unknown_refs} \
         bytes={unknown_bytes} role_skips={unknown_role_skips}"
    );

    // HALF ONE: leading. Without this the follower's zero below is unattributable.
    assert!(
        leading_compacted > 0,
        "a leading node must still compact: ran {leading_compacted} of {leading_rounds} rounds"
    );
    assert!(
        leading_refs > 0 && leading_bytes > 0,
        "a leading node must relocate something: refs={leading_refs} bytes={leading_bytes} over \
         {leading_rounds} rounds"
    );
    assert_eq!(
        leading_role_skips, 0,
        "a leading node must never record the role skip: {leading_role_skips} of \
         {leading_rounds} rounds did"
    );

    // HALF TWO: not leading. Zero work, and a named reason for it.
    assert_eq!(
        follower_compacted, 0,
        "a node that does not lead must not compact: ran {follower_compacted} of \
         {follower_rounds} rounds"
    );
    assert_eq!(
        (follower_refs, follower_bytes),
        (0, 0),
        "a node that does not lead must relocate nothing: refs={follower_refs} \
         bytes={follower_bytes} over {follower_rounds} rounds"
    );
    assert_eq!(
        follower_role_skips, follower_rounds,
        "every round on a non-leading node must name the role as the skip reason: \
         {follower_role_skips} of {follower_rounds} did"
    );

    // HALF THREE: unknown. The state the scheduler is in before consensus exists, and the state
    // every standalone node stays in for ever.
    assert!(
        unknown_compacted > 0,
        "an UNKNOWN role must not disable compaction -- the scheduler starts before consensus \
         does, and a standalone node has none at all: ran {unknown_compacted} of \
         {unknown_rounds} rounds"
    );
    assert!(
        unknown_refs > 0 && unknown_bytes > 0,
        "an UNKNOWN role must still relocate: refs={unknown_refs} bytes={unknown_bytes} over \
         {unknown_rounds} rounds"
    );
    assert_eq!(
        unknown_role_skips, 0,
        "an UNKNOWN role must never record the role skip: {unknown_role_skips} of \
         {unknown_rounds} rounds did"
    );
}

/// What does a node that leads nothing throw away per round? Prints.
///
///   cargo test -p temporalstore-rust --lib what_a_follower_rewrites_per_round \
///       -- --ignored --nocapture --test-threads=1
///
/// Measured against TODAY's compaction, not the one that rewrote the whole live set every round:
/// since #1687 a round relocates only the blocks sitting on the slabs the reclaim plan picked, so
/// these are the post-fix numbers and they are still entirely wasted on a node whose clients
/// cannot see the layout.
///
/// MEASURED, 16-core WSL box, load average under 5 throughout, a 500-key live set overwritten
/// by 2,000 writes a round:
///
///     records   rounds   compacted   block refs   bytes relocated   bytes/round
///      8,000       4        4/4         2,000         216,000         54,000
///     80,000      40       40/40       20,000       2,160,000         54,000
///
/// The not-leading arm is the control and reads ZERO on every column at both scales, over
/// denominators of 4 and 40 rounds; without it a zero here would be indistinguishable from a
/// fixture that never generated compaction pressure.
///
/// READ THE THIRD COLUMN FIRST. Compaction fired in EVERY round of both runs, on a shard whose
/// only activity is overwriting the same 500 keys. Since #1687 a round is bounded by the live
/// blocks on the slabs the reclaim plan picked, so its cost is flat in the record count -- but
/// it recurs for ever, once per scheduler tick, and at the shipped thirty-second interval that
/// is 54 KB relocated and 500 blocks rewritten per shard per tick, about 155 MB a day per idle
/// shard, plus the index record each round persists. None of it is visible to a client of a
/// node that leads nothing.
#[test]
#[ignore]
fn what_a_follower_rewrites_per_round() {
    const BATCH: usize = 2_000;

    // TWO AXES, because one of them alone says the wrong thing.
    //
    // A fixed live set shows the RECURRENCE: the round costs the same every thirty seconds for
    // ever, on a shard nobody is even writing to unusually hard. Growing the record count under
    // a fixed live set does NOT make a round more expensive, and a table that only did that
    // would suggest the waste is bounded -- it is not, it is unbounded in TIME.
    //
    // A live set proportional to the shard shows the other half: what one round costs is the
    // live set sitting on the slabs the reclaim plan picked, so a bigger shard pays more PER
    // ROUND as well as for ever.
    const KEYSPACE: usize = 500;

    eprintln!(
        "  records  role         rounds  compacted  page_refs  relocated_bytes  bytes_per_round"
    );
    for rounds in [4usize, 40usize] {
        let records = BATCH * rounds;
        for (label, role) in [
            ("leading", Some(ShardLeadership::Leading)),
            ("not_leading", Some(ShardLeadership::NotLeading)),
        ] {
            let (denominator, compacted, refs, bytes, _) =
                run_compaction_rounds_under_role(role, BATCH, KEYSPACE, rounds);
            let per_round = if denominator == 0 {
                0
            } else {
                bytes / denominator as u64
            };
            eprintln!(
                "  {records:>7}  {label:<11}  {denominator:>6}  {compacted:>9}  {refs:>9}  \
                 {bytes:>15}  {per_round:>15}"
            );
        }
    }
}

/// RECLAIM MUST NOT RUN AGAINST A HALF-REPLAYED INDEX.
///
/// run_storage_manager_cycle refuses to run while a shard is recovering, and its own comment
/// says why: the cycle mutates shard state, and a reclaim round interleaved with an in-flight
/// WAL replay observes a half-reconstructed index and can reclaim something still live.
///
/// run_gc_inner -- the reclaim that BOTH the periodic storage-manager loop and the operator
/// reclaim RPC actually run -- had no such check, and a recovering shard reaches both callers.
/// load_shard_with publishes the shard into the shards map BEFORE it replays the WAL, and
/// loaded_shard_ids() reads that map without consulting the recovery flag.
///
/// The sharpest exposure is the LOG, not the slabs. run_gc_inner also reclaims the write-ahead
/// log, and a shard that has never dumped gets an UNPROVEN durable anchor whose through_sequence
/// is u64::MAX -- no clamp at all. So a reclaim taken during the recovery window deletes the
/// very records replay has not applied yet. Slabs at least have quarantine to be restored from;
/// the log has nothing.
///
/// async_storage is what makes the served index genuinely partial: the write lands in the WAL
/// and block/index materialization is deferred to replay, so the index on disk does not contain
/// these records at all.
///
/// The halves are asserted SEPARATELY -- what the reclaim removed, and what survived -- because
/// a test that only counted survivors would pass if the round had removed nothing for an
/// unrelated reason, and a total can pass when two errors cancel.
#[test]
fn reclaim_is_refused_while_the_shard_is_recovering() {
    const RECORDS: usize = 32;

    let dir = tempfile::tempdir().unwrap();
    let block_dir = dir.path().join("blocks");
    let index_dir = dir.path().join("indexes");

    let engine = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.path().join("cache-a"),
        &block_dir,
        &index_dir,
    );
    engine.load_shard(1);
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: 1,
                config: crate::control::Config {
                    version: 2,
                    async_storage: true,
                    ..crate::control::Config::default()
                },
            })
            .ok
    );
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("recovery-{index:03}"),
                value: format!("value-{index:03}").into_bytes(),
            },
        });
        assert!(response.status.ok, "write {index} failed: {response:?}");
    }
    engine.write_ahead_log_store().flush(1).expect("persist the async tail");
    let wal_writes = engine.write_ahead_log_store().stats(1).last_sequence;
    let block_writes = engine.block_store().stats().writes;
    assert_eq!(
        block_writes, 0,
        "NON-VACUITY: async_storage must defer every block write, so the served index cannot already hold these records; block_writes={block_writes}"
    );
    assert!(
        wal_writes >= RECORDS as u64,
        "NON-VACUITY: all {RECORDS} records must be in the log; wal_writes={wal_writes}"
    );
    drop(engine);

    let restarted = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.path().join("cache-b"),
        &block_dir,
        &index_dir,
    );
    let watermark = restarted.test_publish_recovering_shard(1);
    let last_sequence = restarted.write_ahead_log_store().stats(1).last_sequence;
    assert!(
        last_sequence > 0,
        "NON-VACUITY: the log must hold something to reclaim; last_sequence={last_sequence}"
    );

    let cycle = restarted.run_storage_manager_cycle(StorageManagerCycleRequest {
        shard_id: 1,
        enable_wal_reclaim: true,
        enable_block_reclaim: true,
        ..StorageManagerCycleRequest::default()
    });
    assert!(
        !cycle.completed,
        "CONTROL: the guarded cycle must refuse while the shard is recovering: {cycle:?}"
    );

    let runtime = DataNodeRuntime::new(
        restarted.clone(),
        DataNodeRuntimeOptions {
            worker_threads: 1,
            max_queue_depth: 8,
            max_background_queue_depth: 8,
        },
    );
    let periodic = runtime.run_wal_reclaim_slot_for_test(1, &StorageManagerOptions::default());
    assert_eq!(periodic.skipped_stages, ["shard_recovering"]);
    assert!(periodic.executed_stages.is_empty());
    assert!(!periodic.wal_reclaim_round.dumped);
    assert_eq!(periodic.wal_reclaim_round.moved_blocks, 0);
    assert!(periodic.lifecycle_report.is_none());
    let submitted = runtime.submit_gc(
        GcRequest {
            shard_id: 1,
            retain_wal_from_sequence: Some(last_sequence.saturating_add(1)),
            retain_index_log_from_sequence: None,
            retain_block_slabs_from_id: Some(u64::MAX),
            block_gc_delayed_destroy: false,
            block_gc_invalidate_removed_slabs_only: false,
            block_gc_max_destroy_slabs_per_round: 0,
            block_gc_max_destroy_physical_bytes_per_round: 0,
            block_gc_min_slab_garbage_basis_points: 0,
            block_gc_shared_store_cursors: Vec::new(),
            block_gc_raft_snapshot_refs: Vec::new(),
            block_gc_checkpoint_floor_slab_id: None,
            block_gc_raft_install_floor_slab_id: None,
            block_gc_max_scan_slabs_per_round: 0,
            block_gc_scan_after_slab_id: None,
            include_lifecycle_plan: false,
        },
        RequestController { timeout_ms: 5_000 },
    );
    let finished = wait_for_job(&runtime, submitted.job_id);
    let Some(DataNodeTaskOutput::Gc(output)) = finished.output else {
        panic!("expected gc output");
    };
    println!(
        "MEASURED-RECLAIM status_ok={} wal_records_removed={} block_slabs_removed={} last_sequence={last_sequence}",
        output.status.ok, output.wal_records_removed, output.block_slabs_removed
    );

    // HALF ONE, asserted BEFORE recovery is finished. What did the reclaim take? Checked here
    // so the first failure is a NUMBER rather than a panic out of replay: with the log already
    // holed, finishing recovery aborts with a replay-hole status and the count below would never
    // be reported.
    assert_eq!(
        output.wal_records_removed, 0,
        "a reclaim ran during replay and deleted {} log records that replay had not applied yet",
        output.wal_records_removed
    );
    assert_eq!(
        output.block_slabs_removed, 0,
        "a reclaim ran during replay and destroyed {} slabs",
        output.block_slabs_removed
    );

    restarted.test_finish_recovery(1, watermark);
    let mut readable = 0usize;
    for index in 0..RECORDS {
        let response = restarted.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet {
                key: format!("recovery-{index:03}"),
            },
        });
        if let CommandResponse::Bytes { value: Some(value) } = response.response {
            if value == format!("value-{index:03}").into_bytes() {
                readable += 1;
            }
        }
    }
    println!("MEASURED-SURVIVORS records_written={RECORDS} records_readable={readable}");

    assert_eq!(
        readable, RECORDS,
        "only {readable} of {RECORDS} records survived a reclaim taken during replay"
    );
}

/// THE DATA NODE'S MAINTENANCE ROUND DOES NOT READ THE LOGS EITHER.
///
/// There are TWO pressure snapshots, not one. The engine's cycle takes one and this runtime takes
/// its own, and both used to reach `storage_log_compatibility_report` -- whose `wal_records` and
/// `index_log_records` are each a `record_count()`, a walk of the whole log that decodes every
/// record in it -- to read two byte figures out of it.
///
/// A guard covering one of two live copies lets the other keep the cost, so this is the same
/// assertion as `a_round_no_longer_decodes_both_logs_end_to_end` made against the copy that test
/// cannot reach: that one drives `TemporalEngine::run_storage_manager_cycle`, this one drives
/// `DataNodeRuntime::storage_manager_pressure_snapshot`, and only reverting BOTH call sites is
/// invisible to both.
///
/// `bytes_read` is incremented inside `scan_collect`, the one walk every scan of the log shares,
/// so a reader added to either log cannot avoid moving it. The store handles are cloned before the
/// engine is moved into the runtime, and `raw_stats` is the accessor that does not itself scan.
#[test]
fn the_data_node_pressure_snapshot_does_not_read_either_log() {
    const RECORDS: usize = 2_000;
    const VALUE_BYTES: usize = 512;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);

    // Incompressible, one log record per object. A repeated byte compresses to almost nothing, so
    // a corpus built from one puts a fraction of the log on disk that its record count implies and
    // the planted control below would have nothing to recover.
    let mut state = 0x2545_F491_4F6C_DD1D_u64;
    for index in 0..RECORDS {
        let value = (0..VALUE_BYTES)
            .map(|_| {
                state ^= state >> 12;
                state ^= state << 25;
                state ^= state >> 27;
                state.wrapping_mul(0x2545_F491_4F6C_DD1D) as u8
            })
            .collect::<Vec<u8>>();
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("pressure-{index:06}"),
                value,
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }

    // Cloned handles onto the same logs: the engine itself is about to move into the runtime.
    let wal = engine.write_ahead_log_store();
    let index_log = engine.index_log_store();

    // THE INSTRUMENT'S OWN CONTROL. Reading it twice, with nothing between, must not move it.
    assert_eq!(
        wal.raw_stats(1).bytes_read,
        wal.raw_stats(1).bytes_read,
        "reading the byte counter moved it, so every delta below is this accessor's own work"
    );

    // PLANTED, AND RECOVERED. A deliberate whole-log count must move the counter by about the
    // log's size, or a zero below would be a counter that has stopped rather than a walk that has
    // gone.
    let log_bytes = wal.stats(1).bytes_written;
    let before = wal.raw_stats(1).bytes_read;
    let counted = wal.record_count(1).expect("record count");
    let planted = wal.raw_stats(1).bytes_read - before;
    assert!(
        counted >= RECORDS,
        "{RECORDS} objects written one log record each, and the log counted {counted}"
    );
    assert!(
        planted >= log_bytes / 2,
        "a deliberate whole-log count moved the counter by {planted} against {log_bytes} bytes \
         written. The counter is not counting the walk, so the zero below would mean nothing"
    );

    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let options = StorageManagerOptions::default();

    let wal_before = wal.raw_stats(1).bytes_read;
    let index_before = index_log.stats(1).bytes_read;
    let (pressure, _plan) = runtime.storage_manager_pressure_snapshot(1, &options);
    let wal_read = wal.raw_stats(1).bytes_read - wal_before;
    let index_read = index_log.stats(1).bytes_read - index_before;

    println!(
        "  {RECORDS} records, {log_bytes} B of log: a deliberate count read {planted} B; the \
         pressure snapshot read {wal_read} B of log and {index_read} B of index log"
    );

    // THE DENOMINATOR. A snapshot that computed nothing reads nothing, and would satisfy the
    // result below without the result meaning anything.
    assert!(
        pressure.undumped_wal_records >= 1,
        "the snapshot reports {} undumped log records, so it did not survey this shard and the \
         zeros below are about nothing",
        pressure.undumped_wal_records
    );

    // THE RESULT.
    assert_eq!(
        wal_read, 0,
        "the data node's pressure snapshot decoded {wal_read} bytes of the write-ahead log. It is \
         supposed to answer from `stats()` -- piece headers and accumulated counters -- and never \
         from the records"
    );
    assert_eq!(
        index_read, 0,
        "the data node's pressure snapshot decoded {index_read} bytes of the index log"
    );
}

/// The block-GC bounds reach the loop a server actually starts.
///
/// `StorageManagerCycleRequest` has carried three of them -- a slab count, a physical-byte
/// ceiling and a garbage floor -- and `run_storage_manager_cycle` passes all three into
/// `BlockStoreGcPolicy`. That pipeline runs on an inbound `TaskRequest::StorageManager`. The
/// PERIODIC loop (`start_storage_manager_scheduler_for_all_shards` -> `run_storage_manager_once`)
/// builds a `GcRequest` instead, and `GcRequest` had no field for any of the three, so the stage
/// called `gc_slabs_before_with_live_refs` and its delayed-destroy sibling -- the entries that
/// take no policy at all. On the loop the block-GC stage therefore destroyed every eligible slab
/// on every round at every setting, and the `skipped_by_budget_*` figures the plan publishes
/// could not be anything but zero.
///
/// Measured rather than reasoned about: with a slab budget of one, a round holding N >= 2
/// collectable slabs removes exactly one and leaves the rest. The unbounded arm that follows
/// removes what the bounded rounds left, which is what says their counts of one were a bound and
/// not the whole supply.
#[test]
fn the_block_gc_budget_reaches_the_periodic_loop() {
    const BATCH: usize = 400;
    const ROUNDS: usize = 6;
    const KEYSPACE: usize = 100;

    // One fixture builder, called twice, so the two arms differ in the BUDGET and nothing else.
    // Repeated physical writes over a small keyspace, with an explicit owner roll after each
    // completed seed round. The next batch overwrites all live references on that sealed slab.
    // This creates the supply independently of the store size threshold and Dump page policy.
    // Block GC stays off while seeding so that the supply accumulates.
    let seeded = || {
        let _physical = crate::engine::value_once_in_test(false);
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        let seed_options = StorageManagerOptions {
            enable_block_gc: false,
            ..StorageManagerOptions::default()
        };
        let mut written = 0usize;
        for round in 0..ROUNDS {
            let engine = runtime.engine();
            for index in 0..BATCH {
                let response = engine.execute_durable(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("budget-{:06}", (written + index) % KEYSPACE),
                        value: vec![b'a' + round as u8; 96],
                    },
                });
                assert!(response.status.ok, "{:?}", response.status);
            }
            written += BATCH;
            let report = runtime.run_storage_manager_once(1, seed_options.clone());
            assert!(report.status.ok, "{:?}", report.status);
            let live = engine.live_block_slab_ids_all_shards();
            assert!(!live.is_empty(), "physical seed has no live slabs");
            assert!(live.iter().all(|id| !crate::wal_record::is_wal_resident(*id)),
                "the budget control needs physical slabs, not log-resident values");
            let roll = engine.block_store().roll_slab_for_shard(1)
                .expect("seal the actual shard writer between overwrite batches");
            assert_ne!(roll.previous_block_slab_id, roll.new_block_slab_id);
        }
        runtime
    };

    let removed_in_one_round = |budget: usize| -> (usize, Vec<String>) {
        let runtime = seeded();
        let report = runtime.run_storage_manager_once(
            1,
            StorageManagerOptions {
                block_gc_max_destroy_slabs_per_round: budget,
                ..StorageManagerOptions::default()
            },
        );
        let removed = report
            .gc_report
            .as_ref()
            .map(|gc| gc.block_slabs_removed)
            .unwrap_or(0);
        (removed, report.executed_stages.clone())
    };

    // THE DENOMINATOR, on a fresh fixture: how many slabs are collectable with nothing in the
    // way. A budget of one cannot be told from no budget against a supply of one.
    let runtime = seeded();
    let engine = runtime.engine();
    let live = engine.live_block_slab_ids_all_shards();
    let plan = engine
        .block_store()
        .gc_policy_plan(
            u64::MAX,
            live.iter().copied(),
            &crate::block_store::BlockStoreGcPolicy {
                max_scan_slabs: 0,
                scan_after_slab_id: None,
                max_destroy_slabs: 0,
                max_destroy_physical_bytes: 0,
                max_utility_score: None,
                min_age_ms: None,
                min_slab_garbage_basis_points: None,
            },
        )
        .expect("an unbounded plan");
    let collectable = plan.selected_block_slab_ids.len();
    eprintln!("  collectable with no retention floor and no budget: {collectable}");
    assert!(
        collectable >= 2,
        "only {collectable} collectable slab(s) in the fixture, so no budget could be \
         distinguished from another: candidates={} selected={:?}",
        plan.candidate_count,
        plan.selected_block_slab_ids
    );
    drop(runtime);

    // THE TWO ARMS. Same fixture, same single round, only the budget differs.
    let (bounded, bounded_stages) = removed_in_one_round(1);
    let (unbounded, unbounded_stages) = removed_in_one_round(0);
    eprintln!("  one round at a budget of 1 removed {bounded}; at 0 (no bound) removed {unbounded}");

    for (label, stages) in [("bounded", &bounded_stages), ("unbounded", &unbounded_stages)] {
        assert!(
            stages.iter().any(|stage| stage == "reclaim_page"),
            "the {label} arm did not run the block-GC stage, so nothing here is about its \
             budget: executed {stages:?}"
        );
    }

    assert_eq!(
        bounded, 1,
        "a round bounded at one slab removed {bounded}, so the bound is not being applied"
    );

    // THE DISCRIMINATING ASSERTION, and the one the first version of this test lacked. It ran
    // three rounds against ONE fixture and read "1 removed" as the budget biting; the unbounded
    // round removed 1 as well, because the stage's retention floor was then a MIN over the
    // non-manifest-pinned stale slabs plus one, which admits a single slab however many are
    // collectable -- so the assertion above would have held with the budget unread. Varying ONLY
    // the budget is what makes the difference attributable to it, and the floor being a `max` is
    // what leaves a difference to attribute.
    assert!(
        unbounded > bounded,
        "an unbounded round removed {unbounded} and a round bounded at one slab removed \
         {bounded}, out of {collectable} collectable slabs. Equal counts mean the budget is NOT \
         what limited the bounded round -- the stage's retention floor is -- and this test would \
         pass with the budget unread. Either the floor needs widening before a per-round slab \
         budget can bind on this path, or the fixture does not present the stage with more than \
         one candidate per round."
    );
}

/// The all-shards scheduler throws each round's report away, so what a round declined or how long
/// it took reached nobody on a shipped server. The runtime keeps the sums: skipped stages, time
/// in rounds (total and longest) and rounds that outlasted the interval.
#[test]
fn the_runtime_counts_skipped_stages_round_time_and_overruns_across_rounds() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for index in 0..32 {
        assert!(engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("counted-{index:03}"),
                value: vec![b'v'; 64],
            },
        }).status.ok);
    }
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let before = runtime.stats();
    assert_eq!(before.storage_manager_stage_skips, 0);
    assert_eq!(before.storage_manager_round_us_total, 0);

    let mut skipped = 0u64;
    let mut slowest_us = 0u64;
    for _ in 0..3 {
        let report = runtime.run_storage_manager_once(1, StorageManagerOptions::default());
        skipped += report.skipped_stages.len() as u64;
        slowest_us = slowest_us.max(report.duration_us);
    }
    let stats = runtime.stats();
    assert!(skipped > 0, "a quiet shard must decline some stage, or this test says nothing");
    assert_eq!(stats.storage_manager_stage_skips, skipped);
    assert!(stats.storage_manager_round_us_total > 0);
    assert!(stats.storage_manager_round_us_max >= slowest_us.min(1));
    assert!(stats.storage_manager_round_us_max <= stats.storage_manager_round_us_total);
    assert_eq!(stats.storage_manager_failed_rounds, 0, "a clean round is not a failed one");
    // Per-stage time: every stage a round executed is counted once per round, and the sum of
    // the stage times cannot exceed the time in rounds.
    let prepare = stats
        .storage_manager_stage_timing
        .get("prepare")
        .expect("the default options run prepare every round");
    assert_eq!(prepare.rounds_executed, 3);
    // TOP-LEVEL ROWS ONLY. A row whose name carries a `.` -- `pressure_snapshot.plan`,
    // `reclaim_page.store_gc` -- is a BREAKDOWN of the stage before the dot, not time spent
    // beside it. Summing both counts those microseconds twice and can exceed the round, which
    // says nothing about the loop and everything about adding the two kinds of row together.
    let staged_us: u64 = stats
        .storage_manager_stage_timing
        .iter()
        .filter(|(stage, _)| !stage.contains('.'))
        .map(|(_, timing)| timing.total_us)
        .sum();
    assert!(
        staged_us <= stats.storage_manager_round_us_total,
        "the top-level stages sum to {staged_us} us against {} us of round time",
        stats.storage_manager_round_us_total
    );

    // A round that fits in its interval is not an overrun; one that outlasts it is.
    let interval = std::time::Duration::from_millis(30);
    runtime.note_round_overrun(std::time::Duration::from_millis(29), interval);
    assert_eq!(runtime.stats().storage_manager_overrun_rounds, 0);
    runtime.note_round_overrun(std::time::Duration::from_millis(31), interval);
    runtime.note_round_overrun(std::time::Duration::from_secs(52), interval);
    assert_eq!(runtime.stats().storage_manager_overrun_rounds, 2);
}

/// The index stage does not dump on every round: a round under the byte gate and under the
/// index-log floor writes no manifest.
///
/// Every dump embeds the whole shard index, so a dump per round wrote bytes per operation that
/// grew with the key count (measured 220 KB per dump at the start of a 60,000-SET run, 1.5 MB at
/// the end, 46% of all bytes written). The stage is gated like the WAL stage and forced only by an
/// index log past its floor.
///
/// Planted fault: restoring `min_undumped_wal_records: 0, min_undumped_wal_bytes: 0` in the
/// `reclaim_index` request makes the first round dump and this fail.
#[test]
fn the_index_stage_below_the_gate_and_the_floor_writes_no_manifest() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    assert_eq!(runtime.engine().latest_bucket_dump_image_bytes(1), 0);
    for round in 0..4usize {
        for index in 0..200usize {
            runtime.engine().execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("gated-{:04}", round * 200 + index),
                    value: vec![b'v'; 64],
                },
            });
        }
        runtime.run_storage_manager_once(1, StorageManagerOptions::default());
    }
    let manifests = runtime.engine().list_bucket_dump_manifests(1);
    assert!(
        manifests.is_empty(),
        "{} manifest(s) written by rounds that were under the byte gate and the log floor",
        manifests.len()
    );
    assert_eq!(runtime.engine().latest_bucket_dump_image_bytes(1), 0);
}

/// A met byte gate emits capped bucket images in the Index, not a whole-shard manifest.
#[test]
fn the_index_stage_dumps_once_the_byte_gate_is_met_and_reports_the_image() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    for index in 0..300usize {
        let response = runtime.engine().execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("gate-met-{index:04}"),
                value: vec![b'v'; 64],
            },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
    let options = StorageManagerOptions {
        min_undumped_wal_bytes: 1,
        ..StorageManagerOptions::default()
    };
    let before = runtime.engine().index_log_store().last_sequence_unflushed(1);
    let report = runtime.run_storage_manager_once(1, options.clone());
    assert!(report.status.ok, "{:?}", report.status);
    assert!(report.wal_reclaim_round.dumped, "the met gate did not complete a Dump");
    let expected: std::collections::BTreeSet<_> = report.lifecycle_report.as_ref()
        .expect("the completed Dump has a lifecycle report").plan.selected_dump_buckets
        .iter().copied().collect();
    assert_eq!(expected.len(), options.max_dump_buckets_per_round);
    let mut actual = std::collections::BTreeSet::new();
    let mut payload_bytes = 0usize;
    runtime.engine().index_log_store().for_each_bucket_dump_record(1, |record| {
        if record.sequence <= before { return; }
        assert_eq!(record.shard_id, 1);
        assert!(record.applied_wal_sequence.is_none());
        assert!(actual.insert(record.routing_bucket), "a selected bucket was emitted twice");
        assert_eq!(record.items.len(), 1);
        let item = &record.items[0];
        let key: &str = item.object_key.as_ref();
        let ordinal: usize = key.strip_prefix("gate-met-").expect("the seeded key").parse().unwrap();
        assert!(ordinal < 300);
        assert_eq!(key, format!("gate-met-{ordinal:04}"));
        assert_eq!(item.model_id, "string");
        assert_eq!(item.routing_bucket, record.routing_bucket);
        assert_eq!(record.routing_bucket, runtime.engine().routing_bucket_for_key(1, key));
        assert!(!item.deleted);
        assert!(item.entry.as_ref().is_some_and(|entry| entry.length() > 0));
        assert_eq!(record.key_states, vec![serde_json::json!({"key":key})]);
        payload_bytes += crate::index_log::encode_index_payload(&record).unwrap().len();
    }).expect("read the actual completing bucket records");
    assert_eq!(actual, expected);
    assert!(payload_bytes > 0);
    assert!(runtime.engine().list_bucket_dump_manifests(1).is_empty());
    assert_eq!(runtime.engine().latest_bucket_dump_image_bytes(1), 0);
}

/// A reopen after gated rounds replays only what the gate allowed to stay undumped, and loses
/// nothing.
///
/// Two arms over the same writes. Under a gate no round crosses, nothing is dumped, so the whole
/// write-ahead log is the replay and it is bounded by the gate by construction: this arm pins
/// that the stage did not truncate a log no dump covers. Under a gate every round crosses, a dump
/// covers the log and the reclaim truncates it, so the replay is a fraction of the writes. BOTH
/// arms must reopen with every key readable: the log is never cut past what a dump covers.
///
/// Planted fault: truncating the write-ahead log without a covering dump loses keys in the first
/// arm; restoring the always-dump request makes the first arm's log shrink and its assertion fail.
#[test]
fn a_reopen_after_gated_rounds_replays_only_the_gated_bytes_and_loses_nothing() {
    const KEYS: usize = 600;
    const ROUNDS: usize = 4;
    // Overwrites, so records genuinely become garbage and the index log has something to reclaim.
    const SPACE: usize = 100;

    fn run(gate_bytes: u64) -> (usize, usize, usize, usize, usize) {
        let dir = tempfile::tempdir().unwrap();
        let open = || {
            let engine = TemporalEngine::with_local_dirs(
                16 * 1024 * 1024,
                dir.path().join("cache"),
                dir.path().join("blocks"),
                dir.path().join("indexes"),
            );
            let response = engine.load_shard_with(crate::control::LoadShardRequest {
                shard_id: 1,
                table_name: "reopen-gated".to_string(),
                shard_uri: "local://reopen-gated/1".to_string(),
                start_routing_bucket: 0,
                end_routing_bucket: u32::MAX,
                readonly: false,
                load_version: 1,
                local_node_id: Some(1),
            });
            assert!(response.status.ok, "load shard 1: {:?}", response.status);
            engine
        };
        let wal_records;
        let index_records;
        let dump_records;
        let sealed_pieces;
        {
            let runtime = DataNodeRuntime::new_without_workers_with_options(
                open(),
                DataNodeRuntimeOptions {
                    worker_threads: 0,
                    max_queue_depth: 4,
                    max_background_queue_depth: 2,
                },
            );
            let options = StorageManagerOptions {
                min_undumped_wal_bytes: gate_bytes,
                ..StorageManagerOptions::default()
            };
            for round in 0..ROUNDS {
                for index in 0..KEYS / ROUNDS {
                    let response = runtime.engine().execute(ExecuteRequest {
                        shard_id: 1,
                        command: Command::StringSet {
                            key: format!("reopen-{:05}", (round * (KEYS / ROUNDS) + index) % SPACE),
                            value: vec![b'v'; 64],
                        },
                    });
                    assert!(response.status.ok, "write: {:?}", response.status);
                }
                let before_index = runtime.engine().index_log_store()
                    .scan(1, 0, u64::MAX, u64::MAX).expect("read the small Index prefix");
                let report = runtime.run_storage_manager_once(1, options.clone());
                assert!(report.status.ok, "{:?}", report.status);
                let after_index = runtime.engine().index_log_store()
                    .scan(1, 0, u64::MAX, u64::MAX).expect("read the Index after the round");
                assert!(after_index.starts_with(&before_index),
                    "a round changed existing Index bytes below the independent GC gate");
            }
            // A TAIL WRITTEN AFTER THE LAST ROUND, so pieces seal ABOVE the last dump: no round may
            // drop them, and the reopen has to replay across them. Without it every sealed piece
            // the rounds produced sits below a dump and is gone, and the reopen replays the active
            // piece alone -- which is what a lone active piece would have tested before.
            for index in 0..600 {
                let response = runtime.engine().execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("reopen-{:05}", index % SPACE),
                        value: vec![b'v'; 64],
                    },
                });
                assert!(response.status.ok, "tail write: {:?}", response.status);
            }
            wal_records = runtime
                .engine()
                .write_ahead_log_store()
                .scan(1, 0, u64::MAX, u64::MAX)
                .map(|records| records.len())
                .unwrap_or(0);
            index_records = runtime
                .engine()
                .index_log_store()
                .scan(1, 0, u64::MAX, u64::MAX)
                .map(|records| records.len())
                .unwrap_or(0);
            let mut count = 0usize;
            runtime.engine().index_log_store().for_each_bucket_dump_record(1, |_| count += 1)
                .expect("count the retained completing records");
            dump_records = count;
            assert!(runtime.engine().list_bucket_dump_manifests(1).is_empty());
            sealed_pieces = runtime
                .engine()
                .write_ahead_log_store()
                .sealed_piece_last_sequences_for_test(1)
                .len();
        }
        let reopened = open();
        let mut readable = 0usize;
        for index in 0..SPACE {
            let response = reopened.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: format!("reopen-{index:05}"),
                },
            });
            assert!(response.status.ok, "cold read {index}: {:?}", response.status);
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![b'v'; 64]) },
                "cold read {index} returned the wrong value");
            readable += 1;
        }
        (wal_records, readable, index_records, dump_records, sealed_pieces)
    }

    // SMALL PIECES, so the gated rounds have sealed pieces to drop. The periodic pass drops only
    // whole sealed pieces and never rewrites the active one; at the shipped 256 KiB roll these 600
    // records sit in the active piece alone and no round may take any of them.
    crate::wal::set_wal_segment_bytes_for_test(Some(4 * 1024));
    let (ungated_wal, ungated_readable, ungated_index, ungated_dumps, _) = run(u64::MAX);
    let (gated_wal, gated_readable, gated_index, gated_dumps, gated_sealed) = run(1);
    crate::wal::set_wal_segment_bytes_for_test(None);
    // The tail sealed pieces above the last dump, which the rounds may not drop: with one kept
    // beside the active piece, the reopen replays across more than one piece.
    assert!(
        gated_sealed >= 1,
        "no sealed piece is left above the last dump, so the reopen replayed the active piece alone"
    );
    eprintln!("ungated wal={ungated_wal} index={ungated_index} dumps={ungated_dumps}; gated wal={gated_wal} index={gated_index} dumps={gated_dumps}");
    assert_eq!(ungated_readable, SPACE, "a reopen lost keys under a gate no round crossed");
    assert_eq!(gated_readable, SPACE, "a reopen lost keys under a gate every round crossed");
    assert!(
        ungated_wal >= SPACE,
        "the log was cut to {ungated_wal} records with no dump covering it (live keys {SPACE})"
    );
    assert!(
        gated_wal < ungated_wal,
        "a dump covered the log and it was not reclaimed ({gated_wal} against {ungated_wal})"
    );
    // Publishing a dump does not bypass the independent 1 MiB index-GC gate.
    assert_eq!(ungated_dumps, 0, "a completing record was written below the gate");
    assert!(gated_dumps >= 1, "the gate was crossed and no completing record was written");
    assert!(gated_index >= ungated_index + gated_dumps,
        "the completing records did not add to the retained original Index prefix");
}

/// A shard that is still replaying its log gets no round from the periodic loop: the plan, the
/// dump, compaction and the index-log truncation all read an index the replay has not finished
/// building. Once the replay ends the same shard gets a normal round.
#[test]
fn the_loop_runs_no_stage_on_a_shard_that_is_still_replaying() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for index in 0..16 {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("replaying-{index:02}"),
                value: vec![b'v'; 32],
            },
        });
        assert!(response.status.ok);
    }
    let watermark = engine.test_publish_recovering_shard(1);
    assert!(engine.shard_is_recovering(1), "the fixture must park the shard mid-recovery");
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let declined = runtime.run_storage_manager_once(1, StorageManagerOptions::default());
    assert!(
        declined.executed_stages.is_empty(),
        "a recovering shard ran stages: {:?}",
        declined.executed_stages
    );
    assert_eq!(declined.skipped_stages, vec!["shard_recovering".to_string()]);
    assert!(declined.status.ok, "declining a round is not a failed round");
    assert_eq!(runtime.stats().storage_manager_failed_rounds, 0);
    assert_eq!(runtime.stats().storage_manager_stage_skips, 1);

    runtime.inner.engine.test_finish_recovery(1, watermark);
    let ran = runtime.run_storage_manager_once(1, StorageManagerOptions::default());
    assert!(
        ran.executed_stages.iter().any(|stage| stage == "prepare"),
        "after recovery the same shard must get a normal round: {:?}",
        ran.executed_stages
    );
}

/// A shard that was parked mid-recovery and then finishes recovery has its due keys removed by its
/// own next round.
///
/// The expire stage sweeps only the shard whose round it is, and a recovering shard's round is
/// declined, so for as long as a shard is parked nothing sweeps it. This pins that the declined
/// round strands nothing: the key written before the park is due after recovery, the declined round
/// removes nothing, and the shard's own next round removes it.
#[test]
fn a_shard_that_finishes_recovery_has_its_due_keys_removed_by_its_own_next_round() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSetEx {
            key: "due-after-recovery".to_string(),
            value: vec![b'v'; 32],
            ttl_ms: 2000,
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
    // Recovery reads committed records, not this engine's pending append buffer.
    let wal = engine.write_ahead_log_store();
    let flushed = wal.flush(1).expect("commit the TTL seed before recovery");
    let (records, truncated) = wal.scan_bounded(1, 0, u64::MAX, u64::MAX)
        .expect("read the committed TTL seed");
    assert!(!truncated);
    assert_eq!(records.len(), 1, "the recovery fixture needs one persisted TTL write");
    let record = crate::wal::decode_wal_line(&records[0].1).expect("decode the TTL seed");
    assert_eq!(record.sequence, flushed.last_sequence);
    assert_eq!(record.shard_id, 1);
    assert!(record.outcomes.iter().any(|item| {
        item.object_key == "due-after-recovery" && item.ttl.is_some()
    }), "the persisted seed must carry its TTL");
    let watermark = engine.test_publish_recovering_shard(1);
    assert!(engine.shard_is_recovering(1), "the fixture must park the shard mid-recovery");
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let declined = runtime.run_storage_manager_once(1, StorageManagerOptions::default());
    assert!(declined.executed_stages.is_empty(), "{:?}", declined.executed_stages);
    assert_eq!(declined.expired_records_removed, 0);

    runtime.inner.engine.test_finish_recovery(1, watermark);
    let recovered = runtime.inner.engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet { key: "due-after-recovery".to_string() },
    });
    assert!(recovered.status.ok, "{:?}", recovered.status);
    assert_eq!(recovered.response, CommandResponse::Bytes { value: Some(vec![b'v'; 32]) },
        "recovery must restore the TTL seed before expiry is exercised");
    std::thread::sleep(std::time::Duration::from_millis(2200));
    let own = runtime.run_storage_manager_once(1, StorageManagerOptions::default());
    assert_eq!(
        own.expired_records_removed, 1,
        "the shard's own round after recovery did not remove its due key"
    );
}

#[test]
fn pressure_phase_counts_are_published_only_with_completed_rounds() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2,
        },
    );
    let options = StorageManagerOptions::default();
    let phases = ["plan", "cache", "resident_bytes", "log_pressure", "queue_lock"];
    runtime.storage_manager_pressure_snapshot(1, &options);
    let before = runtime.stats();
    assert_eq!(before.storage_manager_loops, 0);
    assert!(!before.storage_manager_stage_timing.keys().any(|key| key.starts_with("pressure_snapshot.")));
    for expected in 1..=2 {
        runtime.run_storage_manager_once(1, options.clone());
        let completed = runtime.stats();
        assert_eq!(completed.storage_manager_loops, expected);
        for phase in phases {
            assert_eq!(completed.storage_manager_stage_timing[&format!("pressure_snapshot.{phase}")].rounds_executed, expected);
        }
        runtime.storage_manager_pressure_snapshot(1, &options);
        let after_snapshot = runtime.stats();
        assert_eq!(after_snapshot.storage_manager_loops, expected);
        for phase in phases {
            let name = format!("pressure_snapshot.{phase}");
            assert_eq!(after_snapshot.storage_manager_stage_timing[&name], completed.storage_manager_stage_timing[&name]);
        }
    }
}

#[test]
fn pressure_capture_releases_queue_before_completed_phase_accounting() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2,
        },
    );
    let captured = runtime.clone();
    let entered = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mark = entered.clone();
    crate::data_node::runtime_storage::with_pressure_capture_hook_for_test(
        move || {
            assert!(captured.inner.queue.try_lock().is_ok(), "pressure capture retained the queue");
            let stats = captured.inner.stats.try_lock().expect("pressure capture retained stats");
            assert_eq!(stats.storage_manager_loops, 0);
            assert!(!stats.storage_manager_stage_timing.keys().any(|key| key.starts_with("pressure_snapshot.")));
            mark.store(true, std::sync::atomic::Ordering::SeqCst);
        },
        || { runtime.run_storage_manager_once(1, StorageManagerOptions::default()); },
    );
    assert!(entered.load(std::sync::atomic::Ordering::SeqCst));
    let stats = runtime.stats();
    assert_eq!(stats.storage_manager_loops, 1);
    assert_eq!(stats.storage_manager_stage_timing["pressure_snapshot.plan"].rounds_executed, 1);
}

/// What each maintenance stage ALLOCATES, per round, at three shard sizes.
///
/// Why this is a test and not a bin: the counting allocator is installed under
/// `#[cfg(all(test, feature = "alloc-probe"))]`, so no binary can carry it. A probe binary
/// reading these numbers reports zeros that mean "nothing was counting", which is
/// indistinguishable from "allocated nothing" unless the flag beside them is read -- which is
/// why `allocations_were_counted` is asserted below BEFORE any figure is.
///
/// Run it deliberately, as the feature's note in Cargo.toml describes:
///
///   cargo test -p temporalstore-rust --features alloc-probe --lib \
///       what_each_maintenance_stage_allocates -- --ignored --nocapture
///
/// `run_storage_manager_once` and a runtime with NO worker threads are both load-bearing. The
/// allocation counters are process-global, so a stage measured while another thread allocates is
/// charged that thread's work; one thread and a synchronous round is what makes the attribution
/// mean anything. The first round is discarded for the same reason it dominates the latency
/// table: it builds state every later round reuses, so counting it would report a cold cost as
/// the steady one.
#[cfg(feature = "alloc-probe")]
#[test]
#[ignore = "measurement, not a gate: needs --features alloc-probe and is read with --nocapture"]
fn what_each_maintenance_stage_allocates() {
    const ROUNDS: u64 = 8;

    for keys in [100usize, 1_000, 4_000] {
        let engine = TemporalEngine::default();
        for index in 0..keys {
            let accepted = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("alloc-{index:06}"),
                    value: vec![b'v'; 64],
                },
            });
            assert!(accepted.status.ok, "seed write {index}: {:?}", accepted.status);
        }
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );

        // Discard the cold round, then measure from a snapshot so the figures are the steady
        // state and not the warm-up.
        let cold = runtime.run_storage_manager_once(1, StorageManagerOptions::default());
        assert!(cold.status.ok, "cold round: {:?}", cold.status);
        let before = runtime.stats().storage_manager_stage_timing;
        for _ in 0..ROUNDS {
            let round = runtime.run_storage_manager_once(1, StorageManagerOptions::default());
            assert!(round.status.ok, "measurement round: {:?}", round.status);
        }
        let after = runtime.stats().storage_manager_stage_timing;

        assert!(
            after.values().any(|timing| timing.allocations_were_counted),
            "no stage reports allocations_were_counted, so every number below would be a zero \
             meaning NOTHING COUNTED rather than nothing allocated. The counting allocator is \
             installed only under `--features alloc-probe`; run this test with it."
        );

        println!("=== keys={keys} rounds={ROUNDS} ===");
        // THE FLAG IS A COLUMN, not a footnote. Sub-phase rows (`pressure_snapshot.plan`,
        // `reclaim_page.store_gc`, ...) are filed by `record_pressure_phases` and
        // `record_gc_phase`, which carry TIMING ONLY -- they never sample the allocator. Their
        // allocation columns are therefore structurally zero, not measured zero, and without
        // this column a reader would take "pressure_snapshot.plan: 0 allocs" as a measurement
        // of the stage that dominates the round.
        println!("{:<34} {:>8} {:>12} {:>14} {:>12}  {}",
                 "stage", "rounds", "allocs", "bytes", "allocs/round", "counted?");
        let mut rows: Vec<_> = after
            .iter()
            .map(|(stage, timing)| {
                let base = before.get(stage);
                let rounds = timing.rounds_executed - base.map(|b| b.rounds_executed).unwrap_or(0);
                let calls = timing.alloc_calls - base.map(|b| b.alloc_calls).unwrap_or(0);
                let bytes = timing.alloc_bytes - base.map(|b| b.alloc_bytes).unwrap_or(0);
                (stage.clone(), rounds, calls, bytes, timing.allocations_were_counted)
            })
            .filter(|(_, rounds, _, _, _)| *rounds > 0)
            .collect();
        rows.sort_by_key(|(_, _, calls, _, _)| std::cmp::Reverse(*calls));
        for (stage, rounds, calls, bytes, counted) in &rows {
            println!(
                "{:<34} {:>8} {:>12} {:>14} {:>12.1}  {}",
                stage, rounds, calls, bytes, *calls as f64 / *rounds as f64,
                if *counted { "yes" } else { "NOT COUNTED (timing-only row)" }
            );
        }
        let total_calls: u64 = rows.iter().filter(|r| r.4).map(|r| r.2).sum();
        let total_bytes: u64 = rows.iter().filter(|r| r.4).map(|r| r.3).sum();
        println!(
            "{:<34} {:>8} {:>12} {:>14} {:>12.1}  {}",
            "ALL COUNTED STAGES", ROUNDS, total_calls, total_bytes,
            total_calls as f64 / ROUNDS as f64,
            "sums the counted rows only"
        );
        println!();
    }
}
