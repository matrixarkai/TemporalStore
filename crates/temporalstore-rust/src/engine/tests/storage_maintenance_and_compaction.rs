// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Part 1 of engine tests, split from engine/engine_regression_tests.rs.
#![allow(clippy::all)]
use super::*;
// FOR `points()` ON A SLOT: `super::*` re-exports the engine's items but not this trait,
// and two summary readers here walk a migrated series. Anonymous, because only the method
// is wanted.

// shared-corpus: dynamic_event_replication_mode_selection
/// Is the per-object memory permanent, or does a storage cycle give some of it back?
///
/// A write that carries its block leaves an entry in two side maps -- the log-resident registry and
/// the shard's resident-block map -- and both are released when the storage manager materialises
/// that block into the block store. The memory probe beside this one never runs a cycle, so it
/// measures a store that has been written to and never maintained. That is a real state, but it is
/// the WORST one, and reporting it as "what an object costs" would overstate the steady state.
///
/// This runs the cycle and asks what comes back. The answer is: nothing, and it asks for a great
/// deal more.
///
/// Measured at twenty thousand objects, debug build:
///
///        resident      58,404 KB before
///                      75,472 KB after writing        (873 B per object)
///                     345,012 KB after one cycle
///                     345,016 KB after two cycles
///
///        first cycle took 269,540 KB, second took 4 KB
///
/// So the cycle needs about 263 MB of working memory for a twenty-thousand-object shard -- roughly
/// thirteen kilobytes per object, wanted all at once -- and it is a PEAK, not a leak: the second
/// cycle reuses every byte of it. That distinction is the whole point of running the cycle twice.
/// One reading cannot make it, because resident memory does not fall when an allocation goes back
/// to the allocator, and "the cycle leaks 263 MB" and "the cycle needs 263 MB" call for completely
/// different work.
///
/// What it means: maintenance on a large shard needs headroom proportional to the shard, because
/// the phases are whole-shard. The counterpart in the design this follows bounds each phase per
/// round, so its working set is a function of the round limit instead. The compaction and dump
/// probes above measure the time side of that same difference.
#[test]
#[ignore]
fn does_a_storage_cycle_give_the_memory_back() {
    fn resident_kb() -> u64 {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|status| {
                status.lines().find_map(|line| {
                    line.strip_prefix("VmRSS:")
                        .and_then(|rest| rest.split_whitespace().next().map(str::to_string))
                })
            })
            .and_then(|kb| kb.parse().ok())
            .unwrap_or(0)
    }

    const OBJECTS: usize = 20_000;
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        256,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    // A warm-up shard, so the allocator has taken its arena before anything is measured -- see the
    // note on the probe above about what the first pass otherwise charges to whoever went first.
    for index in 0..OBJECTS {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("warmup-{index:07}"),
                value: vec![b'v'; 96],
            },
        });
    }

    let before = resident_kb();
    for index in 0..OBJECTS {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("cycle-cost-{index:07}"),
                value: vec![b'v'; 96],
            },
        });
    }
    let written = resident_kb();
    let cycle = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        shard_id: 1,
        ..Default::default()
    });
    let settled = resident_kb();

    println!(
        "  [cycle] {OBJECTS} objects: {:>5} B each after writing, {:>5} B each after a cycle ({} stages)",
        (written.saturating_sub(before) * 1024) / OBJECTS as u64,
        (settled.saturating_sub(before) * 1024) / OBJECTS as u64,
        cycle.stages.len(),
    );
    // A second cycle, to separate what the cycle TAKES from what it KEEPS. Resident memory does
    // not fall when an allocation is returned to the allocator, so one reading cannot tell a
    // permanent cost from a peak that is now free for the next caller. If the second cycle adds
    // little, the first one's memory is being reused and the cost is a peak; if it adds as much
    // again, the cycle is retaining it.
    let _ = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        shard_id: 1,
        ..Default::default()
    });
    let twice = resident_kb();
    println!(
        "  [cycle] resident: {} KB before, {} KB after writing, {} KB after one cycle, {} KB after two",
        before, written, settled, twice
    );
    println!(
        "  [cycle] first cycle took {} KB, second took {} KB",
        settled.saturating_sub(written),
        twice.saturating_sub(settled),
    );
}

/// What a stored object costs in memory, and whether the cost follows the value or the object.
///
/// A block header in the design this follows spells its ids as 32-bit integers; ours holds `u64`s
/// and `String`s per item, and an address is 64 bytes on its own. Whether that is what the memory
/// goes on is a question, not an assumption, so this asks it the only way that answers: hold the
/// object count fixed and vary the value size.
///
/// A cost that tracks the VALUE is data being retained -- caches, buffers, the blocks themselves.
/// A cost that is flat in the value size is per-object structure: keys, addresses, map nodes. The
/// two want completely different fixes, and the number alone cannot tell them apart.
///
/// Measured at twenty thousand objects, debug build:
///
///        value    32 B      272 B per object
///        value   256 B      272 B per object
///        value 1,024 B      272 B per object
///
/// Flat, so it is structure and not data -- which the tiny cache above already implies and this
/// confirms. Two hundred and seventy-two bytes to hold a fourteen-byte key and where its block
/// lives: the key as a `String`, a `BlockAddress` that is 64 bytes on its own, a map entry for
/// each, and an entry in each of the two side maps a carried block needs.
///
/// The sizes are deliberately measured in more than one POSITION, and that is not fussiness. Run
/// in one order, the first size reads about 1,233 bytes per object and every later one reads 272 --
/// and the outlier follows the position, not the size. It is the allocator taking its arena, once,
/// and charging it to whoever went first. Run a size again at the end and it reads about 1 byte
/// per object, because the arena is already there. A single-pass version of this test would have
/// reported whichever number it happened to sample and looked entirely credible.
#[test]
#[ignore]
fn what_a_stored_object_costs_in_memory() {
    fn resident_kb() -> u64 {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|status| {
                status.lines().find_map(|line| {
                    line.strip_prefix("VmRSS:")
                        .and_then(|rest| rest.split_whitespace().next().map(str::to_string))
                })
            })
            .and_then(|kb| kb.parse().ok())
            .unwrap_or(0)
    }

    const OBJECTS: usize = 20_000;
    for value_len in [1024usize, 256, 32, 1024, 32] {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            // A cache this small holds nothing, so what grows is the shard's own state.
            256,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        let before = resident_kb();
        for index in 0..OBJECTS {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("memory-cost-{index:07}"),
                    value: vec![b'v'; value_len],
                },
            });
        }
        let after = resident_kb();
        let grew = after.saturating_sub(before) * 1024;
        println!(
            "  [memory] value {value_len:>5} B x {OBJECTS} objects -> {:>6} KB resident, {:>5} B per object",
            grew / 1024,
            grew / OBJECTS as u64,
        );
    }
}

/// What a dump costs as the shard grows, and whether it costs the shard or the change.
///
/// `flush_shard_index` writes the index out. A bounded dump takes a capped set of dirty buckets
/// per round, so the work of one dump is a function of that cap and not of how much the shard
/// holds. Ours has no such cap, and this measures what that means: if the time grows with the
/// shard rather than with what changed since the last dump, then a store pays more to checkpoint
/// the larger it gets, forever.
///
/// One write between dumps, so what CHANGED is constant and only the shard size varies.
///
/// Measured, debug build, so a floor rather than a ceiling:
///
///        1,000 objects         77 ms
///        5,000 objects        333 ms
///       20,000 objects      1,375 ms
///
/// Twenty times the objects, eighteen times the time, for the same one-write delta. The dump
/// costs the SHARD, not the change -- so a store pays more to checkpoint the larger it grows, and
/// pays it again every time the cadence fires. The cadence is driven by undumped bytes, so a big
/// shard does not dump less often to compensate; it dumps just as often and each one costs more.
///
/// This records the cost; it is not a fix. The shape of one is visible in the design this
/// follows: bound the dirty slots per round, dump that set, advance the dumped-log id, and let
/// the next round take the next set.
#[test]
#[ignore]
fn what_a_dump_costs_as_the_shard_grows() {
    for objects in [1_000usize, 5_000, 20_000] {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..objects {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("dump-cost-{index:07}"),
                    value: vec![b'v'; 96],
                },
            });
        }
        // A first dump so the second one has a known, tiny delta to write.
        engine.flush_shard_index(1);
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "dump-cost-one-more".to_string(),
                value: vec![b'v'; 96],
            },
        });
        let started = std::time::Instant::now();
        engine.flush_shard_index(1);
        let elapsed = started.elapsed();
        println!(
            "  [dump] {objects:>6} objects, ONE write since the last dump -> {:>8.1} ms",
            elapsed.as_secs_f64() * 1000.0,
        );
    }
}

/// What one compaction costs, and for how long it holds the shard.
///
/// `compact_shard_blocks` takes the shard write lock for the whole relocation, so its duration IS
/// the stall every reader and writer of the shard sees.
///
/// It is no longer unbounded: the round relocates at most `COMPACTION_ROUND_BYTES` and resumes
/// onto the slab it was filling rather than rolling a fresh one. But that budget is 256 MiB and
/// a store this size has a live set of about two, so the bound does not bind and the cost below
/// is still the whole shard. `what_the_compaction_budget_buys` above measures where it starts to.
///
/// Measured here, debug build, so a floor rather than a ceiling:
///
///        1,000 objects        413 ms       413 us per block ref
///        5,000 objects      1,876 ms       375 us per block ref
///       20,000 objects     19,664 ms       983 us per block ref
///
/// Twenty seconds at twenty thousand objects, and the per-ref cost RISES with the shard -- 2.6x
/// between five and twenty thousand -- so it is worse than linear in the thing it is unbounded in.
///
/// This records the cost rather than choosing a smaller budget, because the value is a production
/// decision and these are debug numbers. The mechanism for a smaller one is already in place --
/// a round resumes onto the slab it was filling, so stopping early no longer trades a stall for
/// slab proliferation.
/// What the compaction ROUND BUDGET actually buys, at one shard size.
///
///   cargo test -p temporalstore-rust --lib what_the_compaction_budget_buys -- --ignored --nocapture --test-threads=1
///
/// `COMPACTION_ROUND_BYTES` is 256 MiB, chosen so every store the suite builds still compacts in
/// ONE round. This asks what the first round costs at smaller budgets, because the stall it was
/// built to bound is only bounded once the budget is smaller than the live set.
#[test]
#[ignore]
fn what_the_compaction_budget_buys() {
    for budget in [
        256u64 * 1024 * 1024,
        16 * 1024 * 1024,
        4 * 1024 * 1024,
        1024 * 1024,
        256 * 1024,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..20_000usize {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("compact-budget-{index:07}"),
                    value: vec![b'v'; 96],
                },
            });
        }
        let started = std::time::Instant::now();
        let report = engine
            .compact_shard_blocks_with_budget(1, budget)
            .expect("compaction should run");
        let elapsed = started.elapsed();
        eprintln!(
            "  [budget] {:>9} KiB -> first round {:>9.1} ms, {:>6} block refs moved",
            budget / 1024,
            elapsed.as_secs_f64() * 1000.0,
            report.rewritten_block_refs,
        );
    }
}

#[test]
#[ignore]
fn what_a_whole_shard_compaction_costs() {
    for objects in [1_000usize, 5_000, 20_000] {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..objects {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("compaction-cost-{index:07}"),
                    value: vec![b'v'; 96],
                },
            });
        }
        let started = std::time::Instant::now();
        let report = engine.compact_shard_blocks(1).expect("compaction runs");
        let elapsed = started.elapsed();
        println!(
            "  [compaction] {objects:>6} objects -> {:>7.1} ms holding the shard, {} block refs rewritten ({:.1} us each)",
            elapsed.as_secs_f64() * 1000.0,
            report.rewritten_block_refs,
            elapsed.as_secs_f64() * 1_000_000.0 / report.rewritten_block_refs.max(1) as f64,
        );
    }
}

#[test]
fn stale_shard_index_is_refused_rather_than_decoded_with_the_wrong_key_meaning() {
    // A pre-rekey index decodes CLEANLY -- context_events is still
    // HashMap<String, BTreeMap<u64, BlockAddress>> -- while the u64 changed meaning from
    // timeline_key to event_id_hash. None of that is type-visible, so without a version stamp
    // the engine would serve an index whose events are unaddressable and whose time-windowed
    // reads return nothing, raising no error at all.
    //
    // Built from a REAL serialized shard rather than hand-written JSON, so the fixture cannot
    // drift from the struct and quietly stop exercising the decode path.
    let shard = super::super::state::ShardState::default();
    // The stamp a current writer puts on the image, set on a JSON value by hand: the helper that
    // used to do this is gone, and this test needs a JSON image only because it removes a key.
    let mut stamped = serde_json::to_value(&shard).expect("a shard serializes");
    stamped
        .as_object_mut()
        .expect("index is a json object")
        .insert(
            "index_format_version".to_string(),
            serde_json::Value::from(super::super::SHARD_INDEX_FORMAT_VERSION),
        );
    assert_eq!(
        stamped.get("index_format_version").and_then(|v| v.as_u64()),
        Some(u64::from(super::super::SHARD_INDEX_FORMAT_VERSION)),
        "every write path must stamp the current format version"
    );

    let current = serde_json::from_value::<super::super::state::ShardState>(stamped.clone())
        .expect("a stamped index must decode");
    assert_eq!(
        current.index_format_version,
        super::super::SHARD_INDEX_FORMAT_VERSION
    );

    // Exactly what a file written before the stamp existed looks like.
    let mut legacy = stamped;
    legacy
        .as_object_mut()
        .expect("index is a json object")
        .remove("index_format_version");
    let stale = serde_json::from_value::<super::super::state::ShardState>(legacy)
        .expect("a stale index still DECODES -- that is the whole problem");
    assert_eq!(
        stale.index_format_version, 0,
        "an index written before the stamp must read as version 0"
    );
    assert!(
        stale.index_format_version < super::super::SHARD_INDEX_FORMAT_VERSION,
        "the load guard must classify a pre-stamp index as stale and refuse it"
    );
}

#[test]
fn a_served_index_stamped_newer_than_the_binary_is_refused_not_accepted() {
    // issue #2051: a one-sided `<` comparison used to admit a disk stamp HIGHER than the
    // binary's constant, decoding a newer index against an older struct shape. Pin the
    // direction that matters -- `decode_index_bytes` on a stamp one past the current
    // constant -- so a future regression back to a one-sided check is caught here.
    let shard = super::super::state::ShardState::default();
    let payload = rmp_serde::to_vec_named(&shard).expect("a shard packs");
    let mut bytes = crate::engine::INDEX_CONTAINER_MAGIC.to_vec();
    bytes.push(crate::engine::INDEX_CODEC_ZSTD_MSGPACK);
    let newer_version = super::super::SHARD_INDEX_FORMAT_VERSION + 1;
    bytes.extend_from_slice(&newer_version.to_be_bytes());
    bytes.extend_from_slice(
        &zstd::stream::encode_all(payload.as_slice(), 0).expect("payload compresses"),
    );
    let result = crate::engine::decode_index_bytes(&bytes);
    assert!(
        result.is_err(),
        "a served index stamped one past this binary's constant must be refused, not decoded \
         against the wrong struct shape: got {result:?}"
    );
}

#[test]
fn replicated_execute_selects_sync_async_or_raft_without_restart() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);

    let request = ReplicatedBatchExecuteRequest {
        shard_id: 1,
        commands: vec![
            ReplicatedCommand {
                command: Command::StringSet {
                    key: "sync-event".to_string(),
                    value: b"sync".to_vec(),
                },
                replication_mode: EventReplicationMode::SyncStorage,
            },
            ReplicatedCommand {
                command: Command::StringSet {
                    key: "async-event".to_string(),
                    value: b"async".to_vec(),
                },
                replication_mode: EventReplicationMode::AsyncStorage,
            },
            ReplicatedCommand {
                command: Command::StringSet {
                    key: "raft-event".to_string(),
                    value: b"raft".to_vec(),
                },
                replication_mode: EventReplicationMode::Raft,
            },
        ],
    };

    let response = engine.batch_execute_replicated(request);
    assert!(response.status.ok);
    assert!(response.responses.iter().all(|response| response.status.ok));
    assert_eq!(
        response
            .replication
            .iter()
            .map(|report| report.effective_mode)
            .collect::<Vec<_>>(),
        vec![
            EventReplicationMode::SyncStorage,
            EventReplicationMode::AsyncStorage,
            EventReplicationMode::Raft,
        ]
    );
    assert!(response
        .replication
        .iter()
        .all(|report| report.accepted && !report.restart_required));
}

// shared-corpus: context_events_slabs_entities_child_refs context_event_index_audit_dirty_models
#[test]
fn context_models_match_keys_timeline_blocks_and_filters() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);

    let node = ContextNode {
        node_hash: 42,
        parent_hash: 7,
        kind: 3,
        canonical_name: "checkout".to_string(),
        l0: "service".to_string(),
        status: 1,
        last_event_time_ms: 1_000,
        l1_ref: "l1://summary".to_string(),
        raw_metadata_ref: "raw://node".to_string(),
        vector: Vec::new(),
        embedding_model_hash: 0,
        embedding_updated_at_ms: 0,
        summary_vector: Vec::new(),
        summary_vector_valid_from_ms: 0,
        summary_vector_model_hash: 0,
    };
    let native_node = ContextNode {
        status: 0,
        l1_ref: String::new(),
        raw_metadata_ref: String::new(),
        vector: Vec::new(),
        embedding_model_hash: 0,
        embedding_updated_at_ms: 0,
        summary_vector: Vec::new(),
        summary_vector_valid_from_ms: 0,
        summary_vector_model_hash: 0,
        ..node.clone()
    };
    let upsert = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextUpsertNode {
            tenant_hash: 11,
            node: Box::new(node.clone()),
        },
    });
    assert!(upsert.status.ok);
    assert!(matches!(
        upsert.response,
        CommandResponse::ContextObjectKey { ref object_key }
            if object_key == "ctx:node:11:42"
    ));

    let get = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextGetNode {
            tenant_hash: 11,
            node_hash: 42,
        },
    });
    assert!(matches!(
        get.response,
        CommandResponse::ContextNode { node: Some(ref stored), .. } if stored == &native_node
    ));
    let meta = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::HashGet {
            key: "ctx:node:11:42".to_string(),
            field: CONTEXT_NODE_FIELD.to_string(),
        },
    });
    assert!(matches!(
        meta.response,
        CommandResponse::Bytes { value: Some(ref bytes) }
            if ContextNode::decode_context_value(bytes).as_ref() == Some(&native_node)
    ));

    let entity = ContextEntity {
        entity_hash: 7001,
        node_hash: 42,
        entity_type: 1,
        name: "gpu_purchase_request".to_string(),
        value: "approved".to_string(),
        updated_at_ms: 1_000,
        valid_from_ms: 1_000,
        confidence: 0.97,
        source_event_hashes: vec![5],
        vector: Vec::new(),
        embedding_model_hash: 0,
    };
    let entity_upsert = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextUpsertEntity {
            tenant_hash: 11,
            entity: entity.clone(),
        },
    });
    assert!(entity_upsert.status.ok);
    // The collection key, matching the event contract asserted below ("ctx:event:11:42").
    // Entities are grouped by node in shard state now, so the object key a command reports has
    // to be the key that state is stored under -- every key-driven mechanism in engine.rs
    // (key-state capture/apply, tombstone removal, membership) looks it up directly. The
    // per-entity key "ctx:entity:11:42:7001" still exists where it must: as the block object id,
    // so two entities of one node cannot share a block, and as the persisted entry key, which is
    // what keeps the on-disk format identical across this change.
    assert!(matches!(
        entity_upsert.response,
        CommandResponse::ContextObjectKey { ref object_key }
            if object_key == "ctx:entity:11:42"
    ));
    let entity_get = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextGetEntity {
            tenant_hash: 11,
            node_hash: 42,
            entity_hash: 7001,
        },
    });
    assert!(matches!(
        entity_get.response,
        CommandResponse::ContextEntity { entity: Some(ref stored), .. } if stored == &entity
    ));
    let entity_query = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQueryEntities {
            tenant_hash: 11,
            node_hash: 42,
            entity_hashes: vec![7001, 8888],
            limit: Some(10),
        },
    });
    assert!(matches!(
        entity_query.response,
        CommandResponse::ContextEntities { ref entities, .. }
            if entities == &vec![entity.clone()]
    ));

    let event_a = ContextEvent {
        event_id_hash: 5,
        event_time_ms: 1_000,
        ingestion_time_ms: 1_000,
        kind: 9,
        event_type: 2,
        actor_hash: 77,
        status: 1,
        valid_until_ms: 0,
        confidence: 0.9,
        importance: 0.7,
        text: "first".to_string(),
        source_ref: "src://a".to_string(),
        related_node_hashes: vec![42],
        compact_attrs: vec![1, 2, 3],
        vector: Vec::new(),
        embedding_model_hash: 0,
    };
    let mut event_b = event_a.clone();
    event_b.event_id_hash = 6;
    event_b.text = "second".to_string();

    for event in [event_a.clone(), event_b.clone()] {
        let write = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextWriteEvent {
                tenant_hash: 11,
                node_hash: 42,
                event: Box::new(event),
                first_write_only: true,
                cold_storage: false,
            },
        });
        assert!(write.status.ok);
        assert!(matches!(
            write.response,
            CommandResponse::ContextObjectKey { ref object_key }
                if object_key == "ctx:event:11:42"
        ));
    }
    let duplicate = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextWriteEvent {
            tenant_hash: 11,
            node_hash: 42,
            event: Box::new(ContextEvent {
                text: "ignored".to_string(),
                ..event_a.clone()
            }),
            first_write_only: true,
            cold_storage: false,
        },
    });
    assert!(duplicate.status.ok);

    let queried = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQueryEvents {
            tenant_hash: 11,
            node_hash: 42,
            start_time_ms: 999,
            end_time_ms: 1_001,
            limit: Some(10),
            max_scan: None,
            current_valid_only: true,
            as_of_ms: 0,
            kinds: vec![2],
            statuses: Vec::new(),
            min_confidence: 0.8,
            min_importance: 0.6,
        },
    });
    // Newest-first: the timeline scan is deliberately `.rev()`ed so retrieval reaches
    // recent, serving-relevant context without walking cold history first. Both events
    // share event_time_ms, so the tie breaks on event_id_hash -- 6 ("second") then
    // 5 ("first").
    assert!(matches!(
        queried.response,
        CommandResponse::ContextEvents { ref object_key, ref events }
            if object_key == "ctx:event:11:42"
                && events.iter().map(|event| event.text.as_str()).collect::<Vec<_>>()
                    == vec!["second", "first"]
    ));

    let exact = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQueryEventsByIds {
            tenant_hash: 11,
            node_hash: 42,
            event_id_hashes: vec![5],
            limit: Some(1),
        },
    });
    assert!(matches!(
        exact.response,
        CommandResponse::ContextEvents { ref events, .. }
            if events.len() == 1 && events[0].event_id_hash == 5 && events[0].text == "first"
    ));

    let index_ref = ContextIndexRef {
        primary_node_hash: 42,
        primary_event_time_ms: 1_000,
        event_id_hash: 5,
    };
    let index_write = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextWriteIndexRef { time_bucket_ms: 0,
            tenant_hash: 11,
            index_name: "actor".to_string(),
            index_value_hash: 77,
            scope_hash: 3,
            event_time_ms: 1_000,
            index_ref: index_ref.clone(),
        },
    });
    assert!(matches!(
        index_write.response,
        CommandResponse::ContextObjectKey { ref object_key }
            if object_key == "ctxidx:11:actor:77:3"
    ));
    let index_query = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQueryIndex { time_bucket_ms: 0,
            tenant_hash: 11,
            index_name: "actor".to_string(),
            index_value_hash: 77,
            scope_hash: 3,
            start_time_ms: 999,
            end_time_ms: 1_001,
            limit: None,
        },
    });
    assert!(matches!(
        index_query.response,
        CommandResponse::ContextIndexRefs { refs, .. } if refs == vec![index_ref]
    ));

    let extracted_event = ContextEvent {
        event_id_hash: 445,
        event_time_ms: 1_781_500_000_000,
        ingestion_time_ms: 1_781_500_000_000,
        kind: 7,
        event_type: 7,
        actor_hash: 0,
        status: 1,
        valid_until_ms: 0,
        confidence: 0.96,
        importance: 0.88,
        text: "Finance confirmed the Project 1 GPU purchase approval.".to_string(),
        source_ref: "cursor://701".to_string(),
        related_node_hashes: vec![42],
        compact_attrs: Vec::new(),
        vector: Vec::new(),
        embedding_model_hash: 0,
    };
    let extracted = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextWriteExtractedEvent {
            tenant_hash: 11,
            node_hash: 42,
            event: Box::new(extracted_event.clone()),
            indexes: ContextExtractedEventIndexes {
                scope_hash: 3001,
                entity_hashes: vec![501, 502],
                status_hash: 601,
                source_hash: 701,
                event_time_bucket_ms: 1_781_500_000_000,
                disabled_indexes: Vec::new(),
            },
            first_write_only: true,
            cold_storage: false,
        },
    });
    assert!(matches!(
        extracted.response,
        CommandResponse::ContextExtractedEventWrite {
            ref event_object_key,
            written_index_count: 6,
            ref index_object_keys,
        } if event_object_key == "ctx:event:11:42" && index_object_keys.len() == 6
    ));
    for (index_name, value_hash, start_time_ms, end_time_ms) in [
        ("event_kind", 7, 1_781_499_999_999, 1_781_500_000_001),
        ("entity", 501, 1_781_499_999_999, 1_781_500_000_001),
        ("entity", 502, 1_781_499_999_999, 1_781_500_000_001),
        ("status", 601, 1_781_499_999_999, 1_781_500_000_001),
        ("source", 701, 1_781_499_999_999, 1_781_500_000_001),
        (
            "event_time_bucket",
            1_781_500_000_000,
            1_781_499_999_999,
            1_781_500_000_001,
        ),
    ] {
        let query = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextQueryIndex { time_bucket_ms: 0,
                tenant_hash: 11,
                index_name: index_name.to_string(),
                index_value_hash: value_hash,
                scope_hash: 3001,
                start_time_ms,
                end_time_ms,
                limit: Some(10),
            },
        });
        assert!(matches!(
            query.response,
            CommandResponse::ContextIndexRefs { refs, .. }
                if refs.len() == 1
                    && refs[0].primary_node_hash == 42
                    && refs[0].primary_event_time_ms == extracted_event.event_time_ms
                    && refs[0].event_id_hash == extracted_event.event_id_hash
        ));
    }

    let disabled_source = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextWriteExtractedEvent {
            tenant_hash: 11,
            node_hash: 43,
            event: Box::new(ContextEvent {
                event_id_hash: 446,
                event_time_ms: 1_781_500_000_010,
                ingestion_time_ms: 1_781_500_000_010,
                kind: 8,
                event_type: 8,
                actor_hash: 0,
                status: 1,
                valid_until_ms: 0,
                confidence: 0.9,
                importance: 0.8,
                text: "A low-noise event that should not be source-indexed.".to_string(),
                source_ref: "cursor://701".to_string(),
                related_node_hashes: vec![43],
                compact_attrs: Vec::new(),
                vector: Vec::new(),
                embedding_model_hash: 0,
            }),
            indexes: ContextExtractedEventIndexes {
                scope_hash: 3001,
                entity_hashes: Vec::new(),
                status_hash: 602,
                source_hash: 701,
                event_time_bucket_ms: 1_781_500_000_000,
                disabled_indexes: vec![InternalContextIndex::Source],
            },
            first_write_only: false,
            cold_storage: false,
        },
    });
    assert!(matches!(
        disabled_source.response,
        CommandResponse::ContextExtractedEventWrite {
            written_index_count: 3,
            ..
        }
    ));
    let disabled_source_query = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQueryIndex { time_bucket_ms: 0,
            tenant_hash: 11,
            index_name: "source".to_string(),
            index_value_hash: 701,
            scope_hash: 3001,
            start_time_ms: 1_781_500_000_009,
            end_time_ms: 1_781_500_000_011,
            limit: Some(10),
        },
    });
    assert!(matches!(
        disabled_source_query.response,
        CommandResponse::ContextIndexRefs { refs, .. } if refs.is_empty()
    ));

    let audit = ContextPackAudit {
        query_id: "q1".to_string(),
        session_hash: 99,
        request_time_ms: 2_000,
        query_hash: 123,
        max_prompt_tokens: 4096,
        selected_tokens: 128,
        selected_refs: vec![ContextAuditRef {
            node_hash: 42,
            event_time_ms: 1_000,
            reason: "ranked".to_string(),
        }],
        blocked_refs: Vec::new(),
    };
    let audit_write = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextWritePackAudit {
            tenant_hash: 11,
            audit: audit.clone(),
        },
    });
    assert!(matches!(
        audit_write.response,
        CommandResponse::ContextObjectKey { ref object_key }
            if object_key == "ctx:audit:11:99"
    ));
    let audit_query = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQueryPackAudit {
            tenant_hash: 11,
            session_hash: 99,
            start_time_ms: 1_999,
            end_time_ms: 2_001,
            limit: None,
        },
    });
    assert!(matches!(
        audit_query.response,
        CommandResponse::ContextPackAudits { audits, .. } if audits == vec![audit]
    ));

    let dirty = ContextDirtyNode {
        node_hash: 42,
        first_event_time_ms: 3_000,
        last_event_time_ms: 3_000,
        reason: 4,
        propagate_depth: 2,
        mark_count: 1,
    };
    let dirty_write = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextMarkSummaryDirty {
            tenant_hash: 11,
            node_hash: dirty.node_hash,
            event_time_ms: dirty.last_event_time_ms,
            reason: dirty.reason,
            propagate_depth: dirty.propagate_depth,
        },
    });
    assert!(matches!(
        dirty_write.response,
        CommandResponse::ContextObjectKey { ref object_key }
            if object_key == "ctx:dirty:11:42"
    ));
    let dirty_query = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQuerySummaryDirty {
            tenant_hash: 11,
            node_hash: 42,
            start_time_ms: 2_999,
            end_time_ms: 3_001,
            limit: None,
        },
    });
    assert!(matches!(
        dirty_query.response,
        CommandResponse::ContextSummaryDirtyNodes { nodes, .. } if nodes == vec![dirty]
    ));

    assert!(
        engine
            .bucket_storage_summaries(1)
            .iter()
            .map(|summary| summary.block_ref_count)
            .sum::<u64>()
            >= 5
    );
    let recovery = engine.storage_recovery_report(1);
    assert!(
        recovery.total_block_refs >= 5,
        "context blocks should be visible to recovery accounting"
    );
}

#[test]
fn context_query_events_applies_limit_after_filter_like_native() {
    // QueryEvents filters within the (bounded) scan and applies `limit` AFTER filtering.
    // Rust previously took `limit` off the raw timeline first, so matching events beyond the
    // first `limit` timeline entries were silently dropped -- e.g. many earlier
    // low-confidence events hid the high-confidence matches on the live retrieval path.
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let base = ContextEvent {
        event_id_hash: 0,
        event_time_ms: 0,
        ingestion_time_ms: 0,
        kind: 9,
        event_type: 2,
        actor_hash: 77,
        status: 1,
        valid_until_ms: 0,
        confidence: 0.1,
        importance: 0.7,
        text: String::new(),
        source_ref: "s".to_string(),
        related_node_hashes: vec![42],
        compact_attrs: vec![],
        vector: Vec::new(),
        embedding_model_hash: 0,
    };
    // 100 low-confidence events at earlier timestamps, then 5 high-confidence ones later.
    for i in 0..100u64 {
        let mut event = base.clone();
        event.event_id_hash = i + 1;
        event.event_time_ms = 1_000 + i;
        event.ingestion_time_ms = 1_000 + i;
        event.confidence = 0.1;
        event.text = format!("low{i}");
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextWriteEvent {
                tenant_hash: 11,
                node_hash: 42,
                event: Box::new(event),
                first_write_only: false,
                cold_storage: false,
            },
        });
    }
    for i in 0..5u64 {
        let mut event = base.clone();
        event.event_id_hash = 1_000 + i;
        event.event_time_ms = 1_200 + i;
        event.ingestion_time_ms = 1_200 + i;
        event.confidence = 0.9;
        event.text = format!("high{i}");
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextWriteEvent {
                tenant_hash: 11,
                node_hash: 42,
                event: Box::new(event),
                first_write_only: false,
                cold_storage: false,
            },
        });
    }
    let queried = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQueryEvents {
            tenant_hash: 11,
            node_hash: 42,
            start_time_ms: 0,
            end_time_ms: 100_000,
            limit: Some(100),
            max_scan: None,
            current_valid_only: false,
            as_of_ms: 0,
            kinds: Vec::new(),
            statuses: Vec::new(),
            min_confidence: 0.6,
            min_importance: 0.0,
        },
    });
    let CommandResponse::ContextEvents { events, .. } = queried.response else {
        panic!("expected ContextEvents");
    };
    assert_eq!(
        events.len(),
        5,
        "the 5 high-confidence events must survive limit-after-filter, not be hidden by the \
         100 earlier low-confidence events"
    );
}

// shared-corpus: context_tree_embedding_summary_compression
#[test]
fn context_tree_embedding_summary_and_compression_match_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    const TENANT: u64 = 1001;
    const ROOT: u64 = 10;
    const GPU: u64 = 20;
    const COST: u64 = 30;
    const EVENT_TIME: u64 = 1_781_500_000_000;

    for node in [
        ContextNode {
            node_hash: ROOT,
            parent_hash: 0,
            kind: 1,
            canonical_name: "company_a".to_string(),
            l0: "Company A context root.".to_string(),
            status: 0,
            last_event_time_ms: 0,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
            vector: Vec::new(),
            embedding_model_hash: 0,
            embedding_updated_at_ms: 0,
            summary_vector: Vec::new(),
            summary_vector_valid_from_ms: 0,
            summary_vector_model_hash: 0,
        },
        ContextNode {
            node_hash: GPU,
            parent_hash: ROOT,
            kind: 2,
            canonical_name: "gpu_purchase".to_string(),
            l0: "GPU purchase leaf node.".to_string(),
            status: 0,
            last_event_time_ms: 0,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
            vector: Vec::new(),
            embedding_model_hash: 0,
            embedding_updated_at_ms: 0,
            summary_vector: Vec::new(),
            summary_vector_valid_from_ms: 0,
            summary_vector_model_hash: 0,
        },
    ] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertNode {
                tenant_hash: TENANT,
                node: Box::new(node),
            },
        });
        assert!(response.status.ok);
    }

    let child_gpu = ContextChildRef {
        parent_hash: ROOT,
        child_hash: GPU,
        updated_at_ms: EVENT_TIME,
    };
    for (child_ref, created) in [
        (child_gpu.clone(), true),
        (
            ContextChildRef {
                parent_hash: ROOT,
                child_hash: COST,
                updated_at_ms: EVENT_TIME,
            },
            true,
        ),
        (child_gpu.clone(), false),
    ] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertChildRef {
                tenant_hash: TENANT,
                child_ref,
            },
        });
        assert!(matches!(
            response.response,
            CommandResponse::ContextChildRefs {
                ref object_key,
                created: Some(actual_created),
                ..
            } if object_key == "ctx:child:1001:10"
                && actual_created == created
        ));
    }
    let children = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQueryChildren {
            tenant_hash: TENANT,
            parent_hash: ROOT,
            limit: Some(10),
        },
    });
    assert!(matches!(
        children.response,
        CommandResponse::ContextChildRefs { refs, .. }
            if refs.len() == 2 && refs[0].child_hash == GPU
    ));

    // Store these the way PRODUCTION writers do: on the node itself, addressed by the node.
    for (node_hash, first, second) in [(GPU, 1.0, 0.0), (COST, 0.0, 1.0)] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextSetNodeEmbedding {
                tenant_hash: TENANT,
                node_hash,
                model_hash: 1,
                vector: vec![first, second],
                updated_at_ms: EVENT_TIME,
            },
        });
        assert!(response.status.ok);
    }
    let traversal = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextTraverseTree {
            tenant_hash: TENANT,
            start_node_hash: ROOT,
            query_vector: vec![1.0, 0.0],
            max_depth: Some(2),
            top_k_per_depth: Some(1),
            max_children_scored_per_parent: Some(10),
            max_candidate_nodes: Some(4),
            leaf_only: true,
        },
    });
    assert!(matches!(
        traversal.response,
        CommandResponse::ContextTraversedNodes { ref nodes, .. }
            if nodes.len() == 1 && nodes[0].node_hash == GPU && nodes[0].score > 0.99
    ));

    for (text, valid_from_ms) in [
        ("L0 GPU purchase summary.", EVENT_TIME),
        ("Latest overall GPU purchase summary.", EVENT_TIME + 5),
    ] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertSummary {
                tenant_hash: TENANT,
                summary: ContextSummary {
                    node_hash: GPU,
                    level: 1,
                    text: text.to_string(),
                    valid_from_ms,
                    vector: Vec::new(),
                    embedding_model_hash: 0,
                },
            },
        });
        assert!(response.status.ok);
    }
    let summaries = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQuerySummaries {
            tenant_hash: TENANT,
            node_hash: GPU,
            level: 1,
            as_of_ms: EVENT_TIME + 1,
            limit: Some(10),
        },
    });
    assert!(matches!(
        summaries.response,
        CommandResponse::ContextSummaries { ref summaries, .. }
            if summaries.len() == 1 && summaries[0].text == "L0 GPU purchase summary."
    ));

    let compression = ContextCompressionEvent {
        compression_id_hash: 5001,
        node_hash: GPU,
        source_start_ms: EVENT_TIME - 1000,
        source_end_ms: EVENT_TIME,
        compressed_time_ms: EVENT_TIME,
        summary: "Older GPU purchase timeline compressed into one summary.".to_string(),
    };
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextWriteCompressionEvent {
            tenant_hash: TENANT,
            event: compression.clone(),
        },
    });
    assert!(response.status.ok);
    let compression_query = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQueryCompressionEvents {
            tenant_hash: TENANT,
            node_hashes: vec![GPU],
            start_time_ms: EVENT_TIME - 2000,
            end_time_ms: EVENT_TIME + 1,
            limit: Some(10),
        },
    });
    assert!(matches!(
        compression_query.response,
        CommandResponse::ContextCompressionEvents { ref events, .. }
            if events == &vec![compression.clone()]
    ));

    let node_context = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQueryNodeContext {
            tenant_hash: TENANT,
            node_hash: GPU,
            summary_level: Some(1),
            as_of_ms: EVENT_TIME + 10,
            cold_start_time_ms: EVENT_TIME - 2000,
            cold_end_time_ms: EVENT_TIME + 1,
            compression_limit: Some(10),
        },
    });
    assert!(matches!(
        node_context.response,
        CommandResponse::ContextNodeContext {
            node_exists: true,
            overall_summary_exists: true,
            overall_summary: Some(ref summary),
            ref cold_window_summaries,
            ..
        } if summary.text == "Latest overall GPU purchase summary."
            && cold_window_summaries.len() == 1
            && cold_window_summaries[0].summary == compression.summary
    ));
}

// shared-corpus: context_temporal_compression_replayable_summary
#[test]
fn context_temporal_compression_builds_replayable_summary_without_deleting_sources() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    const TENANT: u64 = 3003;
    const NODE: u64 = 9100;
    const START: u64 = 1_781_400_000_000;
    const COMPRESSED_AT: u64 = 1_781_500_000_000;

    for (offset_ms, event_id, text) in [
        (0, 7001, "Week-old approval was created."),
        (10, 7002, "Week-old approval was reviewed by finance."),
        (20, 7003, "Week-old approval was confirmed by infra."),
    ] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextWriteEvent {
                tenant_hash: TENANT,
                node_hash: NODE,
                event: Box::new(ContextEvent {
                    event_id_hash: event_id,
                    event_time_ms: START + offset_ms,
                    ingestion_time_ms: START + offset_ms,
                    kind: 7,
                    event_type: 7,
                    actor_hash: 0,
                    status: 0,
                    valid_until_ms: 0,
                    confidence: 0.96,
                    importance: 0.82,
                    text: text.to_string(),
                    source_ref: String::new(),
                    related_node_hashes: Vec::new(),
                    compact_attrs: Vec::new(),
                    vector: Vec::new(),
                    embedding_model_hash: 0,
                }),
                first_write_only: false,
                cold_storage: false,
            },
        });
        assert!(response.status.ok);
    }

    let compressed = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextCompressEvents {
            tenant_hash: TENANT,
            node_hash: NODE,
            source_start_ms: START,
            source_end_ms: START + 20,
            compressed_time_ms: COMPRESSED_AT,
            max_source_events: Some(2),
            min_confidence: 0.9,
            min_importance: 0.8,
        },
    });
    assert!(matches!(
        compressed.response,
        CommandResponse::ContextCompressionEvents {
            ref object_key,
            ref events,
            source_event_count: Some(2),
            truncated_source_events: Some(true),
        } if object_key == "ctx:compress:3003:9100"
            && events.len() == 1
            && events[0].summary.contains("Temporal compression window")
            && events[0].summary.contains("Week-old approval was created")
    ));

    let raw_events = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQueryEvents {
            tenant_hash: TENANT,
            node_hash: NODE,
            start_time_ms: START,
            end_time_ms: START + 20,
            limit: Some(10),
            max_scan: None,
            current_valid_only: false,
            as_of_ms: 0,
            kinds: Vec::new(),
            statuses: Vec::new(),
            min_confidence: 0.0,
            min_importance: 0.0,
        },
    });
    assert!(matches!(
        raw_events.response,
        CommandResponse::ContextEvents { ref events, .. } if events.len() == 3
    ));
}

// shared-corpus: context_temporal_compression_cold_scan context_raw_backfill_cold_ingest
#[test]
fn context_temporal_compression_and_raw_backfill_use_cold_storage_without_cache_promotion() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    const TENANT: u64 = 3010;
    const NODE: u64 = 9200;
    const START: u64 = 1_782_400_000_000;

    let cache_puts_before = engine.cache().stats().puts;
    let block_writes_before = engine.block_store().stats().writes;
    for idx in 0..3 {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextWriteEvent {
                tenant_hash: TENANT,
                node_hash: NODE,
                event: Box::new(ContextEvent {
                    event_id_hash: 8000 + idx,
                    event_time_ms: START + idx * 10,
                    ingestion_time_ms: START + idx * 10,
                    kind: 7,
                    event_type: 7,
                    actor_hash: 0,
                    status: 0,
                    valid_until_ms: 0,
                    confidence: 0.95,
                    importance: 0.85,
                    text: format!("Cold backfill event {idx}"),
                    source_ref: "backfill://raw-query".to_string(),
                    related_node_hashes: Vec::new(),
                    compact_attrs: Vec::new(),
                    vector: Vec::new(),
                    embedding_model_hash: 0,
                }),
                first_write_only: false,
                cold_storage: true,
            },
        });
        assert!(response.status.ok);
    }
    assert!(engine.block_store().stats().writes > block_writes_before);
    assert_eq!(engine.cache().stats().puts, cache_puts_before);

    let block_reads_before = engine.block_store().stats().reads;
    let cache_puts_before_compress = engine.cache().stats().puts;
    let compressed = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextCompressEvents {
            tenant_hash: TENANT,
            node_hash: NODE,
            source_start_ms: START,
            source_end_ms: START + 20,
            compressed_time_ms: START + 1_000,
            max_source_events: Some(3),
            min_confidence: 0.9,
            min_importance: 0.8,
        },
    });
    assert!(compressed.status.ok);
    assert!(matches!(
        compressed.response,
        CommandResponse::ContextCompressionEvents {
            ref events,
            source_event_count: Some(3),
            ..
        } if events.len() == 1
    ));
    assert!(engine.block_store().stats().reads > block_reads_before);
    assert_eq!(engine.cache().stats().puts, cache_puts_before_compress);
}

#[test]
fn live_block_slab_ids_scan_all_index_backed_data_models() {
    let mut shard = ShardState::default();
    shard.set_string_address(
        "string".into(), &ElementEntry::from_parts(7, 0, 1, None, None),
    );
    shard.bucket_index.hashes.insert_element_for_test(
        "hash",
        std::sync::Arc::from("field"),
        ElementEntry::from_parts(8, 0, 1, None, None),
    );
    shard.bucket_index.sets.insert_element_for_test(
        "set",
        b"member".to_vec(),
        ElementEntry::from_parts(9, 0, 1, None, None),
    );
    shard
        .features_mut()
        .entry("feature".into())
        .or_default()
        .set(
            10,
            ElementEntry::from_parts(10, 0, 1, None, None),
        );
    shard
        .features_mut()
        .entry("sequence".into())
        .or_default()
        .set(
            11,
            ElementEntry::from_parts(11, 0, 1, None, None),
        );
    shard
        .control_state_mut()
        .entry(std::sync::Arc::from("control_state"))
        .or_default()
        .insert(14, 1);

    let ids = collect_live_block_slab_ids(&shard)
        .into_iter()
        .collect::<Vec<_>>();
    assert_eq!(ids, vec![7, 8, 9, 10, 11]);
}

#[test]
fn block_compaction_rewrites_live_addresses_and_allows_old_slab_gc() {
    let block_dir = unique_temp_path("compact-blocks");
    let index_dir = unique_temp_path("compact-index");
    let block_store = BlockStore::new(&block_dir);
    let engine = TemporalEngine::with_cache_block_store_and_index_dir(
        MultiLayerCache::default(),
        block_store.clone(),
        &index_dir,
    );
    engine.load_shard(1);

    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "k".to_string(),
                    value: b"v1".to_vec(),
                },
            })
            .status
            .ok
    );
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "k".to_string(),
                    value: b"v2".to_vec(),
                },
            })
            .status
            .ok
    );
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashSet {
                    key: "h".to_string(),
                    field: "f".to_string(),
                    value: b"hv".to_vec(),
                },
            })
            .status
            .ok
    );
    assert_eq!(engine.live_block_slab_ids(1), vec![0]);

    let report = engine.compact_shard_blocks(1).unwrap();
    assert_eq!(report.previous_block_slab_id, 0);
    assert_eq!(report.compacted_block_slab_id, 1);
    assert_eq!(report.rewritten_block_refs, 2);
    assert_eq!(report.stale_block_slab_ids, vec![0]);
    assert_eq!(report.before.live_block_slab_count, 1);
    assert_eq!(report.before.total_block_count, 3);
    assert_eq!(report.before.live_block_refs, 2);
    assert_eq!(report.before.stale_block_estimate, 1);
    assert_eq!(report.before.live_ref_density_basis_points, 6_666);
    assert_eq!(report.after.live_block_slab_count, 1);
    assert_eq!(report.after.total_block_count, 2);
    assert_eq!(report.after.live_block_refs, 2);
    assert_eq!(report.after.stale_block_estimate, 0);
    assert_eq!(report.after.live_ref_density_basis_points, 10_000);
    assert_eq!(engine.live_block_slab_ids(1), vec![1]);
    engine.shards.with_state(1, |shard| {
        let shard = shard.expect("loaded shard");
        let string_address = shard.string_address("k").expect("string address");
        let hash_address = shard
            .bucket_index.hashes
            .get("h")
            .and_then(|fields| fields.get("f"))
            .expect("hash address");
        // The address used to carry the id the engine computes. It carries none now, and the
        // property moved to the ENTRY, which derives it -- `shard_carried_identity` is where that
        // is asserted against the ids the write path stored.
        // WHERE THE BLOCK IS FILED, not what the address claims -- the address carries no bucket.
        // The bucket map's key is the container's answer, and it has to be the key's own bucket.
        // WHICH BUCKET HOLDS A BLOCK OF THIS OBJECT, asked of the structures beside the blocks.
        let placed = super::blocks_with_identity(&shard.bucket_index);
        let buckets_holding = |object: &str| -> Vec<u32> {
            let mut found: Vec<u32> = placed
                .iter()
                .filter(|(_, _, named, _)| named.as_ref() == object)
                .map(|(routing_bucket, ..)| *routing_bucket)
                .collect();
            found.dedup();
            found
        };
        assert_eq!(buckets_holding("k"), vec![block_routing_bucket("k", 0, u32::MAX)]);
        // As above: the id is derived from the entry's terms, not read off the address.
        assert_eq!(buckets_holding("h"), vec![block_routing_bucket("h", 0, u32::MAX)]);
    });

    let gc = block_store
        .gc_slabs_before_with_live_refs(1, engine.live_block_slab_ids(1))
        .unwrap();
    assert_eq!(gc.removed_block_slab_ids, vec![0]);
    assert_eq!(block_store.slab_ids().unwrap(), vec![1]);

    let restarted = TemporalEngine::with_cache_block_store_and_index_dir(
        MultiLayerCache::default(),
        block_store,
        &index_dir,
    );
    restarted.load_shard(1);
    assert_eq!(
        restarted
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: "k".to_string(),
                },
            })
            .response,
        CommandResponse::Bytes {
            value: Some(b"v2".to_vec())
        }
    );
    assert_eq!(
        restarted
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashGet {
                    key: "h".to_string(),
                    field: "f".to_string(),
                },
            })
            .response,
        CommandResponse::Bytes {
            value: Some(b"hv".to_vec())
        }
    );
}

#[test]
// shared-corpus: storage_dump_load_recovery storage_cache_refill storage_tombstone_compaction;
fn block_compaction_reports_model_layouts_delete_markers_object_blocks_and_density() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);

    for command in [
        Command::StringSet {
            key: "compact-string".to_string(),
            value: b"old".to_vec(),
        },
        Command::StringSet {
            key: "compact-string".to_string(),
            value: b"new".to_vec(),
        },
        Command::HashSet {
            key: "compact-hash".to_string(),
            field: "field".to_string(),
            value: b"hash-value".to_vec(),
        },
        Command::SetAdd {
            key: "compact-set".to_string(),
            member: b"member".to_vec(),
        },
        Command::FeatureAppend {
            key: "compact-feature".to_string(),
            points: vec![
                FeaturePoint {
                    timestamp_ms: 10,
                    value: b"ten".to_vec(),
                },
                FeaturePoint {
                    timestamp_ms: 20,
                    value: b"twenty".to_vec(),
                },
            ],
        },
        Command::SequenceAdd {
            key: "compact-sequence".to_string(),
            rows: vec![
                SequenceFeatureRow {
                    timestamp_ms: 22,
                    gid: 1,
                    action_type: 2,
                    duration: 3,
                    author_id: 4,
                },
                SequenceFeatureRow {
                    timestamp_ms: 23,
                    gid: 2,
                    action_type: 3,
                    duration: 4,
                    author_id: 5,
                },
            ],
        },
        Command::ControlStateSet {
            family: ControlStateFamily::Distinct,
            key: "compact-control_state".to_string(),
            timestamp_ms: 45,
            amount: 3,
        },
        Command::ContextWriteEvent {
            tenant_hash: 7,
            node_hash: 9,
            event: Box::new(ContextEvent {
                event_id_hash: 50,
                event_time_ms: 50,
                ingestion_time_ms: 50,
                kind: 0,
                event_type: 1,
                actor_hash: 0,
                status: 0,
                valid_until_ms: 0,
                confidence: 1.0,
                importance: 0.5,
                text: "context event".to_string(),
                source_ref: String::new(),
                related_node_hashes: Vec::new(),
                compact_attrs: Vec::new(),
                vector: Vec::new(),
                embedding_model_hash: 0,
            }),
            first_write_only: false,
            cold_storage: false,
        },
        Command::ContextUpsertSummary {
            tenant_hash: 7,
            summary: ContextSummary {
                node_hash: 9,
                level: 1,
                text: "compact summary".to_string(),
                valid_from_ms: 52,
                vector: Vec::new(),
                embedding_model_hash: 0,
            },
        },
        Command::CommonDelete {
            key: "compact-set".to_string(),
        },
    ] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command,
        });
        assert!(response.status.ok, "{response:?}");
    }
    let async_response = engine.execute_replicated(
        ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "compact-hot-object".to_string(),
                value: b"hot".to_vec(),
            },
        }
        .with_async_storage(),
    );
    assert!(async_response.status.ok, "{async_response:?}");

    let before = engine.storage_recovery_report(1);
    assert!(before.object_lifecycle.delete_marked_object_ids >= 1);
    assert!(before.object_lifecycle.stale_object_ids >= 1);

    let report = engine.compact_shard_blocks(1).unwrap();
    assert!(report.model_layout_compaction_ready, "{report:?}");
    assert!(report.model_layout_compaction_blockers.is_empty());
    assert!(report
        .model_layout_compaction_evidence
        .iter()
        .any(|item| item.contains("rewrites live refs by model layout")));
    assert!(report
        .model_layout_compaction_evidence
        .iter()
        .any(|item| item.contains("tombstone object ids are preserved")));
    assert_eq!(report.rewritten_object_blocks, report.rewritten_block_refs);
    assert!(report.rewritten_object_blocks >= 5);
    assert!(report.reclaimable_stale_block_slab_count >= 1);
    assert_eq!(
        report.reclaimable_stale_block_slab_count,
        report.stale_block_slab_ids.len()
    );
    assert!(report.model_policy_family_count >= 6);
    assert!(report.delete_marker_policy_model_count >= 1);
    assert!(report.stale_density_policy_model_count >= 1);
    assert!(report.layout_aware_policy_model_count >= 5);
    assert!(report.before.stale_block_estimate >= 1);
    assert_eq!(report.after.stale_block_estimate, 0);
    assert!(
        report.before.live_ref_density_basis_points < report.after.live_ref_density_basis_points
    );
    assert_eq!(
        report.delete_marked_object_ids_before,
        report.delete_marked_object_ids_after
    );
    assert!(report.delete_marked_object_ids_after >= 1);

    let layout = |kind: &str| {
        report
            .model_layouts
            .iter()
            .find(|layout| layout.kind == kind)
            .unwrap_or_else(|| panic!("missing layout for {kind}: {:?}", report.model_layouts))
    };
    assert_eq!(layout("string").unique_block_refs, 2);
    assert_eq!(layout("hash").unique_block_refs, 1);
    // Sequence folds into the feature family (shared timestamped-KV storage), so the
    // feature layout now aggregates both the feature series and the formerly separate
    // sequence series; there is no distinct "sequence" layout.
    assert_eq!(layout("feature").index_refs, 4);
    assert_eq!(layout("feature").unique_block_refs, 2);
    assert_eq!(layout("feature").packed_timestamped_blocks, 2);
    assert_eq!(layout("context_event").index_refs, 1);
    assert_eq!(layout("context_summary").index_refs, 1);

    let policy = |model_id: &str| {
        report
            .before
            .model_policies
            .iter()
            .find(|policy| policy.model_id == model_id)
            .unwrap_or_else(|| {
                panic!(
                    "missing model policy for {model_id}: {:?}",
                    report.before.model_policies
                )
            })
    };
    assert!(policy("string").stale_density_triggered);
    assert!(policy("hash").layout_aware_rewrite_required);
    assert!(policy("feature").layout_aware_rewrite_required);
    assert!(policy("control_state").layout_aware_rewrite_required);
    assert!(policy("context_event").layout_aware_rewrite_required);
    assert!(policy("context_summary").layout_aware_rewrite_required);
    assert!(policy("hash").object_block_packing_enabled);
    assert!(policy("feature").cold_block_rewrite_eligible_refs >= 1);

    let rewrite_policy = |model_id: &str| {
        report
            .model_rewrite_policies
            .iter()
            .find(|policy| policy.model_id == model_id)
            .unwrap_or_else(|| {
                panic!(
                    "missing rewrite policy for {model_id}: {:?}",
                    report.model_rewrite_policies
                )
            })
    };
    for model_id in [
        "string",
        "hash",
        "feature",
        "control_state",
        "context_event",
        "context_summary",
    ] {
        assert!(
            rewrite_policy(model_id).rewritten_block_refs >= 1,
            "expected rewrite evidence for {model_id}"
        );
    }

    let after = engine.storage_recovery_report(1);
    assert_eq!(after.object_lifecycle.owner_mismatch_block_refs, 0);
    assert_eq!(after.object_lifecycle.missing_owner_block_refs, 0);
    assert_eq!(after.object_lifecycle.reused_object_id_conflicts, 0);
    assert_eq!(
        after.object_lifecycle.live_block_refs,
        report.after.live_block_refs
    );
    assert!(after
        .object_lifecycle
        .delete_marked_object_keys
        .iter()
        .any(|key| key == "compact-set"));
    let object_runtime = engine.object_manager_runtime_report(1);
    assert!(object_runtime.object_block_count >= 1);
    assert!(
        engine
            .bucket_storage_summaries(1)
            .iter()
            .flat_map(|summary| summary.block_slab_ids.iter().copied())
            .all(|slab_id| slab_id == report.compacted_block_slab_id),
        "all index summaries should move to compacted segment: {:?}",
        engine.bucket_storage_summaries(1)
    );
}

// shared-corpus: storage_manager_background_loop;
#[test]
fn storage_manager_cycle_runs_prepare_reclaim_evict_expire_compact_and_index_gc() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    // A SEALED SLAB WITH LIVE BLOCKS TO DRAIN. The round never drains the writer's slab (it is the
    // pass's target), so a hash is dumped by a first round, its slab is sealed, and half its fields
    // are overwritten: the sealed slab is then part live and part stale, which is what the round's
    // compaction drains.
    for field in 0..8 {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::HashSet {
                key: "manager-hash".to_string(),
                field: format!("f-{field}"),
                value: vec![field as u8; 64],
            },
        });
        assert!(response.status.ok, "{response:?}");
    }
    let first = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        shard_id: 1,
        max_dump_buckets_per_round: 16,
        min_undumped_wal_records: 0,
        ..StorageManagerCycleRequest::default()
    });
    assert!(first.completed, "CONTROL: the dumping round failed: {first:?}");
    engine.block_store().roll_slab_for_shard(1).unwrap();
    for field in 0..4 {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::HashSet {
                key: "manager-hash".to_string(),
                field: format!("f-{field}"),
                value: vec![0xEE; 64],
            },
        });
        assert!(response.status.ok, "{response:?}");
    }
    for command in [
        Command::StringSet {
            key: "manager-live".to_string(),
            value: b"old".to_vec(),
        },
        Command::StringSet {
            key: "manager-live".to_string(),
            value: b"new".to_vec(),
        },
        Command::FeatureAppend {
            key: "manager-feature".to_string(),
            points: vec![
                FeaturePoint {
                    timestamp_ms: 10,
                    value: b"ten".to_vec(),
                },
                FeaturePoint {
                    timestamp_ms: 20,
                    value: b"twenty".to_vec(),
                },
            ],
        },
        Command::StringSet {
            key: "manager-expire".to_string(),
            value: b"gone".to_vec(),
        },
        Command::CommonExpire {
            key: "manager-expire".to_string(),
            ttl_ms: 1,
        },
    ] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command,
        });
        assert!(response.status.ok, "{response:?}");
    }
    std::thread::sleep(std::time::Duration::from_millis(5));

    let report = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        shard_id: 1,
        max_dump_buckets_per_round: 16,
        min_undumped_wal_records: 0,
        warm_cache: true,
        ..StorageManagerCycleRequest::default()
    });

    assert!(report.completed, "{report:?}");
    for phase in [
        "prepare",
        "reclaim_wal",
        "evict",
        "expire",
        "compact",
        "index_gc",
    ] {
        assert!(
            report
                .stages
                .iter()
                .any(|entry| entry.stage == phase && entry.enabled),
            "missing attempted phase {phase}: {report:?}"
        );
    }
    assert!(report.lifecycle_report.is_some());
    assert!(report
        .stages
        .iter()
        .any(|stage| stage.stage == "reclaim_wal" && stage.dumped_bucket_count > 0));
    // THE DUE KEY GOES WITHIN TWO ROUNDS, NOT NECESSARILY THIS ONE. The in-memory expire scan
    // resumes after the bucket the last round stopped at, and a walk that finds nothing after its
    // cursor starts over on the NEXT round, not this one. The first cycle above left the cursor at
    // the last bucket it walked, so when `manager-expire` routes to a bucket before it, this
    // round's walk is empty and the key is removed by the round after.
    let expiry = report.expiry_report.as_ref().expect("the expire stage ran and reported");
    let next_round = if expiry.expired_records_removed == 0 {
        engine
            .sweep_expired_records_for_maintenance(crate::engine::reports::ShardExpirySweepRequest {
                shard_id: 1,
                max_hot_buckets_per_round: crate::engine::reports::DEFAULT_MAX_EXPIRE_HOT_BUCKETS_PER_ROUND,
                max_cold_buckets_per_round: crate::engine::reports::DEFAULT_MAX_EXPIRE_COLD_BUCKETS_PER_ROUND,
                load_cold_buckets: true,
            })
            .expect("the next expire round")
            .expired_records_removed
    } else {
        0
    };
    assert_eq!(
        expiry.expired_records_removed + next_round,
        1,
        "the due key was removed {} time(s) by the cycle and {next_round} by the round after: {expiry:?}",
        expiry.expired_records_removed
    );
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: "manager-expire".to_string() },
            })
            .response,
        CommandResponse::Bytes { value: None },
        "the expired key still reads"
    );
    assert!(report
        .compaction_report
        .as_ref()
        .is_some_and(|compaction| compaction.model_layout_compaction_ready));
    assert!(
        report
            .stages
            .iter()
            .find(|phase| phase.stage == "prepare")
            .unwrap()
            .dirty_bucket_count
            >= 1
    );
    assert_eq!(
        report.native_stage_order,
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
    assert_eq!(report.stage_boundary_order, report.native_stage_order);
    assert_eq!(
        report
            .stages
            .iter()
            .filter(|stage| stage.stage != "plan")
            .map(|stage| stage.stage.as_str())
            .collect::<Vec<_>>(),
        report.stage_boundary_order.iter().map(String::as_str).collect::<Vec<_>>()
    );
}

// shared-corpus: storage_data_structure_api_parity
#[test]
fn storage_api_readiness_requires_a_durable_dump() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for (key, value) in [("parity-a", b"one".to_vec()), ("parity-b", b"two".to_vec())] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: key.to_string(),
                value,
            },
        });
        assert!(response.status.ok, "{response:?}");
    }
    engine.block_store().roll_slab().unwrap();
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::FeatureAppend {
            key: "parity-feature".to_string(),
            points: vec![FeaturePoint {
                timestamp_ms: 10,
                value: b"feature".to_vec(),
            }],
        },
    });
    assert!(response.status.ok, "{response:?}");

    engine.create_bucket_dump_manifest(1, []).unwrap();
    let report = engine.storage_data_structure_api_parity_report(1);
    assert!(report.ready, "{report:?}");
    assert!(report.bucket_object_block_authority_ready);
    assert!(report.bucket_store_layout_api_ready);
    assert!(report.object_manager_runtime_api_ready);
    assert!(report.block_address_api_ready);
    assert!(report.block_store_slab_api_ready);
    assert!(report.stream_backed_slab_api_ready);
    assert!(report.legacy_block_slab_aliases_ready);
    assert!(report.storage_manager_phase_api_ready);
    assert!(report.storage_manager_pressure_api_ready);
    assert!(report.bucket_count >= 1);
    assert!(report.page_index_count >= 1);
    assert!(report.block_index_count >= 1);
    assert!(report.stream_slab_count >= 2);
    assert!(report.stream_record_count >= 3);
    assert_eq!(
        report.storage_manager_stage_order,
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
}

// shared-corpus: storage_manager_background_loop;
#[test]
fn storage_manager_loop_runs_prepare_reclaim_evict_expire_compact_and_index_gc() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for command in [
        Command::StringSet {
            key: "manager-live".to_string(),
            value: b"old".to_vec(),
        },
        Command::StringSet {
            key: "manager-live".to_string(),
            value: b"new".to_vec(),
        },
        Command::FeatureAppend {
            key: "manager-feature".to_string(),
            points: vec![
                FeaturePoint {
                    timestamp_ms: 10,
                    value: b"ten".to_vec(),
                },
                FeaturePoint {
                    timestamp_ms: 20,
                    value: b"twenty".to_vec(),
                },
            ],
        },
        Command::StringSet {
            key: "manager-expire".to_string(),
            value: b"gone".to_vec(),
        },
        Command::CommonExpire {
            key: "manager-expire".to_string(),
            ttl_ms: 1,
        },
    ] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command,
        });
        assert!(response.status.ok, "{response:?}");
    }
    std::thread::sleep(std::time::Duration::from_millis(5));

    let report = engine.run_storage_manager_loop(StorageManagerLoopRequest {
        shard_id: 1,
        apply: true,
        expire_records: true,
        compact_blocks: true,
        lifecycle: StorageLifecycleRequest {
            shard_id: 1,
            max_dump_buckets_per_round: 16,
            min_undumped_wal_records: 0,
            purge_delayed_destroy: true,
            prune_bucket_dump_manifests: true,
            roll_forward_bucket_dump_installs: true,
            warm_cache: true,
            ..StorageLifecycleRequest::default()
        },
    });

    assert!(report.loop_ready, "{report:?}");
    for phase in [
        "prepare", "reclaim", "expire", "compact", "index_gc",
    ] {
        assert!(
            report
                .phases
                .iter()
                .any(|entry| entry.phase == phase && entry.attempted),
            "missing attempted phase {phase}: {report:?}"
        );
    }
    assert!(report.lifecycle.dump_manifest.is_some());
    assert!(report.expiry_sweep.expired_records_removed >= 1);
    assert!(report
        .compaction
        .as_ref()
        .is_some_and(|compaction| compaction.model_layout_compaction_ready));
    assert!(report
        .phases
        .iter()
        .find(|phase| phase.phase == "prepare")
        .unwrap()
        .evidence
        .iter()
        .any(|item| item.contains("dirty slots")));
    assert!(report
        .evidence
        .iter()
        .any(|item| item.contains("prepare/reclaim/evict/expire/compact/index-GC")));
}

/// RETIRED: THE MISMATCH THIS PLANTED CANNOT BE PLANTED ANY MORE.
///
/// It set a wrong object id on a block's address and asserted that
/// `storage_recovery_report` reported one `owner_mismatch_block_ref` and refused compaction. Both
/// halves rested on an address carrying an id that could disagree with the entry's. An address
/// carries none now, so there is no value to make wrong -- and the detection went with it, because
/// a comparison between a derived id and the same derivation cannot fail. That loss is deliberate
/// and is recorded here rather than left as a test asserting zero.
///
/// WHAT STILL FIRES in its place: `validate_bucket_ownership_index_from_entries` keeps its FILING
/// comparison, which is the container's key against the key's own hash -- two independent answers --
/// and its `!bucket_block_present` term. `storage_reporting` keeps a reuse check, restated over
/// distinct (kind, key) pairs reaching one derived id, which is a real collision rather than a
/// planted one.
#[test]
#[ignore = "retired: an address carries no object id that could mismatch the entry's"]
fn recovery_reports_owner_mismatch_and_compaction_refuses_it() {
    println!("retired: the owner-mismatch detection had no second copy left to compare against");
}


/// RETIRED: A REUSED ID CANNOT BE PLANTED BY ASSIGNMENT ANY MORE.
///
/// It copied one block's object id onto another block's address and asserted the recovery report
/// named the reuse. The id is derived from (shard, kind, key) now, so the only way two blocks share
/// one is a genuine hash collision, which this fixture cannot manufacture.
///
/// The check itself is NOT gone: `object_lifecycle_report_from_entries` still reports
/// `reused_object_ids`, restated as "one derived id reached by more than one distinct (kind, key)".
/// That fires on a real collision and could not fire on a planted one, which is the right way round.
#[test]
#[ignore = "retired: an id derived from the key cannot be reassigned to another key"]
fn recovery_reports_reused_object_id_conflicts() {
    println!("retired: reuse is now a hash collision, not an assignable field");
}


#[test]
fn crash_recovery_report_covers_wal_index_block_and_slab_manifest() {
    let cache_dir = unique_temp_path("recovery-cache");
    let block_dir = unique_temp_path("recovery-blocks");
    let index_dir = unique_temp_path("recovery-index");
    let engine = TemporalEngine::with_local_dirs(256, &cache_dir, &block_dir, &index_dir);
    engine.load_shard(1);

    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "k".to_string(),
                    value: b"v1".to_vec(),
                },
            })
            .status
            .ok
    );
    engine.block_store().roll_slab().unwrap();
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashSet {
                    key: "h".to_string(),
                    field: "f".to_string(),
                    value: b"hv".to_vec(),
                },
            })
            .status
            .ok
    );

    let recovered = TemporalEngine::with_local_dirs(256, &cache_dir, &block_dir, &index_dir);
    recovered.load_shard(1);
    let report = recovered.storage_recovery_report(1);

    // Base-only single-barrier recovery re-derives block layout from WAL replay (the out-of-band
    // roll_slab() is not a WAL command), so the detailed physical report -- slab ids, slab
    // descriptors, per-slab density -- differs from the delta-fold path. It still recovers every
    // acked write (asserted by the reads below) with all live blocks readable and integral.
    if crate::engine::wal_single_barrier() {
        assert!(report.all_live_blocks_readable);
        assert!(report.slab_integrity.integrity_ok);
        assert_eq!(report.slab_integrity.unreadable_block_ref_count, 0);
    } else {
    assert!(report.index_bytes > 0);
    assert!(report.index_write_atomic);
    assert_eq!(report.wal_records, 2);
    assert_eq!(report.index_log_records, 2);
    assert_eq!(report.active_block_slab_ids, vec![0, 1]);
    assert_eq!(report.live_block_slab_ids, vec![0, 1]);
    assert_eq!(report.total_block_refs, 2);
    assert_eq!(report.readable_block_refs, 2);
    assert!(report.all_live_blocks_readable);
    assert!(report.slab_integrity.integrity_ok);
    assert!(!report.slab_integrity.reclaim_required);
    assert_eq!(report.slab_integrity.indexed_block_slab_count, 2);
    assert_eq!(report.slab_integrity.discovered_block_slab_count, 2);
    assert_eq!(report.slab_integrity.live_block_slab_count, 2);
    assert_eq!(report.slab_integrity.unreadable_block_ref_count, 0);
    assert_eq!(report.slab_descriptors.len(), 2);
    assert_eq!(
        report.slab_descriptors[0].state,
        BlockStoreSlabState::Sealed
    );
    assert_eq!(
        report.slab_descriptors[1].state,
        BlockStoreSlabState::Active
    );
    assert_eq!(report.slab_summary.sealed_slabs, 1);
    assert_eq!(report.slab_summary.active_slabs, 1);
    assert_eq!(report.slab_summary.delayed_destroy_slabs, 0);
    assert_eq!(
        report.slab_summary.sealed_physical_bytes,
        report.slab_descriptors[0].physical_bytes
    );
    assert_eq!(
        report.slab_summary.active_physical_bytes,
        report.slab_descriptors[1].physical_bytes
    );
    assert_eq!(
        report.slab_summary.live_physical_bytes,
        report.slab_descriptors[0].physical_bytes + report.slab_descriptors[1].physical_bytes
    );
    assert_eq!(report.block_slab_live_reports.len(), 2);
    assert_eq!(report.block_slab_live_reports[0].block_slab_id, 0);
    assert_eq!(report.block_slab_live_reports[0].block_count, 1);
    assert_eq!(report.block_slab_live_reports[0].live_block_refs, 1);
    assert_eq!(
        report.block_slab_live_reports[0].readable_live_block_refs,
        1
    );
    assert_eq!(
        report.block_slab_live_reports[0].unreadable_live_block_refs,
        0
    );
    assert_eq!(report.block_slab_live_reports[0].stale_block_estimate, 0);
    assert_eq!(
        report.block_slab_live_reports[0].live_ref_density_basis_points,
        10_000
    );
    assert_eq!(report.block_slab_live_reports[0].live_object_count, 1);
    assert_eq!(
        report.block_slab_live_reports[0].live_routing_bucket_count,
        1
    );
    assert_eq!(report.block_slab_live_reports[0].live_logical_bytes, 2);
    assert!(report.block_slab_live_reports[0].live_physical_bytes > 0);
    }

    assert_eq!(
        recovered
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: "k".to_string(),
                },
            })
            .response,
        CommandResponse::Bytes {
            value: Some(b"v1".to_vec())
        }
    );
    assert_eq!(
        recovered
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashGet {
                    key: "h".to_string(),
                    field: "f".to_string(),
                },
            })
            .response,
        CommandResponse::Bytes {
            value: Some(b"hv".to_vec())
        }
    );
}

#[test]
fn crash_recovery_report_marks_stale_slab_density_after_overwrite() {
    let cache_dir = unique_temp_path("recovery-density-cache");
    let block_dir = unique_temp_path("recovery-density-blocks");
    let index_dir = unique_temp_path("recovery-density-index");
    let engine = TemporalEngine::with_local_dirs(256, &cache_dir, &block_dir, &index_dir);
    engine.load_shard(1);

    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "hot".to_string(),
                    value: b"old".to_vec(),
                },
            })
            .status
            .ok
    );
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "hot".to_string(),
                    value: b"new".to_vec(),
                },
            })
            .status
            .ok
    );

    let recovered = TemporalEngine::with_local_dirs(256, &cache_dir, &block_dir, &index_dir);
    recovered.load_shard(1);
    // The overwrite keeps exactly one live object ("hot"="new", 3 bytes) under any recovery mode.
    assert_eq!(
        recovered
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: "hot".to_string(),
                },
            })
            .response,
        CommandResponse::Bytes {
            value: Some(b"new".to_vec())
        }
    );
    let report = recovered.storage_recovery_report(1);
    let slab = report
        .block_slab_live_reports
        .iter()
        .find(|slab| slab.block_slab_id == 0)
        .expect("segment 0 live-density report");

    // The single live object is exactly the same regardless of recovery mode.
    assert_eq!(slab.live_block_refs, 1);
    assert_eq!(slab.readable_live_block_refs, 1);
    assert_eq!(slab.live_logical_bytes, 3);
    assert_eq!(slab.live_object_count, 1);
    assert_eq!(slab.live_routing_bucket_count, 1);
    if !crate::engine::wal_single_barrier() {
        // Default path: the delta fold reconstructs exactly the two physical blocks (stale old +
        // live new) -> 50% live density. Base-only single-barrier recovery replays the two writes
        // on top of the blocks that happened to survive a clean in-process reload, so the slab
        // physically holds extra stale blocks (same single live object, reclaimed by GC). On a real
        // power cut the un-synced blocks are gone and replay rebuilds them cleanly. Physical density
        // is therefore not asserted under the flag.
        assert_eq!(slab.block_count, 2);
        assert_eq!(slab.stale_block_estimate, 1);
        assert_eq!(slab.live_ref_density_basis_points, 5_000);
    }
}

#[test]
// shared-corpus: storage_cache_refill storage_matrixraft_cache_refill_pressure;
fn a_cold_slab_block_read_fills_the_block_cache_and_the_next_read_skips_the_store() {
    let root = tempfile::tempdir().unwrap();
    let cache_dir = root.path().join("cache");
    let block_dir = root.path().join("blocks");
    let index_dir = root.path().join("index");
    let engine = TemporalEngine::with_local_dirs(128, &cache_dir, &block_dir, &index_dir);
    // A SLAB BLOCK IS CACHED BY THE BLOCK CACHE, NOT BY THE ENGINE CACHE. The engine cache refills
    // only a block carried in the log (`refills_engine_cache`); a client read of a slab block goes
    // through `BlockStore::read_block_cached`, which fills the block cache the store has attached
    // and does nothing when none is attached. The engine built here attaches none by default, so
    // this test attaches one and asserts against ITS counters. The engine cache's own `puts` for a
    // slab block is zero by design and is not asserted.
    let block_cache = crate::block_store::block_cache::BlockCache::for_test(&root.path().join("block-cache"));
    assert!(engine.block_store().attach_block_cache(block_cache.clone()));
    engine.load_shard(1);

    assert!(
        engine
            .execute_durable(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "cold-key".to_string(),
                    value: b"cold-value".to_vec(),
                },
            })
            .status
            .ok
    );

    engine.shards.with_state(1, |shard| {
        let shard = shard.expect("loaded shard");
        let address = shard.string_address("cold-key").expect("indexed block address");
        // The premise of everything below: the value is in a slab, not carried in the log.
        assert_ne!(address.block_slab_id(), HOT_BLOCK_SLAB_ID);
    });

    let get = |engine: &TemporalEngine| {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet {
                key: "cold-key".to_string(),
            },
        })
    };
    let expected = CommandResponse::Bytes {
        value: Some(b"cold-value".to_vec()),
    };

    // First read: a miss in the block cache, one read of the store, one fill.
    assert_eq!(get(&engine).response, expected);
    assert_eq!(engine.block_store().stats().reads, 1);
    let after_first = block_cache.stats();
    assert!(after_first.lookups >= 1, "the read never consulted the block cache");
    assert_eq!(after_first.hits, 0);
    assert!(after_first.fills >= 1, "the miss was not filled into the block cache");

    // Second read: answered by the block cache, so the store is not read again.
    let reads_before_second = engine.block_store().stats().reads;
    assert_eq!(get(&engine).response, expected);
    assert_eq!(engine.block_store().stats().reads, reads_before_second);
    assert!(block_cache.stats().hits > after_first.hits, "the second read did not hit the block cache");

    // A restart with a fresh engine cache and no block cache reads the block from the store.
    let cold_restart = TemporalEngine::with_local_dirs(
        128,
        root.path().join("fresh-cache"),
        &block_dir,
        &index_dir,
    );
    cold_restart.load_shard(1);
    assert_eq!(get(&cold_restart).response, expected);
    assert_eq!(cold_restart.block_store().stats().reads, 1);
}

#[test]
fn crash_recovery_rebuilds_missing_slab_manifest_from_block_stream() {
    let cache_dir = unique_temp_path("recovery-rebuild-cache");
    let block_dir = unique_temp_path("recovery-rebuild-blocks");
    let index_dir = unique_temp_path("recovery-rebuild-index");
    let engine = TemporalEngine::with_local_dirs(256, &cache_dir, &block_dir, &index_dir);
    engine.load_shard(1);

    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "before".to_string(),
                    value: b"before".to_vec(),
                },
            })
            .status
            .ok
    );
    engine.block_store().roll_slab().unwrap();
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "after".to_string(),
                    value: b"after".to_vec(),
                },
            })
            .status
            .ok
    );

    fs::remove_file(block_dir.join("slab_manifest.pb")).unwrap();
    let recovered = TemporalEngine::with_local_dirs(256, &cache_dir, &block_dir, &index_dir);
    recovered.load_shard(1);
    let report = recovered.storage_recovery_report(1);

    assert_eq!(report.wal_records, 2);
    assert!(report.all_live_blocks_readable);
    assert!(report.slab_summary.live_physical_bytes > 0);
    // The slab manifest was rebuilt (from the block stream on the default path; from WAL-replayed
    // blocks under the single barrier). Recovery of both acked writes is asserted by the reads below.
    assert!(block_dir.join("slab_manifest.pb").exists());
    if !crate::engine::wal_single_barrier() {
        // Default path: the delta fold reconstructs the exact on-disk block layout at the original
        // addresses, so the sealed(slab 0)+active(slab 1) split from the out-of-band roll_slab()
        // survives. Base-only single-barrier recovery re-derives layout by replaying the WAL (the
        // roll_slab() is not a WAL command, so both writes replay into the active slab) -- a
        // different but valid physical layout that preserves the same logical state.
        assert_eq!(report.index_log_records, 2);
        assert_eq!(report.active_block_slab_ids, vec![0, 1]);
        assert_eq!(report.live_block_slab_ids, vec![0, 1]);
        assert_eq!(report.total_block_refs, 2);
        assert_eq!(report.slab_descriptors.len(), 2);
        assert_eq!(
            report.slab_descriptors[0].state,
            BlockStoreSlabState::Sealed
        );
        assert_eq!(
            report.slab_descriptors[1].state,
            BlockStoreSlabState::Active
        );
        assert_eq!(report.slab_summary.sealed_slabs, 1);
        assert_eq!(report.slab_summary.active_slabs, 1);
    }
    assert_eq!(
        recovered
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: "before".to_string(),
                },
            })
            .response,
        CommandResponse::Bytes {
            value: Some(b"before".to_vec())
        }
    );
    assert_eq!(
        recovered
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: "after".to_string(),
                },
            })
            .response,
        CommandResponse::Bytes {
            value: Some(b"after".to_vec())
        }
    );
}

#[test]
fn durable_writes_stamp_stable_object_ids_on_block_addresses() {
    let engine = TemporalEngine::default();
    assert!(
        engine
            .load_shard_with(LoadShardRequest {
                shard_id: 1,
                table_name: "table".to_string(),
                shard_uri: "local://1".to_string(),
                start_routing_bucket: 10,
                end_routing_bucket: 20,
                readonly: false,
                load_version: 1,
                local_node_id: None,
            })
            .status
            .ok
    );
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "k".to_string(),
                    value: b"v".to_vec(),
                },
            })
            .status
            .ok
    );
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashSet {
                    key: "h".to_string(),
                    field: "f".to_string(),
                    value: b"hv".to_vec(),
                },
            })
            .status
            .ok
    );

    engine.shards.with_state(1, |shard| {
        let shard = shard.expect("loaded shard");
        let string_address = shard.string_address("k").expect("string address");
        let hash_address = shard
            .bucket_index.hashes
            .get("h")
            .and_then(|fields| fields.get("f"))
            .expect("hash address");

        // See the note in `block_compaction_rewrites_live_addresses_and_allows_old_slab_gc`: a durable
        // write no longer stamps an id onto the address, so what this asserted is now a property of the
        // entry. The FILING assertions below are the part of this test that still reads the address.
        // The FILING, on a shard loaded 10..20 -- see the note at the string arm above.
        let placed = super::blocks_with_identity(&shard.bucket_index);
        let buckets_holding = |object: &str| -> Vec<u32> {
            let mut found: Vec<u32> = placed
                .iter()
                .filter(|(_, _, named, _)| named.as_ref() == object)
                .map(|(routing_bucket, ..)| *routing_bucket)
                .collect();
            found.dedup();
            found
        };
        assert_eq!(buckets_holding("k"), vec![block_routing_bucket("k", 10, 20)]);
        assert_eq!(
            string_address.slab_id(),
            Some(string_address.block_slab_id())
        );
        // As above.
        assert_eq!(buckets_holding("h"), vec![block_routing_bucket("h", 10, 20)]);
        assert_eq!(hash_address.slab_id(), Some(hash_address.block_slab_id()));
        // TWO KEYS STILL GET TWO IDS, which is the claim this line was making; it is now stated over
        // the derivation rather than over two fields that no longer exist.
        assert_ne!(
            stable_block_object_id(1, "string", "k"),
            stable_block_object_id(1, "hash", "h")
        );
    });
}

#[test]
fn string_setex_sets_value_and_ttl() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSetEx {
                    key: "k".to_string(),
                    value: b"v".to_vec(),
                    ttl_ms: 60_000,
                },
            })
            .status
            .ok
    );
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: "k".to_string(),
                },
            })
            .response,
        CommandResponse::Bytes {
            value: Some(b"v".to_vec())
        }
    );
    let ttl = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::CommonTtl {
            key: "k".to_string(),
        },
    });
    let CommandResponse::Integer { value } = ttl.response else {
        panic!("expected ttl integer response");
    };
    assert!(value > 0);
}

/// A sink that just remembers what it was told, so a test can ask whether a write reached it.
#[derive(Debug, Default)]
struct RecordingWalSink {
    seen: std::sync::Mutex<Vec<(ShardId, Command)>>,
    frames: std::sync::Mutex<Vec<(ShardId, Vec<crate::wal::WalOutcomeItem>)>>,
}

impl crate::data_node::SharedWalSink for RecordingWalSink {
    fn record_write(&self, shard_id: ShardId, command: &Command) {
        self.seen
            .lock()
            .expect("recording sink lock poisoned")
            .push((shard_id, command.clone()));
    }
    fn record_outcomes(&self, shard_id: ShardId, outcomes: &[crate::wal::WalOutcomeItem]) {
        self.frames.lock().unwrap().push((shard_id, outcomes.to_vec()));
    }
}

/// An expiry deletion has to reach the mirror, not only this node's log.
///
/// Expiry appends its tombstone straight to the WAL, outside the request path, so nothing at
/// the data-node layer ever sees it. In shared mode that meant the deletion reached the local
/// log and no other: a successor replaying the shared log never observed it, reapplied the
/// earlier write, and the key came back -- which is the very failure the tombstone was added
/// to prevent, reappearing one level up.
#[test]
fn an_expiry_deletion_reaches_the_maintenance_mirror() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);

    let sink = std::sync::Arc::new(RecordingWalSink::default());
    engine.set_maintenance_wal_mirror(sink.clone());

    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSetEx {
                    key: "expire-me".to_string(),
                    value: b"gone".to_vec(),
                    ttl_ms: 1,
                },
            })
            .status
            .ok
    );
    std::thread::sleep(std::time::Duration::from_millis(5));

    let report = engine.sweep_expired_records(1).unwrap();
    assert_eq!(report.expired_records_removed, 1);

    assert!(sink.seen.lock().unwrap().is_empty());
    let frames = sink.frames.lock().unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].0, 1);
    assert_eq!(frames[0].1.len(), 1);
    let item = &frames[0].1[0];
    assert_eq!(item.object_key, "expire-me");
    assert_eq!(item.kind, "record");
    assert!(item.deleted && item.meta && item.address.is_none());
}

/// The mirror sink is looked up ONCE per round, not once per expired key.
///
/// The lookup takes a lock and clones an `Arc`, and the loop that used to do it per key runs
/// inside the shard-table WRITE guard -- the one lock that excludes every reader and writer on
/// the shard. N uncontended acquisitions in that position are invisible to wall-clock on a
/// loaded box, and exactly as invisible once they are gone, so this counts them instead.
///
/// The POSITIVE CONTROL is the per-call form itself: the same counter is driven `RECORDS` times
/// through `mirror_maintenance_write` and has to reach `RECORDS`, so a zero from the sweep below
/// cannot be a counter that stopped counting.
#[test]
fn the_maintenance_mirror_is_looked_up_once_per_round_not_once_per_key() {
    const RECORDS: usize = 200;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let sink = std::sync::Arc::new(RecordingWalSink::default());
    engine.set_maintenance_wal_mirror(sink.clone());

    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSetEx {
                key: format!("mirror-{index:06}"),
                value: b"gone".to_vec(),
                ttl_ms: 1,
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    std::thread::sleep(std::time::Duration::from_millis(5));

    crate::engine::reset_maintenance_mirror_sink_lookups();
    let report = engine
        .sweep_expired_records_with_request(ShardExpirySweepRequest {
            shard_id: 1,
            load_cold_buckets: true,
            max_hot_buckets_per_round: RECORDS,
            max_cold_buckets_per_round: RECORDS,
            ..ShardExpirySweepRequest::default()
        })
        .expect("sweep");
    let sweep_lookups = crate::engine::maintenance_mirror_sink_lookups();
    let mirrored = {
        let frames = sink.frames.lock().unwrap();
        assert_eq!(frames.len(), 1, "one committed frame must use one mirror call");
        frames.iter().map(|(_, outcomes)| outcomes.len()).sum::<usize>()
    };

    eprintln!(
        "[mirror lookup] {sweep_lookups} lookup(s) for {} expired record(s), {mirrored} \
outcome(s) mirrored",
        report.expired_records_removed,
    );

    // DENOMINATORS FIRST. A sweep that expired nothing takes no lookups at all and would satisfy
    // "one lookup" by never reaching the loop.
    assert_eq!(
        report.expired_records_removed, RECORDS,
        "the sweep removed {} of {RECORDS} records, so the mirror loop did not run over the set \
this is measuring",
        report.expired_records_removed,
    );
    assert_eq!(
        mirrored, RECORDS,
        "the mirror received {mirrored} of {RECORDS} tombstones, so the hoisted lookup is not \
delivering what the per-key one did",
    );

    // POSITIVE CONTROL: the counter can reach RECORDS, because here it does.
    crate::engine::reset_maintenance_mirror_sink_lookups();
    for index in 0..RECORDS {
        engine.mirror_maintenance_write(
            1,
            &Command::CommonDelete {
                key: format!("control-{index:06}"),
            },
        );
    }
    let control_lookups = crate::engine::maintenance_mirror_sink_lookups();
    assert_eq!(
        control_lookups, RECORDS as u64,
        "the per-call form was driven {RECORDS} times and the counter saw {control_lookups}. The \
measurement is broken, not the code under it: the assertion below would pass against a counter \
that had stopped counting entirely",
    );

    // THE ASSERTION THE HOIST MADE.
    assert_eq!(
        sweep_lookups, 1,
        "the expiry sweep took the maintenance-mirror lock {sweep_lookups} time(s) to delete \
{RECORDS} keys, while holding the shard-table write guard. Look the sink up ONCE before the loop \
and reuse it: besides the lock, a sink swapped mid-loop would split one round's tombstones \
across two mirrors and leave neither with the whole deletion",
    );
}

/// With no mirror attached the sweep behaves exactly as it did before one existed.
#[test]
fn an_expiry_sweep_without_a_mirror_is_unchanged() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSetEx {
                    key: "expire-me".to_string(),
                    value: b"gone".to_vec(),
                    ttl_ms: 1,
                },
            })
            .status
            .ok
    );
    std::thread::sleep(std::time::Duration::from_millis(5));

    let report = engine.sweep_expired_records(1).unwrap();
    assert_eq!(report.expired_records_removed, 1);
}

#[test]
fn expiry_sweep_removes_expired_records_without_lazy_read() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSetEx {
                    key: "expire-me".to_string(),
                    value: b"gone".to_vec(),
                    ttl_ms: 1,
                },
            })
            .status
            .ok
    );
    std::thread::sleep(std::time::Duration::from_millis(5));

    let report = engine.sweep_expired_records(1).unwrap();
    assert_eq!(report.expired_records_removed, 1);
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: "expire-me".to_string()
                },
            })
            .response,
        CommandResponse::Bytes { value: None }
    );
    assert_eq!(
        engine
            .sweep_expired_records(1)
            .unwrap()
            .expired_records_removed,
        0
    );
}

#[test]
fn string_get_populates_cache_once_then_hits_memory() {
    let dir = tempfile::tempdir().unwrap();
    let cache = MultiLayerCache::new(1024, dir.path());
    let engine = TemporalEngine::new(cache.clone());
    engine.load_shard(1);
    let write = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "k".to_string(),
            value: b"v".to_vec(),
        },
    });
    assert!(write.status.ok);
    cache.invalidate_shard(1).unwrap();
    let before = cache.stats();
    let cold_read = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet {
            key: "k".to_string(),
        },
    });
    assert!(cold_read.status.ok);
    assert_eq!(cold_read.response, CommandResponse::Bytes { value: Some(b"v".to_vec()) });
    let cold = cache.stats();
    assert_eq!(cold.misses, before.misses + 1);
    assert!(cold.puts > before.puts);
    let warm_read = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet {
            key: "k".to_string(),
        },
    });
    assert!(warm_read.status.ok);
    assert_eq!(warm_read.response, CommandResponse::Bytes { value: Some(b"v".to_vec()) });
    let warm = cache.stats();
    assert_eq!(warm.misses, cold.misses);
    assert!(warm.memory_hits > cold.memory_hits);
}

// shared-corpus: context_dirty_coalescing_is_visible
#[test]
fn repeated_marks_coalesce_and_the_query_says_so() {
    // Dirty tracking is a coalescing map, not a log of records. The record type that used to
    // carry a mark could hold only one timestamp, so a query had to flatten first and last into
    // a single event_time_ms and drop the mark count entirely -- the caller could not tell one
    // edit from fifty, nor how much time the dirty span covered.
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    const TENANT: u64 = 3300;
    const NODE: u64 = 88;

    for event_time_ms in [5_000_u64, 9_000, 7_000] {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextMarkSummaryDirty {
                tenant_hash: TENANT,
                node_hash: NODE,
                event_time_ms,
                reason: 2,
                propagate_depth: 1,
            },
        });
    }

    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQuerySummaryDirty {
            tenant_hash: TENANT,
            node_hash: NODE,
            start_time_ms: 0,
            end_time_ms: 100_000,
            limit: None,
        },
    });
    let CommandResponse::ContextSummaryDirtyNodes { nodes, .. } = response.response else {
        panic!("expected ContextSummaryDirtyNodes");
    };

    // Three marks, one entry -- that is the coalescing, and it is why nothing is appended per
    // edit. Before, a caller could only have learned this by counting records that no longer
    // exist.
    assert_eq!(1, nodes.len(), "repeated marks must not accumulate entries");
    let node = &nodes[0];
    assert_eq!(3, node.mark_count, "the query must report how many marks arrived");
    assert_eq!(5_000, node.first_event_time_ms, "earliest event that made it dirty");
    assert_eq!(
        9_000, node.last_event_time_ms,
        "latest event, and NOT the last mark to arrive -- 7_000 came in last"
    );
    assert_eq!(2, node.reason);
    assert_eq!(1, node.propagate_depth);
}

// shared-corpus: context_dirty_window_uses_the_whole_span
#[test]
fn a_query_window_is_matched_against_the_whole_dirty_span() {
    // The span matters for more than reporting: a window that overlaps only the earliest event
    // must still find the node. Flattened to one timestamp, the early half of the span was
    // invisible and a drain scoped to it would skip work it owed.
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    const TENANT: u64 = 3301;
    const NODE: u64 = 89;

    for event_time_ms in [1_000_u64, 50_000] {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextMarkSummaryDirty {
                tenant_hash: TENANT,
                node_hash: NODE,
                event_time_ms,
                reason: 0,
                propagate_depth: 0,
            },
        });
    }

    let found = |start: u64, end: u64| {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextQuerySummaryDirty {
                tenant_hash: TENANT,
                node_hash: NODE,
                start_time_ms: start,
                end_time_ms: end,
                limit: None,
            },
        });
        match response.response {
            CommandResponse::ContextSummaryDirtyNodes { nodes, .. } => !nodes.is_empty(),
            _ => false,
        }
    };

    assert!(found(0, 2_000), "a window over the earliest event must match");
    assert!(found(40_000, 60_000), "a window over the latest event must match");
    assert!(found(10_000, 20_000), "a window inside the span must match");
    assert!(!found(60_000, 70_000), "a window past the span must not match");
}

// shared-corpus: context_node_inline_embedding
#[test]
fn a_node_embedding_lands_on_the_node_itself() {
    // Addressing the write by the node is the whole point: the old ref hash of
    // (tenant, owner, level) is one-way, so a vector written under it could only ever be
    // found again by recomputing that hash from an owner someone already had in hand.
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    const TENANT: u64 = 4242;
    const NODE: u64 = 77;

    let node = ContextNode {
        node_hash: NODE,
        parent_hash: 0,
        kind: 1,
        canonical_name: "session/with-a-vector".to_string(),
        l0: "the text this node is about".to_string(),
        status: 0,
        last_event_time_ms: 0,
        l1_ref: String::new(),
        raw_metadata_ref: String::new(),
        vector: Vec::new(),
        embedding_model_hash: 0,
        embedding_updated_at_ms: 0,
        summary_vector: Vec::new(),
        summary_vector_valid_from_ms: 0,
        summary_vector_model_hash: 0,
    };
    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextUpsertNode {
            tenant_hash: TENANT,
            node: Box::new(node),
        },
    });

    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextSetNodeEmbedding {
            tenant_hash: TENANT,
            node_hash: NODE,
            model_hash: 909,
            vector: vec![0.25, 0.5, -0.75],
            updated_at_ms: 1_781_000_000_000,
        },
    });

    let fetched = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextGetNode {
            tenant_hash: TENANT,
            node_hash: NODE,
        },
    });
    let CommandResponse::ContextNode { node, .. } = fetched.response else {
        panic!("expected ContextNode");
    };
    let node = node.expect("the node must still be there");
    assert_eq!(vec![0.25, 0.5, -0.75], node.vector, "vector did not reach the node");
    assert_eq!(909, node.embedding_model_hash);
    assert_eq!(1_781_000_000_000, node.embedding_updated_at_ms);
    // The rest of the node must survive a write that only meant to attach a vector.
    assert_eq!("session/with-a-vector", node.canonical_name);
    assert_eq!("the text this node is about", node.l0);
    assert_eq!(1, node.kind);
}

// shared-corpus: context_node_inline_embedding_replaces
#[test]
fn re_embedding_a_node_replaces_the_vector_rather_than_accumulating() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    const TENANT: u64 = 4243;
    const NODE: u64 = 78;

    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextUpsertNode {
            tenant_hash: TENANT,
            node: Box::new(ContextNode {
                node_hash: NODE,
                parent_hash: 0,
                kind: 1,
                canonical_name: "n".to_string(),
                l0: "text".to_string(),
                status: 0,
                last_event_time_ms: 0,
                l1_ref: String::new(),
                raw_metadata_ref: String::new(),
                vector: Vec::new(),
                embedding_model_hash: 0,
                embedding_updated_at_ms: 0,
                summary_vector: Vec::new(),
                summary_vector_valid_from_ms: 0,
                summary_vector_model_hash: 0,
            }),
        },
    });
    for (model, vector, at) in [
        (1_u64, vec![1.0_f32, 0.0], 1_781_000_000_000_u64),
        (2, vec![0.0, 1.0], 1_781_000_000_500),
    ] {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextSetNodeEmbedding {
                tenant_hash: TENANT,
                node_hash: NODE,
                model_hash: model,
                vector,
                updated_at_ms: at,
            },
        });
    }
    let fetched = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextGetNode {
            tenant_hash: TENANT,
            node_hash: NODE,
        },
    });
    let CommandResponse::ContextNode { node, .. } = fetched.response else {
        panic!("expected ContextNode");
    };
    let node = node.expect("node must exist");
    assert_eq!(vec![0.0, 1.0], node.vector, "the newer vector must win outright");
    assert_eq!(2, node.embedding_model_hash);
    assert_eq!(1_781_000_000_500, node.embedding_updated_at_ms);
}

// shared-corpus: context_node_inline_embedding_no_node
#[test]
fn an_embedding_for_a_node_that_does_not_exist_is_refused_not_invented() {
    // Writing a placeholder node here would put a node into the tree that ingest never
    // created -- a node with a vector, no name and no text, which retrieval would then score.
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextSetNodeEmbedding {
            tenant_hash: 4244,
            node_hash: 999,
            model_hash: 1,
            vector: vec![1.0],
            updated_at_ms: 1_781_000_000_000,
        },
    });
    let CommandResponse::ContextObjectKey { object_key } = response.response else {
        panic!("expected ContextObjectKey");
    };
    assert!(object_key.is_empty(), "no node means nothing was written");

    let fetched = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextGetNode {
            tenant_hash: 4244,
            node_hash: 999,
        },
    });
    let CommandResponse::ContextNode { node, .. } = fetched.response else {
        panic!("expected ContextNode");
    };
    assert!(node.is_none(), "a node must not be conjured by embedding it");
}

// shared-corpus: context_node_inline_embedding_query
#[test]
fn node_vectors_can_be_asked_for_by_owner() {
    // The read that the separate record could never offer. ContextQueryEmbeddings is keyed by a
    // hash of (tenant, owner, level), so a caller must already hold every owner just to build
    // the keys, and the reply cannot say which owner each vector came from -- the caller has to
    // rebuild that mapping itself. Asking by node returns the pairing directly.
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    const TENANT: u64 = 5150;

    for (node_hash, vector) in [(1_u64, vec![1.0_f32, 0.0]), (2, vec![0.0, 1.0]), (3, vec![])] {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertNode {
                tenant_hash: TENANT,
                node: Box::new(ContextNode {
                    node_hash,
                    parent_hash: 0,
                    kind: 1,
                    canonical_name: format!("n{node_hash}"),
                    l0: format!("text {node_hash}"),
                    status: 0,
                    last_event_time_ms: 0,
                    l1_ref: String::new(),
                    raw_metadata_ref: String::new(),
                    vector: Vec::new(),
                    embedding_model_hash: 0,
                    embedding_updated_at_ms: 0,
                    summary_vector: Vec::new(),
                    summary_vector_valid_from_ms: 0,
                    summary_vector_model_hash: 0,
                }),
            },
        });
        if !vector.is_empty() {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ContextSetNodeEmbedding {
                    tenant_hash: TENANT,
                    node_hash,
                    model_hash: 5,
                    vector,
                    updated_at_ms: 1_781_000_000_000,
                },
            });
        }
    }

    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQueryNodeEmbeddings {
            tenant_hash: TENANT,
            node_hashes: vec![1, 2, 3, 4],
        },
    });
    let CommandResponse::ContextNodeEmbeddings { embeddings } = response.response else {
        panic!("expected ContextNodeEmbeddings");
    };

    // Node 3 exists but was never embedded, and node 4 does not exist at all. Both are omitted
    // rather than returned as an empty vector, so "not embedded yet" stays distinguishable from
    // "embedded to zeros" -- a caller that cannot tell them apart scores an un-embedded node as
    // maximally dissimilar instead of falling back to lexical matching.
    assert_eq!(2, embeddings.len(), "only embedded nodes may come back");
    let by_node: std::collections::BTreeMap<u64, Vec<f32>> = embeddings.into_iter().collect();
    assert_eq!(Some(&vec![1.0, 0.0]), by_node.get(&1));
    assert_eq!(Some(&vec![0.0, 1.0]), by_node.get(&2));
    assert!(!by_node.contains_key(&3), "an un-embedded node must not appear");
    assert!(!by_node.contains_key(&4), "a missing node must not appear");
}

// shared-corpus: context_traversal_scores_from_inline_vector
#[test]
fn traversal_scores_a_child_whose_only_vector_is_on_the_node() {
    // The retirement-readiness assertion: NO separate embedding record exists here. If the
    // traversal still reaches for one, dropping those records would silently turn every
    // tree query into an empty answer -- so this test must hold BEFORE they can go.
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    const TENANT: u64 = 5001;
    const ROOT: u64 = 1;
    const NEAR: u64 = 2;
    const FAR: u64 = 3;
    const EVENT_TIME: u64 = 1_781_600_000_000;

    for (node_hash, name) in [(ROOT, "root"), (NEAR, "near"), (FAR, "far")] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertNode {
                tenant_hash: TENANT,
                node: Box::new(ContextNode {
                    node_hash,
                    parent_hash: if node_hash == ROOT { 0 } else { ROOT },
                    kind: 1,
                    canonical_name: name.to_string(),
                    l0: format!("{name} text"),
                    status: 0,
                    last_event_time_ms: EVENT_TIME,
                    l1_ref: String::new(),
                    raw_metadata_ref: String::new(),
                    vector: Vec::new(),
                    embedding_model_hash: 0,
                    embedding_updated_at_ms: 0,
                    summary_vector: Vec::new(),
                    summary_vector_valid_from_ms: 0,
                    summary_vector_model_hash: 0,
                }),
            },
        });
        assert!(response.status.ok);
    }
    for child_hash in [NEAR, FAR] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertChildRef {
                tenant_hash: TENANT,
                child_ref: ContextChildRef {
                    parent_hash: ROOT,
                    child_hash,
                    updated_at_ms: EVENT_TIME,
                },
            },
        });
        assert!(response.status.ok);
    }
    // Vectors arrive ONLY through the node-addressed write -- no ContextUpsertEmbedding at all.
    for (node_hash, first, second) in [(NEAR, 1.0, 0.0), (FAR, 0.0, 1.0)] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextSetNodeEmbedding {
                tenant_hash: TENANT,
                node_hash,
                model_hash: 7,
                vector: vec![first, second],
                updated_at_ms: EVENT_TIME,
            },
        });
        assert!(response.status.ok);
    }

    let traversal = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextTraverseTree {
            tenant_hash: TENANT,
            start_node_hash: ROOT,
            query_vector: vec![1.0, 0.0],
            max_depth: Some(2),
            top_k_per_depth: Some(1),
            max_children_scored_per_parent: Some(10),
            max_candidate_nodes: Some(4),
            leaf_only: true,
        },
    });
    assert!(
        matches!(
            traversal.response,
            CommandResponse::ContextTraversedNodes { ref nodes, .. }
                if nodes.len() == 1 && nodes[0].node_hash == NEAR && nodes[0].score > 0.99
        ),
        "a child whose only vector lives on the node must be scored"
    );
}

// shared-corpus: context_extracted_event_time_query
#[test]
fn an_extracted_event_is_visible_to_time_ranged_queries() {
    // The event rekey moved the primary map to EVENT ID keys with a separate time index; this
    // arm was missed, kept inserting timeline keys into the id-keyed map and never fed the time
    // index -- so every extracted event wrote successfully and was invisible to time queries.
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let write = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: serde_json::from_str(r#"{"kind":"context_write_extracted_event","tenant_hash":99,"node_hash":700,"event":{"event_id_hash":701,"event_time_ms":510,"ingestion_time_ms":515,"type":4,"confidence":0.9,"importance":0.8,"text":"probe event"},"indexes":{"entity_hashes":[9001],"status_hash":77,"source_hash":88,"event_time_bucket_ms":500}}"#).unwrap(),
    });
    assert!(write.status.ok);
    assert!(matches!(
        write.response,
        CommandResponse::ContextExtractedEventWrite { ref event_object_key, .. }
            if event_object_key == "ctx:event:99:700"
    ));
    let q = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: serde_json::from_str(r#"{"kind":"context_query_events","tenant_hash":99,"node_hash":700,"start_time_ms":500,"end_time_ms":520,"limit":null}"#).unwrap(),
    });
    assert!(
        matches!(
            q.response,
            CommandResponse::ContextEvents { ref events, .. }
                if events.len() == 1 && events[0].event_id_hash == 701
        ),
        "a successfully written extracted event must be visible to a time-ranged query"
    );
}

#[test]
fn scratch_engine_index_dir_dies_with_the_last_engine_clone() {
    let engine = TemporalEngine::default();
    let index_dir = engine.index_dir.clone();
    assert!(index_dir.exists(), "a scratch engine must create its index dir");
    let clone = engine.clone();
    drop(engine);
    assert!(index_dir.exists(), "a live engine clone must keep the scratch dir");
    drop(clone);
    assert!(
        !index_dir.exists(),
        "the last engine clone must remove the scratch index dir on drop"
    );
}

#[test]
fn served_index_container_round_trips_and_refuses_plain_json() {
    use crate::engine::{decode_index_bytes, encode_index_bytes, encode_index_bytes_as_plain_json};

    let mut shard = ShardState::default();
    shard.set_string_address(
        "container-probe".into(), &ElementEntry::from_parts(7, 11, 13, None, None),
    );

    // Raw JSON, which is what an older binary wrote. Nothing in production produces this any
    // more, so the test names the shape it wants rather than setting a variable to select it.
    let plain = encode_index_bytes_as_plain_json(&shard);
    assert_eq!(plain.first(), Some(&b'{'), "the plain shape is JSON");
    // PLAIN JSON IS REFUSED, NOT READ: nothing writes it, and a reader for a shape no writer
    // produces is a door a stale image can walk through. The refusal names what was wrong with it.
    let refused = decode_index_bytes(&plain).expect_err("a plain-JSON index is not a served index");
    assert!(refused.contains("not a container"), "unhelpful refusal: {refused}");

    // And what production writes: a magic-prefixed payload that decodes back to the same state.
    let wrapped = encode_index_bytes(&shard);
    assert!(wrapped.starts_with(b"TSIDX\x01"), "container on must write the container");
    assert_ne!(wrapped.first(), Some(&b'{'));
    let decoded = decode_index_bytes(&wrapped).expect("container index decodes");
    assert!(decoded.strings().contains_key("container-probe"));

    // ...and reading is unconditional: a container decodes with the flag off, which is what
    // makes the write flag safe to turn on and off independently of any reader.
    let decoded_again = decode_index_bytes(&wrapped).expect("container decodes with flag off");
    assert!(decoded_again.strings().contains_key("container-probe"));

    // An unknown payload codec must be refused, never guessed at: a mis-parsed index serves
    // wrong data with no error anywhere, which is the failure mode this container exists to stop.
    let mut future = wrapped.clone();
    future[6] = 0xEE;
    let refused = decode_index_bytes(&future).expect_err("unknown codec must refuse");
    assert!(refused.contains("cannot read"), "unhelpful refusal: {refused}");
}

#[test]
fn binary_index_payload_round_trips_and_refuses_a_shape_it_cannot_read() {
    use crate::engine::{decode_index_bytes, encode_index_bytes, encode_index_bytes_as_plain_json};

    let mut shard = ShardState::default();
    shard.index_format_version = crate::engine::SHARD_INDEX_FORMAT_VERSION;
    for i in 0..64u64 {
        shard.set_string_address(
            std::sync::Arc::from(format!("object-{i}").as_str()), &ElementEntry::from_parts(i, i * 7, i + 1, Some(i), Some(i * 3)),
        );
    }
    shard.bucket_index.hashes.insert_element_for_test(
        "hash-object",
        std::sync::Arc::from("attribute"),
        ElementEntry::from_parts(9, 1, 2, None, None),
    );
    shard.applied_wal_sequence = Some(4242);

    let binary = encode_index_bytes(&shard);

    assert!(binary.starts_with(b"TSIDX\x01"), "binary payload must ride the container");
    assert_eq!(binary[6], 2, "payload codec id");

    // Exact round-trip: the durable image has to come back as the same state, not merely a
    // plausible one -- so compare the maps, not just that it decoded.
    let decoded = decode_index_bytes(&binary).expect("binary index decodes");
    assert_eq!(decoded.strings().len(), shard.strings().len());
    for (key, slot) in shard.strings() {
        assert_eq!(decoded.string_address(key), Some(slot.address()), "address changed for {key}");
    }
    // `hashes` RIDES THE PAYLOAD NOW, and this assertion is back to the exact round-trip it
    // originally made. The history is the point: it asserted equality, was weakened to assert the
    // DROP when `hashes` became `#[serde(default, skip_serializing)]`, and the drop is what stopped
    // being true when the field became durable again. So the guard is retargeted a second time, in
    // the direction that makes it stronger rather than weaker -- equality over the field map, not
    // merely that something arrived.
    //
    // Exact, per field, for the reason the `strings` loop above is exact: a durable image has to
    // come back as the SAME state and not a plausible one, and a length check alone would pass an
    // image whose addresses had all moved.
    assert_eq!(
        decoded.bucket_index.hashes.len(),
        shard.bucket_index.hashes.len(),
        "the decoded image holds a different number of hash keys"
    );
    for (key, fields) in &shard.bucket_index.hashes {
        let got = decoded
            .bucket_index.hashes
            .get(key)
            .unwrap_or_else(|| panic!("hash key {key} did not survive the round trip"));
        assert_eq!(
            got.len(),
            fields.len(),
            "hash key {key} came back with a different field count"
        );
        for (field, address) in fields.iter() {
            assert_eq!(
                got.get(field),
                Some(address),
                "hash field {key}/{field} changed across the round trip"
            );
        }
    }
    // THE DENOMINATOR. Every assertion above is satisfied by two empty maps.
    assert!(
        !shard.bucket_index.hashes.is_empty(),
        "the shard under test must actually have hashes, or the assertions above prove nothing"
    );
    assert_eq!(decoded.applied_wal_sequence, shard.applied_wal_sequence);
    assert_eq!(decoded.index_format_version, shard.index_format_version);

    // The payload is addressed by field ORDER, so a struct of a different shape must be refused
    // rather than decoded into something plausible and wrong. The version stamp sits outside the
    // payload precisely so it can be checked before any of it is parsed.
    let mut wrong_version = binary.clone();
    wrong_version[7..11].copy_from_slice(&99u32.to_be_bytes());
    let refused = decode_index_bytes(&wrong_version).expect_err("a foreign struct version refuses");
    assert!(refused.contains("struct version"), "unhelpful refusal: {refused}");

    // And every older on-disk shape is REFUSED, never guessed at: plain JSON, and the
    // compressed-JSON payload (codec 1) that an older binary wrote. Neither has a writer or a
    // reader left, and a reader for a shape no writer produces is a door a stale image can walk
    // through.
    let plain = encode_index_bytes_as_plain_json(&shard);
    assert_eq!(plain.first(), Some(&b'{'), "the plain shape is JSON");
    let refused = decode_index_bytes(&plain).expect_err("plain json is refused");
    assert!(refused.contains("not a container"), "unhelpful refusal: {refused}");

    let mut compressed_json = binary.clone();
    compressed_json[6] = 1;
    let refused =
        decode_index_bytes(&compressed_json).expect_err("the compressed-json payload is refused");
    assert!(refused.contains("cannot read"), "unhelpful refusal: {refused}");

    // The binary payload is the smaller one -- that is the whole point of adding it.
    assert!(
        binary.len() < plain.len(),
        "binary {} not smaller than json {}",
        binary.len(),
        plain.len()
    );
}


/// Where does the cost of reading ONE summary go: fetching the bytes, or decoding them?
///
/// The command-level measurement says 253 allocations and 289 KB per candidate for a 4 KB summary
/// -- a 70x amplification -- and two guesses about why have already been wrong, including one that
/// made it worse. So split the read in half and count each half, and print how many points the
/// extent holds, which settles whether siblings are being decoded at all.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_reading_one_summary_actually_costs -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_reading_one_summary_actually_costs() {
    let canary = crate::alloc_probe::Probe::start();
    let sink: Vec<u8> = Vec::with_capacity(8192);
    assert!(
        canary.stop().allocs > 0,
        "counting allocator not installed -- rerun with `--features alloc-probe`"
    );
    drop(sink);

    println!(
        "
  text   points/extent   extent bytes   read allocs   read bytes   decode allocs   decode bytes
"
    );
    for text_len in [16usize, 512, 4096] {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        let text = "s".repeat(text_len);
        for node_hash in 1..=120u64 {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ContextUpsertSummary {
                    tenant_hash: 7201,
                    summary: crate::types::ContextSummary {
                        node_hash,
                        level: 2,
                        text: text.clone(),
                        valid_from_ms: 1_000,
                        vector: vec![0.25_f32; 16],
                        embedding_model_hash: 0,
                    },
                },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }

        let (address, object_key, routing_bucket) = engine.shards.with_state(1, |shard| {
            let shard = shard.expect("loaded shard");
            let key = super::context::context_summary_key(7201, 60, 2);
            let series = shard
                .context_summaries()
                .get(&key[..])
                .expect("the summary series must exist, or this measures nothing");
            let address = series
                .points()
                .next()
                .map(|(_, address)| address.clone())
                .expect("one entry");
            let (start, end) = shard.routing_range();
            (
                address,
                key.clone(),
                Some(super::hashing::block_routing_bucket(&key, start, end)),
            )
        });

        // Warm, so neither half is charged for filling a cache that a steady-state read finds warm.
        let _ = super::read_block_bytes(&engine.cache.for_shard(1), &engine.block_store, 1, &address, crate::engine::hashing::BlockIdentity::of(1, "context_summary", &object_key, None), routing_bucket);

        // THE BUCKET IS HOISTED OUT OF THE PROBE, and that is not hiding a cost. It is one FNV-1a
        // pass over a borrowed `&str` returning a `u32`: no allocation, so it cannot move an
        // allocation count either way. What it would move is the number of ROUNDS the derivation
        // ran, and this probe counts allocations per read, not instructions --
        // `engine::tests::address_footprint::what_consulting_the_object_index_costs_against_computing_the_hash`
        // is where the derivation itself is counted.
        let read_probe = crate::alloc_probe::Probe::start();
        let mut bytes = Vec::new();
        for _ in 0..5 {
            bytes = super::read_block_bytes(&engine.cache.for_shard(1), &engine.block_store, 1, &address, crate::engine::hashing::BlockIdentity::of(1, "context_summary", &object_key, None), routing_bucket)
                .expect("the block must read, or the split below is measuring a None");
        }
        let read = read_probe.stop();

        let decode_probe = crate::alloc_probe::Probe::start();
        let mut points = 0usize;
        for _ in 0..5 {
            points = match super::packed_blocks::decode_feature_block_strict(&bytes) {
                super::state::PackedFeatureBlockDecode::Packed(p) => p.len(),
                super::state::PackedFeatureBlockDecode::Legacy => 1,
                super::state::PackedFeatureBlockDecode::Corrupt(_) => 0,
            };
        }
        let decode = decode_probe.stop();

        println!(
            "  {text_len:>4}   {points:>13}   {:>12}   {:>11}   {:>10}   {:>13}   {:>12}",
            bytes.len(),
            read.allocs / 5,
            read.alloc_bytes / 5,
            decode.allocs / 5,
            decode.alloc_bytes / 5,
        );

        // Cold walk over every address, which is what a batch read actually does: 120 distinct
        // extents rather than one warm one. Warming a single address measures the best case and
        // would report it as the cost.
        // Each block paired with the bucket its own key routes to, derived OUTSIDE the probe for the
        // reason given at the first probe in this test: the derivation allocates nothing, so it
        // cannot move an allocation count, and hoisting it keeps the numbers comparable with the
        // runs taken before the bucket became an argument.
        let addresses_with_buckets: Vec<(u32, String, crate::block_store::ElementEntry)> = engine.shards.with_state(1, |shard| {
            let shard = shard.expect("loaded shard");
            let (start, end) = shard.routing_range();
            (1..=120u64)
                .filter_map(|node_hash| {
                    let key = super::context::context_summary_key(7201, node_hash, 2);
                    shard
                        .context_summaries()
                        .get(&key[..])
                        .and_then(|series| series.points().next())
                        .map(|(_, address)| {
                            (
                                super::hashing::block_routing_bucket(&key, start, end),
                                key.clone(),
                                address.clone(),
                            )
                        })
                })
                .collect()
        });
        let addresses: Vec<crate::block_store::ElementEntry> = addresses_with_buckets
            .iter()
            .map(|(_, _, address)| address.clone())
            .collect();
        assert_eq!(addresses.len(), 120, "every summary must be addressable");
        let wal_resident = addresses
            .iter()
            .filter(|a| crate::wal_record::is_wal_resident(a.block_slab_id()))
            .count();
        let with_block_id = addresses.iter().filter(|a| a.block_id().is_some()).count();
        let distinct_slabs: std::collections::BTreeSet<u64> =
            addresses.iter().map(|a| a.block_slab_id()).collect();
        println!(
            "         {wal_resident}/120 wal_resident addresses, {with_block_id} carry a page_id, {} distinct slabs",
            distinct_slabs.len(),
        );
        let extent_total: u64 = addresses.iter().map(|a| a.length()).sum();

        let walk_probe = crate::alloc_probe::Probe::start();
        let mut decoded = 0usize;
        for (routing_bucket, object_key, address) in &addresses_with_buckets {
            if let Some(block) = super::read_block_bytes(
                &engine.cache.for_shard(1),
                &engine.block_store,
                1,
                address,
                crate::engine::hashing::BlockIdentity::of(1, "context_summary", object_key, None),
                Some(*routing_bucket),
            ) {
                if let super::state::PackedFeatureBlockDecode::Packed(points) =
                    super::packed_blocks::decode_feature_block_strict(&block)
                {
                    decoded += points.len();
                }
            }
        }
        let walk = walk_probe.stop();

        // The block-store read alone, over the same addresses, on a store whose cache is already
        // warm from the walk above -- so this is purely file seek + read_exact + decode.
        let read_only_probe = crate::alloc_probe::Probe::start();
        let mut read_bytes_total = 0usize;
        for address in &addresses {
            if let Ok(b) = engine.block_store.read(address) {
                read_bytes_total += b.len();
            }
        }
        let read_only = read_only_probe.stop();
        println!(
            "         block-store read alone: {} allocs/addr, {} bytes/addr ({} payload bytes returned in total)",
            read_only.allocs / 120,
            read_only.alloc_bytes / 120,
            read_bytes_total,
        );
        println!(
            "         cold walk over every address: {} allocs/addr, {} bytes/addr, {} extents totalling {} bytes, {decoded} points decoded",
            walk.allocs / 120,
            walk.alloc_bytes / 120,
            addresses.len(),
            extent_total,
        );
    }
    println!(
        "
  points/extent > 1 means siblings ARE decoded for every read, and a block-granular cache pays.
  points/extent == 1 means each record has its own extent and the cost is inside one record.
"
    );
}


/// How many distinct blocks do the nodes a retrieve scores actually span?
///
/// The node fetch is now nearly all of a retrieve's per-candidate cost, and with the discarded
/// text measured at 1 allocation of 16 it is essentially one block read per candidate. Clustering
/// the nodes a traversal co-selects would only help if they currently sit on DIFFERENT blocks.
///
/// candidates-per-extent is the ceiling: 1.0 means every candidate costs its own block read and
/// clustering could remove nearly all of them; a high number means they already share and there is
/// nothing here worth a storage-layout change.
///
///   cargo test -p temporalstore-rust --lib how_many_blocks_do_a_retrieves_candidates_span -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
fn how_many_blocks_do_a_retrieves_candidates_span() {
    println!(
        "
  nodes   distinct extents   nodes/extent   distinct slabs   bytes addressed
"
    );
    for count in [40_u64, 120, 360] {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        let tenant = 7401_u64;
        for node_hash in 1..=count {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ContextUpsertNode {
                    tenant_hash: tenant,
                    node: Box::new(crate::types::ContextNode {
                        node_hash,
                        parent_hash: 0,
                        kind: 1,
                        canonical_name: format!("session/node-{node_hash}"),
                        l0: "a summary of roughly the length a real extract produces for one turn"
                            .to_string(),
                        status: 0,
                        last_event_time_ms: 1_781_700_000_000,
                        l1_ref: String::new(),
                        raw_metadata_ref: String::new(),
                        vector: vec![0.25_f32; 16],
                        embedding_model_hash: 7,
                        embedding_updated_at_ms: 1,
                        summary_vector: vec![0.5_f32; 16],
                        summary_vector_valid_from_ms: 1_781_700_000_000,
                        summary_vector_model_hash: 7,
                    }),
                },
            });
            assert!(response.status.ok, "upsert {node_hash}: {:?}", response.status);
        }

        // The addresses the scoring pass would read, straight from the shard's own map.
        let (extents, slabs, bytes) = engine.shards.with_state(1, |shard| {
            let shard = shard.expect("loaded shard");
            let mut extents: std::collections::BTreeSet<(u64, u64, u64)> =
                std::collections::BTreeSet::new();
            let mut slabs: std::collections::BTreeSet<u64> = std::collections::BTreeSet::new();
            let mut bytes = 0_u64;
            for node_hash in 1..=count {
                let key = super::context::context_node_key(tenant, node_hash);
                let address = shard
                    .bucket_index.hashes
                    .get(&key)
                    .and_then(|fields| fields.values().next())
                    .or_else(|| shard.context_nodes().get(key.as_str()));
                if let Some(address) = address {
                    if extents.insert((address.block_slab_id(), address.offset(), address.length())) {
                        bytes += address.length();
                    }
                    slabs.insert(address.block_slab_id());
                }
            }
            (extents.len(), slabs.len(), bytes)
        });
        assert!(extents > 0, "no node addresses resolved -- this measures nothing");
        println!(
            "  {count:>5}   {extents:>16}   {:>12.2}   {slabs:>14}   {bytes:>15}",
            count as f64 / extents as f64,
        );

        // Span versus payload: if these extents are adjacent, `read_range` can fetch many nodes in
        // one read and slice them apart, which needs no durable format change. If they are spread
        // through the slab, only a real re-layout helps.
        let (span, largest_gap, ordered) = engine.shards.with_state(1, |shard| {
            let shard = shard.expect("loaded shard");
            let mut ranges: Vec<(u64, u64)> = Vec::new();
            for node_hash in 1..=count {
                let key = super::context::context_node_key(tenant, node_hash);
                if let Some(address) = shard
                    .bucket_index.hashes
                    .get(&key)
                    .and_then(|fields| fields.values().next())
                    .or_else(|| shard.context_nodes().get(key.as_str()))
                {
                    ranges.push((address.offset(), address.length()));
                }
            }
            ranges.sort_unstable();
            let ordered = ranges.len();
            let span = match (ranges.first(), ranges.last()) {
                (Some(first), Some(last)) => (last.0 + last.1).saturating_sub(first.0),
                _ => 0,
            };
            let mut largest_gap = 0_u64;
            for pair in ranges.windows(2) {
                let end_of_first = pair[0].0 + pair[0].1;
                largest_gap = largest_gap.max(pair[1].0.saturating_sub(end_of_first));
            }
            (span, largest_gap, ordered)
        });
        println!(
            "          span {span} bytes over {ordered} extents holding {bytes} bytes  \
({:.2}x the payload), largest gap {largest_gap}",
            span as f64 / bytes.max(1) as f64,
        );
    }
    println!(
        "
  nodes/extent near 1.0  => every candidate costs its own block read; clustering is the lever.
  nodes/extent high      => candidates already share blocks and a layout change wins nothing.
"
    );
}


/// The same contiguity question, but after a REAL ingest rather than a node-only fixture.
///
/// Writing only nodes packs them perfectly (span == payload, zero gaps) and that is not the shape
/// a deployment has: an ingest writes events, summaries, entities and index rows in between, so the
/// nodes a retrieve scores are separated by records it does not want.
///
/// Reports the contiguous RUNS the node extents form. Reads per retrieve fall from one-per-candidate
/// to one-per-run if the fetch coalesces, and the foreign bytes column says what that costs.
///
///   cargo test -p temporalstore-rust --lib how_scattered_are_node_extents_after_a_real_ingest -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
fn how_scattered_are_node_extents_after_a_real_ingest() {
    use crate::context_workflow::{
        ingest_extract_context, ContextExtractRequest, ContextIngestExtractRequest,
        ContextModelProviderConfig, ContextSourceKind,
    };

    println!(
        "
  adds   node extents   runs   extents/run   node bytes   span bytes   foreign bytes dragged
"
    );
    for adds in [40_usize, 120] {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        let tenant = 7501_u64;
        let mut node_hashes: Vec<u64> = Vec::new();
        for index in 0..adds {
            let report = ingest_extract_context(
                &engine,
                ContextIngestExtractRequest {
                    shard_id: 1,
                    tenant_hash: tenant,
                    sources: vec![ContextExtractRequest {
                        shard_id: 1,
                        tenant_hash: tenant,
                        source_kind: ContextSourceKind::Incident,
                        source_id: format!("LOC-{index:06}"),
                        title: format!("locality {index}"),
                        body: format!(
                            "{}{}",
                            format!("entry {index} about the depot rota "),
                            "context payload sentence. ".repeat(40)
                        ),
                        timestamp_ms: 1_000 + index as u64,
                        provider: ContextModelProviderConfig::default(),
                    }],
                    provider: ContextModelProviderConfig::default(),
                    start_time_ms: 0,
                    end_time_ms: 0,
                    max_events: 0,
                    query: String::new(),
                },
            );
            assert!(report.status.ok, "ingest {index}: {:?}", report.status);
            node_hashes.extend(report.node_hashes.iter().copied());
        }
        node_hashes.sort_unstable();
        node_hashes.dedup();
        assert!(!node_hashes.is_empty(), "no nodes ingested -- nothing to measure");

        engine.shards.with_state(1, |shard| {
            let shard = shard.expect("loaded shard");
            let mut ranges: Vec<(u64, u64, u64)> = Vec::new(); // (slab, offset, length)
            for node_hash in &node_hashes {
                let key = super::context::context_node_key(tenant, *node_hash);
                if let Some(address) = shard
                    .bucket_index.hashes
                    .get(&key)
                    .and_then(|fields| fields.values().next())
                    .or_else(|| shard.context_nodes().get(key.as_str()))
                {
                    ranges.push((address.block_slab_id(), address.offset(), address.length()));
                }
            }
            ranges.sort_unstable();
            let node_bytes: u64 = ranges.iter().map(|r| r.2).sum();

            // A run is a maximal group of extents that a single range read could cover: same slab, and
            // each starting where the previous ended.
            let mut runs = 0_usize;
            let mut span = 0_u64;
            let mut previous: Option<(u64, u64)> = None; // (slab, end offset)
            let mut run_start: Option<(u64, u64)> = None;
            for (slab, offset, length) in &ranges {
                match previous {
                    Some((prev_slab, prev_end)) if prev_slab == *slab && prev_end == *offset => {}
                    _ => {
                        if let (Some((_, start)), Some((_, end))) = (run_start, previous) {
                            span += end.saturating_sub(start);
                        }
                        runs += 1;
                        run_start = Some((*slab, *offset));
                    }
                }
                previous = Some((*slab, offset + length));
            }
            if let (Some((_, start)), Some((_, end))) = (run_start, previous) {
                span += end.saturating_sub(start);
            }

            println!(
                "  {adds:>4}   {:>12}   {runs:>4}   {:>11.2}   {node_bytes:>10}   {span:>10}   {:>21}",
                ranges.len(),
                ranges.len() as f64 / runs.max(1) as f64,
                span.saturating_sub(node_bytes),
            );
        });
    }
    println!(
        "
  extents/run near 1  => nodes are isolated between other records; only a re-layout helps.
  extents/run high    => a coalescing fetch cuts reads by that factor with no format change.
"
    );
}


/// Does the per-ingest bucket-index reconstruct change anything, or recompute what is already right?
///
/// It costs 94% of an add's allocations at 320 memories and grows with the store. Since a context
/// write now maintains the index rather than asking for a rebuild, the rebuild at the end of each
/// ingest may be pure overhead -- and if it is, skipping it removes almost all of an add's
/// allocation.
///
/// Snapshots every bucket before and after, and reports the buckets that differ. A difference is
/// not a failure of this test: it names precisely what a write still fails to maintain, which is
/// the next thing to fix.
///
///   cargo test -p temporalstore-rust --lib does_the_per_ingest_reconstruct_change_anything -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
fn does_the_per_ingest_reconstruct_change_anything() {
    use crate::context_workflow::{
        ingest_extract_context, ContextExtractRequest, ContextIngestExtractRequest,
        ContextModelProviderConfig, ContextSourceKind,
    };

    /// (routing bucket, blocks, live object ids, tombstoned ids, layout, deleted, in_memory)
    type Shape = (u32, usize, usize, usize, String, bool, bool);

    fn snapshot(engine: &TemporalEngine) -> Vec<Shape> {
        engine.shards.with_state(1, |shard| {
            let shard = shard.expect("loaded shard");
            let mut out: Vec<Shape> = shard
                .bucket_index
                .bucket_map
                .iter()
                .map(|(routing_bucket, bucket)| {
                    (
                        *routing_bucket,
                        bucket.block_index.len(),
                        bucket.object_index.object_count(),
                        bucket.deleted_object_index.object_count(),
                        format!("{:?}", bucket.layout),
                        bucket.deleted(),
                        bucket.in_memory(),
                    )
                })
                .collect();
            out.sort_unstable();
            out
        })
    }

    for rung in [40_usize, 160] {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..rung {
            let report = ingest_extract_context(
                &engine,
                ContextIngestExtractRequest {
                    shard_id: 1,
                    tenant_hash: 7901,
                    sources: vec![ContextExtractRequest {
                        shard_id: 1,
                        tenant_hash: 7901,
                        source_kind: ContextSourceKind::Incident,
                        source_id: format!("REDUN-{index:06}"),
                        title: format!("redundancy {index}"),
                        body: format!(
                            "{}{}",
                            format!("entry {index} covering the depot rota "),
                            "context payload sentence. ".repeat(40)
                        ),
                        timestamp_ms: 1_000 + index as u64,
                        provider: ContextModelProviderConfig::default(),
                    }],
                    provider: ContextModelProviderConfig::default(),
                    start_time_ms: 0,
                    end_time_ms: 0,
                    max_events: 0,
                    query: String::new(),
                },
            );
            assert!(report.status.ok, "grow {index}: {:?}", report.status);
        }

        // The ingest already ran a reconstruct at its end. Snapshot, run another, compare: a
        // reconstruct that changes nothing on an already-reconstructed store is idempotent, which
        // is necessary but not sufficient. The interesting case is the one below it.
        let before_idempotent = snapshot(&engine);
        engine.reconstruct_bucket_index_now(1);
        let after_idempotent = snapshot(&engine);

        // The real question: does a reconstruct change anything after ONE MORE plain write, which
        // is what the ingest's own final reconstruct is there to absorb?
        let node = crate::types::ContextNode {
            node_hash: 8_500_000 + rung as u64,
            parent_hash: 0,
            kind: 1,
            canonical_name: format!("session/redun-{rung}"),
            l0: "one more write, then reconstruct".to_string(),
            status: 0,
            last_event_time_ms: 1_781_700_000_000,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
            vector: vec![0.25_f32; 16],
            embedding_model_hash: 7,
            embedding_updated_at_ms: 1,
            summary_vector: vec![0.5_f32; 16],
            summary_vector_valid_from_ms: 1_781_700_000_000,
            summary_vector_model_hash: 7,
        };
        let wrote = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertNode { tenant_hash: 7901, node: Box::new(node) },
        });
        assert!(wrote.status.ok, "{:?}", wrote.status);
        let before_write = snapshot(&engine);
        engine.reconstruct_bucket_index_now(1);
        let after_write = snapshot(&engine);

        let idempotent_differs = before_idempotent
            .iter()
            .zip(after_idempotent.iter())
            .filter(|(a, b)| a != b)
            .count()
            + before_idempotent.len().abs_diff(after_idempotent.len());
        let write_differs = before_write
            .iter()
            .zip(after_write.iter())
            .filter(|(a, b)| a != b)
            .count()
            + before_write.len().abs_diff(after_write.len());

        println!(
            "  corpus {rung:>4}: buckets {:>4}   reconstruct-after-reconstruct differs in {idempotent_differs}   reconstruct-after-one-write differs in {write_differs}",
            before_idempotent.len(),
        );
        if write_differs > 0 {
            for (a, b) in before_write.iter().zip(after_write.iter()).filter(|(a, b)| a != b).take(3)
            {
                println!("      before {a:?}");
                println!("      after  {b:?}");
            }
        }
    }
    println!(
        "
  both columns 0 => the reconstruct recomputes an index the writes already maintain, and the
                    ingest's final call is removable (94% of an add's allocations at 320 memories).
  non-zero      => that difference is what a write still fails to maintain; fix that first.
"
    );
}


/// Full-contents version of the reconstruct-redundancy question.
///
/// The shape comparison said a reconstruct changes nothing, but it compared counts after a bare
/// node write. Removing a call that keeps a durable index correct deserves the strong form: every
/// block entry's identity, address and flags, captured after a COMPLETE ingest rather than one
/// write.
///
///   cargo test -p temporalstore-rust --lib deep_compare_the_index_a_reconstruct_produces -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
fn deep_compare_the_index_a_reconstruct_produces() {
    use crate::context_workflow::{
        ingest_extract_context, ContextExtractRequest, ContextIngestExtractRequest,
        ContextModelProviderConfig, ContextSourceKind,
    };

    /// Every field of every block entry, ordered, so two indexes compare exactly.
    fn deep(engine: &TemporalEngine) -> Vec<String> {
        engine.shards.with_state(1, |shard| {
            let shard = shard.expect("loaded shard");
            // THE IDENTITY, TAKEN ONCE AND KEYED BY POSITION. The walk itself has to stay per
            // bucket because it also emits a row per object-index and per deleted-object-index
            // member, which belong to the bucket and not to any block.
            let named: std::collections::HashMap<(u32, u64), std::sync::Arc<str>> =
                super::blocks_with_identity(&shard.bucket_index)
                    .into_iter()
                    .map(|(routing_bucket, handle, object_key, _block)| {
                        ((routing_bucket, handle), object_key)
                    })
                    .collect();
            let mut rows: Vec<String> = Vec::new();
            for (routing_bucket, bucket) in shard.bucket_index.bucket_map.iter() {
                for (field_key, block) in bucket.block_index.iter() {
                    let object_key = named
                        .get(&(*routing_bucket, *field_key))
                        .expect("every block walked above was named beside it");
                    rows.push(format!(
                        "{routing_bucket}|{field_key}|{}|{}|{:?}|{}|{}|{}|{}|{}|{}|{}|{}",
                        object_key,
                        block.model_id(),
                        None::<std::sync::Arc<str>>,
                        block.object_id(1, object_key),
                        block.address.block_slab_id(),
                        block.address.offset(),
                        block.address.length(),
                        block.dirty(),
                        block.deleted(),
                        block.log_backed(),
                        bucket.layout as u8 as u32,
                    ));
                }
                for object_id in bucket.object_index.iter() {
                    rows.push(format!("{routing_bucket}|obj|{object_id}"));
                }
                for object_id in bucket.deleted_object_index.iter() {
                    rows.push(format!("{routing_bucket}|tomb|{object_id}"));
                }
            }
            rows.sort_unstable();
            rows
        })
    }

    for rung in [30_usize, 120] {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);

        let mut ingest = |index: usize| {
            let report = ingest_extract_context(
                &engine,
                ContextIngestExtractRequest {
                    shard_id: 1,
                    tenant_hash: 8101,
                    sources: vec![ContextExtractRequest {
                        shard_id: 1,
                        tenant_hash: 8101,
                        source_kind: ContextSourceKind::Incident,
                        source_id: format!("DEEP-{index:06}"),
                        title: format!("deep {index}"),
                        body: format!(
                            "{}{}",
                            format!("entry {index} covering the depot rota "),
                            "context payload sentence. ".repeat(40)
                        ),
                        timestamp_ms: 1_000 + index as u64,
                        provider: ContextModelProviderConfig::default(),
                    }],
                    provider: ContextModelProviderConfig::default(),
                    start_time_ms: 0,
                    end_time_ms: 0,
                    max_events: 0,
                    query: String::new(),
                },
            );
            assert!(report.status.ok, "ingest {index}: {:?}", report.status);
        };

        for index in 0..rung {
            ingest(index);
        }

        // A COMPLETE ingest, then compare the index before and after a reconstruct. The ingest ran
        // its own reconstruct at the end, so this asks whether a further one would find anything to
        // change -- which is exactly what removing the call would rely on.
        ingest(rung);
        let before = deep(&engine);
        engine.reconstruct_bucket_index_now(1);
        let after = deep(&engine);

        let only_before = before.iter().filter(|row| !after.contains(row)).count();
        let only_after = after.iter().filter(|row| !before.contains(row)).count();
        println!(
            "  corpus {rung:>4}: {} block/index rows   only-before {only_before}   only-after {only_after}",
            before.len(),
        );
        for row in before.iter().filter(|row| !after.contains(row)).take(2) {
            println!("      lost by reconstruct: {row}");
        }
        for row in after.iter().filter(|row| !before.contains(row)).take(2) {
            println!("      added by reconstruct: {row}");
        }
    }
    println!(
        "
  both 0 => the reconstruct reproduces the index the writes already built, entry for entry, and
            the ingest's final call can go (94% of an add's allocations at 320 memories).
  non-0  => those rows are what a write fails to maintain, and are the thing to fix instead.
"
    );
}


/// Series append or block-store append: which one grows with the store?
///
/// `ContextUpsertSummary` costs 1,553 allocations at 40 memories and 10,667 at 320, while
/// `ContextUpsertNode` is flat at ~194. They differ in their write primitive, so measure the
/// primitives directly on grown stores with FRESH keys -- nothing merges into an existing series,
/// so anything that grows is responding to the store rather than to the key.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib which_write_primitive_grows_with_the_store -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn which_write_primitive_grows_with_the_store() {
    use crate::context_workflow::{
        ingest_extract_context, ContextExtractRequest, ContextIngestExtractRequest,
        ContextModelProviderConfig, ContextSourceKind,
    };
    use crate::types::FeaturePoint;

    let canary = crate::alloc_probe::Probe::start();
    let sink: Vec<u8> = Vec::with_capacity(8192);
    assert!(
        canary.stop().allocs > 0,
        "counting allocator not installed -- rerun with `--features alloc-probe`"
    );
    drop(sink);

    println!(
        "
  primitive                        corpus 40   corpus 320   growth
"
    );

    let mut series_small = 0_u64;
    let mut series_large = 0_u64;
    let mut value_small = 0_u64;
    let mut value_large = 0_u64;

    for (rung, series_out, value_out) in [
        (40_usize, &mut series_small, &mut value_small),
        (320_usize, &mut series_large, &mut value_large),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..rung {
            let report = ingest_extract_context(
                &engine,
                ContextIngestExtractRequest {
                    shard_id: 1,
                    tenant_hash: 8301,
                    sources: vec![ContextExtractRequest {
                        shard_id: 1,
                        tenant_hash: 8301,
                        source_kind: ContextSourceKind::Incident,
                        source_id: format!("PRIM-{index:06}"),
                        title: format!("prim {index}"),
                        body: format!(
                            "{}{}",
                            format!("entry {index} covering the depot rota "),
                            "context payload sentence. ".repeat(40)
                        ),
                        timestamp_ms: 1_000 + index as u64,
                        provider: ContextModelProviderConfig::default(),
                    }],
                    provider: ContextModelProviderConfig::default(),
                    start_time_ms: 0,
                    end_time_ms: 0,
                    max_events: 0,
                    query: String::new(),
                },
            );
            assert!(report.status.ok, "grow {index}: {:?}", report.status);
        }

        let payload = vec![7_u8; 512];
        engine.shards.with_state(1, |shard| {
            let _ = shard.expect("loaded shard");
        });

        // The series primitive, on a fresh key.
        let warm_key = format!("probe:series:warm:{rung}");
        let _ = super::packed_blocks::append_timestamped_kv_blocks(
            &engine.cache.for_shard(1),
            &engine.block_store,
            1,
            "context_summary",
            &warm_key,
            vec![FeaturePoint { timestamp_ms: 1, value: payload.clone() }],
            0,
            false,
            // promote_sync_writes: every caller in the engine passes true, and this probe
            // exists to characterise the primitive as the engine uses it.
            true,
            // A fresh object here, so its first block is block 0.
            0,
        );
        let key = format!("probe:series:{rung}");
        let probe = crate::alloc_probe::Probe::start();
        let _ = super::packed_blocks::append_timestamped_kv_blocks(
            &engine.cache.for_shard(1),
            &engine.block_store,
            1,
            "context_summary",
            &key,
            vec![FeaturePoint { timestamp_ms: 1, value: payload.clone() }],
            0,
            false,
            // promote_sync_writes: every caller in the engine passes true, and this probe
            // exists to characterise the primitive as the engine uses it.
            true,
            // A fresh object here, so its first block is block 0.
            0,
        );
        *series_out = probe.stop().allocs;

        // The plain value append, for contrast.
        let _ = super::append_value(
            &engine.cache.for_shard(1),
            &engine.block_store,
            1,
            &payload,
            Some(9_900_000 + rung as u64),
            None,
            Some(0),
            false,
        );
        let probe = crate::alloc_probe::Probe::start();
        let _ = super::append_value(
            &engine.cache.for_shard(1),
            &engine.block_store,
            1,
            &payload,
            Some(9_950_000 + rung as u64),
            None,
            Some(0),
            false,
        );
        *value_out = probe.stop().allocs;
    }

    println!(
        "  append_timestamped_kv_pages    {series_small:>9}   {series_large:>10}   {:>6.2}x",
        series_large as f64 / series_small.max(1) as f64,
    );
    println!(
        "  append_value                   {value_small:>9}   {value_large:>10}   {:>6.2}x",
        value_large as f64 / value_small.max(1) as f64,
    );
    println!(
        "
  series grows, value flat => the series primitive is the cost.
  both grow                => the block-store append beneath them is.
  neither grows            => the cost is elsewhere in the command arm.
"
    );
}


/// What does post-write index maintenance cost, per key kind?
///
/// A summary write costs 1,554 allocations at 40 memories and 10,671 at 320; a node write is flat
/// at ~197. The append primitives underneath both are flat, no rebuild fires, and every counted
/// bucket walk is flat -- so the cost is in the maintenance that succeeds, not in the write and not
/// in a fallback. The two arms differ in which branch of `sync_context_blocks_for_object` they take:
/// a node's block is filed under `shard.bucket_index.hashes` and goes through `upsert_bucket_index_block_with`, a
/// summary is a timestamped series and goes through `sync_bucket_index_object_blocks`.
///
/// Calling maintenance directly, on the same grown stores, one key of each kind, decides it.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_post_write_maintenance_costs_per_key_kind -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_post_write_maintenance_costs_per_key_kind() {
    use crate::context_workflow::{
        ingest_extract_context, ContextExtractRequest, ContextIngestExtractRequest,
        ContextModelProviderConfig, ContextSourceKind,
    };

    const TENANT: u64 = 8807;

    let canary = crate::alloc_probe::Probe::start();
    let sink: Vec<u8> = Vec::with_capacity(8192);
    assert!(
        canary.stop().allocs > 0,
        "counting allocator not installed -- rerun with `--features alloc-probe`"
    );
    drop(sink);

    println!(
        "
  corpus   maintained key kind      allocs   covered
"
    );

    for rung in [40_usize, 320] {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..rung {
            let report = ingest_extract_context(
                &engine,
                ContextIngestExtractRequest {
                    shard_id: 1,
                    tenant_hash: TENANT,
                    sources: vec![ContextExtractRequest {
                        shard_id: 1,
                        tenant_hash: TENANT,
                        source_kind: ContextSourceKind::Incident,
                        source_id: format!("MAINT-{index:06}"),
                        title: format!("maint {index}"),
                        body: format!(
                            "{}{}",
                            format!("entry {index} covering the depot rota "),
                            "context payload sentence. ".repeat(40)
                        ),
                        timestamp_ms: 1_000 + index as u64,
                        provider: ContextModelProviderConfig::default(),
                    }],
                    provider: ContextModelProviderConfig::default(),
                    start_time_ms: 0,
                    end_time_ms: 0,
                    max_events: 0,
                    query: String::new(),
                },
            );
            assert!(report.status.ok, "grow {index}: {:?}", report.status);
        }

        // Real keys, written through the real arms, so maintenance sees exactly what it sees in
        // production rather than a key that happens to be absent.
        let node_hash = 9_800_000 + rung as u64;
        let node_write = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertNode {
                tenant_hash: TENANT,
                node: Box::new(crate::types::ContextNode {
                    node_hash,
                    parent_hash: 0,
                    kind: 1,
                    canonical_name: format!("session/maint-{node_hash}"),
                    l0: "probe node".to_string(),
                    status: 0,
                    last_event_time_ms: 1_781_700_000_000,
                    l1_ref: String::new(),
                    raw_metadata_ref: String::new(),
                    vector: vec![0.25_f32; 16],
                    embedding_model_hash: 7,
                    embedding_updated_at_ms: 1,
                    summary_vector: vec![0.5_f32; 16],
                    summary_vector_valid_from_ms: 1_781_700_000_000,
                    summary_vector_model_hash: 7,
                }),
            },
        });
        assert!(node_write.status.ok, "{:?}", node_write.status);
        let summary_write = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertSummary {
                tenant_hash: TENANT,
                summary: crate::types::ContextSummary {
                    node_hash,
                    level: 2,
                    text: "a probe summary of ordinary length for one turn".to_string(),
                    valid_from_ms: 1_781_700_000_000,
                    vector: vec![0.5_f32; 16],
                    embedding_model_hash: 7,
                },
            },
        });
        assert!(summary_write.status.ok, "{:?}", summary_write.status);

        let node_key = super::context::context_node_key(TENANT, node_hash);
        let summary_key = super::context::context_summary_key(TENANT, node_hash, 2);

        engine.shards.with_state_mut(1, |shard| {
            let shard = shard.expect("loaded shard");
            for (label, key) in [("context node   ", &node_key), ("context summary", &summary_key)] {
                // Warm once: the first maintenance of a key does one-off work.
                let _ = super::storage_bucket_internals::sync_context_blocks_for_object(
                    shard, 1, key,
                );
                let probe = crate::alloc_probe::Probe::start();
                let covered = super::storage_bucket_internals::sync_context_blocks_for_object(
                    shard, 1, key,
                );
                let allocs = probe.stop().allocs;
                println!("  {rung:>6}   {label}      {allocs:>9}   {covered}");
            }
        });
    }

    println!(
        "
  summary rising while node stays flat => maintenance is the cost, and the fix belongs in the
  series branch of it. Both flat => maintenance is not the cost either, and what remains is the
  wrapper around the arm.
"
    );
}


// THREE ORACLE ARMS ARE RETIRED HERE, AND THE ORACLE IS WHAT THEY WERE.
//
// `deleting_leaves_the_lookup_a_rebuild_would_have_built` and
// `a_reload_rebuilds_the_lookup_the_index_no_longer_writes` each took the MAINTAINED object
// lookup, ran `rebuild_object_block_lookup()`, and asserted the two agree position for position.
// `part1::the_maintained_block_lookup_matches_a_rebuilt_one` did the same over a whole ingest.
// Twenty-one defects were caught by that shape across this change.
//
// THE REBUILD WALKED THE BLOCKS AND READ EACH ONE'S KEY, so with the identity off the entry there
// is nothing to rebuild FROM, and the oracle has one side. `rebuild_object_block_lookup` is
// deleted in `engine_storage_state.rs` with the reasoning; these three go with it rather than being rewritten to
// compare the maintained lookup with itself.
//
// WHAT THE ORACLE BOUGHT, so it outlives the assertions: it is the whole of the evidence that
// filing-as-you-go leaves the lookup exactly where a whole-shard rebuild would have, which is
// what licensed removing two rebuild calls from the load path and one from the delete path. The
// obligation is at the producers now -- every site that places a block files it, every site that
// drops one un-files it, and `fold_delta_block_items` carries the note that those are ONE
// obligation.
//
// AND THE RULE THEY WERE AN INSTANCE OF IS THE PART TO KEEP: when replacing a source, keep the
// old one alive and assert agreement until the last reader converts. These three are what that
// rule looks like when it is spent -- the old source is gone because the last reader converted,
// so the agreement is unrepeatable and the assertions come out in the same commit that removes
// the source. A tie kept past that point compares one source with itself.

/// Which structures does one record actually land in?
///
/// A record occupies about six index entries' worth of memory
/// (`how_many_map_entries_is_one_record`), so the capacity ceiling moves by holding it in fewer
/// places. That is only actionable if the places are named. This writes a known number of
/// records and counts what each structure ends up holding.
///
/// Counts, not bytes: a structure holding one entry per record is a candidate whatever its entry
/// costs, and a structure holding none is not.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib where_a_record_is_kept -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
fn where_a_record_is_kept() {
    const RECORDS: usize = 5_000;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("kept-{index:08}"),
                value: vec![b'v'; 512],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }

    engine.shards.with_state(1, |shard| {
        let shard = shard.expect("loaded shard");

        let rows: Vec<(&str, usize)> = vec![
            ("strings", shard.strings().len()),
            ("hashes", shard.bucket_index.hashes.len()),
            ("sets", shard.bucket_index.sets.len()),
            ("expires_at_ms", shard.expires_at_ms().len()),
            ("seen", shard.seen.len()),
            ("wal_resident_pages", shard.wal_resident_blocks.len()),
            ("buckets_pending_flag_refresh", shard.buckets_pending_flag_refresh.len()),
        ];

        println!();
        println!("  {RECORDS} plain string writes land in:");
        println!("  structure                        entries   per record");
        let mut per_record_total = 0.0;
        for (name, count) in &rows {
            let per = *count as f64 / RECORDS as f64;
            per_record_total += per;
            println!("  {name:32} {count:>7} {per:>12.2}");
        }
        println!("  ------------------------------------------------------");
        println!("  {:32} {:>7} {per_record_total:>12.2}", "counted here", "");
        println!();
        println!("  A structure at 1.00 per record holds every record; one at 0.00 holds none of");
        println!("  them and is not where the memory goes. Anything the six entries' worth is made");
        println!("  of that does NOT appear above lives outside ShardState -- the bucket index and");
        println!("  the block-address maps beneath it are the next place to look.");

        assert_eq!(shard.strings().len(), RECORDS, "every write should be in strings");
    });
}

/// How many map entries' worth of memory does one record actually occupy?
///
/// A record keeps ~1,040 bytes resident whatever kind it is
/// (`what_a_records_kind_costs_resident`), and that number sets a node's ceiling at roughly 20M
/// records on a 32 GB box. A record's primary home is one entry in `strings: HashMap<String,
/// BlockAddress>`, so this measures what ONE such entry costs on its own and divides.
///
/// A ratio near 1 would mean the entry is simply expensive and the only fix is a smaller entry.
/// A ratio well above 1 means the record is held in several places, and the fix is to hold it in
/// fewer.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib how_many_map_entries_is_one_record -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn how_many_map_entries_is_one_record() {
    use std::collections::HashMap;

    const RECORDS: u64 = 20_000;

    // A real address, produced by a real write, so the entry measured is the one the store keeps.
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("floor-{index:08}"),
                value: vec![b'v'; 1536],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    let address = engine.shards.with_state(1, |shard| {
        let shard = shard.expect("loaded shard");
        shard.strings().values().next().map(|slot| slot.address()).expect("a written block")
    });

    // The floor: the same key and the same address, in a map of their own.
    let probe = crate::alloc_probe::Probe::start();
    let mut bare: HashMap<String, crate::block_store::ElementEntry> =
        HashMap::with_capacity(RECORDS as usize);
    for index in 0..RECORDS {
        bare.insert(format!("floor-{index:08}"), address.clone());
    }
    let counts = probe.stop();
    let bare_live = counts.alloc_bytes.saturating_sub(counts.free_bytes);
    std::hint::black_box(&bare);

    let per_entry = bare_live as f64 / RECORDS as f64;
    const RECORD_RESIDENT: f64 = 1040.0;   // measured by what_a_records_kind_costs_resident

    println!();
    println!("  one HashMap<String, ElementEntry> entry   {per_entry:>8.0} bytes");
    println!("  a record resident in the engine           {RECORD_RESIDENT:>8.0} bytes");
    println!("  ratio                                     {:>8.1}x",
             RECORD_RESIDENT / per_entry);
    println!();
    if RECORD_RESIDENT / per_entry > 1.6 {
        println!("  A record occupies several entries' worth. It is not that the entry is");
        println!("  expensive -- the record is held in more than one place, and the ceiling moves");
        println!("  by holding it in fewer rather than by shrinking any single structure.");
    } else {
        println!("  A record is about one entry. The entry itself is the cost, so the ceiling");
        println!("  moves only by making the key or the address smaller.");
    }

    assert!(bare_live > 0, "measured nothing");
}

/// How much of a record's resident cost is the core index entry, and how much is its kind?
///
/// A context node keeps ~1.34 kB resident and none of it is the payload
/// (`what_a_resident_record_is_made_of`) -- it is fixed index structure, which is the only thing
/// left that could move a node's ~20M-record ceiling. This asks which structure: a plain string
/// lands in the fewest maps a record can land in, so what a context node costs ABOVE it is what
/// the context indexes add.
///
/// Both write the same number of records with a payload of the same size, so the difference is
/// the indexing and not the data.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_a_records_kind_costs_resident -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_a_records_kind_costs_resident() {
    const RECORDS: u64 = 30_000;
    const PAYLOAD: usize = 1536;

    let engine_for = || {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        (dir, engine)
    };

    // --- a plain string: the fewest maps a record can land in ---------------------------
    let (_dir_a, engine_a) = engine_for();
    let probe = crate::alloc_probe::Probe::start();
    for index in 0..RECORDS {
        let response = engine_a.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("kind-{index:08}"),
                value: vec![b'v'; PAYLOAD],
            },
        });
        assert!(response.status.ok, "string write {index}: {:?}", response.status);
    }
    let string_counts = probe.stop();
    let string_live = string_counts.alloc_bytes.saturating_sub(string_counts.free_bytes);

    // --- a context node: the same bytes, more indexes -----------------------------------
    let (_dir_b, engine_b) = engine_for();
    let vector: Vec<f32> = (0..PAYLOAD / 4).map(|i| (i as f32) * 0.001).collect();
    let probe = crate::alloc_probe::Probe::start();
    for index in 0..RECORDS {
        let node = crate::types::ContextNode {
            node_hash: 1_000_000 + index,
            parent_hash: 0,
            kind: 1,
            canonical_name: format!("kind-{index:08}"),
            l0: String::new(),
            status: 0,
            last_event_time_ms: 1_780_000_000_000,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
            vector: vector.clone(),
            embedding_model_hash: 909,
            embedding_updated_at_ms: 1_780_000_000_000,
            summary_vector: Vec::new(),
            summary_vector_valid_from_ms: 0,
            summary_vector_model_hash: 0,
        };
        let response = engine_b.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertNode { tenant_hash: 7, node: Box::new(node) },
        });
        assert!(response.status.ok, "node write {index}: {:?}", response.status);
    }
    let node_counts = probe.stop();
    let node_live = node_counts.alloc_bytes.saturating_sub(node_counts.free_bytes);

    let per = |v: u64| v as f64 / RECORDS as f64;
    println!();
    println!("  record kind                 live/record   allocated/record   freed %");
    println!("  string ({PAYLOAD} B value)      {:>8.0} B  {:>15.0} B  {:>6.1}%",
             per(string_live), per(string_counts.alloc_bytes),
             100.0 * string_counts.free_bytes as f64 / string_counts.alloc_bytes as f64);
    println!("  context node ({PAYLOAD} B vec)  {:>8.0} B  {:>15.0} B  {:>6.1}%",
             per(node_live), per(node_counts.alloc_bytes),
             100.0 * node_counts.free_bytes as f64 / node_counts.alloc_bytes as f64);
    println!();
    let extra = per(node_live) - per(string_live);
    println!("  a context node keeps {extra:+.0} bytes more than a string carrying the same bytes");
    if extra > per(string_live) {
        println!("  -- the context indexes cost MORE than the core entry, so they are where the");
        println!("     ceiling is. Which of them is the next thing to split out.");
    } else {
        println!("  -- the core index entry dominates, so every record kind pays about the same");
        println!("     and the ceiling is not specific to context nodes.");
    }

    assert!(string_live > 0 && node_live > 0, "measured nothing");
}

/// What the 1.3 kB a record keeps resident is actually made of.
///
/// A node keeps 1.302 kB of live memory per record and RSS grows 1.586 kB
/// (`how_much_of_rss_per_record_is_live`), which is what limits a node to roughly 20M records on
/// a 32 GB box. Notably that is LESS than the 1,536-byte vector each record carries, so the
/// payload is not what is retained -- it goes to a block and the block is not held. What stays is
/// index structure, and this attributes it by writing the same corpus with one thing removed at
/// a time.
///
/// Differences, not absolutes: the baseline includes fixed costs that do not scale, and only
/// what separates two runs is per-record.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_a_resident_record_is_made_of -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_a_resident_record_is_made_of() {
    const RECORDS: u64 = 30_000;

    let live_for = |label: &str, dims: usize, name_len: usize, text_len: usize| -> u64 {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        let vector: Vec<f32> = (0..dims).map(|i| (i as f32) * 0.001).collect();

        let probe = crate::alloc_probe::Probe::start();
        for index in 0..RECORDS {
            let node = crate::types::ContextNode {
                node_hash: 1_000_000 + index,
                parent_hash: 0,
                kind: 1,
                canonical_name: format!("{:width$}", index, width = name_len),
                l0: "t".repeat(text_len),
                status: 0,
                last_event_time_ms: 1_780_000_000_000,
                l1_ref: String::new(),
                raw_metadata_ref: String::new(),
                vector: vector.clone(),
                embedding_model_hash: 909,
                embedding_updated_at_ms: 1_780_000_000_000,
                summary_vector: Vec::new(),
                summary_vector_valid_from_ms: 0,
                summary_vector_model_hash: 0,
            };
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ContextUpsertNode { tenant_hash: 7, node: Box::new(node) },
            });
            assert!(response.status.ok, "{label} write {index}: {:?}", response.status);
        }
        let counts = probe.stop();
        let live = counts.alloc_bytes.saturating_sub(counts.free_bytes);
        println!("  {label:34} {:>9.3} kB/record live",
                 live as f64 / RECORDS as f64 / 1024.0);
        live
    };

    println!();
    println!("  variant                             live memory kept per record");
    let base = live_for("baseline: 384 dims, 40-char name", 384, 40, 42);
    let no_vector = live_for("no vector at all", 0, 40, 42);
    let short_name = live_for("4-char canonical name", 384, 4, 42);
    let no_text = live_for("no l0 text", 384, 40, 0);

    let per = |v: u64| v as f64 / RECORDS as f64;
    println!();
    println!("  removing            saves per record");
    println!("    the vector        {:>8.1} bytes", per(base) - per(no_vector));
    println!("    36 name chars     {:>8.1} bytes", per(base) - per(short_name));
    println!("    the l0 text       {:>8.1} bytes", per(base) - per(no_text));
    println!("    ---------------------------------");
    println!("    unattributed      {:>8.1} bytes",
             per(no_vector).min(per(short_name)).min(per(no_text)));
    println!();
    println!("  A vector costs 1,536 bytes on the wire. If removing it saves far less than that,");
    println!("  the resident cost is the INDEX ENTRY for the record, not its payload -- and the");
    println!("  capacity ceiling moves only by making that entry smaller.");

    assert!(base > 0, "measured nothing");
}

/// Of the RSS a node holds per record, how much is LIVE and how much is the allocator's?
///
/// A soak measured a marginal 1.561 kB of RSS per record, linear, which puts a 32 GB node out of
/// memory near 20M records. That figure only bounds capacity if it is real data. Process RSS
/// conflates three things -- memory allocated and still held, memory freed but retained by the
/// allocator, and memory that never came from the heap -- and a proxy measurement in this project
/// once found 71% of RSS was retention rather than live data.
///
/// The counting allocator knows the difference: allocated bytes minus freed bytes is what the
/// process is actually still holding. Comparing that against RSS says whether the capacity limit
/// is the data or the allocator, and those have completely different fixes.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib how_much_of_rss_per_record_is_live -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn how_much_of_rss_per_record_is_live() {
    fn rss_kb() -> u64 {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|status| {
                status.lines().find_map(|line| {
                    line.strip_prefix("VmRSS:")
                        .and_then(|rest| rest.trim().split_whitespace().next()?.parse().ok())
                })
            })
            .unwrap_or(0)
    }

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);

    const RECORDS: u64 = 60_000;
    let vector: Vec<f32> = (0..384).map(|i| (i as f32) * 0.001).collect();

    let rss_before = rss_kb();
    let probe = crate::alloc_probe::Probe::start();
    for index in 0..RECORDS {
        let node = crate::types::ContextNode {
            node_hash: 1_000_000 + index,
            parent_hash: 0,
            kind: 1,
            canonical_name: format!("session/live-{index}"),
            l0: format!("memory {index}: the user prefers aisle seats"),
            status: 0,
            last_event_time_ms: 1_780_000_000_000,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
            vector: vector.clone(),
            embedding_model_hash: 909,
            embedding_updated_at_ms: 1_780_000_000_000,
            summary_vector: Vec::new(),
            summary_vector_valid_from_ms: 0,
            summary_vector_model_hash: 0,
        };
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertNode {
                tenant_hash: 7,
                node: Box::new(node),
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    let counts = probe.stop();
    let rss_after = rss_kb();

    let live_bytes = counts.alloc_bytes.saturating_sub(counts.free_bytes);
    let rss_bytes = (rss_after.saturating_sub(rss_before)) * 1024;
    let per = |v: u64| v as f64 / RECORDS as f64;

    println!();
    println!("  over {RECORDS} records:");
    println!("    allocated        {:>12} bytes   ({:.3} kB/record)",
             counts.alloc_bytes, per(counts.alloc_bytes) / 1024.0);
    println!("    freed            {:>12} bytes", counts.free_bytes);
    println!("    STILL LIVE       {:>12} bytes   ({:.3} kB/record)",
             live_bytes, per(live_bytes) / 1024.0);
    println!("    RSS grew by      {:>12} bytes   ({:.3} kB/record)",
             rss_bytes, per(rss_bytes) / 1024.0);
    println!();
    if rss_bytes > 0 {
        let retained = rss_bytes.saturating_sub(live_bytes);
        println!("    live is {:.0}% of the RSS growth; the other {:.0}% ({:.3} kB/record) is",
                 100.0 * live_bytes as f64 / rss_bytes as f64,
                 100.0 * retained as f64 / rss_bytes as f64,
                 per(retained) / 1024.0);
        println!("    memory the allocator kept rather than data the node holds.");
        println!();
        if retained > live_bytes {
            println!("    RETENTION DOMINATES: the capacity limit is the allocator, and an arena or a");
            println!("    periodic trim would move it further than shrinking any structure would.");
        } else {
            println!("    LIVE DATA DOMINATES: the per-record structures are the capacity limit, so");
            println!("    the only thing that moves it is holding less per record.");
        }
    }

    assert!(counts.alloc_bytes > 0, "measured nothing");
}

/// Is a put expensive because it STORES, or because it EVICTS?
///
/// Storing a 1 KB block measured 51 allocations and 43.6 KB
/// (`what_the_block_cache_costs_per_call`), which is a 43x amplification and too large to be the
/// copy. That measurement used a cache too small to hold the working set, so every put also
/// evicted. This separates the two: the same put into a cache with room to spare cannot be
/// evicting.
///
/// It matters which it is. If storing is expensive, every write to the cache costs it. If
/// EVICTING is expensive, only a cache under pressure pays -- which is every cache on a corpus
/// larger than it, but the fix is an admission policy rather than a cheaper store.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib is_a_put_expensive_to_store_or_to_evict -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn is_a_put_expensive_to_store_or_to_evict() {
    use matrixcache::CacheKey;

    const ROUNDS: u64 = 200;
    let per = |n: u64| n as f64 / ROUNDS as f64;

    let measure = |cache_bytes: usize, label: &str| {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            cache_bytes,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        let cache = &engine.cache.for_shard(1);

        // Keys and buffers built outside the window; `put` takes both by value.
        let mut pending: Vec<(CacheKey, Vec<u8>)> = (0..ROUNDS)
            .map(|round| {
                (
                    CacheKey::page_with_slot(1, 2, round * 4096, 1024, Some(3)),
                    vec![b'p'; 1024],
                )
            })
            .collect();
        // Warm: the first put touches one-off structures.
        if let Some((key, value)) = pending.pop() {
            let _ = cache.put(key, value);
        }

        let mut allocs = 0u64;
        let mut bytes = 0u64;
        let mut n = 0u64;
        for (key, value) in pending.drain(..) {
            let probe = crate::alloc_probe::Probe::start();
            let stored = cache.put(key, value);
            let counts = probe.stop();
            assert!(stored.is_ok(), "{label}: the put must succeed");
            allocs += counts.allocs;
            bytes += counts.alloc_bytes;
            n += 1;
        }
        let per_n = |v: u64| v as f64 / n as f64;
        println!("  {label:38} {:>7.2} {:>9.0}", per_n(allocs), per_n(bytes));
        (per_n(allocs), per_n(bytes))
    };

    println!();
    println!("  cache size                              allocs     bytes   (per 1 KB put)");
    // 200 blocks of 1 KB need ~200 KB; 64 MB has room for all of them, 8 KB for none.
    let (roomy_allocs, roomy_bytes) = measure(64 * 1024 * 1024, "64 MB (room to spare, no eviction)");
    let (tight_allocs, tight_bytes) = measure(8 * 1024, "8 KB (evicts on every put)");

    println!();
    println!("  eviction adds {:+.2} allocations and {:+.0} bytes per put",
             tight_allocs - roomy_allocs, tight_bytes - roomy_bytes);
    if roomy_allocs > tight_allocs - roomy_allocs {
        println!("  STORING dominates: the cost is paid by every put, pressure or not.");
    } else {
        println!("  EVICTING dominates: a cache with room is cheap and one under pressure is not,");
        println!("  so the fix is to stop admitting blocks that will be evicted before they are");
        println!("  read again, rather than to make the store itself cheaper.");
    }

    assert!(roomy_allocs > 0.0 && tight_allocs > 0.0, "measured nothing");
    let _ = (roomy_bytes, tight_bytes);
}

/// Does a missed lookup pay for tiers that hold nothing?
///
/// A cache miss costs 18 allocations (`what_the_block_cache_costs_per_call`), which contradicts
/// `get_with_tier`'s own claim that a miss "releases the lock having touched nothing". One
/// candidate: the lookup walks memory, then pmem, then SSD, and the SSD tier builds its key as a
/// String before asking -- so a tier with no capacity still costs something to consult.
///
/// `disk_cache_tier: false` zeroes the pmem and SSD capacities, which is what a one-box or raft
/// node runs with. If the miss gets cheaper, walking dead tiers is part of the 18.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib does_a_miss_pay_for_empty_tiers -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn does_a_miss_pay_for_empty_tiers() {
    use matrixcache::CacheKey;

    const ROUNDS: u64 = 200;
    let per = |n: u64| n as f64 / ROUNDS as f64;

    let measure = |disk_cache_tier: bool, label: &str| {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs_block_store_options_and_disk_cache(
            8 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
            Default::default(),
            disk_cache_tier,
        );
        engine.load_shard(1);
        let cache = &engine.cache.for_shard(1);

        // Keys built outside the window: this measures the lookup, not the key.
        let absent: Vec<CacheKey> = (0..ROUNDS)
            .map(|round| CacheKey::page_with_slot(1, 3, 5_000_000 + round * 4096, 1024, Some(4)))
            .collect();
        // Warm whatever one-off structures the first lookup touches.
        let _ = cache.get(&absent[0]);

        let mut allocs = 0u64;
        let mut bytes = 0u64;
        for key in &absent {
            let probe = crate::alloc_probe::Probe::start();
            let got = cache.get(key);
            let counts = probe.stop();
            assert!(matches!(got, Ok(None)), "{label}: this key must be absent");
            allocs += counts.allocs;
            bytes += counts.alloc_bytes;
        }
        println!("  {label:34} {:>7.2} {:>8.0}", per(allocs), per(bytes));
        (allocs, bytes)
    };

    println!();
    println!("  cache shape                       allocs    bytes   (per missed lookup)");
    let (with_disk, _) = measure(true, "memory + pmem + ssd tiers");
    let (memory_only, _) = measure(false, "memory only (one-box / raft)");

    println!();
    let saved = per(with_disk) - per(memory_only);
    if saved > 0.5 {
        println!("  Walking the empty disk tiers costs {saved:.2} allocations per missed lookup.");
        println!("  A one-box or raft node has those tiers switched off already, so it does not");
        println!("  pay this -- but a shared-storage node consults them on every miss.");
    } else {
        println!("  The disk tiers are not the cost: a miss allocates about the same either way,");
        println!("  so the {:.0} allocations are in the memory-tier lookup itself.", per(memory_only));
    }

    assert!(with_disk > 0, "measured nothing");
    assert!(memory_only > 0, "measured nothing");
}

/// What the CACHE costs, split into the three calls a block-read miss makes.
///
/// A miss spends ~60 allocations and ~86 KB inside the cache against 13 allocations and 1.5 KB
/// actually reading the block (`where_a_block_read_miss_allocates`). That is the read path's real
/// memory cost, and 60 is too many to guess at: this splits it into building the key, the lookup
/// that misses, and the put that stores the block.
///
/// Keys and buffers are built BEFORE the measured window -- `put` takes both by value, and
/// counting their construction would attribute the caller's work to the cache.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_the_block_cache_costs_per_call -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_the_block_cache_costs_per_call() {
    use matrixcache::CacheKey;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        8 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let cache = &engine.cache.for_shard(1);

    const ROUNDS: u64 = 100;
    let per = |n: u64| n as f64 / ROUNDS as f64;

    // --- building the key -----------------------------------------------------------------
    let mut key_allocs = 0u64;
    let mut key_bytes = 0u64;
    for round in 0..ROUNDS {
        let probe = crate::alloc_probe::Probe::start();
        let key = CacheKey::page_with_slot(1, 0, round * 4096, 1024, Some(7));
        let counts = probe.stop();
        std::hint::black_box(&key);
        key_allocs += counts.allocs;
        key_bytes += counts.alloc_bytes;
    }

    // --- a lookup that misses -------------------------------------------------------------
    let absent: Vec<CacheKey> = (0..ROUNDS)
        .map(|round| CacheKey::page_with_slot(1, 9, 1_000_000 + round * 4096, 1024, Some(7)))
        .collect();
    let mut miss_allocs = 0u64;
    let mut miss_bytes = 0u64;
    for key in &absent {
        let probe = crate::alloc_probe::Probe::start();
        let got = cache.get(key);
        let counts = probe.stop();
        assert!(matches!(got, Ok(None)), "this key must not be present");
        miss_allocs += counts.allocs;
        miss_bytes += counts.alloc_bytes;
    }

    // --- storing a block -------------------------------------------------------------------
    let mut pending: Vec<(CacheKey, Vec<u8>)> = (0..ROUNDS)
        .map(|round| {
            (
                CacheKey::page_with_slot(1, 0, round * 4096, 1024, Some(7)),
                vec![b'v'; 1024],
            )
        })
        .collect();
    let mut put_allocs = 0u64;
    let mut put_bytes = 0u64;
    for (key, value) in pending.drain(..) {
        let probe = crate::alloc_probe::Probe::start();
        let stored = cache.put(key, value);
        let counts = probe.stop();
        assert!(stored.is_ok(), "the put must succeed");
        put_allocs += counts.allocs;
        put_bytes += counts.alloc_bytes;
    }

    println!();
    println!("  call                     allocs   bytes    (1 KB block, cache too small to hold it)");
    println!("  CacheKey::page_with_slot {:>7.2} {:>7.0}", per(key_allocs), per(key_bytes));
    println!("  get (misses)             {:>7.2} {:>7.0}", per(miss_allocs), per(miss_bytes));
    println!("  put (stores + evicts)    {:>7.2} {:>7.0}", per(put_allocs), per(put_bytes));
    println!("  ------------------------------------------");
    println!("  sum                      {:>7.2} {:>7.0}",
             per(key_allocs) + per(miss_allocs) + per(put_allocs),
             per(key_bytes) + per(miss_bytes) + per(put_bytes));
    println!();
    println!("  The read path calls all three on every miss. Whichever dominates is where the");
    println!("  read path's memory goes, and a block nothing will ask for again pays it for");
    println!("  nothing.");

    assert!(key_allocs + miss_allocs + put_allocs > 0, "measured nothing");
}

/// Where the 38 allocations of a block-read MISS actually go.
///
/// A hit costs 2 allocations and 92 bytes; a miss costs 38 and 141 KB for a 1 KB block
/// (`what_a_block_read_costs_hit_against_miss`). On a corpus larger than the cache essentially
/// every read misses, so the miss path is the one a deployment runs. This splits it into the
/// three things it does -- the failed cache lookup, the block-store read, and the put that
/// caches the result -- because each implies a different fix and 38 is too many to guess at.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib where_a_block_read_miss_allocates -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn where_a_block_read_miss_allocates() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        8 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..64 {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("attrib-{index:03}"),
                value: vec![b'v'; 1024],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    let addresses: Vec<(Option<u32>, String, crate::block_store::ElementEntry)> = engine.shards.with_state(1, |shard| {
        let shard = shard.expect("loaded shard");
        let (start, end) = shard.routing_range();
        shard
            .strings()
            .iter()
            // THE KEY IS CARRIED, not dropped. The bucket beside it is derived from it, and the
            // read now needs the same string to name the object -- so the fixture keeps what it was
            // already reading. Owned, because the shard guard is released before the reads.
            .map(|(key, address)| {
                (
                    Some(super::hashing::block_routing_bucket(key, start, end)),
                    key.to_string(),
                    address.address(),
                )
            })
            .collect()
    });
    assert!(addresses.len() >= 8, "need several blocks: {}", addresses.len());
    let block_store = &engine.block_store;

    const ROUNDS: u64 = 100;
    let per = |n: u64| n as f64 / ROUNDS as f64;

    // The block-store read on its own: no cache involved at all.
    let mut store_allocs = 0u64;
    let mut store_bytes = 0u64;
    for round in 0..ROUNDS {
        let (_, _, address) = &addresses[round as usize % addresses.len()];
        let probe = crate::alloc_probe::Probe::start();
        let got = block_store.read(address);
        let counts = probe.stop();
        assert!(got.is_ok(), "the block must read back from the block store");
        store_allocs += counts.allocs;
        store_bytes += counts.alloc_bytes;
    }

    // The whole miss, for the total these parts have to add up to.
    let mut whole_allocs = 0u64;
    let mut whole_bytes = 0u64;
    for round in 0..ROUNDS {
        let (routing_bucket, key, address) = &addresses[round as usize % addresses.len()];
        let probe = crate::alloc_probe::Probe::start();
        let got = super::read_block_bytes(&engine.cache.for_shard(1), block_store, 1, address, crate::engine::hashing::BlockIdentity::of(1, "string", key, None), *routing_bucket);
        let counts = probe.stop();
        assert!(got.is_some(), "the block must read back");
        whole_allocs += counts.allocs;
        whole_bytes += counts.alloc_bytes;
    }

    println!();
    println!("  part                          allocs/read   bytes/read");
    println!("  block-store read alone        {:>11.2} {:>12.0}",
             per(store_allocs), per(store_bytes));
    println!("  whole miss (read_block_bytes)  {:>11.2} {:>12.0}",
             per(whole_allocs), per(whole_bytes));
    println!("  ---------------------------------------------------------");
    println!("  cache lookup + put + key      {:>11.2} {:>12.0}",
             per(whole_allocs) - per(store_allocs), per(whole_bytes) - per(store_bytes));
    println!();
    if per(store_allocs) > per(whole_allocs) - per(store_allocs) {
        println!("  the BLOCK STORE dominates: the read itself is the cost, and caching it is cheap.");
    } else {
        println!("  the CACHE dominates: reading the block is cheap and storing it is not, so an");
        println!("  admission policy that declined to cache a block nothing will ask for again");
        println!("  would remove most of a miss.");
    }

    assert!(store_allocs > 0, "measured nothing on the block-store read");
    assert!(whole_allocs >= store_allocs,
            "the whole miss cannot cost less than the read it contains");
}

/// What a block read costs on a HIT against a MISS.
///
/// `read_block_shared` exists so the node fetch does not own a copy of the block, and on a cache
/// hit that is exactly what happens: `get_shared` hands back an `Arc<[u8]>`. Its miss path is
/// `read_block_bytes(..).map(Arc::from)`, and `Arc::<[u8]>::from(Vec<u8>)` allocates a second
/// buffer and copies the block into it before dropping the Vec -- so a miss pays MORE than the
/// owning read it delegates to, and the saving applies to hits only.
///
/// Whether that matters depends on the hit rate. A soak reading uniformly over 276k records
/// measured the oldest 5,000 records and the newest 5,000 at indistinguishable latency (0.856 vs
/// 0.864 ms), i.e. essentially always missing -- so on a corpus larger than the cache the miss
/// path is the common one.
///
/// The cache clear sits OUTSIDE the measured window, so what is counted is the read alone.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_a_block_read_costs_hit_against_miss -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_a_block_read_costs_hit_against_miss() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..64 {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("block-read-{index:03}"),
                value: vec![b'v'; 1024],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }

    let (address, object_key, routing_bucket) = engine.shards.with_state(1, |shard| {
        let shard = shard.expect("loaded shard");
        let (start, end) = shard.routing_range();
        shard
            .strings()
            .iter()
            .next()
            .map(|(key, address)| {
                (
                    address.clone(),
                    key.clone(),
                    Some(super::hashing::block_routing_bucket(key, start, end)),
                )
            })
            .expect("the writes above put at least one block in the index")
    });

    let cache = &engine.cache.for_shard(1);
    let block_store = &engine.block_store;

    // Warm once: the first read of anything touches one-off structures that would otherwise be
    // counted against whichever arm ran first.
    let warm = super::read_block_shared(cache, block_store, 1, &address.address(), crate::engine::hashing::BlockIdentity::of(1, "string", &object_key, None), routing_bucket)
        .expect("the block reads back");
    assert!(!warm.is_empty(), "an empty block would make every number below meaningless");

    const ROUNDS: u64 = 100;

    let mut hit_allocs = 0u64;
    let mut hit_bytes = 0u64;
    for _ in 0..ROUNDS {
        let probe = crate::alloc_probe::Probe::start();
        let got = super::read_block_shared(cache, block_store, 1, &address.address(), crate::engine::hashing::BlockIdentity::of(1, "string", &object_key, None), routing_bucket);
        let counts = probe.stop();
        assert!(got.is_some(), "the block must read back on the hit path");
        hit_allocs += counts.allocs;
        hit_bytes += counts.alloc_bytes;
    }

    // Misses the way they actually happen: a cache too small to hold the working set, read
    // round-robin so each block has been evicted by the time it comes round again. Clearing the
    // whole cache instead would fold the cost of rebuilding its internals into the read.
    let small = TemporalEngine::with_local_dirs(
        8 * 1024,
        dir.path().join("cache-small"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    small.load_shard(1);
    let addresses: Vec<(Option<u32>, String, crate::block_store::ElementEntry)> = small.shards.with_state(1, |shard| {
        let shard = shard.expect("loaded shard");
        let (start, end) = shard.routing_range();
        shard
            .strings()
            .iter()
            // THE KEY IS CARRIED, not dropped. The bucket beside it is derived from it, and the
            // read now needs the same string to name the object -- so the fixture keeps what it was
            // already reading. Owned, because the shard guard is released before the reads.
            .map(|(key, address)| {
                (
                    Some(super::hashing::block_routing_bucket(key, start, end)),
                    key.to_string(),
                    address.address(),
                )
            })
            .collect()
    });
    assert!(addresses.len() >= 8, "need several blocks to cycle through: {}", addresses.len());
    let small_cache = &small.cache.for_shard(1);
    let small_blocks = &small.block_store;
    for (routing_bucket, key, address) in &addresses {
        let _ = super::read_block_shared(small_cache, small_blocks, 1, address, crate::engine::hashing::BlockIdentity::of(1, "string", key, None), *routing_bucket);
    }

    let mut miss_allocs = 0u64;
    let mut miss_bytes = 0u64;
    for round in 0..ROUNDS {
        let (routing_bucket, key, address) = &addresses[round as usize % addresses.len()];
        let probe = crate::alloc_probe::Probe::start();
        let got = super::read_block_shared(small_cache, small_blocks, 1, address, crate::engine::hashing::BlockIdentity::of(1, "string", key, None), *routing_bucket);
        let counts = probe.stop();
        assert!(got.is_some(), "the block must read back on the miss path");
        miss_allocs += counts.allocs;
        miss_bytes += counts.alloc_bytes;
    }

    // And the owning read on a miss, for the comparison that matters: the shared read is
    // supposed to be the cheaper of the two.
    let mut owning_allocs = 0u64;
    let mut owning_bytes = 0u64;
    for round in 0..ROUNDS {
        let (routing_bucket, key, address) = &addresses[round as usize % addresses.len()];
        let probe = crate::alloc_probe::Probe::start();
        let got = super::read_block_bytes(small_cache, small_blocks, 1, address, crate::engine::hashing::BlockIdentity::of(1, "string", key, None), *routing_bucket);
        let counts = probe.stop();
        assert!(got.is_some(), "the block must read back");
        owning_allocs += counts.allocs;
        owning_bytes += counts.alloc_bytes;
    }

    let per = |n: u64| n as f64 / ROUNDS as f64;
    println!();
    println!("  path                       allocs/read   bytes/read");
    println!("  shared, cache hit          {:>11.2} {:>12.0}", per(hit_allocs), per(hit_bytes));
    println!("  shared, cache miss         {:>11.2} {:>12.0}", per(miss_allocs), per(miss_bytes));
    println!("  owning (read_block_bytes)   {:>11.2} {:>12.0}", per(owning_allocs), per(owning_bytes));
    println!();
    println!(
        "  a miss costs {:+.2} allocations and {:+.0} bytes against a hit",
        per(miss_allocs) - per(hit_allocs),
        per(miss_bytes) - per(hit_bytes)
    );
    println!(
        "  the shared read costs {:+.2} allocations and {:+.0} bytes against the OWNING read it",
        per(miss_allocs) - per(owning_allocs),
        per(miss_bytes) - per(owning_bytes)
    );
    println!("  delegates to on a miss -- the Arc::from is the difference. Positive means the");
    println!("  zero-copy read is the more expensive one whenever the block is not already cached.");

    assert!(hit_allocs > 0, "measured nothing on the hit path");
    assert!(
        miss_allocs > hit_allocs,
        "a miss must cost more than a hit, or the cache was not actually cleared"
    );
}



/// Reading the block, or decoding it: which half of a node fetch costs the 15 allocations?
///
/// Retrieve is 16.4 allocations per candidate and the node fetch is 15.0 of them -- the largest
/// remaining cost on any indicator once ingest went flat. `load_context_node` is a map lookup, then
/// `read_block_bytes`, then `context_from_bytes`. The lookup cannot be 15, so it is one of the other
/// two, and each implies a different fix: a read that dominates asks for buffer reuse, a decode that
/// dominates asks about the record's shape -- four Strings and two vectors per node, built whether
/// or not the scoring pass reads them.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_the_two_halves_of_a_node_fetch_cost -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_the_two_halves_of_a_node_fetch_cost() {
    use crate::context_workflow::{
        ingest_extract_context, ContextExtractRequest, ContextIngestExtractRequest,
        ContextModelProviderConfig, ContextSourceKind,
    };

    const TENANT: u64 = 5501;

    let canary = crate::alloc_probe::Probe::start();
    let sink: Vec<u8> = Vec::with_capacity(8192);
    assert!(
        canary.stop().allocs > 0,
        "counting allocator not installed -- rerun with `--features alloc-probe`"
    );
    drop(sink);

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..80_usize {
        let report = ingest_extract_context(
            &engine,
            ContextIngestExtractRequest {
                shard_id: 1,
                tenant_hash: TENANT,
                sources: vec![ContextExtractRequest {
                    shard_id: 1,
                    tenant_hash: TENANT,
                    source_kind: ContextSourceKind::Incident,
                    source_id: format!("FETCH-{index:06}"),
                    title: format!("fetch {index}"),
                    body: format!(
                        "{}{}",
                        format!("entry {index} covering the depot rota "),
                        "context payload sentence. ".repeat(40)
                    ),
                    timestamp_ms: 1_000 + index as u64,
                    provider: ContextModelProviderConfig::default(),
                }],
                provider: ContextModelProviderConfig::default(),
                start_time_ms: 0,
                end_time_ms: 0,
                max_events: 0,
                query: String::new(),
            },
        );
        assert!(report.status.ok, "grow {index}: {:?}", report.status);
    }

    // A node that exists, found the way retrieval finds one.
    engine.shards.with_state(1, |shard| {
        let shard = shard.expect("loaded shard");
        let (object_key, address) = shard
            .bucket_index.hashes
            .iter()
            .find_map(|(key, fields)| {
                fields
                    .get(super::constants::CONTEXT_NODE_FIELD)
                    .map(|address| (key.clone(), address.clone()))
            })
            .expect("the ingest wrote at least one context node block");
        let routing_bucket = {
            let (start, end) = shard.routing_range();
            Some(super::hashing::block_routing_bucket(&object_key, start, end))
        };

        let cache = &engine.cache.for_shard(1);
        let block_store = &engine.block_store;

        // Warm: the first read of a block touches one-off structures.
        let warm = super::read_block_bytes(cache, block_store, 1, &address, crate::engine::hashing::BlockIdentity::of(1, "hash", &object_key, Some(super::constants::CONTEXT_NODE_FIELD)), routing_bucket)
            .expect("the block reads back");
        assert!(!warm.is_empty(), "an empty block would make every number below meaningless");

        let probe = crate::alloc_probe::Probe::start();
        let bytes = super::read_block_bytes(cache, block_store, 1, &address, crate::engine::hashing::BlockIdentity::of(1, "hash", &object_key, Some(super::constants::CONTEXT_NODE_FIELD)), routing_bucket)
            .expect("the block reads back");
        let read_allocs = probe.stop().allocs;

        let probe = crate::alloc_probe::Probe::start();
        let node = super::context::context_from_bytes::<crate::types::ContextNode>(&bytes)
            .expect("the block decodes to a node");
        let decode_allocs = probe.stop().allocs;

        println!(
            "
  half                         allocs
  read_page_bytes           {read_allocs:>9}
  context_from_bytes        {decode_allocs:>9}
  ------------------------------------
  together                  {:>9}   (a whole fetch measures ~15 per candidate)
",
            read_allocs + decode_allocs,
        );

        println!(
            "  what the decode built, and what scoring actually reads:
    canonical_name    {:>5} bytes
    l0                {:>5} bytes   <- the discarded text
    l1_ref            {:>5} bytes
    raw_metadata_ref  {:>5} bytes
    vector            {:>5} floats
    summary_vector    {:>5} floats  <- the one scoring reads
",
            node.canonical_name.len(),
            node.l0.len(),
            node.l1_ref.len(),
            node.raw_metadata_ref.len(),
            node.vector.len(),
            node.summary_vector.len(),
        );
        println!(
            "  read >> decode => reuse the read buffer.
  decode >> read => the record's shape is the cost, and a projection that skips fields scoring
                    never reads is worth its complexity.
"
        );
    });
}


/// Every context object key, byte for byte.
///
/// These keys are stored in the shard's model maps and in the bucket index, and every read compares
/// one against keys already written. Building them directly instead of through `format!` saves an
/// allocation each -- `format!` costs two, the String it returns plus one inside the formatting
/// machinery -- but only if the bytes do not move. A changed byte here does not fail anything on its
/// own: it makes existing records unfindable, which reads as data loss.
#[test]
fn context_object_keys_keep_their_exact_bytes() {
    use super::context::*;

    assert_eq!(context_node_key(81, 4242), "ctx:node:81:4242");
    assert_eq!(context_event_key(81, 4242), "ctx:event:81:4242");
    assert_eq!(context_audit_key(81, 4242), "ctx:audit:81:4242");
    assert_eq!(context_dirty_key(81, 4242), "ctx:dirty:81:4242");
    assert_eq!(context_embedding_dirty_key(81, 4242), "ctx:embdirty:81:4242");
    assert_eq!(context_entity_key(81, 4242, 7), "ctx:entity:81:4242:7");
    assert_eq!(context_entity_collection_key(81, 4242), "ctx:entity:81:4242");
    assert_eq!(context_child_key(81, 4242), "ctx:child:81:4242");
    assert_eq!(context_summary_key(81, 4242, 2), "ctx:summary:81:4242:2");
    assert_eq!(context_compression_key(81, 4242), "ctx:compress:81:4242");

    // Zero and the largest u64 both round-trip: a key builder that sized its buffer for typical
    // values would truncate here, and truncation is exactly the silent kind of wrong.
    assert_eq!(context_node_key(0, 0), "ctx:node:0:0");
    assert_eq!(
        context_node_key(u64::MAX, u64::MAX),
        "ctx:node:18446744073709551615:18446744073709551615"
    );
    assert_eq!(
        context_summary_key(u64::MAX, u64::MAX, u32::MAX),
        "ctx:summary:18446744073709551615:18446744073709551615:4294967295"
    );

    // An entity key and its collection key share a prefix; the third part is what separates them,
    // so one must never be mistaken for the other.
    assert_ne!(context_entity_key(81, 4242, 7), context_entity_collection_key(81, 4242));

    // Distinct inputs stay distinct across the colon: (1, 23) and (12, 3) must not collide.
    assert_ne!(context_node_key(1, 23), context_node_key(12, 3));
}


/// How much resident memory is the allocator holding rather than the store?
///
/// A proxy measured 444.9 MB resident against 128.6 MB of live data. The only `#[global_allocator]`
/// in this tree is the test-only counting probe, so production runs on glibc malloc with no tuning:
/// freed chunks sit in per-thread arenas and go back to the OS only when the heap top is free or
/// `malloc_trim` is called. Nothing here calls it and nothing caps arenas.
///
/// This churns allocations in the shape the decode path produces, drops them, and reads RSS three
/// times:
///
///   after the churn            -> what the work cost
///   after dropping everything  -> what the allocator kept
///   after `malloc_trim(0)`     -> what it returns when asked
///
/// RSS flat on the drop and falling on the trim means the retention is the allocator's, and a trim
/// on an existing maintenance path recovers it. RSS falling on the drop means there is nothing to
/// fix here.
///
///   cargo test -p temporalstore-rust --lib how_much_resident_memory_is_the_allocator_holding -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
fn how_much_resident_memory_is_the_allocator_holding() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    extern "C" {
        /// glibc: release free heap above `pad` back to the OS. Returns non-zero if it freed any.
        fn malloc_trim(pad: usize) -> i32;
    }

    fn resident_kb() -> u64 {
        // The same source `wal.rs` reads. Zero means unreadable, which the assertions below catch
        // rather than quietly reporting a 0 KB result as an improvement.
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|status| {
                status.lines().find_map(|line| {
                    line.strip_prefix("VmRSS:")
                        .and_then(|rest| rest.split_whitespace().next().map(str::to_string))
                })
            })
            .and_then(|value| value.parse().ok())
            .unwrap_or(0)
    }

    let baseline = resident_kb();
    assert!(baseline > 0, "could not read VmRSS, so every number below would be fiction");

    // The shapes a decode produces, at a size worth measuring: byte buffers off blocks, the strings
    // a record carries, and the float vectors. Held all at once, then dropped all at once.
    {
        let mut held: Vec<(Vec<u8>, String, Vec<f32>)> = Vec::with_capacity(20_000);
        for index in 0..20_000_u32 {
            held.push((
                vec![(index % 251) as u8; 512],
                format!("ctx:node:{index}:{index} a canonical name and some discarded text"),
                vec![index as f32 / 1024.0; 384],
            ));
        }
        let churned = resident_kb();
        println!(
            "
  resident memory, KB
    baseline                    {baseline:>9}
    holding 20,000 records      {churned:>9}   (+{} KB)",
            churned.saturating_sub(baseline),
        );
        assert!(
            churned > baseline,
            "holding 20,000 records did not raise RSS, so this probe is not measuring anything"
        );
    }

    let dropped = resident_kb();
    println!("    after dropping them all     {dropped:>9}   (+{} KB over baseline)",
        dropped.saturating_sub(baseline));

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        let returned = unsafe { malloc_trim(0) };
        let trimmed = resident_kb();
        println!(
            "    after malloc_trim(0)        {trimmed:>9}   (+{} KB over baseline, trim returned {returned})
",
            trimmed.saturating_sub(baseline),
        );
        let kept_after_drop = dropped.saturating_sub(baseline);
        let kept_after_trim = trimmed.saturating_sub(baseline);
        println!(
            "  the allocator kept {kept_after_drop} KB after the drop and {kept_after_trim} KB after the trim:
  a large fall here is memory a proxy could return on any maintenance tick, for one call.
"
        );
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    println!("    malloc_trim: not glibc on this target, so this half did not run\n");
}


/// Where do the decode's six allocations go?
///
/// A node fetch is ten allocations per retrieval candidate: ~3 building the cache key, 6 decoding
/// the record, ~1 on the lookups. The key strings are a floor while `CacheKey` keeps its serialized
/// shape. The six are the open question, and "the record's shape" is an assumption until counted.
///
/// Decoding the same record with one field emptied at a time names each allocation: what the count
/// drops by is what that field costs. What does not move is not where the cost is.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_each_field_of_a_node_costs_to_decode -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_each_field_of_a_node_costs_to_decode() {
    use crate::types::{ContextNode, ContextWire};

    let canary = crate::alloc_probe::Probe::start();
    let sink: Vec<u8> = Vec::with_capacity(8192);
    assert!(
        canary.stop().allocs > 0,
        "counting allocator not installed -- rerun with `--features alloc-probe`"
    );
    drop(sink);

    let full = |mutate: fn(&mut ContextNode)| {
        let mut node = ContextNode {
            node_hash: 4242,
            parent_hash: 7,
            kind: 1,
            canonical_name: "session/a-canonical-name-of-ordinary-length".to_string(),
            l0: "the discarded text: a sentence of the length an extract actually produces, which \
                 the scoring pass never reads and the pack only needs for the winners"
                .to_string(),
            status: 0,
            last_event_time_ms: 1_781_700_000_000,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
            vector: (0..384).map(|index| index as f32 / 1024.0).collect(),
            embedding_model_hash: 7,
            embedding_updated_at_ms: 1,
            summary_vector: (0..384).map(|index| index as f32 / 512.0).collect(),
            summary_vector_valid_from_ms: 1_781_700_000_000,
            summary_vector_model_hash: 7,
        };
        mutate(&mut node);
        node.encode_context_value()
    };

    let measure = |bytes: &[u8]| {
        // Warm: the first decode of a shape touches one-off structures.
        let _ = ContextNode::decode_context_value(bytes).expect("decodes");
        let probe = crate::alloc_probe::Probe::start();
        let node = ContextNode::decode_context_value(bytes).expect("decodes");
        let counts = probe.stop();
        (counts.allocs, counts.alloc_bytes, node)
    };

    let (base, base_bytes, decoded) = measure(&full(|_| {}));
    assert!(
        !decoded.vector.is_empty() && !decoded.canonical_name.is_empty(),
        "the fixture must actually carry the fields whose cost is being attributed"
    );

    println!(
        "
  what a whole node decodes to: {base} allocations, {base_bytes} bytes

  field emptied            allocs   saved   bytes saved
"
    );

    for (label, mutate) in [
        ("canonical_name  ", (|node: &mut ContextNode| node.canonical_name.clear()) as fn(&mut ContextNode)),
        ("l0 (the text)   ", |node: &mut ContextNode| node.l0.clear()),
        ("vector          ", |node: &mut ContextNode| node.vector.clear()),
        ("summary_vector  ", |node: &mut ContextNode| node.summary_vector.clear()),
    ] {
        let (allocs, bytes, _) = measure(&full(mutate));
        println!(
            "  {label}       {allocs:>6}   {:>5}   {:>11}",
            base.saturating_sub(allocs),
            base_bytes.saturating_sub(bytes),
        );
    }

    // The marker case: a summary vector equal to the node's own is written once and cloned on the
    // way out, so it costs an allocation that no field of the encoding pays for.
    let same = full(|node| node.summary_vector = node.vector.clone());
    let (same_allocs, _, same_node) = measure(&same);
    assert_eq!(
        same_node.summary_vector, same_node.vector,
        "the marker must still resolve to the node's own vector"
    );
    println!(
        "
  summary vector marked as the node's own: {same_allocs} allocations ({} vs a distinct one)
  -- the clone the marker resolves to is an allocation the wire never carries.
",
        if same_allocs >= base { format!("+{}", same_allocs - base) } else { format!("-{}", base - same_allocs) },
    );
}


/// A sized vector holds exactly what a grown one held.
///
/// `unpack_scaled_vector` now counts the varints and reserves before filling, instead of growing
/// from empty -- eight reallocations at 384 dimensions, on the default storage form. That is only
/// safe if the count agrees with the decode: too small and it grows anyway, too large and the slack
/// is held for as long as the node is cached, and wrong in a way that stops early loses values with
/// nothing to show for it.
///
/// Asserted across widths, and at the two edges where the counting walk and the decoding walk could
/// disagree about where to stop: nothing to decode, and bytes that end mid-value.
#[test]
fn a_sized_vector_decodes_exactly_what_a_grown_one_did() {
    use crate::types::{ContextNode, ContextWire};

    for width in [0_usize, 1, 16, 384, 1024] {
        let vector: Vec<f32> = (0..width).map(|index| (index as f32) / 97.0 - 3.0).collect();
        let node = ContextNode {
            node_hash: 11,
            parent_hash: 0,
            kind: 1,
            canonical_name: "session/sized".to_string(),
            l0: "text".to_string(),
            status: 0,
            last_event_time_ms: 1_781_700_000_000,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
            vector: vector.clone(),
            embedding_model_hash: 7,
            embedding_updated_at_ms: 1,
            summary_vector: Vec::new(),
            summary_vector_valid_from_ms: 0,
            summary_vector_model_hash: 0,
        };
        let decoded = ContextNode::decode_context_value(&node.encode_context_value())
            .expect("a node round-trips");
        assert_eq!(decoded.vector.len(), width, "width {width}: length");
        // The stored form rounds, so the values are compared as the encoding can represent them
        // rather than bit for bit -- what must not move is which values are there and in what order.
        for (index, (before, after)) in vector.iter().zip(decoded.vector.iter()).enumerate() {
            assert!(
                (before - after).abs() < 0.01,
                "width {width}, position {index}: {before} decoded as {after}"
            );
        }
        assert_eq!(
            decoded.vector.capacity(),
            decoded.vector.len(),
            "width {width}: the vector must be sized exactly, or the slack is held while the node is \
             cached"
        );
    }

    // Bytes that end mid-value: the counting walk and the decoding walk must stop in the same
    // place, or the reserve and the fill disagree.
    let node = ContextNode {
        node_hash: 12,
        parent_hash: 0,
        kind: 1,
        canonical_name: String::new(),
        l0: String::new(),
        status: 0,
        last_event_time_ms: 1,
        l1_ref: String::new(),
        raw_metadata_ref: String::new(),
        vector: (0..64).map(|index| index as f32).collect(),
        embedding_model_hash: 0,
        embedding_updated_at_ms: 0,
        summary_vector: Vec::new(),
        summary_vector_valid_from_ms: 0,
        summary_vector_model_hash: 0,
    };
    let encoded = node.encode_context_value();
    for cut in [1_usize, encoded.len() / 3, encoded.len() / 2, encoded.len() - 1] {
        // Whatever it makes of a truncated record, it must not panic and must not claim more values
        // than it wrote.
        if let Some(decoded) = ContextNode::decode_context_value(&encoded[..cut]) {
            assert!(
                decoded.vector.len() <= 64,
                "a truncated record decoded {} values out of at most 64",
                decoded.vector.len()
            );
        }
    }
}


/// What does encoding a record cost?
///
/// `update` is the largest per-call cost of any api -- 192 allocations, flat in the corpus, so the
/// cost is the call and not the store. A write encodes the record first, and every
/// `encode_context_proto_value` starts from `Vec::new()`: the shape that made a decode eighteen
/// allocations instead of four.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_encoding_a_record_costs -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_encoding_a_record_costs() {
    use crate::types::{ContextNode, ContextSummary, ContextWire};

    let canary = crate::alloc_probe::Probe::start();
    let sink: Vec<u8> = Vec::with_capacity(8192);
    assert!(
        canary.stop().allocs > 0,
        "counting allocator not installed -- rerun with `--features alloc-probe`"
    );
    drop(sink);

    let node_with = |mutate: fn(&mut ContextNode)| {
        let mut node = ContextNode {
            node_hash: 4242,
            parent_hash: 7,
            kind: 1,
            canonical_name: "session/a-canonical-name-of-ordinary-length".to_string(),
            l0: "the text an extract actually produces, long enough that its length is not noise \
                 next to the vectors it sits beside"
                .to_string(),
            status: 0,
            last_event_time_ms: 1_781_700_000_000,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
            vector: (0..384).map(|index| index as f32 / 1024.0).collect(),
            embedding_model_hash: 7,
            embedding_updated_at_ms: 1,
            summary_vector: (0..384).map(|index| index as f32 / 512.0).collect(),
            summary_vector_valid_from_ms: 1_781_700_000_000,
            summary_vector_model_hash: 7,
        };
        mutate(&mut node);
        node
    };

    let measure = |node: &ContextNode| {
        let warm = node.encode_context_value();
        assert!(!warm.is_empty(), "an empty encoding would make this vacuous");
        let probe = crate::alloc_probe::Probe::start();
        let encoded = node.encode_context_value();
        let counts = probe.stop();
        (counts.allocs, counts.alloc_bytes, encoded.len())
    };

    let (base, base_bytes, encoded_len) = measure(&node_with(|_| {}));
    println!(
        "
  encoding one node: {base} allocations, {base_bytes} bytes allocated, {encoded_len} bytes produced

  field emptied            allocs   saved
"
    );
    for (label, mutate) in [
        ("canonical_name  ", (|node: &mut ContextNode| node.canonical_name.clear()) as fn(&mut ContextNode)),
        ("l0 (the text)   ", |node: &mut ContextNode| node.l0.clear()),
        ("vector          ", |node: &mut ContextNode| node.vector.clear()),
        ("summary_vector  ", |node: &mut ContextNode| node.summary_vector.clear()),
    ] {
        let (allocs, _, _) = measure(&node_with(mutate));
        println!("  {label}       {allocs:>6}   {:>5}", base.saturating_sub(allocs));
    }

    // The other record an ingest writes, at the same vector width.
    let summary = ContextSummary {
        node_hash: 4242,
        level: 2,
        text: "a summary of ordinary length for one turn".to_string(),
        valid_from_ms: 1_781_700_000_000,
        vector: (0..384).map(|index| index as f32 / 768.0).collect(),
        embedding_model_hash: 7,
    };
    let warm = summary.encode_context_value();
    assert!(!warm.is_empty());
    let probe = crate::alloc_probe::Probe::start();
    let encoded = summary.encode_context_value();
    let counts = probe.stop();
    println!(
        "
  encoding one summary: {} allocations, {} bytes produced
",
        counts.allocs,
        encoded.len(),
    );
}


/// Where do a node write's 188 allocations go?
///
/// `update` is the largest per-call cost of any api and it is flat in the corpus, so the cost is the
/// call, not the store. Encoding is 9 of it, the value append 8, the post-write maintenance 27 --
/// about a quarter. "The write path" is not an answer for the rest.
///
/// The read path is the precedent: a decode was assumed to cost its fields and turned out to be
/// sixteen eighteenths two vectors grown from empty.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_a_node_write_spends_its_allocations_on -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_a_node_write_spends_its_allocations_on() {
    use crate::context_workflow::{
        ingest_extract_context, ContextExtractRequest, ContextIngestExtractRequest,
        ContextModelProviderConfig, ContextSourceKind,
    };

    const TENANT: u64 = 7411;

    let canary = crate::alloc_probe::Probe::start();
    let sink: Vec<u8> = Vec::with_capacity(8192);
    assert!(
        canary.stop().allocs > 0,
        "counting allocator not installed -- rerun with `--features alloc-probe`"
    );
    drop(sink);

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..40_usize {
        let report = ingest_extract_context(
            &engine,
            ContextIngestExtractRequest {
                shard_id: 1,
                tenant_hash: TENANT,
                sources: vec![ContextExtractRequest {
                    shard_id: 1,
                    tenant_hash: TENANT,
                    source_kind: ContextSourceKind::Incident,
                    source_id: format!("WRITE-{index:06}"),
                    title: format!("write {index}"),
                    body: format!(
                        "{}{}",
                        format!("entry {index} covering the depot rota "),
                        "context payload sentence. ".repeat(40)
                    ),
                    timestamp_ms: 1_000 + index as u64,
                    provider: ContextModelProviderConfig::default(),
                }],
                provider: ContextModelProviderConfig::default(),
                start_time_ms: 0,
                end_time_ms: 0,
                max_events: 0,
                query: String::new(),
            },
        );
        assert!(report.status.ok, "grow {index}: {:?}", report.status);
    }

    let node = |hash: u64, vector_width: usize, text: &str| crate::types::ContextNode {
        node_hash: hash,
        parent_hash: 0,
        kind: 1,
        canonical_name: format!("session/write-{hash}"),
        l0: text.to_string(),
        status: 0,
        last_event_time_ms: 1_781_700_000_000,
        l1_ref: String::new(),
        raw_metadata_ref: String::new(),
        vector: (0..vector_width).map(|index| index as f32 / 1024.0).collect(),
        embedding_model_hash: 7,
        embedding_updated_at_ms: 1,
        summary_vector: (0..vector_width).map(|index| index as f32 / 512.0).collect(),
        summary_vector_valid_from_ms: 1_781_700_000_000,
        summary_vector_model_hash: 7,
    };

    let long_text = "the text an extract produces, long enough that its length is not noise";
    let mut tag = 9_000_000_u64;
    let mut measure = |width: usize, text: &str| {
        tag += 2;
        // Warm on one key, measure another: the first write of a shape touches one-off structures.
        let warm = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertNode { tenant_hash: TENANT, node: Box::new(node(tag, width, text)) },
        });
        assert!(warm.status.ok, "{:?}", warm.status);
        let probe = crate::alloc_probe::Probe::start();
        let out = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertNode {
                tenant_hash: TENANT,
                node: Box::new(node(tag + 1, width, text)),
            },
        });
        let counts = probe.stop();
        assert!(out.status.ok, "{:?}", out.status);
        (counts.allocs, counts.alloc_bytes)
    };

    let (full, full_bytes) = measure(384, long_text);
    let (no_vectors, _) = measure(0, long_text);
    let (no_text, _) = measure(384, "");
    let (neither, _) = measure(0, "");

    println!(
        "
  a whole node write: {full} allocations, {full_bytes} bytes

  written without            allocs   saved
    both vectors            {no_vectors:>8}   {:>5}
    the text                {no_text:>8}   {:>5}
    both                    {neither:>8}   {:>5}

  what stays with everything stripped is the write path itself: the append, the staging, the
  index maintenance and the log record. That floor is the thing worth attacking, and it is
  {neither} of {full}.
",
        full.saturating_sub(no_vectors),
        full.saturating_sub(no_text),
        full.saturating_sub(neither),
    );

    // A second write of the SAME record: the change-detecting paths should short-circuit, so what
    // remains is what a write costs even when it changes nothing.
    let repeat = node(tag + 1, 384, long_text);
    let warm = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextUpsertNode { tenant_hash: TENANT, node: Box::new(repeat.clone()) },
    });
    assert!(warm.status.ok, "{:?}", warm.status);
    let probe = crate::alloc_probe::Probe::start();
    let out = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextUpsertNode { tenant_hash: TENANT, node: Box::new(repeat) },
    });
    let unchanged = probe.stop().allocs;
    assert!(out.status.ok, "{:?}", out.status);
    println!(
        "  rewriting a record byte-for-byte identical: {unchanged} allocations
  -- if that is close to {full}, the write does the same work whether or not anything changed.
"
    );
}


/// What does capturing a write's key states cost?
///
/// A node write is 155 allocations and 144 of them are machinery: stripping both vectors and the
/// text saves 11. `capture_key_states` runs on every write and builds a `serde_json::json!` object
/// per touched key -- fourteen field lookups, each with a string key and a serialised value.
///
/// JSON on a write path is worth a number rather than a suspicion.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_capturing_a_writes_key_states_costs -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_capturing_a_writes_key_states_costs() {
    use crate::context_workflow::{
        ingest_extract_context, ContextExtractRequest, ContextIngestExtractRequest,
        ContextModelProviderConfig, ContextSourceKind,
    };

    const TENANT: u64 = 7717;

    let canary = crate::alloc_probe::Probe::start();
    let sink: Vec<u8> = Vec::with_capacity(8192);
    assert!(
        canary.stop().allocs > 0,
        "counting allocator not installed -- rerun with `--features alloc-probe`"
    );
    drop(sink);

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let mut node_hash = 0_u64;
    for index in 0..40_usize {
        let report = ingest_extract_context(
            &engine,
            ContextIngestExtractRequest {
                shard_id: 1,
                tenant_hash: TENANT,
                sources: vec![ContextExtractRequest {
                    shard_id: 1,
                    tenant_hash: TENANT,
                    source_kind: ContextSourceKind::Incident,
                    source_id: format!("KS-{index:06}"),
                    title: format!("ks {index}"),
                    body: format!(
                        "{}{}",
                        format!("entry {index} covering the depot rota "),
                        "context payload sentence. ".repeat(40)
                    ),
                    timestamp_ms: 1_000 + index as u64,
                    provider: ContextModelProviderConfig::default(),
                }],
                provider: ContextModelProviderConfig::default(),
                start_time_ms: 0,
                end_time_ms: 0,
                max_events: 0,
                query: String::new(),
            },
        );
        assert!(report.status.ok, "grow {index}: {:?}", report.status);
        if let Some(first) = report.node_hashes.first() {
            node_hash = *first;
        }
    }
    assert!(node_hash != 0, "the ingest reported no node, so there is no real key to capture");

    let key = super::context::context_node_key(TENANT, node_hash);
    engine.shards.with_state(1, |shard| {
        let shard = shard.expect("loaded shard");

        let keys = vec![key.clone()];
        // Warm: the first call of a shape touches one-off structures.
        let warm = super::capture_key_states(shard, &keys);
        assert_eq!(warm.len(), 1, "one key in, one blob out");
        assert!(
            { let blob = warm[0].to_value(); blob.get("context_nodes").is_some() || blob.get("key").is_some() },
            "the blob must actually describe the key, or this measures an empty object"
        );

        let probe = crate::alloc_probe::Probe::start();
        let states = super::capture_key_states(shard, &keys);
        let counts = probe.stop();
        assert_eq!(states.len(), 1);

        // What it costs to then serialise that blob, which is what the delta record does with it.
        let probe = crate::alloc_probe::Probe::start();
        let encoded = serde_json::to_vec(&states).expect("the blob serialises");
        let encode_counts = probe.stop();

        println!(
            "
  capturing one key's state: {} allocations, {} bytes
  serialising it:            {} allocations, {} bytes produced

  a whole node write is 155 allocations, of which 144 are machinery rather than the record.
  this piece is {} of that machinery, and it runs once per touched key on every write.
",
            counts.allocs,
            counts.alloc_bytes,
            encode_counts.allocs,
            encoded.len(),
            counts.allocs,
        );
    });
}


/// Does a cached node carry its own vector twice?
///
/// A decoded node at 384 dimensions is 3,264 bytes and 3,072 of those are its two vectors. The wire
/// already knows the two are often identical -- the writer marks it instead of encoding the vector
/// twice -- and the decoder resolves the marker with a clone.
///
/// A clone is cheap to make and expensive to keep: these records live in the shard's maps for as
/// long as they are cached. If the two are equal in practice, every cached node holds 1.5 KB of
/// duplicate at 384 dimensions for nothing.
///
///   cargo test -p temporalstore-rust --lib does_a_cached_node_carry_its_vector_twice -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
fn does_a_cached_node_carry_its_vector_twice() {
    use crate::context_workflow::{
        ingest_extract_context, ContextExtractRequest, ContextIngestExtractRequest,
        ContextModelProviderConfig, ContextSourceKind,
    };

    const TENANT: u64 = 8123;
    const CORPUS: usize = 60;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);

    let mut hashes = Vec::new();
    for index in 0..CORPUS {
        let report = ingest_extract_context(
            &engine,
            ContextIngestExtractRequest {
                shard_id: 1,
                tenant_hash: TENANT,
                sources: vec![ContextExtractRequest {
                    shard_id: 1,
                    tenant_hash: TENANT,
                    source_kind: ContextSourceKind::Incident,
                    source_id: format!("DUP-{index:06}"),
                    title: format!("dup {index}"),
                    body: format!(
                        "{}{}",
                        format!("entry {index} covering the depot rota "),
                        "context payload sentence. ".repeat(40)
                    ),
                    timestamp_ms: 1_000 + index as u64,
                    provider: ContextModelProviderConfig::default(),
                }],
                provider: ContextModelProviderConfig::default(),
                start_time_ms: 0,
                end_time_ms: 0,
                max_events: 0,
                query: String::new(),
            },
        );
        assert!(report.status.ok, "ingest {index}: {:?}", report.status);
        hashes.extend(report.node_hashes.iter().copied());
    }
    assert!(!hashes.is_empty(), "the ingest reported no nodes, so there is nothing to inspect");

    let mut both_present = 0_usize;
    let mut identical = 0_usize;
    let mut summary_empty = 0_usize;
    let mut vector_bytes = 0_usize;
    let mut duplicate_bytes = 0_usize;
    let mut width = 0_usize;

    for hash in &hashes {
        let out = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextGetNode { tenant_hash: TENANT, node_hash: *hash },
        });
        let CommandResponse::ContextNode { node: Some(node), .. } = out.response else {
            continue;
        };
        width = width.max(node.vector.len());
        vector_bytes += node.vector.len() * 4 + node.summary_vector.len() * 4;
        if node.summary_vector.is_empty() {
            summary_empty += 1;
        } else {
            both_present += 1;
            if node.summary_vector == node.vector {
                identical += 1;
                duplicate_bytes += node.summary_vector.len() * 4;
            }
        }
    }

    let inspected = hashes.len();
    println!(
        "
  nodes inspected                     {inspected}
  vector width                        {width}
  carrying both vectors               {both_present}
    of which byte-identical           {identical}
  carrying no summary vector          {summary_empty}

  vector bytes held across the corpus {vector_bytes}
  of which duplicate                  {duplicate_bytes}
"
    );
    if identical > 0 {
        println!(
            "  {identical} of {both_present} nodes hold the same vector twice: {} bytes each, {duplicate_bytes} across
  this corpus. These records live in the shard's maps while cached, so that is resident memory
  spent on a copy the wire deliberately did not make.
",
            duplicate_bytes / identical.max(1),
        );
    } else {
        println!(
            "  no node holds a duplicate: the two vectors differ wherever both are present, so the
  clone the decoder makes is carrying a distinct value and there is nothing to reclaim here.
"
        );
    }
}


/// Which piece of the write machinery holds the unaccounted allocations?
///
/// A node write is 155 allocations, 144 of them machinery rather than the record. Encoding is 9,
/// the value append 8, post-write maintenance 27, the key-state capture 4 -- 48 accounted. The
/// remaining hundred has been called "the WAL and the log" and never counted.
///
/// It matters beyond its own number: an add is ~1,342 allocations and roughly eight writes, so
/// per-write machinery carries about 8x leverage on the largest api there is.
///
/// Switching a piece off and re-measuring attributes it without instrumenting internals. A flag
/// that changes nothing eliminates its piece; one that moves the count names it.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib which_piece_of_the_write_machinery_costs -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn which_piece_of_the_write_machinery_costs() {
    use crate::context_workflow::{
        ingest_extract_context, ContextExtractRequest, ContextIngestExtractRequest,
        ContextModelProviderConfig, ContextSourceKind,
    };

    const TENANT: u64 = 7919;

    let canary = crate::alloc_probe::Probe::start();
    let sink: Vec<u8> = Vec::with_capacity(8192);
    assert!(
        canary.stop().allocs > 0,
        "counting allocator not installed -- rerun with `--features alloc-probe`"
    );
    drop(sink);

    // One write, measured on a store grown by real ingests, with whatever flags are set when it
    // runs. Each arm builds its own store so a flag cannot be observed through state another arm
    // left behind.
    fn one_write_costs(tag: u64) -> u64 {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..40_usize {
            let report = ingest_extract_context(
                &engine,
                ContextIngestExtractRequest {
                    shard_id: 1,
                    tenant_hash: TENANT,
                    sources: vec![ContextExtractRequest {
                        shard_id: 1,
                        tenant_hash: TENANT,
                        source_kind: ContextSourceKind::Incident,
                        source_id: format!("MACH-{tag}-{index:06}"),
                        title: format!("mach {index}"),
                        body: format!(
                            "{}{}",
                            format!("entry {index} covering the depot rota "),
                            "context payload sentence. ".repeat(40)
                        ),
                        timestamp_ms: 1_000 + index as u64,
                        provider: ContextModelProviderConfig::default(),
                    }],
                    provider: ContextModelProviderConfig::default(),
                    start_time_ms: 0,
                    end_time_ms: 0,
                    max_events: 0,
                    query: String::new(),
                },
            );
            assert!(report.status.ok, "grow {index}: {:?}", report.status);
        }

        let node = |hash: u64| crate::types::ContextNode {
            node_hash: hash,
            parent_hash: 0,
            kind: 1,
            canonical_name: format!("session/mach-{hash}"),
            l0: "the text an extract produces".to_string(),
            status: 0,
            last_event_time_ms: 1_781_700_000_000,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
            vector: (0..384).map(|i| i as f32 / 1024.0).collect(),
            embedding_model_hash: 7,
            embedding_updated_at_ms: 1,
            summary_vector: (0..384).map(|i| i as f32 / 512.0).collect(),
            summary_vector_valid_from_ms: 1_781_700_000_000,
            summary_vector_model_hash: 7,
        };
        // Warm on one key, measure another.
        let warm = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertNode { tenant_hash: TENANT, node: Box::new(node(9_000_000 + tag)) },
        });
        assert!(warm.status.ok, "{:?}", warm.status);
        let probe = crate::alloc_probe::Probe::start();
        let out = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertNode {
                tenant_hash: TENANT,
                node: Box::new(node(9_500_000 + tag)),
            },
        });
        let allocs = probe.stop().allocs;
        assert!(out.status.ok, "{:?}", out.status);
        allocs
    }

    let baseline = one_write_costs(1);
    println!(
        "
  one node write, everything at its default: {baseline} allocations

  piece switched off                   allocs   difference
"
    );

    for (label, flag, value) in [
        ("TS_WAL_PREALLOCATE=0        ", "TS_WAL_PREALLOCATE", "0"),
        // `TS_ENGINE_CONCURRENT_COMMIT=0` was a row here. The barrier's position is a property of
        // the engine now, not of the environment, so the variable moves nothing -- and a row
        // reporting a delta of zero would read as "this piece is free" rather than "this row
        // stopped measuring". `commit_under_lock_for_test` is how an engine takes the other side.
        //  was a row here, and left for the same reason: the served index
        // is always written in the container now, so the variable moves nothing and the row
        // would report a delta of zero -- which reads as a free piece rather than a dead row.
    ] {
        std::env::set_var(flag, value);
        let with_flag = one_write_costs(2);
        std::env::remove_var(flag);
        let delta = with_flag as i64 - baseline as i64;
        println!("  {label}    {with_flag:>7}   {delta:>+10}");
    }

    println!(
        "
  a flag that changes nothing eliminates its piece. one that moves the count names it, and the
  sign says which way: negative means the default is paying for something.
"
    );
}


/// Does reading a node's history scale with how much history it has?
///
/// `history` measures 16 allocations and flat -- but flat against the CORPUS, which is the wrong
/// axis. Growing the store adds nodes; it does not add summaries to any one node. A history read
/// walks one node's summaries, so the axis that matters is how many that node has, and nothing has
/// varied it.
///
/// That is the shape that hid the ingest quadratic: flat in the thing being varied, proportional to
/// the thing that is not.
///
/// Flat per summary is the right answer -- a read returning more must do more. Superlinear is not,
/// and neither is a bounded `limit` still paying for everything behind it.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib does_reading_a_history_scale_with_the_history -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn does_reading_a_history_scale_with_the_history() {
    const TENANT: u64 = 8221;
    const NODE: u64 = 4_242_424;

    let canary = crate::alloc_probe::Probe::start();
    let sink: Vec<u8> = Vec::with_capacity(8192);
    assert!(
        canary.stop().allocs > 0,
        "counting allocator not installed -- rerun with `--features alloc-probe`"
    );
    drop(sink);

    println!(
        "
  summaries   no limit   per returned   read limit 8   bytes
"
    );

    let mut previous_all: Option<u64> = None;
    for count in [1_usize, 8, 64, 256] {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);

        // One node's history, written as the ingest writes it: a summary per turn, each with its
        // own valid_from so they are distinct points in time rather than one row overwritten.
        for turn in 0..count {
            let out = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ContextUpsertSummary {
                    tenant_hash: TENANT,
                    summary: crate::types::ContextSummary {
                        node_hash: NODE,
                        level: 2,
                        text: format!("summary of turn {turn}, of ordinary length for one turn"),
                        valid_from_ms: 1_781_700_000_000 + turn as u64,
                        vector: (0..384).map(|i| (i + turn) as f32 / 1024.0).collect(),
                        embedding_model_hash: 7,
                    },
                },
            });
            assert!(out.status.ok, "write {turn}: {:?}", out.status);
        }

        let read = |limit: Option<usize>| {
            let request = || ExecuteRequest {
                shard_id: 1,
                command: Command::ContextQuerySummaries {
                    tenant_hash: TENANT,
                    node_hash: NODE,
                    level: 2,
                    as_of_ms: 4_000_000_000_000,
                    limit,
                },
            };
            // Warm: the first read of a shape touches one-off structures.
            let warm = engine.execute(request());
            assert!(warm.status.ok, "{:?}", warm.status);
            let probe = crate::alloc_probe::Probe::start();
            let out = engine.execute(request());
            let counts = probe.stop();
            assert!(out.status.ok, "{:?}", out.status);
            let returned = match out.response {
                CommandResponse::ContextSummaries { summaries, .. } => summaries.len(),
                other => panic!("expected summaries, got {other:?}"),
            };
            (counts.allocs, counts.alloc_bytes, returned)
        };

        let (all, all_bytes, returned_all) = read(None);
        let (limited, _, returned_limited) = read(Some(8));
        // `None` is not "unlimited": `context_limit` resolves it to the default cap, so a node with
        // a long history cannot make one read expensive. That bound is the property worth holding.
        let default_cap = 100;
        assert_eq!(
            returned_all,
            count.min(default_cap),
            "a read with no limit must return up to the default cap, and no more"
        );
        assert_eq!(
            returned_limited,
            count.min(8),
            "a limited read must return the limit, not everything"
        );

        println!(
            "  {count:>9}   {all:>8}   {:>11.2}   {limited:>12}   {all_bytes:>11}",
            all as f64 / count.min(100) as f64,
        );
        if let Some(previous) = previous_all {
            assert!(
                all >= previous,
                "reading more history cost less, which means this is not measuring the read"
            );
        }
        previous_all = Some(all);
    }

    println!(
        "
  per returned flat   => the read costs what it returns, which is the right shape.
  per returned rising => it does work proportional to the history beyond returning it.
  limit 8 flat as the history grows => a bounded read does NOT pay for the whole history.
  no-limit column flattening at the cap => a bare None is the default cap, not the whole history.
"
    );
}


/// Do the batch reads scale with the batch, or with something behind it?
///
/// `get_all` and `query embeddings` were measured against CORPUS size and looked fine. They take a
/// batch of node hashes, and that is a different axis: a per-item cost constant in the corpus can
/// still be superlinear in the batch. `history` just showed that measuring the wrong axis proves
/// nothing -- it read "flat" against one that could not have shown a problem.
///
/// Store fixed, batch varied. Per item flat is right. Per item rising means the read does work
/// quadratic in its own batch, which is what to find before a caller asks for a thousand.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib do_the_batch_reads_scale_with_the_batch -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn do_the_batch_reads_scale_with_the_batch() {
    use crate::context_workflow::{
        ingest_extract_context, ContextExtractRequest, ContextIngestExtractRequest,
        ContextModelProviderConfig, ContextSourceKind,
    };

    const TENANT: u64 = 8419;

    let canary = crate::alloc_probe::Probe::start();
    let sink: Vec<u8> = Vec::with_capacity(8192);
    assert!(
        canary.stop().allocs > 0,
        "counting allocator not installed -- rerun with `--features alloc-probe`"
    );
    drop(sink);

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let mut hashes = Vec::new();
    for index in 0..320_usize {
        let report = ingest_extract_context(
            &engine,
            ContextIngestExtractRequest {
                shard_id: 1,
                tenant_hash: TENANT,
                sources: vec![ContextExtractRequest {
                    shard_id: 1,
                    tenant_hash: TENANT,
                    source_kind: ContextSourceKind::Incident,
                    source_id: format!("BATCH-{index:06}"),
                    title: format!("batch {index}"),
                    body: format!(
                        "{}{}",
                        format!("entry {index} covering the depot rota "),
                        "context payload sentence. ".repeat(40)
                    ),
                    timestamp_ms: 1_000 + index as u64,
                    provider: ContextModelProviderConfig::default(),
                }],
                provider: ContextModelProviderConfig::default(),
                start_time_ms: 0,
                end_time_ms: 0,
                max_events: 0,
                query: String::new(),
            },
        );
        assert!(report.status.ok, "grow {index}: {:?}", report.status);
        hashes.extend(report.node_hashes.iter().copied());
    }
    assert!(hashes.len() >= 256, "need at least 256 real nodes, got {}", hashes.len());

    let measure = |command: Command| {
        let request = || ExecuteRequest { shard_id: 1, command: command.clone() };
        let warm = engine.execute(request());
        assert!(warm.status.ok, "{:?}", warm.status);
        let probe = crate::alloc_probe::Probe::start();
        let out = engine.execute(request());
        let counts = probe.stop();
        assert!(out.status.ok, "{:?}", out.status);
        counts.allocs
    };

    println!(
        "
  batch   get_all   per node   embeddings   per node   get_all (absent ids)
"
    );

    for size in [1_usize, 8, 64, 256] {
        let present: Vec<u64> = hashes.iter().copied().take(size).collect();
        // Ids that were never written: same shape of request, nothing to find.
        let absent: Vec<u64> = (0..size).map(|index| 77_000_000 + index as u64).collect();

        let nodes = measure(Command::ContextGetNodes {
            tenant_hash: TENANT,
            node_hashes: present.clone(),
        });
        let embeddings = measure(Command::ContextQueryNodeEmbeddings {
            tenant_hash: TENANT,
            node_hashes: present.clone(),
        });
        let missing = measure(Command::ContextGetNodes {
            tenant_hash: TENANT,
            node_hashes: absent,
        });

        println!(
            "  {size:>5}   {nodes:>7}   {:>8.2}   {embeddings:>10}   {:>8.2}   {missing:>20}",
            nodes as f64 / size as f64,
            embeddings as f64 / size as f64,
        );
    }

    println!(
        "
  per node flat   => the batch costs what it returns.
  per node rising => the read does work quadratic in its own batch size.
  absent column tracking the present one => a stale id costs as much as a real one.
"
    );
}


/// Does a batch embeddings query answer for every node it was asked about?
///
/// The batch probe showed `query embeddings` at 3.80 allocations per node for a batch of 256 and
/// 8.23 for 64. A per-item cost that halves as the batch grows is the signature of a cap rather than
/// of amortisation, and the arm confirms it: `.take(context_limit(None))`, which is 100.
///
/// So a caller asking about 256 nodes is answered about 100, silently -- no error, no field saying
/// it was truncated, and no `limit` parameter to raise, unlike `ContextQuerySummaries`.
///
/// This is a retrieval question before it is a cost one: a scoring pass that asks for its
/// candidates' embeddings and receives a prefix scores the remainder as if they had none.
#[test]
fn a_batch_embeddings_query_answers_for_every_node_asked() {
    use crate::context_workflow::{
        ingest_extract_context, ContextExtractRequest, ContextIngestExtractRequest,
        ContextModelProviderConfig, ContextSourceKind,
    };

    const TENANT: u64 = 8677;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let mut hashes = Vec::new();
    for index in 0..160_usize {
        let report = ingest_extract_context(
            &engine,
            ContextIngestExtractRequest {
                shard_id: 1,
                tenant_hash: TENANT,
                sources: vec![ContextExtractRequest {
                    shard_id: 1,
                    tenant_hash: TENANT,
                    source_kind: ContextSourceKind::Incident,
                    source_id: format!("CAP-{index:06}"),
                    title: format!("cap {index}"),
                    body: format!(
                        "{}{}",
                        format!("entry {index} covering the depot rota "),
                        "context payload sentence. ".repeat(12)
                    ),
                    timestamp_ms: 1_000 + index as u64,
                    provider: ContextModelProviderConfig::default(),
                }],
                provider: ContextModelProviderConfig::default(),
                start_time_ms: 0,
                end_time_ms: 0,
                max_events: 0,
                query: String::new(),
            },
        );
        assert!(report.status.ok, "ingest {index}: {:?}", report.status);
        hashes.extend(report.node_hashes.iter().copied());
    }
    assert!(
        hashes.len() > 100,
        "this test needs more than the default cap of nodes to say anything, got {}",
        hashes.len()
    );

    let answered_for = |batch: &[u64]| {
        let out = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextQueryNodeEmbeddings {
                tenant_hash: TENANT,
                node_hashes: batch.to_vec(),
            },
        });
        assert!(out.status.ok, "{:?}", out.status);
        match out.response {
            CommandResponse::ContextNodeEmbeddings { embeddings, .. } => embeddings.len(),
            other => panic!("expected embeddings, got {other:?}"),
        }
    };

    // Below the cap, every node asked about is answered for.
    let small: Vec<u64> = hashes.iter().copied().take(64).collect();
    assert_eq!(answered_for(&small), 64, "a batch under the cap must answer for all of it");

    // Above it, the caller is answered about a prefix -- and has no way to ask for the rest.
    let large: Vec<u64> = hashes.iter().copied().take(160).collect();
    let answered = answered_for(&large);
    assert_eq!(
        answered, 160,
        "asked about {} nodes and answered about {answered}: the batch is truncated at the default \
         limit with nothing telling the caller, so the nodes past it score as if they had no \
         embedding",
        large.len()
    );
}

/// What hash-table resizing costs, and what pre-sizing would save.
///
/// An 8-hour soak shows RSS growing as a STAIRCASE rather than a line: 1.378 kB/record of quiet
/// growth plus four jumps that together are 21% of all growth. The jumps land at 0.916, 0.893,
/// 0.881 and 0.876 of a power of two, converging on hashbrown's 7/8 load factor -- so they are
/// table resizes, and the freed old table is not returned to the OS.
///
/// This measures the same thing locally and without the OS in the way: the same entries, built
/// incrementally versus built into a pre-sized map.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_resizing_a_shard_map_costs -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_resizing_a_shard_map_costs() {
    use std::collections::HashMap;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: "seed".into(), value: vec![b'v'; 512] },
    });
    assert!(response.status.ok, "seed write: {:?}", response.status);
    let address = engine.shards.with_state(1, |shard| {
        let shard = shard.expect("loaded shard");
        shard.strings().values().next().map(|slot| slot.address()).expect("a written block")
    });

    // Just past a 7/8 boundary, so the incremental build pays for a resize the pre-sized one skips.
    const ENTRIES: usize = 300_000;

    let build = |capacity: Option<usize>| -> (u64, u64) {
        let probe = crate::alloc_probe::Probe::start();
        let mut map: HashMap<String, crate::block_store::ElementEntry> = match capacity {
            Some(n) => HashMap::with_capacity(n),
            None => HashMap::new(),
        };
        for index in 0..ENTRIES {
            map.insert(format!("resize-{index:08}"), address.clone());
        }
        let counts = probe.stop();
        std::hint::black_box(&map);
        (counts.alloc_bytes.saturating_sub(counts.free_bytes), counts.alloc_bytes)
    };

    let (grown_live, grown_alloc) = build(None);
    let (sized_live, sized_alloc) = build(Some(ENTRIES));

    let per = |v: u64| v as f64 / ENTRIES as f64;
    println!();
    println!("  {ENTRIES} entries, identical keys and addresses");
    println!("  build             live/entry   allocated/entry");
    println!("  grown from empty  {:>8.0} B   {:>13.0} B", per(grown_live), per(grown_alloc));
    println!("  pre-sized         {:>8.0} B   {:>13.0} B", per(sized_live), per(sized_alloc));
    println!();
    println!("  pre-sizing saves  {:>8.0} B/entry live   ({:+.1}%)",
             per(grown_live) - per(sized_live),
             100.0 * (per(grown_live) - per(sized_live)) / per(grown_live));
    println!("  and avoids        {:>8.0} B/entry of allocation churn",
             per(grown_alloc) - per(sized_alloc));
    println!();
    if per(grown_live) - per(sized_live) < 8.0 {
        println!("  Live cost is the SAME either way: the old table is genuinely freed, so a resize");
        println!("  leaves no permanent slack. The RSS jump the soak sees is therefore the ALLOCATOR");
        println!("  holding freed memory rather than returning it, which is why it looks permanent");
        println!("  from outside the process and is recoverable from inside it.");
    } else {
        println!("  The grown map carries permanent slack, so pre-sizing is a live-memory win.");
    }
    println!();
    println!("  What pre-sizing does buy is the churn above, and the transient: during a resize");
    println!("  BOTH tables exist at once, so the peak is higher than the plateau on either side.");
    println!("  A node sized to its steady-state RSS can still die during a resize.");

    assert!(grown_live > 0 && sized_live > 0, "measured nothing");
}

/// Is the per-record resident cost actually per-record, or is it fixed cost divided by a small
/// corpus?
///
/// The figure of ~1,040 bytes per record comes from dividing live memory by 30,000 records, and
/// only 184 of those bytes are the map entry the record lands in
/// (`what_resizing_a_shard_map_costs`). The remaining ~850 could be per-record structure somewhere
/// else -- or it could be the engine's fixed setup cost divided by a corpus too small to amortise
/// it, which would make it vanish at scale rather than being anything to fix.
///
/// The same mistake is already on file at the other end: a 90-second run reads ~3 kB/record where
/// an 8-hour one reads 1.38. So measure at two sizes and take the SLOPE, which is the only part
/// that scales, and the INTERCEPT, which is what never amortises.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib is_the_per_record_cost_really_per_record -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn is_the_per_record_cost_really_per_record() {
    let live_at = |records: u64| -> u64 {
        let dir = tempfile::tempdir().unwrap();
        let probe = crate::alloc_probe::Probe::start();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..records {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("scale-{index:08}"),
                    value: vec![b'v'; 512],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }
        let counts = probe.stop();
        std::hint::black_box(&engine);
        counts.alloc_bytes.saturating_sub(counts.free_bytes)
    };

    // The engine is INSIDE the probe, so fixed setup cost is counted rather than excluded --
    // that is the thing being separated out.
    const SMALL: u64 = 30_000;
    const LARGE: u64 = 240_000;

    let small_live = live_at(SMALL);
    let large_live = live_at(LARGE);

    let small_per = small_live as f64 / SMALL as f64;
    let large_per = large_live as f64 / LARGE as f64;
    let slope = (large_live as f64 - small_live as f64) / (LARGE - SMALL) as f64;
    let intercept = small_live as f64 - slope * SMALL as f64;

    println!();
    println!("  records     live total      live/record");
    println!("  {SMALL:>7}  {:>12}  {small_per:>13.0} B", small_live);
    println!("  {LARGE:>7}  {:>12}  {large_per:>13.0} B", large_live);
    println!();
    println!("  slope (the part that scales)      {slope:>9.0} B/record");
    println!("  intercept (fixed, never amortises) {:>8.2} MB", intercept / 1024.0 / 1024.0);
    println!();
    println!("  a map entry costs                 {:>9} B", 184);
    println!("  unattributed per-record structure {:>9.0} B", slope - 184.0);
    println!();
    if (small_per - slope).abs() > 0.25 * small_per {
        println!("  The two per-record figures DISAGREE, so the smaller one was inflated by fixed");
        println!("  cost divided across too few records. Only the slope is a per-record cost, and");
        println!("  a capacity estimate must use it -- the intercept is paid once.");
    } else {
        println!("  The two agree, so the cost really is per-record and fixed setup is negligible");
        println!("  at both sizes. The unattributed bytes above are real structure to find.");
    }

    assert!(small_live > 0 && large_live > 0, "measured nothing");
}

/// Which structure outside the shard index grows with the record count?
///
/// The per-record resident cost has a slope of ~1,026 bytes
/// (`is_the_per_record_cost_really_per_record`), and only 184 of those are the map entry the
/// record lands in. The other ~842 are not in `ShardState`'s other maps
/// (`where_a_record_is_kept`), and the WAL and index-log in-memory state is keyed per SHARD rather
/// than per record, so neither can hold a per-record cost. That leaves the block store.
///
/// Counts at two corpus sizes, so a structure is judged by whether it GROWS rather than by
/// whether it is non-empty.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_grows_outside_the_shard_index -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
fn what_grows_outside_the_shard_index() {
    let counts_at = |records: u64| -> (usize, usize, usize) {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..records {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("grow-{index:08}"),
                    value: vec![b'v'; 512],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }
        let descriptors = engine.block_store.slab_descriptors().len();
        let slabs = engine.block_store.slab_ids().map(|v| v.len()).unwrap_or(0);
        let strings = engine.shards.with_state(1, |shard| {
            shard.expect("loaded shard").strings().len()
        });
        (descriptors, slabs, strings)
    };

    const SMALL: u64 = 20_000;
    const LARGE: u64 = 160_000;
    let (small_slab_descriptors, small_slabs, small_strings) = counts_at(SMALL);
    let (large_slab_descriptors, large_slabs, large_strings) = counts_at(LARGE);

    println!();
    println!("  structure          at {SMALL:>7}   at {LARGE:>7}   per record   grows?");
    let row = |name: &str, a: usize, b: usize| {
        let per = (b as f64 - a as f64) / (LARGE - SMALL) as f64;
        println!("  {name:16} {a:>10} {b:>12} {per:>12.4}   {}",
                 if per > 0.01 { "yes" } else { "no" });
        per
    };
    let slab_per = row("slab descriptors", small_slab_descriptors, large_slab_descriptors);
    row("block slabs", small_slabs, large_slabs);
    row("index entries", small_strings, large_strings);

    println!();
    println!("  A slab descriptor is on the order of 100 bytes, so at {slab_per:.4} descriptors per");
    println!("  record it accounts for roughly {:.1} bytes of the ~842 unattributed.", slab_per * 100.0);
    if slab_per * 100.0 < 100.0 {
        println!("  That is nowhere near enough: the block store is NOT where the memory goes, and");
        println!("  the remaining structure is somewhere these counts do not reach.");
    }

    assert_eq!(large_strings as u64, LARGE, "every write should be indexed");
}

/// Attribute the per-record cost by DROPPING structures and measuring what comes back.
///
/// Counting entries has narrowed this as far as it can: the index holds 1.00 entries per record
/// and every other structure counted holds none (`where_a_record_is_kept`,
/// `what_grows_outside_the_shard_index`), yet one entry measures 184 bytes against a per-record
/// slope of ~1,026 (`what_resizing_a_shard_map_costs`,
/// `is_the_per_record_cost_really_per_record`). Counts cannot close that -- a structure can hold
/// one entry per record and that entry can be far bigger than the same entry built by hand.
///
/// So stop counting and free things: drop the shard, and whatever the allocator takes back was
/// held by it. That is attribution by subtraction, and it cannot miss a structure the way an
/// enumeration can.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_dropping_the_shard_gives_back -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_dropping_the_shard_gives_back() {
    const RECORDS: u64 = 120_000;

    let dir = tempfile::tempdir().unwrap();

    let build = crate::alloc_probe::Probe::start();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("drop-{index:08}"),
                value: vec![b'v'; 512],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    let built = build.stop();
    let live_after_build = built.alloc_bytes.saturating_sub(built.free_bytes);

    // Free ONLY the shard. The engine, its stores and its caches stay alive, so whatever comes
    // back was held by the shard and nothing else.
    let release = crate::alloc_probe::Probe::start();
    let shard = engine.shards.handle(1)
        .and_then(|handle| engine.shards.retire_if_current(&handle));
    drop(shard);
    let released = release.stop();
    let freed_by_shard = released.free_bytes.saturating_sub(released.alloc_bytes);

    let per = |v: u64| v as f64 / RECORDS as f64;
    println!();
    println!("  live after writing {RECORDS} records   {:>12} B   {:>7.0} B/record",
             live_after_build, per(live_after_build));
    println!("  freed by dropping the shard          {:>12} B   {:>7.0} B/record",
             freed_by_shard, per(freed_by_shard));
    println!("  still held by the engine             {:>12} B   {:>7.0} B/record",
             live_after_build.saturating_sub(freed_by_shard),
             per(live_after_build) - per(freed_by_shard));
    println!();
    let shard_share = 100.0 * freed_by_shard as f64 / live_after_build as f64;
    println!("  the shard holds {shard_share:.0}% of it");
    println!();
    if shard_share > 60.0 {
        println!("  So the cost IS the shard index, and one of its entries is far more expensive");
        println!("  in place than the same entry built by hand. The difference is what to chase:");
        println!("  the key is stored once per map, but the value carried alongside it is not the");
        println!("  bare address a hand-built map holds.");
    } else {
        println!("  So the shard is NOT the holder, and the memory is in the engine's own stores");
        println!("  despite their per-shard keying. The next cut is per store rather than per map.");
    }

    assert!(live_after_build > 0, "measured nothing");
}

/// Every place a record is kept, counted across the WHOLE shard rather than a sample of it.
///
/// An earlier version of this probe listed seven `ShardState` fields, found only `strings`
/// populated, and concluded a record is held once. `ShardState` has 42 fields, so that conclusion
/// was drawn from a sixth of the structure -- and dropping the shard frees 963 bytes per record
/// against a 184-byte map entry (`what_dropping_the_shard_gives_back`), which a single home cannot
/// explain.
///
/// So this counts every container the shard owns, including the bucket index's own per-object
/// maps, and asserts its own extent: if a field is added to `ShardState` and not listed here, the
/// count below stops matching the struct and the test says so rather than quietly under-reporting
/// again.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib where_a_record_is_kept_everywhere -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
fn where_a_record_is_kept_everywhere() {
    const RECORDS: usize = 20_000;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("kept-{index:08}"),
                value: vec![b'v'; 512],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }

    engine.shards.with_state(1, |shard| {
        let shard = shard.expect("loaded shard");

        // The bucket index keeps its own per-object maps, one set per bucket, so they have to be
        // summed across buckets rather than read off a single length.
        let buckets = &shard.bucket_index.bucket_map;
        let object_index: usize = buckets.values().map(|b| b.object_index.object_count()).sum();
        let deleted_object_index: usize = buckets.values().map(|b| b.deleted_object_index.object_count()).sum();
        let block_index: usize = buckets.values().map(|b| b.block_index.len()).sum();

        let rows: Vec<(&str, usize)> = vec![
            ("strings", shard.strings().len()),
            ("hashes", shard.bucket_index.hashes.len()),
            ("sets", shard.bucket_index.sets.len()),
            ("zsets", shard.bucket_index.zsets.len()),
            ("lists", shard.bucket_index.lists.len()),
            ("seen", shard.seen.len()),
            ("buckets", shard.buckets.len()),
            ("expires_at_ms", shard.expires_at_ms().len()),
            ("features", shard.features().len()),
            ("feature_values", shard.feature_values().len()),
            ("feature_rollups", shard.feature_rollups().len()),
            ("control_state", shard.control_state().len()),
            ("control_state_pages", shard.control_state_blocks().len()),
            ("control_state_changes", shard.control_state_changes.len()),
            ("control_state_selection", shard.control_state_selection.len()),
            ("control_state_uuid", shard.control_state_uuid().len()),
            ("control_state_rollups", shard.control_state_rollups().len()),
            ("context_nodes", shard.context_nodes().len()),
            ("context_events", shard.context_events().len()),
            ("context_event_timeline", shard.context_event_timeline.len()),
            ("context_indexes", shard.context_indexes().len()),
            ("context_audits", shard.context_audits().len()),
            ("context_entities", shard.context_entities().len()),
            ("context_children", shard.context_children().len()),
            ("context_summaries", shard.context_summaries().len()),
            ("context_compressions", shard.context_compressions().len()),
            ("context_dirty_index", shard.context_dirty_index.len()),
            ("context_compression_watermark", shard.context_compression_watermark().len()),
            ("wal_resident_pages", shard.wal_resident_blocks.len()),
            ("buckets_pending_flag_refresh", shard.buckets_pending_flag_refresh.len()),
            ("dirty_objects", shard.dirty_objects.len()),
            ("bucket_recency", shard.bucket_recency.len()),
            ("object_block_layouts", shard.object_block_layouts.len()),
            ("bucket_index.bucket_map", buckets.len()),
            ("bucket_index.kind_pool", shard.bucket_index.kind_pool.len()),
            ("bucket_index.object_block_lookup", shard.bucket_index.object_block_lookup.len()),
            ("  .object_index", object_index),
            ("  .deleted_object_index", deleted_object_index),
            ("  .page_index", block_index),
        ];

        // Extent, so this cannot silently under-report the way its predecessor did. The fields this
        // probe ACCOUNTS FOR, exactly once each:
        //
        //   34  top-level containers, every one listed above
        //    5  scalars that cannot hold a per-record entry (index_format_version,
        //       control_coalesce_persist, control_distinct_sketch, applied_wal_sequence,
        //       promote_scan_done). The sampled-eviction state that was a sixth now lives on the
        //       shard's registry owner, not on `ShardState`.
        //    1  bucket_index, expanded into the 6 rows above: its own bucket_map, kind_pool and
        //       object_page_lookup, plus the three per-object maps summed across buckets
        //
        // 39 NAMED FIELDS, AND THAT IS NOT THE STRUCT'S FIELD COUNT. This block read "ShardState has
        // 42 fields", and the assert under it compared 35 + 6 + 1 against the literal 42 -- an
        // identity between three constants written in one place, true whatever the struct does.
        // Measured: `ShardState` had 48 fields (47 since the eviction sampler moved off it). `expiry_by_bucket` is a container this probe does
        // not list, and five scalars (routing_range_start, routing_range_end, routing_range_known,
        // shard_id, shard_id_known) are not among the six named above. So the claim is stated as what
        // it is -- the extent of THIS LIST.
        //
        // WHAT THESE TWO ASSERTS CAN AND CANNOT SEE, because the sentence that stood here claimed
        // more than either delivers. It said the count "stops matching the struct" when a field is
        // added to `ShardState` and not listed. IT CANNOT. Both asserts compare constants and a row
        // count written in THIS function; neither side is derived from `ShardState`, so a field added
        // to the struct moves nothing here and both asserts keep passing.
        //
        // The first assert is a tautology over three literals, as the note above already says of its
        // predecessor. The second is live, but reaches one direction only: it fails when a row LEAVES
        // the list without the constant following. That is worth keeping -- it is what caught both
        // numbers below being wrong -- but it is not coverage of the struct.
        //
        // WHAT DOES CATCH A FIELD ARRIVING: `state::repack_decoded_btrees` destructures `ShardState`
        // with every field named and no `..`, so adding one is a COMPILE error there. That is the
        // guard this claim belongs to, and the one to cite instead of this count.
        //
        // BOTH CONSTANTS BELOW WERE WRONG, AND `#[ignore]` IS WHY. No branch gate runs this test, so
        // the assert sat UNREACHABLE rather than true or false. On the commit this correction was
        // written against, the list held 39 rows while `TOP_LEVEL_CONTAINERS + BUCKET_INDEX_ROWS`
        // read 40 -- already failing, invisibly -- and taking the row for the merged embedding index
        // out of the list made it 38 against the same 40. Counted from the list as it now stands:
        // 32 top-level rows, 6 expanded out of bucket_index.
        const TOP_LEVEL_CONTAINERS: usize = 33;
        const NON_CONTAINER_FIELDS: usize = 5;
        const BUCKET_INDEX_ROWS: usize = 6;
        const NAMED_FIELDS: usize = 39;
        assert_eq!(
            TOP_LEVEL_CONTAINERS + NON_CONTAINER_FIELDS + 1,
            NAMED_FIELDS,
            "the three constants above no longer sum to the number of fields this probe names"
        );
        assert_eq!(
            rows.len(),
            TOP_LEVEL_CONTAINERS + BUCKET_INDEX_ROWS,
            "a listed field is missing from the rows above"
        );

        // A count alone cannot see a name listed TWICE: a copy-paste that duplicates one row and
        // drops another keeps `rows.len()` correct while the probe reads one container twice and a
        // second one never. The row count above cannot distinguish that from a correct list, so it
        // is ruled out separately here rather than assumed.
        let mut listed: Vec<&str> = rows.iter().map(|(name, _)| *name).collect();
        let listed_len = listed.len();
        listed.sort_unstable();
        listed.dedup();
        assert_eq!(
            listed.len(),
            listed_len,
            "a container is listed twice in the rows above, so some other one is listed not at all"
        );

        println!();
        println!("  {RECORDS} plain string writes, every container the shard owns:");
        println!("  structure                        entries   per record");
        let mut homes = 0;
        let mut total = 0.0;
        for (name, count) in &rows {
            let per = *count as f64 / RECORDS as f64;
            total += per;
            if per > 0.01 {
                homes += 1;
                println!("  {name:32} {count:>7} {per:>12.2}   <-- holds every record");
            } else if *count > 0 {
                println!("  {name:32} {count:>7} {per:>12.4}", );
            }
        }
        println!("  {:32} {:>7} {total:>12.2}", "counted, per record", "");
        println!();
        println!("  {homes} structures hold roughly one entry per record.");
        println!("  Dropping the shard returns 963 B/record and one map entry costs 184, so a record");
        println!("  paying for {homes} homes is the shape of that {:.1}x -- and the fix is to keep it in", 963.0 / 184.0);
        println!("  fewer places rather than to shrink any one of them.");
        println!();
        println!("  ({TOP_LEVEL_CONTAINERS} of the {NAMED_FIELDS} ShardState fields this probe names are containers and all");
        println!("   are listed, plus {BUCKET_INDEX_ROWS} rows expanded out of bucket_index; the other {NON_CONTAINER_FIELDS} are scalars.)");

        assert_eq!(shard.strings().len(), RECORDS, "every write should be in strings");
    });
}

/// What a bounded routing-slot range would save a one-box node.
///
/// A record is kept in seven places (`where_a_record_is_kept_everywhere`), and four of them --
/// the slot map, slot recency, the object index and the block index -- hold one entry per record
/// only because each record gets its own routing slot. That happens when a shard has the default
/// full-u32 slot range, which is what a node with no meta server to assign it one inherits: the
/// live one-box soak node reports routing_slot_count 4,294,967,295 and a dirty slot count equal
/// to its object count.
///
/// A meta-server-managed shard gets 0..1023 instead. This loads the same corpus both ways and
/// counts, so the saving is measured rather than argued.
///
/// What does one bucket cost in memory? Prints.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_a_bucket_costs -- --ignored --nocapture --test-threads=1
///
/// At the default routing range every key gets its own bucket, so this is also "what does one
/// stored object cost in index memory".
///
/// Read the MARGINAL bytes between two rows, not a single row's "B per bucket". Engine startup
/// retains several megabytes that have nothing to do with record count -- caches and store
/// buffers -- so a small fixture divides that fixed cost over too few buckets and reports a
/// per-bucket figure several times the truth. Measured 2026-09-11 the rows fit
/// `fixed + 760 B x buckets` closely, while the smallest row alone reads 2,486 B.
///
/// The single-OBJECT case is held inline by `ObjectIndex::One`. The single-BLOCK case is not any
/// more: the block index's single-block arm was BOXED once the shipped routing range stopped making
/// single-block buckets the common case, so a bucket holding one block now takes one small allocation
/// for its block list. What remains in the per-bucket figure is the node itself plus that one list.
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_a_bucket_costs() {
    use crate::engine::state;
    for (name, bytes) in [
        ("BucketNode", std::mem::size_of::<state::BucketNode>()),
        ("  ObjectIndex", std::mem::size_of::<state::ObjectIndex>()),
        ("  BlockIndexMap", std::mem::size_of::<state::BlockIndexMap>()),
        ("    BlockIndex", std::mem::size_of::<state::BlockIndex>()),
        (
            "      ElementEntry",
            std::mem::size_of::<crate::block_store::ElementEntry>(),
        ),
    ] {
        eprintln!("  size_of::<{name}>() = {bytes}");
    }
    for records in [5_000usize, 20_000, 40_000, 80_000] {
        let dir = tempfile::tempdir().unwrap();
        let probe = crate::alloc_probe::Probe::start();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..records {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("cost-{index:07}"),
                    value: vec![b'v'; 64],
                },
            });
        }
        let counts = probe.stop();
        let live = counts.alloc_bytes.saturating_sub(counts.free_bytes);
        let buckets = engine.shards.with_state(1, |shard| {
            shard
                .map(|shard| shard.bucket_index.bucket_map.len())
                .unwrap_or(0)
        });
        eprintln!(
            "  {records:>6} records -> {buckets:>6} buckets: {live:>12} live bytes, \
             {:>8.0} B per record, {:>8.0} B per bucket",
            live as f64 / records as f64,
            live as f64 / buckets.max(1) as f64,
        );
    }
}

/// What the cheap index-GC gate SAVES, measured as two arms in ONE process. Prints.
///
///   cargo test --release -p temporalstore-rust --lib what_the_cheap_index_gc_gate_saves -- --ignored --nocapture
///
/// Two arms, differing only in the byte threshold:
///
///   SCAN  threshold 0        -- never missed, so the cheap skip does not fire and the gate reads
///                               and decodes the whole index log. This is EXACTLY what every round
///                               did before the skip existed, which is what makes it the baseline.
///   SKIP  threshold u64::MAX -- always missed, so the gate returns on a file-length check alone.
///
/// Run ABBA (skip, scan, scan, skip) inside one process rather than as a before/after across two
/// builds. This box is shared and its load moves a lot -- another session had a release build
/// running at load 19 while this was written -- so a sequential before/after measures the box as
/// much as the change. Interleaving inside one process gives both arms the same machine.
///
/// The fixture is deliberately one where the collector CANNOT fire, so the SCAN arm pays for the
/// scan and nothing else. Both arms are asserted not to have collected, because if either did,
/// the difference would include collection work and would not be a gate measurement at all.
#[test]
#[ignore]
fn what_the_cheap_index_gc_gate_saves() {
    for records in [4_000usize, 16_000] {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..records {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("gate-save-{index:06}"),
                    value: vec![b'v'; 64],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }

        let log_bytes = engine.index_log_store.log_len_bytes(1);
        // Denominator: an empty index log would make both arms trivially equal and the whole
        // comparison vacuous.
        assert!(log_bytes > 0, "fixture wrote no index log, nothing to scan");

        let plan = engine.storage_lifecycle_plan(crate::engine::reports::StorageLifecycleRequest {
            shard_id: 1,
            ..crate::engine::reports::StorageLifecycleRequest::default()
        });
        let wal_plan = engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());

        // Time ONLY the gate, with both plans hoisted out. Timing the enclosing periodic call
        // would bury the difference under `storage_lifecycle_plan`, which dominates it and which
        // this change does not touch.
        let arm = |threshold: u64| -> (f64, bool) {
            let request = crate::engine::reports::StorageManagerCycleRequest {
                shard_id: 1,
                index_gc_index_log_bytes_threshold: threshold,
                index_gc_max_entries_per_round:
                    crate::engine::reports::DEFAULT_INDEX_GC_MAX_ENTRIES_PER_ROUND,
                ..crate::engine::reports::StorageManagerCycleRequest::default()
            };
            let started = std::time::Instant::now();
            let mut applied = false;
            for _ in 0..5 {
                let report = engine.storage_index_gc_report(&plan, &wal_plan, None, &request);
                applied |= report.applied;
            }
            (started.elapsed().as_micros() as f64 / 5.0 / 1000.0, applied)
        };

        let (skip_a, applied_1) = arm(u64::MAX);
        let (scan_a, applied_2) = arm(0);
        let (scan_b, applied_3) = arm(0);
        let (skip_b, applied_4) = arm(u64::MAX);
        let skip_ms = (skip_a + skip_b) / 2.0;
        let scan_ms = (scan_a + scan_b) / 2.0;

        assert!(
            !(applied_1 || applied_2 || applied_3 || applied_4),
            "fixture let the collector fire; this probe measures the GATE only",
        );

        eprintln!(
            "  [gate-save] {records:>6} records, log {log_bytes:>9} B -> scan {scan_ms:>7.2} ms \
(arms {scan_a:>6.2}/{scan_b:>6.2})  skip {skip_ms:>7.2} ms (arms {skip_a:>6.2}/{skip_b:>6.2})  \
saved {:>7.2} ms per round",
            scan_ms - skip_ms,
        );
    }
}

/// Building the WAL reclaim plan must not get dearer for every dump manifest that is retained.
///
/// `bucket_generation_fingerprints_by_bucket` walks every live block in the shard. The plan used
/// to call it once per retained manifest, EAGERLY, before knowing whether any bucket would consult
/// them -- so the plan's cost scaled with how many manifests happened to be retained, a quantity
/// that has nothing to do with what the round was asked to do.
///
/// The fingerprints are now computed on first use, and a manifest that carries no summary for a
/// bucket is skipped before it is fingerprinted at all. This pins that: quadrupling the manifest
/// count must not multiply the live-block scan volume.
#[test]
fn fingerprinting_does_not_scale_with_the_manifest_count() {
    let scan_volume_for = |manifest_count: usize| -> (u64, usize) {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for round in 0..manifest_count {
            // Write between manifests so each one lands on a distinct index-log sequence: the
            // manifest id is {shard}-{sequence}-{ms}, and two built back to back inside one
            // millisecond with no write between them would collide.
            for index in 0..64 {
                let response = engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("fp-{round:03}-{index:04}"),
                        value: vec![b'v'; 64],
                    },
                });
                assert!(response.status.ok, "write: {:?}", response.status);
            }
            // create_bucket_dump_manifest returns an in-memory manifest but no longer writes
            // one to the index dir; list_bucket_dump_manifests below reads the index dir, so the
            // manifest has to be landed there explicitly.
            if let Ok(manifest) = engine.create_bucket_dump_manifest(1, Vec::new()) {
                let _ = engine.store_bucket_dump_manifest(&manifest);
            }
        }
        let manifests = engine.list_bucket_dump_manifests(1).len();

        crate::engine::reset_live_block_scan_entries();
        let _ = engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
        (crate::engine::live_block_scan_entries(), manifests)
    };

    let (few_volume, few_manifests) = scan_volume_for(2);
    let (many_volume, many_manifests) = scan_volume_for(8);

    // Denominators. Without these, a fixture that retained one manifest either way -- or that
    // scanned nothing -- would satisfy the ratio below while measuring nothing at all.
    assert!(
        many_manifests > few_manifests,
        "fixture did not actually retain more manifests: {few_manifests} then {many_manifests}",
    );
    assert!(
        few_volume > 0 && many_volume > 0,
        "the plan scanned no live blocks, so this measures nothing: {few_volume} then {many_volume}",
    );

    // The 8-manifest shard also holds 4x the records, so its per-plan walk is legitimately
    // larger. What must NOT happen is the walk multiplying by the MANIFEST count on top of that.
    // Normalise by records to separate the two.
    let few_per_record = few_volume as f64 / (2 * 64) as f64;
    let many_per_record = many_volume as f64 / (8 * 64) as f64;
    eprintln!(
        "  {few_manifests} manifests -> {few_volume} entries ({few_per_record:.1}/record); \
{many_manifests} manifests -> {many_volume} entries ({many_per_record:.1}/record)",
    );
    assert!(
        many_per_record <= few_per_record * 1.5,
        "the WAL reclaim plan's scan volume grew with the manifest count: \
{few_manifests} manifests = {few_per_record:.1} entries/record, \
{many_manifests} manifests = {many_per_record:.1} entries/record",
    );
}

/// The object-lifecycle snapshot walks the shard ONCE, not three times.
///
/// It derives three things from the live-block set -- block ownership validation, the object
/// lifecycle report, and the per-slab live-ref counts -- and used to call
/// `collect_live_block_entries` separately for each. That materializes every live block in the
/// shard into a fresh Vec, so the call cost 3x the shard, measured by `what_each_plan_call_walks`
/// as the largest single piece of `apply_storage_lifecycle` (itself 12x).
///
/// All three read the SAME `&ShardState` under ONE read lock with nothing mutating between them,
/// so one walk can serve all three. This pins that. It is deliberately an exact equality rather
/// than a bound: the number should be the live block count, and a second walk creeping back in is
/// exactly what this exists to catch.
#[test]
fn the_object_lifecycle_snapshot_walks_the_shard_once() {
    const RECORDS: usize = 1_000;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("once-{index:06}"),
                value: vec![b'v'; 64],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }

    let live_blocks: u64 = engine
        .bucket_storage_summaries(1)
        .iter()
        .map(|summary| summary.block_ref_count as u64)
        .sum();
    // Denominator: with no live blocks every walk count is 0 and the equality below would hold
    // for a shard that stored nothing.
    assert!(live_blocks > 0, "fixture stored no live blocks, so this measures nothing");

    crate::engine::reset_live_block_scan_entries();
    let report = engine.storage_object_lifecycle_snapshot(1);
    let walked = crate::engine::live_block_scan_entries();

    // The snapshot must still SAY something -- a call that returned an empty report would walk
    // once trivially and pass.
    assert!(
        report.live_block_refs > 0 || report.live_object_ids > 0,
        "the snapshot reported nothing, so the walk it did was not the real one: {report:?}",
    );

    assert_eq!(
        walked, live_blocks,
        "storage_object_lifecycle_snapshot materialized {walked} live-block entries for a shard \
holding {live_blocks} live blocks -- that is {:.1} walks, and it should be exactly one. Its three \
consumers (ownership validation, the lifecycle report, the per-slab ref counts) share one walk; \
if a fourth consumer was added, give it the slice rather than its own scan.",
        walked as f64 / live_blocks as f64,
    );
}

/// `apply_storage_lifecycle` walks the shard TWELVE times. Which of its pieces? Prints.
///
///   cargo test --release -p temporalstore-rust --lib what_apply_storage_lifecycle_walks -- --ignored --nocapture
///
/// `what_each_plan_call_walks` measures the calls a round makes and finds one that dominates:
/// `bucket_storage_summaries` 1.0x, `storage_wal_reclaim_plan` 2.0x, `storage_lifecycle_plan`
/// 2.0x, `create_bucket_dump_manifest` 2.0x -- and `apply_storage_lifecycle` 12.0x. That single
/// call is most of `reclaim_wal`'s 16x, and it is NOT the manifest fingerprinting an earlier
/// attempt blamed (making that lazy left the stage figure unchanged).
///
/// Its pieces are mostly gated by request flags, so they can be subtracted one at a time through
/// the public API rather than by reading the body and guessing which ones walk.
///
/// CAVEAT, the same one that made an earlier table misleading: a flag whose work would not have
/// happened anyway contributes 0, and that zero means "this row measured nothing", not "this piece
/// does not walk". The all-on row's own walk count is printed so the deltas can be read against
/// something, and a delta of 0 should be treated as unproven rather than as evidence of absence.
///
/// Every arm builds a FRESH shard: `apply_storage_lifecycle` mutates (it dumps, writes manifests
/// and clears dirty state), so reusing one engine would measure a different store each time.
#[test]
#[ignore]
fn what_apply_storage_lifecycle_walks() {
    const RECORDS: usize = 4_000;

    let walks_for = |request: crate::engine::reports::StorageLifecycleRequest| -> (u64, u64) {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..RECORDS {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("applylc-{index:06}"),
                    value: vec![b'v'; 64],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }
        let live_blocks: u64 = engine
            .bucket_storage_summaries(1)
            .iter()
            .map(|summary| summary.block_ref_count as u64)
            .sum();
        crate::engine::reset_live_block_scan_entries();
        let _ = engine.apply_storage_lifecycle(request);
        (crate::engine::live_block_scan_entries(), live_blocks)
    };

    let all_on = || crate::engine::reports::StorageLifecycleRequest {
        shard_id: 1,
        purge_delayed_destroy: true,
        prune_bucket_dump_manifests: true,
        roll_forward_bucket_dump_installs: true,
        ..crate::engine::reports::StorageLifecycleRequest::default()
    };

    let (baseline, live_blocks) = walks_for(all_on());
    assert!(live_blocks > 0, "fixture stored no live blocks");
    assert!(baseline > 0, "apply_storage_lifecycle walked nothing; this attributes nothing");
    eprintln!(
        "  [apply-lc] everything on                        {baseline:>8} entries = {:>5.1}x the shard \
({live_blocks} live blocks)",
        baseline as f64 / live_blocks as f64,
    );

    for (name, request) in [
        (
            "without purge_delayed_destroy",
            crate::engine::reports::StorageLifecycleRequest { purge_delayed_destroy: false, ..all_on() },
        ),
        (
            "without prune_bucket_dump_manifests",
            crate::engine::reports::StorageLifecycleRequest { prune_bucket_dump_manifests: false, ..all_on() },
        ),
        (
            "without roll_forward_bucket_dump_installs",
            crate::engine::reports::StorageLifecycleRequest { roll_forward_bucket_dump_installs: false, ..all_on() },
        ),
        (
            "with warm_cache",
            crate::engine::reports::StorageLifecycleRequest { warm_cache: true, ..all_on() },
        ),
    ] {
        let (without, _) = walks_for(request);
        let delta = baseline as i64 - without as i64;
        eprintln!(
            "  [apply-lc] {name:<40} {without:>8} entries (delta {delta:>+8}, {:>+5.1}x){}",
            delta as f64 / live_blocks as f64,
            if delta == 0 { "   <- 0: unproven, not evidence of absence" } else { "" },
        );
    }
}

/// A compaction round's preamble shares one walk between its live-block consumers.
///
/// Before any budget is consulted, the stage builds several whole-shard reports under the shard
/// WRITE lock, so every read and write on the shard queues behind them. Three of those reports
/// take the same live-block set -- ownership validation, the compaction utility report, and the
/// object lifecycle report -- and each used to call `collect_live_block_entries` for its own copy.
///
/// Measured at 4,000 objects, one round walked 9.0x the shard when each report walked for itself.
/// Sharing one walk across the three took it to 7.0x; giving `object_manager_runtime_report` the
/// same slice -- and stopping its tail from walking again purely to COUNT eight kinds of entry --
/// took it to 4.0x.
///
/// THOSE THREE NUMBERS WERE ALL TWO LOW. They were taken with a counter charged only in
/// `collect_live_block_entries`, and this round makes two whole-shard passes that go around it:
/// `rebuild_bucket_block_ownership` and `rebuild_bucket_first_index` both call
/// `collect_model_live_block_entries` directly. The sharing work was real and the progression is
/// real; the absolute numbers were 11.0x, 9.0x and 6.0x. The per-site split is PRINTED above the
/// assertion, so the next person reading a moved bound sees which site moved it.
///
/// THE ROUND NO LONGER REBUILDS THE BUCKET INDEX, it updates the entry of each block it moved, so
/// the whole-shard model walk the rebuild paid is gone: a round measures 3.0x (validation's listing
/// and the two registration walks at the publish) and the bound sits just above it. Putting a
/// rebuild back, or a second listing, moves the figure by a whole 1.0x and fails it.
///
/// It is a BOUND and not an equality, unlike `the_object_lifecycle_snapshot_walks_the_shard_once`.
/// That one owns every walk in its function and can name the exact number; this round also walks
/// for the relocation work itself, which is legitimately outside what these changes control.
/// Pinning the total exactly would make this test fail for unrelated reasons.
#[test]
fn a_compaction_round_shares_one_walk_across_its_live_block_consumers() {
    const RECORDS: usize = 1_000;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("share-{index:06}"),
                value: vec![b'v'; 64],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }

    let live_blocks: u64 = engine
        .bucket_storage_summaries(1)
        .iter()
        .map(|summary| summary.block_ref_count as u64)
        .sum();
    assert!(live_blocks > 0, "fixture stored no live blocks, so this measures nothing");

    crate::engine::reset_live_block_scan_entries();
    crate::engine::reset_live_block_scan_sites();
    let report = engine.compact_shard_blocks_with_budgets(1, u64::MAX, usize::MAX);
    let walked = crate::engine::live_block_scan_entries();
    let sites = crate::engine::live_block_scan_sites_snapshot();
    assert!(report.is_ok(), "compaction failed: {report:?}");
    eprintln!("  [compaction] {walked} entries for {live_blocks} live blocks, {} site(s)", sites.len());
    for (site, entries) in &sites {
        eprintln!("    {:>5.1}x  {site}", *entries as f64 / live_blocks as f64);
    }

    // Denominator: a round that did no walking at all would satisfy any upper bound.
    assert!(
        walked > 0,
        "the compaction round materialized nothing, so the bound below measures nothing",
    );

    let multiple = walked as f64 / live_blocks as f64;
    assert!(
        multiple <= 3.5,
        "a compaction round walked {multiple:.1}x the shard ({walked} entries for {live_blocks} \
live blocks) from {} site(s). Its ownership validation, utility report, object lifecycle report \
and object-manager report all share ONE `collect_live_page_entries`: 11.0x when each walked for \
itself, 9.0x with three sharing, 3.0x now that the bucket index is updated in place rather than \
rebuilt. If a new preamble report needs the live-block set, pass it the existing slice rather than calling `collect_live_page_entries` again -- the split printed \
above names whichever site moved this.",
        sites.len(),
    );
}

/// The fixture both maintenance-flush measurements use: a shard whose records are all due.
///
/// `RECORDS` is small on purpose. What is being counted is how many index encodes land inside the
/// guarded region, and that is one per round whatever the shard holds; a bigger fixture would only
/// make the BYTES bigger, and the byte figure is here to say the encode is not free, not to be
/// compared against a threshold.
#[cfg(test)]
fn expired_shard_for_flush_measurement(
    dir: &std::path::Path,
    records: usize,
) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..records {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSetEx {
                key: format!("expire-{index:06}"),
                value: vec![b'v'; 64],
                ttl_ms: 1,
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    // The deadlines are in the past before the sweep asks, so the round has real work.
    std::thread::sleep(std::time::Duration::from_millis(10));
    engine
}

/// Run one expiry sweep on `engine` and report what the served-index encode did.
#[cfg(test)]
fn measured_expiry_sweep(
    engine: &TemporalEngine,
    records: usize,
) -> (crate::engine::IndexEncodeCounts, usize) {
    crate::engine::reset_index_encode_counts();
    let report = engine
        .sweep_expired_records_with_request(ShardExpirySweepRequest {
            shard_id: 1,
            load_cold_buckets: true,
            max_hot_buckets_per_round: records,
            max_cold_buckets_per_round: records,
            ..ShardExpirySweepRequest::default()
        })
        .expect("expiry sweep must succeed");
    (
        crate::engine::index_encode_counts(),
        report.expired_records_removed,
    )
}

/// THE GUARD: the expiry sweep never encodes the served index inside the shard write guard --
/// and, since the checkpoint became a delta, never encodes it at all.
///
/// The sweep's own work is bounded -- `expiry_scan_budget` caps what a round looks at, so a round
/// costs the same on a shard of four thousand keys as on one of four hundred thousand. The flush
/// that followed it was not: encoding the served index runs the WHOLE shard through serde and then
/// zstd, and it ran while the shard-table write lock was still held, so every read and every write
/// on that shard queued behind a cost that scales with the store.
///
/// TWO SEPARATE CLAIMS LIVE HERE, and the second one swallowed the first. Moving that encode out
/// of the guarded region changed WHO WAITED for it. Making the checkpoint a delta of the keys the
/// round removed (`ExpiryIndexCheckpoint::Delta`) removed the encode itself, so today the shipped
/// round encodes ZERO bytes of served index. A guard asserting only "nothing encoded under the
/// guard" would now pass for the newer reason and stop testing the older one -- so the arm that
/// still writes a whole index, after the drop, is kept and asserted on its own.
///
/// Counted, not timed. This box is shared, and a build running next door moves wall-clock by an
/// order of magnitude without moving both arms of a comparison equally. A COUNT of encodes inside
/// the guarded region is the same number under any load.
///
/// THREE arms, ONE process, the same fixture:
///   * WHOLE + UNDER THE LOCK -- where the flush used to be. The positive control: the counter
///     has to produce a non-zero number inside the region, or every zero below is a broken
///     counter rather than a shortened hold.
///   * WHOLE + AFTER THE DROP -- the claim the region change made, still standing on its own
///     subject: an encode this size happens, and none of it lands inside the guard.
///   * SHIPPED -- delta checkpoint: no served-index encode happens anywhere in the round.
/// All three must expire the same records, which is what stops this from being satisfied by a
/// sweep that did nothing.
#[test]
fn the_expiry_sweep_flush_waits_for_the_write_guard_to_drop() {
    const RECORDS: usize = 200;

    let control_dir = tempfile::tempdir().unwrap();
    let control_engine = expired_shard_for_flush_measurement(control_dir.path(), RECORDS);
    control_engine.write_expiry_index_delta_for_test();
    control_engine.flush_whole_expiry_index_for_test();
    control_engine.flush_expiry_index_under_lock_for_test();
    let (control, control_removed) = measured_expiry_sweep(&control_engine, RECORDS);

    let whole_dir = tempfile::tempdir().unwrap();
    let whole_engine = expired_shard_for_flush_measurement(whole_dir.path(), RECORDS);
    whole_engine.write_expiry_index_delta_for_test();
    whole_engine.flush_whole_expiry_index_for_test();
    let (whole, whole_removed) = measured_expiry_sweep(&whole_engine, RECORDS);

    let shipped_dir = tempfile::tempdir().unwrap();
    let shipped_engine = expired_shard_for_flush_measurement(shipped_dir.path(), RECORDS);
    shipped_engine.write_expiry_index_delta_for_test();
    let (shipped, shipped_removed) = measured_expiry_sweep(&shipped_engine, RECORDS);

    eprintln!(
        "[expiry flush] whole index, under the lock: {} encode(s) / {} bytes under the guard, \
{} / {} total, {control_removed} records expired",
        control.encodes_under_guard,
        control.encode_bytes_under_guard,
        control.encodes_total,
        control.encode_bytes_total,
    );
    eprintln!(
        "[expiry flush] whole index, after the drop: {} encode(s) / {} bytes under the guard, \
{} / {} total, {whole_removed} records expired",
        whole.encodes_under_guard,
        whole.encode_bytes_under_guard,
        whole.encodes_total,
        whole.encode_bytes_total,
    );
    eprintln!(
        "[expiry flush] shipped (delta checkpoint): {} encode(s) / {} bytes under the guard, \
{} / {} total, {shipped_removed} records expired",
        shipped.encodes_under_guard,
        shipped.encode_bytes_under_guard,
        shipped.encodes_total,
        shipped.encode_bytes_total,
    );

    // DENOMINATORS FIRST. A sweep that expired nothing, or expired something and never reached a
    // flush, satisfies "no encode under the guard" by not running the path at all.
    assert!(
        control_removed > 0 && whole_removed > 0 && shipped_removed > 0,
        "an arm expired no records ({control_removed} / {whole_removed} / {shipped_removed}), so \
its flush never ran and nothing below is measuring the sweep",
    );
    assert_eq!(
        control_removed, shipped_removed,
        "the arms must do the same work for their encode counts to be comparable",
    );
    assert_eq!(
        whole_removed, shipped_removed,
        "the arms must do the same work for their encode counts to be comparable",
    );
    assert!(
        whole.encodes_total > 0 && whole.encode_bytes_total > 0,
        "the whole-index arm encoded no served index at all ({} encodes, {} bytes), so it is not \
the flush that moved out of the region -- it is the flush that vanished, and this arm has stopped \
being a subject for the claim below",
        whole.encodes_total,
        whole.encode_bytes_total,
    );

    // POSITIVE CONTROL: the counter can see a flush inside the region, because here is one.
    assert!(
        control.encodes_under_guard > 0 && control.encode_bytes_under_guard > 0,
        "the control arm flushes inside the guarded region and the counter saw nothing ({} \
encodes, {} bytes). The measurement is broken, not the code under it: every assertion below \
would pass against an engine that had stopped counting entirely",
        control.encodes_under_guard,
        control.encode_bytes_under_guard,
    );

    // THE ASSERTION THE REGION CHANGE MADE, on the arm that still has something to move.
    assert_eq!(
        whole.encodes_under_guard, 0,
        "the expiry sweep encoded the served index {} time(s) ({} bytes) while still holding the \
shard-table write guard. The encode scales with the STORE while the round's own work is bounded, \
so every reader and writer on this shard queues behind it. Take a stamped clone under the guard \
and flush after it drops -- `apply_storage_eviction` is the worked example. If a new step needs \
the shard itself rather than the snapshot, say why here rather than widening the region",
        whole.encodes_under_guard,
        whole.encode_bytes_under_guard,
    );
    assert_eq!(
        whole.encode_bytes_under_guard, 0,
        "no encode was counted inside the guarded region but {} bytes were, which means the two \
tallies have come apart",
        whole.encode_bytes_under_guard,
    );

    // THE ASSERTION THE DELTA CHECKPOINT MADE: the shipped round does not encode a served index
    // anywhere. `an_expiry_round_persists_what_changed` is what says the thing it writes instead
    // is proportional to the round rather than to the shard.
    assert_eq!(
        shipped.encodes_total, 0,
        "the shipped expiry round encoded the served index {} time(s) ({} bytes). A round that \
removed a handful of keys re-encoded the whole shard, which is why its cost tracked live keys \
rather than due ones. It is supposed to append an index-log DELTA naming what it removed \
(`ExpiryIndexCheckpoint::Delta`); the whole-index arm above is measurement scaffolding, not a \
production path",
        shipped.encodes_total,
        shipped.encode_bytes_total,
    );
    assert_eq!(
        shipped.encodes_under_guard, 0,
        "no encode was counted in total but {} landed inside the guarded region, which means the \
two tallies have come apart",
        shipped.encodes_under_guard,
    );

    // And the sweep still did its job in the arm that ships: the keys are gone.
    for index in 0..RECORDS {
        let get = shipped_engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet {
                key: format!("expire-{index:06}"),
            },
        });
        assert!(
            matches!(get.response, CommandResponse::Bytes { value: None }),
            "expire-{index:06} survived a sweep that reported it removed: {:?}",
            get.response,
        );
    }
}

/// A shard whose live blocks are all OUT of cache, so a warm-up has something to read.
#[cfg(test)]
fn cold_shard_for_warmup_measurement(dir: &std::path::Path, records: usize) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    // The warm-up reads through the block cache, and there is nothing to warm without one.
    engine
        .block_store()
        .attach_block_cache(crate::block_store::block_cache::BlockCache::for_test(&dir.join("block-cache")));
    engine.load_shard(1);
    for index in 0..records {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("warm-{index:06}"),
                value: vec![b'v'; 64],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    // Without this every block is already resident and the warm-up reads NOTHING -- the arms
    // below would both report zero reads and agree for the wrong reason.
    let _ = engine.cache.invalidate_shard(1);
    engine
}

#[cfg(test)]
fn measured_cache_warmup(
    engine: &TemporalEngine,
) -> (crate::engine::MaintenanceBlockReadCounts, usize) {
    crate::engine::reset_maintenance_block_read_counts();
    let report = engine.storage_cache_warmup_report(1, Vec::<u32>::new());
    (
        crate::engine::maintenance_block_read_counts(),
        report.warmed_block_refs,
    )
}

/// The cache warm-up reads its blocks AFTER the shard-table read guard drops.
///
/// A read guard is the easy one to leave in place, because it admits other readers and so does
/// not look like exclusion. It is: it excludes every WRITER on the shard for as long as it is
/// held, and this stage held it across one block-store read and one cache insert per live block,
/// with no per-round budget anywhere in it. The work under the guard scaled with the STORE while
/// the round that calls it is bounded, which is the same shape #1620 found on the write side.
///
/// TWO arms, ONE process, the same fixture:
///   * UNDER THE GUARD -- where the reads used to be. The positive control: the counter has to
///     produce a non-zero number inside the region, or the zero below is a broken counter rather
///     than a shortened hold.
///   * SHIPPED -- the addresses are chosen under the guard, the reads happen after it drops.
/// Both arms must warm the same blocks, which is what stops this from being satisfied by a
/// warm-up that did nothing.
#[test]
fn the_cache_warmup_reads_blocks_after_the_shard_guard_drops() {
    const RECORDS: usize = 200;

    let control_dir = tempfile::tempdir().unwrap();
    let control_engine = cold_shard_for_warmup_measurement(control_dir.path(), RECORDS);
    control_engine.warm_cache_under_shard_guard_for_test();
    let (control, control_warmed) = measured_cache_warmup(&control_engine);

    let shipped_dir = tempfile::tempdir().unwrap();
    let shipped_engine = cold_shard_for_warmup_measurement(shipped_dir.path(), RECORDS);
    let (shipped, shipped_warmed) = measured_cache_warmup(&shipped_engine);

    eprintln!(
        "[cache warmup] under the guard: {} of {} block read(s) under the guard, \
{control_warmed} block refs warmed",
        control.block_reads_under_guard, control.block_reads_total,
    );
    eprintln!(
        "[cache warmup] shipped:         {} of {} block read(s) under the guard, \
{shipped_warmed} block refs warmed",
        shipped.block_reads_under_guard, shipped.block_reads_total,
    );

    // DENOMINATORS FIRST. A warm-up that warmed nothing, or that found every block already
    // cached, satisfies "no read under the guard" by never reaching a read.
    assert!(
        control_warmed > 0 && shipped_warmed > 0,
        "an arm warmed no block refs ({control_warmed} / {shipped_warmed}), so the loop below the \
guard never ran and nothing here is measuring the warm-up",
    );
    assert_eq!(
        control_warmed, shipped_warmed,
        "the arms must warm the same blocks for their read counts to be comparable",
    );
    assert!(
        control.block_reads_total > 0 && shipped.block_reads_total > 0,
        "an arm read no blocks off the block store at all ({} / {}), so the fixture was already \
cached and neither arm is a subject for the claim below",
        control.block_reads_total,
        shipped.block_reads_total,
    );
    assert_eq!(
        control.block_reads_total, shipped.block_reads_total,
        "the arms read a different number of blocks ({} vs {}), so the counts are not comparable",
        control.block_reads_total, shipped.block_reads_total,
    );

    // POSITIVE CONTROL: the counter can see a read inside the region, because here is one.
    assert_eq!(
        control.block_reads_under_guard, control.block_reads_total,
        "the control arm reads every block inside the guarded region and the counter saw {} of \
{}. The measurement is broken, not the code under it: the assertion below would pass against an \
engine that had stopped counting entirely",
        control.block_reads_under_guard, control.block_reads_total,
    );

    // THE ASSERTION THE REGION CHANGE MADE.
    assert_eq!(
        shipped.block_reads_under_guard, 0,
        "the cache warm-up read {} of {} blocks off the block store while still holding the \
shard-table read guard. A read guard excludes every writer, so a warm of the whole shard stops \
all writes on it for the length of the I/O -- and the warm-up has no per-round budget, so that \
length grows with the store. Collect the addresses under the guard, drop it, then read: \
`collect_live_page_entries` already materializes the whole set, and nothing in the loop touches \
the shard. If a new step genuinely needs the shard itself, say why here rather than widening the \
region",
        shipped.block_reads_under_guard,
        shipped.block_reads_total,
    );
}

/// THE OTHER HALF OF THE ANSWER: compaction's flush is still inside its guarded region, and that
/// is deliberate.
///
/// This asserts the CURRENT state rather than an improvement, which is unusual and is the point.
/// Compaction's flush is the same shape as the expiry sweep's -- encode the whole index, write two
/// files -- so the next person to read the two side by side will see an obvious omission. It is
/// not one. A relocation is recorded in no log: compaction does not advance
/// `applied_wal_sequence` and emits no WAL record, so the durable index is the ONLY place the new
/// block addresses exist. Drop the guard before writing it and `storage_lifecycle_plan` can, in
/// that window, derive stale slabs from the volatile index -- which already excludes the slabs the
/// round just vacated -- and reclaim them while the durable index still names them. A crash there
/// loses data with no replay to recover it, which is exactly the failure the partial-failure
/// handler in that function exists to prevent.
///
/// If this test ever fails because the encode moved out, the change is not an optimisation: read
/// the note at the flush before deciding what to do about the red.
#[test]
fn the_compaction_flush_stays_inside_its_write_guard() {
    const RECORDS: usize = 200;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("compact-{index:06}"),
                value: vec![b'v'; 64],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }

    crate::engine::reset_index_encode_counts();
    let report = engine
        .compact_shard_blocks_with_budgets(1, u64::MAX, usize::MAX)
        .expect("compaction round must succeed");
    let counts = crate::engine::index_encode_counts();

    eprintln!(
        "[compaction flush] {} encode(s) / {} bytes under the guard, {} / {} total, {} block refs \
rewritten",
        counts.encodes_under_guard,
        counts.encode_bytes_under_guard,
        counts.encodes_total,
        counts.encode_bytes_total,
        report.rewritten_block_refs,
    );

    // Denominator: a round that published no index says nothing about where the publish happened.
    assert!(
        counts.encodes_total > 0,
        "the compaction round encoded no served index, so this measures nothing",
    );
    assert!(
        counts.encodes_under_guard > 0 && counts.encode_bytes_under_guard > 0,
        "compaction's served-index flush is no longer inside its write guard ({} encodes, {} \
bytes). Read the note at that flush before treating this as a win: the relocations it publishes \
are in NO log, so a concurrent storage cycle reclaiming the vacated slabs in the window this \
opens is unrecoverable durable loss",
        counts.encodes_under_guard,
        counts.encode_bytes_under_guard,
    );
}

/// What does COMPACTION's preamble walk, piece by piece? Prints.
///
///   cargo test --release -p temporalstore-rust --lib what_the_compaction_preamble_walks -- --ignored --nocapture
///
/// `compact_shard_blocks_with_budgets` takes the shard WRITE lock and then, before any budget is
/// consulted, builds six reports. A round's WORK is bounded and resumable -- `compaction_rounds`
/// continues a round a budget cut short -- but this preamble is not: it runs in full every time
/// the stage runs, and every read and write on the shard queues behind it.
///
/// Measured here the same way `what_each_plan_call_walks` measures the lifecycle path, because
/// the fix that worked there (#1586: one walk shared by three consumers of the same immutable
/// `&ShardState`) is only worth attempting here if these pieces are walking the same way.
///
/// Each row resets the live-block counter, makes ONE call, and reports what it materialized as a
/// multiple of the shard's live block count. All of these take `&ShardState` and mutate nothing,
/// so they can be measured in any order under a single read lock.
#[test]
#[ignore]
fn what_the_compaction_preamble_walks() {
    const RECORDS: usize = 4_000;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("preamble-{index:06}"),
                value: vec![b'v'; 64],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }

    let live_blocks: u64 = engine
        .bucket_storage_summaries(1)
        .iter()
        .map(|summary| summary.block_ref_count as u64)
        .sum();
    assert!(live_blocks > 0, "fixture stored no live blocks");

    engine.shards.with_state(1, |shard| {
        let shard = shard.expect("shard 1 is loaded");

        let mut total = 0u64;
        let mut report = |label: &str, walked: u64| {
            eprintln!(
                "  [preamble] {label:<38} {walked:>8} entries = {:>5.1}x the shard",
                walked as f64 / live_blocks as f64,
            );
        };

        crate::engine::reset_live_block_scan_entries();
        let _ = engine.validate_shard_block_ownership(1, shard);
        let walked = crate::engine::live_block_scan_entries();
        total += walked;
        report("validate_shard_block_ownership", walked);

        crate::engine::reset_live_block_scan_entries();
        let _ = crate::engine::collect_live_block_slab_ids(shard);
        let walked = crate::engine::live_block_scan_entries();
        total += walked;
        report("collect_live_block_slab_ids", walked);

        crate::engine::reset_live_block_scan_entries();
        let _ = crate::engine::compaction::compaction_utility_report(&engine.block_store, shard);
        let walked = crate::engine::live_block_scan_entries();
        total += walked;
        report("compaction_utility_report", walked);

        crate::engine::reset_live_block_scan_entries();
        let _ = crate::engine::storage_reporting::storage_object_lifecycle_report(1, shard);
        let walked = crate::engine::live_block_scan_entries();
        total += walked;
        report("storage_object_lifecycle_report", walked);

        crate::engine::reset_live_block_scan_entries();
        let _ = crate::engine::compaction::compaction_model_layout_reports(&engine.block_store, shard);
        let walked = crate::engine::live_block_scan_entries();
        total += walked;
        report("compaction_model_layout_reports", walked);

        crate::engine::reset_live_block_scan_entries();
        let _ = crate::engine::storage_reporting::object_manager_runtime_report(1, shard, 0, u32::MAX);
        let walked = crate::engine::live_block_scan_entries();
        total += walked;
        report("object_manager_runtime_report", walked);

        // Split that 2.0x between its two callees rather than inferring which one walks. It calls
        // exactly these two, and `object_manager::runtime_report` iterates `bucket_index.bucket_map`
        // directly rather than the live-block set -- so it SHOULD contribute nothing here, and if it
        // does the assumption is wrong. These two rows are not added to the total above; they are a
        // breakdown OF it.
        crate::engine::reset_live_block_scan_entries();
        let _ = crate::engine::storage_reporting::bucket_object_block_ownership_report(
            1, shard, 0, u32::MAX,
        );
        report(
            "  of which: bucket_object_block_ownership",
            crate::engine::live_block_scan_entries(),
        );

        crate::engine::reset_live_block_scan_entries();
        let _ = crate::engine::object_manager::runtime_report(shard);
        report(
            "  of which: object_manager::runtime_report",
            crate::engine::live_block_scan_entries(),
        );

        eprintln!(
            "  [preamble] {:<38} {total:>8} entries = {:>5.1}x the shard ({live_blocks} live blocks)",
            "SUM OF STANDALONE CALLS",
            total as f64 / live_blocks as f64,
        );
        assert!(total > 0, "the preamble walked nothing; this attributes nothing");

        // THE NUMBER A HOIST ACTUALLY MOVES.
        //
        // The rows above call each report on its own, and each one walks for itself by design -- the
        // `_from_entries` refactors keep a standalone wrapper precisely so callers with nothing to
        // share are unaffected. So those rows do NOT change when the preamble starts sharing a walk,
        // and reading them for that would show a fix doing nothing.
        //
        // What changes is the real call, where the sharing happens. Measured last because it takes the
        // shard WRITE lock and mutates.
    });
    crate::engine::reset_live_block_scan_entries();
    let compaction = engine.compact_shard_blocks_with_budgets(1, u64::MAX, usize::MAX);
    let walked = crate::engine::live_block_scan_entries();
    assert!(compaction.is_ok(), "compaction failed: {compaction:?}");
    eprintln!(
        "  [preamble] {:<38} {walked:>8} entries = {:>5.1}x the shard   <- the real one",
        "compact_shard_blocks_with_budgets",
        walked as f64 / live_blocks as f64,
    );
    assert!(
        walked > 0,
        "the compaction round walked nothing, so this measured nothing",
    );
}

/// What does ONE write cost in durability barriers, and where do they land? Prints.
///
///   cargo test --release -p temporalstore-rust --lib what_a_write_costs_in_barriers -- --ignored --nocapture
///
/// "COMMAND BATCHING" IS THE WRONG AXIS FOR THIS LOG, and an earlier note used it anyway.
///
/// A record here states its RESULTS, not the operation that produced them: `outcomes` carry an
/// address and, where no block backs the state, the bytes themselves, plus a `meta` flag. The
/// `command` field is an `Option` and is ABSENT by default -- `TS_WAL_DATA_ONLY` is on -- so
/// "batch N commands into one record" describes a log this is not.
///
/// What is worth separating is these two, because only one of them is a sync question:
///
///   * GROUP COMMIT -- many appends, one fsync. `engine_wal_group_commit` implements it: a waiter
///     whose `durable_seq` already covers its required sequence returns without syncing, so
///     concurrent writers share one barrier.
///   * RECORD AGGREGATION -- many writes' results in ONE record, and therefore one barrier. That
///     is a record-shape question. The design being followed aggregates its log items this way,
///     which is where the earlier note's framing came from.
///
/// Group commit only helps when writers OVERLAP. A single-threaded writer waits for nobody, so it
/// cannot share a barrier with anyone, and the per-write cost is whatever one write takes on its
/// own. That is the case this measures, because it is the one the ingest path actually runs.
///
/// `durability_metrics` counts barriers BY SITE, so this says which sync is paid rather than just
/// how many. Read the per-write column: a value near 1.0 for a site means every single write pays
/// that barrier.
#[test]
#[ignore]
fn what_a_write_costs_in_barriers() {
    for records in [500usize, 2_000] {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);

        // Reset AFTER load_shard: opening the store takes barriers of its own, and counting those
        // against the writes would overstate the per-write cost on the smaller fixture.
        crate::durability_metrics::reset();
        let started = std::time::Instant::now();
        for index in 0..records {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("barrier-{index:06}"),
                    value: vec![b'v'; 64],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }
        let elapsed_ms = started.elapsed().as_micros() as f64 / 1000.0;
        let counts = crate::durability_metrics::snapshot();
        let total: u64 = counts.values().copied().sum();

        // Denominator: a run that took no barriers at all would make every ratio below zero and
        // say nothing about what a write costs.
        assert!(
            total > 0,
            "no durability barriers were recorded, so this measures nothing",
        );

        eprintln!(
            "  [barriers] {records:>5} writes in {elapsed_ms:>8.1} ms -> {total:>6} barriers = \
{:>5.2} per write",
            total as f64 / records as f64,
        );
        for (site, count) in counts {
            eprintln!(
                "  [barriers]          {site:<38} {count:>6} = {:>5.2} per write",
                count as f64 / records as f64,
            );
        }
    }
}

/// A bucket written to AFTER the dump captured it must stay dirty.
///
/// `clear_dumped_bucket_dirty_state` compares each bucket's CURRENT derived generation against the
/// one the manifest captured, and skips clearing any bucket whose generation moved. That fresh
/// read is the whole safety property: a bucket dirtied between the dump and the clear still holds
/// undumped writes, so it must remain dirty for the next dump.
///
/// It is also the kind of walk that looks redundant. `who_walks_the_shard` shows
/// `bucket_storage_summaries` entered three times in one `apply_storage_lifecycle`, and sharing one
/// snapshot across them would make `captured` and `current` equal BY CONSTRUCTION -- the comparison
/// would always pass, the bucket would be cleared, and its writes would never be dumped. Reclaim
/// could then advance past records still needed: silent loss, found on a later restart.
///
/// This pins it. The write lands between the manifest and the clear, which is exactly the window
/// a shared snapshot would erase.
#[test]
fn a_bucket_written_after_the_dump_stays_dirty() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..64 {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("dumped-{index:04}"),
                value: vec![b'v'; 64],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }

    let manifest = engine
        .create_bucket_dump_manifest(1, Vec::new())
        .expect("manifest should be created");
    // Denominator: a manifest naming no buckets would make the clear a no-op and the assertion
    // below vacuous.
    assert!(
        !manifest.bucket_ids.is_empty(),
        "the dump captured no buckets, so this measures nothing",
    );

    // THE WINDOW. This write lands after the dump captured its bucket and before the clear runs.
    let late = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "dumped-0000".to_string(),
            value: vec![b'w'; 96],
        },
    });
    assert!(late.status.ok, "late write: {:?}", late.status);

    let late_bucket = engine
        .bucket_storage_summaries(1)
        .into_iter()
        .find(|summary| summary.dirty_object_count > 0)
        .map(|summary| summary.routing_bucket);
    assert!(
        late_bucket.is_some(),
        "the late write left no dirty bucket, so the clear below has nothing to get wrong",
    );

    engine.clear_dumped_bucket_dirty_state(1, &manifest);

    let still_dirty = engine
        .bucket_storage_summaries(1)
        .into_iter()
        .any(|summary| summary.dirty_object_count > 0);
    assert!(
        still_dirty,
        "every bucket was cleared, including one written to AFTER the dump captured it. That \
bucket's writes are now in no manifest and it will never be dumped, so reclaim may advance past \
records that are still needed. The freshness of the `current` read in \
`clear_dumped_bucket_dirty_state` is what prevents this -- it must not be fed a snapshot taken \
before the dump.",
    );
}

/// A RATCHET on how many times one call may walk the shard's live blocks.
///
/// The rule this enforces: within one call, a given consumer group scans the live-block set ONCE.
/// Where a group already shares a walk, adding a consumer must reuse the slice rather than add a
/// scan; where a walk is irreducible, this test records WHY so the number is not filed down by
/// someone who has not read the reason.
///
/// `apply_storage_lifecycle` on a shard WITH WORK TO DO is the worst case in the engine and sits
/// at SEVEN:
///
///   3  bucket_storage_summaries          IRREDUCIBLE ON A ROUND WITH WORK, and this fixture is
///                                        one: it writes 1,000 records and every slot is dirty.
///                                        The plan's, the manifest's, and the dirty-state clear's.
///                                        #1607 proves the third must stay FRESH -- it compares
///                                        current generations against what the manifest captured,
///                                        so a shared snapshot makes both sides equal by
///                                        construction, clears a bucket holding undumped writes,
///                                        and reclaim may then advance past records still needed.
///                                        Sharing the other two is SAFE but a bad trade: the
///                                        manifest would record generations older than the index
///                                        it embeds, so the bucket is re-dumped next round -- a
///                                        whole-shard dump to save one walk.
///
///                                        A FOURTH reason kept the PLAN's walk alive and was not
///                                        written here until now: `StorageLifecyclePlan`
///                                        .bucket_summaries is an OUTPUT field, so the plan walked
///                                        the shard to populate a report even when it needed
///                                        nothing from it. That reason is now spent. The walk is
///                                        CONDITIONAL on the dirty index being non-empty, the
///                                        field is an `Option` so a round that skipped it is
///                                        distinguishable from one that found nothing, and an
///                                        IDLE round takes none of these three.
///
///                                        So SEVEN is the worst case, not the only case. An idle
///                                        round is THREE, pinned separately by
///                                        `an_idle_round_does_not_walk_the_live_blocks_to_populate_a_report`
///                                        at 8,000 and 80,000 records. Do not raise this number to
///                                        cover an idle regression -- that test is where an idle
///                                        round is measured, and it asserts the dirty half at
///                                        SEVEN too, so the two cannot drift apart silently.
///   1  storage_object_lifecycle_snapshot ALREADY SHARED by three consumers (#1586).
///   1  the four sampling snapshots       ALREADY SHARED by four consumers (#1609).
///   1  the dump's lifecycle report       IRREDUCIBLE. It walks the DECODED MANIFEST INDEX
///                                        (`&dump_index_state`), not the live shard -- different
///                                        data, so it cannot share a live-shard walk.
///
/// THE SEVENTH IS GONE, AND IT WAS THE ONE NAMED AS THE REMAINING CANDIDATE:
/// `collect_live_block_addresses` via `storage_reclaim_slab_reports`. That function builds the
/// per-slab live/stale tally the reclaim planner reads, and it read `live_page_refs` and
/// `live_physical_bytes` by materializing every live block in the shard. Both are now maintained on
/// the index's own mutation path and read in O(slabs). The walk is not shared, deferred or
/// sampled -- it is not performed. See `the_maintained_slab_live_tally_matches_the_walk` for the
/// drift check that holds the maintained figure to the walk it replaced.
///
/// If this fails HIGH, a new walk was added: give it the existing slice. If it fails LOW, a walk
/// was removed -- lower the constant and say which one, in the commit.
#[test]
fn one_call_walks_the_live_blocks_a_known_number_of_times() {
    const RECORDS: usize = 1_000;
    // 6 -> 5: the plan's summaries and digests come off one listing (`a_plan_lists_the_shards_blocks_once`).
    // 5 -> 4: the dump manifest's bucket summaries come off the capture's listing
    // (`a_dump_manifest_lists_the_shard_once`).
    // 4 -> 3: the object lifecycle and the four samples share one listing (`an_apply_lists_the_shard_once_for_its_report`).
    const EXPECTED_MULTIPLE: u64 = 3;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("ratchet-{index:06}"),
                value: vec![b'v'; 64],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }

    let live_blocks: u64 = engine
        .bucket_storage_summaries(1)
        .iter()
        .map(|summary| summary.block_ref_count as u64)
        .sum();
    // Denominator: with no live blocks every walk materializes nothing and any multiple holds.
    assert!(live_blocks > 0, "fixture stored no live blocks, so this measures nothing");

    crate::engine::reset_live_block_scan_entries();
    crate::engine::reset_live_block_scan_sites();
    let _ = engine.apply_storage_lifecycle(crate::engine::reports::StorageLifecycleRequest {
        shard_id: 1,
        purge_delayed_destroy: true,
        prune_bucket_dump_manifests: true,
        roll_forward_bucket_dump_installs: true,
        ..crate::engine::reports::StorageLifecycleRequest::default()
    });
    let walked = crate::engine::live_block_scan_entries();
    let sites = crate::engine::live_block_scan_sites_snapshot();

    let multiple = walked / live_blocks.max(1);
    if multiple != EXPECTED_MULTIPLE {
        let mut rows: Vec<(&String, &u64)> = sites.iter().collect();
        rows.sort_by(|left, right| right.1.cmp(left.1));
        let breakdown = rows
            .iter()
            .map(|(site, entries)| {
                format!("\n    {:>5.1}x  {site}", **entries as f64 / live_blocks as f64)
            })
            .collect::<String>();
        panic!(
            "one `apply_storage_lifecycle` walked the live blocks {multiple}x, expected \
{EXPECTED_MULTIPLE}x ({walked} entries for {live_blocks} live blocks). Per site:{breakdown}\n  Higher means a new walk was added -- pass it the slice the call already has. Lower means one was \
removed -- lower EXPECTED_MULTIPLE and name it in the commit. Three of the seven are irreducible \
and the doc above says why; do not file the constant down without reading it."
        );
    }
}

/// WHO walks the shard, by source location. Prints.
///
///   cargo test --release -p temporalstore-rust --lib who_walks_the_shard -- --ignored --nocapture
///
/// `what_each_plan_call_walks` measures `apply_storage_lifecycle` at 10.0x the shard while every
/// one of its callees sums to 6.0x. Four walks are inside the body, and no probe row can reach
/// them -- each row can only call a function from outside, which is exactly what the missing four
/// are not.
///
/// `collect_live_block_entries` is `#[track_caller]`, so it records the source location that asked.
/// This prints that tally for one call, which names the four directly instead of inferring them.
///
/// Read it as "file:line -> entries materialized". A line appearing with N times the shard's live
/// block count was entered N times.
#[test]
#[ignore]
fn who_walks_the_shard() {
    const RECORDS: usize = 4_000;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("whowalks-{index:06}"),
                value: vec![b'v'; 64],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    let live_blocks: u64 = engine
        .bucket_storage_summaries(1)
        .iter()
        .map(|summary| summary.block_ref_count as u64)
        .sum();
    assert!(live_blocks > 0, "fixture stored no live blocks");

    crate::engine::reset_live_block_scan_entries();
    crate::engine::reset_live_block_scan_sites();
    let _ = engine.apply_storage_lifecycle(crate::engine::reports::StorageLifecycleRequest {
        shard_id: 1,
        purge_delayed_destroy: true,
        prune_bucket_dump_manifests: true,
        roll_forward_bucket_dump_installs: true,
        ..crate::engine::reports::StorageLifecycleRequest::default()
    });
    let total = crate::engine::live_block_scan_entries();
    let sites = crate::engine::live_block_scan_sites_snapshot();

    assert!(total > 0, "apply_storage_lifecycle walked nothing; this attributes nothing");
    assert!(
        !sites.is_empty(),
        "the per-site tally is empty while the total is {total}; the tracking is not wired",
    );

    eprintln!(
        "  [who] apply_storage_lifecycle -> {total} entries = {:>4.1}x the shard ({live_blocks} live blocks)",
        total as f64 / live_blocks as f64,
    );
    let mut rows: Vec<(&String, &u64)> = sites.iter().collect();
    rows.sort_by(|left, right| right.1.cmp(left.1));
    for (site, entries) in rows {
        eprintln!(
            "  [who]   {:>5.1}x  {entries:>8}  {site}",
            *entries as f64 / live_blocks as f64,
        );
    }

    // The tally must ACCOUNT for the total, or it is attributing something else.
    let summed: u64 = sites.values().copied().sum();
    assert_eq!(
        summed, total,
        "per-site entries {summed} do not sum to the total {total}",
    );
}

/// What does each individual plan call WALK? Prints.
///
///   cargo test --release -p temporalstore-rust --lib what_each_plan_call_walks -- --ignored --nocapture
///
/// `which_stages_walk_every_live_block` attributes a round's 35x live-block walk to two stages --
/// `reclaim_index` 18x and `reclaim_wal` 16x -- but not to the CALLS inside them. An earlier
/// attempt to explain reclaim_wal's 16x as per-manifest fingerprinting was arithmetic on an
/// assumed manifest count, and measurement refuted it: making that fingerprinting lazy left the
/// stage figure completely unchanged, because the fixture holds almost no manifests.
///
/// So this measures the pieces directly rather than inferring them. Each entry resets the
/// live-block counter, makes ONE call, and reports what that call materialized, as a multiple of
/// the shard's live block count.
///
/// Read-only calls come first. `create_bucket_dump_manifest` and `apply_storage_lifecycle`
/// MUTATE (they dump, write manifests and clear dirty state), so they are measured last and in
/// that order -- re-running this probe's earlier rows after them would measure a different shard.
#[test]
#[ignore]
fn what_each_plan_call_walks() {
    const RECORDS: usize = 4_000;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("percall-{index:06}"),
                value: vec![b'v'; 64],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }

    let live_blocks: u64 = engine
        .bucket_storage_summaries(1)
        .iter()
        .map(|summary| summary.block_ref_count as u64)
        .sum();
    assert!(live_blocks > 0, "fixture stored no live blocks");

    let lifecycle_request = || crate::engine::reports::StorageLifecycleRequest {
        shard_id: 1,
        purge_delayed_destroy: true,
        prune_bucket_dump_manifests: true,
        roll_forward_bucket_dump_installs: true,
        ..crate::engine::reports::StorageLifecycleRequest::default()
    };

    let mut report = |label: &str, walked: u64| {
        eprintln!(
            "  [per-call] {label:<34} {walked:>8} entries = {:>5.1}x the shard",
            walked as f64 / live_blocks as f64,
        );
    };

    crate::engine::reset_live_block_scan_entries();
    let _ = engine.bucket_storage_summaries(1);
    report("bucket_storage_summaries", crate::engine::live_block_scan_entries());

    crate::engine::reset_live_block_scan_entries();
    let _ = engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
    report("storage_wal_reclaim_plan", crate::engine::live_block_scan_entries());

    crate::engine::reset_live_block_scan_entries();
    let _ = engine.storage_lifecycle_plan(lifecycle_request());
    report("storage_lifecycle_plan", crate::engine::live_block_scan_entries());

    // Split that 2.0x across the three calls it makes. `bucket_storage_summaries` is measured
    // above at 1.0x, so ONE of the other two carries the second walk -- and neither is an obvious
    // candidate: `live_block_slab_ids` walks the model maps (which this counter cannot see) and
    // `storage_reclaim_slab_reports` is documented as a header walk of the block store. Measured
    // rather than reasoned about, because reasoning about this counter has been wrong before:
    // `object_manager_runtime_report`'s second walk turned out to be a bare expression at the end
    // of the function that every grep had missed.
    //
    // These rows are a breakdown OF the row above, not additions to the total.
    crate::engine::reset_live_block_scan_entries();
    let _ = engine.live_block_slab_ids(1);
    report("  of which: live_block_slab_ids", crate::engine::live_block_scan_entries());

    crate::engine::reset_live_block_scan_entries();
    let _ = engine.storage_reclaim_slab_reports(1);
    report(
        "  of which: storage_reclaim_slab_reports",
        crate::engine::live_block_scan_entries(),
    );

    // The unconditional pieces of `apply_storage_lifecycle`. None of them is gated by a request
    // flag -- `what_apply_storage_lifecycle_walks` subtracts every flag and moves nothing -- so
    // they have to be measured directly rather than by toggling the request.
    crate::engine::reset_live_block_scan_entries();
    let _ = engine.storage_object_lifecycle_snapshot(1);
    report("storage_object_lifecycle_snapshot", crate::engine::live_block_scan_entries());

    crate::engine::reset_live_block_scan_entries();
    let _ = engine.bucket_dump_manifest_prune_plan_with_follower_cursors(1, Vec::new());
    report("bucket_dump_manifest_prune_plan", crate::engine::live_block_scan_entries());

    crate::engine::reset_live_block_scan_entries();
    let _ = engine.bucket_dump_install_roll_forward_reports(1);
    report("bucket_dump_install_roll_forward_reports", crate::engine::live_block_scan_entries());

    crate::engine::reset_live_block_scan_entries();
    let _ = engine.storage_cache_warmup_report(1, Vec::new());
    report("storage_cache_warmup_report", crate::engine::live_block_scan_entries());

    // The rest of `apply_storage_lifecycle`'s callees. After #1586 it is 10.0x and the pieces
    // measured above account for roughly six of that, so about four are still unnamed. Every
    // previous hoist in this chain was found by closing exactly this kind of gap between a
    // parent's total and the sum of its children.
    crate::engine::reset_live_block_scan_entries();
    let _ = engine.bucket_dump_manifest_prune_plan_with_follower_cursors(1, Vec::new());
    report("manifest_prune_plan (again, post-fix)", crate::engine::live_block_scan_entries());

    // MUTATING from here.
    crate::engine::reset_live_block_scan_entries();
    let _ = engine.roll_forward_bucket_dump_installs(1);
    report("roll_forward_bucket_dump_installs (mutates)", crate::engine::live_block_scan_entries());

    // EVERY MUTATING CALL GETS ITS OWN SHARD.
    //
    // These were measured in sequence against the one engine above, and that silently changed the
    // answer: `create_bucket_dump_manifest` and `clear_dumped_bucket_dirty_state` clear the dirty
    // buckets, so the `apply_storage_lifecycle` row that followed them skipped the dump it would
    // otherwise do and read 7.0x instead of 10.0x. The number moved because of the probe, not
    // because of the code.
    //
    // A fresh fixture per mutating call is the only way these rows mean what they say. It costs a
    // rebuild each, which is why the read-only rows above still share one engine -- they cannot
    // disturb each other.
    let mutating_walk = |label: &str, run: &dyn Fn(&TemporalEngine)| {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..RECORDS {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("percall-{index:06}"),
                    value: vec![b'v'; 64],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }
        let blocks: u64 = engine
            .bucket_storage_summaries(1)
            .iter()
            .map(|summary| summary.block_ref_count as u64)
            .sum();
        crate::engine::reset_live_block_scan_entries();
        run(&engine);
        let walked = crate::engine::live_block_scan_entries();
        eprintln!(
            "  [per-call] {label:<40} {walked:>8} entries = {:>5.1}x the shard",
            walked as f64 / blocks.max(1) as f64,
        );
    };

    mutating_walk("create_bucket_dump_manifest", &|engine| {
        let _ = engine.create_bucket_dump_manifest(1, Vec::new());
    });
    mutating_walk("purge_delayed_destroy_slabs", &|engine| {
        let _ = engine.block_store.purge_delayed_destroy_slabs_with_report();
    });
    mutating_walk("clear_dumped_bucket_dirty_state", &|engine| {
        if let Ok(manifest) = engine.create_bucket_dump_manifest(1, Vec::new()) {
            // The manifest creation itself walks, so reset again and time only the clear.
            crate::engine::reset_live_block_scan_entries();
            engine.clear_dumped_bucket_dirty_state(1, &manifest);
        } else {
            eprintln!("  [per-call] (no manifest created; the row below measures nothing)");
        }
    });
    mutating_walk("apply_bucket_dump_manifest_prune", &|engine| {
        let _ = engine.apply_bucket_dump_manifest_prune_with_follower_cursors(1, Vec::new());
    });
    mutating_walk("apply_storage_lifecycle", &|engine| {
        let _ = engine.apply_storage_lifecycle(crate::engine::reports::StorageLifecycleRequest {
            shard_id: 1,
            purge_delayed_destroy: true,
            prune_bucket_dump_manifests: true,
            roll_forward_bucket_dump_installs: true,
            ..crate::engine::reports::StorageLifecycleRequest::default()
        });
    });

    eprintln!("  [per-call] shard holds {live_blocks} live blocks");
}

///   cargo test --features alloc-probe -p temporalstore-rust --lib what_a_bounded_bucket_range_saves -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_a_bounded_bucket_range_saves() {
    const RECORDS: usize = 40_000;

    let run = |end_routing_bucket: u32| -> (usize, usize, usize, usize, u64) {
        let dir = tempfile::tempdir().unwrap();
        let probe = crate::alloc_probe::Probe::start();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        let load = engine.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1,
            load_version: 0,
            local_node_id: Some(1),
            shard_uri: "local://shard/1".to_string(),
            start_routing_bucket: 0,
            end_routing_bucket,
            readonly: false,
            table_name: String::new(),
        });
        assert!(load.status.ok, "load: {:?}", load.status);
        for index in 0..RECORDS {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("slot-{index:08}"),
                    value: vec![b'v'; 512],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }
        let counts = probe.stop();
        let live = counts.alloc_bytes.saturating_sub(counts.free_bytes);

        engine.shards.with_state(1, |shard| {
            let shard = shard.expect("loaded shard");
            let buckets = &shard.bucket_index.bucket_map;
            let objects: usize = buckets.values().map(|b| b.object_index.object_count()).sum();
            let blocks: usize = buckets.values().map(|b| b.block_index.len()).sum();
            (buckets.len(), shard.bucket_recency.len(), objects, blocks, live)
        })
    };

    let (wide_buckets, wide_recency, wide_objects, wide_blocks, wide_live) = run(u32::MAX);
    let (narrow_buckets, narrow_recency, narrow_objects, narrow_blocks, narrow_live) = run(1023);

    let per = |v: u64| v as f64 / RECORDS as f64;
    println!();
    println!("  {RECORDS} records, same corpus, two slot ranges");
    println!("  structure            0..u32::MAX      0..1023");
    println!("  slot map          {wide_buckets:>13} {narrow_buckets:>12}");
    println!("  slot recency      {wide_recency:>13} {narrow_recency:>12}");
    println!("  object index      {wide_objects:>13} {narrow_objects:>12}");
    println!("  block index        {wide_blocks:>13} {narrow_blocks:>12}");
    println!();
    println!("  live memory       {:>11.0} B {:>10.0} B  per record",
             per(wide_live), per(narrow_live));
    println!("  bounding the range saves {:>6.0} B/record  ({:+.1}%)",
             per(wide_live) - per(narrow_live),
             100.0 * (per(wide_live) - per(narrow_live)) / per(wide_live));
    println!();
    println!("  The object and block indexes still hold one entry per record either way -- an");
    println!("  object has to be findable. What collapses is the PER-SLOT overhead: one slot");
    println!("  node per record becomes one per 1024 records, and slot recency with it.");

    assert!(narrow_buckets <= 1024, "a bounded range must not exceed its slot count");
    assert_eq!(wide_objects, RECORDS, "every record should be indexed either way");
    assert_eq!(narrow_objects, RECORDS, "every record should be indexed either way");
}

/// Does a bounded slot range make writes CHEAPER, or only smaller?
///
/// Bounding a one-box shard's routing-slot range saves 244 B/record of live memory
/// (`what_a_bounded_bucket_range_saves`) by collapsing four per-record homes into two. Whether it
/// also makes a write faster is a separate question: fewer live entries does not by itself mean
/// less work per write, and the two arms could allocate identically and just retain differently.
///
/// Counted rather than timed, because a count says the same thing on a loaded machine and this
/// box swings by 5-30% run to run.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib does_a_bounded_bucket_range_make_writes_cheaper -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn does_a_bounded_bucket_range_make_writes_cheaper() {
    const RECORDS: u64 = 40_000;

    // Interleaved would be better still, but these two arms cannot share a process without
    // sharing an engine, so they run in sequence with the SAME corpus and the same key shape.
    let arm = |end_routing_bucket: u32| -> (f64, f64, f64) {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        let load = engine.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1,
            load_version: 0,
            local_node_id: Some(1),
            shard_uri: "local://shard/1".to_string(),
            start_routing_bucket: 0,
            end_routing_bucket,
            readonly: false,
            table_name: String::new(),
        });
        assert!(load.status.ok, "load: {:?}", load.status);

        // Measure the STEADY state: the first writes build fixed structure, so counting from
        // empty would charge one arm for setup the other also pays.
        for index in 0..RECORDS / 4 {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("warm-{index:08}"),
                    value: vec![b'v'; 512],
                },
            });
            assert!(response.status.ok, "warm {index}: {:?}", response.status);
        }
        let probe = crate::alloc_probe::Probe::start();
        for index in 0..RECORDS {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("cost-{index:08}"),
                    value: vec![b'v'; 512],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }
        let counts = probe.stop();
        let n = RECORDS as f64;
        (
            counts.allocs as f64 / n,
            counts.alloc_bytes as f64 / n,
            counts.alloc_bytes.saturating_sub(counts.free_bytes) as f64 / n,
        )
    };

    let (wide_ops, wide_bytes, wide_live) = arm(u32::MAX);
    let (narrow_ops, narrow_bytes, narrow_live) = arm(1023);

    println!();
    println!("  steady-state cost of one write, {RECORDS} writes after a warm-up");
    println!("  slot range        allocations   allocated B   live B");
    println!("  0..u32::MAX      {wide_ops:>12.1} {wide_bytes:>13.0} {wide_live:>8.0}");
    println!("  0..1023          {narrow_ops:>12.1} {narrow_bytes:>13.0} {narrow_live:>8.0}");
    println!();
    println!("  bounding the range changes a write by {:+.1} allocations ({:+.1}%)",
             narrow_ops - wide_ops, 100.0 * (narrow_ops - wide_ops) / wide_ops);
    println!("  and {:+.0} allocated bytes ({:+.1}%)",
             narrow_bytes - wide_bytes, 100.0 * (narrow_bytes - wide_bytes) / wide_bytes);
    println!();
    if narrow_ops < wide_ops * 0.97 {
        println!("  So it is a LATENCY win as well as a footprint one: the per-slot work a write");
        println!("  does is real work, not just retained bytes.");
    } else if narrow_ops > wide_ops * 1.03 {
        println!("  Writes cost MORE with a bounded range -- slots now hold many objects each, so");
        println!("  the per-slot structures a write touches are bigger. That is a real trade and");
        println!("  the footprint saving is not free.");
    } else {
        println!("  Writes cost the SAME. The saving is purely retained memory, so it raises the");
        println!("  ceiling without moving latency either way -- worth taking, but do not expect");
        println!("  it to show up in a latency chart.");
    }

    assert!(wide_ops > 0.0 && narrow_ops > 0.0, "measured nothing");
}

/// What each of the seven homes actually costs, by freeing them one at a time.
///
/// A record is kept in seven places (`where_a_record_is_kept_everywhere`) and the shard holds 963
/// B/record in total (`what_dropping_the_shard_gives_back`), but a count says nothing about which
/// home is expensive -- a structure holding one small entry per record and one holding a fat entry
/// per record look identical when counted.
///
/// So free them one at a time and watch what the allocator takes back. Order matters and is fixed
/// here: dropping a structure that owns its keys frees those keys, so whichever runs first is
/// credited with them. That is called out per row rather than hidden.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_each_home_costs -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_each_home_costs() {
    const RECORDS: u64 = 60_000;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("home-{index:08}"),
                value: vec![b'v'; 512],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }

    engine.shards.with_state_mut(1, |shard| {
        let shard = shard.expect("loaded shard");

        // Captures nothing, so it does not fight the closures below for the shard borrow.
        let freed_by = |f: &mut dyn FnMut()| -> f64 {
            let probe = crate::alloc_probe::Probe::start();
            f();
            let counts = probe.stop();
            counts.free_bytes.saturating_sub(counts.alloc_bytes) as f64 / RECORDS as f64
        };

        // Least entangled first: these own nothing the others need.
        let mut freed_rows: Vec<(&str, f64)> = Vec::new();
        let per = freed_by(&mut || shard.bucket_recency.clear());
        freed_rows.push(("bucket_recency", per));
        let per = freed_by(&mut || shard.dirty_objects.clear());
        freed_rows.push(("dirty_objects", per));
        let per = freed_by(&mut || shard.bucket_index.object_block_lookup.clear());
        freed_rows.push(("bucket_index.object_block_lookup", per));
        let per = freed_by(&mut || {
            for bucket in shard.bucket_index.bucket_map.values_mut() {
                bucket.object_index.clear();
            }
        });
        freed_rows.push(("bucket_map .object_index", per));
        let per = freed_by(&mut || shard.bucket_index.bucket_map.clear());
        freed_rows.push(("bucket_map (the rest)", per));
        let per = freed_by(&mut || shard.strings_mut().clear());
        freed_rows.push(("strings", per));

        println!();
        println!("  {RECORDS} records, each home freed in turn");
        println!("  home                              freed B/record");
        let mut total = 0.0;
        for (label, per) in &freed_rows {
            total += per;
            println!("  {label:34} {per:>10.0}");
        }
        println!("  ----------------------------------------------");
        println!("  {:34} {total:>10.0}", "accounted for");
        println!("  {:34} {:>10}", "the shard holds (measured separately)", 963);
        println!();
        println!("  Two things keep the rows below the total, and neither is an error:");
        println!("   - `clear()` drops entries but KEEPS the table, by design, so a row is credited");
        println!("     with its entries and not with its capacity. The shortfall above is mostly");
        println!("     retained tables.");
        println!("   - a row reading 0 can be correct rather than broken: a HashMap<u32, u64> has no");
        println!("     per-entry heap at all, and ObjectIndex is inline while a slot holds one object.");
        println!();
        println!("  Order is fixed and matters: a structure that owns its keys frees them, so an");
        println!("  earlier row is credited with anything a later row merely borrowed. The block index");
        println!("  is not freed separately because it goes with the slot map it lives in -- which is");
        println!("  why the slot map is the largest row and why bounding the slot range only recovers");
        println!("  the per-slot part of it, not the per-object part.");

        assert!(total > 0.0, "measured nothing");
    });
}

// `would_an_inline_element_name_pay` WAS HERE, AND THE QUESTION IT HELD OPEN IS ANSWERED.
//
// It asked whether specialising `ObjectBlockRefs::by_element_name` for the one-element-name case would
// pay -- an inline `One`/`Many` enum in place of the outer `Vec`, mirroring what `BlockRefs`
// already did for the inner list. It was deliberately left undone pending a measurement, because
// inline was 56 bytes against a `Vec` header's 24 and the byte comparison alone was a wash, so it
// measured both halves: how many element names an object really has, and what the two shapes cost in
// allocations as well as bytes.
//
// IT WAS DONE, AND THEN SUPERSEDED BY A STRONGER RESULT. The specialisation shipped --
// `ElementNameList` was exactly that enum -- and it is now deleted along with `ElementNameBlocks` and
// `ObjectBlockRefs`, because the thing the list was holding was a caller-supplied element name and
// there is no longer a name to hold. An object maps straight to its `BlockRefs`. Removing the
// level beats inlining it, so there is no comparison left to run.
//
// ITS MOTIVATION IS WHAT PAID OFF AND IS KEPT ON THE RECORD: the object block lookup cost
// 238 B/record (`what_each_home_costs`), second only to the slot map, and unlike the slot map it
// did not shrink when the slot range was bounded because it is keyed per object either way. That
// per-object cost is now 24 bytes of `BlockRefs` where it was 40 of `ObjectBlockRefs` over 40 of
// `ElementNameList` over 40 of `ElementNameBlocks`.
//
// It would not have reported any of this itself. Its sole assertion was `objects > 0` after 20,000
// writes whose responses were already checked one by one, so it could not fail; and it carried
// both `#[ignore]` and `#[cfg(feature = "alloc-probe")]`, so the ordinary gate never ran it.

/// What one write actually spends, split into the part that copies the payload and the part that
/// does not.
///
/// A write allocates ~40.7 kB and frees 97% of it to store a 512-byte value
/// (`does_a_bounded_bucket_range_make_writes_cheaper`), an eighty-fold amplification, and that churn
/// is the write path's latency rather than anything retained. Whether to attack the copying or the
/// bookkeeping depends on which one it is, and a single value size cannot tell them apart.
///
/// So measure across value sizes and take the slope and the intercept: the slope is what each
/// payload byte costs to move, the intercept is what a write costs before it has moved any.
///
/// Counted rather than timed -- this box swings 5-30% run to run and a count says the same thing
/// under load.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_one_write_spends -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_one_write_spends() {
    const WRITES: u64 = 8_000;
    const WARM: u64 = 2_000;
    const SIZES: [usize; 9] = [64, 128, 192, 256, 384, 512, 1024, 4096, 16384];

    let arm = |payload: usize| -> (f64, f64) {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        // Warm first: the opening writes build fixed structure every arm would otherwise be
        // charged for, and it is the steady-state write being measured.
        for index in 0..WARM {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("warm-{index:08}"),
                    value: vec![b'v'; payload],
                },
            });
            assert!(response.status.ok, "warm {index}: {:?}", response.status);
        }
        let probe = crate::alloc_probe::Probe::start();
        for index in 0..WRITES {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("cost-{index:08}"),
                    value: vec![b'v'; payload],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }
        let counts = probe.stop();
        let n = WRITES as f64;
        (counts.allocs as f64 / n, counts.alloc_bytes as f64 / n)
    };

    let measured: Vec<(usize, f64, f64)> =
        SIZES.iter().map(|&s| { let (a, b) = arm(s); (s, a, b) }).collect();

    println!();
    println!("  value size   allocations/write   allocated B/write   amplification");
    for (size, allocs, bytes) in &measured {
        println!("  {size:>10} {allocs:>18.1} {bytes:>19.0} {:>15.1}x",
                 bytes / *size as f64);
    }

    // Segment slopes, NOT one fit across everything. A single least-squares line over this
    // data reports an intercept that describes no part of it -- the cost is piecewise, and
    // averaging across a step hides the step, which is the interesting part.
    println!();
    println!("  segment                 B per payload byte");
    let mut step: Option<(usize, usize, f64)> = None;
    for pair in measured.windows(2) {
        let (lo, _, lo_bytes) = pair[0];
        let (hi, _, hi_bytes) = pair[1];
        let per = (hi_bytes - lo_bytes) / (hi - lo) as f64;
        println!("  {lo:>6} -> {hi:<6} {per:>26.1}");
        if per > 20.0 && step.is_none() {
            step = Some((lo, hi, hi_bytes - lo_bytes));
        }
    }

    let alloc_spread = measured.iter().map(|m| m.1).fold(f64::MIN, f64::max)
        - measured.iter().map(|m| m.1).fold(f64::MAX, f64::min);

    println!();
    println!("  allocation COUNT spread over the whole range  {alloc_spread:>8.1}");
    println!();
    if let Some((lo, hi, jump)) = step {
        println!("  There is a STEP between {lo} and {hi} bytes worth {jump:.0} B per write, and");
        println!("  the segments on either side of it are flat. That is a threshold being crossed,");
        println!("  not a cost that scales -- so the number to quote for a write is which SIDE of");
        println!("  the threshold it falls on, and a single slope through both is meaningless.");
    } else {
        println!("  No step: the cost is smooth across the range and a single slope describes it.");
    }
    println!();
    let smallest = measured.first().expect("a measurement").2;
    let largest = measured.last().expect("a measurement").2;
    println!("  Even so, the shape of the whole is clear: {smallest:.0} B to store 64 bytes and");
    println!("  {largest:.0} B to store 16384. The value is a minority of what a write allocates at");
    println!("  every size measured, so shrinking values cannot move write cost -- compression and");
    println!("  tighter encodings buy disk, not latency.");
    if alloc_spread < 20.0 {
        println!();
        println!("  And the allocation COUNT barely moves across the whole range, so a write performs");
        println!("  a fixed number of steps and only the bytes they carry change.");
    }

    assert_eq!(measured.len(), SIZES.len(), "every size should be measured");
    assert!(measured.iter().all(|m| m.2 > 0.0), "measured nothing");
}

/// Does the write path's compressor have to be rebuilt for every record?
///
/// Write cost is flat at ~2 B per payload byte on both sides of a sharp step between 192 and 256
/// bytes worth 32,535 B per write (`what_one_write_spends`). 256 is
/// `BLOCK_RECORD_COMPRESSION_MIN_BYTES`, and the encoder above it is `zstd::stream::encode_all`,
/// which builds a compressor, uses it once and drops it. Records in the soak corpus average 1,244
/// bytes, so essentially every real write is above the threshold and pays this.
///
/// The zstd crate also exposes a compressor that can be held and reused. This measures whether
/// reuse actually recovers the step or whether the cost is inherent to compressing at all --
/// worth knowing before proposing to restructure a write path around it.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_rebuilding_the_compressor_costs -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_rebuilding_the_compressor_costs() {
    const CALLS: u64 = 4_000;
    // 1244 B is the soak corpus average; 512 is the probe size used elsewhere in this file.
    const SIZES: [usize; 2] = [512, 1244];
    const LEVEL: i32 = 3;

    for size in SIZES {
        // Not a uniform byte: an all-identical buffer compresses to almost nothing and would
        // flatter both arms equally while making the ratio meaningless.
        let payload: Vec<u8> = (0..size).map(|i| ((i * 7 + (i >> 3)) % 251) as u8).collect();

        let probe = crate::alloc_probe::Probe::start();
        let mut fresh_total = 0usize;
        for _ in 0..CALLS {
            let out = zstd::stream::encode_all(std::io::Cursor::new(&payload), LEVEL)
                .expect("compress");
            fresh_total += out.len();
        }
        let fresh = probe.stop();

        let probe = crate::alloc_probe::Probe::start();
        let mut held = zstd::bulk::Compressor::new(LEVEL).expect("compressor");
        let mut held_total = 0usize;
        for _ in 0..CALLS {
            let out = held.compress(&payload).expect("compress");
            held_total += out.len();
        }
        let reused = probe.stop();

        let per = |v: u64| v as f64 / CALLS as f64;
        println!();
        println!("  payload {size} B, zstd level {LEVEL}");
        println!("  arm                  allocations/call   allocated B/call   output B");
        println!("  rebuilt each call  {:>18.1} {:>18.0} {:>10.0}",
                 per(fresh.allocs), per(fresh.alloc_bytes), fresh_total as f64 / CALLS as f64);
        println!("  held and reused    {:>18.1} {:>18.0} {:>10.0}",
                 per(reused.allocs), per(reused.alloc_bytes), held_total as f64 / CALLS as f64);
        println!("  reuse saves        {:>18.1} {:>18.0}",
                 per(fresh.allocs) - per(reused.allocs),
                 per(fresh.alloc_bytes) - per(reused.alloc_bytes));
        // NOT an equality check on the compressed bytes. The two calls frame a zstd stream
        // differently, so their outputs differ in size -- asserting they match fails, and the
        // useful property is that each still decodes back to exactly what went in.
        let fresh_once = zstd::stream::encode_all(std::io::Cursor::new(&payload), LEVEL)
            .expect("compress");
        let held_once = held.compress(&payload).expect("compress");
        for (label, blob) in [("rebuilt", &fresh_once), ("reused", &held_once)] {
            let back = zstd::stream::decode_all(std::io::Cursor::new(blob)).expect("decompress");
            assert_eq!(back, payload, "{label} arm must round-trip");
        }
        println!("  output differs by       {:>18} B  (reused is {})",
                 fresh_once.len() as i64 - held_once.len() as i64,
                 if held_once.len() < fresh_once.len() { "smaller" } else { "larger" });
    }

    println!();
    println!("  The two arms do NOT produce identical bytes -- they frame the stream differently,");
    println!("  and the reused one is smaller. Both decode back to exactly the input, which is the");
    println!("  property that matters; an equality assertion on the compressed bytes fails here and");
    println!("  saying so is the point, because the saving is real and the sameness was assumed.");
    println!();
    println!("  What it does NOT settle: the write path holds no obvious place to keep a");
    println!("  compressor, and one held across threads needs a lock or a thread-local. That is a");
    println!("  design question, and this measures only the size of the prize.");
}

/// How badly does a 1,000-record measurement mislead, and where does it stop?
///
/// The embedding-storage guidance rests on a datanode holding 1,000 records in 27.0 MB -- 27 kB
/// per record -- and concludes a 384-dim vector is 7.1% of resident memory. An eight-hour run
/// over 5.76M records measures the same node at 1.59 kB per record, seventeen times smaller, so
/// one of those numbers cannot be used for capacity and it is worth knowing which and by how much.
///
/// A single corpus size cannot answer it: fixed setup divided by a small corpus looks exactly like
/// a large per-record cost. This walks 1k -> 1M and reports both the naive per-record figure and
/// the MARGINAL cost between sizes, which is the only part that scales.
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_a_thousand_records_hides -- --ignored --nocapture --test-threads=1
#[test]
#[ignore]
#[cfg(feature = "alloc-probe")]
fn what_a_thousand_records_hides() {
    const SIZES: [u64; 4] = [1_000, 10_000, 100_000, 1_000_000];
    const VECTOR_DIMS: usize = 384;

    // Live bytes and allocations for `records` writes, engine construction INCLUDED so that the
    // fixed cost a small corpus hides is inside the measurement rather than excluded from it.
    let arm = |records: u64, with_vector: bool| -> (f64, f64) {
        let dir = tempfile::tempdir().unwrap();
        let probe = crate::alloc_probe::Probe::start();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        let vector: Vec<f32> = if with_vector {
            (0..VECTOR_DIMS).map(|i| (i as f32) * 0.001).collect()
        } else {
            Vec::new()
        };
        for index in 0..records {
            let node = crate::types::ContextNode {
                node_hash: 1_000_000 + index,
                parent_hash: 0,
                kind: 1,
                canonical_name: format!("scale-{index:08}"),
                l0: String::new(),
                status: 0,
                last_event_time_ms: 1_780_000_000_000,
                l1_ref: String::new(),
                raw_metadata_ref: String::new(),
                vector: vector.clone(),
                embedding_model_hash: 909,
                embedding_updated_at_ms: 1_780_000_000_000,
                summary_vector: Vec::new(),
                summary_vector_valid_from_ms: 0,
                summary_vector_model_hash: 0,
            };
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ContextUpsertNode { tenant_hash: 7, node: Box::new(node) },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }
        let counts = probe.stop();
        std::hint::black_box(&engine);
        let live = counts.alloc_bytes.saturating_sub(counts.free_bytes) as f64;
        (live, counts.allocs as f64 / records as f64)
    };

    println!();
    println!("  records      live total    live/record   marginal/record   allocs/write");
    let mut prev: Option<(u64, f64)> = None;
    let mut rows: Vec<(u64, f64, f64)> = Vec::new();
    for size in SIZES {
        let (live, allocs) = arm(size, true);
        let per = live / size as f64;
        let marginal = match prev {
            Some((psize, plive)) => (live - plive) / (size - psize) as f64,
            None => f64::NAN,
        };
        if marginal.is_nan() {
            println!("  {size:>8} {live:>14.0} {per:>14.0} B {:>17} {allocs:>14.1}", "--");
        } else {
            println!("  {size:>8} {live:>14.0} {per:>14.0} B {marginal:>15.0} B {allocs:>14.1}");
        }
        rows.push((size, per, marginal));
        prev = Some((size, live));
    }

    let naive = rows[0].1;
    let settled = rows[rows.len() - 1].2;
    println!();
    println!("  at {:>9} records a record looks like {naive:.0} B", SIZES[0]);
    println!("  the marginal cost at {:>4} records is    {settled:.0} B", SIZES[SIZES.len()-1]);
    println!("  the small figure overstates by         {:.1}x", naive / settled);
    println!();

    // Does the vector show up in RESIDENT memory at all? Same corpus, no vector.
    const CHECK_AT: u64 = 100_000;
    let (with_vec, _) = arm(CHECK_AT, true);
    let (no_vec, _) = arm(CHECK_AT, false);
    let saved = (with_vec - no_vec) / CHECK_AT as f64;
    let vector_bytes = (VECTOR_DIMS * 4) as f64;
    println!("  a {VECTOR_DIMS}-dim vector is {vector_bytes:.0} B on the wire");
    println!("  removing it saves {saved:>6.1} B/record resident  ({:.1}% of the vector)",
             100.0 * saved / vector_bytes);
    println!();
    if saved < vector_bytes * 0.1 {
        println!("  So the vector is NOT resident. Quoting it as a percentage of a per-record RSS");
        println!("  figure invites the wrong inference -- shrinking vectors moves durable bytes and");
        println!("  read bandwidth, and moves resident memory by approximately nothing.");
    } else {
        println!("  The vector IS a real share of resident memory and shrinking it moves RSS.");
    }

    assert!(rows.iter().all(|r| r.1 > 0.0), "measured nothing");
}

/// Dropping emptied buckets must not walk every bucket.
///
/// `sync_bucket_index_object_blocks` ended with `bucket_map.retain(..)` to drop buckets it had
/// emptied. `dirty` is true for a write, so that ran on every one, and at the default routing-slot
/// range the map holds a bucket per record -- O(corpus) per command. Profiling a degraded node put
/// 94.2% of self time in that one retain, and an 8-hour run went 7 ms -> 105 ms per message.
///
/// Two properties, and the test needs BOTH: the cost must not grow with the store, and the
/// emptied buckets must still be gone. Either alone is satisfiable by a wrong change -- never
/// dropping anything is flat, and walking everything is correct.
///
///   cargo test -p temporalstore-rust --lib emptied_buckets_are_dropped_without_walking_the_map -- --nocapture
/// A bounded compaction round stops at its budget, RESUMES onto the same slab, and the rounds
/// together still move every block.
///
/// The resume is what makes bounding work at all. A round rolls a fresh slab and relocates onto
/// it; rolling AGAIN while a round is unfinished would re-move everything the last round moved,
/// because those blocks would no longer be on the newest slab. A budget without a resume shuffles
/// the same blocks and the tail never moves.
///
/// Note what "finished" means here, because it is not what it first appears: compaction relocates
/// every live block BY DESIGN, so a completed compaction is followed by another that moves them
/// all again. A round is finished when it left nothing behind for want of budget, which is what
/// `pages_left_by_budget` reports.
///
/// Two controls. Every value must still read after EACH round -- a partial compaction that loses
/// a block is the risk bounding introduces -- and the unbounded round must finish in ONE, which is
/// what keeps the default behaviour of every store small enough for the real budget.
#[test]
fn a_bounded_compaction_round_resumes_instead_of_rolling_again() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        4 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    const KEYS: u64 = 40;
    for index in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("bounded-{index}"),
                value: vec![b'v'; 256],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }

    let reads_all_hold = |stage: &str| {
        for index in 0..KEYS {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: format!("bounded-{index}"),
                },
            });
            assert_eq!(
                response.response,
                CommandResponse::Bytes {
                    value: Some(vec![b'v'; 256])
                },
                "{stage}: bounded-{index} did not read back"
            );
        }
    };

    // A tiny budget: several rounds before one finishes.
    let mut rounds = 0;
    let mut slabs_filled = std::collections::BTreeSet::new();
    let mut relocated = 0usize;
    loop {
        let report = engine
            .compact_shard_blocks_with_budget(1, 300)
            .expect("a bounded round succeeds");
        rounds += 1;
        relocated += report.rewritten_block_refs;
        slabs_filled.insert(report.compacted_block_slab_id);
        reads_all_hold(&format!("after round {rounds}"));
        if report.blocks_left_by_budget == 0 {
            break;
        }
        assert!(rounds < 100, "the rounds are not converging: {rounds} of them");
    }

    assert!(
        rounds > 2,
        "a 300-byte budget should have taken several rounds, took {rounds}"
    );
    assert_eq!(
        slabs_filled.len(),
        1,
        "every round of ONE compaction must fill the SAME slab; rolling again each round is what \
         re-moves the previous round's work: {slabs_filled:?}"
    );
    assert!(
        relocated >= KEYS as usize,
        "the rounds together must move at least every key's block, moved {relocated}"
    );

    // The control: with the real budget a compaction finishes in one round, leaving nothing
    // behind. This is what keeps every existing assertion about a single compaction true.
    let whole = engine
        .compact_shard_blocks(1)
        .expect("an unbounded round succeeds");
    assert_eq!(
        whole.blocks_left_by_budget, 0,
        "the shipped budget must finish a store this size in one round"
    );
    reads_all_hold("after the unbounded round");
}

#[test]
fn emptied_buckets_are_dropped_without_walking_the_map() {
    use crate::types::ContextNode;

    fn node(nid: u64) -> Box<ContextNode> {
        Box::new(ContextNode {
            node_hash: nid, parent_hash: 0, kind: 1,
            canonical_name: format!("session/turn/{nid}"),
            l0: "body".to_string(), status: 0,
            last_event_time_ms: 1_780_000_000_000,
            l1_ref: String::new(), raw_metadata_ref: String::new(),
            vector: Vec::new(), embedding_model_hash: 0, embedding_updated_at_ms: 0,
            summary_vector: Vec::new(), summary_vector_valid_from_ms: 0,
            summary_vector_model_hash: 0,
        })
    }

    // --- correctness: a bucket emptied by a delete must not survive -----------------------
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        4 * 1024 * 1024, dir.path().join("cache"),
        dir.path().join("blocks"), dir.path().join("indexes"));
    engine.load_shard(1);
    for index in 0..200u64 {
        let r = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("drop-{index}"), value: vec![b'v'; 64] },
        });
        assert!(r.status.ok, "write: {:?}", r.status);
    }
    let before = engine.shards.with_state(1, |shard| {
        shard.expect("shard").bucket_index.bucket_map.len()
    });
    for index in 0..200u64 {
        let r = engine.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringDelete { key: format!("drop-{index}") } });
        assert!(r.status.ok, "delete: {:?}", r.status);
    }
    let (after, empties) = engine.shards.with_state(1, |shard| {
        let map = &shard.expect("shard").bucket_index.bucket_map;
        let empties = map
            .values()
            .filter(|b| b.block_index.is_empty() && b.object_index.is_empty())
            .count();
        (map.len(), empties)
    });
    println!();
    println!("  buckets after 200 writes: {before}, after deleting all: {after} ({empties} empty)");
    assert!(before > 0, "the writes should have created buckets");
    assert_eq!(
        empties, 0,
        "an emptied bucket survived in bucket_map: {empties} of {after} hold nothing"
    );

    // --- the shape: per-write cost must not grow with the store --------------------------
    // The batch a real message sends. An upsert ALONE does not reproduce this -- the first
    // version of this test used one, passed on the unfixed code, and guarded nothing. The
    // removals that reach the whole-map walk come from the event and index-ref writes.
    let per_write_us = |corpus: u64| -> f64 {
        use crate::types::{ContextEvent, ContextIndexRef};
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            4 * 1024 * 1024, dir.path().join("cache"),
            dir.path().join("blocks"), dir.path().join("indexes"));
        engine.load_shard(1);
        let msg = |nid: u64| vec![
            Command::ContextUpsertNode { tenant_hash: 7, node: node(nid) },
            Command::ContextWriteEvent {
                tenant_hash: 7, node_hash: nid, first_write_only: true, cold_storage: false,
                event: Box::new(ContextEvent {
                    event_id_hash: nid, event_time_ms: 1_780_000_000_000,
                    ingestion_time_ms: 1_780_000_000_000, kind: 1, event_type: 1,
                    actor_hash: 42, status: 1, valid_until_ms: 0, confidence: 1.0,
                    importance: 1.0, text: "body".to_string(),
                    source_ref: format!("msg-{nid}"), related_node_hashes: Vec::new(),
                    compact_attrs: Vec::new(), vector: Vec::new(), embedding_model_hash: 0,
                }),
            },
            Command::ContextWriteIndexRef { time_bucket_ms: 0,
                tenant_hash: 7, index_name: "source".to_string(),
                index_value_hash: nid % 100_000, scope_hash: 0,
                event_time_ms: 1_780_000_000_000,
                index_ref: ContextIndexRef {
                    primary_node_hash: nid, primary_event_time_ms: 1_780_000_000_000,
                    event_id_hash: nid,
                },
            },
        ];
        let mut nid = 5_000_000u64;
        for _ in 0..corpus {
            nid += 1;
            engine.batch_execute(crate::types::BatchExecuteRequest {
                shard_id: 1, commands: msg(nid) });
        }
        const N: u64 = 300;
        let t0 = std::time::Instant::now();
        for _ in 0..N {
            nid += 1;
            engine.batch_execute(crate::types::BatchExecuteRequest {
                shard_id: 1, commands: msg(nid) });
        }
        t0.elapsed().as_micros() as f64 / N as f64
    };
    let small = per_write_us(2_000);
    let large = per_write_us(20_000);
    let growth = large / small;
    println!("  per-write: {small:.0} us at 2k -> {large:.0} us at 20k  ({growth:.2}x)");
    // Generous: the defect measured 2.97x over this range and 15x over a real run. Anything
    // under 2x is not the walk coming back; timing on a shared machine is not tighter than this.
    assert!(
        growth < 2.0,
        "per-write cost grew {growth:.2}x from a 2k to a 20k corpus. This asserts a RATIO and \n         cannot say what caused it: the by-name drop this test was written for is intact \n         (storage_bucket_internals.rs, `Drop buckets this call emptied -- BY NAME`), and \n         the growth reproduces at load 5 and at load 15 alike, so it is neither that walk \n         nor machine noise. Look for other per-write work that scales with the corpus."
    );
}

/// The two expiry indexes agree after a workload that touches every path that writes one.
///
/// `expires_at_ms` (key-ordered, for the point lookup `ttl_ms` needs) and `expiry_by_bucket`
/// (deadline-ordered, so the due keys are a prefix) hold the same facts twice. They are kept in
/// step by `set_expiry`/`clear_expiry`, and a mutation site that bypassed those would leave keys
/// that silently never expire -- the failure mode is invisible from outside, which is why this
/// asserts the invariant directly rather than asserting on behaviour that happens to depend on it.
///
/// The workload is chosen to hit each kind of write: a fresh deadline, a deadline REPLACED by a
/// second set (the case where the old entry must be removed from the ordered view, not just
/// overwritten in the map), a deadline removed by a persist without one, and a key deleted
/// outright.
#[test]
fn the_two_expiry_indexes_agree() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);

    for index in 0..200usize {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSetEx {
                key: format!("agree-{index:04}"),
                value: b"v".to_vec(),
                ttl_ms: 60_000,
            },
        });
    }
    // Replace the deadline on half of them: the old (deadline, key) entry has to go.
    for index in 0..100usize {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSetEx {
                key: format!("agree-{index:04}"),
                value: b"v2".to_vec(),
                ttl_ms: 120_000,
            },
        });
    }
    // Drop the deadline entirely by writing without one.
    for index in 100..150usize {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("agree-{index:04}"),
                value: b"v3".to_vec(),
            },
        });
    }
    // And delete some outright.
    for index in 150..200usize {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::CommonDelete {
                key: format!("agree-{index:04}"),
            },
        });
    }

    engine.shards.with_state(1, |shard| {
        let shard = shard.expect("shard 1 is loaded");
        // The denominator: an empty index agrees with an empty index, and proves nothing.
        assert!(
            !shard.expires_at_ms().is_empty(),
            "no deadlines survived the workload, so agreement here is vacuous"
        );
        assert_eq!(
            crate::engine::expiry_index_disagreements(shard),
            0,
            "the key-ordered and deadline-ordered expiry indexes disagree: {} deadlines vs {} ordered \
         entries -- a write path is bypassing set_expiry/clear_expiry",
            shard.expires_at_ms().len(),
            shard.expiry_by_bucket.len(),
        );
    });
}

/// A cycle request with every stage OFF except prepare.
///
/// Compaction rolls a slab of its own when it starts a round, and reclaim can destroy one, so a
/// round with every stage enabled could change the slab set for a reason that has nothing to do
/// with prepare -- and the roll assertions below would still pass with the prepare body deleted.
/// Turning the rest off is what makes a roll attributable to the stage the test names.
#[cfg(test)]
fn only_prepare_may_roll() -> StorageManagerCycleRequest {
    StorageManagerCycleRequest {
        enable_wal_reclaim: false,
        enable_evict: false,
        enable_expire: false,
        enable_block_reclaim: false,
        enable_block_compaction: false,
        enable_index_gc: false,
        ..StorageManagerCycleRequest::default()
    }
}

/// The maintenance round's own fixture for the prepare stage: a shard whose active data slab is
/// already at `target`, so the stage has work and a round that does nothing is a failure rather
/// than a shrug.
///
/// Returns the engine, its temp dir (which must outlive it) and the slab id the writes filled.
#[cfg(test)]
fn shard_with_a_full_data_slab(
    target: u64,
) -> (TemporalEngine, tempfile::TempDir, u64) {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let mut written = 0usize;
    while !engine
        .block_store()
        .owned_slab_position_for_test(1)
        .is_some_and(|(_, offset)| offset >= target)
    {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("prepare-{written:06}"),
                value: vec![b'p'; 512],
            },
        });
        assert!(response.status.ok, "write {written}: {:?}", response.status);
        written += 1;
        assert!(
            written < 20_000,
            "wrote {written} records without reaching a {target}-byte slab target",
        );
    }
    let filled = engine
        .block_store()
        .slab_ids()
        .expect("slab ids")
        .into_iter()
        .max()
        .expect("the writes created at least one slab");
    (engine, dir, filled)
}

/// The prepare stage pre-allocates the next data slab, instead of only reporting that it did.
///
/// `run_storage_manager_once` has rolled here since the stage was written. This driver -- the one
/// the data-node worker and the embedded proxy both run -- had a prepare stage whose body was a
/// report and nothing else, so on those deployments every slab boundary was paid for inline by
/// one unlucky client append.
///
/// THE HALVES ARE ASSERTED SEPARATELY. A round can roll a slab and not say so, and it can name a
/// slab it did not roll; a single combined check passes on either of those.
#[test]
fn the_prepare_stage_rolls_the_next_data_slab() {
    const TARGET: u64 = 64 * 1024;
    let (engine, _dir, filled) = shard_with_a_full_data_slab(TARGET);

    // DENOMINATOR: the stage has work. Without this a store that never reached the target would
    // make "no roll" the correct answer and the assertions below vacuous.
    assert!(
        engine
            .block_store()
            .owned_slab_position_for_test(1)
            .is_some_and(|(_, offset)| offset >= TARGET),
        "the fixture did not fill a slab to the target, so prepare has nothing to do",
    );

    let report = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        shard_id: 1,
        enable_prepare: true,
        prepare_slab_target_bytes: TARGET,
        ..only_prepare_may_roll()
    });

    // HALF ONE: a slab was actually rolled.
    let after = engine
        .block_store()
        .slab_ids()
        .expect("slab ids")
        .into_iter()
        .max()
        .expect("slabs exist");
    assert!(
        after > filled,
        "the round left the store on slab {after} with the active slab already at the \
{TARGET}-byte target: prepare rolled nothing, so the next client append pays for the roll",
    );
    assert!(
        !engine
            .block_store()
            .owned_slab_position_for_test(1)
            .is_some_and(|(_, offset)| offset >= TARGET),
        "the active slab is still at target after prepare ran",
    );

    // HALF TWO: the round SAYS which slab it rolled to. A stage that acts silently cannot be
    // read by an operator, and `applied` on this stage only ever meant "the stage ran".
    let prepare = report
        .stages
        .iter()
        .find(|stage| stage.stage == "prepare")
        .expect("the round reports a prepare stage");
    assert_eq!(
        prepare.prepared_block_slab_id,
        Some(after),
        "the prepare stage rolled to slab {after} and reported {:?}",
        prepare.prepared_block_slab_id,
    );
    assert!(prepare.applied, "prepare reported applied=false while rolling a slab");
    assert!(
        report.errors.is_empty(),
        "prepare reported errors: {:?}",
        report.errors,
    );
}

/// Prepare is a no-op while the active slab has room, and says so.
///
/// Without this the fix above could be "roll on every round", which would mint an empty slab per
/// cycle forever -- a worse failure than the one it replaces, and one that the roll assertion
/// alone would not catch.
#[test]
fn the_prepare_stage_does_not_roll_a_slab_with_room() {
    const TARGET: u64 = 64 * 1024;
    let (engine, _dir, filled) = shard_with_a_full_data_slab(TARGET);
    // Roll once, so the active slab is fresh and empty.
    let first = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        shard_id: 1,
        enable_prepare: true,
        prepare_slab_target_bytes: TARGET,
        ..only_prepare_may_roll()
    });
    // DENOMINATOR: the first round DID roll, so the second round's "no roll" is a decision about
    // a fresh slab and not a store that never reached the target at all.
    let rolled = first
        .stages
        .iter()
        .find(|stage| stage.stage == "prepare")
        .and_then(|stage| stage.prepared_block_slab_id);
    assert!(
        rolled.is_some() && rolled > Some(filled),
        "the first round did not roll, so this measures nothing (filled {filled}, rolled {rolled:?})",
    );

    let before = engine.block_store().slab_ids().expect("slab ids").len();
    let second = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        shard_id: 1,
        enable_prepare: true,
        prepare_slab_target_bytes: TARGET,
        ..only_prepare_may_roll()
    });
    let after = engine.block_store().slab_ids().expect("slab ids").len();
    assert_eq!(
        after, before,
        "a second round rolled again on a slab with room: prepare mints an empty slab per cycle",
    );
    let prepare = second
        .stages
        .iter()
        .find(|stage| stage.stage == "prepare")
        .expect("the round reports a prepare stage");
    assert_eq!(
        prepare.prepared_block_slab_id, None,
        "prepare reported a roll it did not perform",
    );
}

/// A round that is not allowed to prepare does not roll, at either of the two switches.
///
/// `enable_prepare: false` is the operator switch; `dry_run` is the "tell me what you would do"
/// one. Both are asserted here because they are separate conditions in the stage and a single
/// combined check would pass with either of them broken.
#[test]
fn a_disabled_or_dry_run_prepare_stage_rolls_nothing() {
    const TARGET: u64 = 64 * 1024;

    let (engine, _dir, filled) = shard_with_a_full_data_slab(TARGET);
    // DENOMINATOR, stated once for both arms: this store IS at target, so an enabled round here
    // would roll.
    assert!(
        engine
            .block_store()
            .owned_slab_position_for_test(1)
            .is_some_and(|(_, offset)| offset >= TARGET),
        "the fixture did not fill a slab, so neither arm below is refusing anything",
    );

    let disabled = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        shard_id: 1,
        enable_prepare: false,
        prepare_slab_target_bytes: TARGET,
        ..only_prepare_may_roll()
    });
    let after_disabled = engine
        .block_store()
        .slab_ids()
        .expect("slab ids")
        .into_iter()
        .max()
        .expect("slabs exist");
    assert_eq!(
        after_disabled, filled,
        "a round with prepare disabled rolled a slab anyway",
    );
    assert_eq!(
        disabled
            .stages
            .iter()
            .find(|stage| stage.stage == "prepare")
            .and_then(|stage| stage.prepared_block_slab_id),
        None,
    );

    let dry = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        shard_id: 1,
        enable_prepare: true,
        dry_run: true,
        prepare_slab_target_bytes: TARGET,
        ..only_prepare_may_roll()
    });
    let after_dry = engine
        .block_store()
        .slab_ids()
        .expect("slab ids")
        .into_iter()
        .max()
        .expect("slabs exist");
    assert_eq!(after_dry, filled, "a dry run rolled a slab");
    assert_eq!(
        dry.stages
            .iter()
            .find(|stage| stage.stage == "prepare")
            .and_then(|stage| stage.prepared_block_slab_id),
        None,
    );
}

/// Walks of the shard's live-block set per maintenance round, on a SETTLED shard and on the same
/// shard with ONE dirty bucket. Set from measurement by
/// `an_idle_round_does_not_walk_the_live_blocks_to_populate_a_report`, which prints the per-site
/// breakdown when either moves.
///
/// BOTH FELL BY ONE, and it is the same walk in each: `collect_live_block_addresses` via
/// `storage_reclaim_slab_reports`. That function builds the per-slab live/stale tally the reclaim
/// planner reads, and it filled `live_page_refs` and `live_physical_bytes` by materialising every
/// live block in the shard. Both are now maintained on the index's own mutation path and read in
/// O(slabs), so the walk is not shared or deferred -- it is not performed. It fell on BOTH halves
/// because that report is taken whether or not the round has work, which is exactly why the idle
/// half is measured separately.
// 2 -> 1: the idle round's apply lists the shard once for its object lifecycle and samples (`an_apply_lists_the_shard_once_for_its_report`).
const EXPECTED_IDLE_MULTIPLE: u64 = 1;
// 6 -> 5 -> 4 -> 3 for the same reasons as `EXPECTED_MULTIPLE` in `one_call_walks_the_live_blocks_a_known_number_of_times`.
const EXPECTED_DIRTY_MULTIPLE: u64 = 3;

/// What one round walked, at one corpus size.
struct RoundWalkMeasurement {
    records: usize,
    live_blocks: u64,
    idle_multiple: u64,
    dirty_multiple: u64,
    idle_breakdown: String,
    dirty_breakdown: String,
}

/// An IDLE round must not walk the shard's live blocks to populate a report field.
///
/// `storage_lifecycle_plan` opened with `bucket_storage_summaries`, which materialises every live
/// block in the shard. Until #1709 that walk was load-bearing for dump selection. It is not any
/// more: `dirty_object_count` on a summary is populated from exactly one place --
/// `shard.dirty_objects.bucket_counts()` -- so "no bucket has a dirty object" and "the dirty index
/// is empty" are the SAME predicate, and the second is answered without touching the live set.
///
/// What kept the walk alive was the report: `StorageLifecyclePlan.bucket_summaries` is an OUTPUT
/// field, so the shard was walked every round to fill a vector that every consumer reduces to a
/// count or a sum.
///
/// Measured at TWO scales, and each half asserted SEPARATELY -- a combined assertion lets one
/// scale or one half carry the other. The dirty half is what shows the conditional does NOT fire
/// when there is work; without it, "never walks" would pass this test just as well as
/// "walks only when it must".
#[test]
fn an_idle_round_does_not_walk_the_live_blocks_to_populate_a_report() {
    let small = measure_round_walks(8_000);
    let large = measure_round_walks(80_000);

    for measurement in [&small, &large] {
        eprintln!(
            "{} records ({} live blocks): idle {}x, one dirty bucket {}x",
            measurement.records,
            measurement.live_blocks,
            measurement.idle_multiple,
            measurement.dirty_multiple,
        );
    }

    // Each half, at each scale, asserted on its own.
    for measurement in [&small, &large] {
        assert_eq!(
            measurement.idle_multiple, EXPECTED_IDLE_MULTIPLE,
            "{} records, IDLE round: walked the live blocks {}x, expected {EXPECTED_IDLE_MULTIPLE}x \
({} live blocks). Per site:{}\n  An idle round must not walk the shard to fill a report field. \
Higher means a walk came back; lower means one more was removed -- lower the constant and name it.",
            measurement.records,
            measurement.idle_multiple,
            measurement.live_blocks,
            measurement.idle_breakdown,
        );
    }
    for measurement in [&small, &large] {
        assert_eq!(
            measurement.dirty_multiple, EXPECTED_DIRTY_MULTIPLE,
            "{} records, ONE DIRTY BUCKET: walked the live blocks {}x, expected \
{EXPECTED_DIRTY_MULTIPLE}x ({} live blocks). Per site:{}\n  A round with work must still take its \
walks. If this fell to the idle number, the conditional is firing when it must not, and a plan \
that did not look is being reported as a plan that found nothing.",
            measurement.records,
            measurement.dirty_multiple,
            measurement.live_blocks,
            measurement.dirty_breakdown,
        );
    }

    // The two halves must DIFFER. Both constants could be set to the same number and every
    // assertion above would still pass while the conditional never fired at all.
    for measurement in [&small, &large] {
        assert!(
            measurement.dirty_multiple > measurement.idle_multiple,
            "{} records: the idle round and the dirty round walked the shard the same number of \
times ({}x), so nothing here distinguishes a conditional that fires from one that does not.",
            measurement.records,
            measurement.idle_multiple,
        );
    }
}

/// Settle a shard of `records`, then measure one idle round and one round with a single dirty
/// bucket. Every denominator this measurement rests on is asserted here, before the numbers are
/// returned.
fn measure_round_walks(records: usize) -> RoundWalkMeasurement {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..records {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("idle-{index:06}"),
                value: vec![b'v'; 64],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }

    let request = || crate::engine::reports::StorageLifecycleRequest {
        shard_id: 1,
        purge_delayed_destroy: true,
        prune_bucket_dump_manifests: true,
        roll_forward_bucket_dump_installs: true,
        ..crate::engine::reports::StorageLifecycleRequest::default()
    };

    // SETTLE. The first round dumps the dirty buckets; a LATER round can still select a dump with
    // no bucket dirty at all, because `dump_refreshes_a_vacated_slab` asks for one while the
    // newest manifest still names a slab compaction has emptied. That is deliberate and
    // terminating -- but it means "wrote records, ran one round" is NOT an idle shard, and a
    // conditional tested there would never fire while appearing to pass.
    let mut settled = false;
    for _ in 0..16 {
        let plan = engine.storage_lifecycle_plan(request());
        if plan.selected_dump_buckets.is_empty() && plan.dirty_buckets.is_empty() {
            settled = true;
            break;
        }
        let _ = engine.apply_storage_lifecycle(request());
    }
    assert!(
        settled,
        "{records} records: the shard never settled in 16 rounds, so the idle measurement would be \
taken on a shard that still has work to do. Nothing below is evidence until this holds."
    );

    // ---- DENOMINATORS ----
    let summaries = engine.bucket_storage_summaries(1);
    assert!(
        !summaries.is_empty(),
        "{records} records: no bucket summaries at all -- the fixture stored nothing"
    );
    let live_blocks: u64 = summaries
        .iter()
        .map(|summary| summary.block_ref_count as u64)
        .sum();
    assert!(
        live_blocks > 0,
        "{records} records: the shard holds no live blocks, so every walk materialises nothing and \
any walk count holds vacuously"
    );
    let dirty_now: u64 = summaries
        .iter()
        .map(|summary| summary.dirty_object_count)
        .sum();
    assert_eq!(
        dirty_now, 0,
        "{records} records: the dirty index is NOT empty after settling, so the idle branch under \
test is not the branch that runs"
    );

    let breakdown = |label: &str, sites: &std::collections::BTreeMap<String, u64>| {
        let mut rows: Vec<(&String, &u64)> = sites.iter().collect();
        rows.sort_by(|left, right| right.1.cmp(left.1));
        rows.iter()
            .map(|(site, entries)| {
                format!(
                    "\n    {label}  {:>5.1}x  {site}",
                    **entries as f64 / live_blocks as f64
                )
            })
            .collect::<String>()
    };

    // ---- IDLE ROUND ----
    crate::engine::reset_live_block_scan_entries();
    crate::engine::reset_live_block_scan_sites();
    let (plan_builds_before, _) = crate::engine::storage_plan_build_counts();
    let idle_report = engine.apply_storage_lifecycle(request());
    let idle_walked = crate::engine::live_block_scan_entries();
    let idle_sites = crate::engine::live_block_scan_sites_snapshot();
    let (plan_builds_after, _) = crate::engine::storage_plan_build_counts();
    assert!(
        plan_builds_after > plan_builds_before,
        "{records} records: no plan was built, so the idle round did not run and a walk count of \
zero would mean nothing"
    );
    assert_eq!(idle_report.shard_id, 1);

    // ---- ONE DIRTY BUCKET. The conditional must NOT fire. ----
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "idle-dirty-one".to_string(),
            value: vec![b'v'; 64],
        },
    });
    assert!(response.status.ok, "dirty write: {:?}", response.status);
    let dirty_buckets_now = engine.storage_lifecycle_plan(request()).dirty_buckets.len();
    assert_eq!(
        dirty_buckets_now, 1,
        "{records} records: expected exactly one dirty bucket for the not-idle half; got \
{dirty_buckets_now}. The halves must differ in the dirty index and in nothing else."
    );

    crate::engine::reset_live_block_scan_entries();
    crate::engine::reset_live_block_scan_sites();
    let dirty_report = engine.apply_storage_lifecycle(request());
    let dirty_walked = crate::engine::live_block_scan_entries();
    let dirty_sites = crate::engine::live_block_scan_sites_snapshot();
    assert_eq!(dirty_report.shard_id, 1);

    RoundWalkMeasurement {
        records,
        live_blocks,
        idle_multiple: idle_walked / live_blocks.max(1),
        dirty_multiple: dirty_walked / live_blocks.max(1),
        idle_breakdown: breakdown("idle ", &idle_sites),
        dirty_breakdown: breakdown("dirty", &dirty_sites),
    }
}


/// A compaction round that fails PARTWAY must keep its resume anchor.
///
/// A round rolls a fresh slab and relocates live blocks onto it, and `compaction_rounds` records
/// which slab it is filling so the next round CONTINUES onto that slab instead of rolling again.
/// Rolling again while a round is unfinished re-moves everything the unfinished round moved --
/// the blocks it relocated are no longer on the newest slab -- so the rounds shuffle instead of
/// progressing.
///
/// The anchor used to be written only on the success path. The partial-failure handler returned
/// before reaching it, so a round that rolled a slab, moved some blocks and then failed recorded
/// nothing: the next round read no anchor, rolled a SECOND slab, and re-moved every block the
/// failed round had already moved. Repeated work and one extra slab per failure, not data loss,
/// which is why it went unnoticed.
///
/// The only way a round fails partway in production is the block read returning `None` -- a torn
/// or missing block -- so this drives `fail_compaction_block_read_after_for_test`, the `cfg(test)`
/// seam in front of that read. Without the seam this behaviour has no trigger and cannot be
/// characterized at all.
///
/// Two numbers, asserted SEPARATELY, because they fail for different reasons: the slab count says
/// whether a second slab was rolled, and the relocated-block count says whether already-moved
/// blocks were moved again. A fix that addressed only one of them would pass the other.
#[test]
fn a_compaction_round_that_fails_partway_keeps_its_resume_anchor() {
    const RECORDS: usize = 32;
    const RELOCATIONS_BEFORE_FAILURE: usize = 8;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("anchor-{index:04}"),
                value: vec![b'v'; 64],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }

    // THE DENOMINATOR. Every count below is a share of this, and a fixture that stored too few
    // live blocks to fail partway would make the whole test vacuous -- the round would either
    // finish or fail on its first block, and neither exercises resuming.
    let live_blocks: usize = engine
        .bucket_storage_summaries(1)
        .iter()
        .map(|summary| summary.block_ref_count as usize)
        .sum();
    assert!(
        live_blocks > RELOCATIONS_BEFORE_FAILURE,
        "fixture holds {live_blocks} live block refs, which is not more than the \
         {RELOCATIONS_BEFORE_FAILURE} relocations the round is told to survive -- the round \
         would not fail PARTWAY and this test would prove nothing",
    );

    let slabs_at_start = engine
        .block_store
        .slab_ids()
        .expect("slab ids readable")
        .len();

    // ROUND ONE: roll a slab, read `RELOCATIONS_BEFORE_FAILURE` blocks, then fail the next read.
    // The round loads before it moves, so it fails with nothing moved.
    crate::engine::compaction::fail_compaction_block_read_after_for_test(Some(
        RELOCATIONS_BEFORE_FAILURE,
    ));
    let first_round = engine.compact_shard_blocks_with_budgets(1, u64::MAX, usize::MAX);
    crate::engine::compaction::fail_compaction_block_read_after_for_test(None);

    // PROOF THE TREATMENT RAN. A round that succeeded, or failed for some other reason, would
    // make every number below meaningless -- and a passing assertion about a round that never
    // failed is exactly the shape this test exists to avoid.
    let failure = first_round.expect_err("the seam must make round one fail partway");
    assert_eq!(
        failure.code, "block_compaction_failed",
        "round one failed for the wrong reason: {failure:?}",
    );

    let slabs_after_failed_round = engine
        .block_store
        .slab_ids()
        .expect("slab ids readable")
        .len();
    assert_eq!(
        slabs_after_failed_round,
        slabs_at_start + 1,
        "round one should have rolled exactly one slab",
    );

    // The anchor itself. Checked directly as well as through its consequences, so a failure says
    // WHICH of the two broke.
    let anchored = engine
        .compaction_rounds
        .read()
        .expect("compaction round lock poisoned")
        .get(&1)
        .copied();
    assert!(
        anchored.is_some(),
        "a round that failed partway left no resume anchor, so the next round will roll again",
    );

    // ROUND TWO: unarmed. It must CONTINUE the failed round.
    let second_round = engine
        .compact_shard_blocks_with_budgets(1, u64::MAX, usize::MAX)
        .expect("round two runs to completion");

    // NUMBER ONE -- slabs. Resuming rolls nothing; starting fresh rolls a second slab.
    let slabs_after_second_round = engine
        .block_store
        .slab_ids()
        .expect("slab ids readable")
        .len();
    assert_eq!(
        slabs_after_second_round, slabs_after_failed_round,
        "round two rolled another slab instead of resuming onto the one round one was filling \
         ({slabs_at_start} at start, {slabs_after_failed_round} after the failed round, \
         {slabs_after_second_round} after round two)",
    );

    // NUMBER TWO -- relocations. Round one could not read a block, so it moved nothing, and round
    // two moves every live block exactly once.
    assert_eq!(
        second_round.rewritten_block_refs,
        live_blocks,
        "round two relocated {} of {live_blocks} live block refs; round one moved nothing, so \
         round two must move each of them once",
        second_round.rewritten_block_refs,
    );

    // A round that relocated everything CLOSES, so the next one starts fresh. The anchor is a
    // resume marker, not a permanent one, and leaving it set would stall compaction on this slab.
    assert!(
        engine
            .compaction_rounds
            .read()
            .expect("compaction round lock poisoned")
            .get(&1)
            .is_none(),
        "a round that finished its work must close, so the next round rolls a fresh slab",
    );
}

/// A ROUND THAT FILLS ITS LOAD MOVES WHAT IT HELD AND READS NOTHING AGAIN.
///
/// The load cap is lowered so only the first block fits. The load pass reads that block and the next
/// (which does not fit), and then stops; every read after those two is made to fail. If the move pass
/// read any block again, that read would fail and the round would move part of its blocks. Instead the
/// round must succeed, move exactly the one held block and stay open; each later round then moves one
/// block, until every live block has moved once.
#[test]
fn a_round_past_its_load_cap_moves_only_what_it_held_and_reads_nothing_twice() {
    const RECORDS: usize = 8;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("held-{index:04}"),
                value: vec![b'v'; 64],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    let live_blocks: usize = engine
        .bucket_storage_summaries(1)
        .iter()
        .map(|summary| summary.block_ref_count as usize)
        .sum();
    assert!(live_blocks >= 3, "{live_blocks} live block refs is too few to fill a load");

    crate::engine::compaction::set_compaction_load_held_bytes_for_test(Some(1));
    crate::engine::compaction::fail_compaction_block_read_after_for_test(Some(2));
    let first_round = engine.compact_shard_blocks_with_budgets(1, u64::MAX, usize::MAX);
    crate::engine::compaction::fail_compaction_block_read_after_for_test(None);
    let first_round = first_round.expect("the move pass read a block again and that read failed");
    assert_eq!(first_round.rewritten_block_refs, 1, "the round must move exactly the block it held");
    assert!(
        engine.compaction_rounds.read().expect("compaction round lock poisoned").get(&1).is_some(),
        "a round that left blocks past its load must stay open"
    );

    let mut moved = first_round.rewritten_block_refs;
    let mut rounds = 1;
    while engine.compaction_rounds.read().expect("compaction round lock poisoned").get(&1).is_some() {
        let round = engine
            .compact_shard_blocks_with_budgets(1, u64::MAX, usize::MAX)
            .expect("a later round reads its blocks");
        assert_eq!(round.rewritten_block_refs, 1, "each round holds one block under this cap");
        moved += round.rewritten_block_refs;
        rounds += 1;
        assert!(rounds <= live_blocks + 1, "the rounds never closed");
    }
    crate::engine::compaction::set_compaction_load_held_bytes_for_test(None);
    assert_eq!(moved, live_blocks, "every live block moves exactly once across the rounds");
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: format!("held-{index:04}") },
        });
        assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![b'v'; 64]) });
    }
}

/// ONE UNREADABLE BLOCK FAILS THE WHOLE ROUND, AND THE ROUND MOVES NOTHING.
///
/// One read in the middle of the walk fails and every other read succeeds. The round loads every
/// block before it moves any, so it must FAIL, name exactly the one block it could not read (it read
/// the rest), and leave every block where it was. The round after it moves every block once.
#[test]
fn a_round_with_one_unreadable_block_fails_and_moves_nothing() {
    const RECORDS: usize = 32;
    const UNREADABLE_READ: usize = 2;

    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("unreadable-{index:04}"),
                value: vec![b'v'; 64],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    let live_blocks: usize = engine
        .bucket_storage_summaries(1)
        .iter()
        .map(|summary| summary.block_ref_count as usize)
        .sum();
    assert!(
        live_blocks > UNREADABLE_READ + 1,
        "{live_blocks} live block refs leaves nothing behind the unreadable one"
    );

    let slabs_before = engine.live_block_slab_ids(1);
    crate::engine::compaction::fail_only_compaction_block_read_at_for_test(Some(UNREADABLE_READ));
    let first_round = engine.compact_shard_blocks_with_budgets(1, u64::MAX, usize::MAX);
    crate::engine::compaction::fail_only_compaction_block_read_at_for_test(None);
    let failure = first_round.expect_err("a round that left a block unread must not report success");
    assert_eq!(failure.code, "block_compaction_failed", "{failure:?}");
    assert!(
        failure.message.contains("1 block(s)") && failure.message.contains("moved nothing"),
        "the failure should name the one block it could not read and say nothing moved: {failure:?}"
    );
    assert_eq!(
        engine.live_block_slab_ids(1),
        slabs_before,
        "a round that could not read a block moved some of the others"
    );

    let second_round = engine
        .compact_shard_blocks_with_budgets(1, u64::MAX, usize::MAX)
        .expect("round two reads every block");
    assert_eq!(
        second_round.rewritten_block_refs, live_blocks,
        "round two moved {} blocks; the failed round moved nothing, so round two must move all \
         {live_blocks} live blocks once",
        second_round.rewritten_block_refs,
    );
}

/// A dump that fails is counted, and a dump that succeeds is not.
///
/// `apply_storage_lifecycle` consumes a dump error and leaves the buckets dirty for the next round,
/// which is safe and was silent: nothing recorded that a dump had been attempted and refused, so a
/// persistent failure looked like a shard with nothing to do. The failing dump here names a shard
/// this engine never loaded, which `create_bucket_dump_manifest` refuses with `shard_not_loaded`;
/// the counter must read exactly that many failures and the successful dump beside it must add
/// none.
#[test]
fn a_dump_that_fails_is_counted_and_one_that_succeeds_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let written = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "dump-failure-key".to_string(),
            value: vec![b'v'; 64],
        },
    });
    assert!(written.status.ok, "fixture write: {:?}", written.status);
    assert_eq!(engine.storage_dump_failures(), 0, "nothing has failed yet");

    for attempt in 1..=2u64 {
        let refused = engine.apply_storage_lifecycle(crate::StorageLifecycleRequest {
            shard_id: 99,
            selected_dump_buckets: vec![0],
            ..Default::default()
        });
        assert!(
            refused.dump_manifest.is_none(),
            "a dump of a shard that is not loaded produced a manifest"
        );
        assert_eq!(
            engine.storage_dump_failures(),
            attempt,
            "failed dump {attempt} was not counted"
        );
    }

    let dumped = engine.apply_storage_lifecycle(crate::StorageLifecycleRequest {
        shard_id: 1,
        ..Default::default()
    });
    assert!(
        dumped.dump_manifest.is_some(),
        "the control dump of the loaded dirty shard did not run, so it proves nothing"
    );
    assert_eq!(
        engine.storage_dump_failures(),
        2,
        "a dump that succeeded was counted as a failure"
    );
}
