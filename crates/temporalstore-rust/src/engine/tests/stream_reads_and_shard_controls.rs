// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Part 3 of engine tests, split from engine/engine_regression_tests.rs.
#![allow(clippy::all)]
use super::*;
use crate::engine::product_model::CUT_IN_UTC_FOR_PLANT;

#[test]
fn control_api_reads_block_and_index_streams() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "k".to_string(),
            value: b"stream-value".to_vec(),
        },
    });

    // Slab ids are allocated starting at 1, not 0 -- a fresh store's first physical slab is 1.
    let block = engine.read_stream(StreamReadRequest {
        shard_id: 1,
        stream_kind: StreamKind::Block,
        block_slab_id: 1,
        offset: 0,
        size: 12,
    });
    assert_eq!(block.data, b"stream-value".to_vec());

    let index = engine.read_stream(StreamReadRequest {
        shard_id: 1,
        stream_kind: StreamKind::Index,
        block_slab_id: 1,
        offset: 0,
        size: 32,
    });
    assert!(index.status.ok);
    assert!(!index.data.is_empty());

    let scan = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Block,
        block_slab_id: 1,
        start_offset: 0,
        end_offset: 12,
        max_bytes: 12,
    });
    assert_eq!(scan.records.len(), 1);
    assert_eq!(scan.records[0].data, b"stream-value".to_vec());

    let invalid = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Block,
        block_slab_id: 1,
        start_offset: 12,
        end_offset: 1,
        max_bytes: 12,
    });
    assert_eq!(invalid.status.code, "invalid_stream_range");
    assert!(invalid.records.is_empty());
}

#[test]
fn a_scan_cut_short_by_its_budget_does_not_claim_the_stream_ended() {
    // scan_stream stops walking for two unrelated reasons -- the window ended, or max_bytes ran
    // out -- and it answered end_of_stream: true for both. So a caller reading a range larger
    // than its budget was handed a prefix and told it had the whole thing, with nothing in the
    // response to suggest otherwise.
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for i in 0..8 {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("k{i}"),
                value: vec![b'v'; 64],
            },
        });
    }

    let all = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Wal,
        block_slab_id: 0,
        start_offset: 0,
        end_offset: u64::MAX,
        max_bytes: u64::MAX,
    });
    assert!(all.status.ok);
    assert!(
        all.records.len() >= 4,
        "premise: there are several records to walk, got {}",
        all.records.len()
    );
    assert!(
        all.end_of_stream,
        "a scan with no budget to run out of did reach the end of the window"
    );

    // A budget that fits the first record and not the second.
    let budget = all.records[0].data.len() as u64 + 1;
    let cut = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Wal,
        block_slab_id: 0,
        start_offset: 0,
        end_offset: u64::MAX,
        max_bytes: budget,
    });
    assert!(cut.status.ok);
    assert!(
        cut.records.len() < all.records.len(),
        "premise: the budget cut this scan short, got {} of {}",
        cut.records.len(),
        all.records.len()
    );
    assert!(
        !cut.end_of_stream,
        "the budget stopped this scan with records still in the window, so it must not report the stream as ended"
    );
}

#[test]
fn control_api_reads_and_scans_wal_stream() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "k1".to_string(),
            value: b"v1".to_vec(),
        },
    });
    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "k2".to_string(),
            value: b"v2".to_vec(),
        },
    });

    let stream = engine.read_stream(StreamReadRequest {
        shard_id: 1,
        stream_kind: StreamKind::Wal,
        block_slab_id: 0,
        offset: 0,
        size: 4096,
    });
    assert!(stream.status.ok);
    // Decode the records rather than matching on how a field is spelled: the endpoint returns
    // the log's records, and that is what should be asserted.
    // Walk the frames the stream carries rather than splitting it on newlines: a record ends
    // where its frame says it does, and a length-framed payload contains 0x0A of its own.
    let mut sequences: Vec<u64> = Vec::new();
    let mut at = 0usize;
    while at < stream.data.len() {
        if stream.data[at] == 0 {
            break;
        }
        match crate::log_framing::next_frame(&stream.data[at..]) {
            Ok(Some((consumed, _))) if consumed > 0 => {
                sequences.push(
                    crate::wal::decode_wal_line(&stream.data[at..at + consumed])
                        .expect("the stream should carry decodable records")
                        .sequence,
                );
                at += consumed;
            }
            _ => break,
        }
    }
    assert_eq!(
        sequences,
        vec![1, 2],
        "the stream should carry both records, in order"
    );

    let scan = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Wal,
        block_slab_id: 0,
        start_offset: 0,
        end_offset: 4096,
        max_bytes: 4096,
    });
    assert_eq!(scan.records.len(), 2);
    assert_eq!(
        engine
            .get_stats(1)
            .stats
            .unwrap()
            .write_ahead_log
            .last_sequence,
        2
    );
}

#[test]
fn control_api_reads_and_scans_index_log_stream() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "k1".to_string(),
            value: b"v1".to_vec(),
        },
    });
    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::HashSet {
            key: "h".to_string(),
            field: "f".to_string(),
            value: b"hv".to_vec(),
        },
    });

    let stream = engine.read_stream(StreamReadRequest {
        shard_id: 1,
        stream_kind: StreamKind::IndexLog,
        block_slab_id: 0,
        offset: 0,
        size: 8192,
    });
    assert!(stream.status.ok);
    // The index-log advances one record per write. Reading the stream as TEXT and matching a
    // field's spelling was an assumption about the encoding, not about the advance this test
    // is for -- and a record's payload need not be text at all. Walk it the way a reader does
    // and assert over the sequences themselves.
    let mut sequences = Vec::new();
    let mut at = 0usize;
    while at < stream.data.len() {
        let Some((consumed, payload)) = crate::log_framing::next_frame(&stream.data[at..]).unwrap()
        else {
            break;
        };
        let record: crate::index_log::IndexDeltaRecord =
            crate::index_log::decode_index_payload(payload).unwrap();
        sequences.push(record.sequence);
        at += consumed;
    }
    assert_eq!(sequences, vec![1, 2], "one record per write, in order");

    let scan = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::IndexLog,
        block_slab_id: 0,
        start_offset: 0,
        end_offset: 8192,
        max_bytes: 8192,
    });
    assert_eq!(scan.records.len(), 2);
    assert_eq!(engine.index_log_store().stats(1).last_sequence, 2);

    // Content is asserted over the folded served-index reconstruction (export_index_bytes),
    // which is the complete, current ShardState in both the whole-index (base-file) and the
    // delta (live-in-memory) paths -- the index-log itself is a per-write log, not the
    // authoritative complete image.
    // The served index is written in whichever format the container gate selects, so decode it
    // through the funnel a reader uses and assert over the STATE. Reading the bytes as JSON was an
    // assumption about the encoding, not about the thing being tested.
    let served: serde_json::Value = serde_json::to_value(
        crate::engine::decode_index_bytes(&engine.export_index_bytes(1).unwrap())
            .expect("served index decodes"),
    )
    .expect("shard state re-serializes for assertion");
    // `hashes` IS SERIALIZED NOW, AND THIS COMMENT SAID THE OPPOSITE. It read "`hashes` is
    // deliberately NOT serialized (`skip_serializing`): it is rebuildable from the durable bucket
    // index on load, and duplicating those block references in every checkpoint is what made large
    // context backfills tens of MB heavier." It carries `#[serde(default)]` -- the element name
    // came off the block entry, so nothing can rebuild that map from the index and it is the
    // durable authority. What is asserted below is unchanged: that the hash write is recorded in
    // the bucket index with the right block address.
    //
    // The bucket-index block entries serialize under abbreviated field names on some builds and
    // full names on others, so accept either: what is being asserted is that the hash write is
    // recorded with the right page address, not how the fields are spelled.
    //
    // Identity is encoded in the map key, not repeated in the block value. Use the reader's
    // parser so the selection checks both model and owner without depending on removed fields.
    let hash_blocks: Vec<&serde_json::Value> = served["slot_index"]["bucket_map"]
        .as_object()
        .expect("served index carries the bucket map")
        .values()
        .filter_map(|bucket| {
            bucket
                .get("block_index")
                .or_else(|| bucket.get("p"))
                .and_then(|blocks| blocks.as_object())
        })
        .flat_map(|blocks| blocks.iter())
        .filter_map(|(key, block)| {
            let identity = crate::index_log::block_ref_key_parts(key)
                .expect("the served block key carries its identity");
            (identity.kind == "hash" && identity.object_key == "h").then_some(block)
        })
        .collect();
    assert_eq!(
        1,
        hash_blocks.len(),
        "the served index records {} block entries for the one-field hash `h`, not one",
        hash_blocks.len()
    );
    let hash_block = hash_blocks[0];
    // AND NO ELEMENT-NAME SLOT IS WRITTEN, which is the other half of why the selector changed. A
    // `element_name` or `c` key on a block entry here would mean the element name has come back to the
    // STORED form, which is the thing the width step removed.
    assert!(
        hash_block.get("element_name").is_none() && hash_block.get("c").is_none(),
        "the served index still writes an element name on a block entry: {hash_block}"
    );
    let address = hash_block
        .get("address")
        .or_else(|| hash_block.get("a"))
        .expect("the recorded block carries its address");
    // ONE WORD, NOT TWO FIELDS. The slab id and the offset are the two halves of `a`, so the
    // served index carries the word and the slab is the high 32 bits of it -- there is no `ps`
    // key to read any more, and this asserts that there is not, so a reader that went back to
    // looking for one would fail here rather than quietly finding nothing.
    let word = address
        .get("a")
        .and_then(serde_json::Value::as_u64)
        .expect("the address carries its packed address word");
    assert!(
        address.get("ps").is_none() && address.get("o").is_none(),
        "the served index still writes the split slab id and offset: {address}"
    );
    assert_eq!(
        crate::block_store::extract_block_slab_id(word),
        0,
        "the high half of the address word is the slab id"
    );
    // THE STRING ROW, UNDER THE CONSOLIDATED MAP'S OWN SPELLING.
    //
    // This read `served["strings"]`, and there has been no `strings` field on a `ShardState` since
    // the string map became one KIND of the consolidated `objects` map, keyed kind then object
    // key. So the index answered a JSON null, `get("k1")` answered `None`, and the assertion failed
    // for a row that is present and correct. The same test already reads `served["slot_index"]`
    // above for exactly this reason; this spelling was the one left behind.
    //
    // THE KIND'S SPELLING IS ASKED FOR RATHER THAN WRITTEN OUT. `StoredModelKind` IS what
    // serializes as the outer key -- through its own `Serialize` impl, which writes `as_str()` --
    // so taking it from there cannot go stale the way a literal just did.
    let string_kind = crate::engine::storage_bucket_internals::StoredModelKind::String.as_str();
    assert!(
        served["slot_index"]["objects"][string_kind].get("k1").is_some(),
        "the served index carries no string row for `k1` under `slot_index.objects.{string_kind}`; the \
         consolidated map holds {}",
        served["slot_index"]["objects"],
    );
}

#[test]
fn readonly_shard_rejects_writes_but_allows_reads() {
    let engine = TemporalEngine::default();
    assert!(
        engine
            .load_shard_with(LoadShardRequest {
                shard_id: 1,
                load_version: 1,
                local_node_id: None,
                shard_uri: "file:///tmp/readonly".to_string(),
                start_routing_bucket: 0,
                end_routing_bucket: 99,
                readonly: true,
                table_name: "table".to_string(),
            })
            .status
            .ok
    );

    let write = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "k".to_string(),
            value: b"v".to_vec(),
        },
    });
    assert!(!write.status.ok);
    assert_eq!(write.status.code, "readonly_shard");

    let read = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet {
            key: "k".to_string(),
        },
    });
    assert!(read.status.ok);
    assert_eq!(read.response, CommandResponse::Bytes { value: None });
}

#[test]
fn checked_execute_rejects_stale_load_version() {
    let engine = TemporalEngine::default();
    assert!(
        engine
            .load_shard_with(LoadShardRequest {
                shard_id: 1,
                load_version: 7,
                local_node_id: None,
                shard_uri: "file:///tmp/versioned".to_string(),
                start_routing_bucket: 0,
                end_routing_bucket: 99,
                readonly: false,
                table_name: "table".to_string(),
            })
            .status
            .ok
    );

    let stale = engine.execute_checked(CheckedExecuteRequest {
        shard_id: 1,
        load_version: 6,
        command: Command::StringSet {
            key: "k".to_string(),
            value: b"v".to_vec(),
        },
    });
    assert_eq!(stale.status.code, "load_version_mismatch");

    let current = engine.execute_checked(CheckedExecuteRequest {
        shard_id: 1,
        load_version: 7,
        command: Command::StringSet {
            key: "k".to_string(),
            value: b"v".to_vec(),
        },
    });
    assert!(current.status.ok);
}

#[test]
fn loaded_shard_stats_reports_per_shard_load() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    engine.load_shard(2);
    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "a".to_string(),
            value: b"1".to_vec(),
        },
    });
    engine.execute(ExecuteRequest {
        shard_id: 2,
        command: Command::HashSet {
            key: "h".to_string(),
            field: "f".to_string(),
            value: b"2".to_vec(),
        },
    });

    let stats = engine.loaded_shard_stats();
    assert_eq!(stats.len(), 2);
    assert!(stats
        .iter()
        .any(|stat| stat.shard_id == 1 && stat.string_records == 1));
    assert!(stats
        .iter()
        .any(|stat| stat.shard_id == 2 && stat.hash_records == 1));
}

#[test]
fn string_set_conditional_supports_nx_xx_and_get() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);

    let first = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSetConditional {
            key: "k".to_string(),
            value: b"v1".to_vec(),
            ttl_ms: None,
            condition: StringSetCondition::IfNotExists,
            return_old: false,
            keep_ttl: false,
        },
    });
    assert_eq!(first.response, CommandResponse::Integer { value: 1 });

    let rejected = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSetConditional {
            key: "k".to_string(),
            value: b"v2".to_vec(),
            ttl_ms: None,
            condition: StringSetCondition::IfNotExists,
            return_old: false,
            keep_ttl: false,
        },
    });
    assert_eq!(rejected.response, CommandResponse::Integer { value: 0 });

    let old = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSetConditional {
            key: "k".to_string(),
            value: b"v3".to_vec(),
            ttl_ms: None,
            condition: StringSetCondition::IfExists,
            return_old: true,
            keep_ttl: false,
        },
    });
    assert_eq!(
        old.response,
        CommandResponse::Bytes {
            value: Some(b"v1".to_vec())
        }
    );
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: "k".to_string()
                },
            })
            .response,
        CommandResponse::Bytes {
            value: Some(b"v3".to_vec())
        }
    );
}

#[test]
fn recovery_validates_all_timestamped_kv_block_families() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        8 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);

    let feature_points = (0..8)
        .map(|idx| FeaturePoint {
            timestamp_ms: 1_000 + idx,
            value: vec![b'f'; 10 * 1024],
        })
        .collect::<Vec<_>>();
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::FeatureAppend {
                    key: "all-family-feature".to_string(),
                    points: feature_points.clone(),
                },
            })
            .status
            .ok
    );

    let sequence_rows = (0..8)
        .map(|idx| SequenceFeatureRow {
            timestamp_ms: 2_000 + idx,
            gid: idx,
            action_type: 7,
            duration: 11,
            author_id: 13,
        })
        .collect::<Vec<_>>();
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::SequenceAdd {
                    key: "all-family-sequence".to_string(),
                    rows: sequence_rows.clone(),
                },
            })
            .status
            .ok
    );

    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ContextWriteEvent {
                    tenant_hash: 44,
                    node_hash: 55,
                    event: Box::new(ContextEvent {
                        event_id_hash: 66,
                        event_time_ms: 4_000,
                        ingestion_time_ms: 4_000,
                        kind: 1,
                        event_type: 2,
                        actor_hash: 77,
                        status: 1,
                        valid_until_ms: 0,
                        confidence: 0.99,
                        importance: 0.75,
                        text: "context event".to_string(),
                        source_ref: "local://test".to_string(),
                        related_node_hashes: vec![55],
                        compact_attrs: vec![1, 2, 3],
                        vector: Vec::new(),
                        embedding_model_hash: 0,
                    }),
                    first_write_only: false,
                    cold_storage: false,
                },
            })
            .status
            .ok
    );
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ContextWriteIndexRef { time_bucket_ms: 0,
                    tenant_hash: 44,
                    index_name: "actor".to_string(),
                    index_value_hash: 77,
                    scope_hash: 1,
                    event_time_ms: 4_000,
                    index_ref: ContextIndexRef {
                        primary_node_hash: 55,
                        primary_event_time_ms: 4_000,
                        event_id_hash: 66,
                    },
                },
            })
            .status
            .ok
    );
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ContextWritePackAudit {
                    tenant_hash: 44,
                    audit: ContextPackAudit {
                        query_id: "q-all-family".to_string(),
                        session_hash: 88,
                        request_time_ms: 4_100,
                        query_hash: 99,
                        max_prompt_tokens: 128,
                        selected_tokens: 32,
                        selected_refs: vec![ContextAuditRef {
                            node_hash: 55,
                            event_time_ms: 4_000,
                            reason: "selected".to_string(),
                        }],
                        blocked_refs: Vec::new(),
                    },
                },
            })
            .status
            .ok
    );
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ContextMarkSummaryDirty {
                    tenant_hash: 44,
                    node_hash: 55,
                event_time_ms: 4_200,
                reason: 9,
                propagate_depth: 2,
                },
            })
            .status
            .ok
    );

    let report = engine.storage_recovery_report(1);
    // context_dirty tracking was intentionally moved to an ephemeral in-memory
    // coalesced index (commit 9390d110), so it no longer contributes a persisted
    // timestamped block: feature 16 (8 feature + 8 sequence, now folded into the
    // feature family) + context_event/index/audit 1 each = 19.
    assert_eq!(report.feature_block_layout.indexed_timestamped_points, 19);
    // Every block the index points at is a packed block, which is the property this is for and
    // does not depend on how densely one packs. The count this replaced -- at least ten blocks --
    // moved when the block format did: the same 19 points, asserted just above, now occupy 6 blocks
    // because a point costs about a quarter of what it cost as JSON. Ten LEGACY blocks would have
    // satisfied the old assertion; none satisfy this one.
    assert_eq!(
        report.feature_block_layout.packed_timestamped_blocks,
        report.feature_block_layout.unique_timestamped_block_refs,
        "blocks landed as: {} packed, {} legacy, {} corrupt, {} unique refs; first corrupt: {:?}",
        report.feature_block_layout.packed_timestamped_blocks,
        report.feature_block_layout.legacy_timestamped_value_blocks,
        report.feature_block_layout.corrupt_packed_feature_blocks.len(),
        report.feature_block_layout.unique_timestamped_block_refs,
        report.feature_block_layout.corrupt_packed_feature_blocks.first()
    );
    assert!(
        report.feature_block_layout.packed_timestamped_blocks > 0,
        "no packed blocks at all, so the assertion above proved nothing"
    );
    assert_eq!(
        report.feature_block_layout.legacy_timestamped_value_blocks, 0,
        "a legacy single-value block survived where a packed one was expected"
    );
    assert!(
        report
            .feature_block_layout
            .unique_timestamped_block_refs
            .saturating_sub(report.feature_block_layout.packed_timestamped_blocks)
            <= report.feature_block_layout.legacy_timestamped_value_blocks
    );
    assert!(report
        .feature_block_layout
        .corrupt_packed_feature_blocks
        .is_empty());
    assert!(report
        .feature_block_layout
        .missing_indexed_timestamps
        .is_empty());
    assert!(report
        .feature_block_layout
        .orphan_packed_timestamps
        .is_empty());
    assert!(report
        .feature_block_layout
        .duplicate_packed_timestamps
        .is_empty());

    let families = report
        .feature_block_layout
        .families
        .iter()
        .map(|family| (family.kind.as_str(), family))
        .collect::<BTreeMap<_, _>>();
    // Sequence folds into the feature family (same timestamped-KV storage, typed row
    // codec at the API layer), so there is no distinct "sequence" recovery family.
    for kind in [
        "feature",
        "context_event",
        "context_index",
        "context_audit",
    ] {
        let family = families.get(kind).expect("timestamped family report");
        assert!(family.indexed_points > 0, "{kind}");
        assert!(family.packed_blocks > 0, "{kind}");
        assert_eq!(family.corrupt_blocks, 0, "{kind}");
        assert_eq!(family.mismatch_count, 0, "{kind}");
    }
    assert!(
        families
            .get("feature")
            .expect("feature family")
            .unique_block_refs
            > 1
    );

    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::FeatureQuery {
                    key: "all-family-feature".to_string(),
                    start_ms: 1_000,
                    end_ms: 1_010,
                    count: None,
                },
            })
            .response,
        CommandResponse::FeaturePoints {
            points: feature_points
        }
    );
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::SequenceQuery {
                    key: "all-family-sequence".to_string(),
                    start_ms: 2_000,
                    end_ms: 2_010,
                    count: 16,
                    filters: Vec::new(),
                },
            })
            .response,
        CommandResponse::SequenceRows {
            rows: sequence_rows
        }
    );
}

#[test]
fn control_state_change_matches_distinct_field_semantics() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for (timestamp_ms, value) in [(10, "device-a"), (20, "device-a"), (30, "device-b")] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ControlStateChangeAdd {
                values: Vec::new(), dont_upgrade: None,
                key: "control_state-change".to_string(),
                timestamp_ms,
                value: value.as_bytes().to_vec(),
                precision_ms: Some(10),
                ttl_ms: None,
                uuid: None,
            },
        });
        assert!(response.status.ok, "{response:?}");
    }
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ControlStateQuery {
                    with_detail: false,
                    key: "control_state-change".to_string(),
                    start_ms: 0,
                    end_ms: 40,
                    aggregator: "change".to_string(),
                    precision_ms: None,
                },
            })
            .response,
        CommandResponse::Integer { value: 2 }
    );

    for (timestamp_ms, value) in [(10, "buyer-1"), (20, "buyer-1"), (30, "buyer-2")] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ControlStateChangeAdd {
                values: Vec::new(), dont_upgrade: None,
                key: control_state_family_key(ControlStateFamily::Counter, "control_state-change"),
                timestamp_ms,
                value: value.as_bytes().to_vec(),
                precision_ms: None,
                ttl_ms: None,
                uuid: None,
            },
        });
        assert!(response.status.ok, "{response:?}");
    }
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ControlStateFamilyQuery {
                    family: ControlStateFamily::Counter,
                    key: "control_state-change".to_string(),
                    start_ms: 0,
                    end_ms: 40,
                    aggregator: "change".to_string(),
                },
            })
            .response,
        CommandResponse::Integer { value: 2 }
    );
}

#[test]
fn control_state_query_supports_first_last_and_detail_list() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for (timestamp_ms, amount) in [(10, 5), (20, -2), (30, 7)] {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ControlStateIncrement {
                key: "control_state".to_string(),
                timestamp_ms,
                amount,
            },
        });
    }
    for (aggregator, expected) in [("first", 5), ("last", 7)] {
        assert_eq!(
            engine
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::ControlStateQuery {
                        with_detail: false,
                        key: "control_state".to_string(),
                        start_ms: 0,
                        end_ms: 40,
                        aggregator: aggregator.to_string(),
                        precision_ms: None,
                    },
                })
                .response,
            CommandResponse::Integer { value: expected }
        );
    }
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ControlStateDetail {
                    key: "control_state".to_string(),
                    start_ms: 15,
                    end_ms: 40,
                    count: Some(2),
                },
            })
            .response,
        CommandResponse::FeaturePoints {
            points: vec![
                FeaturePoint {
                    timestamp_ms: 20,
                    value: b"-2".to_vec(),
                },
                FeaturePoint {
                    timestamp_ms: 30,
                    value: b"7".to_vec(),
                },
            ]
        }
    );
}

#[test]
fn control_state_selection_matches_first_last_string_semantics() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);

    for (occur_time_ms, value) in [(20, "middle"), (10, "first"), (30, "last")] {
        assert!(
            engine
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::ControlStateSelectionSet {
                        key: "control_state-fol-first".to_string(),
                        value: value.as_bytes().to_vec(),
                        occur_time_ms,
                        ttl_ms: 60_000,
                        selection_type: ControlStateSelectionType::First,
                    },
                })
                .status
                .ok
        );
        assert!(
            engine
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::ControlStateSelectionSet {
                        key: "control_state-fol-last".to_string(),
                        value: value.as_bytes().to_vec(),
                        occur_time_ms,
                        ttl_ms: 60_000,
                        selection_type: ControlStateSelectionType::Last,
                    },
                })
                .status
                .ok
        );
    }

    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ControlStateSelectionQuery {
                    key: "control_state-fol-first".to_string(),
                },
            })
            .response,
        CommandResponse::Bytes {
            value: Some(b"first".to_vec()),
        }
    );
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ControlStateSelectionQuery {
                    key: "control_state-fol-last".to_string(),
                },
            })
            .response,
        CommandResponse::Bytes {
            value: Some(b"last".to_vec()),
        }
    );
}

#[test]
fn control_state_selection_omitted_occur_time_resolves_to_now_like_native() {
    // FirstOrLastSet substitutes occur_time==0 with the current time before the FIRST/LAST
    // comparison; an omitted-occur-time FIRST set must NOT beat an earlier explicit record.
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    assert!(engine
        .execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ControlStateSelectionSet {
                key: "k".to_string(),
                value: b"early".to_vec(),
                occur_time_ms: 5000,
                ttl_ms: 0,
                selection_type: ControlStateSelectionType::First,
            },
        })
        .status
        .ok);
    // occur_time 0 resolves to now (>> 5000), so this FIRST set must not overwrite.
    assert!(engine
        .execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ControlStateSelectionSet {
                key: "k".to_string(),
                value: b"late".to_vec(),
                occur_time_ms: 0,
                ttl_ms: 0,
                selection_type: ControlStateSelectionType::First,
            },
        })
        .status
        .ok);
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ControlStateSelectionQuery {
                    key: "k".to_string(),
                },
            })
            .response,
        CommandResponse::Bytes {
            value: Some(b"early".to_vec()),
        },
        "an omitted occur_time (0 -> now) FIRST set must not beat an earlier explicit record"
    );
}

#[test]
fn live_block_slab_ids_includes_control_state_blocks() {
    // control_state_pages is block-backed; omitting it from the GC live set let a slab holding
    // only a control-state block be reclaimed while still index-referenced -> DataLoss on read.
    //
    // A control-state write stages its series but writes no block until the next dump (the series
    // is part of the image a dump captures), so this forces one before checking the live set.
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let resp = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ControlStateSet {
            family: ControlStateFamily::Counter,
            key: "cs".to_string(),
            timestamp_ms: 1000,
            amount: 1,
        },
    });
    assert!(resp.status.ok, "{:?}", resp.status);
    engine.apply_storage_lifecycle(crate::engine::reports::StorageLifecycleRequest {
        shard_id: 1,
        min_undumped_wal_records: 0,
        min_undumped_wal_bytes: 0,
        ..crate::engine::reports::StorageLifecycleRequest::default()
    });
    assert!(
        !engine.live_block_slab_ids(1).is_empty(),
        "the control-state block's slab must be in the GC live set, else GC can reclaim a slab \
         still referenced by control_state_pages"
    );
}

#[test]
fn control_state_values_survive_unload_reload() {
    // Locks in the control_state reconcile merge (persisted-authoritative) together with the
    // control_state_pages GC live-set fix: control-state values must round-trip through a
    // reload unchanged.
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for (timestamp_ms, amount) in [(10, 5), (20, -2), (30, 7)] {
        assert!(engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ControlStateIncrement {
                    key: "cs".to_string(),
                    timestamp_ms,
                    amount,
                },
            })
            .status
            .ok);
    }
    let query = |engine: &TemporalEngine, aggregator: &str| -> i64 {
        match engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ControlStateQuery {
                    with_detail: false,
                    key: "cs".to_string(),
                    start_ms: 0,
                    end_ms: 40,
                    aggregator: aggregator.to_string(),
                    precision_ms: None,
                },
            })
            .response
        {
            CommandResponse::Integer { value } => value,
            other => panic!("expected Integer, got {other:?}"),
        }
    };
    let before = ["sum", "first", "last", "count"].map(|agg| query(&engine, agg));
    assert_eq!(query(&engine, "sum"), 10, "5 - 2 + 7 = 10");

    engine.unload_shard(1);
    engine.load_shard(1);

    let after = ["sum", "first", "last", "count"].map(|agg| query(&engine, agg));
    assert_eq!(
        after, before,
        "control-state aggregates must survive reload unchanged"
    );
}

#[test]
fn sequence_rows_fold_into_shared_feature_storage_and_survive_reload() {
    // Thin-layer Sequence fold: Sequence is backed by the Feature timestamped-KV storage
    // (a single `features` map, no separate `sequences` map). Rows written via SequenceAdd
    // must be (a) readable through the typed SequenceQuery API, (b) physically present in
    // the shared feature storage (a Feature read over the same key sees the same
    // timestamps), and (c) preserved across an unload/reload cycle.
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let rows = vec![
        SequenceFeatureRow {
            timestamp_ms: 100,
            gid: 7,
            action_type: 1,
            duration: 10,
            author_id: 900,
        },
        SequenceFeatureRow {
            timestamp_ms: 200,
            gid: 8,
            action_type: 2,
            duration: 20,
            author_id: 901,
        },
    ];
    assert!(engine
        .execute(ExecuteRequest {
            shard_id: 1,
            command: Command::SequenceAdd {
                key: "seq-fold".to_string(),
                rows: rows.clone(),
            },
        })
        .status
        .ok);

    let query_rows = |engine: &TemporalEngine| -> Vec<SequenceFeatureRow> {
        match engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::SequenceQuery {
                    key: "seq-fold".to_string(),
                    start_ms: 0,
                    end_ms: 1_000,
                    count: 10,
                    filters: Vec::new(),
                },
            })
            .response
        {
            CommandResponse::SequenceRows { rows } => rows,
            other => panic!("expected SequenceRows, got {other:?}"),
        }
    };
    assert_eq!(query_rows(&engine), rows, "SequenceQuery returns the rows");

    // Shared storage: the same key is visible through the Feature read path at the same
    // timestamps, proving the rows live in the `features` map rather than a separate
    // sequences map.
    let feature_ts: Vec<u64> = match engine
        .execute(ExecuteRequest {
            shard_id: 1,
            command: Command::FeatureQuery {
                key: "seq-fold".to_string(),
                start_ms: 0,
                end_ms: 1_000,
                count: None,
            },
        })
        .response
    {
        CommandResponse::FeaturePoints { points } => {
            points.iter().map(|point| point.timestamp_ms).collect()
        }
        other => panic!("expected FeaturePoints, got {other:?}"),
    };
    assert_eq!(
        feature_ts,
        vec![100, 200],
        "sequence rows are stored in the shared feature storage"
    );

    // Reload fidelity through the merged storage.
    engine.unload_shard(1);
    engine.load_shard(1);
    assert_eq!(
        query_rows(&engine),
        rows,
        "sequence rows survive an unload/reload cycle via feature storage"
    );
}

#[test]
fn insert_if_absent_keeps_the_first_in_batch_duplicate_timestamp() {
    // feature ADD FIRST policy walks the point list in
    // request order and skips a timestamp already present, so for an in-batch duplicate the FIRST
    // value wins. Rust previously pre-collapsed the batch by timestamp (last-wins) before the
    // policy loop, silently keeping the LAST duplicate. Same batch, same timestamp, InsertIfAbsent
    // on a not-yet-present key must land the first value ("A"), not the last ("B").
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::FeatureAppendWithPolicy {
            key: "first-wins".to_string(),
            points: vec![
                FeaturePoint {
                    timestamp_ms: 5,
                    value: b"A".to_vec(),
                },
                FeaturePoint {
                    timestamp_ms: 5,
                    value: b"B".to_vec(),
                },
            ],
            policy: FeatureWritePolicy::InsertIfAbsent,
            retry_token: None,
        },
    });
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::FeatureQuery {
                    key: "first-wins".to_string(),
                    start_ms: 0,
                    end_ms: 10,
                    count: None,
                },
            })
            .response,
        CommandResponse::FeaturePoints {
            points: vec![FeaturePoint {
                timestamp_ms: 5,
                value: b"A".to_vec(),
            }]
        },
        "InsertIfAbsent must keep the FIRST in-batch duplicate value (FIRST policy), not the last"
    );
}

#[test]
fn feature_write_policy_sequence_batch_dimensions_and_control_state_precision_work() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);

    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::FeatureAppend {
            key: "feature-policy".to_string(),
            points: vec![FeaturePoint {
                timestamp_ms: 10,
                value: b"old".to_vec(),
            }],
        },
    });
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::FeatureAppendWithPolicy {
                    key: "feature-policy".to_string(),
                    points: vec![FeaturePoint {
                        timestamp_ms: 10,
                        value: b"ignored".to_vec(),
                    }],
                    policy: FeatureWritePolicy::InsertIfAbsent,
                    retry_token: None,
                },
            })
            .response,
        CommandResponse::Integer { value: 0 }
    );
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::FeatureAppendWithPolicy {
                    key: "feature-policy".to_string(),
                    points: vec![FeaturePoint {
                        timestamp_ms: 10,
                        value: b"new".to_vec(),
                    }],
                    policy: FeatureWritePolicy::ReplaceExisting,
                    retry_token: None,
                },
            })
            .response,
        CommandResponse::Integer { value: 1 }
    );
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::FeatureQuery {
                    key: "feature-policy".to_string(),
                    start_ms: 0,
                    end_ms: 20,
                    count: None,
                },
            })
            .response,
        CommandResponse::FeaturePoints {
            points: vec![FeaturePoint {
                timestamp_ms: 10,
                value: b"new".to_vec(),
            }]
        }
    );

    for (key, gid, action_type) in [("seq-a", 1, 7), ("seq-b", 2, 8)] {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::SequenceAdd {
                key: key.to_string(),
                rows: vec![SequenceFeatureRow {
                    timestamp_ms: 100,
                    gid,
                    action_type,
                    duration: 5,
                    author_id: 9,
                }],
            },
        });
    }
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::SequenceBatchQuery {
                    queries: vec![
                        SequenceQuerySpec {
                            key: "seq-a".to_string(),
                            start_ms: 0,
                            end_ms: 200,
                            count: 10,
                            filters: vec![FeatureFilter {
                                field: "action_type".to_string(),
                                op: FeatureFilterOp::Equal,
                                value: 7,
                            }],
                        },
                        SequenceQuerySpec {
                            key: "seq-b".to_string(),
                            start_ms: 0,
                            end_ms: 200,
                            count: 10,
                            filters: Vec::new(),
                        },
                    ],
                },
            })
            .response,
        CommandResponse::SequenceRowGroups {
            groups: vec![
                (
                    "seq-a".to_string(),
                    vec![SequenceFeatureRow {
                        timestamp_ms: 100,
                        gid: 1,
                        action_type: 7,
                        duration: 5,
                        author_id: 9,
                    }],
                ),
                (
                    "seq-b".to_string(),
                    vec![SequenceFeatureRow {
                        timestamp_ms: 100,
                        gid: 2,
                        action_type: 8,
                        duration: 5,
                        author_id: 9,
                    }],
                ),
            ],
        }
    );

    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ControlStateIncrementWithOptions {
            key: "control_state-bucket".to_string(),
            timestamp_ms: 1_234,
            amount: 3,
            precision_ms: Some(1_000),
            ttl_ms: Some(60_000),
            uuid: None,
        },
    });
    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ControlStateIncrementWithOptions {
            key: "control_state-bucket".to_string(),
            timestamp_ms: 1_999,
            amount: 4,
            precision_ms: Some(1_000),
            ttl_ms: None,
            uuid: None,
        },
    });
    assert_eq!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ControlStateDetail {
                    key: "control_state-bucket".to_string(),
                    start_ms: 0,
                    end_ms: 2_000,
                    count: None,
                },
            })
            .response,
        CommandResponse::FeaturePoints {
            points: vec![FeaturePoint {
                timestamp_ms: 1_000,
                value: b"7".to_vec(),
            }]
        }
    );
    assert!(matches!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::CommonTtl {
                    key: "control_state-bucket".to_string(),
                },
            })
            .response,
        CommandResponse::Integer { value } if value > 0
    ));
}

#[test]
fn maxmemory_config_rejects_writes_when_storage_budget_is_exhausted() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    engine.set_config(SetConfigRequest {
        shard_id: 1,
        config: Config {
            version: 2,
            maxmemory_bytes: Some(0),
            ..Config::default()
        },
    });

    let rejected = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "first".to_string(),
            value: b"y".to_vec(),
        },
    });
    assert_eq!(rejected.status.code, "storage_quota_exceeded");
}

#[test]
fn write_qps_config_rejects_writes_after_admission_limit() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    engine.set_config(SetConfigRequest {
        shard_id: 1,
        config: Config {
            version: 2,
            write_qps: Some(1),
            ..Config::default()
        },
    });
    wait_for_fresh_admission_second();

    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "first".to_string(),
                    value: b"x".to_vec(),
                },
            })
            .status
            .ok
    );
    let rejected = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "second".to_string(),
            value: b"y".to_vec(),
        },
    });
    assert_eq!(rejected.status.code, "admission_rejected");
    assert_eq!(rejected.status.message, "write_qps limit exceeded");
}

#[test]
fn write_qps_zero_means_unlimited_not_deny_all_like_native() {
    // A configured qps of 0 is UNLIMITED, not deny-all. The live admission path must not push
    // a limit==0, which the downstream gate rejects as "is zero". Regression for the case where
    // the >0 filter existed only in an orphaned, never-compiled module.
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    engine.set_config(SetConfigRequest {
        shard_id: 1,
        config: Config {
            version: 2,
            write_qps: Some(0),
            read_qps: Some(0),
            ..Config::default()
        },
    });
    wait_for_fresh_admission_second();
    for i in 0..5 {
        let resp = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("k{i}"),
                value: b"v".to_vec(),
            },
        });
        assert!(
            resp.status.ok,
            "write_qps=0 must be unlimited, not deny-all (got {:?})",
            resp.status
        );
    }
    // read_qps=0 likewise unlimited.
    for i in 0..5 {
        let resp = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet {
                key: format!("k{i}"),
            },
        });
        assert!(resp.status.ok, "read_qps=0 must be unlimited (got {:?})", resp.status);
    }
}

#[test]
fn table_and_tenant_qps_zero_mean_unlimited_like_the_shard_knob() {
    // The shard knob above pins 0 = unlimited. The table and tenant knobs have identical shape
    // and must mean the same thing. A 0 that denied every request here, while `write_qps: 0`
    // eight lines away meant no limit, is a trap an operator falls into by reading one knob and
    // assuming the next: setting `table_write_qps: 0` to mean "no table limit" took the table
    // completely offline instead.
    let engine = TemporalEngine::default();
    assert!(
        engine
            .load_shard_with(LoadShardRequest {
                shard_id: 1,
                load_version: 1,
                local_node_id: Some(1),
                shard_uri: "local://feature_table/1".to_string(),
                start_routing_bucket: 0,
                end_routing_bucket: u32::MAX,
                readonly: false,
                table_name: "feature_table".to_string(),
            })
            .status
            .ok
    );
    engine.set_config(SetConfigRequest {
        shard_id: 1,
        config: Config {
            version: 2,
            table_write_qps: Some(0),
            table_read_qps: Some(0),
            tenant_write_qps: Some(0),
            tenant_read_qps: Some(0),
            tenant_name: Some("a_tenant".to_string()),
            ..Config::default()
        },
    });
    wait_for_fresh_admission_second();
    for i in 0..5 {
        let wrote = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("k{i}"),
                value: b"v".to_vec(),
            },
        });
        assert!(
            wrote.status.ok,
            "a table/tenant write qps of 0 must be unlimited (got {:?})",
            wrote.status
        );
        let read = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet {
                key: format!("k{i}"),
            },
        });
        assert!(
            read.status.ok,
            "a table/tenant read qps of 0 must be unlimited (got {:?})",
            read.status
        );
    }
}

#[test]
fn read_qps_config_rejects_reads_after_admission_limit() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "first".to_string(),
                    value: b"x".to_vec(),
                },
            })
            .status
            .ok
    );
    engine.set_config(SetConfigRequest {
        shard_id: 1,
        config: Config {
            version: 2,
            read_qps: Some(1),
            ..Config::default()
        },
    });
    wait_for_fresh_admission_second();

    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: "first".to_string(),
                },
            })
            .status
            .ok
    );
    let rejected = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet {
            key: "first".to_string(),
        },
    });
    assert_eq!(rejected.status.code, "admission_rejected");
    assert_eq!(rejected.status.message, "read_qps limit exceeded");
}

#[test]
fn table_write_qps_config_is_shared_across_loaded_table_shards() {
    let engine = TemporalEngine::default();
    for shard_id in [1, 2] {
        assert!(
            engine
                .load_shard_with(LoadShardRequest {
                    shard_id,
                    load_version: 1,
                    local_node_id: Some(1),
                    shard_uri: format!("local://feature_table/{shard_id}"),
                    start_routing_bucket: 0,
                    end_routing_bucket: u32::MAX,
                    readonly: false,
                    table_name: "feature_table".to_string(),
                })
                .status
                .ok
        );
        engine.set_config(SetConfigRequest {
            shard_id,
            config: Config {
                version: 2,
                table_write_qps: Some(1),
                ..Config::default()
            },
        });
    }
    wait_for_fresh_admission_second();

    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "first".to_string(),
                    value: b"x".to_vec(),
                },
            })
            .status
            .ok
    );
    let rejected = engine.execute(ExecuteRequest {
        shard_id: 2,
        command: Command::StringSet {
            key: "second".to_string(),
            value: b"y".to_vec(),
        },
    });
    assert_eq!(rejected.status.code, "admission_rejected");
    assert_eq!(rejected.status.message, "table_write_qps limit exceeded");
}

#[test]
fn a_batch_keeps_the_table_name_when_table_admission_is_active() {
    let engine = TemporalEngine::default();
    assert!(
        engine
            .load_shard_with(LoadShardRequest {
                shard_id: 1,
                load_version: 1,
                local_node_id: Some(1),
                shard_uri: "local://feature_table/1".to_string(),
                start_routing_bucket: 0,
                end_routing_bucket: u32::MAX,
                readonly: false,
                table_name: "feature_table".to_string(),
            })
            .status
            .ok
    );
    engine.set_config(SetConfigRequest {
        shard_id: 1,
        config: Config {
            version: 2,
            table_write_qps: Some(1),
            ..Config::default()
        },
    });
    wait_for_fresh_admission_second();

    let response = engine.batch_execute(BatchExecuteRequest {
        shard_id: 1,
        commands: vec![
            Command::StringSet {
                key: "first".to_string(),
                value: b"x".to_vec(),
            },
            Command::StringSet {
                key: "second".to_string(),
                value: b"y".to_vec(),
            },
        ],
    });
    assert!(response.status.ok, "batch failed: {:?}", response.status);
    assert_eq!(response.responses.len(), 2);
    assert!(response.responses[0].status.ok);
    assert_eq!(response.responses[1].status.code, "admission_rejected");
    assert_eq!(
        response.responses[1].status.message,
        "table_write_qps limit exceeded"
    );
}

#[test]
fn tenant_read_qps_config_is_shared_across_tables() {
    let engine = TemporalEngine::default();
    for (shard_id, table_name, key) in [(1, "feature_table", "k1"), (2, "control_state_table", "k2")] {
        assert!(
            engine
                .load_shard_with(LoadShardRequest {
                    shard_id,
                    load_version: 1,
                    local_node_id: Some(1),
                    shard_uri: format!("local://{table_name}/{shard_id}"),
                    start_routing_bucket: 0,
                    end_routing_bucket: u32::MAX,
                    readonly: false,
                    table_name: table_name.to_string(),
                })
                .status
                .ok
        );
        assert!(
            engine
                .execute(ExecuteRequest {
                    shard_id,
                    command: Command::StringSet {
                        key: key.to_string(),
                        value: b"value".to_vec(),
                    },
                })
                .status
                .ok
        );
        engine.set_config(SetConfigRequest {
            shard_id,
            config: Config {
                version: 2,
                tenant_name: Some("tenant-a".to_string()),
                tenant_read_qps: Some(1),
                ..Config::default()
            },
        });
    }
    wait_for_fresh_admission_second();

    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: "k1".to_string(),
                },
            })
            .status
            .ok
    );
    let rejected = engine.execute(ExecuteRequest {
        shard_id: 2,
        command: Command::StringGet {
            key: "k2".to_string(),
        },
    });
    assert_eq!(rejected.status.code, "admission_rejected");
    assert_eq!(rejected.status.message, "tenant_read_qps limit exceeded");
}

#[test]
fn stats_include_style_partition_and_object_manager_accounting() {
    let engine = TemporalEngine::default();
    assert!(
        engine
            .load_shard_with(LoadShardRequest {
                shard_id: 9,
                load_version: 77,
                local_node_id: Some(3),
                shard_uri: "local://table/shard-9".to_string(),
                start_routing_bucket: 10,
                end_routing_bucket: 20,
                readonly: false,
                table_name: "feature_table".to_string(),
            })
            .status
            .ok
    );
    for command in [
        Command::StringSet {
            key: "string-key".to_string(),
            value: b"v".to_vec(),
        },
        Command::HashSet {
            key: "hash-key".to_string(),
            field: "a".to_string(),
            value: b"1".to_vec(),
        },
        Command::HashSet {
            key: "hash-key".to_string(),
            field: "b".to_string(),
            value: b"2".to_vec(),
        },
        Command::SetAdd {
            key: "set-key".to_string(),
            member: b"m1".to_vec(),
        },
        Command::SetAdd {
            key: "set-key".to_string(),
            member: b"m2".to_vec(),
        },
        Command::FeatureAppend {
            key: "feature-key".to_string(),
            points: vec![
                FeaturePoint {
                    timestamp_ms: 1,
                    value: b"f1".to_vec(),
                },
                FeaturePoint {
                    timestamp_ms: 2,
                    value: b"f2".to_vec(),
                },
            ],
        },
        Command::SequenceAdd {
            key: "sequence-key".to_string(),
            rows: vec![
                SequenceFeatureRow {
                    timestamp_ms: 10,
                    gid: 1,
                    action_type: 2,
                    duration: 3,
                    author_id: 4,
                },
                SequenceFeatureRow {
                    timestamp_ms: 20,
                    gid: 5,
                    action_type: 6,
                    duration: 7,
                    author_id: 8,
                },
            ],
        },
        Command::ControlStateSet {
            family: ControlStateFamily::Distinct,
            key: "control_state-key".to_string(),
            timestamp_ms: 40,
            amount: 5,
        },
    ] {
        assert!(
            engine
                .execute(ExecuteRequest {
                    shard_id: 9,
                    command,
                })
                .status
                .ok
        );
    }

    let stats = engine.get_stats(9).stats.unwrap();
    assert_eq!(stats.total_records, 6);
    assert_eq!(stats.object_manager.object_count, 6);
    assert_eq!(stats.object_manager.block_ref_count, 9);
    assert_eq!(stats.object_manager.dirty_object_count, 6);
    assert!(stats.object_manager.dirty_bucket_count > 0);
    assert!(stats.object_manager.dirty_bucket_count <= 6);
    assert_eq!(stats.object_manager.routing_bucket_count, 11);
    assert_eq!(stats.shard_stat_info.table_name, "feature_table");
    assert_eq!(stats.shard_stat_info.shard_uri, "local://table/shard-9");
    assert_eq!(stats.shard_stat_info.start_routing_bucket, 10);
    assert_eq!(stats.shard_stat_info.end_routing_bucket, 20);
    assert_eq!(stats.shard_stat_info.object_manager, stats.object_manager);
    assert!(stats.block_store_slabs.active_slabs >= 1);
    assert!(stats.block_store_slabs.active_physical_bytes > 0);
    assert_eq!(
        stats.block_store_slabs.live_physical_bytes,
        stats.block_store_slabs.active_physical_bytes
            + stats.block_store_slabs.sealed_physical_bytes
    );
}

#[test]
fn prometheus_metrics_include_records_cache_block_and_wal() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "k".to_string(),
            value: b"v".to_vec(),
        },
    });
    let _ = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet {
            key: "k".to_string(),
        },
    });
    engine.block_store().roll_slab().unwrap();

    let metrics = engine.prometheus_metrics();
    assert!(metrics.contains("temporalstore_shard_records{shard_id=\"1\",kind=\"string\"} 1"));
    assert!(metrics.contains("temporalstore_cache_operations_total"));
    assert!(metrics.contains(
        "temporalstore_cache_operations_total{shard_id=\"1\",kind=\"memory_evictions\"}"
    ));
    assert!(metrics.contains("temporalstore_block_store_operations_total"));
    assert!(metrics
        .contains("temporalstore_block_store_slab_count{shard_id=\"1\",state=\"sealed\"} 1"));
    assert!(
        metrics.contains("temporalstore_block_store_slab_bytes{shard_id=\"1\",kind=\"live\"}")
    );
    assert!(metrics
        .contains("temporalstore_block_store_slab_bytes{shard_id=\"1\",kind=\"total_known\"}"));
    assert!(metrics.contains(
        "temporalstore_block_store_slab_oldest_unix_ms{shard_id=\"1\",scope=\"known\"}"
    ));
    assert!(metrics.contains(
        "temporalstore_block_store_slab_oldest_unix_ms{shard_id=\"1\",scope=\"live\"}"
    ));
    assert!(metrics.contains(
        "temporalstore_block_store_slab_oldest_age_ms{shard_id=\"1\",scope=\"known\"}"
    ));
    assert!(metrics
        .contains("temporalstore_block_store_slab_oldest_age_ms{shard_id=\"1\",scope=\"live\"}"));
    assert!(metrics.contains("temporalstore_wal_records_total{shard_id=\"1\"} 1"));
    assert!(metrics.contains("temporalstore_wal_records_total{shard_id=\"1\"} 1"));
    assert!(metrics.contains("temporalstore_object_manager_objects{shard_id=\"1\"} 1"));
    assert!(metrics.contains("temporalstore_object_manager_block_refs{shard_id=\"1\"} 1"));
    assert!(metrics.contains("temporalstore_object_manager_dirty_objects{shard_id=\"1\"} 1"));
    assert!(metrics.contains("temporalstore_storage_bucket_block_refs{shard_id=\"1\""));
    assert!(metrics.contains("temporalstore_storage_bucket_bytes{shard_id=\"1\""));
    assert!(metrics.contains("temporalstore_storage_bucket_dirty_objects{shard_id=\"1\""));
    assert!(metrics.contains("temporalstore_partition_routing_buckets{shard_id=\"1\"} 4294967295"));
}

/// A scrape must not list the whole shard again while the last scrape's listing is fresh.
///
/// Listing the per-bucket summaries walks every live block of the shard under the engine read
/// guard, and every writer waits that out. Measured on a 1M-key fill with `/metrics` polled every
/// 2 s: listings took 53% of the run and 220 of the 239 seconds in which no write was
/// acknowledged overlapped one. Both directions are pinned, so neither a cache that is never hit
/// nor one that is never refreshed can pass: within the age the listing is the SAME one (and
/// does not show a later write), past it the listing is rebuilt and does.
#[test]
fn a_scrape_reuses_a_fresh_bucket_listing_and_rebuilds_a_stale_one() {
    use std::sync::Arc;
    use std::time::Duration;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let set = |key: &str| {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: key.to_string(),
                value: b"v".to_vec(),
            },
        });
    };
    let block_refs = |summaries: &Vec<BucketStorageSummary>| {
        summaries.iter().map(|s| s.block_ref_count).sum::<u64>()
    };
    set("first");

    let hour = Duration::from_secs(3600);
    let first = engine.scrape_bucket_storage_summaries(1, hour);
    set("second");
    let reused = engine.scrape_bucket_storage_summaries(1, hour);
    assert!(
        Arc::ptr_eq(&first, &reused),
        "a scrape inside the age listed the shard again"
    );
    assert_eq!(
        block_refs(&reused),
        block_refs(&first),
        "the reused listing was meant to be the older one"
    );

    let rebuilt = engine.scrape_bucket_storage_summaries(1, Duration::ZERO);
    assert!(
        !Arc::ptr_eq(&first, &rebuilt),
        "a scrape past the age kept serving the old listing"
    );
    assert!(
        block_refs(&rebuilt) > block_refs(&first),
        "the rebuilt listing does not show the write made after the first one"
    );
}

/// The exported label beside a `..._bucket_...` metric must be spelled `bucket`.
///
/// It was spelled `slot` while all four metric names already said bucket, so a query written from
/// the metric name -- `temporalstore_storage_bucket_bytes{bucket="3"}` -- returned nothing, and had
/// to be written `{slot="3"}`, which nothing in the name suggested.
///
/// Pinned here because NOTHING pinned it before, which is how it drifted: the gateway reads only
/// the `kind` label, the shipped dashboard selects by metric name with no label filter, and the
/// assertions in the test above match on `shard_id`, which is the FIRST label. So neither the
/// original drift nor its correction could fail a test.
#[test]
fn the_bucket_metrics_emit_a_bucket_label_and_never_a_slot_one() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "k".to_string(),
            value: b"v".to_vec(),
        },
    });
    let _ = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet {
            key: "k".to_string(),
        },
    });
    engine.block_store().roll_slab().unwrap();
    let metrics = engine.prometheus_metrics();

    // Every series whose NAME says bucket carries a label KEY that says bucket.
    for name in [
        "temporalstore_storage_bucket_block_refs",
        "temporalstore_storage_bucket_bytes",
        "temporalstore_storage_bucket_dirty_objects",
    ] {
        let needle = format!("{name}{{shard_id=\"1\",bucket=\"");
        assert!(
            metrics.contains(&needle),
            "{name} must spell its routing-bucket label `bucket`; emitted:\n{}",
            metrics
                .lines()
                .filter(|line| line.starts_with(name))
                .collect::<Vec<_>>()
                .join("\n")
        );
    }

    // The control, and it is what makes the three assertions above mean anything: `bucket` being
    // present would not prove `slot` had gone, because both could be emitted. Deliberately global
    // rather than per-series -- no exported metric may spell a routing bucket `slot`.
    assert!(
        !metrics.contains("slot=\""),
        "the exported surface still spells a label `slot`:\n{}",
        metrics
            .lines()
            .filter(|line| line.contains("slot=\""))
            .collect::<Vec<_>>()
            .join("\n")
    );

    // And the value is still read from the routing bucket rather than from whatever was nearest:
    // a rename that kept the key and changed the source would satisfy everything above.
    let line = metrics
        .lines()
        .find(|line| line.starts_with("temporalstore_storage_bucket_block_refs"))
        .expect("the block-refs series is emitted");
    let value = line
        .split("bucket=\"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .expect("the bucket label carries a value");
    assert!(
        value.parse::<u32>().is_ok(),
        "the bucket label must carry a routing bucket number, got {value:?} in {line:?}"
    );
}

#[test]
fn bucket_storage_summaries_track_live_refs_dirty_buckets_and_manifest_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard_with(LoadShardRequest {
        shard_id: 1,
        load_version: 0,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 10,
        end_routing_bucket: 12,
        readonly: false,
        table_name: String::new(),
    });
    for key in ["alpha", "beta", "gamma"] {
        assert!(
            engine
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: key.to_string(),
                        value: key.as_bytes().to_vec(),
                    },
                })
                .status
                .ok
        );
    }

    let summaries = engine.bucket_storage_summaries(1);
    assert!(!summaries.is_empty());
    assert_eq!(
        summaries
            .iter()
            .map(|summary| summary.block_ref_count)
            .sum::<u64>(),
        3
    );
    assert_eq!(
        summaries
            .iter()
            .map(|summary| summary.dirty_object_count)
            .sum::<u64>(),
        3
    );
    let dirty_bucket = summaries
        .iter()
        .find(|summary| summary.dirty_object_count > 0)
        .unwrap()
        .routing_bucket;
    let manifest = engine
        .create_bucket_dump_manifest(1, [dirty_bucket])
        .expect("slot dump manifest should persist");
    engine.validate_bucket_dump_manifest(&manifest).unwrap();
    // create_bucket_dump_manifest returns an in-memory manifest but no longer writes one to the
    // index dir; the summaries read below take last_dump_sequence from the manifest ON DISK, so
    // the manifest must be landed there explicitly.
    engine
        .store_bucket_dump_manifest(&manifest)
        .expect("manifest should land in the index dir");
    let summaries = engine.bucket_storage_summaries(1);
    assert!(summaries
        .iter()
        .filter(|summary| summary.routing_bucket == dirty_bucket)
        .all(|summary| summary.last_dump_sequence == manifest.index_log_sequence));
}

#[test]
fn rebuild_bucket_block_ownership_preserves_dirty_watermarks() {
    // rebuild clears + rebuilds bucket_map from the model maps; it must carry over the durable
    // per-bucket dirty_generation. Rebuilding it from BucketNode::default() (as manifest-install
    // / promote do) zeroed the watermark, making a restored shard mismatch its own dump-manifest
    // generation and forcing unnecessary re-dumps.
    //
    // ONE watermark, where this checked two. `last_dump_sequence` no longer exists on the node --
    // it was read into two reports and nothing else, and the report takes it from the newest dump
    // manifest. There is nothing left for the rebuild to carry over, and
    // `the_summary_last_dump_sequence_comes_from_the_manifest_not_from_the_node` is what holds
    // that the surviving figure is the manifest's.
    // THE BUCKET IS DERIVED FROM THE KEY, not chosen. This fixture used to file the block under
    // bucket 3 by writing `Some(3)` into the ADDRESS and letting the rebuild read it back; the rebuild
    // derives from the object key over the range it is handed now, so a hand-picked bucket id names a
    // bucket the rebuild will not produce. Deriving here asserts the same property -- a watermark
    // survives the rebuild -- against the filing the rebuild actually performs.
    let mut shard = ShardState::default();
    let derived_bucket = crate::engine::hashing::bucket_for_object("k", 0, u32::MAX);
    shard.set_string_address(
        "k".into(), &ElementEntry::from_parts(1, 0, 4, Some(1), Some(30)),
    );
    shard.bucket_index.bucket_map.insert(
        derived_bucket,
        BucketNode {
            routing_bucket: derived_bucket,
            flags: BucketFlags::default().with(BucketFlags::META_LOADED, true),
            dirty_generation: 7,
            ..BucketNode::default()
        },
    );
    rebuild_bucket_block_ownership(1, &mut shard, 0, u32::MAX);
    let bucket = shard
        .bucket_index
        .bucket_map
        .get(&derived_bucket)
        .expect("the bucket the key routes to should be rebuilt from the string block");
    assert!(!bucket.block_index.is_empty(), "the block should be re-indexed");
    assert_eq!(
        bucket.dirty_generation, 7,
        "dirty_generation must survive the rebuild"
    );
}

// shared-corpus: storage_dump_load_recovery
#[test]
fn bucket_block_ownership_is_first_class_and_survives_reload() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard_with(LoadShardRequest {
        shard_id: 1,
        load_version: 0,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 10,
        end_routing_bucket: 12,
        readonly: false,
        table_name: String::new(),
    });
    for field in ["field-a", "field-b"] {
        assert!(
            engine
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::HashSet {
                        key: "hash-key".to_string(),
                        field: field.to_string(),
                        value: field.as_bytes().to_vec(),
                    },
                })
                .status
                .ok
        );
    }

    let physical_before_reload = engine.storage_physical_index_report(1);
    assert!(physical_before_reload.bucket_index_authority);
    assert_eq!(physical_before_reload.block_index_count, 2);
    assert_eq!(physical_before_reload.dirty_bucket_count, 1);
    assert_eq!(physical_before_reload.missing_object_id_count, 0);
    assert_eq!(physical_before_reload.missing_routing_bucket_count, 0);
    assert!(physical_before_reload.bucket_nodes.iter().any(|bucket| {
        bucket.block_ref_count == 2
            // ONE OBJECT, TWO BLOCKS. This pinned `object_count == 2` -- two hash fields of one
            // key were two OBJECTS, because the id folded the element name in. They are two
            // ELEMENTS of one object now, so `object_index` holds one row and the pair
            // (2 blocks, 1 object) is what `classify_bucket_layout` calls `MultiBlockObject`.
            // The block count beside it is left at 2 deliberately: it is what says the
            // collapse is of the IDENTITY and not of the blocks.
            && bucket.object_count == 1
            && bucket.dirty_generation >= 2
            && bucket.block_indexes.iter().all(|block| {
                block.model_id == "hash" && block.dirty && !block.deleted && !block.log_backed
            })
    }));
    assert_eq!(
        engine
            .bucket_storage_summaries(1)
            .iter()
            .map(|summary| summary.object_count)
            .sum::<u64>(),
        // ONE, not two: `object_count` is `bucket.object_index.object_count()` and the two hash
        // fields of this key are two ELEMENTS of one object since the element name left
        // the identity.
        1
    );
    let ownership = engine.bucket_object_block_ownership_report(1);
    assert!(ownership.first_class_index_present);
    assert!(!ownership.derived_from_model_maps);
    assert_eq!(ownership.block_ref_count, 2);
    assert_eq!(ownership.missing_owner_block_ref_count, 0);
    assert_eq!(ownership.owner_mismatch_block_ref_count, 0);
    let physical = engine.storage_physical_index_report(1);
    assert!(physical.bucket_index_authority);
    assert_eq!(physical.block_index_count, 2);
    assert_eq!(physical.dirty_bucket_count, 1);

    engine.unload_shard(1);
    engine.load_shard_with(LoadShardRequest {
        shard_id: 1,
        load_version: 1,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 10,
        end_routing_bucket: 12,
        readonly: false,
        table_name: String::new(),
    });
    let physical_after_reload = engine.storage_physical_index_report(1);
    assert!(physical_after_reload.bucket_index_authority);
    assert_eq!(physical_after_reload.block_index_count, 2);
    assert_eq!(physical_after_reload.dirty_bucket_count, 0);
    assert!(physical_after_reload
    // AND THE COLLAPSED IDENTITY SURVIVES THE RELOAD: still two blocks, still one object.
        .bucket_nodes
        .iter()
        .any(|bucket| bucket.block_ref_count == 2 && bucket.object_count == 1));
    let reloaded_ownership = engine.bucket_object_block_ownership_report(1);
    assert!(reloaded_ownership.first_class_index_present);
    assert!(!reloaded_ownership.derived_from_model_maps);
    assert_eq!(reloaded_ownership.block_ref_count, 2);
    assert_eq!(reloaded_ownership.missing_owner_block_ref_count, 0);
    assert_eq!(reloaded_ownership.owner_mismatch_block_ref_count, 0);
    let reloaded_physical = engine.storage_physical_index_report(1);
    assert!(reloaded_physical.bucket_index_authority);
    assert_eq!(reloaded_physical.block_index_count, 2);
}

// shared-corpus: storage_dump_load_recovery
#[test]
fn bucket_index_is_authoritative_when_secondary_views_are_missing() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "slot-authority".to_string(),
                    value: b"slot-value".to_vec(),
                },
            })
            .status
            .ok
    );

    {
        engine.shards.with_state_mut(1, |state| {
            let shard = state.expect("shard loaded");
            assert!(!shard.bucket_index.bucket_map.is_empty());
            // THE THIRD FIXTURE OF THE SAME SHAPE, and the only one of the three that was red before
            // the fold's ref loss was found rather than because of it. `hashes` and `sets` keep their
            // refs in the LOOKUP -- they have no `ObjectSlot` rows -- so clearing those two drops
            // nothing, and it is the strings clear alone that un-names this object's blocks.
            let surrendered = clear_string_rows_keeping_their_blocks_named(shard);
            assert!(
                surrendered > 0,
                "denominator: no string row carried refs, so clearing the rows is not the missing secondary view this test means to simulate"
            );
            shard.bucket_index.hashes.clear_for_test();
            shard.bucket_index.sets.clear_for_test();
        })
    }

    let exists = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::CommonExists {
            key: "slot-authority".to_string(),
        },
    });
    assert!(exists.status.ok);
    assert_eq!(exists.response, CommandResponse::Integer { value: 1 });

    let get = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet {
            key: "slot-authority".to_string(),
        },
    });
    assert!(get.status.ok);
    assert_eq!(
        get.response,
        CommandResponse::Bytes {
            value: Some(b"slot-value".to_vec())
        }
    );
}

// shared-corpus: storage_recovery_reconciles_bucket_index_to_model_views
#[test]
fn storage_recovery_uses_bucket_index_not_stale_secondary_model_maps() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "slot-authority".to_string(),
                    value: b"authoritative".to_vec(),
                },
            })
            .status
            .ok
    );

    {
        engine.shards.with_state_mut(1, |state| {
            let shard = state.expect("shard loaded");
            assert!(!shard.bucket_index.bucket_map.is_empty());
            let stale = shard
                .strings_mut()
                .get_mut("slot-authority")
                .expect("secondary string view");
            // The object id used to be planted here too. An address holds none, so what makes this
            // address STALE is the slab coordinates below -- which is the whole of what a reader reads
            // off it.
            // The routing bucket used to be planted here too. An address does not hold one, so what
            // made this address STALE is now the object id and the slab coordinates below -- which is
            // the whole of what a reader reads off it.
            // The slab id is half of one packed word now, so it is planted by rebuilding the address
            // through the checked constructor rather than by assigning a field. Every other part is
            // carried across unchanged, which is what makes this a STALE address and not a new one.
            // THROUGH THE SETTER, because the row is a slot: `set_address` rewrites the block words
            // and leaves the deadline, the model id and the dirty bit alone, which is what makes this
            // a stale ADDRESS rather than a replaced row.
            let planted = ElementEntry::from_parts(
                stale.block_slab_id().wrapping_add(999),
                stale.offset(),
                stale.length(),
                stale.block_id(),
                None,
            );
            stale.set_address(&planted);
        })
    }

    let recovery = engine.storage_recovery_report(1);
    assert_eq!(recovery.total_block_refs, 1);
    assert_eq!(recovery.readable_block_refs, 1);
    assert!(recovery.all_live_blocks_readable);
    assert!(recovery.owner_mismatch_block_refs.is_empty());
    assert_eq!(recovery.missing_owner_block_refs, 0);
    assert_eq!(recovery.object_lifecycle.owner_mismatch_block_refs, 0);
    assert_eq!(recovery.slab_integrity.owner_mismatch_block_ref_count, 0);
    assert!(recovery.slab_integrity.integrity_ok);
}

// shared-corpus: storage_dump_load_recovery
#[test]
fn legacy_model_maps_are_promoted_to_bucket_index_authority() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    assert!(
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "legacy-map".to_string(),
                    value: b"promoted".to_vec(),
                },
            })
            .status
            .ok
    );

    {
        engine.shards.with_state_mut(1, |state| {
            let shard = state.expect("shard loaded");
            assert!(!shard.strings().is_empty());
            shard.bucket_index.bucket_map.clear();
            shard.promote_scan_done = true;
        })
    }

    let get = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet {
            key: "legacy-map".to_string(),
        },
    });
    assert!(get.status.ok);
    assert_eq!(
        get.response,
        CommandResponse::Bytes {
            value: Some(b"promoted".to_vec())
        }
    );
    let physical = engine.storage_physical_index_report(1);
    assert!(physical.bucket_index_authority);
    assert_eq!(physical.block_index_count, 1);
    assert_eq!(physical.missing_object_id_count, 0);
    assert_eq!(physical.missing_routing_bucket_count, 0);
}

// shared-corpus: storage_cold_read_page_address_fallback
#[test]
fn cold_read_uses_bucket_block_address_after_cache_and_model_maps_are_cleared() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    assert!(
        engine
            .execute_durable(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "cold-slot-read".to_string(),
                    value: b"from-disk".to_vec(),
                },
            })
            .status
            .ok
    );

    {
        engine.shards.with_state_mut(1, |state| {
            let shard = state.expect("shard loaded");
            assert!(!shard.bucket_index.bucket_map.is_empty());
            let surrendered = clear_string_rows_keeping_their_blocks_named(shard);
            assert!(
                surrendered > 0,
                "denominator: no string row carried refs, so clearing the rows is not the eviction this test means to simulate"
            );
        })
    }
    let _ = engine
        .cache()
        .invalidate(&CacheKey::string(1, "cold-slot-read"));
    engine.cache().clear_memory_for_test();
    let block_reads_before = engine.block_store().stats().reads;

    let get = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet {
            key: "cold-slot-read".to_string(),
        },
    });
    assert!(get.status.ok);
    assert_eq!(
        get.response,
        CommandResponse::Bytes {
            value: Some(b"from-disk".to_vec())
        }
    );
    assert!(engine.block_store().stats().reads > block_reads_before);
    let length = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringLen { key: "cold-slot-read".to_string() },
    });
    assert!(length.status.ok);
    assert_eq!(length.response, CommandResponse::Integer { value: 9 });
    let range = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGetRange { key: "cold-slot-read".to_string(), start: 5, end: 8 },
    });
    assert!(range.status.ok);
    assert_eq!(range.response, CommandResponse::Bytes { value: Some(b"disk".to_vec()) });
}

// shared-corpus: storage_recovery_reconciles_bucket_index_to_model_views
#[test]
fn recovery_reconciles_model_views_from_bucket_index_authority() {
    let dir = tempfile::tempdir().unwrap();
    let cache_dir = dir.path().join("cache");
    let block_dir = dir.path().join("blocks");
    let index_dir = dir.path().join("indexes");
    let engine = TemporalEngine::with_local_dirs(1024, &cache_dir, &block_dir, &index_dir);
    engine.load_shard(1);
    assert!(
        engine
            .execute_durable(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "recover-slot-view".to_string(),
                    value: b"view".to_vec(),
                },
            })
            .status
            .ok
    );
    engine.unload_shard(1);

    // Empty the string map and put it back through the same encoder that wrote it. Injecting the
    // fault as JSON text quietly required the index to BE JSON, which is not what this test is
    // about -- it is about recovery rebuilding the strings from the bucket index.
    let index_path = index_dir.join("shard-1.index.json");
    let mut damaged =
        crate::engine::decode_index_bytes(&std::fs::read(&index_path).expect("index file"))
            .expect("served index decodes");
    let surrendered = clear_string_rows_keeping_their_blocks_named(&mut damaged);
    assert!(
        surrendered > 0,
        "denominator: no string row carried refs, so this fixture is not injecting the damage it describes and would pass however the clear is written"
    );
    std::fs::write(&index_path, crate::engine::encode_index_bytes(&damaged)).unwrap();

    let recovered = TemporalEngine::with_local_dirs(1024, &cache_dir, &block_dir, &index_dir);
    recovered.load_shard(1);
    {
        recovered.shards.with_state(1, |state| {
            let shard = state.expect("recovered shard");
            assert!(shard.strings().contains_key("recover-slot-view"));
        })
    }
    let get = recovered.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet {
            key: "recover-slot-view".to_string(),
        },
    });
    assert_eq!(
        get.response,
        CommandResponse::Bytes {
            value: Some(b"view".to_vec())
        }
    );
}

// shared-corpus: storage_object_page_bucket_parity_surfaces storage_bucket_layout_transitions;
#[test]
fn bucket_store_reports_all_layout_states_and_runtime_flags() {
    let mut shard = ShardState::default();
    shard.bucket_index.bucket_map.insert(
        1,
        BucketNode {
            routing_bucket: 1,
            flags: BucketFlags::default().with(BucketFlags::META_LOADED, true),
            ..BucketNode::default()
        },
    );
    shard.bucket_index.bucket_map.insert(
        2,
        BucketNode {
            routing_bucket: 2,
            layout: BucketLayoutState::SingleObject,
            flags: BucketFlags::default().with(BucketFlags::DIRTY, true).with(BucketFlags::DELETED, true).with(BucketFlags::META_LOADED, true).with(BucketFlags::IN_MEMORY, false),
            ttl_ms: BucketTtl::from_ms(Some(5_000)),
            dirty_generation: 7,
            object_index: [20].into_iter().collect(),
            ..BucketNode::default()
        },
    );
    shard.bucket_index.bucket_map.insert(
        3,
        BucketNode {
            routing_bucket: 3,
            layout: BucketLayoutState::SingleBlockObject,
            flags: BucketFlags::default().with(BucketFlags::META_LOADED, true).with(BucketFlags::IN_MEMORY, true),
            object_index: [30].into_iter().collect(),
            // KEYED BY THE IDENTITY WRITTEN BESIDE THE BLOCK. These literals used to carry a
            // stored map key that was then THROWN AWAY and replaced by the block's own copy of
            // the object key -- so the string said one thing and the index was keyed by another.
            // The object key is simply stated once now, in the position the index is keyed by.
            block_index: [(
                std::sync::Arc::<str>::from("k"),
                BlockIndex::new(crate::engine::storage_bucket_internals::StoredModelKind::String, ElementEntry::from_parts(1, 0, 4, Some(1), Some(30)), false, false),
            )]
            .into_iter()
            .collect(),
            ..BucketNode::default()
        },
    );
    shard.bucket_index.bucket_map.insert(
        4,
        BucketNode {
            routing_bucket: 4,
            layout: BucketLayoutState::MultiBlockObject,
            flags: BucketFlags::default().with(BucketFlags::META_LOADED, true).with(BucketFlags::LOADING, true).with(BucketFlags::IN_MEMORY, true),
            object_index: [40].into_iter().collect(),
            block_index: [
                (
                    std::sync::Arc::<str>::from("feature-key"),
                    BlockIndex::new(crate::engine::storage_bucket_internals::StoredModelKind::Feature, ElementEntry::from_parts(2, 0, 4, Some(2), Some(40)), false, false),
                ),
                (
                    std::sync::Arc::<str>::from("feature-key"),
                    BlockIndex::new(crate::engine::storage_bucket_internals::StoredModelKind::Feature, ElementEntry::from_parts(2, 4, 4, Some(3), Some(40)), false, false),
                ),
            ]
            .into_iter()
            .collect(),
            ..BucketNode::default()
        },
    );
    shard.bucket_index.bucket_map.insert(
        5,
        BucketNode {
            routing_bucket: 5,
            layout: BucketLayoutState::MultiObject,
            flags: BucketFlags::default().with(BucketFlags::META_LOADED, true).with(BucketFlags::IN_MEMORY, true),
            object_index: [50, 51].into_iter().collect(),
            block_index: [
                (
                    std::sync::Arc::<str>::from("hash-key"),
                    BlockIndex::new(crate::engine::storage_bucket_internals::StoredModelKind::Hash, ElementEntry::from_parts(3, 0, 1, Some(4), Some(50)), false, false),
                ),
                (
                    std::sync::Arc::<str>::from("hash-key"),
                    BlockIndex::new(crate::engine::storage_bucket_internals::StoredModelKind::Hash, ElementEntry::from_parts(3, 1, 1, Some(5), Some(51)), false, false),
                ),
            ]
            .into_iter()
            .collect(),
            ..BucketNode::default()
        },
    );

    let report = bucket_store::runtime_report(&shard);
    assert_eq!(report.empty_buckets, 1);
    assert_eq!(report.single_object_buckets, 1);
    assert_eq!(report.single_block_object_buckets, 1);
    assert_eq!(report.multi_block_object_buckets, 1);
    assert_eq!(report.multi_object_buckets, 1);
    assert_eq!(report.deleted_bucket_count, 1);
    assert_eq!(report.loading_bucket_count, 1);
    assert_eq!(report.ttl_bucket_count, 1);
    assert_eq!(report.in_memory_bucket_count, 3);
    assert_eq!(report.max_dirty_generation, 7);
}

#[test]
fn control_state_set_and_get_with_options_buckets_by_precision() {
    // HSETANDGET conformance: precision floors the write into a single bucket, and
    // the atomic increment-then-read returns the post-increment windowed aggregate.
    //
    // Day buckets are cut on the server's LOCAL clock, but this test's window is a UTC
    // midnight: plant UTC-epoch cutting so the write lands in the window regardless of the
    // runner's own timezone.
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            CUT_IN_UTC_FOR_PLANT.with(|cell| cell.set(false));
        }
    }
    let _reset = Reset;
    CUT_IN_UTC_FOR_PLANT.with(|cell| cell.set(true));
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let day = 1_784_851_200_000u64;
    let precision = 86_400_000u64; // one-day buckets
    let mut last = 0;
    for ts in [day + 10, day + 5_000, day + 86_000_000] {
        last = match engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ControlStateSetAndGetWithOptions {
                    family: ControlStateFamily::Counter,
                    key: "cap:u1:c1".to_string(),
                    timestamp_ms: ts,
                    amount: 1,
                    start_ms: day,
                    end_ms: day + precision - 1,
                    aggregator: "sum".to_string(),
                    precision_ms: Some(precision),
                    ttl_ms: Some(precision),
                    uuid: None,
                },
            })
            .response
        {
            CommandResponse::Integer { value } => value,
            other => panic!("expected Integer, got {other:?}"),
        };
    }
    // Three increments in the same day window -> count 3, all folded into one bucket.
    assert_eq!(last, 3);
    let series_buckets = engine
        .execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ControlStateDetail {
                key: "control_state:h:cap:u1:c1".to_string(),
                start_ms: 0,
                end_ms: u64::MAX,
                count: None,
            },
        })
        .response;
    match series_buckets {
        CommandResponse::FeaturePoints { points } => assert_eq!(points.len(), 1),
        other => panic!("expected FeaturePoints, got {other:?}"),
    }
}

#[test]
fn control_state_set_and_get_with_options_is_idempotent_on_uuid_replay() {
    // At-least-once queue replay: the same uuid within the dedup window must not
    // double-count, and must return the current windowed aggregate unchanged.
    //
    // Day buckets are cut on the server's LOCAL clock, but this test's window is a UTC
    // midnight: plant UTC-epoch cutting so the write lands in the window regardless of the
    // runner's own timezone.
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            CUT_IN_UTC_FOR_PLANT.with(|cell| cell.set(false));
        }
    }
    let _reset = Reset;
    CUT_IN_UTC_FOR_PLANT.with(|cell| cell.set(true));
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let day = 1_784_851_200_000u64;
    let call = |uuid: &str| {
        match engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ControlStateSetAndGetWithOptions {
                    family: ControlStateFamily::Counter,
                    key: "quota:t1".to_string(),
                    timestamp_ms: day + 1,
                    amount: 1,
                    start_ms: day,
                    end_ms: day + 86_400_000,
                    aggregator: "sum".to_string(),
                    precision_ms: Some(86_400_000),
                    ttl_ms: None,
                    uuid: Some(uuid.to_string()),
                },
            })
            .response
        {
            CommandResponse::Integer { value } => value,
            other => panic!("expected Integer, got {other:?}"),
        }
    };
    assert_eq!(call("evt-1"), 1); // first delivery
    assert_eq!(call("evt-1"), 1); // duplicate replay -> no double count
    assert_eq!(call("evt-1"), 1); // still deduped
    assert_eq!(call("evt-2"), 2); // distinct event increments
    assert_eq!(call("evt-2"), 2); // its replay deduped
}

// shared-corpus: storage_object_page_bucket_parity_surfaces storage_object_hot_cold_reload;

// shared-corpus: storage_object_manager_bucketstore_runtime_authority;
/// The layout label of a bucket holding NO resident blocks, asked once per object-count half.
///
/// A released bucket is exactly this shape: release_bucket_blocks empties block_index and keeps
/// object_index, then relabels with a block count of zero. The one-object half answered
/// single_object; the two-or-more half answered empty -- the same label a bucket holding
/// nothing gets, and the label a never-classified bucket defaults to. So a released bucket
/// carrying seven objects was indistinguishable, in every report that reads this field, from a
/// bucket carrying none.
///
/// The halves are asserted separately because a combined count hid it: summing "labelled
/// correctly" over both halves reads high, since the one-object half was always right.
#[test]
fn bucket_layout_label_without_blocks_answers_the_object_count_on_both_halves() {
    // Denominator first: an empty sweep over either half would make every assertion below
    // vacuous, and both halves must be non-empty for the comparison between them to mean
    // anything.
    let single_object_half: Vec<usize> = vec![1];
    let many_object_half: Vec<usize> = (2..=8).collect();
    assert_eq!(
        single_object_half.len(),
        1,
        "the one-object half must hold exactly the one case it names"
    );
    assert_eq!(
        many_object_half.len(),
        7,
        "the two-or-more half must be non-empty, or its assertions say nothing"
    );

    // HALF ONE: a single object, no resident block. This half was already right, and it is the
    // control -- it is what makes the second half's answer a contradiction rather than a policy.
    let single_object_labels: Vec<BucketLayoutState> = single_object_half
        .iter()
        .map(|count| classify_bucket_layout(*count, 0))
        .collect();
    assert_eq!(
        single_object_labels.len(),
        single_object_half.len(),
        "every case in the one-object half must produce a label"
    );
    for (count, label) in single_object_half.iter().zip(&single_object_labels) {
        assert_eq!(
            *label,
            BucketLayoutState::SingleObject,
            "a bucket holding {count} object and no resident block is a single-object bucket"
        );
    }

    // HALF TWO: two or more objects, no resident block. The objects are still there, so the
    // label must still say so.
    let many_object_labels: Vec<BucketLayoutState> = many_object_half
        .iter()
        .map(|count| classify_bucket_layout(*count, 0))
        .collect();
    assert_eq!(
        many_object_labels.len(),
        many_object_half.len(),
        "every case in the two-or-more half must produce a label"
    );
    let labelled_empty = many_object_labels
        .iter()
        .filter(|label| **label == BucketLayoutState::Empty)
        .count();
    assert_eq!(
        labelled_empty, 0,
        "{labelled_empty} of {} buckets holding objects but no resident block were labelled empty",
        many_object_half.len()
    );
    for (count, label) in many_object_half.iter().zip(&many_object_labels) {
        assert_eq!(
            *label,
            BucketLayoutState::MultiObject,
            "a bucket holding {count} objects and no resident block is a multi-object bucket"
        );
    }

    // The boundary that keeps the fix from swallowing the genuinely empty case: zero objects
    // stays empty at every block count, which is what stops this from being "never say empty".
    for block_count in 0..4usize {
        assert_eq!(
            classify_bucket_layout(0, block_count),
            BucketLayoutState::Empty,
            "a bucket holding no objects is empty whatever its block count"
        );
    }
}

// shared-corpus: storage_object_manager_bucketstore_runtime_authority;
/// What the mislabel cost downstream: the empty-bucket counter of the runtime report.
///
/// runtime_report counts a bucket as empty from its stored label alone, so a bucket whose blocks
/// were released reported as empty while still holding its objects. This drives the label
/// through the same classifier the write path uses and then reads the counter, so the number is
/// the report's own and not a restatement of the classifier.
#[test]
fn released_multi_object_buckets_are_not_counted_as_empty_buckets() {
    let mut shard = ShardState::default();

    // Three buckets, all with an emptied block index: one genuinely holding nothing, one holding
    // a single object, one holding three. Only the first is empty.
    let fixtures: Vec<(u32, Vec<u64>)> =
        vec![(1, Vec::new()), (2, vec![20]), (3, vec![30, 31, 32])];
    assert_eq!(
        fixtures.len(),
        3,
        "the fixture must cover all three object-count cases, or the counter below is untested"
    );
    for (routing_bucket, object_ids) in &fixtures {
        let object_index: ObjectIndex = object_ids.iter().copied().collect();
        shard.bucket_index.bucket_map.insert(
            *routing_bucket,
            BucketNode {
                routing_bucket: *routing_bucket,
                flags: BucketFlags::default().with(BucketFlags::META_LOADED, true),
                layout: classify_bucket_layout(object_index.object_count(), 0),
                object_index,
                ..BucketNode::default()
            },
        );
    }

    let report = crate::engine::bucket_store::runtime_report(&shard);
    assert_eq!(
        report.bucket_count,
        fixtures.len(),
        "the report must have seen every fixture bucket"
    );
    assert_eq!(
        report.block_ref_count, 0,
        "every fixture bucket has an emptied block index"
    );
    assert_eq!(
        report.empty_buckets, 1,
        "only the bucket holding no objects is empty"
    );
    assert_eq!(
        report.single_object_buckets, 1,
        "the bucket holding one object is a single-object bucket"
    );
    assert_eq!(
        report.multi_object_buckets, 1,
        "the bucket holding three objects is a multi-object bucket"
    );
}

#[test]
fn a_scan_with_no_budget_named_advances_on_every_stream_kind() {
    // scan_stream clamps its window to max_bytes. An unset budget is zero, so the clamp made the
    // window zero bytes wide -- and the response was OK, with no records and end_of_stream FALSE,
    // because the end of the window had not been reached. A caller walking `while !end_of_stream`
    // asked again at the same offset and got the same answer, for ever.
    //
    // The halves disagreed, which is why this asserts them apart. The record-framed kinds (Wal,
    // IndexLog) keep their first record whatever the budget says, so they advanced; the
    // byte-addressed kinds (Block, Index) returned nothing. A count over both read one and would
    // have looked like a surface that works.
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for i in 0..8 {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("k{i}"),
                value: vec![b'v'; 64],
            },
        });
    }

    // ---- Denominator first: each half must have something to return, or passing means nothing.
    let wal_all = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Wal,
        block_slab_id: 0,
        start_offset: 0,
        end_offset: u64::MAX,
        max_bytes: u64::MAX,
    });
    assert!(wal_all.status.ok);
    assert!(
        wal_all.records.len() >= 4,
        "premise: the log holds several records to walk, got {}",
        wal_all.records.len()
    );

    let block_all = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Block,
        block_slab_id: 1,
        start_offset: 0,
        end_offset: 64,
        max_bytes: u64::MAX,
    });
    assert!(block_all.status.ok);
    assert_eq!(
        block_all.records.len(),
        1,
        "premise: the block range holds bytes to return"
    );
    let block_bytes = block_all.records[0].data.len();
    assert!(
        block_bytes > 0,
        "premise: the block range is not empty, got {block_bytes} bytes"
    );

    let index_all = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Index,
        block_slab_id: 1,
        start_offset: 0,
        end_offset: 64,
        max_bytes: u64::MAX,
    });
    assert!(index_all.status.ok);
    assert_eq!(
        index_all.records.len(),
        1,
        "premise: the index range holds bytes to return"
    );

    // ---- Half one: record-framed kinds. An unset budget must not cap the walk at one record.
    let wal_zero = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Wal,
        block_slab_id: 0,
        start_offset: 0,
        end_offset: u64::MAX,
        max_bytes: 0,
    });
    assert!(wal_zero.status.ok);
    assert_eq!(
        wal_zero.records.len(),
        wal_all.records.len(),
        "an unset budget must read the window, not one record of it: got {} of {}",
        wal_zero.records.len(),
        wal_all.records.len()
    );
    assert!(
        wal_zero.end_of_stream,
        "an unset budget cannot have run out, so this walk reached the end of its window"
    );

    // ---- Half two: byte-addressed kinds. These are the ones that could not advance at all.
    let block_zero = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Block,
        block_slab_id: 1,
        start_offset: 0,
        end_offset: 64,
        max_bytes: 0,
    });
    assert!(block_zero.status.ok);
    assert_eq!(
        block_zero.records.len(),
        1,
        "an unset budget returned {} records on a block range holding {block_bytes} bytes, so a \
         caller walking this stream could never advance",
        block_zero.records.len()
    );
    assert_eq!(
        block_zero.records[0].data.len(),
        block_bytes,
        "an unset budget must read the whole window it was given"
    );
    assert!(
        block_zero.end_of_stream,
        "the walk read to the end of its window, so it must say so"
    );

    let index_zero = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Index,
        block_slab_id: 1,
        start_offset: 0,
        end_offset: 64,
        max_bytes: 0,
    });
    assert!(index_zero.status.ok);
    assert_eq!(
        index_zero.records.len(),
        1,
        "an unset budget returned {} records on an index range that holds bytes, so a caller \
         walking this stream could never advance",
        index_zero.records.len()
    );
    assert!(
        index_zero.end_of_stream,
        "the walk read to the end of its window, so it must say so"
    );

    // ---- A budget that is genuinely small is still a budget, and still truncates.
    let block_one = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Block,
        block_slab_id: 1,
        start_offset: 0,
        end_offset: 64,
        max_bytes: 1,
    });
    assert!(block_one.status.ok);
    assert_eq!(
        block_one.records[0].data.len(),
        1,
        "a budget of one byte is not the same as no budget"
    );
    assert!(
        !block_one.end_of_stream,
        "one byte of a 64-byte window is not the end of that window"
    );
}

#[test]
fn a_scan_past_the_end_of_a_stream_says_it_is_done() {
    // A byte-addressed scan that finds nothing at the offset it was asked for used to answer
    // status OK, no records, and end_of_stream FALSE -- because `end_of_stream` was computed
    // only as "did the bytes I returned reach end_offset", and zero bytes never reach it. A
    // caller walking `while !end_of_stream` advances by the bytes it got, gets none, asks again
    // at the same offset and is told the same thing, for ever.
    //
    // This is the same non-advancing walk that `a_scan_with_no_budget_named_advances_on_every_
    // stream_kind` closed for an unset budget, arriving from the other direction: there the
    // window was clamped to nothing, here the window is real and the stream has ended inside it.
    //
    // The two halves of the surface disagreed and so they are asserted APART. The record-framed
    // kinds (Wal, IndexLog) go through `scan_bounded`, which reports an explicit `truncated`
    // flag and so already said "done" when the walk ran out of records. Only the byte-addressed
    // kinds (Block, Block, Index) were wrong. A single assertion over all five would have read
    // two correct answers and looked like a surface that works.
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for i in 0..8 {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("k{i}"),
                value: vec![b'v'; 64],
            },
        });
    }

    // Far beyond anything eight small records could have written, so every kind below is being
    // asked for a window that exists in the request and not in the stream.
    const PAST: u64 = 1 << 30;

    // ---- Denominator first. Each kind must return bytes at offset zero, or "no bytes at PAST"
    // says nothing about the offset and everything about an empty store.
    let block_here = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Block,
        block_slab_id: 1,
        start_offset: 0,
        end_offset: 64,
        max_bytes: u64::MAX,
    });
    assert!(block_here.status.ok);
    assert_eq!(
        block_here.records.len(),
        1,
        "premise: the block stream holds bytes at offset zero"
    );
    assert!(
        !block_here.records[0].data.is_empty(),
        "premise: the block stream returns a non-empty window at offset zero"
    );

    let block_here = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Block,
        block_slab_id: 1,
        start_offset: 0,
        end_offset: 64,
        max_bytes: u64::MAX,
    });
    assert!(block_here.status.ok);
    assert_eq!(
        block_here.records.len(),
        1,
        "premise: the block stream holds bytes at offset zero"
    );

    let index_here = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Index,
        block_slab_id: 1,
        start_offset: 0,
        end_offset: 64,
        max_bytes: u64::MAX,
    });
    assert!(index_here.status.ok);
    assert_eq!(
        index_here.records.len(),
        1,
        "premise: the index stream holds bytes at offset zero"
    );

    // ---- Half one: the byte-addressed kinds, asserted one at a time.
    let block_past = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Block,
        block_slab_id: 1,
        start_offset: PAST,
        end_offset: PAST + 64,
        max_bytes: u64::MAX,
    });
    assert!(block_past.status.ok, "a read past the end is not an error");
    assert_eq!(
        block_past.records.len(),
        0,
        "premise: nothing lives at {PAST} in the block stream"
    );
    assert!(
        block_past.end_of_stream,
        "a block scan returned {} records at offset {PAST} and said end_of_stream={}, so a \
         caller walking `while !end_of_stream` could never advance past it",
        block_past.records.len(),
        block_past.end_of_stream
    );

    let block_past = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Block,
        block_slab_id: 1,
        start_offset: PAST,
        end_offset: PAST + 64,
        max_bytes: u64::MAX,
    });
    assert!(block_past.status.ok, "a read past the end is not an error");
    assert_eq!(
        block_past.records.len(),
        0,
        "premise: nothing lives at {PAST} in the block stream"
    );
    assert!(
        block_past.end_of_stream,
        "a block scan returned {} records at offset {PAST} and said end_of_stream={}, so a \
         caller walking `while !end_of_stream` could never advance past it",
        block_past.records.len(),
        block_past.end_of_stream
    );

    let index_past = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Index,
        block_slab_id: 1,
        start_offset: PAST,
        end_offset: PAST + 64,
        max_bytes: u64::MAX,
    });
    assert!(index_past.status.ok, "a read past the end is not an error");
    assert_eq!(
        index_past.records.len(),
        0,
        "premise: nothing lives at {PAST} in the index stream"
    );
    assert!(
        index_past.end_of_stream,
        "an index scan returned {} records at offset {PAST} and said end_of_stream={}, so a \
         caller walking `while !end_of_stream` could never advance past it",
        index_past.records.len(),
        index_past.end_of_stream
    );

    // ---- Half two: the record-framed kinds were already right, and must stay right.
    let wal_past = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Wal,
        block_slab_id: 0,
        start_offset: PAST,
        end_offset: PAST + 64,
        max_bytes: u64::MAX,
    });
    assert!(wal_past.status.ok);
    assert!(
        wal_past.end_of_stream,
        "the wal walk ran out of records, which is the end of the stream"
    );

    let index_log_past = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::IndexLog,
        block_slab_id: 0,
        start_offset: PAST,
        end_offset: PAST + 64,
        max_bytes: u64::MAX,
    });
    assert!(index_log_past.status.ok);
    assert!(
        index_log_past.end_of_stream,
        "the index-log walk ran out of records, which is the end of the stream"
    );

    // ---- A window the stream only PARTLY covers still reports the cut honestly: bytes came
    // back and they did not reach end_offset, so the walk has more to do.
    let partial = engine.scan_stream(ScanStreamRequest {
        shard_id: 1,
        stream_kind: StreamKind::Block,
        block_slab_id: 1,
        start_offset: 0,
        end_offset: 8,
        max_bytes: 4,
    });
    assert!(partial.status.ok);
    assert_eq!(
        partial.records[0].data.len(),
        4,
        "premise: a four-byte budget over an eight-byte window returns four bytes"
    );
    assert!(
        !partial.end_of_stream,
        "four bytes of an eight-byte window is not the end of that window"
    );
}

/// Empty every string row the way a damaged index or an evicted model map would, WITHOUT leaving
/// this object's blocks named by nothing.
///
/// # WHY A PLAIN `strings_mut().clear()` IS NOT THAT DAMAGE ANY MORE
///
/// Two fixtures here injected their fault with `strings_mut().clear()`, which meant "drop the
/// addresses" while a row WAS an address. Since the block refs were folded into the slot a string
/// row IS the ref home, so emptying the map leaves every live block named by NEITHER home -- and
/// `serialize_block_index` refuses such an index as unwritable.
///
/// MEASURED rather than reasoned: the panic in
/// `recovery_reconciles_model_views_from_bucket_index_authority` is raised by the fixture's OWN
/// `encode_index_bytes` on the line after the clear. Its backtrace is two frames --
/// `encode_index_bytes` called directly by the test -- so the failure is not in the recovery the
/// test is named for.
///
/// AN OBJECT WITH NO ROW KEEPS ITS REFS IN THE LOOKUP: that is what the lookup is for, and
/// `insert_object_block_lookup` says so for every kind whose rows are not `ObjectSlot`s. So the
/// refs are surrendered there first and the rows then go -- rows gone, blocks still named, index
/// writable, which is the damage both fixtures mean to inject.
///
/// THE SAME CORRECTION `take_string_address` ALREADY RECORDS: it notes that a MOVE leaving a row
/// naming no blocks is why `bucket_dump_manifest_rejects_object_lifecycle_mismatch` went red, and
/// "why that test now moves the slot instead". The fixture is corrected, not the invariant.
///
/// Hands back how many objects it moved so a caller can assert its own denominator instead of
/// passing over an empty set.
fn clear_string_rows_keeping_their_blocks_named(
    shard: &mut crate::engine::state::ShardState,
) -> usize {
    // THE KIND'S SPELLING COMES FROM THE ENUM, not from a literal here: the lookup is keyed by the
    // stored name, and a fixture spelling it by hand files under a kind nothing reads.
    let model: std::sync::Arc<str> = std::sync::Arc::from(
        crate::engine::storage_bucket_internals::StoredModelKind::String.as_str(),
    );
    // COLLECTED FIRST, because the refs borrow the rows and the lookup is about to be written.
    let surrendered: Vec<(std::sync::Arc<str>, Vec<crate::engine::state::BlockLookupRef>)> = shard
        .strings()
        .iter()
        .filter_map(|(key, slot)| {
            slot.refs()
                .map(|refs| (std::sync::Arc::clone(key), refs.iter().cloned().collect()))
        })
        .collect();
    let moved = surrendered.len();
    for (object_key, refs) in surrendered {
        for block_ref in refs {
            shard
                .bucket_index
                .object_block_lookup
                .file(&model, &object_key, block_ref);
        }
    }
    shard.strings_mut().clear();
    moved
}

/// A listing must release its read guard on the shard before it builds the summaries.
///
/// Every writer takes the write guard for its whole command, so for as long as a listing holds the
/// read guard no write is acknowledged. The listing used to hold it across the copy out of the
/// shard AND the summaries and digests built from the copy, and across reading the latest manifest
/// off disk. On a 1M-key fill, whole-shard listings took 14% of the run with the longest at 4.5 s,
/// and 27 of 29 seconds in which no write was acknowledged overlapped one.
///
/// The hook runs on the listing's thread at the point it has let the shard go. A write started
/// there from another thread must finish while the listing is parked; if the listing still held
/// its guard the write could not finish until the hook returned.
#[test]
fn a_writer_is_not_blocked_while_a_listing_builds_its_summaries() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{mpsc, Arc};
    use std::time::Duration;

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "first".to_string(),
            value: b"v".to_vec(),
        },
    });

    let finished_while_parked = Arc::new(AtomicBool::new(false));
    let writer_engine = engine.clone();
    let flag = Arc::clone(&finished_while_parked);
    // The writer is joined AFTER the listing returns. Joining it inside the hook would wait on a
    // write that cannot finish while the listing still holds the guard, so a listing that held it
    // would hang the test instead of failing it.
    let parked_writer = Arc::new(std::sync::Mutex::new(None));
    let parked = Arc::clone(&parked_writer);
    crate::engine::storage_reporting::on_next_listing_released(move || {
        let (done_tx, done_rx) = mpsc::channel();
        let writer = std::thread::spawn(move || {
            writer_engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "during".to_string(),
                    value: b"v".to_vec(),
                },
            });
            let _ = done_tx.send(());
        });
        flag.store(
            done_rx.recv_timeout(Duration::from_secs(10)).is_ok(),
            Ordering::SeqCst,
        );
        *parked.lock().expect("parked writer slot") = Some(writer);
    });

    let _ = engine.bucket_storage_summaries(1);
    if let Some(writer) = parked_writer.lock().expect("parked writer slot").take() {
        writer.join().expect("writer thread");
    }
    assert!(
        finished_while_parked.load(Ordering::SeqCst),
        "a write could not finish while the listing was building its summaries: the listing \
         still holds its read guard on the shard"
    );
}

/// A listing reports the shard as it stood when the listing took its copy, not as it stands when the
/// summaries are finished building.
///
/// Building the summaries after the guard is released is only sound if they are built from what the
/// guard covered. A write that lands in between must not appear in this listing and must appear in
/// the next one; a build that went back to the live shard once the guard was released would show it
/// in this one, and would be reading the shard without holding it.
#[test]
fn a_listing_built_after_the_guard_is_released_reports_the_shard_as_it_was_copied() {
    use std::sync::{mpsc, Arc};
    use std::sync::atomic::{AtomicBool, Ordering};

    fn dirty_objects(engine: &TemporalEngine) -> u64 {
        engine
            .bucket_storage_summaries(1)
            .iter()
            .map(|summary| summary.dirty_object_count)
            .sum()
    }

    let engine = TemporalEngine::default();
    engine.load_shard(1);
    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "first".to_string(),
            value: b"v".to_vec(),
        },
    });
    let before = dirty_objects(&engine);
    assert!(before > 0, "the seed write left no dirty object to count");

    let wrote_while_parked = Arc::new(AtomicBool::new(false));
    let writer_engine = engine.clone();
    let flag = Arc::clone(&wrote_while_parked);
    // Joined after the listing returns, so a listing that held its guard fails the assertions
    // below instead of hanging the test (see the other test).
    let parked_writer = Arc::new(std::sync::Mutex::new(None));
    let parked = Arc::clone(&parked_writer);
    crate::engine::storage_reporting::on_next_listing_released(move || {
        let (done_tx, done_rx) = mpsc::channel();
        let writer = std::thread::spawn(move || {
            writer_engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: "during".to_string(),
                    value: b"v".to_vec(),
                },
            });
            let _ = done_tx.send(());
        });
        flag.store(
            done_rx.recv_timeout(std::time::Duration::from_secs(10)).is_ok(),
            Ordering::SeqCst,
        );
        *parked.lock().expect("parked writer slot") = Some(writer);
    });

    let during_listing = dirty_objects(&engine);
    if let Some(writer) = parked_writer.lock().expect("parked writer slot").take() {
        writer.join().expect("writer thread");
    }
    assert!(
        wrote_while_parked.load(Ordering::SeqCst),
        "the write could not finish while the listing was parked"
    );
    assert_eq!(
        during_listing, before,
        "a write that landed after the listing took its copy showed up in that listing"
    );
    assert_eq!(
        dirty_objects(&engine),
        before + 1,
        "the next listing does not show the write that landed during the last one"
    );
}
