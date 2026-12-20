// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Stream read/scan + batch execute + index snapshot publish methods for TemporalEngine, split from engine.rs.
use super::*;
use crate::types::{BatchConditionalWriteResponse, BatchWriteError};

fn read_filled_hash_cache_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("TS_HASH_WRITE_AROUND")
        .map(|value| value != "0").unwrap_or(true))
}

#[path = "interleaved_hash_rows.rs"]
mod interleaved_hash_rows;

#[cfg(test)]
#[path = "tests/projected_read_snapshot.rs"]
mod projected_read_snapshot_tests;

#[cfg(test)]
#[path = "tests/shared_row_commit.rs"]
mod shared_row_commit_tests;

#[cfg(test)]
#[path = "fallback_batch_claim_tests.rs"]
mod fallback_batch_claim_tests;

#[cfg(test)]
thread_local! {
    static DEFER_STRING_WAL_FOR_TEST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FORCE_STRING_COMMAND_WAL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static DEFERRED_STRING_WAL_PAYLOADS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
#[path = "tests/read_filled_cache.rs"]
mod read_filled_cache_tests;

#[cfg(test)]
thread_local! {
    static BEFORE_SHARED_ROW_COMMIT: std::cell::RefCell<Option<Box<dyn FnOnce(&TemporalEngine, ShardId, u64)>>> =
        const { std::cell::RefCell::new(None) };
    static FALLBACK_CLAIM_CAPTURE_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static FALLBACK_CLAIM_STAMPED_BUCKETS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
#[path = "hash_batch_filed_tests.rs"]
mod hash_batch_filed_tests;

#[cfg(all(test, feature = "alloc-probe"))]
#[path = "tests/feature_batch_cost.rs"]
mod feature_batch_cost_tests;

#[cfg(test)]
#[path = "tests/packed_hash_cache_reclaim.rs"]
mod packed_hash_cache_reclaim_tests;

#[cfg(test)]
thread_local! {
    static HASH_BATCH_EXPANSIONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static AFTER_PROJECTED_READ_PLAN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn reset_hash_batch_expansions() {
    HASH_BATCH_EXPANSIONS.with(|count| count.set(0));
}

#[cfg(test)]
fn hash_batch_expansions() -> u64 {
    HASH_BATCH_EXPANSIONS.with(std::cell::Cell::get)
}

fn encode_hash_multi_get_error(status: Status) -> Vec<u8> {
    crate::hash_lane_wire::encode_get_response(&BatchHashMultiGetResponse {
        status,
        rows: Vec::new(),
        errors: Vec::new(),
    })
}

use crate::types::{BorrowedHashTimestampRequest, BorrowedHashTimestampRow, BorrowedHashValue};

enum BatchCommandSource<'a> {
    Commands(std::vec::IntoIter<Command>),
    SharedHashRows {
        entries: Vec<(String, Vec<u8>)>,
        ttl_ms: Option<u64>,
        rows: std::vec::IntoIter<BatchHashMultiSetRow>,
        completed_keys: &'a mut Vec<String>,
    },
    SharedTimestampRows {
        entries: Vec<(String, Vec<u8>)>,
        timestamp_field: Option<String>,
        ttl_ms: Option<u64>,
        rows: std::vec::IntoIter<BatchHashTimestampSetRow>,
        completed_keys: &'a mut Vec<String>,
    },
    BorrowedTimestampRows {
        entries: Vec<(String, Vec<u8>)>,
        timestamp_field: Option<String>,
        ttl_ms: Option<u64>,
        rows: std::vec::IntoIter<BorrowedHashTimestampRow<'a>>,
        current_values: Vec<BorrowedHashValue<'a>>,
        completed_keys: &'a mut Vec<String>,
    },
}

struct BatchExecutionResult {
    status: Status,
    responses: Vec<ExecuteResponse>,
    applied: usize,
    skipped: usize,
    errors: Vec<BatchWriteError>,
    pending_barrier_sequence: Option<u64>,
    retained_strings: Vec<(usize, bytes::Bytes)>,
}

#[derive(Clone, Copy, Default)]
struct BatchExecutionOptions<'a> {
    max_commands: Option<usize>,
    defer_barrier: bool,
    shared_hash_fields: Option<&'a container_blocks::SharedHashFields>,
    retain_string_values: bool,
    omitted_cache_rows: Option<(&'a [usize], &'a std::cell::RefCell<Vec<usize>>)>,
}

struct BatchResultCollector {
    conditional_counts: Option<bool>,
    responses: Vec<ExecuteResponse>,
    applied: usize,
    skipped: usize,
    errors: Vec<BatchWriteError>,
    next_index: usize,
    retained_strings: Vec<(usize, bytes::Bytes)>,
}

impl BatchResultCollector {
    fn new(command_count: usize, conditional_counts: Option<bool>) -> Self {
        Self {
            conditional_counts,
            responses: if conditional_counts.is_none() {
                Vec::with_capacity(command_count)
            } else {
                Vec::new()
            },
            applied: 0,
            skipped: 0,
            errors: Vec::new(),
            next_index: 0,
            retained_strings: Vec::new(),
        }
    }

    fn push_success(&mut self, response: CommandResponse) {
        let index = self.next_index;
        self.next_index += 1;
        let Some(conditional) = self.conditional_counts else {
            self.responses.push(ExecuteResponse {
                status: Status::ok(),
                response,
            });
            return;
        };
        if !conditional {
            self.applied += 1;
            return;
        }
        match response {
            CommandResponse::Integer { value: 1 } => self.applied += 1,
            CommandResponse::Integer { value: 0 } => self.skipped += 1,
            _ => self.errors.push(BatchWriteError {
                index,
                status: Status::error(
                    "unexpected_write_response",
                    "conditional hash write returned an invalid response",
                ),
            }),
        }
    }

    fn push_error(&mut self, status: Status) {
        let index = self.next_index;
        self.next_index += 1;
        if self.conditional_counts.is_none() {
            self.responses.push(ExecuteResponse {
                status,
                response: CommandResponse::Empty,
            });
        } else {
            self.errors.push(BatchWriteError { index, status });
        }
    }

    fn finish(self, status: Status) -> BatchExecutionResult {
        BatchExecutionResult {
            status,
            responses: self.responses,
            applied: self.applied,
            skipped: self.skipped,
            errors: self.errors,
            pending_barrier_sequence: None,
            retained_strings: self.retained_strings,
        }
    }
}

impl BatchExecutionResult {
    fn into_full(self) -> BatchExecuteResponse {
        BatchExecuteResponse {
            status: self.status,
            responses: self.responses,
        }
    }

    fn into_compact(self) -> BatchConditionalWriteResponse {
        if !self.status.ok {
            return BatchConditionalWriteResponse {
                status: self.status,
                applied: 0,
                skipped: 0,
                errors: Vec::new(),
            };
        }
        BatchConditionalWriteResponse {
            status: self.status,
            applied: self.applied,
            skipped: self.skipped,
            errors: self.errors,
        }
    }
}

impl BatchCommandSource<'_> {
    fn supports_read_filled_frames(&self) -> bool {
        match self {
            Self::Commands(_) => false,
            Self::SharedHashRows { entries, rows, .. } => rows.as_slice().iter()
                .all(|row| row.1.len() == entries.len()),
            Self::SharedTimestampRows { entries, timestamp_field, rows, .. } => {
                let Some(column) = timestamp_field.as_ref()
                    .and_then(|field| entries.iter().position(|entry| &entry.0 == field)) else {
                    return false;
                };
                rows.as_slice().iter().all(|row| row.3.len() == entries.len()
                    && row.3[column].0.len() <= 64)
            }
            Self::BorrowedTimestampRows { entries, timestamp_field, rows, .. } => {
                let Some(column) = timestamp_field.as_ref()
                    .and_then(|field| entries.iter().position(|entry| &entry.0 == field)) else {
                    return false;
                };
                rows.as_slice().iter().all(|row| row.3.len() == entries.len()
                    && row.3[column].0.len() <= 64)
            }
        }
    }

    fn command_count(&self) -> usize {
        match self {
            Self::Commands(commands) => commands.len(),
            Self::SharedHashRows { rows, .. } => rows.len(),
            Self::SharedTimestampRows { rows, .. } => rows.len(),
            Self::BorrowedTimestampRows { rows, .. } => rows.len(),
        }
    }

    fn next_command(&mut self) -> Option<Command> {
        match self {
            Self::BorrowedTimestampRows { entries, timestamp_field, ttl_ms, rows, current_values, .. } => {
                let BorrowedHashTimestampRow(key, seconds, nanos, values) = rows.next()?;
                debug_assert_eq!(entries.len(), values.len());
                *current_values = values;
                Some(Command::HashMultiSetIfTimestampOlder {
                    key, timestamp_field: timestamp_field.take().expect("timestamp field recycled"),
                    timestamp_seconds: seconds, timestamp_nanos: nanos, ttl_ms: *ttl_ms,
                    entries: std::mem::take(entries),
                })
            }
            Self::Commands(commands) => commands.next(),
            Self::SharedHashRows { entries, rows, .. } => {
                let BatchHashMultiSetRow(key, values) = rows.next()?;
                debug_assert_eq!(entries.len(), values.len());
                for ((_, slot), value) in entries.iter_mut().zip(values) {
                    *slot = value.0;
                }
                Some(Command::HashMultiSet {
                    key,
                    entries: std::mem::take(entries),
                })
            }
            Self::SharedTimestampRows {
                entries,
                timestamp_field,
                ttl_ms,
                rows,
                ..
            } => {
                let BatchHashTimestampSetRow(
                    key,
                    timestamp_seconds,
                    timestamp_nanos,
                    values,
                ) = rows.next()?;
                debug_assert_eq!(entries.len(), values.len());
                for ((_, slot), value) in entries.iter_mut().zip(values) {
                    *slot = value.0;
                }
                Some(Command::HashMultiSetIfTimestampOlder {
                    key,
                    timestamp_field: timestamp_field
                        .take()
                        .expect("shared timestamp field returned after every row"),
                    timestamp_seconds,
                    timestamp_nanos,
                    ttl_ms: *ttl_ms,
                    entries: std::mem::take(entries),
                })
            }
        }
    }

    fn recycle(&mut self, command: Command, mutated: bool) {
        match self {
            Self::Commands(_) => {}
            Self::SharedHashRows {
                entries: shared_entries,
                completed_keys,
                ..
            } => {
                let Command::HashMultiSet { key, entries } = command else {
                    panic!("shared hash batch returned a different command kind");
                };
                debug_assert!(shared_entries.is_empty());
                *shared_entries = entries;
                if mutated {
                    completed_keys.push(key);
                }
            }
            Self::SharedTimestampRows {
                entries: shared_entries,
                timestamp_field,
                completed_keys,
                ..
            } | Self::BorrowedTimestampRows {
                entries: shared_entries,
                timestamp_field,
                completed_keys,
                ..
            } => {
                let Command::HashMultiSetIfTimestampOlder {
                    key,
                    timestamp_field: returned_timestamp_field,
                    entries,
                    ..
                } = command
                else {
                    panic!("shared timestamp batch returned a different command kind");
                };
                debug_assert!(shared_entries.is_empty());
                *shared_entries = entries;
                *timestamp_field = Some(returned_timestamp_field);
                if mutated {
                    completed_keys.push(key);
                }
            }
        }
        if let Self::BorrowedTimestampRows { current_values, .. } = self {
            current_values.clear();
        }
    }

    fn recycles_commands(&self) -> bool {
        !matches!(self, Self::Commands(_))
    }

    fn shared_hash_entries(&self) -> Option<&[(String, Vec<u8>)]> {
        match self {
            Self::SharedHashRows { entries, .. } | Self::SharedTimestampRows { entries, .. }
            | Self::BorrowedTimestampRows { entries, .. } => Some(entries),
            Self::Commands(_) => None,
        }
    }

    fn borrowed_hash_values(&self) -> Option<&[BorrowedHashValue<'_>]> {
        match self {
            Self::BorrowedTimestampRows { current_values, .. } => Some(current_values),
            _ => None,
        }
    }

    fn shared_hash_ttl_ms(&self) -> Option<u64> {
        match self {
            Self::SharedHashRows { ttl_ms, .. } => *ttl_ms,
            _ => None,
        }
    }
}

#[cfg(test)]
mod shared_timestamp_source_tests {
    use super::*;
    use crate::types::BatchHashMultiSetValue;

    #[test]
    fn reuses_unconditional_field_name_allocations_across_rows() {
        let mut completed_keys = Vec::new();
        let mut source = BatchCommandSource::SharedHashRows {
            entries: vec![
                ("score".to_owned(), Vec::new()),
                ("embedding".to_owned(), Vec::new()),
            ],
            ttl_ms: None,
            rows: vec![
                BatchHashMultiSetRow(
                    "feature:1".to_owned(),
                    vec![
                        BatchHashMultiSetValue(vec![1]),
                        BatchHashMultiSetValue(vec![2]),
                    ],
                ),
                BatchHashMultiSetRow(
                    "feature:2".to_owned(),
                    vec![
                        BatchHashMultiSetValue(vec![3]),
                        BatchHashMultiSetValue(vec![4]),
                    ],
                ),
            ]
            .into_iter(),
            completed_keys: &mut completed_keys,
        };

        let first = source.next_command().expect("first row");
        let Command::HashMultiSet { key, entries } = &first else {
            panic!("unexpected command kind");
        };
        let first_key_ptr = key.as_ptr();
        let field_ptrs = entries
            .iter()
            .map(|(field, _)| field.as_ptr())
            .collect::<Vec<_>>();
        let entries_ptr = entries.as_ptr();
        source.recycle(first, true);

        let second = source.next_command().expect("second row");
        let Command::HashMultiSet { key, entries } = &second else {
            panic!("unexpected command kind");
        };
        let second_key_ptr = key.as_ptr();
        assert_eq!(
            entries
                .iter()
                .map(|(field, _)| field.as_ptr())
                .collect::<Vec<_>>(),
            field_ptrs
        );
        assert_eq!(entries.as_ptr(), entries_ptr);
        source.recycle(second, true);
        drop(source);
        assert_eq!(completed_keys[0].as_ptr(), first_key_ptr);
        assert_eq!(completed_keys[1].as_ptr(), second_key_ptr);
    }

    #[test]
    fn reuses_shared_field_name_allocations_across_rows() {
        let mut completed_keys = Vec::new();
        let mut source = BatchCommandSource::SharedTimestampRows {
            entries: vec![
                ("event_time".to_owned(), Vec::new()),
                ("score".to_owned(), Vec::new()),
            ],
            timestamp_field: Some("event_time".to_owned()),
            ttl_ms: None,
            rows: vec![
                BatchHashTimestampSetRow(
                    "feature:1".to_owned(),
                    10,
                    0,
                    vec![
                        BatchHashMultiSetValue(vec![1]),
                        BatchHashMultiSetValue(vec![2]),
                    ],
                ),
                BatchHashTimestampSetRow(
                    "feature:2".to_owned(),
                    11,
                    0,
                    vec![
                        BatchHashMultiSetValue(vec![3]),
                        BatchHashMultiSetValue(vec![4]),
                    ],
                ),
            ]
            .into_iter(),
            completed_keys: &mut completed_keys,
        };

        let first = source.next_command().expect("first row");
        let Command::HashMultiSetIfTimestampOlder {
            key,
            timestamp_field,
            entries,
            ..
        } = &first
        else {
            panic!("unexpected command kind");
        };
        let first_key_ptr = key.as_ptr();
        let timestamp_ptr = timestamp_field.as_ptr();
        let entries_ptr = entries.as_ptr();
        let field_ptrs = entries
            .iter()
            .map(|(field, _)| field.as_ptr())
            .collect::<Vec<_>>();
        source.recycle(first, true);

        let second = source.next_command().expect("second row");
        let Command::HashMultiSetIfTimestampOlder {
            key,
            timestamp_field,
            entries,
            ..
        } = &second
        else {
            panic!("unexpected command kind");
        };
        let second_key_ptr = key.as_ptr();
        assert_eq!(timestamp_field.as_ptr(), timestamp_ptr);
        assert_eq!(entries.as_ptr(), entries_ptr);
        assert_eq!(
            entries
                .iter()
                .map(|(field, _)| field.as_ptr())
                .collect::<Vec<_>>(),
            field_ptrs
        );
        source.recycle(second, true);
        drop(source);
        assert_eq!(completed_keys[0].as_ptr(), first_key_ptr);
        assert_eq!(completed_keys[1].as_ptr(), second_key_ptr);
    }

    #[test]
    #[cfg(feature = "alloc-probe")]
    fn compact_write_results_do_not_allocate_a_success_vector() {
        const ROWS: usize = 4096;

        let full_probe = crate::alloc_probe::Probe::start();
        let mut full = BatchResultCollector::new(ROWS, None);
        for _ in 0..ROWS {
            full.push_success(CommandResponse::Empty);
        }
        let full = full.finish(Status::ok());
        let full_cost = full_probe.stop();

        let compact_probe = crate::alloc_probe::Probe::start();
        let mut compact = BatchResultCollector::new(ROWS, Some(false));
        for _ in 0..ROWS {
            compact.push_success(CommandResponse::Empty);
        }
        let compact = compact.finish(Status::ok());
        let compact_cost = compact_probe.stop();

        assert_eq!(full.responses.len(), ROWS);
        assert_eq!(compact.applied, ROWS);
        assert!(compact.responses.is_empty());
        assert!(compact.errors.is_empty());
        assert_eq!(compact_cost.allocs, 1, "compact={compact_cost:?}");
        assert!(compact_cost.alloc_bytes <= 8, "compact={compact_cost:?}");
        assert!(
            full_cost.allocs >= (ROWS + 1) as u64,
            "full={full_cost:?}"
        );
        assert!(
            full_cost.alloc_bytes
                >= (ROWS * std::mem::size_of::<ExecuteResponse>()) as u64,
            "full={full_cost:?}"
        );

        let mut failed = BatchResultCollector::new(ROWS, Some(false));
        failed.push_success(CommandResponse::Empty);
        let failed = failed
            .finish(Status::error("wal_commit_failed", "not durable"))
            .into_compact();
        assert!(!failed.status.ok);
        assert_eq!(failed.applied, 0);
        assert_eq!(failed.skipped, 0);
        assert!(failed.errors.is_empty());
        std::hint::black_box((full, compact));
    }

    #[test]
    fn live_ttl_rows_keep_the_compact_projection_path() {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        for key in ["live", "expired"] {
            let stored = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashMultiSet {
                    key: key.to_string(),
                    entries: vec![("value".to_string(), key.as_bytes().to_vec())],
                },
            });
            assert!(stored.status.ok, "{stored:?}");
        }
        let live_ttl = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::CommonExpire {
                key: "live".to_string(),
                ttl_ms: 60_000,
            },
        });
        assert!(live_ttl.status.ok, "{live_ttl:?}");
        let expired_ttl = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::CommonExpire {
                key: "expired".to_string(),
                ttl_ms: 0,
            },
        });
        assert!(expired_ttl.status.ok, "{expired_ttl:?}");

        reset_hash_batch_expansions();
        let live = engine.batch_hash_multi_get_compact_protobuf(BatchHashMultiGetRequest {
            shard_id: 1,
            keys: vec!["live".to_string()],
            fields: vec!["value".to_string()],
        });
        let live = crate::hash_lane_wire::decode_get_response(&live).unwrap();
        assert!(live.status.ok, "{live:?}");
        assert_eq!(live.rows[0].0, vec![Some(b"live".to_vec())]);
        assert_eq!(hash_batch_expansions(), 0);

        reset_hash_batch_expansions();
        let expired = engine.batch_hash_multi_get_compact_protobuf(BatchHashMultiGetRequest {
            shard_id: 1,
            keys: vec!["expired".to_string()],
            fields: vec!["value".to_string()],
        });
        let expired = crate::hash_lane_wire::decode_get_response(&expired).unwrap();
        assert!(expired.status.ok, "{expired:?}");
        assert_eq!(expired.rows[0].0, vec![None]);
        assert_eq!(hash_batch_expansions(), 1);
    }

    #[test]
    fn the_compact_read_visits_each_projected_value_once() {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let keys = ["first", "second", "third"];
        let fields = ["alpha", "beta", "gamma", "delta"];
        for key in keys {
            let stored = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashMultiSet {
                    key: key.to_string(),
                    entries: fields
                        .iter()
                        .map(|field| (field.to_string(), format!("{key}-{field}").into_bytes()))
                        .collect(),
                },
            });
            assert!(stored.status.ok, "{stored:?}");
        }

        execute_on_shard::reset_projected_value_visits_for_test();
        let direct = engine.batch_hash_multi_get_compact_protobuf(BatchHashMultiGetRequest {
            shard_id: 1,
            keys: keys.iter().map(ToString::to_string).collect(),
            fields: fields.iter().map(ToString::to_string).collect(),
        });
        assert_eq!(
            execute_on_shard::projected_value_visits_for_test(),
            (keys.len() * fields.len()) as u64
        );

        let owned = engine.batch_hash_multi_get_compact(BatchHashMultiGetRequest {
            shard_id: 1,
            keys: keys.iter().map(ToString::to_string).collect(),
            fields: fields.iter().map(ToString::to_string).collect(),
        });
        assert_eq!(direct, crate::hash_lane_wire::encode_get_response(&owned));
    }
}

impl TemporalEngine {
    pub fn read_stream(&self, request: StreamReadRequest) -> StreamReadResponse {
        let data: Result<Vec<u8>, String> = match request.stream_kind {
            StreamKind::Block => self
                .block_store
                .read_logical_range(request.block_slab_id, request.offset, request.size)
                .map_err(|err| err.to_string()),
            StreamKind::Index => {
                // Serve the complete current index through the funnel (live in-memory on
                // the delta path, base file otherwise), then slice the requested window.
                // Preserves the original missing-file -> error semantics.
                self.load_served_index_bytes(request.shard_id)
                    .map_err(|err| err.to_string())
                    .map(|bytes| {
                        let start = request.offset as usize;
                        let end = start.saturating_add(request.size as usize).min(bytes.len());
                        if start >= bytes.len() {
                            Vec::new()
                        } else {
                            bytes[start..end].to_vec()
                        }
                    })
            }
            StreamKind::Wal => self
                .wal_store
                .read_range(request.shard_id, request.offset, request.size)
                .map_err(|err| err.to_string()),
            StreamKind::IndexLog => self
                .index_log_store
                .read_range(request.shard_id, request.offset, request.size)
                .map_err(|err| err.to_string()),
        };
        match data {
            Ok(data) => StreamReadResponse {
                status: Status::ok(),
                data,
            },
            Err(err) => StreamReadResponse {
                status: Status::error("stream_read_failed", err.to_string()),
                data: Vec::new(),
            },
        }
    }

    pub fn scan_stream(&self, request: ScanStreamRequest) -> ScanStreamResponse {
        if request.start_offset > request.end_offset {
            return ScanStreamResponse {
                status: Status::error("invalid_stream_range", "start_offset is after end_offset"),
                records: Vec::new(),
                end_of_stream: true,
            };
        }
        // A zero budget means "no budget named", not "a budget of zero bytes".
        //
        // The byte-addressed kinds below clamp the window to `max_bytes`, so zero clamped the
        // read to nothing: no records, and `end_of_stream` FALSE, because the end of the window
        // had not been reached. A caller walking `while !end_of_stream` then asked again at the
        // same offset, for ever -- a walk that cannot advance.
        //
        // The record-framed kinds never had this. `scan_collect` keeps its first record whatever
        // the budget says (`total > 0 &&`), for exactly this reason, and its comment says so. That
        // rule belongs to the whole surface rather than one half of it: the two halves answered
        // one and zero records to the same zero budget. The rest of this tree already reads an
        // unset budget as no limit rather than as a limit of nothing.
        let max_bytes = if request.max_bytes == 0 {
            u64::MAX
        } else {
            request.max_bytes
        };
        let size = request
            .end_offset
            .saturating_sub(request.start_offset)
            .min(max_bytes);
        if request.stream_kind == StreamKind::Wal || request.stream_kind == StreamKind::IndexLog {
            let records = match request.stream_kind {
                StreamKind::Wal => self
                    .wal_store
                    .scan_bounded(
                        request.shard_id,
                        request.start_offset,
                        request.end_offset,
                        max_bytes,
                    )
                    .map_err(|err| err.to_string()),
                StreamKind::IndexLog => self
                    .index_log_store
                    .scan_bounded(
                        request.shard_id,
                        request.start_offset,
                        request.end_offset,
                        max_bytes,
                    )
                    .map_err(|err| err.to_string()),
                StreamKind::Index | StreamKind::Block => unreachable!(),
            };
            return match records {
                // `truncated` is the whole point of asking: the walk stops both when the window
                // ends and when max_bytes runs out, and this used to answer "end of stream" for
                // either. A caller reading a range larger than its budget was handed a prefix
                // and told it had the lot.
                Ok((records, truncated)) => ScanStreamResponse {
                    status: Status::ok(),
                    records: records
                        .into_iter()
                        .map(|(offset, data)| StreamRecord { offset, data })
                        .collect(),
                    end_of_stream: !truncated,
                },
                Err(err) => ScanStreamResponse {
                    status: Status::error("stream_scan_failed", err.to_string()),
                    records: Vec::new(),
                    end_of_stream: true,
                },
            };
        }
        let read = self.read_stream(StreamReadRequest {
            shard_id: request.shard_id,
            stream_kind: request.stream_kind,
            block_slab_id: request.block_slab_id,
            offset: request.start_offset,
            size,
        });
        // A byte-addressed read is capped the same way -- `size` above is the window clamped to
        // max_bytes -- so it ends the stream when it reached the offset that was asked for.
        //
        // It also ends when the read came back with NOTHING. That case used to fall through to
        // the arithmetic below, where zero bytes can never reach `end_offset`, so a scan that
        // found nothing answered end_of_stream FALSE. A caller walking `while !end_of_stream`
        // advances by the bytes it was handed, is handed none, asks again at the same offset and
        // is told the same thing -- a walk that cannot terminate.
        //
        // All three byte-addressed kinds can land here. `Index` returns an empty window for a
        // start at or past the end of the served index, and `logical_range_from_slab` does the
        // same for `Block` and `Page` on both its raw and its framed path.
        //
        // An empty answer means the stream ended inside the window rather than that nothing was
        // asked for. A window of zero width (`start_offset == end_offset`, which the check above
        // permits) is the one case where nothing WAS asked for, and it already answered true by
        // the arithmetic below -- `start + 0 >= end` holds when the two are equal -- so the new
        // clause agrees with it rather than changing it. Everywhere else `size` is at least one
        // byte, because a zero budget has already been read as no budget.
        //
        // This is the rule the record-framed half already follows: `scan_bounded` reports
        // `truncated` only when the BUDGET cut the walk short, so a walk that simply ran out of
        // records reports the end of the stream. The two halves now answer alike.
        let end_of_stream = !read.status.ok
            || read.data.is_empty()
            || request
                .start_offset
                .saturating_add(read.data.len() as u64)
                >= request.end_offset;
        ScanStreamResponse {
            status: read.status.clone(),
            records: if read.status.ok && !read.data.is_empty() {
                vec![StreamRecord {
                    offset: request.start_offset,
                    data: read.data,
                }]
            } else {
                Vec::new()
            },
            end_of_stream,
        }
    }

    fn visit_batch_hash_multi_get(
        &self,
        request: BatchHashMultiGetRequest,
        mut visit: impl FnMut(
            usize,
            Result<execute_on_shard::ProjectedHashValues, Status>,
        ),
    ) -> Result<(), Status> {
        let BatchHashMultiGetRequest {
            shard_id,
            keys,
            fields,
        } = request;
        if keys.is_empty() {
            return Ok(());
        }

        let projection_plan = container_blocks::Utf8ProjectionPlan::new(&fields);
        let captured = self.shards.with_state_mut(shard_id, |shard| {
            let Some(shard) = shard else {
                return Err(Status::error(
                    "shard_not_loaded",
                    "shard is not loaded on this server",
                ));
            };
            let config = self.configs.get(shard_id).unwrap_or_default();
            let info = self.request_shard_info(
                shard_id,
                config.table_read_qps.filter(|limit| *limit > 0).is_some(),
            );
            if !replaying_wal() && info.recovering {
                return Err(Status::error(
                    "shard_not_loaded",
                    "shard is recovering (WAL replay in progress)",
                ));
            }

            // Lazy expiry is a mutating read and retains the generic batch's WAL/index handling. A
            // live deadline does not mutate anything, so it stays on the projection path instead of
            // expanding every row into an owned command and cloning the shared fields per entity.
            let requested_key_expired = if shard.expires_at_ms().is_empty() {
                false
            } else {
                let now = resolve_now_ms();
                keys.iter().any(|key| {
                    shard
                        .expires_at_ms()
                        .get(key.as_str())
                        .is_some_and(|expires_at| *expires_at <= now)
                })
            };
            if requested_key_expired {
                return Ok(None);
            }

            let start_routing_bucket = info.start_routing_bucket;
            let end_routing_bucket = info.end_routing_bucket;
            if !(self.wal_store.flat_append() && shard.promote_scan_done) {
                self.promote_scans
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if promote_model_maps_to_bucket_index_authority(
                    shard_id,
                    shard,
                    start_routing_bucket,
                    end_routing_bucket,
                ) {
                    reconcile_secondary_views_from_bucket_index(&self.block_store, shard);
                }
                if self.wal_store.flat_append() && shard_has_model_entries(shard) {
                    shard.promote_scan_done = true;
                }
            }

            let quota_checks_enabled = self.shard_quota_checks_enabled(shard_id);
            let read_admission_enabled =
                !admission_limits(shard_id, false, &config, info.table_name.as_deref()).is_empty();
            let enforce_foreground_limits = !raft_applying() && !replaying_wal();
            let mut projection_scratch = container_blocks::Utf8ProjectionScratch::new();
            let mut snapshot = execute_on_shard::PreparedHashBatch::new(keys.len());
            let mut wal_snapshot = None;
            let mut slab_snapshot = None;
            let recency_now = now_ms();
            for (index, key) in keys.iter().enumerate() {
                let rejected = if enforce_foreground_limits
                    && (quota_checks_enabled || read_admission_enabled)
                {
                    if quota_checks_enabled && !self.charge_quota(shard_id, quota::QuotaKind::Read) {
                        Some(Status::error(
                            "quota_exhausted",
                            format!("shard {shard_id} is over its read rate limit"),
                        ))
                    } else if read_admission_enabled {
                        self.check_admission(
                            shard_id,
                            false,
                            &config,
                            info.table_name.as_deref(),
                        )
                        .err()
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some(status) = rejected {
                    snapshot.push(index, 0, Err(status));
                    continue;
                }

                let routing_bucket =
                    block_routing_bucket(key, start_routing_bucket, end_routing_bucket);
                let plan = execute_on_shard::PreparedHashRead::prepare(
                    &self.cache.for_shard(shard_id),
                    shard_id,
                    shard,
                    key,
                    &fields,
                    &projection_plan,
                    &mut projection_scratch,
                    true,
                    snapshot.cache_budget(),
                );
                plan.pin_records(&mut wal_snapshot, &mut slab_snapshot, &self.block_store, shard_id, key, &fields, keys.len())
                    .map_err(|error| Status::error("slab_read_unavailable", error.to_string()))?;
                crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::RecencyStamp, || {
                    shard.bucket_recency.insert(routing_bucket, recency_now);
                });
                snapshot.push(index, routing_bucket, Ok(plan));
            }
            Ok(Some((snapshot, wal_snapshot, slab_snapshot, projection_scratch)))
        })?;
        let Some((snapshot, wal_snapshot, slab_snapshot, mut projection_scratch)) = captured
        else {
            #[cfg(test)]
            HASH_BATCH_EXPANSIONS.with(|count| count.set(count.get().saturating_add(1)));
            let response = self.batch_execute(BatchExecuteRequest {
                shard_id,
                commands: keys
                    .into_iter()
                    .map(|key| Command::HashMultiGet {
                        key,
                        fields: fields.clone(),
                    })
                    .collect(),
            });
            if !response.status.ok {
                return Err(response.status);
            }
            for (index, item) in response.responses.into_iter().enumerate() {
                if !item.status.ok {
                    visit(index, Err(item.status));
                    continue;
                }
                match item.response {
                    CommandResponse::Values { values } => visit(
                        index,
                        Ok(execute_on_shard::ProjectedHashValues::Owned(values)),
                    ),
                    _ => visit(
                        index,
                        Err(Status::error(
                            "unexpected_read_response",
                            "hash multi-get returned a non-values response",
                        )),
                    ),
                }
            }
            return Ok(());
        };

        #[cfg(test)]
        if let Some(after) = AFTER_PROJECTED_READ_PLAN.with(|slot| slot.borrow_mut().take()) {
            after();
        }
        for (index, bucket, result) in snapshot.into_rows() {
            visit(index, result.map(|plan| plan.load(&self.cache.for_shard(shard_id), &self.block_store, shard_id,
                bucket, &keys[index], &fields, &projection_plan, &mut projection_scratch)));
        }
        drop(wal_snapshot);
        drop(slab_snapshot);
        Ok(())
    }

    pub fn batch_hash_multi_get(
        &self,
        request: BatchHashMultiGetRequest,
    ) -> BatchExecuteResponse {
        let mut responses = Vec::with_capacity(request.keys.len());
        let status = match self.visit_batch_hash_multi_get(request, |_, result| {
            responses.push(match result {
                Ok(values) => ExecuteResponse {
                    status: Status::ok(),
                    response: CommandResponse::Values { values: values.into_owned() },
                },
                Err(status) => ExecuteResponse {
                    status,
                    response: CommandResponse::Empty,
                },
            });
        }) {
            Ok(()) => Status::ok(),
            Err(status) => status,
        };
        BatchExecuteResponse { status, responses }
    }

    /// Serve one shared field projection without expanding it into owned commands per row.
    pub fn batch_hash_multi_get_compact(
        &self,
        request: BatchHashMultiGetRequest,
    ) -> BatchHashMultiGetResponse {
        let field_count = request.fields.len();
        let mut rows = Vec::with_capacity(request.keys.len());
        let mut errors = Vec::new();
        let status = match self.visit_batch_hash_multi_get(request, |index, result| match result {
            Ok(values) => {
                rows.push(BatchHashMultiGetRow(values.into_owned()));
            }
            Err(status) => {
                errors.push(BatchHashMultiGetError { index, status });
                rows.push(BatchHashMultiGetRow(vec![None; field_count]));
            }
        }) {
            Ok(()) => Status::ok(),
            Err(status) => status,
        };
        BatchHashMultiGetResponse {
            status,
            rows,
            errors,
        }
    }

    /// Encode compact shared-field rows directly from retained packed frames.
    pub fn batch_hash_multi_get_compact_protobuf(
        &self,
        request: BatchHashMultiGetRequest,
    ) -> Vec<u8> {
        use crate::hash_lane_wire::{push_get_errors, push_get_row, push_get_status};
        let field_count = request.fields.len();
        let row_count = request.keys.len();
        let capacity = row_count
            .saturating_mul(field_count.saturating_add(1))
            .saturating_add(128);
        let mut body = Vec::with_capacity(capacity);
        push_get_status(&mut body, &Status::ok());

        let mut errors = Vec::new();
        let visited = self.visit_batch_hash_multi_get(request, |index, result| match result {
            Ok(values) => push_get_row(&mut body, values.len(), |cell| values.value_at(cell)),
            Err(status) => {
                errors.push(BatchHashMultiGetError { index, status });
                push_get_row(&mut body, field_count, |_| None);
            }
        });
        if let Err(status) = visited {
            return encode_hash_multi_get_error(status);
        }
        push_get_errors(&mut body, &errors);
        body
    }

    pub fn batch_execute(&self, request: BatchExecuteRequest) -> BatchExecuteResponse {
        self.batch_execute_inner(
            request.shard_id,
            &mut BatchCommandSource::Commands(request.commands.into_iter()),
            false,
            None,
            None,
            BatchExecutionOptions::default(),
        )
        .into_full()
    }

    pub(crate) fn batch_insert_cache_if_present(
        &self,
        request: BatchExecuteRequest,
        omitted: Vec<usize>,
    ) -> crate::sdk::CacheUploadCommit {
        let shard_id = request.shard_id;
        let missing = std::cell::RefCell::new(Vec::new());
        let mut commands = BatchCommandSource::Commands(request.commands.into_iter());
        let result = self.batch_execute_inner(
            shard_id,
            &mut commands,
            false,
            None,
            None,
            BatchExecutionOptions {
                omitted_cache_rows: Some((&omitted, &missing)),
                ..Default::default()
            },
        );
        let needed = missing.into_inner();
        if needed.is_empty() {
            return crate::sdk::CacheUploadCommit::Complete(result.into_full());
        }
        let BatchCommandSource::Commands(commands) = commands else { unreachable!() };
        crate::sdk::CacheUploadCommit::NeedValues {
            request: BatchExecuteRequest { shard_id, commands: commands.collect() },
            indexes: needed,
        }
    }

    pub(crate) fn batch_read_strings(
        &self,
        request: BatchExecuteRequest,
    ) -> (BatchExecuteResponse, Vec<(usize, bytes::Bytes)>) {
        let mut result = self.batch_execute_inner(
            request.shard_id,
            &mut BatchCommandSource::Commands(request.commands.into_iter()),
            false,
            None,
            None,
            BatchExecutionOptions { retain_string_values: true, ..Default::default() },
        );
        let strings = std::mem::take(&mut result.retained_strings);
        (result.into_full(), strings)
    }

    /// Execute a batch with synchronous storage regardless of the shard's async setting.
    ///
    /// This is the batch counterpart to `execute_durable`: commands share one shard lock,
    /// crash-atomic WAL group, durability barrier, index-log append, and embedding-index publish.
    pub fn batch_execute_durable(&self, request: BatchExecuteRequest) -> BatchExecuteResponse {
        self.batch_execute_inner(
            request.shard_id,
            &mut BatchCommandSource::Commands(request.commands.into_iter()),
            false,
            Some(false),
            None,
            BatchExecutionOptions::default(),
        )
        .into_full()
    }

    pub(crate) fn batch_execute_shared_hash_rows(
        &self,
        request: BatchHashMultiSetRequest,
    ) -> (BatchConditionalWriteResponse, Vec<String>) {
        if !crate::wal::wal_data_only_enabled() {
            return (
                BatchConditionalWriteResponse {
                    status: Status::error(
                        "data_only_wal_required",
                        "shared hash rows require the data-only WAL",
                    ),
                    applied: 0,
                    skipped: 0,
                    errors: Vec::new(),
                },
                Vec::new(),
            );
        }
        let mut completed_keys = Vec::with_capacity(request.rows.len());
        let ttl_ms = request.ttl_ms;
        let response = self.batch_execute_inner(
            request.shard_id,
            &mut BatchCommandSource::SharedHashRows {
                entries: request
                    .fields
                    .into_iter()
                    .map(|field| (field, Vec::new()))
                    .collect(),
                ttl_ms,
                rows: request.rows.into_iter(),
                completed_keys: &mut completed_keys,
            },
            true,
            None,
            Some(false),
            BatchExecutionOptions::default(),
        )
        .into_compact();
        (response, completed_keys)
    }

    /// Execute timestamp-conditioned packed hash rows without retaining a second copy of every
    /// value solely for the command-WAL fallback. Applied rows stage a complete packed block, so
    /// the default data-only WAL can recover them from outcomes; rejected rows never enter the
    /// WAL. The caller keeps this mode limited to that homogeneous request shape.
    pub(crate) fn batch_execute_packed_hash_rows(
        &self,
        request: BatchHashTimestampSetRequest,
    ) -> (BatchConditionalWriteResponse, Vec<String>) {
        if !crate::wal::wal_data_only_enabled() {
            return (
                BatchConditionalWriteResponse {
                    status: Status::error(
                        "data_only_wal_required",
                        "shared timestamp rows require the data-only WAL",
                    ),
                    applied: 0,
                    skipped: 0,
                    errors: Vec::new(),
                },
                Vec::new(),
            );
        }
        let (response, completed_keys) = self.execute_shared_timestamp_rows(request, Some(true));
        (response.into_compact(), completed_keys)
    }

    pub(crate) fn batch_execute_packed_hash_rows_ordered(
        &self,
        request: BatchHashTimestampSetRequest,
    ) -> BatchExecuteResponse {
        self.execute_shared_timestamp_rows(request, None).0.into_full()
    }

    fn execute_shared_timestamp_rows(
        &self,
        request: BatchHashTimestampSetRequest,
        conditional_counts: Option<bool>,
    ) -> (BatchExecutionResult, Vec<String>) {
        let mut completed_keys = Vec::with_capacity(request.rows.len());
        let response = self.batch_execute_inner(
            request.shard_id,
            &mut BatchCommandSource::SharedTimestampRows {
                entries: request
                    .fields
                    .into_iter()
                    .map(|field| (field, Vec::new()))
                    .collect(),
                timestamp_field: Some(request.timestamp_field),
                ttl_ms: request.ttl_ms,
                rows: request.rows.into_iter(),
                completed_keys: &mut completed_keys,
            },
            true,
            None,
            conditional_counts,
            BatchExecutionOptions::default(),
        );
        (response, completed_keys)
    }

    pub(crate) fn batch_execute_borrowed_hash_rows(
        &self,
        request: BorrowedHashTimestampRequest<'_>,
    ) -> (BatchConditionalWriteResponse, Vec<String>) {
        if !crate::wal::wal_data_only_enabled() {
            return self.batch_execute_packed_hash_rows(request.into_owned());
        }
        let mut completed_keys = Vec::with_capacity(request.rows.len());
        let response = self.batch_execute_inner(request.shard_id,
            &mut BatchCommandSource::BorrowedTimestampRows {
                entries: request.fields.into_iter().map(|field| (field, Vec::new())).collect(),
                timestamp_field: Some(request.timestamp_field), ttl_ms: request.ttl_ms,
                rows: request.rows.into_iter(), current_values: Vec::new(),
                completed_keys: &mut completed_keys,
            }, true, None, Some(true), BatchExecutionOptions::default()).into_compact();
        (response, completed_keys)
    }

    fn batch_execute_inner(
        &self,
        shard_id: ShardId,
        command_source: &mut BatchCommandSource<'_>,
        reuse_hash_command_metadata: bool,
        async_storage_override: Option<bool>,
        compact_conditional: Option<bool>,
        options: BatchExecutionOptions<'_>,
    ) -> BatchExecutionResult {
        let reuse_hash_command_metadata =
            reuse_hash_command_metadata && crate::wal::wal_data_only_enabled();
        // Every command here executes through `execute_on_shard`, which STAGES an outcome item,
        // and the records this path appends are built from the commands -- so nothing ever took
        // what was staged. Those items stayed in the thread's buffer, and the next write on that
        // thread appended them as its own doing. Threads are reused across requests, so "the next
        // write" is routinely a different request entirely.
        //
        // A guard rather than a drain at the end, because this function returns early on a
        // missing shard and on a failed durable commit, and those exits leaked too. Discarding is
        // correct while batch records carry their commands: replay re-executes them, so the items
        // describe work that is already accounted for.
        struct DrainStagedOnExit;
        impl Drop for DrainStagedOnExit {
            fn drop(&mut self) {
                let _ = super::block_in_wal::take_outcomes();
            }
        }
        let _drain_staged = DrainStagedOnExit;
        let command_count = options.max_commands.unwrap_or(usize::MAX).min(command_source.command_count());
        let mut results = BatchResultCollector::new(command_count, compact_conditional);
        if command_count == 0 {
            return results.finish(Status::ok());
        }
        let _slab_target_scope = crate::storage_config::SlabTargetScope::new();
        let prepared = self.shards.with_state_mut(shard_id, |shard| {
            let Some(shard) = shard else {
                // returns a BATCH-LEVEL topology error with ZERO CmdResponse entries when the
                // partition is missing/not-primary (a topology error: the client should
                // refresh its shard map), not an OK batch full of per-command errors. The Rust client
                // treats a batch-level shard_not_loaded status as topology-retryable
                // (client/client_retry.rs status_is_topology_retryable) and refreshes + retries -- but it
                // keys on the batch-level status, which the old ok+N-errors shape left ok, so the
                // client never refreshed and kept hitting the wrong node. Return it batch-level.
                return Err(results.finish(Status::error(
                    "shard_not_loaded",
                    "shard is not loaded on this server",
                )));
            };
            let mut config = self.configs.get(shard_id).unwrap_or_default();
            if let Some(async_storage) = async_storage_override {
                Arc::make_mut(&mut config).async_storage = async_storage;
            }
            let table_admission_enabled = config
                .table_read_qps
                .filter(|limit| *limit > 0)
                .or_else(|| config.table_write_qps.filter(|limit| *limit > 0))
                .is_some();
            let info = self.request_shard_info(shard_id, table_admission_enabled);
            let quota_checks_enabled = self.shard_quota_checks_enabled(shard_id);
            let read_admission_enabled =
                !admission_limits(shard_id, false, &config, info.table_name.as_deref()).is_empty();
            let write_admission_enabled =
                !admission_limits(shard_id, true, &config, info.table_name.as_deref()).is_empty();
            let enforce_foreground_limits = !raft_applying() && !replaying_wal();
            // Mirror execute_with_storage_override: a shard replaying its WAL on load is present
            // but not yet serving. Reject the whole batch with a retryable status so batch writes
            // cannot interleave with replay (anchor regression / double-apply) -- the batch path
            // must not be a hole around the single-execute recovery gate. Replay itself never
            // routes through batch_execute, but replaying_wal() is checked for symmetry.
            if !replaying_wal() && info.recovering {
                // Batch-level topology-retryable error with empty responses, as above (returns a
                // partition-level error here, not a per-command one), so the client refreshes topology
                // and retries rather than seeing an ok batch of failed commands.
                return Err(results.finish(Status::error(
                        "shard_not_loaded",
                        "shard is recovering (WAL replay in progress)",
                    )));
            }
            let readonly = info.readonly;
            let start_routing_bucket = info.start_routing_bucket;
            let end_routing_bucket = info.end_routing_bucket;
            // Phase-1 flat-append fast-skip, the same one `execute_with_storage_override` applies to
            // single commands. Without it the batch path pays the reconcile scan on EVERY batch, and
            // that scan walks and CLONES every live model-map entry in the shard just to re-confirm
            // that `bucket_index` -- which each mutating command already upserts before returning --
            // is in sync. Measured on a 290 MB store, that made an ingest 1.65 s of pure proxy CPU
            // against 0.15 s on a 26 MB one, and it was the single hottest frame in a stack profile
            // of the write path. Every mem0 write arrives here, so the guarded path was the one that
            // mattered and the unguarded one was the one being used.
            //
            // `promote_scan_done` is `#[serde(skip)]`, so a freshly loaded shard still pays exactly
            // one full reconcile before the skip engages, and with the gate off the scan runs on
            // every batch precisely as before.
            if !(self.wal_store.flat_append() && shard.promote_scan_done) {
                self.promote_scans
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if promote_model_maps_to_bucket_index_authority(
                    shard_id,
                    shard,
                    start_routing_bucket,
                    end_routing_bucket,
                ) {
                    reconcile_secondary_views_from_bucket_index(&self.block_store, shard);
                }
                // Latch only once the shard actually holds model-map state: `promote` returns false
                // without establishing anything on an empty shard, so guarding on non-emptiness
                // avoids latching before the first real write.
                if self.wal_store.flat_append() && shard_has_model_entries(shard) {
                    shard.promote_scan_done = true;
                }
            }
            let mut mutated_any = false;
            let mut pending_barrier_seq = None;
            // Set if any command in this batch rebuilt the bucket index, which invalidates the
            // per-batch record of touched buckets and forces the full sweep below.
            let mut rebuilt_bucket_index = false;
            let mut wal_commands = Vec::new();
            if let Some((omitted, missing)) = options.omitted_cache_rows {
                let BatchCommandSource::Commands(commands) = &*command_source else {
                    unreachable!("cache upload uses owned commands");
                };
                let commands = commands.as_slice();
                // A control-state row could add a related deadline to another
                // row in this batch. Require all payloads for that key space.
                let related_keys = commands.iter().any(|command| matches!(
                    command, Command::StringSetConditional { key, .. }
                        if key.starts_with("control_state:")
                ));
                let mut missing = missing.borrow_mut();
                missing.extend(omitted.iter().copied().filter(|&index| {
                    let Command::StringSetConditional { key, .. } = &commands[index] else {
                        unreachable!("cache upload uses conditional string inserts");
                    };
                    related_keys
                        || shard.string_address(key.as_str()).is_none()
                        || expired_now(shard, key)
                }));
                if !missing.is_empty() {
                    // No commands or payloads have been consumed yet. Do not
                    // prepare or apply any row while a payload is outstanding.
                    return Err(results.finish(Status::ok()));
                }
            }
            let mut staged_string_payloads = Vec::new();
            let wal_data_only = crate::wal::wal_data_only_enabled();
            static DEFER_STRING_WAL: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            let defer_string_wal = crate::env_flag::startup_value(&DEFER_STRING_WAL, || {
                crate::env_flag::env_bool("TS_WAL_DEFER_STRING_PAYLOAD", false)
            });
            #[cfg(test)]
            let defer_string_wal = defer_string_wal || DEFER_STRING_WAL_FOR_TEST.with(std::cell::Cell::get);
            let mut fallback_prior_claims = BTreeMap::<u32, (bool, u64, bool)>::new();
            let mut wal_payloads_elided = false;
            let mut context_embedding_commands = Vec::new();
            // Shared rows can be served from retained WAL frames while materialization is deferred.
            // This changes materialization only: the configured synchronous commit still fsyncs.
            let defer_shared_hash_materialization = reuse_hash_command_metadata
                && command_source.recycles_commands()
                && !wal_legacy_recovery()
                && config.maxmemory_bytes.is_none();
            let hash_storage_async = config.async_storage || defer_shared_hash_materialization;
            if options.defer_barrier && !defer_shared_hash_materialization {
                return Err(results.finish(Status::error("interleaved_write_unavailable",
                    "interleaved writes require retained data-only hash frames")));
            }
            // WAL-resident and bulk writes defer served-index persistence, so they do not consume the
            // per-key delta metadata below. Building it anyway clones every touched hash key and
            // field, then drops the complete batch without writing it.
            let persist_index_delta = !hash_storage_async && !bulk_ingest_mode();
            // Accumulate the object keys every mutating command in the batch touched, for the
            // single O(delta) index-log append below (delta path). Empty when the flag is off.
            let mut delta_command_keys: Vec<String> = Vec::new();
            // Did ANY command in this batch remove something? Only then does the per-key membership
            // capture below have anything to preserve -- see the single-command execute path, whose
            // guard this mirrors.
            let mut batch_membership_shrank = false;
            let mut batch_index_delta_plan = BatchIndexDeltaPlan::default();
            // Every container element any command in this batch added or replaced. Unlike the
            // element names above this is never downgraded to `None`: it is a list of elements, not a
            // claim that the whole record is a pure upsert, so one non-upsert command in the batch
            // does not make the others' identities uncarryable.
            let mut batch_touched_container_elements: Vec<TouchedContainerElement> = Vec::new();
            let mut dirty_propagation_keys = BTreeSet::new();
            let owned_shared_hash_fields = options.shared_hash_fields.is_none().then(|| command_source.shared_hash_entries()
                .filter(|_| reuse_hash_command_metadata)
                .and_then(|entries| super::container_blocks::SharedHashFields::new(
                    entries.iter().map(|(field, _)| field.as_str())))).flatten();
            let shared_hash_fields = options.shared_hash_fields.or(owned_shared_hash_fields.as_ref());
            // Readers cannot observe these indexes until the synchronous WAL append has registered
            // every frame. Conditional rows also retain the actual timestamp in the resident hint,
            // so another row in this batch never needs an unregistered frame for its comparison.
            let frame_cache = if read_filled_hash_cache_enabled()
                && defer_shared_hash_materialization
                && !config.async_storage
                && !bulk_ingest_mode()
                && !raft_applying()
                && !replaying_wal()
                && shared_hash_fields.is_some()
                && command_source.supports_read_filled_frames()
            {
                execute_on_shard::PackedFrameCache::ReadThrough
            } else {
                execute_on_shard::PackedFrameCache::Eager
            };
            for command_index in 0..command_count {
                let Some(mut command) = command_source.next_command() else { break };
                if !reuse_hash_command_metadata {
                    if let (Command::HashMultiSetIfTimestampOlder { entries, .. }, Some(values)) =
                        (&mut command, command_source.borrowed_hash_values())
                    {
                        for ((_, slot), value) in entries.iter_mut().zip(values) {
                            *slot = value.0.to_vec();
                        }
                    }
                }
                let write_command = is_write_command(&command);
                if readonly && write_command {
                    results.push_error(Status::error(
                        "readonly_shard",
                        "readonly shard rejects write command",
                    ));
                    command_source.recycle(command, false);
                    continue;
                }
                // Exempt under raft apply and under replay, as the single-command path is: a
                // follower that refuses what its leader committed diverges from the leader, and a
                // replay that refuses a record already in the log costs the whole shard load.
                //
                // Both are SYMMETRY here, deliberately and stated as such. Today neither reaches
                // this function -- execute_raft_apply_batch and batch_execute_replicated both loop
                // over the single-command path, and replay never batches -- exactly as the
                // recovering-shard gate above says of replaying_wal(). A future batched apply that
                // does route here would otherwise arrive at an ungated limit, and the failure it
                // produces (a follower quietly skipping a committed entry) is not one that shows up
                // as an error anywhere.
                if enforce_foreground_limits
                    && (quota_checks_enabled
                        || if write_command {
                            write_admission_enabled
                        } else {
                            read_admission_enabled
                        })
                {
                    // Charged per COMMAND, not per batch. The single-command path spends one token a
                    // command, and a batch is not one unit of work -- a limit that counted it as one
                    // would be escaped by batching, which is how most traffic arrives here.
                    let kind = if write_command {
                        quota::QuotaKind::Write
                    } else {
                        quota::QuotaKind::Read
                    };
                    if quota_checks_enabled && !self.charge_quota(shard_id, kind) {
                        results.push_error(Status::error(
                                "quota_exhausted",
                                format!(
                                    "shard {} is over its {} rate limit",
                                    shard_id,
                                    match kind {
                                        quota::QuotaKind::Write => "write",
                                        quota::QuotaKind::Read => "read",
                                    }
                                ),
                            ));
                        command_source.recycle(command, false);
                        continue;
                    }
                    let admission_enabled = if write_command {
                        write_admission_enabled
                    } else {
                        read_admission_enabled
                    };
                    if admission_enabled {
                        if let Err(status) = self.check_admission(
                            shard_id,
                            write_command,
                            &config,
                            info.table_name.as_deref(),
                        ) {
                            results.push_error(status);
                            command_source.recycle(command, false);
                            continue;
                        }
                    }
                }
                // Exempt under raft apply and under replay, as the single-command path is and for
                // the same reason. Symmetry here, on the same footing as the admission guard above:
                // neither reaches this function today.
                if enforce_foreground_limits
                    && write_command
                    && config
                        .maxmemory_bytes
                        // Current on-disk footprint (GC-decremented), not cumulative-ever
                        // bytes_written -- see the single-command execute path.
                        .map(|limit| self.block_store.slab_summary().total_known_physical_bytes >= limit)
                        .unwrap_or(false)
                {
                    results.push_error(Status::error(
                            "storage_quota_exceeded",
                            "shard maxmemory_bytes limit has been reached",
                        ));
                    command_source.recycle(command, false);
                    continue;
                }
                if let Err(status) = validate_command_preconditions(
                    &self.cache.for_shard(shard_id),
                    &self.block_store,
                    shard_id,
                    shard,
                    &command,
                ) {
                    results.push_error(status);
                    command_source.recycle(command, false);
                    continue;
                }
                let reuse_consumed_metadata = reuse_hash_command_metadata
                    && matches!(
                        &command,
                        Command::HashMultiSet { .. }
                            | Command::HashMultiSetIfTimestampOlder { .. }
                    );
                let shared_row_routing_bucket = reuse_consumed_metadata.then(|| match &command {
                    Command::HashMultiSet { key, .. }
                    | Command::HashMultiSetIfTimestampOlder { key, .. } => {
                        block_routing_bucket(key, start_routing_bucket, end_routing_bucket)
                    }
                    _ => unreachable!("only shared hash rows reuse command metadata"),
                });
                let shared_row_object_id = reuse_consumed_metadata.then(|| match &command {
                    Command::HashMultiSet { key, .. }
                    | Command::HashMultiSetIfTimestampOlder { key, .. } => {
                        stable_block_object_id(shard_id, "hash", key)
                    }
                    _ => unreachable!("only shared hash rows reuse command metadata"),
                });
                // Shared async hash rows return the consumed command as their post-write metadata.
                // Borrow its key below instead of cloning the same String into a one-element Vec.
                let defer_object_key_clone = reuse_consumed_metadata && !persist_index_delta;
                let mut owned_object_keys =
                    (!defer_object_key_clone).then(|| command_object_keys(&command));
                // Recycled shared rows must use data-only records. Other batches can
                // fall back after execution, so remember first-touch debt before mutation.
                if write_command && !reuse_consumed_metadata {
                    for key in owned_object_keys.as_deref().unwrap_or(&[]) {
                        let id = block_routing_bucket(key, start_routing_bucket, end_routing_bucket);
                        fallback_prior_claims.entry(id).or_insert_with(|| {
                            #[cfg(test)]
                            FALLBACK_CLAIM_CAPTURE_LOOKUPS.with(|count| count.set(count.get() + 1));
                            let logical = shard.dirty_objects.has_bucket(id);
                            shard.bucket_index.bucket_map.get(&id)
                                .map(|bucket| {
                                    ((bucket.dirty() || logical) && bucket.first_dirty_wal_sequence == 0,
                                     bucket.first_dirty_wal_sequence, false)
                                })
                                .unwrap_or((logical, 0, false))
                        });
                    }
                }
                let context_before = super::context_series_index::ContextSeriesBefore::capture(
                    shard, owned_object_keys.as_deref().unwrap_or(&[]),
                );
                let context_outcome_start = context_before.outcome_start();
                // Only a persisted served-index delta consumes this state. Async and bulk writes
                // defer that delta, so avoid even the map probes on their per-row path.
                let membership_before = persist_index_delta.then(|| {
                    key_state_before(
                        shard,
                        owned_object_keys
                            .as_deref()
                            .expect("persisted index delta owns command keys"),
                    )
                });
                let feature_trimmed_membership = persist_index_delta
                    && command_will_trim_feature_membership(
                        &command,
                        shard,
                        config.feature_max_size,
                    );
                // A successful async insert stages its original bytes. An insert with no
                // deadline for the key or its related records cannot mutate solely by expiry.
                // Keep only metadata until a mixed batch actually needs the command fallback.
                let mut staged_string = None;
                let cloned_post_write = match &command {
                    _ if reuse_consumed_metadata => None,
                    Command::StringSetConditional {
                        key, value, ttl_ms, condition: StringSetCondition::IfNotExists,
                        return_old: false, keep_ttl,
                    } if defer_string_wal && wal_data_only && config.async_storage && value.len() >= 1024 * 1024
                        && (shard.expires_at_ms().is_empty() || associated_record_keys(key)
                            .iter().all(|key| !shard.expires_at_ms().contains_key(key.as_str()))) =>
                    {
                        staged_string = Some(block_in_wal::staged_block_count());
                        Some(Command::StringSetConditional {
                            key: key.clone(),
                            value: Vec::new(),
                            ttl_ms: *ttl_ms,
                            condition: StringSetCondition::IfNotExists,
                            return_old: false,
                            keep_ttl: *keep_ttl,
                        })
                    }
                    _ => Some(command.clone()),
                };
                shard.feature_max_age_ms = config.feature_max_age_ms();
                let retained_string = match &command {
                    Command::StringGet { key }
                        if options.retain_string_values && !expired_now(shard, key) =>
                    {
                        bucket_store::bucket_index_block_address(shard, "string", key, None)
                            .and_then(|address| {
                                let bucket = block_routing_bucket(key, start_routing_bucket, end_routing_bucket);
                                let cache_key = read_block_key(shard_id, &address, Some(bucket));
                                self.cache.for_shard(shard_id).get_memory_bytes(&cache_key)
                            })
                    }
                    _ => None,
                };
                let omitted_cache_value = options.omitted_cache_rows
                    .is_some_and(|(indexes, _)| indexes.binary_search(&command_index).is_ok());
                let (outcome, returned_post_write, hash_index_filed) = match (retained_string, command) {
                    // The commit check resolved this NX at the beginning of the
                    // locked batch. An omitted value must never enter the writer.
                    (_, _) if omitted_cache_value => (
                        super::state::ExecuteOutcome {
                            response: CommandResponse::Integer { value: 0 },
                            mutated: false,
                        },
                        None,
                        None,
                    ),
                    (Some(value), _) => {
                        results.retained_strings.push((results.next_index, value));
                        (super::state::ExecuteOutcome {
                            response: CommandResponse::Bytes { value: None },
                            mutated: false,
                        }, None, None)
                    }
                    (None, Command::HashMultiSet { key, entries }) if reuse_consumed_metadata => {
                        let (outcome, metadata, filed) =
                            execute_on_shard::execute_hash_multi_set_reusing_metadata_at_bucket(
                                &self.cache.for_shard(shard_id),
                                &self.block_store,
                                shard_id,
                                shared_row_routing_bucket
                                    .expect("shared hash row has a routing bucket"),
                                shared_row_object_id.expect("shared hash row has an object id"),
                                shard,
                                hash_storage_async,
                                true,
                                key,
                                entries,
                                true,
                                shared_hash_fields,
                                frame_cache,
                            );
                        (outcome, Some(metadata), filed)
                    }
                    (None, Command::HashMultiSetIfTimestampOlder {
                        key,
                        timestamp_field,
                        timestamp_seconds,
                        timestamp_nanos,
                        ttl_ms,
                        entries,
                    }) if reuse_consumed_metadata => {
                        let (outcome, metadata, filed) =
                            execute_on_shard::execute_packed_conditional_hash_write_at_bucket(
                                &self.cache.for_shard(shard_id),
                                &self.block_store,
                                shard_id,
                                shared_row_routing_bucket
                                    .expect("shared timestamp row has a routing bucket"),
                                shared_row_object_id.expect("shared timestamp row has an object id"),
                                shard,
                                hash_storage_async,
                                key,
                                timestamp_field,
                                timestamp_seconds,
                                timestamp_nanos,
                                ttl_ms,
                                entries,
                                true,
                                shared_hash_fields,
                                command_source.borrowed_hash_values(),
                                frame_cache,
                            );
                        (outcome, Some(metadata), filed)
                    }
                    (None, Command::HashMultiSet { key, entries }) => {
                        // Preserve the per-execute hints normally published by execute_on_shard.
                        shard.control_coalesce_persist = config.control_coalesce_persist_enabled();
                        shard.control_state_max_size = config.control_state_max_size();
                        shard.control_distinct_sketch = config.control_distinct_sketch_enabled();
                        shard.set_listing_from_map = config.set_listing_from_map_enabled();
                        let (outcome, _, filed) =
                            execute_on_shard::execute_hash_multi_set_reusing_metadata(
                                &self.cache.for_shard(shard_id),
                                &self.block_store,
                                shard_id,
                                start_routing_bucket,
                                end_routing_bucket,
                                shard,
                                config.async_storage,
                                false,
                                key,
                                entries,
                            );
                        // Keep the original retained command for WAL and post-write metadata.
                        (outcome, None, filed)
                    }
                    (None, command) => (
                        execute_on_shard(
                            &self.cache.for_shard(shard_id),
                            &self.block_store,
                            config.feature_max_size,
                            config.async_storage,
                            config.control_rollup_enabled(),
                            config.control_coalesce_persist_enabled(),
                            config.control_state_max_size(),
                            config.control_distinct_sketch_enabled(),
                            config.trim_boundary_record_enabled(),
                            config.set_listing_from_map_enabled(),
                            shard_id,
                            start_routing_bucket,
                            end_routing_bucket,
                            shard,
                            command,
                        ),
                        None,
                        None,
                    ),
                };
                if outcome.mutated {
                    if let Some(ttl_ms) = command_source.shared_hash_ttl_ms() {
                        let command = returned_post_write
                            .as_ref()
                            .expect("shared hash write returns its metadata");
                        let Command::HashMultiSet { key, .. } = command else {
                            unreachable!("only shared hash rows carry a shared expiry")
                        };
                        execute_on_shard::apply_hash_expiry(
                            shard_id,
                            shared_row_routing_bucket
                                .expect("shared hash row has a routing bucket"),
                            shard,
                            key,
                            ttl_ms,
                        );
                    }
                }
                let mut command_for_post_write = Some(
                    returned_post_write
                        .or(cloned_post_write)
                        .expect("every batch command keeps post-write metadata"),
                );
                let command_for_post_write_ref = command_for_post_write
                    .as_ref()
                    .expect("post-write command remains available until WAL or recycle");
                let object_keys: &[String] = match owned_object_keys.as_deref() {
                    Some(keys) => keys,
                    None => match command_for_post_write_ref {
                        Command::HashMultiSet { key, .. }
                        | Command::HashMultiSetIfTimestampOlder { key, .. } => {
                            std::slice::from_ref(key)
                        }
                        _ => unreachable!("only shared hash rows defer their key clone"),
                    },
                };
                let payload_elided = reuse_consumed_metadata;
                if Self::command_updates_context_embedding(command_for_post_write_ref) {
                    context_embedding_commands.push(command_for_post_write_ref.clone());
                }
                // LRU recency: stamp the bucket(s) this command
                // touched, read or write, so eviction can prefer least-recently-used buckets.
                if let Some(routing_bucket) = shared_row_routing_bucket {
                    shard.bucket_recency.insert(routing_bucket, now_ms());
                } else {
                    let now = now_ms();
                    crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::RecencyStamp, || {
                        for_each_precomputed_touched_key(
                            command_for_post_write_ref,
                            object_keys,
                            |key| {
                                let recency_bucket = block_routing_bucket(
                                    key,
                                    start_routing_bucket,
                                    end_routing_bucket,
                                );
                                shard.bucket_recency.insert(recency_bucket, now);
                            },
                        );
                    });
                }
                if !outcome.mutated && write_command && !reuse_consumed_metadata {
                    // A declined attempt supplies no retained command. Recapture its state if a
                    // later write actually mutates this bucket, unless an earlier write owns it.
                    for key in object_keys {
                        let id = block_routing_bucket(key, start_routing_bucket, end_routing_bucket);
                        if fallback_prior_claims.get(&id).is_some_and(|claim| !claim.2) {
                            fallback_prior_claims.remove(&id);
                        }
                    }
                }
                if outcome.mutated {
                    mutated_any = true;
                    // Same question as the single-command path, through the SAME function: a
                    // membership shrink OR a deadline change. Two spellings of this test is how
                    // one of them keeps a bug the other fixed, so there is only one.
                    let command_state_changed = persist_index_delta
                        && (feature_trimmed_membership
                            || delta_key_state_change(
                                shard,
                                object_keys,
                                membership_before
                                    .as_ref()
                                    .expect("persisted index delta captured pre-write state")
                                    .as_slice(),
                            ));
                    batch_membership_shrank |= command_state_changed;
                    let hash_command = matches!(
                        command_for_post_write_ref,
                        Command::HashSet { .. }
                            | Command::HashMultiSet { .. }
                            | Command::HashMultiSetIfTimestampOlder { .. }
                            | Command::HashIncrBy { .. }
                            | Command::HashDelete { .. }
                    );
                    let written_element_names = (!hash_command || persist_index_delta)
                        .then(|| command_upsert_element_names(command_for_post_write_ref, shard))
                        .flatten();
                    if persist_index_delta {
                        batch_touched_container_elements.extend(command_touched_container_elements(
                            command_for_post_write_ref,
                            shard,
                        ));
                    }
                    let expiry_maintained_index =
                        matches!(command_for_post_write_ref, Command::CommonTtl { .. });
                    if object_keys.is_empty() && !expiry_maintained_index {
                        rebuild_bucket_block_ownership(
                            shard_id,
                            shard,
                            start_routing_bucket,
                            end_routing_bucket,
                        );
                    } else {
                        for object_key in object_keys {
                            // `mark_object_dirty` records the key together with the
                            // routing bucket it computes on the next line. Inserting it here as well
                            // was redundant when the set was flat and is wrong now: this site does
                            // not know the bucket, and a key filed without one belongs to no bucket.
                            let routing_bucket = shared_row_routing_bucket.unwrap_or_else(|| {
                                block_routing_bucket(object_key, start_routing_bucket, end_routing_bucket)
                            });
                            // An object that was already marked had its blocks pushed by that mark.
                            if crate::engine::storage_bucket_internals::mark_object_dirty_at_bucket_deferred(
                                shard, object_key, routing_bucket,
                            ) {
                                dirty_propagation_keys.insert(object_key.to_string());
                            }
                        }
                    }
                    // The same maintenance the single-command path does. An ingest's writes are
                    // split across both paths, which is why covering only the other one removed
                    // exactly half the rebuild work and left the rest: 2404 block visits per add
                    // became 1205, and stayed there until this site was covered too.
                    //
                    // Same two guards: every touched key must report that it synced, or the rebuild
                    // still runs; and an empty bucket_map still rebuilds, because maintenance updates
                    // an index rather than constructing one.
                    let maintained_bucket_index = if hash_index_filed.is_some()
                        || matches!(command_for_post_write_ref, Command::SetAdd { .. } | Command::SetAddMany { .. })
                    {
                        // These writers already filed the applied elements and swept tombstones.
                        true
                    } else if shard.bucket_index.bucket_map.is_empty() {
                        false
                    } else {
                        let narrow_hash = match command_for_post_write_ref {
                            // Removal already updates the index; it files no new live block.
                            Command::HashDelete { .. } => {
                                crate::engine::storage_bucket_internals::hash_delete_maintained()
                            }
                            Command::HashSet { key, field, .. }
                            | Command::HashIncrBy { key, field, .. } => {
                                match shared_row_routing_bucket {
                                    Some(routing_bucket) => crate::engine::storage_bucket_internals::sync_written_hash_fields_at_bucket(
                                        shard,
                                        shard_id,
                                        key,
                                        routing_bucket,
                                        shared_row_object_id.expect("shared hash row has an object id"),
                                        std::iter::once(field.as_str()),
                                    ),
                                    None => crate::engine::storage_bucket_internals::sync_written_hash_fields(
                                        shard,
                                        shard_id,
                                        key,
                                        std::iter::once(field.as_str()),
                                    ),
                                }
                            }
                            Command::HashMultiSet { key, entries }
                            | Command::HashMultiSetIfTimestampOlder { key, entries, .. } => {
                                match shared_row_routing_bucket {
                                    Some(routing_bucket) => crate::engine::storage_bucket_internals::sync_written_hash_fields_at_bucket(
                                        shard,
                                        shard_id,
                                        key,
                                        routing_bucket,
                                        shared_row_object_id.expect("shared hash row has an object id"),
                                        entries.iter().map(|(field, _)| field.as_str()),
                                    ),
                                    None => crate::engine::storage_bucket_internals::sync_written_hash_fields(
                                        shard,
                                        shard_id,
                                        key,
                                        entries.iter().map(|(field, _)| field.as_str()),
                                    ),
                                }
                            }
                            _ => false,
                        };
                        // Prefer the element names this command actually wrote. The whole-object sync
                        // below re-upserts every field the object holds, which is quadratic in that
                        // count; this is one upsert per written element name. It reports false when it
                        // cannot model the write, and the whole-object sync then runs.
                        let narrow = !hash_command
                            && match written_element_names.as_deref() {
                                Some(element_names) => {
                                    crate::engine::storage_bucket_internals::sync_blocks_for_written_element_names(
                                        shard,
                                        shard_id,
                                        element_names,
                                    )
                                }
                                None => false,
                            };
                        narrow_hash
                            || narrow
                            || (!object_keys.is_empty()
                                && object_keys.iter().enumerate().all(|(index, object_key)| {
                                    context_before.sync(
                                        shard, shard_id, object_key, index, context_outcome_start,
                                    )
                                }))
                    };
                    if persist_index_delta {
                        batch_index_delta_plan.record_command(
                            object_keys, written_element_names, command_state_changed,
                        );
                    }
                    if !expiry_maintained_index && !maintained_bucket_index
                        && !defer_bucket_index_reconstruct()
                        // A command that writes no block cannot have changed the block index, so a
                        // rebuild after one recomputes what it already held. The single-command path
                        // has always skipped it here; this path did not, so the same command walked
                        // the whole store when it arrived in a batch and nothing when it arrived
                        // alone -- measured at one visit per block in the shard, per command.
                        && !command_writes_no_block(command_for_post_write_ref)
                        && (!command_updates_bucket_index_directly(command_for_post_write_ref)
                            || shard.bucket_index.bucket_map.is_empty())
                    {
                        rebuild_bucket_first_index(
                            shard_id,
                            shard,
                            start_routing_bucket,
                            end_routing_bucket,
                        );
                        // The rebuild replaced bucket_map wholesale, so the record of which buckets
                        // this batch touched no longer describes it.
                        rebuilt_bucket_index = true;
                    }
                    if write_command {
                        wal_payloads_elided |= payload_elided;
                        if !command_source.recycles_commands() {
                            for key in object_keys {
                                let id = block_routing_bucket(key, start_routing_bucket, end_routing_bucket);
                                if let Some(claim) = fallback_prior_claims.get_mut(&id) {
                                    claim.2 = true;
                                }
                            }
                            if let Some(staged_index) = staged_string {
                                if block_in_wal::staged_block_count() != staged_index + 1 {
                                    return Err(results.finish(Status::error(
                                        "wal_commit_failed",
                                        "async string insert did not retain one WAL block",
                                    )));
                                }
                                staged_string_payloads.push((wal_commands.len(), staged_index));
                                #[cfg(test)]
                                DEFERRED_STRING_WAL_PAYLOADS.with(|count| count.set(count.get() + 1));
                            }
                            wal_commands.push(
                                command_for_post_write
                                    .take()
                                    .expect("post-write command is available for the WAL"),
                            );
                        }
                    }
                    // Claim qualification above also borrows these keys. Transfer them only
                    // after the command has been retained for the fallback WAL.
                    if persist_index_delta {
                        delta_command_keys.extend(
                            owned_object_keys
                                .take()
                                .expect("persisted index delta owns command keys"),
                        );
                    }
                }
                if let Some(command) = command_for_post_write.take() {
                    command_source.recycle(command, outcome.mutated);
                }
                results.push_success(outcome.response);
            }
            // Readers cannot observe the batch until this shard write guard is released.
            for key in dirty_propagation_keys {
                push_object_dirty_onto_its_existing_blocks(shard, &key);
            }
            if mutated_any {
                if rebuilt_bucket_index {
                    // The reconstruct on the line above already recomputed every bucket's object
                    // index from its block index, so the sweep's own rebuild would redo that identical
                    // scan. Flags still refresh; only the duplicate scan is dropped.
                    refresh_bucket_runtime_flags_after_reconstruct(shard);
                } else {
                    // Refresh only the buckets this batch disturbed. The full sweep is
                    // O(total blocks), so running it per batch left bulk ingest quadratic in the
                    // corpus -- with a smaller constant than the per-write sweep, but the same shape.
                    refresh_pending_bucket_runtime_flags(shard);
                }
                // Every write records a WAL entry before any block is written. async_storage only
                // changes whether the commit BLOCKS: sync -> fsync, async (or bulk backfill) ->
                // buffered, no fsync (a fire-and-forget commit).
                //
                // The batch is logged as ONE crash-atomic group: all commands are appended under a
                // single batch id and made durable by a SINGLE barrier (not a per-command fsync
                // loop). A crash mid-batch therefore leaves an incomplete trailing batch that replay
                // drops wholesale -- so a retry never double-applies a durable PREFIX of the batch,
                // which for a non-idempotent / time-unspecified command (FeatureAppend occur_time=0 ->
                // a fresh now on each apply) would otherwise duplicate points.
                let sync = !config.async_storage && !bulk_ingest_mode();
                // Use what the batch staged rather than discarding it. Every command here recorded
                // what it DID; writing the commands instead left those items in the thread's buffer
                // and put this whole path outside data-only, which is why a batch measured larger
                // than the same writes made separately.
                //
                // one record carrying every item, when the items can be found again after a crash --
                // the same rule a single write follows. Otherwise the commands go, as before.
                let staged_outcomes = super::block_in_wal::take_outcomes();
                let staged_blocks = super::block_in_wal::take_staged();
                // ASKED PER RESULT, not per batch -- see `wal::every_result_can_be_found_again`. This
                // was `sync || !staged_blocks.is_empty()`, which asked a per-result question at BATCH
                // granularity: one carried block anywhere in the batch answered it for every result in
                // the batch, and a measured batch left 12 of 20 acked results naming a block-store
                // address and nothing else while the rule called the batch recoverable.
                let recoverable =
                    crate::wal::every_result_can_be_found_again(&staged_outcomes, &staged_blocks);
                #[cfg(test)]
                let recoverable = recoverable && !FORCE_STRING_COMMAND_WAL.with(std::cell::Cell::get);
                let use_data_only = wal_data_only && !staged_outcomes.is_empty() && recoverable;
                if wal_payloads_elided && !use_data_only {
                    return Err(results.finish(Status::error(
                            "wal_commit_failed",
                            "packed hash outcomes were not recoverable from the data-only WAL",
                        )));
                }
                let oldest_unindexed_sequence = shard.applied_wal_sequence.unwrap_or_default().saturating_add(1);
                let concurrent_commit = sync
                    && use_data_only
                    && defer_shared_hash_materialization
                    && !persist_index_delta
                    && !raft_applying()
                    && !replaying_wal()
                    && (options.defer_barrier || self.concurrent_commit.load(std::sync::atomic::Ordering::Relaxed));
                let batch_result = if use_data_only {
                    self.wal_store
                        .append_batch_as_one_record_at(
                            shard_id,
                            staged_outcomes,
                            staged_blocks,
                            sync && !concurrent_commit,
                        )
                        .map(|(record, log_id)| {
                            if concurrent_commit {
                                pending_barrier_seq = Some(record.sequence);
                            }
                            shard.note_wal_application(record.sequence, record.sequence);
                            // Materialization and the commit barrier are independent. A durable
                            // shared-row batch can still need these locations after cache eviction.
                            let has_wal_resident_blocks = record.outcomes.iter().any(|item| {
                                item.resolved_address().is_some_and(|address| {
                                    crate::wal_record::is_wal_resident(address.block_slab_id())
                                })
                            });
                            if !sync || has_wal_resident_blocks
                                || (reuse_hash_command_metadata && !shard.wal_resident_blocks.is_empty())
                            {
                                let locations = match shared_hash_fields {
                                    Some(fields) => super::block_in_wal::register_shared_hash_record(
                                        &self.block_store, shard_id, &record.staged_blocks, &record.outcomes,
                                        log_id, record.sequence, &self.wal_store,
                                        fields.names(),
                                        shard,
                                    ),
                                    None => super::block_in_wal::register_record_with_outcomes(
                                        &self.block_store, shard_id, &record.staged_blocks, &record.outcomes,
                                        log_id, record.sequence, &self.wal_store,
                                    ),
                                };
                                for folded in locations {
                                    shard.wal_resident_blocks.insert(
                                        folded,
                                        super::state::WalResidentBlock {
                                            log_id,
                                            sequence: record.sequence,
                                        },
                                    );
                                }
                            }
                            for item in &record.outcomes {
                                if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&item.routing_bucket) {
                                    if bucket.first_dirty_wal_sequence == 0 {
                                        bucket.first_dirty_wal_sequence = oldest_unindexed_sequence.min(record.sequence);
                                    }
                                }
                            }
                        })
                } else {
                    for (command_index, staged_index) in staged_string_payloads {
                        let Command::StringSetConditional { value, .. } =
                            &mut wal_commands[command_index]
                        else {
                            unreachable!("only conditional string inserts defer payload copies");
                        };
                        value.extend_from_slice(&staged_blocks[staged_index].bytes);
                    }
                    self.wal_store
                        .append_batch_atomic_recorded(shard_id, wal_commands, sync, staged_blocks, staged_outcomes)
                        .map(|(records, carrier)| {
                            if let (Some(first), Some(last)) = (records.first(), records.last()) {
                                shard.note_wal_application(first.sequence, last.sequence);
                                // Only the successful atomic append supplies this boundary. Index
                                // persistence is optional; older unknown debt is not covered by it.
                                for (&id, &(unknown, prior, retained)) in &fallback_prior_claims {
                                    if !retained { continue; }
                                    let logical = shard.dirty_objects.has_bucket(id);
                                    if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&id) {
                                        if bucket.dirty() || logical {
                                            #[cfg(test)]
                                            FALLBACK_CLAIM_STAMPED_BUCKETS.with(|count| count.set(count.get() + 1));
                                            bucket.first_dirty_wal_sequence = if unknown {
                                                0
                                            } else {
                                                [prior, bucket.first_dirty_wal_sequence, first.sequence]
                                                    .into_iter().filter(|sequence| *sequence != 0)
                                                    .min().unwrap_or(0)
                                            };
                                        }
                                    }
                                }
                                if let Some(log_id) = carrier {
                                    let locations = super::block_in_wal::register_record_with_outcomes(
                                        &self.block_store, shard_id, &last.staged_blocks, &last.outcomes,
                                        log_id, last.sequence, &self.wal_store,
                                    );
                                    for folded in locations {
                                        shard.wal_resident_blocks.insert(folded,
                                            super::state::WalResidentBlock { log_id, sequence: last.sequence });
                                    }
                                }
                            }
                        })
                };
                if let Err(err) = batch_result {
                    if sync {
                        // A durable batch commit that failed is not durable; surface it rather than
                        // acking undurable writes (mirrors the single-command execute path).
                        return Err(results.finish(Status::error(
                                "wal_commit_failed",
                                format!("durable WAL batch commit failed: {err}"),
                            )));
                    } else {
                        tracing::error!(
                            shard_id,
                            error = %err,
                            "async WAL batch append failed: acked writes are NOT durable and will be \
                             lost on a crash before the next flush"
                        );
                    }
                }
                // Block/index materialization stays deferred to the background dump in
                // async and bulk modes (index_log/persist already no-op under bulk).
                if persist_index_delta && shard.checkpoint_wal_sequence().is_some() {
                    // The append receipts establish the applied boundary without
                    // consulting a log tail that may include unapplied records.
                    // Where this batch STARTS in the log, taken before the anchor moves.
                    //
                    // The claim stamped below has to be the bucket's OLDEST undumped write, and for a
                    // batch that is the FIRST record it appended, not the last. The previous
                    // anchor was captured before append -- and when some other path wrote without anchoring, the value
                    // is only lower, which retains more rather than less. A claim ABOVE a bucket's
                    // oldest undumped write is the direction that frees records it still needs.
                    let batch_first_wal_sequence = oldest_unindexed_sequence;
                    // The WAL half of what each bucket this batch dirtied holds over the log, stamped
                    // the way the single-command path stamps it (engine.rs, after its own append).
                    //
                    // Without it a batch-dirtied bucket reported NO CLAIM RECORDED, which the reclaim
                    // plan reads as unknown rather than as "needs nothing" -- so every such bucket
                    // landed in `missing_bucket_generations` and refused the whole plan until a dump
                    // happened to cover it. A dump is capped per round, so on a shard written through
                    // this path the two logs simply grew.
                    //
                    // Only when unset, for the same reason as the sibling: the field is the OLDEST
                    // undumped write, so a later batch into an already-dirty bucket must not move it.
                    // Fallback records were stamped from their actual receipt above, including
                    // preservation of unknown debt. Keep the existing data-only behavior here.
                    if use_data_only {
                        for key in &delta_command_keys {
                            let routing_bucket =
                                block_routing_bucket(key, start_routing_bucket, end_routing_bucket);
                            if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) {
                                if bucket.first_dirty_wal_sequence == 0 {
                                    bucket.first_dirty_wal_sequence = batch_first_wal_sequence;
                                }
                            }
                        }
                    }
                    // Append the blocks this batch changed (O(delta)) to the index-log (advances
                    // the sequence + populates the delta stream). The whole-index base rewrite is
                    // deferred to the next compaction point (see the single-command execute path).
                    // Collected only when something folds the record; see
                    // `command_index_record_is_foldable`.
                    let foldable = super::command_index_record_is_foldable();
                    let (items, upsert_record) = if foldable {
                        batch_index_delta_plan.collect(
                            shard, &delta_command_keys, start_routing_bucket, end_routing_bucket,
                        )
                    } else {
                        (Vec::new(), false.into())
                    };
                    // Capturing serializes every entry the per-key maps hold for each key, so
                    // appending to a posting of length N serialized all N -- 99.5% of the index log
                    // on a real corpus (3.53 GB against 16 MB for the same 20,001 messages). A write
                    // that only ADDED leaves nothing to resurrect, so it is skipped there, exactly as
                    // the single-command execute path already does.
                    let mut key_states = if foldable && batch_membership_shrank {
                        capture_key_states(shard, &delta_command_keys)
                    } else {
                        Vec::new()
                    };
                    // Carried whether or not the shrink capture ran, for the reason the
                    // single-command path states: the gate above asks about a shrink or a deadline,
                    // and a pure add -- the write whose element the fold could not restore -- is
                    // neither.
                    if foldable {
                        key_states.extend(
                            capture_container_element_states(shard, &batch_touched_container_elements)
                                .into_iter()
                                .map(crate::index_log::KeyState::from),
                        );
                    }
                    let appended_index_log_sequence = self
                        .index_log_store
                        .append_delta(
                            shard_id,
                            items,
                            key_states,
                            shard.applied_wal_sequence,
                            None,
                            upsert_record,
                            // Match single writes: the WAL is the default durability source.
                            // Legacy recovery still requires the index-log barrier.
                            !raft_applying() && !wal_single_barrier(),
                        )
                        .unwrap_or(0);
                    // The index-log half, and it is a SEPARATE half: the plan keeps two frontiers
                    // counted in two different sequences and requires both, so a bucket that can
                    // place itself in the WAL and not in the index log has still said nothing.
                    //
                    // `append_delta` returns 0 when it wrote nothing, which is exactly "no claim" --
                    // the same guard the single-command path uses.
                    if appended_index_log_sequence > 0 {
                        for key in &delta_command_keys {
                            let routing_bucket =
                                block_routing_bucket(key, start_routing_bucket, end_routing_bucket);
                            if let Some(mut bucket) =
                                shard.bucket_index.bucket_map.get_mut(&routing_bucket)
                            {
                                if bucket.first_dirty_index_log_sequence == 0 {
                                    bucket.first_dirty_index_log_sequence =
                                        appended_index_log_sequence;
                                }
                            }
                        }
                    }
                }
            }
            Ok((results, pending_barrier_seq, context_embedding_commands))
        });
        let (results, pending_barrier_seq, context_embedding_commands) = match prepared {
            Ok(batch) => batch,
            Err(response) => return response,
        };
        if let Some(sequence) = pending_barrier_seq.filter(|_| !options.defer_barrier) {
            if let Err(status) = self.commit_shared_row_barrier(shard_id, sequence) {
                return results.finish(status);
            }
        }
        self.publish_context_embedding_commands(&context_embedding_commands);
        let mut result = results.finish(Status::ok());
        result.pending_barrier_sequence = pending_barrier_seq;
        result
    }

    fn commit_shared_row_barrier(&self, shard_id: ShardId, sequence: u64) -> Result<(), Status> {
        #[cfg(test)]
        BEFORE_SHARED_ROW_COMMIT.with(|slot| {
            let observer = slot.borrow_mut().take();
            if let Some(observer) = observer {
                observer(self, shard_id, sequence);
            }
        });
        self.wal_store.commit_barrier(shard_id, sequence).map_err(|err| Status::error(
            "wal_commit_failed", format!("durable WAL batch commit barrier failed: {err}")))
    }

    pub fn batch_execute_replicated(
        &self,
        request: ReplicatedBatchExecuteRequest,
    ) -> ReplicatedBatchExecuteResponse {
        let mut responses = Vec::with_capacity(request.commands.len());
        let mut replication = Vec::with_capacity(request.commands.len());
        for command in request.commands {
            replication.push(
                self.replication_selection_report(&command.command, command.replication_mode),
            );
            responses.push(self.execute_replicated(ReplicatedExecuteRequest {
                shard_id: request.shard_id,
                command: command.command,
                replication_mode: command.replication_mode,
            }));
        }
        ReplicatedBatchExecuteResponse {
            status: Status::ok(),
            responses,
            replication,
        }
    }

    pub fn batch_execute_checked(
        &self,
        request: CheckedBatchExecuteRequest,
    ) -> CheckedBatchExecuteResponse {
        if let Err(status) = self.validate_load_version(request.shard_id, request.load_version) {
            return CheckedBatchExecuteResponse {
                status: status.clone(),
                response: BatchExecuteResponse {
                    status,
                    responses: Vec::new(),
                },
            };
        }
        let response = self.batch_execute(BatchExecuteRequest {
            shard_id: request.shard_id,
            commands: request.commands,
        });
        CheckedBatchExecuteResponse {
            status: response.status.clone(),
            response,
        }
    }

    pub fn export_index_bytes(&self, shard_id: ShardId) -> Result<Vec<u8>, std::io::Error> {
        // Route through the served-index funnel: on the delta path (and outside bulk) the
        // authoritative index is the live in-memory shard; otherwise fall back to the base
        // file, preserving the original missing-file -> Err contract that callers map to a
        // dump/publish failure status.
        self.load_served_index_bytes(shard_id)
    }

    pub fn publish_shard_index_snapshot(&self, shard_id: ShardId) -> Result<usize, Status> {
        self.publish_shard_index_snapshot_for_keys(shard_id, Vec::<String>::new())
    }

    /// Republish the named keys' log-resident blocks into the block store, and checkpoint the
    /// served index when one is due.
    ///
    /// ANSWERS WITH THE SERVED-INDEX BYTES THIS CALL WROTE, which is what it always answered --
    /// and that is now sometimes ZERO, because the checkpoint runs per published key rather than
    /// per call. See [`crate::engine::VISIBILITY_PUBLISH_INDEX_FLUSH_INTERVAL_DEFAULT`] for the
    /// interval and for why deferring the checkpoint loses nothing. Zero therefore means "this
    /// call wrote no index", which covers both the publish that found nothing log-resident and
    /// the publish whose checkpoint was deferred; it has never meant "nothing was published", and
    /// the blocks are republished either way before this returns.
    pub fn publish_shard_index_snapshot_for_keys(
        &self,
        shard_id: ShardId,
        selected_keys: impl IntoIterator<Item = String>,
    ) -> Result<usize, Status> {
        enum PublishTarget {
            String { key: String },
            Hash { key: String, field: String },
        }

        impl PublishTarget {
            /// The OBJECT key of the block, which is the key its routing bucket is derived from.
            ///
            /// A hash field's block is filed under the hash's key, not under the field -- the field
            /// is the block's ELEMENT NAME. Reading the bucket from the field would key the cache under
            /// a bucket nothing wrote.
            fn object_key(&self) -> &str {
                match self {
                    PublishTarget::String { key } => key,
                    PublishTarget::Hash { key, .. } => key,
                }
            }

            /// The ELEMENT of that object, which the comment above already calls the block's
            /// element name. It was named there and then thrown away; a read that resolves
            /// through a log record needs it to pick the right block out of the record.
            fn element_name(&self) -> Option<&str> {
                match self {
                    PublishTarget::String { .. } => None,
                    PublishTarget::Hash { field, .. } => Some(field),
                }
            }

            /// The MODEL KIND, which is the third term of the object's identity.
            ///
            /// Named here rather than at the read because the two variants ARE the two kinds, so a
            /// `match` at the call site would be this function written out again. The kind is not
            /// recoverable from the key or the element name: a `string` and a `hash` may share a key,
            /// and it is the kind that tells their blocks apart.
            fn kind(&self) -> &'static str {
                match self {
                    PublishTarget::String { .. } => "string",
                    PublishTarget::Hash { .. } => "hash",
                }
            }
        }

        let selected_keys = selected_keys
            .into_iter()
            .filter(|key| !key.trim().is_empty())
            .collect::<BTreeSet<_>>();
        let publish_all = selected_keys.is_empty();
        let Some(owner) = self.shards.handle(shard_id) else {
            return Err(Status::error("shard_not_loaded", "shard is not loaded on this server"));
        };
        let publish_targets = self.shards.with_handle_state(&owner, |shard| {
            let Some(shard) = shard else {
                return Err(Status::error(
                    "shard_not_loaded",
                    "shard is not loaded on this server",
                ));
            };
            let targets = if publish_all {
                let mut publish_targets = shard
                    .strings()
                    .iter()
                    .filter(|(_, slot)| crate::wal_record::is_wal_resident(slot.block_slab_id()))
                    .map(|(key, slot)| {
                        (PublishTarget::String { key: key.to_string() }, slot.address())
                    })
                    .collect::<Vec<_>>();
                publish_targets.extend(
                    shard
                        .bucket_index.hashes
                        .iter()
                        .flat_map(|(key, fields)| {
                            fields.iter().filter_map(move |(field, address)| {
                                crate::wal_record::is_wal_resident(address.block_slab_id()).then(|| {
                                    (
                                        PublishTarget::Hash {
                                            key: key.to_string(),
                                            field: field.to_string(),
                                        },
                                        address.clone(),
                                    )
                                })
                            })
                        })
                        .collect::<Vec<_>>(),
                );
                publish_targets
            } else {
                let mut publish_targets = Vec::new();
                for key in &selected_keys {
                    if let Some(address) = shard.string_address(key.as_str()) {
                        if crate::wal_record::is_wal_resident(address.block_slab_id()) {
                            publish_targets.push((
                                PublishTarget::String { key: key.clone() },
                                address,
                            ));
                        }
                    }
                    if let Some(fields) = shard.bucket_index.hashes.get(key) {
                        publish_targets.extend(fields.iter().filter_map(|(field, address)| {
                            crate::wal_record::is_wal_resident(address.block_slab_id()).then(|| {
                                (
                                    PublishTarget::Hash {
                                        key: key.clone(),
                                        field: field.to_string(),
                                    },
                                    address.clone(),
                                )
                            })
                        }));
                    }
                }
                publish_targets
            };
            Ok(targets)
        })?;
        let (start_routing_bucket, end_routing_bucket) = self.shard_routing_range(shard_id);
        let mut publish_records = Vec::with_capacity(publish_targets.len());
        for (target, address) in publish_targets {
            let routing_bucket = crate::engine::hashing::block_routing_bucket(
                target.object_key(),
                start_routing_bucket,
                end_routing_bucket,
            );
            if let Some(bytes) = read_block_bytes(
                &self.cache.for_shard(shard_id),
                &self.block_store,
                shard_id,
                &address,
                BlockIdentity::of(shard_id, target.kind(), target.object_key(), target.element_name()),
                Some(routing_bucket),
            ) {
                // Derived BEFORE `target` moves into the tuple: the terms are borrowed from it.
                let object_id =
                    stable_block_object_id(shard_id, target.kind(), target.object_key());
                publish_records.push((
                    target,
                    address.clone(),
                    bytes,
                    Some(object_id),
                    Some(routing_bucket),
                ));
            }
        }
        if publish_records.is_empty() {
            return Ok(0);
        }
        let append_records = publish_records
            .iter()
            // `publish_records` owns these bytes and outlives the append, so the store can
            // borrow them rather than take a copy of every block being published.
            // This republishes a block that already exists, so it keeps the id it already
            // has. A block id is an index inside its object; handing out a fresh one here
            // would give the object two blocks claiming the same position.
            .map(|(_, address, bytes, object_id, routing_bucket)| {
                (
                    bytes.as_slice(),
                    *object_id,
                    *routing_bucket,
                    address.block_id().unwrap_or_default() as u32,
                )
            })
            .collect::<Vec<BlockAppendRecord>>();
        let published_addresses = self
            .block_store
            .append_batch_with_block_metadata_for_shard(shard_id, append_records)
            .map_err(|err| Status::error("publish_visibility_failed", err.to_string()))?;
        let index_bytes = self.shards.with_handle_state_mut(&owner, |shard| {
            let Some(shard) = shard else {
                return Err(Status::error(
                    "shard_not_loaded",
                    "shard is not loaded on this server",
                ));
            };
            let mut published_object_keys = BTreeSet::new();
            for ((target, original, _, _, _), published) in
                publish_records.into_iter().zip(published_addresses)
            {
                match target {
                    PublishTarget::String { key } => {
                        // COMPARED AS AN ADDRESS, which is what `original` is. The row holds
                        // more than the address now, so comparing rows would make an unrelated
                        // field's change look like a concurrent write and skip the publish.
                        if shard.string_address(key.as_str()) != Some(original) {
                            continue;
                        }
                        upsert_bucket_index_block(
                            shard,
                            shard_id,
                            "string",
                            &key,
                            None,
                            published.clone(),
                            false,
                        );
                        published_object_keys.insert(key.clone());
                        // ONE COPY OF THE CHARACTERS. `into_boxed_str` was a free move of the
                        // caller's buffer, so converting it to a bare `Arc::from` would have
                        // ADDED an allocation rather than removed one. Take the handle the block
                        // index already holds, and allocate only when it has none.
                        let shared = shard
                            .bucket_index
                            .any_shared_object_key(&key);
                        let stored = shared.unwrap_or_else(|| std::sync::Arc::from(key));
                        shard.set_string_address(stored, &published);
                    }
                    PublishTarget::Hash { key, field } => {
                        let current = shard.bucket_index.hashes.get(&key).and_then(|fields| fields.get(&field));
                        if current != Some(&original) {
                            continue;
                        }
                        super::recorded_map::install_element::<super::recorded_map::HashKind>(
                            shard,
                            shard_id,
                            &key,
                            Some(field.clone()),
                            std::sync::Arc::from(&field[..]),
                            published.clone(),
                            false,
                            published,
                        );
                        published_object_keys.insert(key.clone());
                    }
                }
            }
            // COUNTED BEFORE THE SET IS CONSUMED BY THE LOOP BELOW. These are the keys whose
            // blocks this call actually relocated -- the ones that passed the concurrent-write
            // check above -- which is the unit the interval is counted in.
            let published_key_count = published_object_keys.len() as u64;
            for object_key in published_object_keys {
                clear_published_object_dirty_state(shard, &object_key);
            }
            refresh_bucket_runtime_flags(shard);
            // THE CHECKPOINT IS DUE PER PUBLISHED KEY, NOT PER PUBLISH.
            //
            // Re-encoding the whole served index costs about 47 bytes per RESIDENT key -- 376,012
            // encoded bytes to publish ONE key at 8,000 keys, measured by
            // `what_one_visibility_publish_writes_grows_with_the_store_not_the_publish`, against a
            // figure that does not move when the named set widens 256-fold on a fixed store -- so
            // a checkpoint per call charges the whole store to whatever the call happened to
            // name. `publish_index_flush_countdown` spends this call's published keys against the
            // engine's interval and only encodes when they run it out, which bounds the index
            // bytes ONE published key can be charged instead of bounding nothing.
            //
            // SAFE BECAUSE THE RELOCATED ROWS ARE ALREADY DURABLE BY REPLAY, which is the same
            // ground the write path's deferred index sync stands on. This publish does not retire
            // the relocated blocks' registrations and does not clear any bucket's
            // `first_dirty_wal_sequence` -- that is written to zero at exactly one site, and only
            // by a durable dump -- so both WAL retention floors still sit below the records it
            // rewrote, and a checkpoint that lands late, lands stale or never lands is re-derived
            // by replaying them.
            // `a_deferred_publish_checkpoint_still_reloads_with_the_published_values` drives that
            // rather than asserting it.
            //
            // THE COUNTDOWN IS SPENT WHETHER OR NOT THE CALL IS DUE, and reloaded only on a
            // checkpoint, so the calls between two checkpoints sum to the interval rather than
            // resetting whenever a call happens to name one key.
            shard.publish_index_flush_countdown = shard
                .publish_index_flush_countdown
                .saturating_sub(published_key_count);
            Ok(if shard.publish_index_flush_countdown == 0 && shard.checkpoint_wal_sequence().is_some() {
                shard.publish_index_flush_countdown =
                    self.visibility_publish_index_flush_interval();
                let publication = self.checkpoint_publications.capture(shard_id);
                Some((serialize_index(shard), publication))
            } else {
                None
            })
        })?;
        // `None` when this call's published keys did not run the countdown out -- see the
        // countdown above. The index-log anchor goes with the index and not without it: an anchor
        // record carries the digest and length of the index file it names, so there is nothing for
        // it to name on a call that wrote no index.
        let Some((index_bytes, publication)) = index_bytes else {
            return Ok(0);
        };
        if !self.persist_captured_index_bytes(shard_id, &index_bytes, &publication)
            .map_err(|err| Status::error("publish_visibility_failed", err.to_string()))?
        {
            return Ok(0);
        }
        Ok(index_bytes.len())
    }
}

#[cfg(test)]
#[path = "batch_wal_barrier_tests.rs"]
mod batch_wal_barrier_tests;
