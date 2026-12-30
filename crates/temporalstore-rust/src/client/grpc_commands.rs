// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::sdk::v1::{self, command::Kind, CommandResultKind as ResultKind};
use std::future::Future;

impl TemporalStoreTable {
    pub(super) fn execute_native_grpc(
        &self,
        command: &Command,
    ) -> Result<ExecuteResponse, ClientError> {
        let command = encode_command(command)?;
        let table = self.clone();
        let response = match run_grpc(async move { table.execute_grpc(command).await }) {
            Err(ClientError::WriteNotStarted(message)) => {
                return Ok(ExecuteResponse {
                    status: Status::error("raft_write_not_started", message),
                    response: CommandResponse::Empty,
                });
            }
            result => result?,
        };
        let status = decode_status(response.status)?;
        if !status.ok {
            return Ok(ExecuteResponse {
                status,
                response: CommandResponse::Empty,
            });
        }
        decode_response(response.response.ok_or_else(invalid_response)?)
    }

    pub(super) fn batch_execute_native_grpc(
        &self,
        commands: Vec<Command>,
    ) -> Result<BatchExecuteResponse, ClientError> {
        let commands = commands
            .iter()
            .map(encode_command)
            .collect::<Result<Vec<_>, _>>()?;
        let table = self.clone();
        let response = run_grpc(async move { table.batch_execute_grpc(commands).await })?;
        Ok(BatchExecuteResponse {
            status: decode_status(response.status)?,
            responses: response
                .responses
                .into_iter()
                .map(decode_response)
                .collect::<Result<_, _>>()?,
        })
    }
}

fn run_grpc<T: Send + 'static>(
    future: impl Future<Output = Result<T, ClientError>> + Send + 'static,
) -> Result<T, ClientError> {
    let runtime = super::metadata_grpc::runtime()?;
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    runtime.spawn(async move {
        let _ = sender.send(future.await);
    });
    receiver
        .recv()
        .map_err(|error| ClientError::Status(error.to_string()))?
}

fn encode_command(command: &Command) -> Result<v1::Command, ClientError> {
    let kind = match command {
        Command::StringLen { key } => Kind::StringLen(v1::StringLen { key: key.clone() }),
        Command::CommonTtl { key } => Kind::CommonTtl(v1::CommonTtl { key: key.clone() }),
        Command::HashGetAll { key } => Kind::HashGetAll(v1::HashGetAll { key: key.clone() }),
        Command::StringGetRange { key, start, end } => Kind::StringGetRange(v1::StringGetRange {
            key: key.clone(),
            start: *start,
            end: *end,
        }),
        Command::FeatureAggQuery {
            key,
            start_ms,
            end_ms,
            aggregator,
            count,
        } => Kind::FeatureAggQuery(v1::FeatureAggregateQuery {
            key: key.clone(),
            start_ms: *start_ms,
            end_ms: *end_ms,
            aggregator: aggregator.clone(),
            count: count.map(|count| count as u64),
        }),
        Command::FeatureProtoAggQuery {
            key,
            start_ms,
            end_ms,
            aggregator,
            count,
        } => Kind::FeatureProtoAggQuery(v1::FeatureAggregateQuery {
            key: key.clone(),
            start_ms: *start_ms,
            end_ms: *end_ms,
            aggregator: aggregator.clone(),
            count: count.map(|count| count as u64),
        }),
        _ => {
            return crate::shared_store::command_to_sdk_proto(command).ok_or_else(|| {
                ClientError::InvalidRequest("command has no gRPC representation".to_owned())
            })
        }
    };
    Ok(v1::Command { kind: Some(kind) })
}

fn invalid_response() -> ClientError {
    ClientError::Status("invalid or unsupported gRPC command response".to_owned())
}

#[cfg(test)]
#[path = "feature_reduce_rpc_tests.rs"]
mod feature_reduce_rpc_tests;

fn decode_status(status: Option<v1::Status>) -> Result<Status, ClientError> {
    let status = status.ok_or_else(invalid_response)?;
    Ok(Status {
        ok: status.ok,
        code: status.code,
        message: status.message,
    })
}

fn decode_response(response: v1::CommandResponse) -> Result<ExecuteResponse, ClientError> {
    let status = decode_status(response.status)?;
    if !status.ok {
        return Ok(ExecuteResponse {
            status,
            response: CommandResponse::Empty,
        });
    }
    let kind = ResultKind::try_from(response.result_kind).map_err(|_| invalid_response())?;
    let response = match kind {
        ResultKind::Empty => CommandResponse::Empty,
        ResultKind::Bytes => CommandResponse::Bytes {
            value: response
                .value_present
                .ok_or_else(invalid_response)?
                .then_some(response.value),
        },
        ResultKind::Integer => CommandResponse::Integer {
            value: response.integer.ok_or_else(invalid_response)?,
        },
        ResultKind::Aggregate => CommandResponse::Aggregate {
            value: response.integer.ok_or_else(invalid_response)?,
        },
        ResultKind::Members => CommandResponse::Members {
            members: response.values,
        },
        ResultKind::Values => {
            let count = response.values.len();
            let presence = response
                .values_present
                .filter(|bits| bits.len() == count.div_ceil(8))
                .ok_or_else(invalid_response)?;
            let values = response
                .values
                .into_iter()
                .enumerate()
                .map(|(index, value)| {
                    (presence[index / 8] & (1 << (index % 8)) != 0).then_some(value)
                })
                .collect();
            CommandResponse::Values { values }
        }
        ResultKind::HashEntries if response.entry_names.len() == response.values.len() => {
            CommandResponse::HashEntries {
                entries: response
                    .entry_names
                    .into_iter()
                    .zip(response.values)
                    .collect(),
            }
        }
        ResultKind::FeaturePoints => CommandResponse::FeaturePoints {
            points: response
                .feature_points
                .into_iter()
                .map(|point| crate::types::FeaturePoint {
                    timestamp_ms: point.timestamp_ms,
                    value: point.value,
                })
                .collect(),
        },
        ResultKind::SequenceRows => CommandResponse::SequenceRows {
            rows: response
                .sequence_rows
                .into_iter()
                .map(|row| crate::types::SequenceFeatureRow {
                    timestamp_ms: row.timestamp_ms,
                    gid: row.gid,
                    action_type: row.action_type,
                    duration: row.duration,
                    author_id: row.author_id,
                })
                .collect(),
        },
        ResultKind::CellMergeReceipt => CommandResponse::CellMergeReceipt {
            samples_written: response.count,
            cells_created: response.cells_created,
            cells_merged: response.cells_merged,
            replayed: response.replayed,
        },
        ResultKind::WindowReduceRollupReceipt => CommandResponse::WindowReduceRollupReceipt {
            samples_before: response.samples_before,
            samples_after: response.count,
            cells_before: response.cells_before,
            cells_after: response.cells_after,
            cells_dropped: response.cells_dropped,
            buckets_folded: response.buckets_folded,
            buckets_remaining: response.buckets_remaining,
        },
        ResultKind::WindowReduceRemoveReceipt => CommandResponse::WindowReduceRemoveReceipt {
            samples_before: response.samples_before,
            samples_after: response.count,
            cells_before: response.cells_before,
            cells_removed: response.cells_removed,
        },
        ResultKind::WindowReduceRanking => CommandResponse::WindowReduceRanking {
            ranked: crate::sdk::ranked_cells_from_proto(response.ranked.ok_or_else(invalid_response)?)
                .map_err(|_| invalid_response())?,
        },
        ResultKind::WindowReduceRankings => CommandResponse::WindowReduceRankings {
            rankings: response
                .rankings
                .into_iter()
                .map(crate::sdk::ranked_cells_from_proto)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| invalid_response())?,
        },
        ResultKind::TemporalAggregate => CommandResponse::TemporalAggregate {
            value: response.temporal_aggregate_value,
            bucket_start_ms: response.temporal_aggregate_bucket_start_ms,
            has_value: response.temporal_aggregate_has_value,
            truncated: response.temporal_aggregate_truncated,
        },
        ResultKind::SequenceRowGroups => CommandResponse::SequenceRowGroups {
            groups: response
                .sequence_row_groups
                .into_iter()
                .map(|group| {
                    (
                        group.key,
                        group
                            .rows
                            .into_iter()
                            .map(|row| crate::types::SequenceFeatureRow {
                                timestamp_ms: row.timestamp_ms,
                                gid: row.gid,
                                action_type: row.action_type,
                                duration: row.duration,
                                author_id: row.author_id,
                            })
                            .collect(),
                    )
                })
                .collect(),
        },
        other if (other as i32) >= 30 && (other as i32) <= 47 => {
            crate::sdk::context_response_from_sdk(other, response.context_result)
                .ok_or_else(invalid_response)?
        }
        other if (other as i32) >= 54 && (other as i32) <= 58 => {
            crate::sdk::write_response_from_sdk(other, response.write_result)
                .ok_or_else(invalid_response)?
        }
        _ => return Err(invalid_response()),
    };
    Ok(ExecuteResponse { status, response })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_grpc_response_preserves_empty_values_and_result_kinds() {
        let variants = [
            CommandResponse::Bytes { value: None },
            CommandResponse::Bytes {
                value: Some(Vec::new()),
            },
            CommandResponse::Values {
                values: vec![None, Some(Vec::new()), Some(vec![0, 255])],
            },
            CommandResponse::HashEntries {
                entries: Vec::new(),
            },
            CommandResponse::Aggregate { value: -1 },
            CommandResponse::Integer { value: -1 },
            CommandResponse::Members {
                members: vec![vec![0, 255]],
            },
        ];
        for expected in variants {
            let reply =
                decode_response(crate::sdk::types_command_response_to_sdk(expected.clone()))
                    .unwrap();
            assert_eq!(reply.response, expected);
        }
    }
    // ---- the context reads: every field of every answer survives the wire -----------------------

    #[allow(deprecated)]
    fn t_node(s: u64) -> crate::types::ContextNode {
        crate::types::ContextNode {
            node_hash: 100 + s,
            parent_hash: 200 + s,
            kind: 3 + s as u32,
            canonical_name: format!("n{s}"),
            l0: format!("l{s}"),
            status: 4 + s as u32,
            last_event_time_ms: 500 + s,
            l1_ref: format!("r{s}"),
            raw_metadata_ref: format!("m{s}"),
            vector: vec![0.5, s as f32 + 0.25],
            embedding_model_hash: 600 + s,
            embedding_updated_at_ms: 700 + s,
            summary_vector: vec![1.5, 2.5 + s as f32],
            summary_vector_valid_from_ms: 800 + s,
            summary_vector_model_hash: 900 + s,
        }
    }

    #[allow(deprecated)]
    fn t_event(s: u64) -> crate::types::ContextEvent {
        crate::types::ContextEvent {
            event_id_hash: 10 + s,
            event_time_ms: 20 + s,
            ingestion_time_ms: 30 + s,
            kind: 5 + s as u32,
            event_type: 6 + s as u32,
            actor_hash: 40 + s,
            status: 7 + s as u32,
            valid_until_ms: 50 + s,
            confidence: 0.75,
            importance: 0.125 + s as f32,
            text: format!("text{s}"),
            source_ref: format!("src{s}"),
            related_node_hashes: vec![60 + s, 61 + s],
            compact_attrs: vec![1, 2, s as u8],
            vector: vec![0.25, 0.5 + s as f32],
            embedding_model_hash: 70 + s,
        }
    }

    fn t_entity(s: u64) -> crate::types::ContextEntity {
        crate::types::ContextEntity {
            entity_hash: 11 + s,
            node_hash: 12 + s,
            entity_type: 8 + s as u32,
            name: format!("name{s}"),
            value: format!("value{s}"),
            updated_at_ms: 13 + s,
            valid_from_ms: 14 + s,
            confidence: 0.625,
            source_event_hashes: vec![15 + s, 16 + s],
            vector: vec![0.75, 1.25 + s as f32],
            embedding_model_hash: 17 + s,
        }
    }

    fn t_summary(s: u64) -> crate::types::ContextSummary {
        crate::types::ContextSummary {
            node_hash: 21 + s,
            level: 2 + s as u32,
            text: format!("sum{s}"),
            valid_from_ms: 22 + s,
            vector: vec![0.5, 3.5 + s as f32],
            embedding_model_hash: 23 + s,
        }
    }

    fn t_compression(s: u64) -> crate::types::ContextCompressionEvent {
        crate::types::ContextCompressionEvent {
            compression_id_hash: 31 + s,
            node_hash: 32 + s,
            source_start_ms: 33 + s,
            source_end_ms: 34 + s,
            compressed_time_ms: 35 + s,
            summary: format!("comp{s}"),
        }
    }

    fn t_audit(s: u64) -> crate::types::ContextPackAudit {
        crate::types::ContextPackAudit {
            query_id: format!("q{s}"),
            session_hash: 41 + s,
            request_time_ms: 42 + s,
            query_hash: 43 + s,
            max_prompt_tokens: 44 + s as u32,
            selected_tokens: 45 + s as u32,
            selected_refs: vec![crate::types::ContextAuditRef {
                node_hash: 46 + s,
                event_time_ms: 47 + s,
                reason: format!("sel{s}"),
            }],
            blocked_refs: vec![
                crate::types::ContextAuditRef {
                    node_hash: 48 + s,
                    event_time_ms: 49 + s,
                    reason: format!("blk{s}"),
                },
                crate::types::ContextAuditRef {
                    node_hash: 58 + s,
                    event_time_ms: 59 + s,
                    reason: format!("blkb{s}"),
                },
            ],
        }
    }

    fn t_index_ref(s: u64) -> crate::types::ContextIndexRef {
        crate::types::ContextIndexRef {
            primary_node_hash: 51 + s,
            primary_event_time_ms: 52 + s,
            event_id_hash: 53 + s,
        }
    }

    fn t_child_ref(s: u64) -> crate::types::ContextChildRef {
        crate::types::ContextChildRef {
            parent_hash: 54 + s,
            child_hash: 55 + s,
            updated_at_ms: 56 + s,
        }
    }

    fn t_dirty(s: u64) -> crate::types::ContextDirtyNode {
        crate::types::ContextDirtyNode {
            node_hash: 61 + s,
            first_event_time_ms: 62 + s,
            last_event_time_ms: 63 + s,
            reason: 3 + s as u32,
            propagate_depth: 4 + s as u32,
            mark_count: 65 + s,
        }
    }

    fn context_answers() -> Vec<(&'static str, CommandResponse)> {
        use crate::types::{
            ContextNodeVectorProjection as Proj, ContextSummaryVector as SumVec,
            ContextTraversedNode as Trav,
        };
        vec![
            ("nodes", CommandResponse::ContextNodes { nodes: vec![t_node(1), t_node(2)] }),
            ("nodes empty", CommandResponse::ContextNodes { nodes: vec![] }),
            ("events", CommandResponse::ContextEvents { object_key: "ok1".into(), events: vec![t_event(1), t_event(2)] }),
            ("index refs", CommandResponse::ContextIndexRefs { object_key: "ok2".into(), refs: vec![t_index_ref(1), t_index_ref(2)] }),
            ("intersection", CommandResponse::ContextIndexIntersection { refs: vec![t_index_ref(3)], matched_index_count: 7, scanned_ref_count: 8, deduped_ref_count: 9 }),
            ("pack audits", CommandResponse::ContextPackAudits { object_key: "ok3".into(), audits: vec![t_audit(1), t_audit(2)] }),
            ("summary dirty", CommandResponse::ContextSummaryDirtyNodes { object_key: "ok4".into(), nodes: vec![t_dirty(1), t_dirty(2)] }),
            ("embedding dirty", CommandResponse::ContextEmbeddingDirtyNodes { object_key: "ok5".into(), nodes: vec![t_dirty(3)], tenant_hashes: vec![91, 92] }),
            ("embedding dirty no tenants", CommandResponse::ContextEmbeddingDirtyNodes { object_key: "ok5".into(), nodes: vec![t_dirty(3)], tenant_hashes: vec![] }),
            ("entity found", CommandResponse::ContextEntity { object_key: "ok6".into(), entity: Some(t_entity(1)) }),
            ("entity absent", CommandResponse::ContextEntity { object_key: "ok6".into(), entity: None }),
            ("entities", CommandResponse::ContextEntities { object_key: "ok7".into(), entities: vec![t_entity(2), t_entity(3)] }),
            ("child refs created", CommandResponse::ContextChildRefs { object_key: "ok8".into(), refs: vec![t_child_ref(1)], created: Some(true) }),
            ("child refs not created", CommandResponse::ContextChildRefs { object_key: "ok8".into(), refs: vec![t_child_ref(1)], created: Some(false) }),
            ("child refs unknown", CommandResponse::ContextChildRefs { object_key: "ok8".into(), refs: vec![], created: None }),
            ("embeddings", CommandResponse::ContextNodeEmbeddings { embeddings: vec![(5, vec![0.5, 1.5]), (6, vec![2.5])] }),
            ("projections", CommandResponse::ContextNodeVectorProjections { projections: vec![Proj { node_hash: 1, vector: vec![0.5], embedding_model_hash: 2, summary_vector: vec![1.5, 2.5], summary_vector_same_as_node: true, summary_vector_valid_from_ms: 3, summary_vector_model_hash: 4 }, Proj { node_hash: 5, vector: vec![], embedding_model_hash: 6, summary_vector: vec![0.25], summary_vector_same_as_node: false, summary_vector_valid_from_ms: 7, summary_vector_model_hash: 8 }] }),
            ("traversed", CommandResponse::ContextTraversedNodes { nodes: vec![Trav { node_hash: 1, depth: 2, score: 0.875 }, Trav { node_hash: 3, depth: 4, score: -0.5 }], children_dropped_before_scoring: 12 }),
            ("summaries", CommandResponse::ContextSummaries { object_key: "ok9".into(), summaries: vec![t_summary(1), t_summary(2)] }),
            ("summary vectors", CommandResponse::ContextSummaryVectors { vectors: vec![SumVec { node_hash: 1, vector: vec![0.5, 1.5], embedding_model_hash: 9 }] }),
            ("compression", CommandResponse::ContextCompressionEvents { object_key: "ok10".into(), events: vec![t_compression(1), t_compression(2)], source_event_count: Some(13), truncated_source_events: Some(true) }),
            ("compression unknown counts", CommandResponse::ContextCompressionEvents { object_key: "ok10".into(), events: vec![], source_event_count: None, truncated_source_events: None }),
            ("blob chunk", CommandResponse::ContextResourceBlobChunk { payload_base64: "aGVsbG8=".into(), total_size: 5, eof: true }),
            ("blob chunk not eof", CommandResponse::ContextResourceBlobChunk { payload_base64: String::new(), total_size: 77, eof: false }),
            ("node context full", CommandResponse::ContextNodeContext { node_exists: true, node: Some(t_node(4)), overall_summary_exists: true, overall_summary: Some(t_summary(4)), cold_window_summaries: vec![t_compression(4), t_compression(5)] }),
            ("node context empty", CommandResponse::ContextNodeContext { node_exists: false, node: None, overall_summary_exists: false, overall_summary: None, cold_window_summaries: vec![] }),
        ]
    }

    #[test]
    fn a_context_read_answer_comes_back_field_for_field_over_the_wire() {
        use prost::Message;
        let mut kinds = std::collections::HashSet::new();
        let answers = context_answers();
        assert!(answers.len() >= 18, "every context answer is covered");
        for (name, expected) in answers {
            let proto = crate::sdk::types_command_response_to_sdk(expected.clone());
            assert!(proto.status.as_ref().unwrap().ok, "{name}: {:?}", proto.status);
            kinds.insert(proto.result_kind);
            // Through the real bytes, so a field the message does not carry is gone before decode.
            let wire = proto.encode_to_vec();
            let proto = v1::CommandResponse::decode(wire.as_slice()).unwrap();
            let reply = decode_response(proto).unwrap_or_else(|e| panic!("{name}: {e:?}"));
            assert_eq!(reply.response, expected, "{name}");
        }
        assert_eq!(kinds.len(), 18, "each of the 18 answers has its own result kind");
    }

    #[test]
    fn a_context_answer_whose_kind_and_message_disagree_is_refused() {
        let mut proto = crate::sdk::types_command_response_to_sdk(CommandResponse::ContextEvents {
            object_key: "k".into(),
            events: vec![],
        });
        proto.result_kind = v1::CommandResultKind::ContextEntities as i32;
        assert!(decode_response(proto).is_err());
        let mut proto = crate::sdk::types_command_response_to_sdk(CommandResponse::ContextEvents {
            object_key: "k".into(),
            events: vec![],
        });
        proto.context_result = None;
        assert!(decode_response(proto).is_err());
    }

    // ---- the context WRITES and SequenceBatchQuery: the same test shape as the reads above -----

    fn write_answers() -> Vec<(&'static str, CommandResponse)> {
        vec![
            ("object key", CommandResponse::ContextObjectKey { object_key: "ok1".into() }),
            ("object key empty", CommandResponse::ContextObjectKey { object_key: String::new() }),
            (
                "extracted event write",
                CommandResponse::ContextExtractedEventWrite {
                    event_object_key: "ev1".into(),
                    index_object_keys: vec!["ix1".into(), "ix2".into()],
                    written_index_count: 2,
                },
            ),
            (
                "extracted event write no indexes",
                CommandResponse::ContextExtractedEventWrite {
                    event_object_key: "ev2".into(),
                    index_object_keys: vec![],
                    written_index_count: 0,
                },
            ),
            (
                "resource blob upload",
                CommandResponse::ContextResourceBlobUpload { upload_token: "tok1".into(), bytes_total: 4096 },
            ),
            (
                "resource blob committed",
                CommandResponse::ContextResourceBlobCommitted { uri: "s3://b/k".into(), size_bytes: 777, content_hash: 42 },
            ),
            (
                "resource blob swept",
                CommandResponse::ContextResourceBlobSwept { scanned: 100, deleted: 7 },
            ),
            ("resource blob swept zero", CommandResponse::ContextResourceBlobSwept { scanned: 0, deleted: 0 }),
        ]
    }

    #[test]
    fn a_context_write_answer_comes_back_field_for_field_over_the_wire() {
        use prost::Message;
        let mut kinds = std::collections::HashSet::new();
        let answers = write_answers();
        assert!(answers.len() >= 5, "every context write answer is covered");
        for (name, expected) in answers {
            let proto = crate::sdk::types_command_response_to_sdk(expected.clone());
            assert!(proto.status.as_ref().unwrap().ok, "{name}: {:?}", proto.status);
            kinds.insert(proto.result_kind);
            let wire = proto.encode_to_vec();
            let proto = v1::CommandResponse::decode(wire.as_slice()).unwrap();
            let reply = decode_response(proto).unwrap_or_else(|e| panic!("{name}: {e:?}"));
            assert_eq!(reply.response, expected, "{name}");
        }
        assert_eq!(kinds.len(), 5, "each of the 5 write answers has its own result kind");
    }

    #[test]
    fn a_context_write_answer_whose_kind_and_message_disagree_is_refused() {
        let mut proto =
            crate::sdk::types_command_response_to_sdk(CommandResponse::ContextObjectKey { object_key: "k".into() });
        proto.result_kind = v1::CommandResultKind::ContextResourceBlobSwept as i32;
        assert!(decode_response(proto).is_err());
        let mut proto =
            crate::sdk::types_command_response_to_sdk(CommandResponse::ContextObjectKey { object_key: "k".into() });
        proto.write_result = None;
        assert!(decode_response(proto).is_err());
    }

    #[test]
    fn a_sequence_batch_query_answer_comes_back_field_for_field_over_the_wire() {
        use prost::Message;
        let expected = CommandResponse::SequenceRowGroups {
            groups: vec![
                (
                    "k1".to_string(),
                    vec![
                        crate::types::SequenceFeatureRow { timestamp_ms: 1, gid: 2, action_type: 3, duration: 4, author_id: 5 },
                        crate::types::SequenceFeatureRow { timestamp_ms: 6, gid: 7, action_type: 8, duration: 9, author_id: 10 },
                    ],
                ),
                ("k2".to_string(), vec![]),
            ],
        };
        let proto = crate::sdk::types_command_response_to_sdk(expected.clone());
        assert!(proto.status.as_ref().unwrap().ok, "{:?}", proto.status);
        assert_eq!(proto.result_kind, v1::CommandResultKind::SequenceRowGroups as i32);
        let wire = proto.encode_to_vec();
        let proto = v1::CommandResponse::decode(wire.as_slice()).unwrap();
        let reply = decode_response(proto).unwrap();
        assert_eq!(reply.response, expected);
    }

    // ---- TemporalAggregateQuery's request, and both commands' shared response, over gRPC ------

    #[test]
    fn a_temporal_aggregate_query_command_is_a_protobuf_message_and_comes_back_field_for_field() {
        use crate::types::TemporalAggregateOp;
        for op in [TemporalAggregateOp::Count, TemporalAggregateOp::Sum, TemporalAggregateOp::Min, TemporalAggregateOp::Max] {
            let command = crate::types::Command::TemporalAggregateQuery {
                key: "k".to_string(),
                metric: "m".to_string(),
                dimensions: vec![("region".to_string(), "us".to_string()), ("tier".to_string(), "gold".to_string())],
                bucket_width_ms: 60_000,
                start_ms: 1_000,
                end_ms: 100_000,
                op,
            };
            let proto = crate::shared_store::command_to_sdk_proto(&command).expect("must have a protobuf encoding");
            assert_eq!(crate::sdk::sdk_command_to_types(proto).unwrap(), command);
        }
    }

    #[test]
    fn a_temporal_aggregate_incr_command_is_still_a_protobuf_message_and_comes_back_field_for_field() {
        use crate::types::TemporalAggregateOp;
        let command = crate::types::Command::TemporalAggregateIncr {
            key: "k".to_string(),
            metric: "m".to_string(),
            dimensions: vec![("region".to_string(), "us".to_string())],
            timestamp_ms: 12_345,
            bucket_width_ms: 60_000,
            value: -9,
            op: TemporalAggregateOp::Max,
            ttl_ms: Some(60_000),
        };
        let proto = crate::shared_store::command_to_sdk_proto(&command).expect("must have a protobuf encoding");
        assert_eq!(crate::sdk::sdk_command_to_types(proto).unwrap(), command);
    }

    #[test]
    fn a_temporal_aggregate_answer_comes_back_field_for_field_over_the_wire() {
        use prost::Message;
        let answers = [
            ("incr, a value landed", CommandResponse::TemporalAggregate { value: 42, bucket_start_ms: 60_000, has_value: true, truncated: false }),
            ("incr, overflow answers no value", CommandResponse::TemporalAggregate { value: 0, bucket_start_ms: 60_000, has_value: false, truncated: false }),
            ("query, not truncated", CommandResponse::TemporalAggregate { value: -7, bucket_start_ms: 0, has_value: true, truncated: false }),
            ("query, truncated", CommandResponse::TemporalAggregate { value: 1_000, bucket_start_ms: 0, has_value: true, truncated: true }),
            ("query, empty window", CommandResponse::TemporalAggregate { value: 0, bucket_start_ms: 0, has_value: false, truncated: false }),
        ];
        for (name, expected) in answers {
            let proto = crate::sdk::types_command_response_to_sdk(expected.clone());
            assert!(proto.status.as_ref().unwrap().ok, "{name}: {:?}", proto.status);
            assert_eq!(proto.result_kind, v1::CommandResultKind::TemporalAggregate as i32, "{name}");
            let wire = proto.encode_to_vec();
            let proto = v1::CommandResponse::decode(wire.as_slice()).unwrap();
            let reply = decode_response(proto).unwrap_or_else(|e| panic!("{name}: {e:?}"));
            assert_eq!(reply.response, expected, "{name}");
        }
    }
}
