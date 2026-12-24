// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! EVERY READ COMMAND IN THIS SET NOW HAS A GRPC REQUEST SHAPE AND COMES BACK FIELD FOR FIELD.
//!
//! Each case fills every field with its own non-default value (the second case of a command
//! clears its optional fields and booleans), so a field the writer drops decodes as a default and
//! fails the equality, and a pair of fields swapped between each other fails it too. Each
//! command must also encode to its own `Kind`, or two commands could share one message.
#![allow(clippy::all)]
use super::*;

#[test]
fn a_read_command_maps_to_its_own_proto_message_and_back_field_for_field() {
    let cases: Vec<(&str, Command)> = vec![
        ("BucketPeek", Command::BucketPeek { key: "s1".to_string(), tokens: 2.5f64, capacity: 2.5f64, refill_per_sec: 2.5f64 }),
        ("ContextGetEntity", Command::ContextGetEntity { tenant_hash: 1002u64, node_hash: 1002u64, entity_hash: 1002u64 }),
        ("ContextGetNode", Command::ContextGetNode { tenant_hash: 1003u64, node_hash: 1003u64 }),
        ("ContextGetNodes", Command::ContextGetNodes { tenant_hash: 1004u64, node_hashes: vec![11u64, 26] }),
        ("ContextQueryChildren", Command::ContextQueryChildren { tenant_hash: 1005u64, parent_hash: 1005u64, limit: Some(45usize) }),
        ("ContextQueryChildren", Command::ContextQueryChildren { tenant_hash: 1005u64, parent_hash: 1005u64, limit: None }),
        ("ContextQueryCompressionEvents", Command::ContextQueryCompressionEvents { tenant_hash: 1006u64, node_hashes: vec![11u64, 28], start_time_ms: 1006u64, end_time_ms: 1006u64, limit: Some(46usize) }),
        ("ContextQueryCompressionEvents", Command::ContextQueryCompressionEvents { tenant_hash: 1006u64, node_hashes: vec![11u64, 28], start_time_ms: 1006u64, end_time_ms: 1006u64, limit: None }),
        ("ContextQueryEmbeddingDirty", Command::ContextQueryEmbeddingDirty { tenant_hash: 1007u64, node_hash: 1007u64, start_time_ms: 1007u64, end_time_ms: 1007u64, limit: Some(47usize) }),
        ("ContextQueryEmbeddingDirty", Command::ContextQueryEmbeddingDirty { tenant_hash: 1007u64, node_hash: 1007u64, start_time_ms: 1007u64, end_time_ms: 1007u64, limit: None }),
        ("ContextQueryEntities", Command::ContextQueryEntities { tenant_hash: 1008u64, node_hash: 1008u64, entity_hashes: vec![11u64, 30], limit: Some(48usize) }),
        ("ContextQueryEntities", Command::ContextQueryEntities { tenant_hash: 1008u64, node_hash: 1008u64, entity_hashes: vec![11u64, 30], limit: None }),
        ("ContextQueryEvents", Command::ContextQueryEvents { tenant_hash: 1009u64, node_hash: 1009u64, start_time_ms: 1009u64, end_time_ms: 1009u64, limit: Some(49usize), max_scan: Some(49usize), current_valid_only: true, as_of_ms: 1009u64, kinds: vec![3u32, 14], statuses: vec![3u32, 14], min_confidence: 10.25f32, min_importance: 10.25f32 }),
        ("ContextQueryEvents", Command::ContextQueryEvents { tenant_hash: 1009u64, node_hash: 1009u64, start_time_ms: 1009u64, end_time_ms: 1009u64, limit: None, max_scan: None, current_valid_only: false, as_of_ms: 1009u64, kinds: vec![3u32, 14], statuses: vec![3u32, 14], min_confidence: 10.25f32, min_importance: 10.25f32 }),
        ("ContextQueryEventsByIds", Command::ContextQueryEventsByIds { tenant_hash: 1010u64, node_hash: 1010u64, event_id_hashes: vec![11u64, 32], limit: Some(50usize) }),
        ("ContextQueryEventsByIds", Command::ContextQueryEventsByIds { tenant_hash: 1010u64, node_hash: 1010u64, event_id_hashes: vec![11u64, 32], limit: None }),
        ("ContextQueryIndex", Command::ContextQueryIndex { tenant_hash: 1011u64, index_name: "s11".to_string(), index_value_hash: 1011u64, scope_hash: 1011u64, start_time_ms: 1011u64, end_time_ms: 1011u64, limit: Some(51usize), time_bucket_ms: 3600000u64 }),
        ("ContextQueryIndex", Command::ContextQueryIndex { tenant_hash: 1011u64, index_name: "s11".to_string(), index_value_hash: 1011u64, scope_hash: 1011u64, start_time_ms: 1011u64, end_time_ms: 1011u64, limit: None, time_bucket_ms: 0u64 }),
        ("ContextQueryIndexIntersection", Command::ContextQueryIndexIntersection { tenant_hash: 1012u64, predicates: vec![crate::types::ContextIndexLookup { index_name: "ix12".to_string(), index_value_hash: 112, scope_hash: 212, start_time_ms: 312, end_time_ms: 412 }, crate::types::ContextIndexLookup { index_name: "iy".to_string(), index_value_hash: 2, scope_hash: 0, start_time_ms: 3, end_time_ms: 4 }], limit: Some(52usize) }),
        ("ContextQueryIndexIntersection", Command::ContextQueryIndexIntersection { tenant_hash: 1012u64, predicates: vec![crate::types::ContextIndexLookup { index_name: "ix12".to_string(), index_value_hash: 112, scope_hash: 212, start_time_ms: 312, end_time_ms: 412 }, crate::types::ContextIndexLookup { index_name: "iy".to_string(), index_value_hash: 2, scope_hash: 0, start_time_ms: 3, end_time_ms: 4 }], limit: None }),
        ("ContextQueryNodeContext", Command::ContextQueryNodeContext { tenant_hash: 1013u64, node_hash: 1013u64, summary_level: Some(22u32), as_of_ms: 1013u64, cold_start_time_ms: 1013u64, cold_end_time_ms: 1013u64, compression_limit: Some(53usize) }),
        ("ContextQueryNodeContext", Command::ContextQueryNodeContext { tenant_hash: 1013u64, node_hash: 1013u64, summary_level: None, as_of_ms: 1013u64, cold_start_time_ms: 1013u64, cold_end_time_ms: 1013u64, compression_limit: None }),
        ("ContextQueryNodeEmbeddings", Command::ContextQueryNodeEmbeddings { tenant_hash: 1014u64, node_hashes: vec![11u64, 36] }),
        ("ContextQueryNodeVectorProjections", Command::ContextQueryNodeVectorProjections { tenant_hash: 1015u64, node_hashes: vec![11u64, 37] }),
        ("ContextQueryPackAudit", Command::ContextQueryPackAudit { tenant_hash: 1016u64, session_hash: 1016u64, start_time_ms: 1016u64, end_time_ms: 1016u64, limit: Some(56usize) }),
        ("ContextQueryPackAudit", Command::ContextQueryPackAudit { tenant_hash: 1016u64, session_hash: 1016u64, start_time_ms: 1016u64, end_time_ms: 1016u64, limit: None }),
        ("ContextQuerySummaries", Command::ContextQuerySummaries { tenant_hash: 1017u64, node_hash: 1017u64, level: 24u32, as_of_ms: 1017u64, limit: Some(57usize) }),
        ("ContextQuerySummaries", Command::ContextQuerySummaries { tenant_hash: 1017u64, node_hash: 1017u64, level: 24u32, as_of_ms: 1017u64, limit: None }),
        ("ContextQuerySummaryDirty", Command::ContextQuerySummaryDirty { tenant_hash: 1018u64, node_hash: 1018u64, start_time_ms: 1018u64, end_time_ms: 1018u64, limit: Some(58usize) }),
        ("ContextQuerySummaryDirty", Command::ContextQuerySummaryDirty { tenant_hash: 1018u64, node_hash: 1018u64, start_time_ms: 1018u64, end_time_ms: 1018u64, limit: None }),
        ("ContextQuerySummaryVectors", Command::ContextQuerySummaryVectors { tenant_hash: 1019u64, node_hashes: vec![11u64, 41], level: 26u32, as_of_ms: 1019u64 }),
        ("ContextResourceBlobFetch", Command::ContextResourceBlobFetch { uri: "s20".to_string(), offset: 1020u64, length: 1020u64 }),
        ("ContextTraverseTree", Command::ContextTraverseTree { tenant_hash: 1021u64, start_node_hash: 1021u64, query_vector: vec![0.5f32, 1.5, 21.25], max_depth: Some(30u32), top_k_per_depth: Some(61usize), max_children_scored_per_parent: Some(61usize), max_candidate_nodes: Some(61usize), leaf_only: true }),
        ("ContextTraverseTree", Command::ContextTraverseTree { tenant_hash: 1021u64, start_node_hash: 1021u64, query_vector: vec![0.5f32, 1.5, 21.25], max_depth: None, top_k_per_depth: None, max_children_scored_per_parent: None, max_candidate_nodes: None, leaf_only: false }),
        ("ControlStateCount", Command::ControlStateCount { key: "s22".to_string(), start_ms: 1022u64, end_ms: 1022u64 }),
        ("ControlStateDebug", Command::ControlStateDebug { key: "s23".to_string(), start_ms: 1023u64, end_ms: 1023u64 }),
        ("ControlStateDetail", Command::ControlStateDetail { key: "s24".to_string(), start_ms: 1024u64, end_ms: 1024u64, count: Some(64usize) }),
        ("ControlStateDetail", Command::ControlStateDetail { key: "s24".to_string(), start_ms: 1024u64, end_ms: 1024u64, count: None }),
        ("ControlStateFamilyQuery", Command::ControlStateFamilyQuery { family: crate::types::ControlStateFamily::Distinct, key: "s25".to_string(), start_ms: 1025u64, end_ms: 1025u64, aggregator: "s25".to_string() }),
        ("ControlStateManager", Command::ControlStateManager { key: "s26".to_string(), op_type: Some("op26".to_string()), field_list: vec![("a26".to_string(), "b26".to_string()), ("c".to_string(), "d26".to_string())], start_offset: "s26".to_string(), end_offset: "s26".to_string(), is_distinct: true }),
        ("ControlStateManager", Command::ControlStateManager { key: "s26".to_string(), op_type: None, field_list: vec![("a26".to_string(), "b26".to_string()), ("c".to_string(), "d26".to_string())], start_offset: "s26".to_string(), end_offset: "s26".to_string(), is_distinct: false }),
        ("ControlStateSelectionQuery", Command::ControlStateSelectionQuery { key: "s27".to_string() }),
        ("FeatureQueryFiltered", Command::FeatureQueryFiltered { key: "s28".to_string(), start_ms: 1028u64, end_ms: 1028u64, count: Some(68usize), filters: vec![crate::types::FeatureFilter { field: "f28".to_string(), op: crate::types::FeatureFilterOp::GreaterOrEqual, value: 98 }, crate::types::FeatureFilter { field: "g".to_string(), op: crate::types::FeatureFilterOp::NotEqual, value: 8 }, crate::types::FeatureFilter { field: "h".to_string(), op: crate::types::FeatureFilterOp::LessThan, value: 9 }] }),
        ("FeatureQueryFiltered", Command::FeatureQueryFiltered { key: "s28".to_string(), start_ms: 1028u64, end_ms: 1028u64, count: None, filters: vec![crate::types::FeatureFilter { field: "f28".to_string(), op: crate::types::FeatureFilterOp::GreaterOrEqual, value: 98 }, crate::types::FeatureFilter { field: "g".to_string(), op: crate::types::FeatureFilterOp::NotEqual, value: 8 }, crate::types::FeatureFilter { field: "h".to_string(), op: crate::types::FeatureFilterOp::LessThan, value: 9 }] }),
        ("HashFieldExists", Command::HashFieldExists { key: "s29".to_string(), field: "s29".to_string() }),
        ("SeenCard", Command::SeenCard { key: "s30".to_string() }),
        ("SequenceBatchQuery", Command::SequenceBatchQuery { queries: vec![crate::types::SequenceQuerySpec { key: "q31".to_string(), start_ms: 5, end_ms: 6, count: 51, filters: vec![crate::types::FeatureFilter { field: "z".to_string(), op: crate::types::FeatureFilterOp::LessOrEqual, value: 12 }] }] }),
        ("ZSetCard", Command::ZSetCard { key: "s32".to_string() }),
        ("ZSetRange", Command::ZSetRange { key: "s33".to_string(), start: -38i64, stop: -38i64, rev: true }),
        ("ZSetRange", Command::ZSetRange { key: "s33".to_string(), start: -38i64, stop: -38i64, rev: false }),
        ("ZSetRangeByScore", Command::ZSetRangeByScore { key: "s34".to_string(), min: 35.5f64, max: 35.5f64, min_exclusive: true, max_exclusive: true, rev: true }),
        ("ZSetRangeByScore", Command::ZSetRangeByScore { key: "s34".to_string(), min: 35.5f64, max: 35.5f64, min_exclusive: false, max_exclusive: false, rev: false }),
        ("ZSetRank", Command::ZSetRank { key: "s35".to_string(), member: vec![1u8, 2, 38], rev: true }),
        ("ZSetRank", Command::ZSetRank { key: "s35".to_string(), member: vec![1u8, 2, 38], rev: false }),
        ("ZSetScore", Command::ZSetScore { key: "s36".to_string(), member: vec![1u8, 2, 39] }),
        ("ListRange", Command::ListRange { key: "s37".to_string(), start: -42i64, stop: -42i64 }),
        ("SetIsMember", Command::SetIsMember { key: "s38".to_string(), member: vec![1u8, 2, 41] }),
    ];
    let mut kinds = std::collections::HashMap::new();
    for (name, command) in &cases {
        let proto = crate::shared_store::command_to_sdk_proto(command)
            .unwrap_or_else(|| panic!("{name} must have a protobuf encoding"));
        let kind = format!("{:?}", proto.kind.as_ref().unwrap());
        let variant = kind.split(|c: char| c == '(' || c == ' ').next().unwrap().to_string();
        assert!(
            variant.eq_ignore_ascii_case(name),
            "{name} encoded as {variant}"
        );
        kinds.entry(variant).or_insert(0usize);
        let back = crate::sdk::sdk_command_to_types(proto)
            .unwrap_or_else(|e| panic!("{name} must decode back: {e:?}"));
        assert_eq!(&back, command, "{name} round-trip");
    }
    assert_eq!(kinds.len(), 38, "every command is its own message");
}
