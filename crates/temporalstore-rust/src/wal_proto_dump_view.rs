// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The existing WAL message with staged data owned by its immutable frame buffer.
use super::*;
use bytes::Bytes;

#[derive(Clone, PartialEq, Message)]
struct RecordView {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    sequence: u64,
    #[prost(message, optional, tag = "3")]
    command: Option<v1::WalCommand>,
    #[prost(message, optional, tag = "4")]
    metadata: Option<v1::EngineWalMetadata>,
    #[prost(message, repeated, tag = "5")]
    items: Vec<v1::EngineWalItem>,
    #[prost(message, repeated, tag = "6")]
    staged_blocks: Vec<BlockView>,
}

#[derive(Clone, PartialEq, Message)]
struct BlockView {
    #[prost(fixed64, optional, tag = "1")]
    object_id: Option<u64>,
    #[prost(bytes = "bytes", tag = "2")]
    block: Bytes,
    #[prost(uint32, optional, tag = "3")]
    routing_bucket: Option<u32>,
    #[prost(string, optional, tag = "4")]
    element_name: Option<String>,
}

pub(crate) struct DumpStagedBlock {
    pub(crate) object_id: u64,
    pub(crate) element_name: Option<std::sync::Arc<str>>,
    pub(crate) bytes: Bytes,
}

pub(crate) struct DumpWalRecord {
    pub(crate) shard_id: u64,
    pub(crate) sequence: u64,
    pub(crate) command: Option<crate::types::Command>,
    pub(crate) metadata: Option<WriteAheadLogRecordMetadata>,
    pub(crate) outcomes: Vec<WalOutcomeItem>,
    pub(crate) staged_blocks: Vec<DumpStagedBlock>,
}

pub(crate) fn decode(payload: Bytes) -> Result<DumpWalRecord, String> {
    let message_bytes = match decoded_message_payload(payload.as_ref())? {
        std::borrow::Cow::Borrowed(body) => payload.slice_ref(body),
        std::borrow::Cow::Owned(body) => Bytes::from(body),
    };
    let message = RecordView::decode(message_bytes).map_err(|error| error.to_string())?;
    let mut control = v1::EngineWalRecord {
        shard_id: message.shard_id,
        sequence: message.sequence,
        command: message.command,
        metadata: message.metadata,
        items: Vec::new(),
        staged_blocks: Vec::new(),
    };
    // Replay and detached validation share the same fallible control conversions.
    let (command, metadata) = record_control_from_proto(&mut control)?;
    let implied_length = if message.items.len() == 1 && message.staged_blocks.len() == 1 {
        Some((message.staged_blocks[0].block.len() + crate::block_store::BLOCK_RECORD_HEADER_LEN) as u64)
    } else {
        None
    };
    let command_key = command_object_key(command.as_ref());
    let outcomes = items_from_proto(message.items, message.shard_id, implied_length, command_key.as_deref());
    let implied = if outcomes.len() == 1 && message.staged_blocks.len() == 1 {
        Some(outcomes[0].object_id)
    } else {
        None
    };
    let staged_blocks = message.staged_blocks.into_iter().map(|block| DumpStagedBlock {
        object_id: block.object_id.or(implied).unwrap_or_default(),
        element_name: block.element_name.map(std::sync::Arc::from),
        bytes: block.block,
    }).collect();
    Ok(DumpWalRecord { shard_id: message.shard_id, sequence: message.sequence,
        command, metadata, outcomes, staged_blocks })
}

#[cfg(test)]
#[path = "wal_proto_dump_view_tests.rs"]
mod tests;
