// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The stored form of a Control State counter series block.
//!
//! A counter series is a `BTreeMap<u64, i64>` of points, and the block that holds it is the WHOLE
//! series rewritten on every write (bounded by the series cap, not by this module). A block is ONE
//! shape: a protobuf `DurableControlStateSeries` holding two parallel packed arrays, the timestamps
//! and the values, in strictly ascending timestamp order. There is no container byte, no JSON
//! arm and no first-byte sniff: the first release carries no installed base, so there is no older
//! shape to tell apart from this one.
//!
//! # A BLOCK THAT CANNOT BE READ IS COUNTED, NEVER AN EMPTY SERIES
//!
//! The load path used to be `if let Ok(series) = serde_json::from_slice(..)`, so a block that did not
//! parse left the series ABSENT and said nothing: a counter that read as never having been written.
//! [`note_unreadable_control_state_block`] counts the refusal and warns, so the loss is visible. It
//! still does not invent a series: the key stays absent, as it did, because the alternative -- a
//! zero series -- would be a plausible wrong answer.
//!
//! The same rule is why a block holding NO points is refused as well. The writer never stores one (a
//! series with no points removes its block), and an empty protobuf message is also what damage that
//! decodes to nothing looks like, so reading it as an empty series would turn corruption into a
//! counter that was never written.
use super::*;
use crate::sdk::v1;
use prost::Message as _;

#[cfg(test)]
thread_local! {
    /// Planted: a series block states no dedup ledger entries, so a reload that has only the block
    /// forgets every `uuid` its key had counted.
    pub(crate) static BLOCK_OMITS_DEDUP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

static CONTROL_STATE_BLOCKS_UNREADABLE: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// How many series blocks this process has refused to read since it started.
pub fn control_state_blocks_unreadable() -> u64 {
    CONTROL_STATE_BLOCKS_UNREADABLE.load(std::sync::atomic::Ordering::Relaxed)
}

/// Count and report a block that could not be read. The key is left absent by the caller.
pub(super) fn note_unreadable_control_state_block(key: &str, reason: &str) {
    CONTROL_STATE_BLOCKS_UNREADABLE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    tracing::warn!(
        key,
        reason,
        "a control-state series block could not be read; the series is absent after this load"
    );
}

/// A series block. THE ONLY READER of one.
pub(super) fn decode_control_state_block(bytes: &[u8]) -> Result<DecodedControlStateBlock, String> {
    if bytes.is_empty() {
        return Err("the block is empty".to_string());
    }
    let proto = v1::DurableControlStateSeries::decode(bytes)
        .map_err(|error| format!("the block did not decode: {error}"))?;
    if proto.timestamps_ms.len() != proto.values.len() {
        return Err(format!(
            "the block has {} timestamps and {} values",
            proto.timestamps_ms.len(),
            proto.values.len()
        ));
    }
    // A key that has only counted uuids (a distinct add) has a ledger and no points. A block with
    // neither is still refused: that is what damage decoding to nothing looks like.
    if proto.timestamps_ms.is_empty() && proto.dedup_uuids.is_empty() {
        return Err("the block holds no points".to_string());
    }
    // Strictly ascending: the writer iterates a `BTreeMap`, so anything else is damage, and
    // accepting a repeat would silently keep only one of two values for a timestamp.
    if proto.timestamps_ms.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err("the block's timestamps are not strictly ascending".to_string());
    }
    if proto.dedup_uuids.len() != proto.dedup_expires_ms.len() {
        return Err(format!(
            "the block has {} dedup uuids and {} dedup expiries",
            proto.dedup_uuids.len(),
            proto.dedup_expires_ms.len()
        ));
    }
    let series = proto.timestamps_ms.into_iter().zip(proto.values).collect();
    let dedup = proto.dedup_uuids.into_iter().zip(proto.dedup_expires_ms).collect();
    Ok((series, dedup))
}

/// What a block holds: the series, and the dedup ledger entries of its key (uuid, expiry).
pub(super) type DecodedControlStateBlock = (BTreeMap<u64, i64>, Vec<(String, u64)>);

/// A series, with the dedup ledger entries of its key, as a block. THE ONLY ENCODER:
/// `persist_control_state_block` and the dump's series write call it.
pub(crate) fn encode_control_state_block(series: &BTreeMap<u64, i64>, dedup: &[(String, u64)]) -> Vec<u8> {
    #[cfg(test)]
    let dedup: &[(String, u64)] = if BLOCK_OMITS_DEDUP.with(std::cell::Cell::get) { &[] } else { dedup };
    v1::DurableControlStateSeries {
        timestamps_ms: series.keys().copied().collect(),
        values: series.values().copied().collect(),
        dedup_uuids: dedup.iter().map(|(uuid, _)| uuid.clone()).collect(),
        dedup_expires_ms: dedup.iter().map(|(_, expires)| *expires).collect(),
    }
    .encode_to_vec()
}
