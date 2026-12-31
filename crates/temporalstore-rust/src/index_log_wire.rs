// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE LIVE DELTA RECORD, IN THE PROTOBUF SCHEMA OF THE DESIGN BEING FOLLOWED, LOSSLESSLY.
//!
//! [`crate::index_log_record`] is a faithful copy of that schema and says why it cannot be the
//! live row: its object id is 32 bits, so a key's identity collides after 296,006 distinct keys,
//! and its item carries no characters, so replay has nothing to rebuild an entry's key from. Both
//! objections are about what the schema CANNOT HOLD, and neither is about the schema's numbers. So
//! this module keeps every field number, wire type and meaning the schema already has, and carries
//! what the live record needs at field numbers the schema does not use. A reader built from the
//! plain schema skips those numbers; a reader built from this one reads all of them.
//!
//! WHAT IS THE SCHEMA'S, UNCHANGED: tags 1..=9 of the record and 1..=7 of the item, and the
//! meta item's five tags. WHAT IS OURS: record tags 20.., item tags 8.., slab tags 9... Nothing is
//! renumbered and nothing is reused.
//!
//! IT MAPS THE STRUCT THE LOG ALREADY HOLDS AFTER ITS STRIPS, value for value. The omissions the
//! positional row banks -- the block handle when it is the derivation of its neighbours, the object
//! id when it is the hash of the row's own fields, the object key when the record hoists it -- are
//! empty or zero in that struct, and a protobuf field that is empty or zero is not written at all.
//! So the strips survive as ABSENCE, which is a stronger form than the sentinel they use in the
//! positional row, and `restore_*` at the decode site needs no change.
//!
//! WHAT IT DOES NOT DO: it does not change what is on disk. No writer calls it. See the tests for
//! the three claims it exists to hold -- the round trip is exact, the plain schema reads our bytes,
//! and each field it adds is load-bearing (an inverse plant per field).

use std::collections::BTreeMap;

use prost::Message;

use crate::block_store::ElementEntry;
use crate::index_log::{
    IndexDeltaRecord, IndexItem, IndexItemKind, MetaItem, SlabCatalogEntry, SlabCatalogState,
    MODEL_ID_NUMBERS,
};
use crate::types::ShardId;

/// On-disk version of the record, as the schema numbers it.
pub const INDEX_LOG_WIRE_VERSION: u32 = 1;

/// The schema's slab states, including the gap at 3 and RECYCLED at 4.
const SLAB_CREATED: i32 = 1;
const SLAB_FROZEN: i32 = 2;
const SLAB_RECYCLED: i32 = 4;

/// One block-location entry.
#[derive(Clone, PartialEq, Message)]
pub struct ProtoIndexItem {
    // ---- the schema's seven fields -------------------------------------------------------
    /// The low 32 bits of the object id, which is all the schema can hold. The exact value is at
    /// tag 8; this is what a reader built from the plain schema sees.
    #[prost(uint32, tag = "1")]
    pub object_id: u32,
    #[prost(uint32, tag = "2")]
    pub block_id: u32,
    /// The slab in the high half, the offset in the low.
    #[prost(uint64, tag = "3")]
    pub address: u64,
    #[prost(uint32, tag = "4")]
    pub size: u32,
    /// The block still lives in the write-ahead log. DERIVED from the entry on the way in and
    /// cross-checked on the way out.
    #[prost(bool, tag = "5")]
    pub in_wal: bool,
    #[prost(bool, tag = "6")]
    pub deleted: bool,
    /// The model, as one more than its position in the model table; 0 means "named at tag 16, or
    /// no model at all".
    #[prost(uint32, tag = "7")]
    pub model_id: u32,
    // ---- ours ----------------------------------------------------------------------------
    /// The exact object id. Zero when the row stripped it, exactly as the positional row writes
    /// zero there.
    #[prost(uint64, tag = "8")]
    pub object_id_wide: u64,
    /// Per ITEM, because one record is scoped to a shard and a write touches many buckets.
    #[prost(uint32, tag = "9")]
    pub routing_bucket: u32,
    /// The characters of the object key. Empty when the record hoists it (tag 22 of the record).
    #[prost(string, tag = "10")]
    pub object_key: String,
    /// The composite handle, empty when it is the derivation of the fields beside it.
    #[prost(string, tag = "11")]
    pub block_ref_key: String,
    /// 0 block (the default, so not written), 1 object, 2 meta.
    #[prost(uint32, tag = "12")]
    pub kind: u32,
    /// The item names no entry. Inverted so the ordinary item does not pay for the flag.
    #[prost(bool, tag = "13")]
    pub no_entry: bool,
    /// The entry carries no generation (an index written before the field existed). Inverted for
    /// the same reason.
    #[prost(bool, tag = "14")]
    pub without_generation: bool,
    /// A model the table does not list, by name.
    #[prost(string, tag = "16")]
    pub model_name: String,
}

/// One slab's catalog entry.
#[derive(Clone, PartialEq, Message)]
pub struct ProtoSlabInfo {
    // ---- the schema's eight fields, of which init/frozen/recycled time have no source here ---
    #[prost(uint32, tag = "1")]
    pub slab_id: u32,
    #[prost(uint64, tag = "2")]
    pub total_bytes: u64,
    #[prost(enumeration = "ProtoSlabState", tag = "3")]
    pub state: i32,
    #[prost(uint64, tag = "4")]
    pub init_time_ms: u64,
    /// `optional` changes presence, not the wire: a plain reader sees the same varint.
    #[prost(uint64, optional, tag = "5")]
    pub created_time_ms: Option<u64>,
    #[prost(uint64, tag = "6")]
    pub frozen_time_ms: u64,
    #[prost(uint64, tag = "7")]
    pub recycled_time_ms: u64,
    #[prost(uint64, tag = "8")]
    pub version: u64,
    // ---- ours ----------------------------------------------------------------------------
    /// The exact slab id; zero when it fits tag 1.
    #[prost(uint64, tag = "9")]
    pub slab_id_wide: u64,
    /// The schema has one state for "reclaimed"; we have two. Set for the purged one.
    #[prost(bool, tag = "10")]
    pub purged: bool,
    #[prost(uint64, optional, tag = "11")]
    pub updated_time_ms: Option<u64>,
    #[prost(uint64, tag = "12")]
    pub logical_bytes: u64,
    #[prost(uint64, optional, tag = "13")]
    pub first_block_id: Option<u64>,
    #[prost(uint64, optional, tag = "14")]
    pub last_block_id: Option<u64>,
    /// The owning shard; absent for a slab no shard owns.
    #[prost(uint64, optional, tag = "15")]
    pub owner_shard_id: Option<u64>,
}

/// Slab lifecycle state, numbered as the schema numbers it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum ProtoSlabState {
    Init = 0,
    Created = 1,
    Frozen = 2,
    Recycled = 4,
}

/// The index meta record: the dump watermark and the slab catalog.
#[derive(Clone, PartialEq, Message)]
pub struct ProtoMetaItem {
    #[prost(uint64, tag = "1")]
    pub version: u64,
    /// The lowest WAL position still needed. A sequence here, where the schema's is a byte
    /// position: same role, different unit, and the unit is ours.
    #[prost(uint64, tag = "2")]
    pub start_wal_id: u64,
    #[prost(btree_map = "uint32, message", tag = "3")]
    pub slabs: BTreeMap<u32, ProtoSlabInfo>,
    #[prost(uint64, tag = "4")]
    pub timestamp_ms: u64,
    #[prost(uint64, tag = "5")]
    pub slab_version: u64,
    // ---- ours ----------------------------------------------------------------------------
    /// Entries whose 32-bit key collided with another's. The map cannot hold two under one key,
    /// and a catalog that silently lost a slab would be a slab nothing ever collects.
    #[prost(message, repeated, tag = "15")]
    pub overflow_slabs: Vec<ProtoSlabInfo>,
    /// `MetaItem::dumped_wal_sequence`: the dumped log id the schema keeps in `start_wal_id`.
    /// Ours is separate because `start_wal_id` already carries the base image's anchor.
    #[prost(uint64, tag = "16")]
    pub dumped_wal_sequence: u64,
    /// `MetaItem::dumped_index_sequence`.
    #[prost(uint64, tag = "17")]
    pub dumped_index_sequence: u64,
    /// Store-wide incarnation and rollback state, present on one shard only.
    #[prost(bytes = "vec", tag = "18")]
    pub physical_namespace: Vec<u8>,
}

/// One delta record.
#[derive(Clone, PartialEq, Message)]
pub struct ProtoIndexLog {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    // Tag 2 is retired in the schema. Not reused.
    /// The schema scopes a record to one routing bucket. A live record spans many, so the bucket
    /// is on the item and this is not written.
    #[prost(fixed64, tag = "3")]
    pub routing_bucket: u64,
    #[prost(message, repeated, tag = "4")]
    pub items: Vec<ProtoIndexItem>,
    #[prost(message, optional, tag = "5")]
    pub meta_item: Option<ProtoMetaItem>,
    // Tag 6 (per-object metadata) has no live producer here.
    #[prost(uint64, tag = "7")]
    pub sequence: u64,
    /// The WAL sequence this record reflects. `optional`: none and zero are different answers.
    #[prost(uint64, optional, tag = "8")]
    pub wal_sequence: Option<u64>,
    #[prost(uint64, tag = "9")]
    pub timestamp_ms: u64,
    // ---- ours ----------------------------------------------------------------------------
    #[prost(uint64, tag = "20")]
    pub shard_id: u64,
    #[prost(bool, tag = "21")]
    pub upsert: bool,
    /// The one object key every item shares, when the record hoists it. `optional`: an empty
    /// shared key is a real answer and is not the same as no hoist.
    #[prost(string, optional, tag = "22")]
    pub shared_object_key: Option<String>,
    /// Per-key state, one protobuf `KeyState` message each (see `engine::key_state_wire`).
    #[prost(bytes = "vec", repeated, tag = "23")]
    pub key_states: Vec<Vec<u8>>,
    /// A relocation record's OLD placements, one per item, in item order. Empty for every other
    /// record, and prost writes nothing for an empty repeated field, so every record written before
    /// this tag decodes as "not a relocation" and the wire version does not move.
    #[prost(message, repeated, tag = "24")]
    pub relocated_from: Vec<ProtoIndexItem>,
    /// The container element each relocated block belongs to, one per `relocated_from`.
    #[prost(string, repeated, tag = "25")]
    pub relocated_elements: Vec<String>,
    /// The keys a KEYED record replaces whole, before it applies its items as upserts. Empty on
    /// every other record, and then `upsert` is the whole apply mode. A record that carries both
    /// keys and `upsert = true` is refused: keyed mode is its own mode, not a flavour of upsert.
    #[prost(string, repeated, tag = "26")]
    pub replace_keys: Vec<String>,
}

fn kind_to_number(kind: IndexItemKind) -> u32 {
    match kind {
        IndexItemKind::Block => 0,
        IndexItemKind::Object => 1,
        IndexItemKind::Meta => 2,
    }
}

fn kind_from_number(number: u32) -> Result<IndexItemKind, String> {
    match number {
        0 => Ok(IndexItemKind::Block),
        1 => Ok(IndexItemKind::Object),
        2 => Ok(IndexItemKind::Meta),
        other => Err(format!("unknown index item kind {other}")),
    }
}

impl ProtoIndexItem {
    pub fn from_item<H: ToString, M: AsRef<str>>(item: &IndexItem<H, M>) -> Self {
        let mut wire = ProtoIndexItem {
            object_id: item.object_id as u32,
            object_id_wide: item.object_id,
            deleted: item.deleted,
            routing_bucket: item.routing_bucket,
            object_key: item.object_key.to_string(),
            block_ref_key: item.block_ref_key.to_string(),
            kind: kind_to_number(item.kind),
            ..ProtoIndexItem::default()
        };
        match MODEL_ID_NUMBERS.iter().position(|name| *name == item.model_id.as_ref()) {
            Some(position) => wire.model_id = position as u32 + 1,
            None => wire.model_name = item.model_id.as_ref().to_owned(),
        }
        match item.entry.as_ref() {
            Some(entry) => {
                wire.block_id = entry.block_id().unwrap_or_default() as u32;
                wire.address = entry.address_word();
                wire.size = entry.length() as u32;
                wire.in_wal = entry.log_resident();
                wire.without_generation = entry.generation().is_none();
            }
            None => wire.no_entry = true,
        }
        wire
    }

    pub fn into_item(self) -> Result<IndexItem, String> {
        let model_id = if !self.model_name.is_empty() {
            self.model_name.clone()
        } else if self.model_id > 0 {
            MODEL_ID_NUMBERS
                .get(self.model_id as usize - 1)
                .map(|name| (*name).to_string())
                .ok_or_else(|| format!("unknown model number {}", self.model_id))?
        } else {
            String::new()
        };
        let entry = if self.no_entry {
            None
        } else {
            let slab = self.address >> 32;
            let offset = self.address & 0xFFFF_FFFF;
            let block_id = (!self.in_wal).then_some(u64::from(self.block_id));
            let entry = ElementEntry::try_from_wire_parts(
                slab,
                offset,
                u64::from(self.size),
                block_id,
                !self.without_generation,
            )
            .map_err(|out_of_range| out_of_range.to_string())?;
            // The word is the schema's own field, so a reader that wrote it differently is
            // refused here rather than read as a different block.
            if entry.address_word() != self.address {
                return Err(format!(
                    "index item address {:#x} does not survive the split into slab {slab} and \
                     offset {offset}",
                    self.address
                ));
            }
            Some(entry)
        };
        let object_id = if self.object_id_wide != 0 {
            self.object_id_wide
        } else {
            u64::from(self.object_id)
        };
        Ok(IndexItem {
            kind: kind_from_number(self.kind)?,
            routing_bucket: self.routing_bucket,
            block_ref_key: self.block_ref_key,
            object_key: std::sync::Arc::from(self.object_key.as_str()),
            model_id,
            object_id,
            entry,
            deleted: self.deleted,
        })
    }
}

impl ProtoSlabInfo {
    pub fn from_entry(entry: &SlabCatalogEntry) -> Self {
        let (state, purged) = match entry.state {
            SlabCatalogState::Active => (SLAB_CREATED, false),
            SlabCatalogState::Sealed => (SLAB_FROZEN, false),
            SlabCatalogState::DelayedDestroy => (SLAB_RECYCLED, false),
            SlabCatalogState::Purged => (SLAB_RECYCLED, true),
        };
        ProtoSlabInfo {
            slab_id: entry.block_slab_id as u32,
            slab_id_wide: if entry.block_slab_id > u64::from(u32::MAX) {
                entry.block_slab_id
            } else {
                0
            },
            total_bytes: entry.physical_bytes,
            state,
            purged,
            created_time_ms: entry.created_unix_ms,
            updated_time_ms: entry.updated_unix_ms,
            logical_bytes: entry.logical_bytes,
            first_block_id: entry.first_block_id,
            last_block_id: entry.last_block_id,
            version: entry.version,
            owner_shard_id: entry.owner_shard_id,
            ..ProtoSlabInfo::default()
        }
    }

    pub fn into_entry(self) -> Result<SlabCatalogEntry, String> {
        let state = match (self.state, self.purged) {
            // The schema's INIT has no counterpart here: a slab reserved and not yet created is
            // one nothing writes to, which is what Active without a file already is.
            (0, _) | (SLAB_CREATED, _) => SlabCatalogState::Active,
            (SLAB_FROZEN, _) => SlabCatalogState::Sealed,
            (SLAB_RECYCLED, true) => SlabCatalogState::Purged,
            (SLAB_RECYCLED, false) => SlabCatalogState::DelayedDestroy,
            (other, _) => return Err(format!("unknown slab state {other}")),
        };
        Ok(SlabCatalogEntry {
            block_slab_id: if self.slab_id_wide != 0 {
                self.slab_id_wide
            } else {
                u64::from(self.slab_id)
            },
            state,
            physical_bytes: self.total_bytes,
            logical_bytes: self.logical_bytes,
            created_unix_ms: self.created_time_ms,
            updated_unix_ms: self.updated_time_ms,
            first_block_id: self.first_block_id,
            last_block_id: self.last_block_id,
            version: self.version,
            owner_shard_id: self.owner_shard_id,
        })
    }
}

impl ProtoMetaItem {
    pub fn from_meta(meta: &MetaItem) -> Self {
        let mut wire = ProtoMetaItem {
            version: meta.version,
            start_wal_id: meta.start_wal_sequence,
            timestamp_ms: meta.timestamp_ms,
            slab_version: meta.slab_version,
            dumped_wal_sequence: meta.dumped_wal_sequence,
            dumped_index_sequence: meta.dumped_index_sequence,
            physical_namespace: meta.physical_namespace.clone(),
            ..ProtoMetaItem::default()
        };
        for entry in &meta.slabs {
            let info = ProtoSlabInfo::from_entry(entry);
            // Keyed by the 32 bits the schema has room for. A second slab under the same key goes
            // to the overflow list instead of replacing the first.
            if wire.slabs.contains_key(&info.slab_id) {
                wire.overflow_slabs.push(info);
            } else {
                wire.slabs.insert(info.slab_id, info);
            }
        }
        wire
    }

    /// The catalog comes back ordered by slab id, which is the order `slab_catalog` builds it in.
    pub fn into_meta(self) -> Result<MetaItem, String> {
        let mut slabs = Vec::with_capacity(self.slabs.len() + self.overflow_slabs.len());
        for info in self.slabs.into_values().chain(self.overflow_slabs) {
            slabs.push(info.into_entry()?);
        }
        slabs.sort_by_key(|entry| entry.block_slab_id);
        Ok(MetaItem {
            version: self.version,
            start_wal_sequence: self.start_wal_id,
            timestamp_ms: self.timestamp_ms,
            slabs,
            slab_version: self.slab_version,
            dumped_wal_sequence: self.dumped_wal_sequence,
            dumped_index_sequence: self.dumped_index_sequence,
            physical_namespace: self.physical_namespace,
        })
    }
}

impl ProtoIndexLog {
    pub fn from_record<K: crate::engine::key_state_wire::KeyStateBlob>(record: &IndexDeltaRecord<K>) -> Result<Self, String> {
        let (upsert, replace_keys) = match record.upsert.replacement_keys() {
            Some(keys) => (false, keys.to_vec()),
            None => (record.upsert.legacy_upsert().unwrap_or(false), Vec::new()),
        };
        let mut key_states = Vec::with_capacity(record.key_states.len());
        for state in &record.key_states {
            key_states.push(state.to_blob()?);
        }
        Ok(ProtoIndexLog {
            version: INDEX_LOG_WIRE_VERSION,
            items: record.items.iter().map(ProtoIndexItem::from_item).collect(),
            meta_item: record.meta.as_ref().map(ProtoMetaItem::from_meta),
            sequence: record.sequence,
            wal_sequence: record.applied_wal_sequence,
            shard_id: record.shard_id,
            upsert,
            shared_object_key: record.shared_object_key.clone(),
            key_states,
            relocated_from: record.relocated_from.iter().map(ProtoIndexItem::from_item).collect(),
            relocated_elements: record.relocated_elements.clone(),
            replace_keys,
            ..ProtoIndexLog::default()
        })
    }

    pub fn into_record(self) -> Result<IndexDeltaRecord, String> {
        if self.version != INDEX_LOG_WIRE_VERSION {
            return Err(format!(
                "an index-log record carries wire version {}, this build reads {INDEX_LOG_WIRE_VERSION}",
                self.version
            ));
        }
        let mut items = Vec::with_capacity(self.items.len());
        for item in self.items {
            items.push(item.into_item()?);
        }
        let mut key_states = Vec::with_capacity(self.key_states.len());
        for state in &self.key_states {
            key_states.push(crate::engine::key_state_wire::decode_blob(state)?);
        }
        let mut relocated_from = Vec::with_capacity(self.relocated_from.len());
        for item in self.relocated_from {
            relocated_from.push(item.into_item()?);
        }
        let upsert = if self.replace_keys.is_empty() {
            crate::index_log::IndexDeltaApplyMode::from(self.upsert)
        } else if self.upsert {
            return Err("an index-log record names keys to replace and is also a plain upsert".to_string());
        } else {
            crate::index_log::IndexDeltaApplyMode::keyed_snapshots(self.replace_keys)
                .ok_or("a keyed index-log record names no keys")?
        };
        Ok(IndexDeltaRecord {
            shard_id: self.shard_id as ShardId,
            sequence: self.sequence,
            items,
            meta: self.meta_item.map(ProtoMetaItem::into_meta).transpose()?,
            applied_wal_sequence: self.wal_sequence,
            key_states,
            upsert,
            shared_object_key: self.shared_object_key,
            relocated_from,
            relocated_elements: self.relocated_elements,
        })
    }
}

/// The record as protobuf bytes.
pub fn encode_delta_record<K: crate::engine::key_state_wire::KeyStateBlob>(record: &IndexDeltaRecord<K>) -> Result<Vec<u8>, String> {
    Ok(ProtoIndexLog::from_record(record)?.encode_to_vec())
}

/// The record from protobuf bytes.
pub fn decode_delta_record(bytes: &[u8]) -> Result<IndexDeltaRecord, String> {
    ProtoIndexLog::decode(bytes)
        .map_err(|error| error.to_string())?
        .into_record()
}

/// A bucket dump: what one dump wrote for ONE routing bucket.
///
/// It shares the record's `version` (1), `items` (4), `sequence` (7), `shard_id` (20) and
/// `key_states` (23) at the same numbers, so the head reader reads it like the other shapes. It
/// writes no `wal_sequence` (8): a bucket dump must never advance a whole-shard anchor.
#[derive(Clone, PartialEq, Message)]
pub struct ProtoBucketDump {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(message, repeated, tag = "4")]
    pub items: Vec<ProtoIndexItem>,
    #[prost(uint64, tag = "7")]
    pub sequence: u64,
    #[prost(uint64, tag = "20")]
    pub shard_id: u64,
    #[prost(bytes = "vec", repeated, tag = "23")]
    pub key_states: Vec<Vec<u8>>,
    #[prost(uint64, tag = "40")]
    pub routing_bucket: u64,
    #[prost(uint64, tag = "41")]
    pub dumped_wal_sequence: u64,
    #[prost(message, optional, tag = "42")]
    pub durable_slab_cut: Option<ProtoDurableSlabCut>,
}

const BOUND_BUCKET_DUMP_VERSION: u32 = 2;

#[derive(Clone, Copy, PartialEq, Message)]
pub struct ProtoDurableSlabCut {
    #[prost(uint64, tag = "1")]
    pub slab_id: u64,
    #[prost(uint64, tag = "2")]
    pub offset: u64,
}

fn decode_durable_slab_cut(
    version: u32, cut: Option<ProtoDurableSlabCut>,
) -> Result<Option<crate::index_log::DurableSlabCut>, String> {
    match (version, cut) {
        (INDEX_LOG_WIRE_VERSION, None) => Ok(None),
        (BOUND_BUCKET_DUMP_VERSION, Some(cut)) if cut.slab_id != 0 && cut.offset != 0 =>
            Ok(Some(crate::index_log::DurableSlabCut { slab_id: cut.slab_id, offset: cut.offset })),
        _ => Err(format!("invalid slab cut for index-log wire version {version}")),
    }
}

/// The bucket dump as protobuf bytes.
pub fn encode_bucket_dump<K: crate::engine::key_state_wire::KeyStateBlob>(
    record: &crate::index_log::BucketDumpRecord<K>,
) -> Result<Vec<u8>, String> {
    encode_bucket_dump_fields(
        record.shard_id, record.sequence, record.routing_bucket, record.dumped_wal_sequence,
        &record.items, &record.key_states, record.durable_slab_cut,
    )
}

pub(crate) fn encode_bucket_dump_fields<K: crate::engine::key_state_wire::KeyStateBlob, H: ToString, M: AsRef<str>>(
    shard_id: crate::types::ShardId,
    sequence: u64,
    routing_bucket: u32,
    dumped_wal_sequence: u64,
    items: &[crate::index_log::IndexItem<H, M>],
    states: &[K],
    durable_slab_cut: Option<crate::index_log::DurableSlabCut>,
) -> Result<Vec<u8>, String> {
    let mut key_states = Vec::with_capacity(states.len());
    for state in states {
        key_states.push(state.to_blob()?);
    }
    Ok(ProtoBucketDump {
        version: if durable_slab_cut.is_some() { BOUND_BUCKET_DUMP_VERSION } else { INDEX_LOG_WIRE_VERSION },
        items: items.iter().map(ProtoIndexItem::from_item).collect(),
        sequence,
        shard_id: shard_id as u64,
        key_states,
        routing_bucket: u64::from(routing_bucket),
        dumped_wal_sequence,
        durable_slab_cut: durable_slab_cut.map(|cut| ProtoDurableSlabCut {
            slab_id: cut.slab_id, offset: cut.offset,
        }),
    }
    .encode_to_vec())
}

/// The bucket dump from protobuf bytes.
pub fn decode_bucket_dump(bytes: &[u8]) -> Result<crate::index_log::BucketDumpRecord, String> {
    let wire = ProtoBucketDump::decode(bytes).map_err(|error| error.to_string())?;
    let durable_slab_cut = decode_durable_slab_cut(wire.version, wire.durable_slab_cut)?;
    let routing_bucket = u32::try_from(wire.routing_bucket)
        .map_err(|_| "a bucket dump names a routing bucket wider than 32 bits".to_string())?;
    let mut items = Vec::with_capacity(wire.items.len());
    for item in wire.items {
        items.push(item.into_item()?);
    }
    let mut key_states = Vec::with_capacity(wire.key_states.len());
    for state in &wire.key_states {
        key_states.push(crate::engine::key_state_wire::decode_blob(state)?);
    }
    Ok(crate::index_log::BucketDumpRecord {
        durable_slab_cut,
        shard_id: wire.shard_id as ShardId,
        sequence: wire.sequence,
        routing_bucket,
        dumped_wal_sequence: wire.dumped_wal_sequence,
        applied_wal_sequence: None,
        items,
        key_states,
    })
}

#[cfg(test)]
#[test]
fn bucket_dump_wire_requires_the_cut_exactly_when_versioned() {
    use crate::index_log::{BucketDumpRecord, DurableSlabCut};

    let mut record = BucketDumpRecord::<serde_json::Value> {
        durable_slab_cut: None,
        shard_id: 1,
        sequence: 2,
        routing_bucket: 3,
        dumped_wal_sequence: 4,
        applied_wal_sequence: None,
        items: Vec::new(),
        key_states: Vec::new(),
    };
    let legacy = encode_bucket_dump(&record).unwrap();
    assert_eq!(decode_head(&legacy).unwrap().version, INDEX_LOG_WIRE_VERSION);
    assert_eq!(decode_bucket_dump(&legacy).unwrap().durable_slab_cut, None);

    let cut = DurableSlabCut { slab_id: 5, offset: 4096 };
    record.durable_slab_cut = Some(cut);
    let bound = encode_bucket_dump(&record).unwrap();
    assert_eq!(decode_head(&bound).unwrap().version, BOUND_BUCKET_DUMP_VERSION);
    assert_eq!(decode_bucket_dump(&bound).unwrap().durable_slab_cut, Some(cut));

    let mut wire = ProtoBucketDump::decode(bound.as_slice()).unwrap();
    wire.durable_slab_cut = None;
    let missing = wire.encode_to_vec();
    assert!(decode_bucket_dump(&missing).is_err());
    assert!(decode_head(&missing).is_err());

    wire.version = INDEX_LOG_WIRE_VERSION;
    wire.durable_slab_cut = Some(ProtoDurableSlabCut { slab_id: 5, offset: 4096 });
    let ambiguous = wire.encode_to_vec();
    assert!(decode_bucket_dump(&ambiguous).is_err());
    assert!(decode_head(&ambiguous).is_err());
}

/// The compaction anchor: which index a log position describes, by digest and length.
///
/// It shares the record's `version` (1), `sequence` (7) and `shard_id` (20), at the same numbers,
/// so the one reader that wants only the shard and the sequence ([`ProtoIndexHead`]) reads either
/// message without knowing which it holds.
#[derive(Clone, PartialEq, Message)]
pub struct ProtoIndexAnchor {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(uint64, tag = "7")]
    pub sequence: u64,
    #[prost(uint64, tag = "20")]
    pub shard_id: u64,
    #[prost(bytes = "vec", tag = "30")]
    pub index_sha256: Vec<u8>,
    #[prost(uint64, tag = "31")]
    pub index_len: u64,
}

/// What the sweep and the tail scan read of a record: its shard, its sequence and the WAL position
/// it reflected, whichever of the two messages it is. A field this does not number is skipped, so
/// the items and the blobs of a delta record are never materialised for it.
#[derive(Clone, PartialEq, Message)]
pub struct ProtoIndexHead {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(uint64, tag = "7")]
    pub sequence: u64,
    #[prost(uint64, optional, tag = "8")]
    pub wal_sequence: Option<u64>,
    #[prost(uint64, tag = "20")]
    pub shard_id: u64,
    #[prost(message, optional, tag = "42")]
    pub durable_slab_cut: Option<ProtoDurableSlabCut>,
}

/// The shard, sequence and WAL position of either record shape, REFUSING a body that does not carry
/// this schema's version. An empty or foreign body decodes as a message of all defaults and would
/// otherwise read as shard 0, sequence 0.
pub fn decode_head(bytes: &[u8]) -> Result<ProtoIndexHead, String> {
    let head = ProtoIndexHead::decode(bytes).map_err(|error| error.to_string())?;
    decode_durable_slab_cut(head.version, head.durable_slab_cut)?;
    Ok(head)
}

/// The anchor as protobuf bytes.
pub fn encode_anchor(anchor: &crate::index_log::IndexAnchorRecord) -> Vec<u8> {
    ProtoIndexAnchor {
        version: INDEX_LOG_WIRE_VERSION,
        sequence: anchor.sequence,
        shard_id: anchor.shard_id as u64,
        index_sha256: anchor.index_sha256.clone(),
        index_len: anchor.index_len,
    }
    .encode_to_vec()
}

/// The anchor from protobuf bytes.
pub fn decode_anchor(bytes: &[u8]) -> Result<crate::index_log::IndexAnchorRecord, String> {
    let wire = ProtoIndexAnchor::decode(bytes).map_err(|error| error.to_string())?;
    if wire.version != INDEX_LOG_WIRE_VERSION {
        return Err(format!(
            "an index-log anchor carries wire version {}, this build reads {INDEX_LOG_WIRE_VERSION}",
            wire.version
        ));
    }
    Ok(crate::index_log::IndexAnchorRecord {
        shard_id: wire.shard_id as ShardId,
        sequence: wire.sequence,
        index_sha256: wire.index_sha256,
        index_len: wire.index_len,
    })
}

#[cfg(test)]
#[path = "index_log_wire_tests.rs"]
mod tests;
