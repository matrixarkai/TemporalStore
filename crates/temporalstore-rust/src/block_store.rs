// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::collections::{BTreeMap, BTreeSet};
use std::fs::OpenOptions;
use std::io::{Read, Seek, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::storage_config::effective_block_slab_target_bytes;

#[path = "block_store/block_store_paths.rs"]
mod paths;
mod slab_manifest;
mod slab_manifest_wire;
mod slab_reports;
mod owned_writer;
#[cfg(test)]
pub(crate) use owned_writer::take_owned_slab_writes_for_test;
pub(crate) use owned_writer::take_append_split_ns;
mod slab_record;
use slab_record::{SlabCatalog, SlabView, SlabWriterLease, AppendAccounting, OwnerIndex};
mod catalog_publication;
mod slab_operations;
mod durable_namespace;
#[cfg(any(test, all(feature = "navy-recovery", target_os = "linux")))]
mod durable_navy_key;
pub(crate) mod slab_restore_bindings;
#[path = "block_store/block_store_append.rs"]
mod append;
#[path = "block_store/block_store_read.rs"]
mod read;
pub mod block_cache;
mod block_cache_arc;
mod block_cache_disk;
mod block_cache_slru;
#[path = "block_store/block_store_gc.rs"]
mod gc;
mod read_retention;
pub(crate) mod stored_export_namespace;
mod quarantine_scan;
#[cfg(test)]
mod quarantine_scan_tests;
#[cfg(test)]
mod quarantine_probe_tests;
pub(crate) use read_retention::{BlockStoreReadSnapshot, SlabReadAuthority, StoredExportPinKey};
mod slab_ids;
mod slab_log_fence;
mod catalog_rows;
pub(crate) use catalog_rows::{delayed_destroy_bytes_unknown, delayed_destroy_totals};
mod slab_backend;
mod durable_slab_backend;
mod slab_log_reclaim;
#[cfg(test)]
mod durable_slab_mode_tests;
#[cfg(all(test, unix))]
mod slab_log_crash_tests;
mod slab_live_stats;
pub use slab_live_stats::{SlabLive, SlabLiveStats, SLAB_LIVE_RING_SLOTS};
pub use slab_backend::block_store_file_read_counts;
use slab_backend::{
    read_block_store_file, BlockStoreReadTally, LocalSlabBackend, SlabBackend,
};
#[path = "block_store/block_store_record.rs"]
mod record;

/// Bytes a block record spends on its header, before the block's own bytes.
///
/// Re-exported rather than redefined. This was a second constant whose entire body was the
/// first one, written to widen a `pub(super)` definition so a log that CARRIES a block could
/// work out the length its address will hold. Now that both spell the record the same way, two
/// constants of one name in two modules is a thing to trip over rather than a bridge.
pub(crate) use record::BLOCK_RECORD_HEADER_LEN;
#[cfg(test)]
pub(crate) fn owned_slab_header_len_for_test() -> usize { record::OWNED_SLAB_HEADER_LEN }

/// The largest number of bytes a single block record can store: `encode_block_record` returns an
/// error above it rather than writing a truncated one.
///
/// Re-exported for the same reason as the header length above, and because it is the AUTHORITY
/// for the width of `BlockAddress::length`. A copy of the number written down beside that field
/// would go stale silently; `engine::tests::per_item_byte_budget` reads it from here.
pub(crate) use record::BLOCK_RECORD_LENGTH_MASK;

pub(crate) use record::block_index_checksums_enabled;

use paths::{
    delayed_destroy_dir, delayed_destroy_path, slab_manifest_path, file_created_unix_ms,
    ensure_slab_dir, file_modified_unix_ms, now_unix_ms, slab_path_of, sync_dir,
    sync_parent_dir, system_time_unix_ms,
};
#[cfg(test)]
use paths::slab_path;
use record::{
    decode_block_record, default_block_record_compression_enabled,
    default_block_record_compression_level, default_block_record_compression_min_bytes,
    encode_block_record, inspect_slab, logical_range_from_slab,
    sha256_hex, summarize_slab,
    BlockRecordCompression,
};
use self::slab_manifest::*;
pub(crate) use slab_ids::*;
pub(crate) use slab_manifest::{manifest_file_writes, slab_descriptors_summarised};
#[cfg(test)]
use record::{BLOCK_RECORD_COMPRESSION_NONE, BLOCK_RECORD_COMPRESSION_ZSTD};

#[derive(Debug, Error)]
pub enum BlockStoreError {
    #[error("slab {block_slab_id} read authority unavailable: {reason}")]
    SlabReadUnavailable { block_slab_id: u64, reason: &'static str },
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error(
        "block checksum mismatch for slab {block_slab_id} offset {offset} length {length}: expected {expected}, got {actual}"
    )]
    ChecksumMismatch {
        block_slab_id: u64,
        offset: u64,
        length: u64,
        expected: String,
        actual: String,
    },
    #[error("corrupt block envelope for slab {block_slab_id} offset {offset}: {reason}")]
    CorruptBlockEnvelope {
        block_slab_id: u64,
        offset: u64,
        reason: String,
    },
    /// A slab id or an offset that does not fit the address word.
    ///
    /// Its own variant rather than an `Io`, so a caller that retries I/O does not retry this:
    /// the address does not exist and writing it again will not make it exist.
    #[error("{0}")]
    AddressOutOfRange(#[from] BlockAddressOutOfRange),
}

/// Which optional parts an address carries.
///
/// Five `Option`s cost 72 bytes to wrap values of 8, 8, 4, 8 and 8. A `u64` has no spare bit
/// pattern to mean "absent", so each one pays a whole extra word for its tag, and every block in
/// the index holds an address for the life of the shard.
///
/// A sentinel would be cheaper and is NOT available here: `0` is a legitimate `stored_slab_id` and a
/// legitimate `routing_slot` -- there is a test asserting `stored_slab_id == Some(0)` -- so "zero means
/// absent" would silently erase real values. A byte of presence bits costs almost nothing and
/// cannot make that mistake.
///
/// So this byte is a PRESENCE byte and nothing else: one bit per optional part -- block id and
/// generation -- rather than an `Option` wrapped around each value. It is in-memory only and
/// never a wire field, which is what lets the bit numbering keep the hole the retired
/// routing-bucket bit left instead of paying a renumbering to close it.
const ADDRESS_HAS_BLOCK_ID: u16 = 1 << 0;
/// Whether this address HAS a generation. Its VALUE is derived from the two identities above and
/// is not stored; this bit is all that is left of the field, and it costs nothing because the
/// presence byte was already here. See [`BlockAddress::generation`].
///
/// TWO BITS THAT USED TO SIT BETWEEN THESE ARE GONE -- the routing bucket's, and the object
/// id's with the field itself -- and neither position is reused: these bits are in-memory only
/// -- `present` is not a wire field -- so the numbering is free to have holes and a hole is
/// cheaper to read than a renumbering.
const ADDRESS_HAS_GENERATION: u16 = 1 << 3;

/// THE HOLDER'S BITS, AND THIS TYPE DOES NOT INTERPRET THEM.
///
/// The tail here was SEVEN bytes inside an eight-byte rounding -- `length` 4, `block_id` 2,
/// `present` 1 -- so a second byte was ALREADY PAID FOR and widening the presence byte to a WORD
/// costs nothing. Every reconstruction of this type now reads `4 + 2 + 2`, eight in eight, and
/// the width assertions are what fail if that is wrong -- at CONST EVALUATION, which takes the
/// whole test target down rather than reporting one red test. Four of them say it independently
/// and they all had to move together.
///
/// WHY THE HOLDER OWNS THE MEANING AND THIS TYPE DOES NOT. `ElementEntry` is the payload the
/// index-log row and the resident entry SHARE, and the single place `length`, `block_id` and
/// log-residence are defined. Teaching it a holder's flags would undo exactly that, and this
/// crate already took one such consolidation apart and deliberately put it back. So these eight
/// bits are SPACE, not semantics: nothing in this file reads them, and the holder that sets them
/// is the only thing that knows what they mean.
///
/// IN-MEMORY ONLY, like the presence bits beside them and for the same reason --
/// `wire_form_survives_the_packing` asserts the serialized form carries no `present` key at all.
const HOLDER_BITS_SHIFT: u32 = 8;
const HOLDER_BITS_MASK: u16 = 0xFF00;
const PRESENCE_BITS_MASK: u16 = 0x00FF;

// THE TWO HALVES MUST NOT OVERLAP, asserted rather than left to the numbering looking right. A
// presence bit that strayed above bit 7 would be silently readable AND writable as a holder flag,
// and no other assertion in this file would fail.
const _: () = assert!(HOLDER_BITS_MASK & PRESENCE_BITS_MASK == 0);
const _: () = assert!(ADDRESS_HAS_BLOCK_ID & HOLDER_BITS_MASK == 0);
const _: () = assert!(ADDRESS_HAS_GENERATION & HOLDER_BITS_MASK == 0);
const _: () = assert!(HOLDER_BITS_MASK >> HOLDER_BITS_SHIFT == 0xFF);

/// The address as it travels on the wire and on disk.
///
/// `BlockAddress` converts through this both ways, which keeps the in-memory packing separate
/// from the on-disk shape.
///
/// The names are SHORT. An address is written once per index item, and an index-log record was
/// measured at 65.3% field names -- these were the largest remaining group of them, and
/// `page_segment_id` alone cost more than the offset it labels. The short names are the only
/// ones read: the longer spellings an earlier build used (`page_segment_id`, `extent_id`,
/// `zone_id`, `length`, `page_id`) are not accepted, so an entry carrying them does not load as
/// the same address.
///
/// This does change the shape a NEW record is written in, so a binary older than this cannot
/// read one -- the same trade the WAL and the index item made before it. Old to new is safe;
/// new to old is not.
///
/// # TWO ENCODERS READ THIS STRUCT AND THEY DO NOT AGREE
///
/// Everything about retiring a field here follows from that, so it is stated once, in the place
/// the fields are declared, rather than re-derived at each of them:
///
///   * THE INDEX LOG IS POSITIONAL. `index_log::encode_index_payload_into` builds a plain
///     `rmp_serde::Serializer`, so a field is a POSITION and not a name, and a row is an array.
///     A row LONGER than the struct decoding it is REFUSED -- measured, "array had incorrect
///     length, expected 5" -- and `index_log`'s replay propagates that with `?` rather than
///     skipping the row, deliberately: "a sweep that quietly skips what it cannot read is how
///     committed corruption becomes silent data loss". So this path fails HARD and it fails
///     LOUDLY, and that asymmetry is a decision rather than an oversight.
///
///     A ROW SHORTER THAN THE STRUCT IS NOT REFUSED, AND THIS PARAGRAPH USED TO SAY IT WAS.
///     "A row whose length does not match" was half of a length check and there is no length
///     check: serde's derived `visit_seq` fills a slot the array never reached with `Default`.
///     Measured on this struct, arities 4, 3 and 2 all load -- arity 4 loads an address whose
///     `generation` is absent, which is the one slot below whose PRESENCE is a meaning. What
///     looks like a refusal is arity 1 and under, and that is the absent `#[serde(default)]` on
///     `length` reported as "invalid length 1, expected struct BlockAddressWire with 5
///     elements": a missing REQUIRED FIELD, not an arity the decoder checked. `index_log`'s
///     `IndexItemRow` closes the same hole one struct up by reading the arity off the array
///     header; [`BlockAddressRow`] now closes it here the same way, so arities 4, 3 and 2 are
///     REFUSED rather than defaulted. The sentence above describes what the DERIVED impl did,
///     and is kept because it is the reason the gate exists.
///
///   * THE SERVED INDEX IS NAMED. `engine::encode_index_bytes` builds its serializer
///     `.with_struct_map()`, so a row is a map and a reader simply DROPS the keys its struct no
///     longer declares -- measured, silently, with every remaining value intact.
///
/// AND THE VERSION STAMP GUARDS THE TOLERANT ONE. `engine::SHARD_INDEX_FORMAT_VERSION` is checked
/// before the SERVED index decodes, and a mismatch is treated as an absent index so the caller
/// replays -- slower and correct. The positional index log carries no struct version at all: its
/// container byte holds a codec and a record SHAPE (whole / delta / anchor), not a version.
///
/// SO THE COST OF RETIRING A SLOT IS NOT "THE STORED SHAPE MOVES". It is whether the slot carried
/// a MEANING that the named path would drop in silence. `rs` and `h` carried none -- both were
/// read and ignored -- and they are gone. `g` carries one, because its PRESENCE is
/// `ADDRESS_HAS_GENERATION`, so retiring it needs the stamp to refuse the old shape first.
/// `shorter_struct_against_an_existing_row` at the end of this file drives all four cases.
/// How many positional slots a stored address array carries.
///
/// ONE PLACE, because [`BlockAddressWire`] has this many fields and [`BlockAddressRow`] refuses an
/// array that does not carry this many. Two spellings of one arity is how a reader comes to refuse
/// what the writer beside it just wrote.
const BLOCK_ADDRESS_SLOTS: usize = 5;

/// THE ARITY GATE ON THE POSITIONAL ADDRESS ARRAY: an array SHORT AT ITS TAIL is refused here.
///
/// # THE DEFECT THIS CLOSES
///
/// Four of [`BlockAddressWire`]'s five slots carry `#[serde(default)]`. The NAMED map arm needs
/// that -- the served index is a map and a reader must go on finding `g` by its own name wherever
/// it sits -- and the POSITIONAL arm must not have it: serde's derived `visit_seq` fills a slot
/// the array never reached with `Default`, so a FOUR-slot array loaded as a five-slot one whose
/// `generation` said `None`.
///
/// `generation` is the one slot here whose PRESENCE is a meaning: it becomes
/// `ADDRESS_HAS_GENERATION`. So a defaulted tail does not produce a smaller address, it produces
/// an address that has LOST one. Measured, not assumed: the entry comes back with `present: 1`,
/// so the generation bit (`1 << 3`) is CLEAR and the row reads as carrying no generation at all.
/// `block_index_written_key` renders the ref key from it, so a dropped generation MOVES the key
/// the block is filed under -- an omitted ref key "restores to a different handle entirely",
/// which is the consequence recorded against index version 6. And the index log carries NO
/// version of its own, so the stamp cannot refuse this shape; the arity is the only thing that
/// can.
///
/// `index_log`'s `IndexItemRow` closes exactly this hole one struct up, where the same defaulting
/// turned a stored TOMBSTONE into a LIVE row and brought back a deleted object with no error
/// anywhere. The paragraph on [`BlockAddressWire`] said "nothing closes it here yet". This is it.
///
/// # WHY AN ARITY MAY BE CHECKED AT ALL
///
/// Because no legitimately-written array is ever short. `From<ElementEntry> for BlockAddressWire`
/// builds every field, there is no `skip_serializing_if` anywhere on the struct, and the slots
/// that were retired (`rs` and `h`) made already-written arrays LONGER, not shorter --
/// `shorter_struct_against_an_existing_row` drives that, and `rmp_serde` already refuses the long
/// side with "array had incorrect length". This makes the two sides symmetric, and that is the
/// whole of the change.
///
/// # REFUSED, NOT PADDED
///
/// Substituting a safe value for an absent slot is the same defect with better manners: the array
/// did not say `None`, and a reader that invents an answer cannot be told from one that read a
/// real one.
struct BlockAddressRow(BlockAddressWire);

impl From<BlockAddressRow> for BlockAddressWire {
    fn from(row: BlockAddressRow) -> Self {
        row.0
    }
}

impl TryFrom<BlockAddressRow> for ElementEntry {
    /// Named off the existing conversion rather than restated, so the two cannot drift: this row
    /// adds an arity check and changes nothing about what a well-formed address means.
    type Error = <Self as TryFrom<BlockAddressWire>>::Error;

    fn try_from(row: BlockAddressRow) -> Result<Self, Self::Error> {
        Self::try_from(row.0)
    }
}

impl<'de> serde::Deserialize<'de> for BlockAddressRow {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        /// Refuses to report exhaustion, so a derived `visit_seq` cannot default a slot the array
        /// never reached. The arity check below catches a short array first on every format that
        /// states a length up front -- msgpack does, and msgpack is the only shape the index log
        /// is written in -- and this is what holds when one does not.
        struct EverySlotPresent<A>(A);

        impl<'de, A> serde::de::SeqAccess<'de> for EverySlotPresent<A>
        where
            A: serde::de::SeqAccess<'de>,
        {
            type Error = A::Error;

            fn next_element_seed<T>(&mut self, seed: T) -> Result<Option<T::Value>, Self::Error>
            where
                T: serde::de::DeserializeSeed<'de>,
            {
                match self.0.next_element_seed(seed)? {
                    Some(value) => Ok(Some(value)),
                    None => Err(<A::Error as serde::de::Error>::custom(format!(
                        "a stored address ran out of positional slots before all {BLOCK_ADDRESS_SLOTS} were read; a missing tail slot reads back as its default, which drops a generation the row carried and MOVES the ref key the block is filed under"
                    ))),
                }
            }

            fn size_hint(&self) -> Option<usize> {
                self.0.size_hint()
            }
        }

        struct EitherShape;

        impl<'de> serde::de::Visitor<'de> for EitherShape {
            type Value = BlockAddressRow;

            fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(
                    out,
                    "a stored address: {BLOCK_ADDRESS_SLOTS} positional slots, or a named map"
                )
            }

            /// THE POSITIONAL ARM, WHICH IS THE ONE THAT IS STRICT.
            fn visit_seq<A>(self, seq: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                if let Some(slots) = seq.size_hint() {
                    if slots != BLOCK_ADDRESS_SLOTS {
                        return Err(<A::Error as serde::de::Error>::custom(format!(
                            "a stored address carries {slots} positional slots, not {BLOCK_ADDRESS_SLOTS}: a missing tail slot reads back as its default, which drops a generation the row carried and MOVES the ref key the block is filed under"
                        )));
                    }
                }
                <BlockAddressWire as serde::Deserialize>::deserialize(
                    serde::de::value::SeqAccessDeserializer::new(EverySlotPresent(seq)),
                )
                .map(BlockAddressRow)
            }

            /// THE NAMED ARM, WHICH STAYS TOLERANT ON PURPOSE.
            ///
            /// The served index is written `.with_struct_map()`, so a row is a map, `g` is found
            /// by its own name wherever it sits, and a key the struct stopped declaring is simply
            /// dropped. Nothing moves in that encoding, so nothing there needs refusing.
            fn visit_map<A>(self, map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                <BlockAddressWire as serde::Deserialize>::deserialize(
                    serde::de::value::MapAccessDeserializer::new(map),
                )
                .map(BlockAddressRow)
            }
        }

        deserializer.deserialize_any(EitherShape)
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct BlockAddressWire {
    /// THE MERGED ADDRESS WORD, AND DELIBERATELY NOT AN ALIAS OF THE OLD SPELLING.
    ///
    /// It would have been one line to give this `alias = "ps"` and read an old index without a
    /// migration. That line is the whole hazard: an old record's `ps` of 1 beside an `o` of 2
    /// would land here as the word 1, which is slab 0 offset 1 -- a well-formed address for a
    /// block that is not the one that was written. Nothing would fail. So the old names are NOT
    /// aliases of this field, and an entry carrying them and not this one is REFUSED.
    ///
    /// AN `Option` ONLY SO THE ABSENCE IS VISIBLE. The conversion requires it and says what is
    /// missing; it is never written absent.
    ///
    /// WHY THE OLD NAMES ARE NOT KEPT HERE AS DECOYS. Naming `ps` and `o` as their own fields
    /// would give a better message, and it costs two slots on the wire that cannot be skipped:
    /// the index log packs this struct POSITIONALLY -- `encode_index_payload_into` uses a plain
    /// `rmp_serde::Serializer`, so a field is a position and not a name -- and a
    /// `skip_serializing_if` there shortens the array and shifts every field after it. Two nils
    /// on every stored address is a worse trade than a less specific message, and the refusal is
    /// loud either way: in a NAMED encoding the old keys are unknown and this field is absent, in
    /// the POSITIONAL one the old record is an array shorter than this struct has fields.
    ///
    /// AND THE LAST SENTENCE OF THAT IS NOW MEASURED RATHER THAN ASSERTED, which is what let two
    /// slots leave. A positional row LONGER than the struct decoding it is refused -- "array had
    /// incorrect length" -- and a named row simply drops the keys the struct stopped declaring.
    /// So the cost of retiring a slot is not "the stored shape moves and something reads it
    /// wrong"; it is exactly whether the slot carried a MEANING the named path would drop in
    /// silence. See `shorter_struct_against_an_existing_row` at the end of this file.
    #[serde(rename = "a", default)]
    address: Option<u64>,
    #[serde(rename = "l")]
    length: u64,
    #[serde(
        rename = "pi",
        default
    )]
    block_id: Option<u64>,
    #[serde(
        rename = "oi",
        default
    )]
    object_id: Option<u64>,
    /// THE ONLY OPTIONAL SLOT LEFT, AND IT IS NOT DEAD WEIGHT -- ITS PRESENCE IS A MEANING.
    ///
    /// `rs` (the routing bucket) and `h` (the digest) used to sit around this one, read and
    /// ignored and written as nil, because removing them looked like a format break for no gain.
    /// They are gone; `g` stays, and the difference between them is the whole of
    /// `a_named_row_keeps_g_by_name_which_is_why_this_change_needs_no_stamp` below.
    ///
    /// `rs` and `h` were dead in both directions: nothing read them and nothing wrote them. `g`
    /// is read. Its VALUE is cross-checked against `block_id.or(object_id)` just below, and its
    /// PRESENCE becomes `ADDRESS_HAS_GENERATION` -- so a reader that stopped declaring this field
    /// would not lose a nil, it would load every address with no generation at all and move every
    /// block handle it resolves through. On the named encoding that happens SILENTLY. Retiring
    /// this slot therefore needs the served-index version stamp to refuse the old shape first,
    /// which is a separate change; retiring the other two did not.
    #[serde(
        rename = "g",
        default
    )]
    generation: Option<u64>,
}

/// A STORED `g` THAT DISAGREES IS REFUSED, LOUDLY AND BEFORE THE DECODE COMPLETES.
///
/// `generation` is no longer a field: it is derived as `block_id.or(object_id)`. Every write path
/// in this engine has always produced exactly that value, so a store this binary wrote round-trips
/// unchanged and the stored shape does not move -- `g` is still written and still read.
///
/// The one thing that MUST NOT happen silently is loading a store whose `g` says something else.
/// `generation` is hashed into [`block_index_handle`] and rendered into the block-ref key, and
/// those handles are written to disk inside the lookup's refs. Deriving a different value for an
/// index that stored its own would recompute every handle, and the refs already on disk would
/// point at nothing -- which is precisely how a counter in this position lost an object once
/// before. Rejecting the load surfaces that as a failure to open, not as a missing object later.
///
/// This is why the conversion is `try_from` rather than `from`: it is the only point where a
/// disagreement can be seen at all.
impl TryFrom<BlockAddressWire> for ElementEntry {
    type Error = String;

    fn try_from(wire: BlockAddressWire) -> Result<Self, Self::Error> {
        // THE SPLIT SPELLING IS REFUSED BEFORE ANYTHING IS DERIVED FROM IT.
        //
        // An index written before the merge carries the slab and the offset as two fields, and
        // there is no way to read one as a merged word that is not silently wrong: `ps: 1, o: 2`
        // taken as a word is slab 0, offset 1 -- a valid-looking address for the wrong block. So
        // the old names are not aliases of `a`, which makes such an entry arrive here with no
        // address at all, and this is the first thing the conversion does: ahead of the
        // generation check, ahead of building anything, and naming the migration rather than
        // just failing.
        let Some(address) = wire.address else {
            return Err(
                "this index entry has no address word: an index written before the slab id and \
                 the offset merged spells them as two separate fields (`ps` and `o`, or \
                 `page_segment_id` and `offset`), and this binary cannot read one. Reading a \
                 split address as a merged word would produce a well-formed address for a \
                 different block, so it is refused. Re-dump the index with the binary that wrote \
                 it, then load it here"
                    .to_string(),
            );
        };
        let block_slab_id = u64::from(extract_block_slab_id(address));
        let offset = u64::from(extract_block_offset(address));
        let derived = wire.block_id.or(wire.object_id);
        // A STORED VALUE is checked; a stored ABSENCE is honoured.
        //
        // Those are two different things and it matters which is which. A stored `g` of 7 beside a
        // `block_id` of 4 is a disagreement: the writer recorded a generation this binary cannot
        // reproduce, and deriving 4 instead would recompute the block handle. That is refused.
        //
        // A `g` that is not there at all is not a disagreement -- it is an index written before
        // the field existed. The OLDEST spelling this tree still loads is exactly that shape:
        // `page_segment_id` / `routing_slot` / `page_refs`, a `page_id`, and no generation key
        // anywhere (`engine::tests::part3::core_index_loads_legacy_bucket_page_field_names` holds
        // those bytes). Such an index has always loaded with NO generation, and it must keep
        // doing so -- deriving one for it would move every key it resolves through. So the
        // presence comes from the wire and only the VALUE is derived.
        if let Some(stored) = wire.generation {
            if Some(stored) != derived {
                return Err(format!(
                    "stored address generation {:?} disagrees with block_id.or(object_id) {:?} \
                     at slab {} offset {}: this index was written in a shape this binary cannot \
                     reproduce, and loading it would recompute every block handle",
                    wire.generation, derived, block_slab_id, offset
                ));
            }
        }
        // There is no routing bucket to not pass any more: the slot that used to be read off the
        // wire and discarded here is gone from the struct entirely.
        ElementEntry::try_from_wire_parts(
            block_slab_id,
            offset,
            wire.length,
            wire.block_id,
            wire.generation.is_some(),
        )
        .map_err(|out_of_range| out_of_range.to_string())
    }
}

/// THE CONVERSION LIVES ON THE HOLDER BECAUSE THE HOLDER IS THE ONLY SCOPE WITH ALL FOUR VALUES.
///
/// This used to be `From<BlockAddress>`, and it could be: the address held the length and the block
/// id itself, so being handed one address was being handed the whole row. It is not any more. The
/// address is one word, and `l` and `pi` are filled from fields that now sit beside it -- so the
/// conversion has to start from the thing that holds both halves.
///
/// AND THAT IS WHY THE SLOTS DID NOT MOVE. The wire struct is untouched: five slots, same names,
/// same order, same values. The alternative -- dropping `l` and `pi` because the address no longer
/// declares them -- was never available. The index log packs this struct POSITIONALLY with a plain
/// `rmp_serde::Serializer` and carries NO struct version, so a row that stopped declaring a slot
/// would be read by a build that still declares it, and the served index's format stamp cannot
/// help because it guards the NAMED path only. A stamp-free change was therefore the requirement,
/// not the happy accident, and moving this impl up one level is what buys it.
///
/// WHICH WAY ROUND THAT BITES IS NOT WHAT THIS USED TO SAY. "A shortened array is refused as
/// array had incorrect length" was the wrong direction: measured, a LONGER array is refused that
/// way and a SHORTER one is accepted with its missing tail slots read back as defaults. So the
/// risk in dropping a slot here is not a loud refusal of every stored row -- it is a SILENT
/// reinterpretation of every stored row by a reader that still expects the slot, which is worse
/// and was being counted as the safe case.
impl ElementEntry {
    /// Serialize this address as the MAP `serde_json::to_value(self)` builds and encodes: the same
    /// five names in the order a `Value` object keeps them (sorted), a `None` as nil, every number
    /// as an unsigned integer. A streaming writer that has to agree with a `Value` byte for byte,
    /// in every encoder, without building the `Value`.
    pub(crate) fn serialize_as_sorted_map<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let wire = BlockAddressWire::from(self.clone());
        let mut map = serializer.serialize_map(Some(5))?;
        map.serialize_entry("a", &wire.address)?;
        map.serialize_entry("g", &wire.generation)?;
        map.serialize_entry("l", &wire.length)?;
        map.serialize_entry("oi", &wire.object_id)?;
        map.serialize_entry("pi", &wire.block_id)?;
        map.end()
    }
}

impl From<ElementEntry> for BlockAddressWire {
    fn from(entry: ElementEntry) -> Self {
        Self {
            address: Some(entry.address().address_word()),
            length: entry.length(),
            block_id: entry.block_id(),
            object_id: None,
            // `routing_bucket` and `sha256` used to be written here as nil, because the slots
            // were kept. Both slots are gone, so there is nothing to write: the bucket is the
            // container's answer and the block envelope carries the digest that verifies the bytes.
            generation: entry.generation(),
        }
    }
}

/// A BYTE BUDGET, NOT A DEFAULT WIDTH.
///
/// There are two of these per stored record -- one in the model map a read resolves through, one
/// inside the block-index entry -- and both live for the life of the shard, so this is the most
/// numerous structure in the engine. `engine::tests::per_item_byte_budget` counts them at two
/// corpus sizes and ranks every per-item structure by `size_of` x count; this one heads the list
/// at both.
///
/// `length` is 32 bits and `block_id` is 16 because THE ENCODER REFUSES ANYTHING WIDER, not
/// because either width looked like enough. `encode_block_record` returns an error above
/// `BLOCK_RECORD_LENGTH_MASK` (2^30 - 1) bytes for a record, and above `u16::MAX` for a block
/// id -- so `length` holds four times the largest length that can ever reach it and `block_id`
/// holds EXACTLY the largest block id that can.
///
/// `address` is ONE WORD HOLDING TWO NUMBERS: the slab in the high 32 bits, the offset inside
/// that slab in the low 32. See [`make_block_address_word`] for why each half fits, and
/// [`storage_config::MAX_BLOCK_SLAB_TARGET_BYTES`] for the knob that bounds the offset.
///
/// Every narrow field is read and written through `u64` (`length()`, `block_id()`,
/// `block_slab_id()`, `offset()`, `from_parts`, `set_block_id`), so nothing outside this file
/// knows the width. `length` SATURATES rather than truncating -- see `narrow` below. The two halves
/// of `address` and the `block_id` do NOT saturate, because each of them saturated is a perfectly
/// plausible name for a DIFFERENT block or block. They are checked and the caller is refused -- see
/// [`BlockAddress::try_from_parts`] and `narrow_block_id`.
///
/// `generation` used to sit here as a seventh field. It is now DERIVED -- see [`BlockAddress::generation`].
///
/// `routing_bucket` used to sit here as a sixth. IT IS NOW THE CONTAINER'S ANSWER, not the block's.
/// A block's bucket is `start + FNV-1a-64(object_key) % width`, and since the routing range a store
/// was built under is STAMPED beside its index -- a disagreeing range is refused before the decode,
/// and an unstamped store has its built range honoured and stamped -- that expression evaluated on
/// load is the same number the writer stamped. So the field was a cache of a pure function of the
/// key, in a structure there are two of per stored record. Six readers were ALREADY computing it
/// with `unwrap_or_else(block_routing_bucket(..))` whenever the field happened to be absent; they
/// are now simply the only shape, and the walk-based readers take the bucket they are walking
/// (`LiveBlockEntry::filed_bucket`). The read path takes it as an ARGUMENT, which is what the write
/// path (`append_value`) has always done.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockAddress {
    /// Slab id in the high 32 bits, offset in the low 32, and that is the WHOLE structure. Read it
    /// through [`BlockAddress::block_slab_id`] and [`BlockAddress::offset`]; the raw word is
    /// [`BlockAddress::address_word`] and is what the stored form carries.
    ///
    /// THE SIZE, THE BLOCK ORDINAL AND THE STATUS BITS USED TO SIT HERE. They are now explicit
    /// fields on [`ElementEntry`], the holder every container stores, and the serde that writes
    /// this word onto the wire lives THERE rather than here -- it has to, because the wire row
    /// spells all four and only the holder has all four in scope.
    address: u64,
}

/// The width this structure is budgeted at, so a field added to it is a BUILD failure.
///
/// 16 bytes: one 64-bit address word, one 32-bit length, a 16-bit block id and the presence
/// byte -- 15 bytes of field and one of alignment. Nothing stopped this growing before it was
/// written down; it had already moved twice, and this sentence then said 24 for a while after
/// the structure was 16.
///
/// THE ASSERT BELOW IS THE AUTHORITY, NOT THIS SENTENCE. The 64-bit identity named above is
/// GONE -- its removal is what the rest of this entry is the record of -- and prose stating a
/// width cannot be trusted to move with the structure. That is why the reconstruction beside
/// the assert adds the groups up rather than restating a total.
///
/// IT WAS 48, THEN 40, THEN 32, AND EVERY STEP SHED A WHOLE EIGHT BYTES OF PAYLOAD. At 48 the
/// payload was 45 bytes, at 40 it was 37 and at 32 it was 29, and in each case every field shared
/// one eight-aligned group: taking any ONE field from 8 bytes to 4 -- or from 4 to 2 -- lands the
/// payload one step below the boundary and it rounds straight back up. So no SINGLE-FIELD
/// NARROWING has ever been worth anything here.
///
/// WHAT THAT RULE DOES NOT SAY, AND USED TO: it does not say a narrowing cannot help. It says a
/// narrowing of ONE field cannot. Fields narrowed or shed TOGETHER shed a whole eight bytes
/// between them and cross the step exactly as shedding one eight-byte field does. That is what
/// happened at 40 -> 32: `block_slab_id` and `offset` were 8 bytes each and became 4 and 4 in one
/// word. And it is what happens here.
///
/// 32 -> 24 IS TWO CHANGES NEITHER OF WHICH IS WORTH ANYTHING ALONE, and the record of what each
/// was worth in isolation is the point:
///
///   * `routing_bucket` LEAVES. Four bytes off a 29-byte payload is 25, which rounds straight back
///     to 32. Worth ZERO on its own.
///   * `block_id` goes from 32 bits to 16, which `encode_block_record` has always proved safe by
///     refusing anything wider. Two bytes off 29 is 27, which rounds back to 32. Worth ZERO on its
///     own -- this file said so, and said it correctly.
///
/// TOGETHER they shed six, the payload is 23, and it rounds to 24. The narrowing that was "worth
/// exactly zero" is worth the WHOLE STEP once the bucket is gone; what was wrong was not the
/// arithmetic but treating a per-field verdict as a verdict on the field.
///
/// THE FLOOR WAS 24 WHILE `object_id` WAS HELD, and the payload arithmetic said the field had to
/// LEAVE rather than narrow. It has left, so the floor below is 16 and the paragraphs that
/// follow are the record of why narrowing was never going to do it. Reaching 16 needs a tail of 8 over an eight-aligned group of 8, and
/// the tail is `object_id` plus the length (4), the block id (2) and the flag word (2). So
/// `object_id` at four bytes leaves a tail of 11 and the struct at 24, at two bytes a tail of 9 and
/// the struct at 24, and only at ONE byte or GONE does the tail fit. That is this file's own rule
/// read forwards: a narrowing of one field is worth nothing, and here even the narrowing is worth
/// nothing unless it goes all the way.
///
/// AND THE FIELD IS A CACHE OF A PURE FUNCTION OF FIELDS THE ENTRY ALREADY HOLDS, which is what
/// decides it. `BlockIndex` carries `object_key`, `model_id` and `element_name` beside this address
/// and `ShardState` carries the shard, so `stable_block_object_id(shard, kind, key)` is
/// computable wherever a block entry is. Measured by
/// `engine::tests::address_footprint::the_object_id_on_a_live_block_entry_is_the_hash_of_fields_beside_it`
/// over every live block entry at two corpus sizes: the stored id equalled that derivation on 2,524
/// of 2,524 entries and on 20,632 of 20,632, and differed on NONE. #1974 established the derivation
/// at about thirty sites, `index_log` already STRIPS a derivable id from the row it writes
/// (`a_row_does_not_write_the_object_id_it_can_derive`), and the read sites already carry
/// `unwrap_or_else(|| stable_block_object_id(..))`. The in-memory field is the last copy.
///
/// WHAT ACTUALLY PINS IT, and it is NOT the registry's key. The claim here used to be that
/// `engine::block_in_wal::read_block` resolves a durably-acked block through a registry keyed
/// `(store, shard, object_id)` "with no bucket in it", and that a per-bucket ordinal cannot address
/// that registry. The second half is true and the first half is not the constraint: that registry is
/// live-path state that is NEVER PERSISTED -- a reload replays the WAL and `register_at` refills it
/// from the index -- so re-keying it costs nothing durable, and `read_block_bytes` already takes the
/// routing bucket as an argument and uses it two lines above the call to build its cache key. The
/// bucket is in hand. The field does not need an ordinal; it needs to be RECOMPUTED.
///
/// THE REAL CONSTRAINT IS THAT AN OMISSION AT A READ SITE IS SILENT. `read_block` is what serves a
/// block whose only durable copy is its WAL record, so a reader that cannot supply the identity does
/// not read a stale block -- it reads MISSING for a durably acknowledged write, which is the exact
/// hole `block_in_wal` exists to close. The routing bucket could be threaded as an `Option` because
/// an absent bucket only weakens a cache key; an absent identity loses data on read. So the field
/// can leave only behind an identity the COMPILER demands at every one of those sites -- the
/// doctrine `compaction::compact_block_addresses` already states, where `Item = (u32, &mut
/// BlockAddress)` "makes the caller say it, and the compiler name any caller that cannot". An
/// `Option<u64>` threaded to the same sites would compile with `None` and lose a block quietly.
///
/// THAT CONSTRAINT IS NOW SATISFIED, AND IT IS WHAT THIS PARAGRAPH USED TO BE WAITING FOR.
/// `engine::hashing::BlockIdentity` is that identity: `read_block_bytes` and `read_block_shared` take
/// one by value instead of recovering an object from `address.object_id()` with `and_then`, and the
/// type has NO constructor that accepts an id. `BlockIdentity::of` takes the shard, the kind and the
/// key and derives it, so a caller cannot pass a stale id, an id from somewhere else, or none at all
/// -- there is no value of that shape to pass. The read path no longer reads this field.
///
/// WHAT THE COMPILER NAMED WHEN THE TYPE WENT IN, which is the measurement of the doctrine rather
/// than a restatement of it: four production sites had no key in hand at all. `FastPathRead::Hash`
/// carried `fields` and a bucket derived FROM the key and then dropped the key;
/// `compact_block_addresses` took `Item = (u32, &mut BlockAddress)`, so thirteen relocation arms
/// each holding a key could not pass one; `packed_blocks::read_feature_point`,
/// `read_feature_point_cached`, `product_model::read_sequence_row` and `context::read_context_value`
/// took an address and a timestamp and nothing that named an object. Every one of them had a caller
/// that did hold the key, which is why the threading terminates.
///
/// AND IT FOUND SEVEN READS THAT NAMED THE WRONG ELEMENT. A context node is resolved
/// `hashes[key][CONTEXT_NODE_FIELD]` OR, for blocks written before that move, `context_nodes[key]`
/// -- and all seven sites named `Some(CONTEXT_NODE_FIELD)` for BOTH arms, with a comment asserting
/// they were the same lookup. `storage_bucket_internals::model_map_block_address` is the authority
/// and spells the second arm `("context_node", None)`. Under the old shape only the element was
/// wrong, because the object came off the address, so the in-log fallback built the block key
/// `(id, Some("meta"))` for a block registered as `(id, None)` and missed it -- MISSING for a
/// durably acknowledged write, on exactly the path this whole entry is about. The identity cannot be
/// built without naming a kind, so the arms had to separate and the element came right with them.
///
/// WHAT THE FIELD COST WHEN IT WENT, stated so the next change does not have to re-derive it.
/// Shedding `object_id` was ONE change and not two: it was a whole eight-byte field in the
/// eight-aligned group, so the group became 8, the tail stayed 4 + 2 + 1 = 7 and rounded to 8, and
/// the struct is 16. That is this file's own rule read correctly -- "a narrowing of ONE field
/// cannot [pay]" is about narrowing, and shedding eight bytes from the aligned group IS a whole
/// step. `BlockIndex` followed 64 -> 56 and the block-list stride 72 -> 64.
///
/// WHAT IT COST WAS THE STORED SHAPE, AND THE STAMP IS WHAT PAYS FOR IT. `generation` was
/// `block_id.or(object_id)`; it is now the block id alone. For a BLOCK-RESIDENT block that is the
/// same value it always was. For a WAL-RESIDENT block -- where the block id is absent -- the
/// generation WAS the object id and is now `None`, and `state::block_index_handle` hashes the
/// generation while `state::block_index_written_key` renders it into the ref key already on disk.
/// So every WAL-resident ref moves, and that is what the format stamp pays for.
///
/// THE STAMP LEDGER, WRITTEN DOWN HERE BECAUSE A VALUE IN A CONVERSATION IS NOT A LEDGER.
/// `engine::SHARD_INDEX_FORMAT_VERSION` was 3 when this paragraph was first drafted, and 4 was
/// RESERVED for this change on that basis. It is not 3 any more: the container-block tombstone took
/// it 3 -> 5, skipping 4 to hold the reservation. That reservation did not survive main moving past
/// it. This change therefore takes **6**, and the next one takes 7.
///
/// 7 IS NOW TAKEN, by the object list storing its SLOTS instead of a sorted set of its ids: the
/// sequence a bucket writes is in slot order and spells a placeholder `null`, so the bytes of every
/// bucket holding more than one object move. The next change takes 8. An index written before that
/// change still loads -- an ascending run of bare ids restores to ascending positions, which is
/// where the old loader would have put them -- so the stamp is paid for the WRITE side moving, not
/// for a read that would otherwise misparse.
///
/// 4 IS A HOLE AND MUST NEVER BE TAKEN. A hole is free going forwards and lethal going backwards,
/// because the two comparisons are not the same: `engine.rs` checks the served index with `!=` and
/// refuses either direction, but `persistence.rs` checks the BASE SNAPSHOT with `<`. A binary
/// carrying 4 computes `5 < 4 == false`, falls through to `IndexLoadPath::Accepted`, and reads a
/// 5-stamped store as though it were its own -- which is the silent misread the stamp exists to
/// prevent, reached by the one route the guard does not cover. So the rule is that a stamp may only
/// ever INCREASE: read the constant from the tree immediately before committing and take the next
/// value above it.
///
/// AND THE REASON THE STAMP IS NOT OPTIONAL IS THAT THE DECODE CANNOT SEE THE DISAGREEMENT. An
/// old row `{oi: 42, block_id: None, g: 42}` passes the generation cross-check in
/// [`TryFrom<BlockAddressWire>`] because BOTH sides of that comparison come off the wire and an
/// old row agrees with itself. It then builds an address whose `ADDRESS_HAS_GENERATION` bit is SET
/// while [`BlockAddress::generation`] answers `None` -- presence recorded, value absent -- and the
/// consequence appears later, on a recovery path. Refusing the load is the only point at which
/// that is visible at all.
///
/// THE `oi` SLOT STAYS ON THE WIRE AND IS WRITTEN EMPTY. `BlockAddressWire` is a separate struct
/// and the index log packs it POSITIONALLY, so retiring the slot would shorten that array and
/// refuse every existing row. Keeping it is also what lets the decode go on cross-checking an old
/// `g`. It cannot be written with a real value: `From<BlockAddress> for BlockAddressWire` is handed
/// an address and nothing else, and this type rides `#[serde(into)]` through fifteen nested
/// `ShardState` maps where the object key is the OUTER map key -- so there is no identity in scope
/// at the point the slot is written, and putting one there is a serializer rewrite rather than a
/// constructor change.
const _: () = assert!(std::mem::size_of::<BlockAddress>() == 8);

/// EIGHT BYTES: ONE WORD, AND NOTHING BESIDE IT.
///
/// The slab id is the high 32 bits and the offset the low 32, which is exactly 64 bits with no
/// spare bit -- see [`make_block_address_word`] for what bounds each half. There is no
/// bit-packing here and there is no room for any.
///
/// # WHAT THE THREE SIBLINGS COST WHEN THEY LEFT, WHICH WAS NOTHING
///
/// `length` (4), `block_id` (2) and `present` (2, a flag word) did not vanish. They RELOCATED onto
/// [`ElementEntry`], and 8 + 4 + 2 + 2 = 16 exactly -- the same 16 this structure cost
/// while it held them. The word sheds eight bytes and the holder sheds none, at every population
/// that holds an address: the model map level-2 value, the `BTreeMap` stride over it, the
/// optional holder, the row payload and the index entry are all unmoved.
/// `engine::tests::address_footprint::the_priced_shapes_for_an_address_and_its_siblings` measures
/// every one of them, with two controls that say the instrument is not blind -- one entry minus a
/// byte of field, which does NOT move, and one plus a whole word, which does.
///
/// SO THIS IS NOT A FOOTPRINT CHANGE AND MUST NOT BE READ AS ONE. It is a change of SHAPE: the
/// address is one opaque word, and the size, the block ordinal and the status bits are explicit
/// fields on the row that holds it instead of private fields inside the address. What that buys
/// is that each of the four is named where it is used, and can be narrowed, packed or dropped on
/// its own evidence. What it buys in bytes today is zero, and the row above says so.
///
/// # AND THE RULE IN THIS FILE NEEDED ONE MORE CLAUSE
///
/// The rule here was: a narrowing of ONE field is worth nothing, because the payload lands one
/// step below the eight-aligned boundary and rounds straight back; fields shed TOGETHER cross the
/// step and pay. Both halves are still true, and the 40 -> 32 and 32 -> 24 steps are the record
/// of the second half working.
///
/// What the rule did not say is that SHEDDING AND RELOCATING ARE NOT THE SAME MOVE. Three fields
/// left this structure together -- seven bytes, a whole step by that arithmetic -- and the total
/// paid is zero, because every holder had to take them.
///
/// So the clause is: A FIELD ONLY PAYS WHEN IT STOPS BEING STORED ANYWHERE, not when it stops
/// being stored HERE. Every earlier step out of this structure passed that test, which is why
/// each one was real: `routing_bucket` became a pure function of the object key, `generation` a
/// derivation of the block id, `object_id` a derivation of the shard, the kind and the key. Each
/// of those left the SYSTEM. `length` and `block_id` cannot: [`BlockStore::read`] sizes its read
/// with the length, so it is needed before a block can be read at all; and the live filter and
/// `BlockIndex::log_backed` read the block id precisely SO THAT they answer with no I/O.
const _: () = {
    let word = 8; // the slab in the high half, the offset in the low half
    let beside_it = 0; // length, block id and presence byte are on the holder now
    assert!(word + beside_it == std::mem::size_of::<BlockAddress>());
};

/// AND THE HOLDER IS THE WORD PLUS THE TAIL IT TOOK, reconstructed rather than restated so that a
/// field moving between the two cannot leave the arithmetic adding up for the wrong reason.
///
/// This is the assertion that makes the zero above checkable: if either width moves on its own,
/// this fails.
const _: () = {
    let group = std::mem::size_of::<BlockAddress>(); // 8 -- the word
    let tail = 4 + 2 + 2; // length, block id, flag WORD
    assert!(group + (tail + 7) / 8 * 8 == std::mem::size_of::<ElementEntry>());
};

/// ONE WORD NAMES A BLOCK: slab in the high 32 bits, offset in the low 32.
///
/// Both halves are bounded, and neither bound is arithmetic -- each is something the engine
/// enforces:
///
///   * THE OFFSET is bounded by the slab target, which is now capped at
///     [`storage_config::MAX_BLOCK_SLAB_TARGET_BYTES`] and refused at configuration load above
///     it. `should_roll_before_append` rolls whenever `write_offset + record_len` would exceed
///     the target, and a record is never zero bytes, so the highest offset a store can record
///     is `target - 1`. At the capped target that is exactly `u32::MAX`.
///   * THE SLAB ID is bounded by [`MAX_ADDRESSABLE_BLOCK_SLAB_ID`], which sits below the two
///     sentinel ids. Slab ids are minted sequentially from zero, so a store would have to roll
///     four billion slabs -- sixteen exbibytes at the capped target -- to reach it.
///
/// Nothing here saturates. A saturated length reads as broken because it is larger than any
/// length the encoder accepts; a saturated address is a perfectly plausible address for a
/// DIFFERENT block, and a read that follows it returns the wrong bytes with no error anywhere.
/// So the constructors check, and refuse.
pub const fn make_block_address_word(block_slab_id: u32, offset: u32) -> u64 {
    ((block_slab_id as u64) << 32) | (offset as u64)
}

/// The slab half of an address word. See [`make_block_address_word`].
pub const fn extract_block_slab_id(address: u64) -> u32 {
    (address >> 32) as u32
}

/// The offset half of an address word. See [`make_block_address_word`].
pub const fn extract_block_offset(address: u64) -> u32 {
    (address & 0xFFFF_FFFF) as u32
}

/// The largest slab id an address can name.
///
/// The two sentinel slab ids -- `engine::HOT_BLOCK_SLAB_ID` and `wal_record::WAL_LOG_SLAB_ID` --
/// sit at the top of the 32-bit range, so a real slab id has to stay below them. They used to
/// sit at the top of the SIXTY-FOUR bit range, which is precisely what made the slab id look
/// un-narrowable: `record_cost` proved a bare `as u32` destroys them, and it does. Moving them
/// rather than narrowing around them is what makes the merge possible, and it is a change to the
/// STORED shape -- see [`BlockAddressWire`].
pub const MAX_ADDRESSABLE_BLOCK_SLAB_ID: u64 = (u32::MAX as u64) - 2;

/// The largest offset an address can name, which is the whole low half.
pub const MAX_ADDRESSABLE_BLOCK_OFFSET: u64 = u32::MAX as u64;

/// The largest block id an address can name, which is the ceiling
/// [`record::encode_block_record`] has always enforced on the wire.
///
/// NOT a width chosen here. The record header spells a block id as a `u16` and the encoder returns
/// an error above `u16::MAX`, so no record in any store has ever carried a wider one; the address
/// held it in 32 bits because nothing had asked.
pub const MAX_ADDRESSABLE_BLOCK_ID: u64 = u16::MAX as u64;

/// A slab id or an offset that does not fit in its half of the address word.
///
/// Carried as its own error rather than folded into an existing one so that a caller cannot
/// mistake it for an I/O failure and retry: nothing about retrying a write whose address does
/// not exist will make the address exist.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockAddressOutOfRange {
    pub block_slab_id: u64,
    pub offset: u64,
    /// Set only when it is the BLOCK ID that does not fit, so the message can say which half of
    /// the structure refused rather than blaming the address word for a block ordinal.
    pub block_id: Option<u64>,
}

impl std::fmt::Display for BlockAddressOutOfRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(block_id) = self.block_id {
            return write!(
                f,
                "block id {block_id} does not fit the block id field: a block id must be at most \
                 {MAX_ADDRESSABLE_BLOCK_ID}, which is the ceiling `encode_block_record` has always \
                 enforced on the record header. Truncating it would name a different block of the \
                 same object, so this is refused rather than narrowed (slab {}, offset {})",
                self.block_slab_id, self.offset
            );
        }
        write!(
            f,
            "block address (slab {}, offset {}) does not fit the address word: a slab id must be \
             at most {MAX_ADDRESSABLE_BLOCK_SLAB_ID} and an offset at most \
             {MAX_ADDRESSABLE_BLOCK_OFFSET}. Truncating either half would name a different block, \
             so this is refused rather than narrowed",
            self.block_slab_id, self.offset
        )
    }
}

impl std::error::Error for BlockAddressOutOfRange {}

/// SATURATE, NEVER TRUNCATE.
///
/// `value as u32` on a 4 GiB length yields a small plausible number and no error anywhere, and
/// this tree has been bitten by exactly that shape before: a value had to be pinned at `u64::MAX`
/// so a fixed-width format kept its width, and a missing value read as zero caused two separate
/// defects. A saturated length is larger than any length the encoder will accept, so it reads as
/// broken rather than as a shorter record.
///
/// Reachable only from an already-corrupt stored address or a caller passing a value the write
/// path would have refused; `engine::tests::per_item_byte_budget` holds both boundaries.
const fn narrow(value: u64) -> u32 {
    if value > u32::MAX as u64 {
        u32::MAX
    } else {
        value as u32
    }
}

/// REFUSE, NEVER SATURATE -- the block id is the one narrow field with no headroom.
///
/// `narrow` above can saturate because `u32::MAX` is four times the largest length the encoder
/// accepts, so a saturated length reads as broken. `u16::MAX` IS the largest block id the encoder
/// accepts, so saturating there produces a perfectly legal block id for a DIFFERENT block of the
/// same object -- and `decode_block_record`'s block-id arm, the one cross-check on a read that can
/// actually fire, would confirm it against that block's own record. So this panics, for the same
/// reason [`BlockAddress::from_parts`] panics on an out-of-range address word.
const fn narrow_block_id(value: u64) -> u16 {
    if value > MAX_ADDRESSABLE_BLOCK_ID {
        panic!(
            "block id does not fit the block id field: truncating it would name a different block \
             of the same object"
        );
    }
    value as u16
}

impl BlockAddress {
    /// Build an address from the raw word, which is what the stored form carries.
    ///
    /// UNCHECKED BY DESIGN, because there is nothing left to check: every 64-bit value is a
    /// well-formed word -- the high half is a slab id and the low half an offset, and both halves
    /// are total. The checking constructor is [`BlockAddress::try_from_slab_and_offset`], which is
    /// where a caller holding two numbers that might not fit their halves goes.
    pub fn from_word(address: u64) -> Self {
        Self { address }
    }

    /// THE CHECKED CONSTRUCTOR, AND THE ONLY PLACE THE TWO HALVES ARE PACKED.
    ///
    /// Every caller holding a slab id or an offset that is not bounded by construction comes
    /// through here and handles the refusal: the two block-store appends (an offset recovered from
    /// a slab file that a previous configuration grew past the cap), the hot-block mint (a
    /// process-wide counter), and the record decoder (a physical offset inside a slab file this
    /// binary did not write).
    ///
    /// NOTHING HERE SATURATES. A saturated length reads as broken because it is larger than any
    /// length the encoder accepts; a saturated address is a perfectly plausible address for a
    /// DIFFERENT block, and a read that follows it returns the wrong bytes with no error anywhere.
    /// So this checks, and refuses.
    pub fn try_from_slab_and_offset(
        block_slab_id: u64,
        offset: u64,
    ) -> Result<Self, BlockAddressOutOfRange> {
        // The two sentinels are ALLOWED above `MAX_ADDRESSABLE_BLOCK_SLAB_ID` -- they are what
        // that constant reserves room for. Everything else must be a slab id a store could
        // actually have minted.
        let slab_fits = block_slab_id <= MAX_ADDRESSABLE_BLOCK_SLAB_ID
            || crate::wal_record::is_wal_resident(block_slab_id);
        if !slab_fits || offset > MAX_ADDRESSABLE_BLOCK_OFFSET {
            return Err(BlockAddressOutOfRange {
                block_slab_id,
                offset,
                // NOT THE BLOCK ID, and the `None` is load-bearing: it is what makes the message
                // say the ADDRESS WORD refused rather than blaming a block ordinal. The block id
                // is checked one level up, on the holder, and sets this to `Some`. See
                // [`BlockAddressOutOfRange`].
                block_id: None,
            });
        }
        Ok(Self {
            address: make_block_address_word(block_slab_id as u32, offset as u32),
        })
    }

    /// The slab and offset packed into one word, which is what the stored form carries.
    pub fn address_word(&self) -> u64 {
        self.address
    }

    /// The offset of this block inside its slab.
    ///
    /// Answers in 64 bits, as it always has, over the low half of the address word. See
    /// [`make_block_address_word`] for what bounds it.
    pub fn offset(&self) -> u64 {
        u64::from(extract_block_offset(self.address))
    }

    /// The slab this address is in.
    ///
    /// Answers in 64 bits, as the field did, over the high half of the address word. See
    /// [`make_block_address_word`] for what bounds it.
    pub fn block_slab_id(&self) -> u64 {
        u64::from(extract_block_slab_id(self.address))
    }

    /// The slab this address is in, which is the slab it is in.
    ///
    /// Derived rather than stored. It was a function of the slab AND two configuration sizes,
    /// which is what made it unsafe to derive: a reader whose configuration had moved would
    /// reconstruct a different slab than the writer meant. With one size there is nothing to
    /// disagree about, so the slab is a fact about the address instead of a field beside it.
    ///
    /// Still an `Option` because every caller reads it as one, and it now answers `Some` for
    /// every address -- a slab is always known.
    pub fn slab_id(&self) -> Option<u64> {
        Some(self.block_slab_id())
    }
}

// `mod hex_digest` stood here. It spelled the `h` slot as 32 bytes in memory and hex on the wire,
// and the `sha256` field was its only caller -- so it left with the field rather than staying as a
// codec for a slot nothing writes. `record::sha256_hex` still exists and is still used; what is
// gone is only the serde adapter that put a digest ON THIS STRUCT.

impl BlockAddress {
    pub fn compact_slab_id(&self) -> Option<u32> {
        u32::try_from(self.block_slab_id()).ok()
    }

    pub fn compact_slab_offset(&self) -> Option<u32> {
        u32::try_from(self.offset()).ok()
    }

    pub fn compact_slab_address(&self) -> Option<u64> {
        compact_slab_address_from_parts(self.block_slab_id(), self.offset())
    }

}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStoreStats {
    /// Cumulative append metric counters saturate at u64::MAX instead of wrapping.
    pub writes: u64,
    pub reads: u64,
    pub bytes_written: u64,
    pub bytes_read: u64,
    #[serde(default)]
    pub logical_bytes_written: u64,
    #[serde(default)]
    pub logical_bytes_read: u64,
    #[serde(default)]
    pub compressed_records_written: u64,
    #[serde(default)]
    pub compressed_records_read: u64,
    #[serde(default)]
    pub compression_bytes_saved: u64,
    /// Times the whole slab manifest was written out.
    ///
    /// Writing it costs the whole manifest, so one write per slab install made installing n slabs
    /// cost n manifests -- and each install cost time proportional to how many slabs already
    /// existed. Counted rather than timed, because a count says the same thing on a busy machine.
    ///
    /// COUNTED INSIDE `persist_slab_manifest`, which is the only thing that writes the file. It
    /// was counted at the CALL SITES instead, and one of the twelve routes did it while eleven did
    /// not: a store that rolled slabs read zero here while every roll wrote a whole manifest. This
    /// field is `pub` on a crate other people build on, so the wrong number was theirs too, not
    /// only our own guards'.
    #[serde(default)]
    pub slab_manifest_writes: u64,
    /// Slabs fetched on-demand from a shared-storage read-through source (conformance
    /// lazy recovery). Each shared slab is fetched at most once, only when a read
    /// misses it locally; a nonzero count proves recovery did not install every slab
    /// up front.
    #[serde(default)]
    pub shared_slab_fetches: u64,
    /// `bytes_written` as it stood when a compaction last consolidated the live set.
    ///
    /// THIS IS A WINDOW BASELINE, NOT A COUNTER. `bytes_written` is never reset -- two published
    /// ratios read it (`storage_write_amplification_ppm` and
    /// `lifetime_write_amplification_ppm`), so zeroing it would silently change both. Recording
    /// where the window opened and subtracting gives the same window without mutating a live
    /// counter.
    ///
    /// WHY A WINDOW IS NEEDED AT ALL. A write-amplification ratio over a LIFETIME numerator and a
    /// CURRENT denominator rises without limit as a function of uptime, so it cannot be held to a
    /// threshold. Worse, compaction is itself a writer: measured on a three-slab store, one
    /// compaction round wrote 3,697,200 B to make 1,232,400 B reclaimable. Charged against a
    /// lifetime numerator, the operation that REDUCES space amplification RAISES write
    /// amplification, so the two figures work against each other. Opening a new window where the
    /// live set is consolidated is what makes the ratio a reading about the current shape of the
    /// store rather than about its history.
    ///
    /// Zero until the first compaction, which is the honest starting value: before any compaction
    /// the window is the whole lifetime, and the windowed ratio equals the lifetime one.
    #[serde(default)]
    pub bytes_written_at_last_compaction: u64,
}

/// Lazy read-through source for slabs that live only in shared storage after a
/// metadata-only (index + address map) recovery on the shared-filesystem backend.
/// On a local slab miss the block store asks the source for exactly that slab's
/// bytes, caches them locally, then serves the read, so old blocks are read lazily
/// by address rather than eagerly installed at recovery time. Implementations
/// resolve a slab id to its shared object and return its verified bytes, or `None`
/// when the slab is not part of the recovered checkpoint.
/// During a callback, same-thread operations on the same slab cannot acquire
/// another operation ticket. Legacy cursor operations on that store are also
/// refused, since their shared gate may be held by a waiter on the callback's
/// ticket. A provider must not wait for a conflicting operation on another
/// thread or create cross-slab dependency cycles.
pub trait SharedSlabSource: Send + Sync + std::fmt::Debug {
    fn fetch_slab(&self, block_slab_id: u64) -> Result<Option<Vec<u8>>, BlockStoreError>;

    fn slab_owner_shard_id(&self, _block_slab_id: u64) -> Result<Option<u64>, BlockStoreError> {
        Ok(None)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStoreOptions {
    #[serde(default = "default_block_record_compression_enabled")]
    pub compression_enabled: bool,
    #[serde(default = "default_block_record_compression_min_bytes")]
    pub compression_min_bytes: usize,
    #[serde(default = "default_block_record_compression_level")]
    pub compression_level: i32,
    /// Keep the legacy writer's slabs in durable logs instead of slab files. Off by default.
    #[serde(default, skip_serializing_if = "is_false")]
    pub slab_log: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// The payload is BORROWED. A caller already holds the encoded block -- it keeps it for the
/// cache put, or it holds the buffer it published from -- so owning it here forced every
/// caller to hand over a clone of a block that is several times its own payload.
/// A block to append: its bytes, the object it belongs to, that object's routing bucket, and
/// which block of that object it is.
///
/// The last of those used to be the block store's to invent, from a counter running across the
/// whole store. A block id is now an index INSIDE an object: block 0, block 1. Two objects
/// both having a block 0 is expected: a block is identified by its object and its index, and
/// every key that names one already carries the object key.
///
/// The store-wide counter is gone with it, and so is the walk that recovered the counter by
/// reading every block header in every slab to work out one integer.
pub type BlockAppendRecord<'a> = (&'a [u8], Option<u64>, Option<u32>, u32);

impl Default for BlockStoreOptions {
    fn default() -> Self {
        Self {
            compression_enabled: default_block_record_compression_enabled(),
            compression_min_bytes: default_block_record_compression_min_bytes(),
            compression_level: default_block_record_compression_level(),
            slab_log: false,
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStoreGcReport {
    pub retain_from_block_slab_id: u64,
    pub removed_block_slab_ids: Vec<u64>,
    pub retained_block_slab_ids: Vec<u64>,
    #[serde(default)]
    pub removed_physical_bytes: u64,
    #[serde(default)]
    pub retained_physical_bytes: u64,
    #[serde(default)]
    pub delayed_destroy_block_slab_ids: Vec<u64>,
    #[serde(default)]
    pub delayed_destroy_physical_bytes: u64,
    #[serde(default)]
    pub retained_live_block_slab_ids: Vec<u64>,
    #[serde(default)]
    pub retained_live_physical_bytes: u64,
    #[serde(default)]
    pub retained_current_block_slab_ids: Vec<u64>,
    #[serde(default)]
    pub retained_current_physical_bytes: u64,
    /// Slabs this round declined to reclaim because the PUBLISHED BYTE TALLY still credits them
    /// with live block bytes, even though the caller's live slab-id set did not name them.
    ///
    /// Not the same thing as `retained_live_block_slab_ids`, which is the slabs the caller's id
    /// set kept. These are the ones the two sources DISAGREE about, and reaching this list means
    /// a bug upstream: an id set and a tally derived from the same index should never contradict
    /// each other about the same slab. Non-empty is an alarm, and the point of the check is that
    /// the disagreement costs a round of reclaim instead of the bytes.
    #[serde(default)]
    pub retained_live_bytes_block_slab_ids: Vec<u64>,
    #[serde(default)]
    pub retained_live_bytes_physical_bytes: u64,
    /// Candidate slabs the scan behind this round examined.
    #[serde(default)]
    pub scan_examined_slabs: usize,
    /// The highest candidate slab id it examined, when it examined any.
    #[serde(default)]
    pub scan_last_block_slab_id: Option<u64>,
    /// Every candidate above the starting point was examined.
    #[serde(default = "scan_complete_by_default")]
    pub scan_complete: bool,
}

fn scan_complete_by_default() -> bool {
    true
}

/// Live blocks on ONE slab, as the INDEX counts them.
///
/// The block store cannot derive this. It sees appends, and it sees whole slabs arrive and leave;
/// an index entry that stopped pointing at an offset reaches it nowhere. So this arrives from the
/// outside, through [`BlockStore::publish_live_block_bytes`], and the store only reads it.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStoreSlabLive {
    pub live_block_refs: u64,
    /// Sum of the lengths of the live blocks on the slab. LOGICAL bytes -- the same quantity the
    /// slab descriptor's `logical_bytes` totals over every block ever appended to it, which is why
    /// that, and not the file size, is the denominator of the fraction below.
    pub live_bytes: u64,
}

/// How much of one slab is still live, for every slab the store holds.
///
/// The read side of the published tally, and the answer to "is `utility_basis_points` uniformly
/// zero". It is, for GC CANDIDATES, and necessarily so -- a candidate is a slab no live block
/// points at. Across the whole store it is not, and this is where that shows.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStoreSlabLiveFraction {
    #[serde(rename = "block_segment_id")]
    pub block_slab_id: u64,
    pub physical_bytes: u64,
    /// Total logical bytes ever appended to this slab. Only ever grows, which is correct FOR A
    /// DENOMINATOR and was the bug when the same field was read as a live figure.
    pub logical_bytes: u64,
    pub live_block_refs: u64,
    pub live_bytes: u64,
    /// `live_bytes * 10_000 / logical_bytes`, or 0 when the slab has no logical bytes.
    pub live_basis_points: u64,
    /// `10_000 - live_basis_points`. What the block-GC garbage floor compares against.
    pub garbage_basis_points: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStoreGcUtilityCandidate {
    #[serde(rename = "block_segment_id")]
    pub block_slab_id: u64,
    pub bytes: u64,
    #[serde(default)]
    pub total_bytes: u64,
    #[serde(default)]
    pub used_bytes: u64,
    #[serde(default)]
    pub stale_bytes: u64,
    #[serde(default)]
    pub utility_basis_points: u64,
    pub utility_score: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStoreGcPolicy {
    #[serde(default)]
    pub max_destroy_slabs: usize,
    #[serde(default)]
    pub max_destroy_physical_bytes: u64,
    #[serde(default)]
    pub max_utility_score: Option<u64>,
    #[serde(default)]
    pub min_age_ms: Option<u64>,
    /// Reclaim only slabs whose garbage ratio (10_000 - utility_basis_points) is at
    /// least this many basis points. `None`/0 reclaims every eligible slab (today's
    /// behavior). The garbage-ratio gate (reclaim the most-garbage zones),
    /// expressed against Rust slabs.
    #[serde(default)]
    pub min_slab_garbage_basis_points: Option<u64>,
    /// Candidate slabs one round examines before it yields. 0 examines every candidate.
    ///
    /// A round that examines a bounded window does a bounded amount of work however many stale
    /// slabs the store holds, and `scan_after_slab_id` lets the next round resume behind it.
    #[serde(default)]
    pub max_scan_slabs: usize,
    /// Examine only candidates with a slab id above this one: where the previous bounded round
    /// stopped. `None` starts from the lowest.
    #[serde(default)]
    pub scan_after_slab_id: Option<u64>,
}

impl BlockStoreGcPolicy {
    pub fn max_slabs(max_destroy_slabs: usize) -> Self {
        Self {
            max_destroy_slabs,
            max_scan_slabs: 0,
            scan_after_slab_id: None,
            max_destroy_physical_bytes: 0,
            max_utility_score: None,
            min_age_ms: None,
            min_slab_garbage_basis_points: None,
        }
    }

    /// Reclaim eligible slabs whose garbage ratio is at least
    /// `min_slab_garbage_basis_points` (on the wire, `min_band_garbage_basis_points`),
    /// highest-garbage first, optionally bounded by a
    /// minimum slab age. Mirrors selecting the maximum-garbage-rate zone under GC.
    /// A garbage floor that now MEASURES THE RIGHT QUANTITY, and still excludes nothing in a
    /// running store. Both halves measured, neither assumed.
    ///
    /// WHAT CHANGED. `used_bytes` used to sum the file sizes of the slabs grouped under a
    /// candidate's stored id that are NOT collectable. A stored id names exactly one slab, and the
    /// candidate filter is the exact negation of that test, so a candidate could never contribute
    /// to its own used bytes: every candidate reported 0, 10,000 bp of garbage, and the floor
    /// cleared everything at every setting. It was not merely degenerate, it was answering "is
    /// this whole slab collectable" (always yes, by construction) instead of "how much of this
    /// slab is still live".
    ///
    /// It now sums the LIVE BLOCK BYTES on the slab itself, taken from the per-slab tally the index
    /// maintains on its own mutation path and publishes through
    /// `BlockStore::publish_live_block_bytes`. The denominator moved with it, from the file
    /// size to the slab descriptor's `logical_bytes` -- the total ever appended there -- because a
    /// live block is counted at its logical length. `a_published_live_tally_makes_used_bytes_mean_
    /// live_block_bytes` shows the floor excluding a 90%-live slab, which is the first time this
    /// knob has excluded anything.
    ///
    /// WHAT DID NOT CHANGE. In a running store the floor still excludes none of the COLLECTOR's
    /// candidates, and `can_the_block_gc_garbage_floor_bind` still asserts that. The reason has
    /// moved, and the new one is the useful one: a collector candidate is a slab that no live block
    /// points at -- `is_live` is checked before candidacy and again before removal -- so its
    /// maintained live bytes are genuinely zero. The floor is now measured against a real figure
    /// that is really zero, rather than against an artefact of two filters contradicting each
    /// other.
    ///
    /// So the remaining obstacle is the CANDIDATE PREDICATE, not the accounting: nothing offers
    /// this floor a partially-live slab, because a slab with one live block is not a candidate at
    /// all. That is the same all-or-nothing rule that lets one live block pin a whole slab, and
    /// widening it means relocating the survivors first -- a compaction decision with its own
    /// measurement, not a change to this constructor.
    ///
    /// (An earlier reading of this blamed the stored id for not grouping several slabs. It does
    /// not group, and it was never going to: the only grouping key ever used was the slab's own
    /// address, and `a_stored_slab_id_that_disagrees_with_its_descriptor_is_normalised_on_load`
    /// shows even a manifest cannot introduce one. Grouping was not the missing piece.)
    pub fn with_slab_garbage_floor(
        min_slab_garbage_basis_points: u64,
        min_age_ms: Option<u64>,
    ) -> Self {
        Self {
            max_scan_slabs: 0,
            scan_after_slab_id: None,
            max_destroy_slabs: 0,
            max_destroy_physical_bytes: 0,
            max_utility_score: None,
            min_age_ms,
            min_slab_garbage_basis_points: Some(min_slab_garbage_basis_points),
        }
    }
}

/// The block-GC gate's answer: is any space worth collecting, decided from two running totals.
///
/// `due` is the only field a caller needs to branch on; the rest are the inputs it was decided
/// from, so a closed gate can be shown in a report without a second read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReclaimGate {
    pub due: bool,
    pub live_bytes: u64,
    pub logical_bytes: u64,
    /// False when the totals could not be trusted. A gate that is not ready is always due.
    pub ready: bool,
}

/// What [`BlockStore::pick_reclaim_victim`] found for one shard: the gate over its sealed slabs,
/// and the lowest-utility sealed slab when the gate is due.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReclaimPick {
    pub gate: ReclaimGate,
    pub victim: Option<u64>,
    /// The lowest-utility sealed slab and its utility in basis points, gate due or not, for a
    /// caller that weighs slabs against other space under one gate.
    pub lowest: Option<(u64, u64)>,
}

/// The overall space utility, in basis points, below which collection is worth running.
pub const DEFAULT_RECLAIM_UTILITY_THRESHOLD_BASIS_POINTS: u64 = 5_000;

/// Decide the gate from `live_bytes` and `logical_bytes` (both summed over the slabs that are
/// not the current one) and a threshold in basis points.
///
/// Utility is live over logical. The gate is due when utility is strictly BELOW the threshold, so
/// a store exactly at the threshold is left alone. A gate that is not `ready` is due: an unknown
/// total must never turn collection off. No logical bytes means no slab to collect, so not due.
/// A threshold of 0 switches the gate off, which means due, in line with every other bound here
/// where 0 is "no limit".
pub fn evaluate_reclaim_gate(
    live_bytes: u64,
    logical_bytes: u64,
    ready: bool,
    threshold_basis_points: u64,
) -> ReclaimGate {
    let due = if !ready || threshold_basis_points == 0 {
        true
    } else if logical_bytes == 0 {
        false
    } else {
        // Live bytes above logical bytes are a counting artefact, not extra utility.
        let live = u128::from(live_bytes.min(logical_bytes));
        let utility_basis_points = live * 10_000 / u128::from(logical_bytes);
        utility_basis_points < u128::from(threshold_basis_points)
    };
    ReclaimGate {
        due,
        live_bytes,
        logical_bytes,
        ready,
    }
}

/// What one bounded candidate scan found, and where it stopped.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct BlockStoreCandidateWindow {
    pub candidates: Vec<BlockStoreGcUtilityCandidate>,
    pub last_examined_block_slab_id: Option<u64>,
    pub scan_complete: bool,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStoreGcPolicyPlan {
    pub retain_from_block_slab_id: u64,
    pub selected_block_slab_ids: Vec<u64>,
    pub selected_physical_bytes: u64,
    #[serde(default)]
    pub candidate_total_bytes: u64,
    #[serde(default)]
    pub candidate_used_bytes: u64,
    #[serde(default)]
    pub candidate_stale_bytes: u64,
    #[serde(default)]
    pub candidate_utility_basis_points: u64,
    pub candidate_count: usize,
    pub candidate_physical_bytes: u64,
    pub skipped_by_policy_count: usize,
    pub skipped_by_policy_physical_bytes: u64,
    pub skipped_by_budget_count: usize,
    pub skipped_by_budget_physical_bytes: u64,
    /// The highest candidate slab id this round examined, when it examined any. A bounded round
    /// resumes after it.
    #[serde(default)]
    pub scan_last_block_slab_id: Option<u64>,
    /// Every candidate above the starting point was examined. False means a bounded round
    /// stopped with more to look at.
    #[serde(default)]
    pub scan_complete: bool,
    pub candidates: Vec<BlockStoreGcUtilityCandidate>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStoreDelayedDestroySlabReport {
    #[serde(rename = "block_segment_id")]
    pub block_slab_id: u64,
    pub physical_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modified_unix_ms: Option<u64>,
}

/// How long a reclaimed slab waits in quarantine before it may be destroyed.
///
/// Quarantine existed but nothing ever aged: the purge deleted every file it found, so a slab
/// moved there a second earlier went with the rest, and the "delay" lasted only until something
/// called purge. The hazard is written down a few files away, in the compaction commit path -- a
/// reclaim that quarantines and purges a slab, followed by a reload of an index that still names
/// it, dangles at a deleted slab. An age is what makes a delayed destroy delay anything.
///
/// The window covers a reader holding a stale address, a replica catching up, or an index persist
/// that failed and is retried next cycle. It is the same day every server path asks for, named
/// once: [`crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS`].
///
/// IT IS A DEFAULT, NOT A FLOOR. A caller that passes its own grace gets exactly that grace, 0
/// included; a test that wants an immediate purge says so rather than having its 0 raised to a
/// day. The liveness re-check runs at every age, so a short grace can destroy only slabs the
/// re-check calls dead.
pub(crate) const DELAYED_DESTROY_MIN_AGE_MS: u64 =
    crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS;

/// The environment variable that sets the quarantine age for a short run.
pub(crate) const DELAYED_DESTROY_AGE_ENV: &str = "TS_BLOCK_GC_DELAYED_DESTROY_AGE_MS";

/// The age a quarantined slab must reach before a purge may destroy it.
///
/// With no override, use the requested grace. A valid environment override
/// replaces the request for the entire process.
pub(crate) fn effective_delayed_destroy_age_ms(requested_grace_ms: u64) -> u64 {
    static OVERRIDE: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    let from_env = *OVERRIDE.get_or_init(|| {
        std::env::var(DELAYED_DESTROY_AGE_ENV)
            .ok()
            .and_then(|value| value.trim().parse::<u64>().ok())
    });
    delayed_destroy_age_from(requested_grace_ms, from_env)
}

fn delayed_destroy_age_from(requested_grace_ms: u64, from_env: Option<u64>) -> u64 {
    from_env.unwrap_or(requested_grace_ms)
}

#[cfg(test)]
mod delayed_destroy_age_tests {
    use super::*;

    #[test]
    fn an_unset_variable_keeps_the_requested_grace() {
        assert_eq!(delayed_destroy_age_from(0, None), 0);
        assert_eq!(delayed_destroy_age_from(86_400_000, None), 86_400_000);
    }

    #[test]
    fn a_set_variable_replaces_the_requested_grace() {
        assert_eq!(delayed_destroy_age_from(86_400_000, Some(60_000)), 60_000);
        assert_eq!(delayed_destroy_age_from(0, Some(0)), 0);
    }
}

/// How many quarantined slabs one purge round may act on before it stops and leaves the rest for
/// the next round.
///
/// THE PURGE HOLDS THE STORE-WIDE LOCK FOR THE WHOLE ROUND, and before this the round was
/// unbounded in the amount of work it did: it read the trash directory and acted on every slab it
/// found. Measured on this box with the re-checked, list-narrowed purge, and linear in the
/// quarantine size:
///
///   quarantined   purge duration   destroyed / restored / held
///         8,000        5,194.7 ms      6,400 /   800 /   800
///        80,000       58,661.7 ms     64,000 / 8,000 / 8,000
///
/// Nothing else can touch the store for that whole time. A thousand slabs is the largest round
/// that keeps the hold under a second at the per-slab cost measured here, which is the number
/// that matters: the bound is on the LOCK HOLD, not on the reclaim rate, and a caller that wants
/// the quarantine drained faster runs more rounds rather than one longer one.
///
/// THE BUDGET IS SPENT ON WORK DONE, NOT ON ENTRIES LOOKED AT -- see
/// [`BlockStore::purge_delayed_destroy_slabs_capped`], where the difference is what makes
/// the cap advance instead of stalling.
pub(crate) const DELAYED_DESTROY_MAX_SLABS_PER_ROUND: usize = 1_000;

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStorePurgeDelayedDestroyReport {
    pub purged_block_slab_ids: Vec<u64>,
    pub purged_physical_bytes: u64,
    /// Slabs left in quarantine because they had not been there long enough yet.
    ///
    /// Non-zero means the purge ran and DECLINED: the space comes back on a later cycle. Without
    /// it a caller cannot tell "nothing to reclaim" from "not yet".
    #[serde(default)]
    pub retained_too_young_block_slab_ids: Vec<u64>,
    #[serde(default)]
    pub retained_too_young_physical_bytes: u64,
    /// Slabs taken BACK OUT of quarantine because the last-chance re-check found them live.
    ///
    /// Non-empty is an alarm, not routine: the collector decided this slab was unreferenced and
    /// the re-check disagreed. The slab is returned to the store and the bytes are not freed.
    #[serde(default)]
    pub restored_block_slab_ids: Vec<u64>,
    #[serde(default)]
    pub restored_physical_bytes: u64,
    /// Slabs the re-check found live but could NOT return, because a file already occupies the
    /// id. They stay in quarantine: not destroyed, not restored.
    #[serde(default)]
    pub restore_blocked_block_slab_ids: Vec<u64>,
    /// Slabs this round destroyed or restored -- what the round's budget was spent on.
    ///
    /// NOT the same as `purged + restored` being nonzero, and not derivable from the lists a
    /// caller can already see once a round can stop early: this is the number compared against
    /// `max_slabs_per_round`, and a caller checking that the cap advances needs the two side by
    /// side.
    #[serde(default)]
    pub processed_block_slabs: usize,
    /// The round stopped on its budget with quarantined slabs still unexamined.
    ///
    /// `true` is NOT an error and NOT a decline: it says the work continues next round. A caller
    /// draining a quarantine loops while this holds. The distinction the `retained_too_young`
    /// list already draws is the one that matters here too -- a slab the round never reached is
    /// not being held back for any reason of its own, it simply was not this round's business.
    ///
    /// A ROUND THAT SPENDS ITS BUDGET EXACTLY AS THE WORK RUNS OUT STILL REPORTS `true`, and the
    /// next round then finds nothing and reports `false`. That costs one extra, empty round, and
    /// it is deliberate: the only way for the round to know the directory holds nothing more is
    /// to walk the rest of it, and not walking the rest of it is the entire point of the cap.
    /// Over-reporting here costs a round that does nothing; under-reporting would stop a caller's
    /// drain with slabs still in quarantine.
    #[serde(default)]
    pub budget_exhausted: bool,
    /// The budget this round ran under. 0 means uncapped.
    ///
    /// Reported so a round that did less than a caller expected can be told apart from a round
    /// that ran under a smaller cap than the caller thought.
    #[serde(default)]
    pub max_slabs_per_round: usize,
    /// Directory entries this round PULLED FROM THE LISTING -- what the walk actually cost.
    ///
    /// EVERY OTHER COUNT IN THIS REPORT IS OF A CLASSIFICATION, AND AN ENTRY WALKED PAST WITHOUT
    /// BEING CLASSIFIED APPEARS IN NONE OF THEM. That hole is not academic. The budget check at
    /// the top of the loop STOPS the round rather than advancing to the next entry, and until
    /// this field existed nothing in the crate could tell the two apart: turning that `break`
    /// into a `continue` leaves a round that walks the whole directory to do nothing, reports
    /// exactly the same four lists and the same `processed_block_slabs`, and passes every test
    /// there was. This is the number that moves -- a budget's worth under a `break`, the whole
    /// directory under a `continue`.
    ///
    /// AN ITERATION COUNT, NOT A CLASSIFICATION COUNT, and the two differ by one at the budget:
    /// a round that stops reports `max_slabs_per_round + 1`, because the entry that finds the
    /// budget already spent was pulled off the listing before it could be turned away. The same
    /// boundary `budget_exhausted` documents, for the same reason -- knowing the directory holds
    /// nothing more means looking, and not looking is the point. A round that ends because the
    /// listing ran out reports exactly what the listing held.
    #[serde(default)]
    pub examined_block_slabs: usize,
    /// The round returned WITHOUT opening the trash directory: no live slab needed restoring,
    /// and deletion was either disabled for the round or impossible before the grace expired.
    ///
    /// This is what makes the four lists above readable when they are all empty. Without it an
    /// empty `retained_too_young_block_slab_ids` says "the round walked and held nothing back",
    /// and a round that declined in advance would say the same thing while meaning the opposite:
    /// every entry would have been held back, which is precisely why walking to say so was not
    /// worth the store-wide lock.
    ///
    /// `true` implies `examined_block_slabs == 0` and every list empty. It never implies the
    /// quarantine is empty -- read `delayed_destroy_slab_ids()` for that.
    #[serde(default)]
    pub declined_without_examining: bool,
    /// How many slabs had entered quarantine, over the life of this store, when the round began.
    ///
    /// Read under the same lock the round holds, so no slab arrived while it ran. It is what lets
    /// a caller that supplied a real live set say "the quarantine as it stood at this count has
    /// been checked against it" -- see [`BlockStore::note_quarantine_checked`].
    #[serde(default)]
    pub quarantine_arrivals_seen: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockStoreSlabState {
    Active,
    Sealed,
    DelayedDestroy,
    Purged,
}

/// Metadata for a SEALED slab whose bytes live in shared storage and are restored lazily.
/// Passed to [`BlockStore::install_lazy_checkpoint_slabs`] so a lazy-restore installs
/// complete slab descriptors before the first on-demand slab fetch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LazyCheckpointSlab {
    pub block_slab_id: u64,
    pub physical_bytes: u64,
    pub logical_bytes: u64,
    pub first_block_id: Option<u64>,
    pub last_block_id: Option<u64>,
    pub created_unix_ms: Option<u64>,
    pub updated_unix_ms: Option<u64>,
    /// The shard the restore imports the slab for. `None` leaves it unowned until a fetch names one.
    pub owner_shard_id: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStoreSlabDescriptor {
    /// The same number as [`Self::block_slab_id`], always.
    ///
    /// The manifest is the ONE way a second spelling of a slab id enters the process, so this is
    /// the number that arrives from disk rather than one this code computed. It used to divide a
    /// slab's byte range by a separate size, so one of these could have grouped several slabs;
    /// nothing ever configured the two sizes differently and the grouping was never exercised,
    /// which is why the map is keyed by slab id with one descriptor per slab.
    ///
    /// It stays because it SERIALIZES, under its own canonical name; the earlier spellings
    /// (`zone_id`, `extent_id`, `band_id`) are not read any more.
    /// Read `block_slab_id` in new code; the
    /// two cannot diverge, `reconcile_slab_manifest_with_disk` normalises this one from the map
    /// key on every open, and `a_slab_descriptor_carries_the_same_number_twice` fails if they
    /// ever do.
    pub stored_slab_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_shard_id: Option<u64>,
    #[serde(rename = "block_segment_id")]
    pub block_slab_id: u64,
    pub state: BlockStoreSlabState,
    pub physical_bytes: u64,
    pub logical_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_unix_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_unix_ms: Option<u64>,
    #[serde(rename = "first_block_id", default, skip_serializing_if = "Option::is_none")]
    pub first_block_id: Option<u64>,
    #[serde(rename = "last_block_id", default, skip_serializing_if = "Option::is_none")]
    pub last_block_id: Option<u64>,
    #[serde(default)]
    pub readable_prefix_physical_bytes: u64,
    /// The file mtime this descriptor was last verified against.
    ///
    /// Every open re-reads and re-hashes every block record in every slab; on a 1.4 GB store that is
    /// ~30 s of CPU, and it is the same work every time for slabs nobody has touched. Recording the
    /// identity the descriptor was verified against makes "has this file changed" answerable from
    /// metadata instead of by decoding the slab again.
    ///
    /// None on a descriptor written before this existed, which simply verifies once and fills it in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_source_mtime_unix_ms: Option<u64>,
    #[serde(default)]
    pub has_corruption: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_error_offset: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_error: Option<String>,
}

/// One per slab. The optional owner adds 16 bytes and supports the full shard ID range.
const _: () = assert!(std::mem::size_of::<BlockStoreSlabDescriptor>() == 184);

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStoreSlabSummary {
    pub active_slabs: u64,
    pub sealed_slabs: u64,
    pub delayed_destroy_slabs: u64,
    pub purged_slabs: u64,
    pub active_physical_bytes: u64,
    pub sealed_physical_bytes: u64,
    pub delayed_destroy_physical_bytes: u64,
    pub purged_physical_bytes: u64,
    pub live_physical_bytes: u64,
    pub reclaimable_physical_bytes: u64,
    pub total_known_physical_bytes: u64,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub oldest_known_slab_unix_ms: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub oldest_known_slab_age_ms: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub oldest_live_slab_unix_ms: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub oldest_live_slab_age_ms: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub oldest_reclaimable_slab_unix_ms: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub oldest_reclaimable_slab_age_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStoreSlabUsage {
    pub stored_slab_id: u64,
    #[serde(rename = "block_segment_id")]
    pub block_slab_id: u64,
    #[serde(default)]
    pub storage_slab_id: u64,
    #[serde(default)]
    pub stream_slab_id: u64,
    pub state: BlockStoreSlabState,
    #[serde(default)]
    pub used_bytes: u64,
    #[serde(default)]
    pub live_bytes: u64,
    #[serde(default)]
    pub reclaimable_bytes: u64,
    #[serde(default)]
    pub purged_bytes: u64,
    pub block_store_used_bytes: u64,
    pub live_block_store_used_bytes: u64,
    pub reclaimable_block_store_used_bytes: u64,
    pub purged_block_store_used_bytes: u64,
    #[serde(rename = "first_block_id", default, skip_serializing_if = "Option::is_none")]
    pub first_block_id: Option<u64>,
    #[serde(rename = "last_block_id", default, skip_serializing_if = "Option::is_none")]
    pub last_block_id: Option<u64>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamBackedSlabRuntimeReport {
    pub runtime_ready: bool,
    #[serde(default)]
    pub slab_lifecycle_states: Vec<String>,
    pub slab_count: u64,
    pub active_slabs: u64,
    pub sealed_slabs: u64,
    pub delayed_destroy_slabs: u64,
    pub purged_slabs: u64,
    #[serde(default)]
    pub slab_stats_ready: bool,
    #[serde(default)]
    pub slab_usage: Vec<BlockStoreSlabUsage>,
    pub stream_slab_count: u64,
    pub physical_bytes: u64,
    pub logical_bytes: u64,
    #[serde(default)]
    pub stream_record_count: u64,
    #[serde(rename = "first_block_id", default)]
    pub first_block_id: Option<u64>,
    #[serde(rename = "last_block_id", default)]
    pub last_block_id: Option<u64>,
    #[serde(default)]
    pub block_id_continuity_ready: bool,
    #[serde(default)]
    pub logical_stream_bytes_read: u64,
    #[serde(default)]
    pub slab_state_transition_count: u64,
    pub logical_stream_read_ready: bool,
    pub append_roll_ready: bool,
    pub slab_manifest_ready: bool,
    #[serde(default)]
    pub slab_manifest_rebuild_ready: bool,
    #[serde(default)]
    pub slab_manifest_reconciled_on_open: bool,
    #[serde(default)]
    pub slab_manifest_disk_consistent: bool,
    #[serde(default)]
    pub manifest_missing_stream_slabs: u64,
    #[serde(default)]
    pub manifest_extra_stream_slabs: u64,
    #[serde(default)]
    pub corrupt_slab_count: u64,
    #[serde(default)]
    pub partial_slab_count: u64,
    #[serde(default)]
    pub readable_prefix_physical_bytes: u64,
    #[serde(default)]
    pub partial_slab_recovery_ready: bool,
    pub envelope_checksum_ready: bool,
    pub compression_stream_ready: bool,
    pub delayed_destroy_ready: bool,
    #[serde(default)]
    pub purge_lifecycle_ready: bool,
    pub blockers: Vec<String>,
    pub evidence: Vec<String>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStoreSlabReport {
    #[serde(rename = "block_segment_id")]
    pub block_slab_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_shard_id: Option<u64>,
    pub physical_bytes: u64,
    pub logical_bytes: u64,
    pub block_count: u64,
    #[serde(default)]
    pub readable_prefix_physical_bytes: u64,
    #[serde(default)]
    pub has_corruption: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_error_offset: Option<u64>,
    /// ALWAYS 0 TODAY. `inspect_slab` fills this from `header.object_id`, and
    /// `parse_block_record_header` hardcodes that to `None` because the record envelope
    /// carries no object id -- the index holds it instead. The counting code in
    /// `inspect_slab` sits behind `if let Some(..)` on that field, so it never runs.
    /// Kept rather than removed: this is a serialised public field, so dropping it is a
    /// surface change. Read it as "not reported", never as "this slab has no objects".
    #[serde(default)]
    pub object_count: u64,
    /// ALWAYS 0 TODAY, for the same reason as `object_count`: `header.routing_bucket` is
    /// hardcoded to `None` by the header parser.
    #[serde(default)]
    pub routing_bucket_count: u64,
    pub compressed_records: u64,
    #[serde(rename = "first_block_id", default, skip_serializing_if = "Option::is_none")]
    pub first_block_id: Option<u64>,
    #[serde(rename = "last_block_id", default, skip_serializing_if = "Option::is_none")]
    pub last_block_id: Option<u64>,
    /// ALWAYS `None` TODAY -- see `routing_bucket_count`. With
    /// `skip_serializing_if = "Option::is_none"` this means the field is absent from the
    /// serialised report entirely, rather than present and empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_routing_bucket: Option<u32>,
    /// ALWAYS `None` TODAY -- see `first_routing_bucket`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_routing_bucket: Option<u32>,
    #[serde(default)]
    pub block_index_count: u64,
    #[serde(default)]
    pub block_index_entries: Vec<BlockStoreBlockIndexReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStoreBlockIndexReport {
    pub block_slab_id: u64,
    pub offset: u64,
    pub length: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compact_slab_address: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compact_slab_id: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compact_slab_offset: Option<u32>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub storage_slab_id: Option<u64>,
    /// ALWAYS `None` TODAY. `inspect_slab` copies this straight from `header.object_id`,
    /// which `parse_block_record_header` hardcodes to `None`: the record envelope carries no
    /// object id, the index does. With `skip_serializing_if` the field is simply absent from
    /// the serialised entry. Kept rather than removed -- a public serialised field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_id: Option<u64>,
    /// ALWAYS `None` TODAY: `inspect_slab` writes the literal `None` here, as nothing in the
    /// record envelope names a model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub block_id: Option<u64>,
    pub block_size: u64,
    pub stored_size: u64,
    pub dirty: bool,
    pub deleted: bool,
    pub block_in_log: bool,
    /// ALWAYS `None` TODAY, for the same reason as `object_id`: `header.routing_bucket` is
    /// hardcoded to `None` by the header parser.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(rename = "routing_slot")]
    pub routing_bucket: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checksum: Option<String>,
}

/// The slab manifest as a value: a version and every slab descriptor.
///
/// Its stored shape is the protobuf in `slab_manifest_wire`, so this type carries no serde derive:
/// there is no JSON form of it to keep in step.
#[derive(Debug, Clone, PartialEq, Eq)]
struct BlockStoreSlabManifest {
    version: u32,
    slabs: Vec<BlockStoreSlabDescriptor>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockStoreRollReport {
    pub previous_block_slab_id: u64,
    pub new_block_slab_id: u64,
}

/// Where a shard's slab list goes each time one of its slabs changes: the engine points it at the
/// shard's index-log meta. Empty for a store with no engine, which then records nothing.
type SlabMetaRecorder =
    Arc<dyn Fn(u64, Vec<crate::index_log::SlabCatalogEntry>) -> Result<(), String> + Send + Sync>;

#[derive(Clone, Default)]
struct SlabMetaSink(Arc<std::sync::RwLock<Option<SlabMetaRecorder>>>);

impl std::fmt::Debug for SlabMetaSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SlabMetaSink")
    }
}

impl SlabMetaSink {
    fn is_set(&self) -> bool {
        self.0.read().expect("slab meta sink poisoned").is_some()
    }

    fn record(
        &self,
        shard_id: u64,
        slabs: Vec<crate::index_log::SlabCatalogEntry>,
    ) -> Result<(), BlockStoreError> {
        let recorder = self.0.read().expect("slab meta sink poisoned").clone();
        match recorder {
            Some(recorder) => recorder(shard_id, slabs).map_err(|error| {
                std::io::Error::other(format!("shard {shard_id} slab record: {error}")).into()
            }),
            None => Ok(()),
        }
    }
}

#[derive(Debug, Clone)]
pub struct BlockStore {
    /// Shared by every clone, so the latest engine built on this store is the one recorded to.
    slab_meta_sink: SlabMetaSink,
    inner: Arc<BlockStoreCatalog>,
    owned_directory: Arc<owned_writer::OwnedWriterDirectory>,
    write_accounting: Arc<AppendAccounting>,
    manifest_publisher: Arc<Mutex<catalog_publication::ManifestPublisher>>,
    slab_operations: Arc<slab_operations::Operations>,
    legacy_writer: Arc<Mutex<()>>,
    /// What a read needs, held OUTSIDE `inner` so a read never takes its mutex.
    read_view: Arc<ReadView>,
    identity: usize,
}

#[cfg(not(test))]
type BlockStoreCatalog = Mutex<BlockStoreInner>;

#[cfg(test)]
#[derive(Debug)]
struct BlockStoreCatalog {
    inner: Mutex<BlockStoreInner>,
    lock_attempts: std::sync::atomic::AtomicUsize,
    next_lock_attempt: Mutex<Option<std::sync::mpsc::Sender<()>>>,
}

#[cfg(test)]
impl BlockStoreCatalog {
    fn new(inner: BlockStoreInner) -> Self {
        Self {
            inner: Mutex::new(inner),
            lock_attempts: Default::default(),
            next_lock_attempt: Mutex::new(None),
        }
    }

    fn lock(&self) -> std::sync::LockResult<std::sync::MutexGuard<'_, BlockStoreInner>> {
        self.lock_attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Some(entered) = self.next_lock_attempt.lock().unwrap().take() {
            let _ = entered.send(());
        }
        self.inner.lock()
    }
}

/// The parts of the store a read reaches, none of which the mutex has to protect.
///
/// The root is set when the store opens and never reassigned. The shared-slab source is attached
/// at most once, after a metadata-only restore, so it sits behind a reader-writer lock that only
/// that one attach ever takes for writing. The counters are atomics folded into
/// [`BlockStore::stats`].
#[derive(Debug)]
struct ReadView {
    root: PathBuf,
    recovery_error: Option<String>,
    sources: std::sync::RwLock<SharedSlabSources>,
    counters: slab_backend::ReadCounters,
    /// Per-slab live refs and bytes, kept by the shard indexes on their own mutation path and
    /// read here with no shard guard and no store mutex. See [`SlabLiveStats`].
    slab_live: Arc<SlabLiveStats>,
    /// The process's block cache, when one is on: attached once, after the store opens.
    block_cache: std::sync::OnceLock<Arc<block_cache::BlockCache>>,
    /// The catalog's owner index, so a reader holding only a slab id can name the slab's shard
    /// without the catalog lock.
    owners: Arc<OwnerIndex>,
    /// The slabs as durable logs, when the store was opened with `slab_log`.
    slab_log: Option<Arc<durable_slab_backend::DurableSlabBackend>>,
}

#[derive(Debug, Default)]
struct SharedSlabSources {
    default: Option<Arc<dyn SharedSlabSource>>,
    // The first reserved ID is the key. Reserved ranges have no holes.
    ranges: BTreeMap<u64, (u64, String, Arc<dyn SharedSlabSource>)>,
}

#[derive(Debug)]
struct BlockStoreIdentity(usize);

impl BlockStoreIdentity {
    fn new() -> Self {
        static NEXT_ID: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(1);
        Self(
            NEXT_ID
                .fetch_update(
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                    |id| id.checked_add(1),
                )
                .expect("block store identity exhausted"),
        )
    }
}

impl Drop for BlockStoreIdentity {
    fn drop(&mut self) {
        crate::engine::clear_store_registrations(self.0);
    }
}

impl BlockStore {
    /// Which store this is, as a value that can be compared and hashed.
    ///
    /// Clones of one store share their inner handle, so they answer the same; two engines --
    /// which is what an embedded process runs several of -- never do. That distinction is the
    /// only thing separating two engines that both serve shard 1 and both hold a key called
    /// "user:1", so anything keyed per object has to include it.
    pub fn store_id(&self) -> usize {
        self.identity
    }

    /// Serves this store's client block reads ([`BlockStore::read_block_cached`]) through `cache`.
    ///
    /// Once per store: a store that already has a block cache keeps it, and this answers `false`.
    /// Every store of a process is handed the same cache, which is why its key carries
    /// [`BlockStore::store_id`].
    pub fn attach_block_cache(&self, cache: Arc<block_cache::BlockCache>) -> bool {
        #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
        if !cache.accepts_root(&self.read_view.root) {
            return false;
        }
        self.read_view.block_cache.set(cache).is_ok()
    }

    /// The block cache this store's client reads go through, if one is attached.
    pub fn block_cache(&self) -> Option<&Arc<block_cache::BlockCache>> {
        self.read_view.block_cache.get()
    }
}

#[derive(Debug)]
struct BlockStoreInner {
    namespace: durable_namespace::Catalog,
    namespace_garbage: BTreeSet<(u64, String)>,
    _identity: BlockStoreIdentity,
    manifest_requested: u64,
    manifest_committed: u64,
    quarantine_epoch: u64,
    read_pins: BTreeMap<u64, usize>,
    // Persistent export authority of this open store, represented in the same final GC pin check.
    // No BlockStore handle lives here: the catalog must not keep itself alive.
    stored_export_pins: BTreeMap<StoredExportPinKey, BTreeSet<u64>>,
    #[cfg(target_os = "linux")]
    stored_export_ranges: BTreeMap<u64, (u32, u32)>,
    stored_export_admission: read_retention::StoredExportAdmission,
    #[cfg(target_os = "linux")]
    stored_export_namespace: Option<Arc<stored_export_namespace::LocalStoredExportNamespace>>,
    root: PathBuf,
    root_created: bool,
    active_append_file: Option<crate::served_storage::StorageFile>,
    // Set when a relaxed (bulk) append deferred its fsync + manifest persist;
    // cleared by sync_durable(). See bulk_relaxed_durability().
    relaxed_dirty: bool,
    block_slab_id: u64,
    owned_directory: Arc<owned_writer::OwnedWriterDirectory>,
    write_accounting: Arc<AppendAccounting>,
    owned_highest_id: u64,
    write_offset: u64,
    next_block_id: u64,
    slabs: SlabCatalog,
    /// The shard a lazy checkpoint restore imported each not-yet-fetched slab for. In memory only:
    /// a restart rebuilds it when the lazy sources are reattached. Read by `slab_descriptors` alone.
    lazy_import_owners: BTreeMap<u64, u64>,
    /// Slab installs since the manifest was last written out. Writing it costs the whole manifest,
    /// so it is written every so often rather than every install; the load rebuilds from the slabs
    /// when what it reads does not match them.
    slab_manifest_reconciled_on_open: bool,
    /// Sealed slabs this open kept from the manifest WITHOUT re-reading them. Not part of any
    /// report wire shape; it exists so a guard aimed at that route can prove the route ran.
    slabs_skipped_reinspection_on_open: usize,
    /// What THIS store's open read off its own disk: the slab manifest, plus every slab the
    /// inspection did not skip.
    ///
    /// Kept per store rather than only on the process counter because a process that opens more
    /// than one store -- which the suite does constantly -- cannot tell one open's reading from
    /// another's on a shared atomic.
    open_file_bytes_read: u64,
    open_file_reads: u64,
    /// Per-slab live block tallies, PUBLISHED by the index that maintains them.
    ///
    /// `None` until an index has published once, and the difference matters: an empty map means
    /// "an index looked and found no live blocks anywhere", while `None` means "nobody has told
    /// this store anything" -- and only the second may fall back to the older neighbour-sum
    /// figure.
    ///
    /// A snapshot, so it can be stale -- and staleness here is safe in ONE DIRECTION ONLY, which
    /// is why it is allowed. `used_bytes` feeds the garbage floor, and the floor only ever KEEPS a
    /// slab; it never grants permission to delete one. Deletion is gated by the live slab id set,
    /// computed fresh at the call. So a stale tally that overstates live bytes costs a round of
    /// collection, and one that understates them cannot reach anything the live-set test would
    /// have retained.
    live_block_bytes: Option<Arc<BTreeMap<u64, BlockStoreSlabLive>>>,
    stats: BlockStoreStats,
    /// The earliest moment any slab now in quarantine was set aside -- when this process KNOWS it.
    ///
    /// WHAT IT BUYS. A quarantined slab waits `DELAYED_DESTROY_MIN_AGE_MS` -- a day -- and for
    /// that whole day the purge has nothing it may act on. It found that out by opening the trash
    /// directory and stat-ing every file in it, under the store-wide lock, once per round. Knowing
    /// the earliest arrival turns the question into one comparison: if the oldest thing in there is
    /// not old enough, nothing in there is, and the round can decline without the walk.
    ///
    /// TWO STATES, AND ONLY ONE OF THEM IS A CLAIM. `Some(t)` asserts that every slab still in
    /// quarantine arrived at or after `t`. `None` asserts nothing and forces the walk, which is
    /// the behaviour this whole field is an optimisation of -- so every uncertainty collapses to
    /// `None` and costs at worst what the round cost before.
    ///
    /// WHICH WAY IT MAY BE WRONG. Stale EARLY -- holding a `t` before the true earliest -- makes
    /// `now - t` larger, so the round walks when it need not: a wasted walk, exactly today's cost.
    /// Stale LATE would make the round decline while something had in fact matured, which costs a
    /// delayed destroy. The write rules exist to permit only the first: `t` is only ever RAISED by
    /// a round that walked the whole directory and read a manifest stamp for every entry that was
    /// still in it when the round ended, and it is lowered to `min(t, arrival)` by every new
    /// quarantine. Removing entries can only raise the true earliest, so a `t` left behind by a
    /// destroy or a restore is stale early, which is why neither has to clear it.
    ///
    /// NOT PERSISTED, AND THAT IS LOAD-BEARING. A crash can leave files in quarantine that the
    /// manifest never learned about, and those have no descriptor for the liveness test that
    /// guards the decline. They can only be introduced by a crash, a crash ends the process, and a
    /// fresh process starts here at `None` -- so the first round after any restart walks, and it
    /// is that round which decides whether a `Some` is justified.
    delayed_destroy_earliest_unix_ms: Option<u64>,
    // Invalidates off-catalog discovery before any namespace or arrival-stamp change.
    quarantine_scan_revision: u64,
    /// Slabs that have entered quarantine since this store opened. Only ever incremented, at the one
    /// place a slab is set aside.
    quarantine_arrivals: u64,
    /// The arrival count a purge round last checked against a real live set, as reported by the
    /// caller. Equal to `quarantine_arrivals` means every slab now in quarantine was in it for
    /// such a round; anything less means a slab arrived since and nothing has looked at it.
    quarantine_checked_arrivals: u64,
    /// The last purge round read the whole quarantine directory and found nothing left in it, and
    /// nothing has been set aside since. An EMPTY quarantine has no earliest arrival to publish,
    /// which reads as "not entitled to an opinion" and made every idle round walk the shard to
    /// check a quarantine with nothing in it. Cleared at the one place a slab is set aside and
    /// false in a fresh process, whose directory the manifest may not know.
    quarantine_known_empty: bool,
    /// Per shard, the quarantined slabs of that shard's own slice (the slabs it owns and the
    /// unowned ones) that its last complete purge checked against the live set. A shard's purge
    /// names only its own slice, so it never checks the whole quarantine and cannot advance
    /// `quarantine_checked_arrivals`; this is the record it can keep instead. Empty in a fresh
    /// process, so the first round after a restart purges and looks.
    quarantine_owner_checked: BTreeMap<u64, BTreeSet<u64>>,
    // Set only by Default: the store owns its minted scratch directory, and the last
    // clone's drop removes it. Never set for a caller-supplied root.
    scratch: Option<Arc<crate::scratch::ScratchDirGuard>>,
}

/// Fold one still-quarantined entry into the earliest arrival a purge round may publish.
///
/// `arrived_at` is the entry's MANIFEST stamp and nothing else. `None` withdraws the round's
/// opinion outright rather than leaving the entry out of the minimum, and the difference is the
/// whole safety of the thing: an entry left out would be an entry the published earliest does not
/// cover, so a later round could decline while that entry was already old enough. There is no
/// weaker answer available here -- either the round can account for every entry that stayed, or it
/// publishes nothing and the next round walks.
fn observe_quarantined_arrival(
    arrived_at: Option<u64>,
    earliest: &mut Option<u64>,
    may_publish: &mut bool,
) {
    match arrived_at {
        Some(arrived_at) => {
            *earliest = Some(match *earliest {
                Some(current) => current.min(arrived_at),
                None => arrived_at,
            })
        }
        None => *may_publish = false,
    }
}

/// Would a purge round change nothing, given what the store remembers about its quarantine?
///
/// Both halves are required and neither is the other's stand-in. `now - earliest < min_age` says no
/// slab can have aged out; `checked == arrivals` says every slab now in quarantine has been through a
/// round with a real live set, so none is waiting to be restored. `earliest == None` is "not
/// entitled to an opinion" and answers false, and so does `min_age == 0` because nothing is then
/// younger than the age.
/// [`quarantine_purge_would_do_nothing`], or a quarantine known to be empty.
///
/// An empty quarantine is nothing to destroy and nothing to restore, so a round over it can change
/// nothing whatever the age. `checked == arrivals` still has to hold: a slab that arrived since is
/// not in the empty directory the last round read.
fn quarantine_purge_has_nothing_to_do(
    earliest: Option<u64>,
    now: u64,
    min_age_ms: u64,
    arrivals: u64,
    checked: u64,
    known_empty: bool,
) -> bool {
    (known_empty && checked == arrivals)
        || quarantine_purge_would_do_nothing(earliest, now, min_age_ms, arrivals, checked)
}

fn quarantine_purge_would_do_nothing(
    earliest: Option<u64>,
    now: u64,
    min_age_ms: u64,
    arrivals: u64,
    checked: u64,
) -> bool {
    quarantine_too_young(earliest, now, min_age_ms) && checked == arrivals
}

/// Can no slab in quarantine have aged out? True only when the earliest arrival is known and younger
/// than `min_age_ms`; an unknown earliest and an age of zero both answer false.
fn quarantine_too_young(earliest: Option<u64>, now: u64, min_age_ms: u64) -> bool {
    match earliest {
        Some(earliest) => now.saturating_sub(earliest) < min_age_ms,
        None => false,
    }
}

/// The checked-arrivals count after a caller reports a round: never lowered, and never past the
/// arrivals the store has seen, so an invented or stale count cannot cover a slab that arrived later.
fn checked_arrivals_after_note(current: u64, reported: u64, arrivals: u64) -> u64 {
    current.max(reported.min(arrivals))
}

/// Test-only switch: the delayed destroy skips its liveness re-check and destroys a mature slab
/// even while it is live. Off unless a test arms it; none exists outside tests.
#[cfg(test)]
pub(crate) mod destroy_plants {
    use std::cell::Cell;
    use std::thread::LocalKey;

    thread_local! {
        pub(crate) static PLANT_SKIP_LIVE_RECHECK: Cell<bool> = const { Cell::new(false) };
    }

    pub(crate) fn armed(plant: &'static LocalKey<Cell<bool>>) -> bool {
        plant.with(Cell::get)
    }

    /// Arms a plant on this thread until dropped.
    #[must_use]
    pub(crate) struct Armed(&'static LocalKey<Cell<bool>>);

    impl Armed {
        pub(crate) fn new(plant: &'static LocalKey<Cell<bool>>) -> Self {
            plant.with(|on| on.set(true));
            Self(plant)
        }
    }

    impl Drop for Armed {
        fn drop(&mut self) {
            self.0.with(|on| on.set(false));
        }
    }
}

#[cfg(test)]
#[path = "block_store/a_destroy_uses_the_grace_it_is_given_tests.rs"]
mod a_destroy_uses_the_grace_it_is_given_tests;

#[cfg(test)]
mod quarantine_wait_guards {
    use super::{checked_arrivals_after_note, quarantine_purge_would_do_nothing, quarantine_too_young};

    const HOUR: u64 = 60 * 60 * 1000;

    /// An arrival nobody has checked against a live set keeps the purge from being skipped, however
    /// young the quarantine is. Planted fault: drop the `checked == arrivals` half.
    #[test]
    fn a_slab_that_arrived_after_the_last_check_is_not_waiting() {
        assert!(quarantine_purge_would_do_nothing(Some(1_000), 2_000, HOUR, 3, 3));
        assert!(!quarantine_purge_would_do_nothing(Some(1_000), 2_000, HOUR, 4, 3));
    }

    /// A quarantine old enough to purge is not waiting even when it was checked. Planted fault: drop
    /// the age half.
    #[test]
    fn a_quarantine_that_has_aged_out_is_not_waiting() {
        assert!(quarantine_purge_would_do_nothing(Some(1_000), 1_000 + HOUR - 1, HOUR, 3, 3));
        assert!(!quarantine_purge_would_do_nothing(Some(1_000), 1_000 + HOUR, HOUR, 3, 3));
    }

    /// A quarantine the last round found empty has nothing to purge at any age, until something
    /// arrives. Planted fault: drop the `known_empty` arm, or drop `checked == arrivals` from it.
    #[test]
    fn a_quarantine_known_to_be_empty_waits_whatever_the_age() {
        use super::quarantine_purge_has_nothing_to_do as nothing;
        assert!(nothing(None, 2_000, HOUR, 3, 3, true));
        assert!(nothing(None, 2_000, 0, 3, 3, true));
        // Not known empty: no earliest still means the round must look (the control).
        assert!(!nothing(None, 2_000, HOUR, 3, 3, false));
        // A slab arrived since the empty read.
        assert!(!nothing(None, 2_000, HOUR, 4, 3, true));
    }

    /// No opinion on the earliest arrival, and an age of zero, both mean the round must look.
    #[test]
    fn every_doubt_answers_that_the_round_must_look() {
        assert!(!quarantine_purge_would_do_nothing(None, 2_000, HOUR, 3, 3));
        assert!(!quarantine_purge_would_do_nothing(Some(1_000), 2_000, 0, 3, 3));
    }

    /// The age half alone decides whether a purge could destroy anything, whatever was checked.
    /// Planted fault: compare with `<=`, which calls a slab exactly at the age too young.
    #[test]
    fn too_young_is_strictly_below_the_age_and_needs_a_known_earliest() {
        assert!(quarantine_too_young(Some(1_000), 1_000 + HOUR - 1, HOUR));
        assert!(!quarantine_too_young(Some(1_000), 1_000 + HOUR, HOUR));
        assert!(!quarantine_too_young(None, 2_000, HOUR));
        assert!(!quarantine_too_young(Some(1_000), 2_000, 0));
    }

    /// A report can neither lower the count nor cover an arrival the store has not seen. Planted
    /// fault: drop the clamp to `arrivals`.
    #[test]
    fn a_note_never_lowers_the_count_or_passes_the_arrivals() {
        assert_eq!(checked_arrivals_after_note(2, 5, 5), 5);
        assert_eq!(checked_arrivals_after_note(5, 2, 5), 5);
        assert_eq!(checked_arrivals_after_note(2, 9, 5), 5);
    }
}

/// Does the caller's live set name any slab this store has in quarantine?
///
/// THE ONE THING A DECLINE CANNOT GUESS. The purge restores a quarantined slab the caller still
/// calls live, at any age, before the age is consulted at all -- so a round that declines in
/// advance must first rule that out, and the age cache says nothing about it. Reading the state
/// off `slabs` is what makes the answer free: the map is already in memory and already holds the
/// state the quarantine set, so this is a lookup per live id and no system call.
///
/// A slab in the trash directory with NO descriptor is invisible here, which is why an entry
/// without a manifest stamp stops the round publishing an earliest at all: with nothing published
/// there is no decline, and with no decline there is nothing for this to have missed.
fn live_set_names_a_quarantined_slab(
    namespace: &durable_namespace::Catalog,
    live_block_slab_ids: &BTreeSet<u64>,
) -> bool {
    live_block_slab_ids.iter().any(|id| {
        matches!(namespace.current.get(id), Some(durable_namespace::Binding::Quarantine { .. } | durable_namespace::Binding::LegacyAmbiguous))
    })
}

/// Where a store with its slabs in logs resumes writing: the last slab that was being written, else one
/// past the highest slab it has. `None` for a store with no slab rows yet. Slabs an owned writer holds
/// are not the legacy writer's and do not count.
fn slab_log_cursor_of(rows: &[(u64, Option<u64>, BlockStoreSlabState)]) -> Option<u64> {
    let shared = || rows.iter().filter(|(_, owner, _)| owner.is_none());
    shared()
        .filter(|(_, _, state)| *state == BlockStoreSlabState::Active)
        .map(|(id, _, _)| *id)
        .max()
        .or_else(|| shared().map(|(id, _, _)| *id).max().map(|id| id.saturating_add(1)))
}

fn slab_log_cursor(slabs: &SlabCatalog) -> Option<u64> {
    let rows: Vec<(u64, Option<u64>, BlockStoreSlabState)> =
        slabs.values().map(|slab| (slab.block_slab_id, slab.owner_shard_id, slab.state)).collect();
    slab_log_cursor_of(&rows)
}

/// Test-only: the open ignores the catalog and keeps the cursor it guessed from files, as it did before
/// the cursor came from the rows.
#[cfg(test)]
pub(crate) static PLANT_SLAB_LOG_CURSOR_STAYS_AT_THE_FILE_GUESS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(test)]
fn slab_log_cursor_is_planted() -> bool {
    PLANT_SLAB_LOG_CURSOR_STAYS_AT_THE_FILE_GUESS.load(std::sync::atomic::Ordering::SeqCst)
}
#[cfg(not(test))]
fn slab_log_cursor_is_planted() -> bool {
    false
}

/// Test-only: the open of a log store reconciles its slab rows against slab files, as a file store does.
#[cfg(test)]
pub(crate) static PLANT_SLAB_LOG_OPEN_RECONCILES_AGAINST_FILES: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(test)]
fn slab_log_open_is_planted() -> bool {
    PLANT_SLAB_LOG_OPEN_RECONCILES_AGAINST_FILES.load(std::sync::atomic::Ordering::SeqCst)
}
#[cfg(not(test))]
fn slab_log_open_is_planted() -> bool {
    false
}

fn latest_sealed_legacy_slab_with(
    slabs: &SlabCatalog,
    mut is_file: impl FnMut(u64) -> bool,
) -> Option<u64> {
    slabs.values().rev()
        .map(|slab| (slab.block_slab_id, slab.owner_shard_id, slab.state))
        .find_map(|(id, owner, state)| {
            // The preceding map returned scalars and released its record guard.
            (owner.is_none() && state == BlockStoreSlabState::Sealed && is_file(id)).then_some(id)
        })
}

impl SharedSlabSources {
    fn for_slab(&self, id: u64) -> (Option<&Arc<dyn SharedSlabSource>>, bool) {
        match self.ranges.range(..=id).next_back() {
            Some((_, (last, _, source))) if id <= *last => (Some(source), true),
            _ => (self.default.as_ref(), false),
        }
    }
}

impl BlockStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self::with_options(root, BlockStoreOptions::default())
    }

    pub fn with_options(root: impl Into<PathBuf>, options: BlockStoreOptions) -> Self {
        let root = root.into();
        let root_created = std::fs::create_dir_all(&root).is_ok();
        let stored_export_admission = if stored_export_namespace::needs_census(&root) {
            read_retention::StoredExportAdmission::AwaitingCensus
        } else {
            read_retention::StoredExportAdmission::Standalone
        };
        let awaiting_export_census = stored_export_admission == read_retention::StoredExportAdmission::AwaitingCensus;
        // WHAT THE OPEN READS, TAKEN ON THE OPEN'S OWN TALLY. Every byte below also lands on the
        // process counter when these tallies drop; this is the per-store figure beside it, and
        // the store keeps it because the process counter cannot answer "what did THIS open read"
        // in a process that opens more than one store.
        let mut open_tally = BlockStoreReadTally::start();
        let mut stats = BlockStoreStats::default();
        // A root that could not be created yet holds nothing to recover. Open it as an empty store
        // and let the first write create the directory, rather than keep the failed open as an
        // error that refuses every later write after the path is fixed.
        let root_is_dir = root.is_dir();
        let (mut slabs, namespace, mut manifest_rebuilt, namespace_error) = match root_is_dir
            .then(|| durable_namespace::open(&root, &mut open_tally, &mut stats, awaiting_export_census))
        {
            None => (BTreeMap::new(), durable_namespace::Catalog::default(), false, None),
            Some(Ok((slabs, namespace, rebuilt))) => (slabs, namespace, rebuilt, None),
            Some(Err(error)) => (BTreeMap::new(), durable_namespace::Catalog::default(), false, Some(error.to_string())),
        };
        let mut slabs = slabs.into_iter().collect::<SlabCatalog>();
        // Files at slab names the namespace does not bind are not this store's: the write cursor
        // never lands on one, and their ids are fenced from allocation below.
        let on_disk_slab_ids = if root_is_dir { slab_ids_at(&root).unwrap_or_default() } else { Vec::new() };
        let unbound_slab_ids = on_disk_slab_ids.iter().copied()
            .filter(|id| namespace_error.is_none() && !namespace.binds_root(*id))
            .collect::<BTreeSet<u64>>();
        let latest_slab_id = on_disk_slab_ids.iter().copied()
            .filter(|id| !unbound_slab_ids.contains(id))
            .max()
            .unwrap_or_default();
        // Loaded BEFORE the block-id scan on purpose: the manifest already records `last_page_id`
        // per slab, and reading it turns a walk over every block record header -- 90% of a
        // steady-state open's reads -- into a few MB. Any slab the manifest cannot prove unchanged
        // is still walked, and the active slab always is.
        // Nothing allocates from a store-wide block counter any more: a block id is an index
        // inside its object, and the object is what knows how many blocks it has. Recovering a
        // counter here used to mean reading every block header in every slab to work out one
        // integer -- on a live-store copy, the bulk of a steady-state open.
        let next_block_id = 0;
        // A log store has no slab files, so the walk that gives up every row whose file is absent
        // would give up all of them. Its rows are the record of what exists, and are kept as read.
        let reconcile_rows_against_files = !options.slab_log || slab_log_open_is_planted();
        let reconciled = if namespace_error.is_none() && root_is_dir && reconcile_rows_against_files {
            slab_manifest::reconcile_with_identity(&root, &mut slabs, &namespace)
        } else { Ok(Default::default()) };
        let (reconciled, mut recovery_error) = match reconciled {
            Ok(outcome) => (outcome, namespace_error),
            Err(error) => (Default::default(), Some(error.to_string())),
        };
        // The open reads only the NAMES of the owned slabs' reservations and cursors: it fences
        // allocation and notes which shards have a writer to resume. Their rows, their slab
        // inspection and their writers come in when each shard's load adopts them.
        let (mut owned_highest_id, mut owned_recovery_error, unadopted_owners) =
            match if recovery_error.is_none() { owned_writer::scan_owned_names(&root) }
                else { Err(std::io::Error::other("physical identity recovery failed").into()) } {
                Ok(names) => (names.highest, None, names.cursors),
                Err(error) => (0, Some(error.to_string()), BTreeSet::new()),
            };
        // Reads are fenced only when physical identity could not be recovered: without it a
        // file under a slab's name cannot be trusted to be that slab. A writer cursor or restore
        // watermark that fails recovery fences writes alone, and every readable byte stays
        // readable.
        let mut identity_error = recovery_error.clone();
        if recovery_error.is_some() { owned_recovery_error = recovery_error.take(); }
        let restore_watermark = match slab_restore_bindings::read_restore_watermark(&root) {
            Ok(highest) => highest,
            Err(error) => {
                owned_recovery_error.get_or_insert_with(|| error.to_string());
                None
            }
        };
        if let Some((high, _)) = restore_watermark {
            owned_highest_id = owned_highest_id.max(high);
        }
        // The legacy shared writer's cursor: no shard owns it, so every probe below passes `None`.
        let block_slab_id = if owned_writer::has_owned_format(&root, latest_slab_id).unwrap_or(true) {
            latest_sealed_legacy_slab_with(&slabs, |id| slab_path_of(&root, None, id).is_file())
                .unwrap_or_else(|| latest_slab_id.saturating_add(1))
        } else {
            latest_slab_id
        };
        let block_slab_id = match restore_watermark {
            // A raw slab installed in a reserved range is immutable. Only the cursor
            // captured when reserving that range can still be writable below the bound.
            Some((high, legacy_cursor)) if block_slab_id <= high => {
                if slab_path_of(&root, None, legacy_cursor).is_file() {
                    legacy_cursor
                } else {
                    high.max(latest_slab_id).saturating_add(1)
                }
            }
            _ => block_slab_id,
        };
        let block_slab_id = if owned_highest_id != 0
            && block_slab_id <= owned_highest_id
            && !slab_path_of(&root, None, block_slab_id).is_file()
        {
            owned_highest_id.saturating_add(1)
        } else {
            block_slab_id
        };
        let block_slab_id = if !slab_path_of(&root, None, block_slab_id).is_file() {
            namespace.highwater.filter(|high| block_slab_id <= *high)
                .map_or(block_slab_id, |high| high.saturating_add(1))
        } else { block_slab_id };
        let block_slab_id = match unbound_slab_ids.last().copied() {
            Some(fence) if unbound_slab_ids.contains(&block_slab_id) => fence
                .max(namespace.highwater.unwrap_or(0))
                .max(owned_highest_id)
                .saturating_add(1),
            _ => block_slab_id,
        };
        if let Some(fence) = unbound_slab_ids.last().copied() {
            owned_highest_id = owned_highest_id.max(fence);
        }
        if let Some((high, _)) = restore_watermark {
            for mut slab in slabs.range_mut(..=high).map(|(_, descriptor)| descriptor) {
                if slab.owner_shard_id.is_none()
                    && slab.block_slab_id != block_slab_id
                    && slab.state == BlockStoreSlabState::Active
                {
                    slab.state = BlockStoreSlabState::Sealed;
                    manifest_rebuilt = true;
                }
            }
        }
        // A store that keeps its slabs in logs has no slab files to say where the writer stopped, so the
        // cursor above is a guess from files and lands on slab 0. The catalog rows say where it was.
        let block_slab_id = if options.slab_log && !slab_log_cursor_is_planted() {
            slab_log_cursor(&slabs).unwrap_or(block_slab_id)
        } else {
            block_slab_id
        };
        let mut write_offset = slab_path_of(&root, None, block_slab_id)
            .metadata()
            .map(|metadata| metadata.len())
            .unwrap_or_default();
        let slab_manifest_reconciled_on_open = reconciled.changed;
        let slabs_skipped_reinspection_on_open = reconciled.slabs_skipped_reinspection;
        // The manifest this open read, plus every slab the inspection read on its workers.
        let (loaded_bytes, loaded_reads) = open_tally.taken();
        let open_file_bytes_read = loaded_bytes.saturating_add(reconciled.file_bytes_read);
        let open_file_reads = loaded_reads.saturating_add(reconciled.file_reads);
        manifest_rebuilt |= slab_manifest_reconciled_on_open;
        ensure_slab_descriptor(
            &mut slabs,
            &root,
            block_slab_id,
            BlockStoreSlabState::Active,
        );
        // Fence a torn tail on the ACTIVE slab. After a crash mid-append the raw file length
        // includes uncommitted/partial bytes past the last intact record; reconcile computed
        // the intact `readable_prefix`. Resuming appends at raw EOF would embed the torn record
        // permanently mid-slab and, via the early-halting block-id scan, regress next_page_id ->
        // block-id/generation reuse -> stale reads. Mirror the resume-at-committed-length:
        // physically truncate the active slab to its readable prefix and resume there.
        let active_readable_prefix = slabs
            .get(&block_slab_id)
            .map(|slab| slab.readable_prefix_physical_bytes);
        if let Some(readable_prefix) =
            active_readable_prefix.filter(|_| owned_recovery_error.is_none())
        {
            if readable_prefix < write_offset {
                if awaiting_export_census {
                    owned_recovery_error = Some("managed export store cannot truncate an uncertain active slab tail before census".into());
                } else if let Ok(file) = OpenOptions::new()
                    .write(true)
                    .open(slab_path_of(&root, None, block_slab_id))
                {
                    if file.set_len(readable_prefix).is_ok() {
                        crate::durability_metrics::record_barrier("block_store_open");
                        let _ = file.sync_all();
                        if let Ok(dir) = std::fs::File::open(&root) {
                            let _ = dir.sync_all();
                        }
                        write_offset = readable_prefix;
                        if let Some(mut slab) = slabs.get_mut(&block_slab_id) {
                            slab.physical_bytes = readable_prefix;
                            slab.has_corruption = false;
                            slab.first_error_offset = None;
                        }
                        manifest_rebuilt = true;
                    }
                }
            }
        }
        // The open path has no store to count against yet, so it counts into the stats this open
        // is about to install. A rebuild-on-open IS a whole manifest write and belongs in the
        // number the caller reads afterwards.
        let slab_operations = match slab_operations::Operations::recover(&root, &namespace) {
            Ok(operations) => operations,
            Err(error) => {
                identity_error.get_or_insert_with(|| error.to_string());
                owned_recovery_error.get_or_insert_with(|| error.to_string());
                slab_operations::Operations::default()
            }
        };
        if manifest_rebuilt && owned_recovery_error.is_none() {
            if let Err(error) = slab_manifest::persist_slab_manifest_with_identity(&root, &slabs.snapshot(), &namespace, &mut stats) {
                owned_recovery_error = Some(error.to_string());
            }
        }
        // SLAB LOG MODE is for a store with no slab files: files and logs are never mixed.
        let slab_log = if options.slab_log {
            if !on_disk_slab_ids.is_empty() {
                identity_error.get_or_insert_with(|| "the slab log mode needs a store with no slab files".to_string());
                None
            } else {
                let opened = crate::durable_log::DurableLogs::open(&format!("file://{}", root.join("slab-logs").display()));
                match opened {
                    Ok(logs) => Some(Arc::new(durable_slab_backend::DurableSlabBackend::new(
                        Arc::new(logs),
                        0,
                        crate::durable_log::LogFence::default(),
                        crate::durable_log::LogOptions { flush_interval: None, ..crate::durable_log::LogOptions::default() },
                    ))),
                    Err(error) => {
                        identity_error.get_or_insert_with(|| error.to_string());
                        None
                    }
                }
            }
        } else {
            None
        };
        let identity = BlockStoreIdentity::new();
        let read_view = Arc::new(ReadView {
            root: root.clone(),
            recovery_error: identity_error,
            sources: std::sync::RwLock::new(SharedSlabSources::default()),
            counters: slab_backend::ReadCounters::default(),
            slab_live: Arc::new(SlabLiveStats::default()),
            block_cache: std::sync::OnceLock::new(),
            owners: slabs.owner_index(),
            slab_log,
        });
        let owned_directory = Arc::new(owned_writer::OwnedWriterDirectory::new(
            options, owned_recovery_error, unadopted_owners,
        ));
        let write_accounting = Arc::new(AppendAccounting::default());
        write_accounting.attach_directory(&owned_directory);
        Self {
            slab_meta_sink: SlabMetaSink::default(),
            identity: identity.0,
            read_view,
            owned_directory: owned_directory.clone(),
            write_accounting: write_accounting.clone(),
            manifest_publisher: Arc::default(),
            slab_operations: Arc::new(slab_operations),
            legacy_writer: Arc::default(),
            inner: Arc::new(BlockStoreCatalog::new(BlockStoreInner {
                _identity: identity,
                manifest_requested: 0,
                manifest_committed: 0,
                namespace,
                namespace_garbage: BTreeSet::new(),
                quarantine_epoch: 0,
                read_pins: BTreeMap::new(),
                stored_export_pins: BTreeMap::new(),
                #[cfg(target_os = "linux")]
                stored_export_ranges: BTreeMap::new(),
                stored_export_admission,
                #[cfg(target_os = "linux")]
                stored_export_namespace: None,
                root,
                root_created,
                active_append_file: None,
                relaxed_dirty: false,
                block_slab_id,
                owned_directory,
                write_accounting,
                owned_highest_id,
                write_offset,
                next_block_id,
                slabs,
                lazy_import_owners: BTreeMap::new(),
                slab_manifest_reconciled_on_open,
                slabs_skipped_reinspection_on_open,
                open_file_bytes_read,
                open_file_reads,
                live_block_bytes: None,
                stats,
                // A FRESH PROCESS KNOWS NOTHING ABOUT THE QUARANTINE IT INHERITED, and that is
                // the state this has to open in: the directory on disk may hold slabs this
                // manifest never learned about, so the first purge round must walk.
                delayed_destroy_earliest_unix_ms: None,
                quarantine_scan_revision: 0,
                quarantine_arrivals: 0,
                quarantine_checked_arrivals: 0,
                quarantine_known_empty: false,
                quarantine_owner_checked: BTreeMap::new(),
                scratch: None,
            })),
        }
    }

    /// Attach a shared-storage read-through source (on-demand lazy recovery). After a
    /// metadata-only restore installs the served index and a slab address map, this
    /// lets a later read fetch a missing old slab on demand from shared storage,
    /// cache it locally, and serve it — instead of installing every slab up front.
    pub fn attach_shared_slab_source(&self, source: Arc<dyn SharedSlabSource>) {
        let previous = self.read_view.sources.write()
            .expect("shared slab source lock poisoned").default.replace(source);
        drop(previous);
    }

    pub(crate) fn attach_checkpoint_slab_source(
        &self,
        first: u64,
        last: u64,
        generation: &str,
        source: Arc<dyn SharedSlabSource>,
    ) -> Result<(), BlockStoreError> {
        let mut sources = self.read_view.sources.write().expect("shared slab source lock poisoned");
        if sources.ranges.get(&first).is_some_and(|(end, name, _)| *end == last && name == generation) {
            return Ok(());
        }
        if first > last
            || sources.ranges.range(..=last).next_back().is_some_and(|(_, (end, _, _))| *end >= first)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "lazy checkpoint slab allocations overlap",
            ).into());
        }
        sources.ranges.insert(first, (last, generation.to_owned(), source));
        Ok(())
    }

    pub fn has_shared_slab_source(&self) -> bool {
        let sources = self.read_view.sources.read().expect("shared slab source lock poisoned");
        sources.default.is_some() || !sources.ranges.is_empty()
    }

    /// The next free block id this store would assign on the next append. Recorded in a
    /// shared checkpoint so a lazy restore can advance the fresh owner's counter past it.
    pub fn next_block_id(&self) -> u64 {
        self.inner
            .lock()
            .expect("block store lock poisoned")
            .next_block_id
    }

    /// Reserve destination IDs without switching either the legacy or an owned writer.
    /// A failed restore can leave unused IDs, but a restart must never reuse them.
    #[cfg(test)]
    pub(crate) fn reserve_checkpoint_slab_ids(
        &self,
        count: u64,
    ) -> Result<std::ops::RangeInclusive<u64>, BlockStoreError> {
        let _legacy = self.lock_legacy_writer()?;
        let mut inner = self.catalog();
        inner.reserve_checkpoint_slab_ids(count)
    }

    pub(crate) fn bind_checkpoint_slab_ids(
        &self,
        generation: &str,
        source_ids: &[u32],
        allow_reserve: bool,
    ) -> Result<slab_restore_bindings::SlabRestoreBindings, BlockStoreError> {
        let _legacy = self.lock_legacy_writer()?;
        let mut inner = self.catalog();
        slab_restore_bindings::load_or_bind_checkpoint(&mut inner, generation, source_ids, allow_reserve)
    }

    pub(crate) fn persist_lazy_checkpoint_manifest(
        &self, generation: &str, bytes: &[u8],
    ) -> Result<(), BlockStoreError> {
        let _legacy = self.lock_legacy_writer()?;
        self.catalog().check_owned_recovery()?;
        slab_restore_bindings::persist_lazy_manifest(&self.read_view.root, generation, bytes)?;
        Ok(())
    }

    pub(crate) fn saved_lazy_checkpoint_manifests(&self) -> Result<Vec<(String, Vec<u8>)>, BlockStoreError> {
        Ok(slab_restore_bindings::read_lazy_manifests(&self.read_view.root)?)
    }

    /// Whether startup needs to reattach a lazy checkpoint source before loading an index.
    pub fn has_saved_lazy_checkpoints(&self) -> Result<bool, BlockStoreError> {
        Ok(slab_restore_bindings::has_lazy_manifests(&self.read_view.root)?)
    }

    /// Reserve the slab-id (and block-id) range consumed by a lazily-restored checkpoint
    /// so replayed/new appends land in a FRESH slab beyond it, never overwriting a slab
    /// that is still served on-demand from shared storage. Matches the recovery behaviour
    /// model where old blocks stay addressable in shared storage while new writes roll
    /// forward. Called right after attaching the shared read-through on a fresh owner.
    pub fn reserve_lazy_checkpoint_range(
        &self,
        through_slab_id: u64,
        next_block_id_floor: u64,
    ) -> Result<(), BlockStoreError> {
        let mut retired = Vec::new();
        let _legacy = self.lock_legacy_writer()?;
        let mut inner = self.catalog();
        inner.check_owned_recovery()?;
        let root = inner.root.clone();
        let existing_max = inner.unlocked(|| {
            crate::served_storage::create_dir_all(&root)?;
            Ok(slab_ids_at(&root)?.into_iter().max())
        })?;
        inner.root_created = true;
        let highest = through_slab_id
            .max(inner.block_slab_id)
            .max(inner.owned_highest_id)
            .max(inner.namespace.highwater.unwrap_or(0))
            .max(existing_max.unwrap_or_default());
        let new_slab_id = highest
            .checked_add(1)
            .filter(|&id| id <= MAX_ADDRESSABLE_BLOCK_SLAB_ID)
            .ok_or(BlockAddressOutOfRange {
                block_slab_id: highest.saturating_add(1),
                offset: 0,
                block_id: None,
            })?;
        let previous_owned_highest = inner.owned_highest_id;
        inner.owned_highest_id = new_slab_id;
        set_slab_state(&mut inner.slabs, new_slab_id, BlockStoreSlabState::Active);
        let provisional = inner.slabs.writer_lease(new_slab_id).expect("reserved legacy slab lease");
        drop(inner);
        let created = self.create_legacy_root(new_slab_id);
        if let Err(error) = created {
            set_slab_state(&mut self.catalog().slabs, new_slab_id, BlockStoreSlabState::Sealed);
            return Err(error);
        }
        let previous_file = self.catalog().active_append_file.take();
        drop(previous_file);
        let mut inner = self.catalog();
        drop(provisional);
        if inner.owned_highest_id == new_slab_id {
            inner.owned_highest_id = previous_owned_highest;
        }
        inner.block_slab_id = new_slab_id;
        inner.write_offset = 0;
        inner.next_block_id = inner.next_block_id.max(next_block_id_floor);
        let now = now_unix_ms();
        // Any previously-active local slab is now sealed; the reserved slab is active.
        for mut slab in inner.slabs.values_mut() {
            if slab.state == BlockStoreSlabState::Active && slab.owner_shard_id.is_none() {
                slab.state = BlockStoreSlabState::Sealed;
                slab.updated_unix_ms = Some(now);
            }
        }
        inner.slabs.insert(
            new_slab_id,
            BlockStoreSlabDescriptor {
                stored_slab_id: new_slab_id,
                block_slab_id: new_slab_id,
                owner_shard_id: None,
                state: BlockStoreSlabState::Active,
                physical_bytes: 0,
                logical_bytes: 0,
                created_unix_ms: Some(now),
                updated_unix_ms: Some(now),
                first_block_id: None,
                last_block_id: None,
                readable_prefix_physical_bytes: 0,
                verified_source_mtime_unix_ms: None,
                has_corruption: false,
                first_error_offset: None,
                first_error: None,
            }, &mut retired,
        );
        Ok(())
    }

    /// Install SEALED slab descriptors for the slabs a lazy checkpoint restore backs from shared
    /// storage. The slab bytes are NOT local yet (they are fetched on demand through the attached
    /// shared read-through), but a GC/compaction cycle running between restore and the first fetch
    /// must still see these sealed slabs, or it accounts on an incomplete picture and could
    /// reclaim prematurely. Recording them here makes `slab_summary()`/`slab_descriptors()`
    /// complete immediately after restore. Any slab id that is the current active slab, or already
    /// has a descriptor (e.g. it was fetched or is local), is left untouched. Call AFTER
    /// [`reserve_lazy_checkpoint_range`] so the reserved slab is the active one and every
    /// checkpoint slab is correctly sealed.
    pub fn install_lazy_checkpoint_slabs(
        &self,
        slabs: &[LazyCheckpointSlab],
    ) -> Result<(), BlockStoreError> {
        let mut retired = Vec::new();
        let ids = slabs.iter().map(|slab| slab.block_slab_id).collect::<BTreeSet<_>>();
        for &id in &ids { self.check_lazy_callback_reentry(id)?; }
        let _legacy = self.lock_legacy_writer()?;
        let mut tickets = ids.into_iter().map(|id| self.slab_operation(id)).collect::<Result<Vec<_>, _>>()?;
        self.recover_namespace(&tickets)?;
        let root = self.read_view.root.clone();
        let active = self.catalog().block_slab_id;
        let mut plans = Vec::new();
        for ticket in &tickets {
            let id = ticket.completion().slab();
            if id == active || self.catalog().protects_writer_slab(id) || crate::served_storage::try_exists(slab_path_of(&root, None, id))? { continue; }
            if self.catalog().read_pins.contains_key(&id) {
                return Err(BlockStoreError::SlabReadUnavailable { block_slab_id: id,
                    reason: "a retained physical incarnation cannot be rebound as lazy" });
            }
            plans.push(self.namespace_plan(id, durable_namespace::Action::BindLazy)?);
        }
        let batch = self.prepare_namespace(plans, &mut tickets)?;
        let mut changed = false;
        for slab in slabs {
            if !batch.plans.contains_key(&slab.block_slab_id) { continue; }
            // Never touch the active (reserved) slab — it holds live local writes.
            if slab.block_slab_id == active {
                continue;
            }
            // If the slab is materialized locally (already fetched / a real local slab), its
            // existing descriptor reflects real on-disk bytes and is authoritative — leave it.
            if crate::served_storage::exists(slab_path_of(&root, None, slab.block_slab_id)) {
                continue;
            }
            let mut inner = self.catalog();
            if inner.protects_writer_slab(slab.block_slab_id) { continue; }
            // Lazily-backed checkpoint slab: install (or replace a fresh-store placeholder — a
            // freshly opened block store seeds an empty Active descriptor for slab 0, which
            // `reserve_lazy_checkpoint_range` then seals; that stale empty descriptor must be
            // overwritten with the checkpoint's real slab metadata, not skipped) a complete
            // SEALED descriptor so accounting is correct before any fetch.
            // THE DESCRIPTOR STAYS UNOWNED INSIDE THE STORE. Its owner index, reclaim gates, victim pick,
            // slab paths and manifest all read this field, and a slab with no file yet must not enter any
            // of them as the shard's own. The importing shard is kept beside it (`lazy_import_owners`)
            // and shown by `slab_descriptors`, which is where ownership is reported.
            #[cfg_attr(not(test), allow(unused_mut))]
            let mut descriptor = BlockStoreSlabDescriptor {
                stored_slab_id: slab.block_slab_id,
                block_slab_id: slab.block_slab_id,
                owner_shard_id: None,
                state: BlockStoreSlabState::Sealed,
                physical_bytes: slab.physical_bytes,
                logical_bytes: slab.logical_bytes,
                created_unix_ms: slab.created_unix_ms,
                updated_unix_ms: slab.updated_unix_ms,
                first_block_id: slab.first_block_id,
                last_block_id: slab.last_block_id,
                readable_prefix_physical_bytes: slab.physical_bytes,
                verified_source_mtime_unix_ms: None,
                has_corruption: false,
                first_error_offset: None,
                first_error: None,
            };
            if inner.slabs.protected(slab.block_slab_id) { continue; }
            if let Some(owner) = slab.owner_shard_id {
                inner.lazy_import_owners.insert(slab.block_slab_id, owner);
            }
            // Planted: the owner goes into the descriptor itself, which puts an unfetched slab in the
            // shard's owned set (`an_unfetched_lazy_slab_is_reported_owned_and_never_picked_for_reclaim`
            // must fail).
            #[cfg(test)]
            if std::env::var_os("TS_PLANT_LAZY_OWNER_IN_DESCRIPTOR").is_some() {
                descriptor.owner_shard_id = slab.owner_shard_id;
            }
            if inner.slabs.get(&slab.block_slab_id).as_deref() != Some(&descriptor) {
                inner.note_quarantine_scan_change();
                inner.delayed_destroy_earliest_unix_ms = None;
                inner.quarantine_known_empty = false;
                inner.slabs.insert(slab.block_slab_id, descriptor, &mut retired);
                changed = true;
            }
        }
        let mut inner = self.catalog();
        batch.commit(&mut inner, &tickets)?;
        drop(inner);
        batch.cleanup(self, &tickets)?;
        drop(tickets);
        Ok(())
    }

    /// Ensure `block_slab_id` is present locally, fetching it from the shared
    /// read-through source (if any) on a local miss, caching it, and counting the
    /// on-demand fetch. A no-op when the slab already exists locally or no source is
    /// attached; in the latter case the normal read path surfaces the miss.
    pub(crate) fn has_local_slab(&self, id: u64) -> std::io::Result<bool> {
        crate::served_storage::try_exists(self.slab_file(id))
    }

    /// The file of slab `id` as this store addresses it, for callers that hold only the id.
    ///
    /// Takes no catalog lock: the owner comes from the owner index's own leaf lock.
    pub(super) fn slab_file(&self, id: u64) -> std::path::PathBuf {
        slab_path_of(&self.read_view.root, self.read_view.owners.owner_of(id), id)
    }

    /// The slab ids under the store root that this store's namespace binds. See
    /// `durable_namespace::Catalog::binds_root`.
    pub(super) fn bound_slab_ids_at(&self, root: &std::path::Path) -> Result<Vec<u64>, BlockStoreError> {
        let ids = slab_ids_at(root)?;
        let inner = self.inner.lock().expect("block store lock poisoned");
        Ok(ids.into_iter().filter(|id| inner.namespace.binds_root(*id)).collect())
    }

    pub(crate) fn ensure_slab_present(&self, block_slab_id: u64) -> Result<(), BlockStoreError> {
        if let Some(error) = &self.read_view.recovery_error {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, error.clone()).into());
        }
        let id = block_slab_id;
        self.check_lazy_callback_reentry(id)?;
        {
            let sources = self.read_view.sources.read().expect("shared slab source lock poisoned");
            if sources.for_slab(id).0.is_none() { return Ok(()); }
        }

        // Reserve the physical identity, not a registry or catalog lock, before
        // selecting the provider that will supply this fill.
        let mut ticket = self.slab_operation(id)?;
        if let Err(error) = self.recover_namespace(std::slice::from_ref(&ticket)) {
            self.finish_lazy_miss(ticket);
            return Err(error);
        }
        if ticket.read_authorizes(self, id) {
            let file = crate::served_storage::open_read(self.slab_file(id))?;
            ticket.require_open_root(self, &file)?;
            return Ok(());
        }
        let (source, reserved) = {
            let sources = self.read_view.sources.read().expect("shared slab source lock poisoned");
            let (source, reserved) = sources.for_slab(id);
            (source.cloned(), reserved)
        };
        let Some(source) = source else {
            self.finish_lazy_miss(ticket);
            return Ok(());
        };
        let fetched = {
            let _callback = self.enter_lazy_callback(id);
            match source.fetch_slab(id) {
                Ok(Some(bytes)) => source.slab_owner_shard_id(id).map(|owner| Some((bytes, owner))),
                Ok(None) => Ok(None),
                Err(error) => Err(error),
            }
        };
        let (bytes, owner) = match fetched {
            Ok(Some(fill)) => fill,
            Ok(None) => {
                self.finish_lazy_miss(ticket);
                return Ok(());
            }
            Err(error) => {
                self.finish_lazy_miss(ticket);
                return Err(error);
            }
        };

        // A fill of a reserved or noncurrent slab never advances the legacy
        // cursor. The direct-source compatibility path can fill the current
        // cursor, but must not wait for its gate while holding the slab ticket.
        let at_legacy_cursor = !reserved && owner.is_none() && self.catalog().block_slab_id == id;
        let legacy = if at_legacy_cursor {
            match self.legacy_writer.try_lock() {
                Ok(guard) => Some(guard),
                Err(_) => {
                    self.finish_lazy_miss(ticket);
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::WouldBlock, "legacy cursor is busy; retry lazy fill",
                    ).into());
                }
            }
        } else {
            None
        };
        let installed = self.install_admitted_slab(
            id, &bytes, Some(owner), None, reserved, legacy.is_some(), true, &mut ticket,
        );
        drop(legacy);
        if let Err(error) = installed {
            self.finish_lazy_miss(ticket);
            return Err(error);
        }
        self.catalog().stats.shared_slab_fetches += 1;
        Ok(())
    }

    /// The slab appends are landing in now. Collection never removes it.
    pub fn current_block_slab_id(&self) -> u64 {
        self.inner
            .lock()
            .expect("block store lock poisoned")
            .block_slab_id
    }

    pub fn roll_slab(&self) -> Result<BlockStoreRollReport, BlockStoreError> {
        let mut retired = Vec::new();
        let _legacy = self.lock_legacy_writer()?;
        let mut inner = self.catalog();
        roll_slab_inner(&mut inner, &mut retired)
    }

    /// Roll the active slab ahead of the write that would otherwise have to, off the client
    /// path. Returns the roll report if a roll happened, `None` if the active slab still has
    /// room.
    ///
    /// Rolling is not cheap: `roll_slab_inner` fsyncs the outgoing slab, scans the slab
    /// directory to pick the next id, creates and fsyncs the new file, fsyncs the parent
    /// directory, and persists the slab manifest. Run inline from `append` -- which is where
    /// it runs today -- one unlucky client write pays all of that on top of its own
    /// durability barrier, a latency outlier unrelated to the size of the write that
    /// triggered it.
    ///
    /// So the roll is kept off the write path: the background storage-manager cycle runs a
    /// prepare step that no-ops while the active slab is under target and otherwise rolls to a
    /// fresh one, so a client append finds space already waiting. The inline roll in `append`
    /// stays as the fallback for a write that arrives before the background cycle got here.
    ///
    /// WHAT THE ROLL COSTS GROWS WITH THE SHARD. `the_roll_at_scale` measures it: the directory
    /// scan and the whole-manifest rewrite are both linear in the slab count, so the prepare step
    /// this method exists to serve gets more valuable, not less, as a shard ages.
    pub fn prepare_next_slab(&self) -> Result<Option<BlockStoreRollReport>, BlockStoreError> {
        self.prepare_next_slab_with_target(effective_block_slab_target_bytes())
    }

    /// [`prepare_next_slab`] against an explicit target rather than the process-wide
    /// configured one.
    ///
    /// The slab target is only reachable through a global env var, so a test that wanted a
    /// small target would have to mutate process state — and if it then failed an assertion
    /// before restoring it, every later test in the process would inherit the small target.
    /// Taking the target as an argument keeps that class of cross-test failure impossible.
    pub fn prepare_next_slab_with_target(
        &self,
        slab_target_bytes: u64,
    ) -> Result<Option<BlockStoreRollReport>, BlockStoreError> {
        let mut retired = Vec::new();
        let _legacy = self.lock_legacy_writer()?;
        let mut inner = self.catalog();
        if !slab_is_at_target(inner.write_offset, slab_target_bytes) {
            return Ok(None);
        }
        roll_slab_inner(&mut inner, &mut retired).map(Some)
    }

    /// Whether [`prepare_next_slab`] would roll right now, without doing it. Lets a caller
    /// (a report, or a scheduler deciding whether the phase is worth running) ask about
    /// pressure without paying for it.
    pub fn needs_slab_preparation(&self) -> bool {
        self.needs_slab_preparation_with_target(effective_block_slab_target_bytes())
    }

    /// [`needs_slab_preparation`] against an explicit target.
    pub fn needs_slab_preparation_with_target(&self, slab_target_bytes: u64) -> bool {
        let inner = self.inner.lock().expect("block store lock poisoned");
        slab_is_at_target(inner.write_offset, slab_target_bytes)
    }

    /// Bytes written to the active slab. Exposed so a caller can reason about slab pressure
    /// (and so tests can drive the prepare threshold without touching global config).
    pub fn active_slab_write_offset(&self) -> u64 {
        self.inner
            .lock()
            .expect("block store lock poisoned")
            .write_offset
    }

    /// Every slab id in the store root, read from the directory.
    ///
    /// DELEGATES rather than repeats. This was a second, inline copy of `slab_ids_at`'s loop --
    /// same prefix, same suffix, same parse, same sort -- so the two walks could drift, and a
    /// counter or a guard placed on one of them saw none of the other's callers. That is the
    /// shape this crate has been bitten by before: a guard covering one of two live copies lets
    /// the other keep the defect.
    pub fn slab_ids(&self) -> Result<Vec<u64>, BlockStoreError> {
        #[cfg(test)]
        crate::snapshot_probe::note_slab_dir_listing();
        let root = self
            .inner
            .lock()
            .expect("block store lock poisoned")
            .root
            .clone();
        let ids = slab_ids_at(&root)?;
        let inner = self.inner.lock().expect("block store lock poisoned");
        Ok(ids.into_iter().filter(|id| inner.namespace.binds_root(*id)).collect())
    }

    /// Every slab id the durable namespace binds at the store root, read from memory under one
    /// short catalog hold: no directory listing, no IO.
    ///
    /// A SUPERSET of [`Self::slab_ids`]. That listing keeps only ids the namespace binds at the
    /// root, so all it can add to this set is nothing, and all it can drop is a bound id whose file
    /// is missing. The namespace is rebuilt complete at open (catalog slots, proven root files, the
    /// quarantine directory) and changes only at a namespace commit, so the set is complete after a
    /// restart too. A caller that needs "every slab the store holds" as a safety net, where naming
    /// one too many is harmless and one too few is not, reads this instead of listing the root.
    pub fn bound_slab_ids(&self) -> Vec<u64> {
        let inner = self.inner.lock().expect("block store lock poisoned");
        inner
            .namespace
            .current
            .keys()
            .copied()
            .filter(|id| inner.namespace.binds_root(*id))
            .collect()
    }

    pub fn slab_usage(&self) -> Vec<BlockStoreSlabUsage> {
        compute_slab_usage(
            &self
                .inner
                .lock()
                .expect("block store lock poisoned")
                .slabs,
        )
    }


    pub(crate) fn has_delayed_destroy_slabs(&self) -> Result<bool, BlockStoreError> {
        let (root, epoch, arrivals) = {
            let inner = self.inner.lock().expect("block store lock poisoned");
            (inner.root.clone(), inner.quarantine_epoch, inner.quarantine_arrivals)
        };
        // AN EMPTY QUARANTINE IS RECORDED AS KNOWN EMPTY, when nothing entered or left it while it
        // was listed. Without this a store that never set a slab aside never read as waiting, and
        // every idle call of the slab stage listed the directory again to find nothing.
        let known_empty = || {
            let mut inner = self.inner.lock().expect("block store lock poisoned");
            if inner.quarantine_epoch == epoch && inner.quarantine_arrivals == arrivals {
                inner.quarantine_known_empty = true;
                inner.quarantine_checked_arrivals = arrivals;
            }
        };
        let entries = match crate::served_storage::list(delayed_destroy_dir(&root)) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                known_empty();
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        };
        for entry in entries {
            if delayed_destroy_slab_id_from_name(&entry?.file_name()).is_some() {
                return Ok(true);
            }
        }
        known_empty();
        Ok(false)
    }

    pub fn delayed_destroy_slab_ids(&self) -> Result<Vec<u64>, BlockStoreError> {
        let root = self
            .inner
            .lock()
            .expect("block store lock poisoned")
            .root
            .clone();
        delayed_destroy_slab_ids_at(&root)
    }

    pub fn delayed_destroy_slab_reports(
        &self,
    ) -> Result<Vec<BlockStoreDelayedDestroySlabReport>, BlockStoreError> {
        let root = self
            .inner
            .lock()
            .expect("block store lock poisoned")
            .root
            .clone();
        delayed_destroy_slab_reports_at(&root)
    }

    pub fn purge_delayed_destroy_slabs(&self) -> Result<Vec<u64>, BlockStoreError> {
        Ok(self
            .purge_delayed_destroy_slabs_with_report()?
            .purged_block_slab_ids)
    }

    pub fn purge_delayed_destroy_slabs_with_report(
        &self,
    ) -> Result<BlockStorePurgeDelayedDestroyReport, BlockStoreError> {
        self.purge_delayed_destroy_slabs_older_than(effective_delayed_destroy_age_ms(
            DELAYED_DESTROY_MIN_AGE_MS,
        ))
    }

    /// Purge quarantined slabs that have waited at least `min_age_ms`.
    ///
    /// The age is a parameter so a caller that wants an immediate purge has to SAY so, rather
    /// than a suite quietly depending on there being no delay at all.
    ///
    /// Purges WITHOUT a liveness re-check. Every caller that can name a live set should call
    /// [`Self::purge_delayed_destroy_slabs_checked`] instead; this spelling remains for the
    /// callers that genuinely have nothing to re-check against.
    pub(crate) fn purge_delayed_destroy_slabs_older_than(
        &self,
        min_age_ms: u64,
    ) -> Result<BlockStorePurgeDelayedDestroyReport, BlockStoreError> {
        self.purge_delayed_destroy_slabs_checked(min_age_ms, std::iter::empty())
    }

    /// Purge quarantined slabs, re-checking liveness one last time before each destroy.
    ///
    /// THE DESTROY IS THE ONLY IRREVERSIBLE STEP, AND UNTIL NOW IT CONSULTED NOTHING. The purge
    /// read a directory and a timestamp; it took no live set and re-read no index. Everything it
    /// knew about whether a slab was still needed was decided in an earlier round, by the
    /// collector that quarantined it, against the state of the store at THAT moment. Between the
    /// two, a dump manifest can be written whose embedded index installs blocks in a slab that was
    /// unreferenced when the collector looked -- and the purge would unlink it without ever
    /// asking.
    ///
    /// So the destroy asks again, against the live set the caller holds NOW, and a slab that
    /// comes back live is not destroyed. It is taken back out of quarantine: renamed into the
    /// store, its descriptor returned to `Sealed`, and reported in `restored_block_slab_ids`.
    /// Un-quarantining is not a nicety here the way rolling a slab back to its pre-collection
    /// state would be elsewhere -- our phase 1 RENAMES the file, so a slab left sitting in the
    /// trash directory is unreadable by path no matter how long the grace window runs. Declining
    /// to destroy it would leave the reader just as broken. Moving it back is the whole repair.
    ///
    /// A restore is an ALARM. Reaching it means the collector and the re-check disagreed about
    /// the same slab, which is a bug upstream of this function; the point of the re-check is that
    /// the bug costs a log line and a rename instead of the data.
    pub fn purge_delayed_destroy_slabs_checked(
        &self,
        min_age_ms: u64,
        live_block_slab_ids: impl IntoIterator<Item = u64>,
    ) -> Result<BlockStorePurgeDelayedDestroyReport, BlockStoreError> {
        self.purge_delayed_destroy_slabs_selected(min_age_ms, live_block_slab_ids, None)
    }

    /// Purge only the quarantined slabs the caller NAMES.
    ///
    /// `None` purges every quarantined slab old enough, which is what this did before it could be
    /// told otherwise. `Some(set)` purges only the intersection, and a quarantined slab left out
    /// of the set is neither destroyed nor reported as too young -- it is simply not this round's
    /// business, and it comes back as a candidate next round.
    ///
    /// THIS EXISTS SO THE RECLAIM GATE CAN STOP BEING ALL-OR-NOTHING. The dependency plan works
    /// out, per slab, which candidates are pinned and which are free; until now the collector and
    /// the purge both consulted a single store-wide boolean derived from that plan, so one pinned
    /// slab suppressed the collection of every other candidate. Letting the plan's answer through
    /// per slab requires the purge to accept a list: otherwise a purge that ran because SOME slab
    /// was free would destroy the quarantined slabs the plan had specifically blocked, which is a
    /// loss path rather than an inefficiency. The two changes only make sense together.
    pub fn purge_delayed_destroy_slabs_selected(
        &self,
        min_age_ms: u64,
        live_block_slab_ids: impl IntoIterator<Item = u64>,
        selected_block_slab_ids: Option<BTreeSet<u64>>,
    ) -> Result<BlockStorePurgeDelayedDestroyReport, BlockStoreError> {
        self.purge_delayed_destroy_slabs_capped(
            min_age_ms,
            live_block_slab_ids,
            selected_block_slab_ids,
            DELAYED_DESTROY_MAX_SLABS_PER_ROUND,
        )
    }

    /// Restore named live slabs without granting deletion authority, even if the grace expires
    /// after the caller chose an approximate live set.
    pub(crate) fn restore_delayed_destroy_slabs_selected(
        &self,
        min_age_ms: u64,
        live_block_slab_ids: impl IntoIterator<Item = u64>,
        selected_block_slab_ids: Option<BTreeSet<u64>>,
    ) -> Result<BlockStorePurgeDelayedDestroyReport, BlockStoreError> {
        self.run_delayed_destroy_round(
            min_age_ms,
            live_block_slab_ids,
            selected_block_slab_ids,
            DELAYED_DESTROY_MAX_SLABS_PER_ROUND,
            false,
        )
    }

    /// The purge, bounded to `max_slabs_per_round` slabs of work. 0 means unbounded.
    ///
    /// The cap bounds physical work per round. Each physical slab has its own namespace ticket;
    /// directory walks, renames, unlinks, and durability waits run without the catalog lock.
    /// Tickets remain held through directory sync, catalog publication, and reservation cleanup.
    ///
    /// THE BUDGET IS SPENT ON WORK DONE -- a destroy or a restore -- AND NOT ON ENTRIES EXAMINED.
    /// That is the whole reason this advances rather than stalling, and getting it the other way
    /// round is the failure this has to avoid: a slab that is skipped (not named by the caller's
    /// list, not old enough yet, or live-but-blocked) STAYS IN THE DIRECTORY, so if a skip cost
    /// budget, a quarantine whose first thousand entries were all blocked would spend every
    /// round's whole budget re-skipping the same thousand and destroy nothing, for ever. Spending
    /// budget only on work makes progress unconditional: every slab this round charges to the
    /// budget LEAVES the trash directory -- unlinked, or renamed back into the store -- so the
    /// actionable set is strictly smaller next round, and the skipped prefix the loop walks past
    /// is bounded by the number of slabs that are being skipped for a reason of their own.
    ///
    /// THE RE-CHECK IS NOT WHAT GETS CAPPED. Every slab the round reaches goes through the full
    /// liveness re-check and the un-quarantining restore before anything irreversible happens to
    /// it; the budget decides HOW MANY slabs a round reaches, never what happens to one it did.
    /// A round that stops early leaves no slab half-processed: each iteration destroys or
    /// restores one slab completely, and the manifest written after the loop records exactly the
    /// slabs whose state actually changed. A slab the round never reached is still quarantined,
    /// which is the state it was already in.
    ///
    /// AND A ROUND WITH NOTHING IT MAY ACT ON DOES NOT OPEN THE DIRECTORY AT ALL. The cap above
    /// bounds a round that is doing work; it cannot bound a round in the grace window, because a
    /// too-young slab is passed over and passing over is free, so `processed` never reaches the
    /// budget and the `break` never fires. Measured, one round, budget 1,000: eight thousand
    /// quarantined slabs cost eight thousand examined entries and eighty thousand cost eighty
    /// thousand, against a flat thousand once the same slabs are actionable -- the walk is linear
    /// in the quarantine and the cap is not in it. `DELAYED_DESTROY_MIN_AGE_MS` is a day, so
    /// that was every round for a day after any reclaim, each one holding the store-wide lock
    /// for the length of the walk.
    ///
    /// `delayed_destroy_earliest_unix_ms` is what lets the round know this without looking: if the
    /// oldest slab in quarantine is not yet old enough, no slab in quarantine is. Two conditions
    /// have to hold before the round may decline on it, and they are not the same condition:
    ///
    ///   * NOTHING CAN HAVE MATURED. `now - earliest < min_age_ms`. At `min_age_ms == 0` this is
    ///     false whatever the clock says, so a caller asking for an immediate purge always walks.
    ///   * AND NOTHING NEEDS RESCUING. The liveness re-check restores a quarantined slab the
    ///     caller still calls live, and it does that at ANY age -- it runs before the age is even
    ///     consulted, because a live slab is not too young to destroy, it is not for destroying.
    ///     Declining in advance would defer that restore, so the decline asks first whether any
    ///     id in the caller's live set is a slab this store has marked `DelayedDestroy`. That is
    ///     a lookup per live id in a map already in memory, and it issues no system call.
    ///
    /// The decline is therefore not a heuristic about a round that probably would have done
    /// nothing. It fires only in a state where the walk provably would have destroyed nothing,
    /// restored nothing, synced nothing and rewritten no manifest -- every entry classified
    /// `retained_too_young` and the round returning with `processed_block_slabs == 0`. What it
    /// does change is that the `retained_too_young` list comes back empty rather than naming all
    /// eighty thousand, which is what `declined_without_examining` is on the report to say.
    pub fn purge_delayed_destroy_slabs_capped(
        &self,
        min_age_ms: u64,
        live_block_slab_ids: impl IntoIterator<Item = u64>,
        selected_block_slab_ids: Option<BTreeSet<u64>>,
        max_slabs_per_round: usize,
    ) -> Result<BlockStorePurgeDelayedDestroyReport, BlockStoreError> {
        self.run_delayed_destroy_round(
            min_age_ms,
            live_block_slab_ids,
            selected_block_slab_ids,
            max_slabs_per_round,
            true,
        )
    }

    fn run_delayed_destroy_round(
        &self,
        min_age_ms: u64,
        live_block_slab_ids: impl IntoIterator<Item = u64>,
        selected_block_slab_ids: Option<BTreeSet<u64>>,
        max_slabs_per_round: usize,
        allow_destroy: bool,
    ) -> Result<BlockStorePurgeDelayedDestroyReport, BlockStoreError> {
        if allow_destroy {
            self.catalog().check_stored_export_reclaim()?;
        }
        let mut live_block_slab_ids = live_block_slab_ids.into_iter().collect::<BTreeSet<_>>();
        if self.read_view.slab_log.is_some() {
            return self.run_delayed_destroy_round_in_logs(
                min_age_ms,
                live_block_slab_ids,
                selected_block_slab_ids,
                max_slabs_per_round,
                allow_destroy,
            );
        }
        self.retry_namespace_debt()?;
        let mut inner = self.catalog();
        inner.check_owned_recovery()?;
        live_block_slab_ids.extend(inner.slabs.protected_ids());
        live_block_slab_ids.extend(inner.read_pins.keys().copied());
        let trash_dir = delayed_destroy_dir(&inner.root);
        let arrivals_seen = inner.quarantine_arrivals;
        let start_epoch = inner.quarantine_epoch;
        let mut own_changes = 0u64;
        let mut tickets = Vec::new();
        let mut transitions = Vec::new();
        let mut plans = Vec::new();
        let mut purged = Vec::new();
        let mut purged_physical_bytes = 0;
        let mut retained_too_young = Vec::new();
        let mut retained_too_young_physical_bytes = 0;
        let mut restored = Vec::new();
        let mut restored_physical_bytes = 0;
        let mut restore_blocked = Vec::new();
        let mut processed = 0usize;
        let mut examined = 0usize;
        let mut budget_exhausted = false;
        let trash_exists = inner.unlocked(|| Ok(crate::served_storage::try_exists(&trash_dir)?))?;
        if !trash_exists {
            return Ok(BlockStorePurgeDelayedDestroyReport {
                max_slabs_per_round,
                ..Default::default()
            });
        }
        // THE ROUND THAT DOES NOT HAPPEN. See the note above the signature for why this is an
        // equivalence rather than an approximation; both halves of the condition are required and
        // neither costs a system call.
        let no_deletion_work = !allow_destroy
            || inner.delayed_destroy_earliest_unix_ms
                .is_some_and(|earliest| now_unix_ms().saturating_sub(earliest) < min_age_ms);
        if no_deletion_work
            && !live_set_names_a_quarantined_slab(&inner.namespace, &live_block_slab_ids)
        {
            return Ok(BlockStorePurgeDelayedDestroyReport {
                max_slabs_per_round,
                declined_without_examining: true,
                quarantine_arrivals_seen: inner.quarantine_arrivals,
                ..Default::default()
            });
        }
        // WHAT THIS ROUND LEARNS ABOUT THE EARLIEST ARRIVAL, which it may only publish if it ends
        // up having seen every entry that is still in the directory when it finishes. `None` here
        // is not "no entries"; it is "this round is not entitled to an opinion", and it is the
        // value every uncertainty resolves to.
        let mut earliest_seen: Option<u64> = None;
        let mut may_publish_earliest = true;
        let root = inner.root.clone();
        let scan_revision = inner.quarantine_scan_revision;
        drop(inner);
        // The purge's OWN walk of the same directory, counted under the same name as the two the
        // storage round takes through `delayed_destroy_slab_reports_at` before reaching here --
        // the point of the tally is the total per round, and which of the three is which is a
        // question for a profile rather than a counter.
        let scan = self.scan_delayed_destroy(&root, scan_revision)?;
        scan.validate(&self.catalog())?;
        for entry in scan.into_entries() {
            // COUNTED HERE, AT THE TOP, AND NOT WHERE THE ENTRY GETS A NAME. What this number is
            // for is telling a round that STOPPED from a round that walked on, and those two
            // differ in iterations, not in classifications -- put the increment after the budget
            // check below and both readings come back equal to the budget, which is the hole this
            // field exists to close.
            examined += 1;
            // THE BUDGET IS CHECKED BEFORE THE ENTRY IS EVEN NAMED, and it stops the round rather
            // than advancing to the next entry. Continuing would walk the remaining eighty
            // thousand directory entries to do no work; stopping is what makes a capped round
            // cost the budget rather than the directory. The unexamined entries stay exactly as
            // they are, and `budget_exhausted` tells the caller there are more.
            if max_slabs_per_round > 0 && processed >= max_slabs_per_round {
                budget_exhausted = true;
                break;
            }
            let entry = entry?;
            let Some(id) = delayed_destroy_slab_id_from_name(&entry.file_name()) else {
                continue;
            };
            let Some(mut ticket) = self.try_slab_operation(id) else {
                may_publish_earliest = false;
                continue;
            };
            self.recover_namespace(std::slice::from_ref(&ticket))?;
            // THE MANIFEST STAMP, READ ONCE AND USED TWICE. The age test below needs it, and so
            // does the earliest-arrival this round may publish -- which has to account for the
            // entries the age test never reaches, or a round narrowed by a caller's list could
            // never publish anything, and that list is exactly what the periodic cycle passes.
            // It is a lookup in a map already in memory, so reading it before the branch that
            // passes over the entry adds no system call and decides nothing.
            // A replacement's timestamp cannot establish an old incarnation's
            // arrival age or justify an earliest-arrival memo.
            let name = entry.file_name().to_string_lossy().into_owned();
            let history = self.catalog().namespace.history.get(&name).cloned();
            let Some(history) = history else {
                may_publish_earliest = false;
                restore_blocked.push(id);
                continue;
            };
            let physical_arrival = Some(history.arrived_ms);
            let stamped_at = physical_arrival;
            let bytes = entry
                .metadata()
                .map(|metadata| metadata.len())
                .unwrap_or_default();
            // Not this round's business. Checked BEFORE the liveness re-check and before the
            // age, because a slab the caller did not name should be left exactly as it is: not
            // destroyed, not restored, and not reported as too young -- "too young" is a claim
            // about a slab that was considered, and this one was not.
            if selected_block_slab_ids
                .as_ref()
                .map(|selected| !selected.contains(&id))
                .unwrap_or(false)
            {
                // It stays in the directory, so it bounds what the next round may decline on.
                observe_quarantined_arrival(
                    stamped_at,
                    &mut earliest_seen,
                    &mut may_publish_earliest,
                );
                continue;
            }
            // THE LAST-CHANCE RE-CHECK, before the age is even consulted: a live slab is not
            // "too young to destroy", it is NOT FOR DESTROYING, and waiting longer would not
            // make it safe. It also must not be left where it is -- quarantine is a rename out
            // of the store, so the reader that needs it cannot reach it until the file is back.
            let root_exists = crate::served_storage::try_exists(self.slab_file(id))?;
            let live_now = {
                let inner = self.catalog();
                inner.slabs.protected(id) || (inner.block_slab_id == id && root_exists)
                    || inner.read_pins.contains_key(&id)
            };
            #[cfg(test)]
            let recheck = !destroy_plants::armed(&destroy_plants::PLANT_SKIP_LIVE_RECHECK);
            #[cfg(not(test))]
            let recheck = true;
            if recheck && (live_block_slab_ids.contains(&id) || live_now) {
                if !ticket.may_restore(&entry.path()) || root_exists {
                    observe_quarantined_arrival(stamped_at, &mut earliest_seen, &mut may_publish_earliest);
                    restore_blocked.push(id);
                    continue;
                }
                {
                    plans.push(self.namespace_plan(id, durable_namespace::Action::Restore)?);
                    transitions.push((id, BlockStoreSlabState::Sealed));
                    // A slab still in use at its purge is a bug upstream of this function. It is
                    // logged at error level, the same alarm as any other counting bug, and the slab
                    // goes back to sealed.
                    tracing::error!(
                        block_slab_id = id,
                        bytes,
                        "bug: a quarantined slab is still in use, restored to sealed"
                    );
                    restored.push(id);
                    restored_physical_bytes += bytes;
                    // A restore is WORK: it renamed a file and changed a descriptor, and it is
                    // the expensive half of the measured round. A blocked restore is not -- it
                    // moved nothing, and charging budget for it would let a directory full of
                    // blocked slabs starve the destroys, which is the stall this cap must not
                    // have.
                    processed += 1;
                    tickets.push(ticket);
                }
                continue;
            }
            // Deletion authority cannot grow when the clock crosses the grace boundary.
            if !allow_destroy {
                observe_quarantined_arrival(
                    stamped_at,
                    &mut earliest_seen,
                    &mut may_publish_earliest,
                );
                continue;
            }
            // Quarantining goes through `set_slab_state`, which stamps `updated_unix_ms`, so the
            // manifest already records WHEN this slab was set aside.
            //
            // A DESCRIPTOR-LESS SLAB FALLS BACK TO THE FILE'S MTIME rather than being destroyed
            // on sight. The two are written at different moments and a crash fits between them:
            // the collector renames each slab into the trash directory inside its loop and
            // persists the manifest only once, after it. Die mid-loop and the restarted process
            // finds files in quarantine that the manifest never learned about -- freshly
            // quarantined slabs with no stamp, which the old reading purged on the very next
            // round with the full hour of grace skipped. The mtime is a weaker clock (a rename
            // keeps the mtime of the last append, so it runs EARLY and the window it grants is
            // shorter than the real one) but it is a clock, and a short window beats none.
            let quarantined_at = stamped_at.or(physical_arrival)
                .or_else(|| file_modified_unix_ms(&entry.path()));
            if let Some(quarantined_at) = quarantined_at {
                if now_unix_ms().saturating_sub(quarantined_at) < min_age_ms {
                    // HELD, SO STILL IN THE DIRECTORY -- and `stamped_at`, not `quarantined_at`.
                    // The mtime this may have fallen back to belongs to a slab the manifest does
                    // not know about, and an entry the manifest does not know about is one the
                    // decline's liveness test cannot see either. Passing the weaker clock on
                    // would be publishing an earliest that a later round could not defend, so the
                    // absent stamp withdraws this round's opinion instead.
                    observe_quarantined_arrival(
                        stamped_at,
                        &mut earliest_seen,
                        &mut may_publish_earliest,
                    );
                    retained_too_young.push(id);
                    retained_too_young_physical_bytes += bytes;
                    continue;
                }
            }
            if !ticket.begin_irreversible() {
                may_publish_earliest = false;
                continue;
            }
            let plan = self.namespace_plan(id, durable_namespace::Action::Purge { entry: history })?;
            // Old trash can coexist with an installed replacement. Removing the
            // old name must not retire the replacement's catalog descriptor.
            if plan.after == durable_namespace::Binding::Absent {
                transitions.push((id, BlockStoreSlabState::Purged));
            }
            plans.push(plan);
            purged_physical_bytes += bytes;
            purged.push(id);
            tickets.push(ticket);
            processed += 1;
        }
        // WHAT THIS ROUND IS ENTITLED TO SAY ABOUT THE EARLIEST ARRIVAL.
        //
        // A round that stopped on its budget saw a prefix of the directory, and the entries
        // behind the `break` are exactly the ones it knows nothing about -- so it publishes
        // nothing, and the next round walks. Every other round reached the end of `read_dir` and
        // observed every entry that was still in the directory when it finished: the ones it
        // destroyed and the ones it restored had left, and the ones that stayed each went through
        // `observe_quarantined_arrival` on the way out of the loop body.
        //
        // `None` -- no entry stayed, or one that stayed had no manifest stamp -- means the next
        // round walks, which is the behaviour this replaces and therefore cannot be worse than.
        //
        // THE `budget_exhausted` ARM IS NOT PINNED BY A MUTANT, and saying so is better than
        // letting the next reader assume it is. Removing it survives the suite. The reason is
        // that a round only ever charges its budget to entries that LEAVE the directory, so in
        // every fixture whose directory order can be pinned the round that stops has observed no
        // stayer at all, `earliest_seen` is already `None`, and both arms return the same value.
        // Telling them apart needs a stayer in the walked prefix AND an older entry behind the
        // `break`, which needs control over the order `read_dir` returns -- an order that is not
        // the order of the ids, and that was measured here NOT to match what a separate listing
        // of the same directory reports. A guard resting on it would be measuring the filesystem.
        // `what_a_round_may_publish_about_the_earliest_arrival` asserts the arm's rule directly
        // and passes under the mutant for the reason just given. The arm stays because the case
        // it covers is real: an arrival behind the break can be older than anything in front of
        // it, and publishing the prefix's earliest would name a moment LATER than the truth.
        // Commit filesystem changes before publishing catalog state or a memo.
        if !purged.is_empty() || !restored.is_empty() {
            let batch = self.prepare_namespace(plans, &mut tickets)?;
            own_changes = (batch.plans.len() as u64).checked_mul(2).expect("namespace epoch count overflow");
            #[cfg(test)]
            if !purged.is_empty() {
                crate::snapshot_probe::note_first_slab_destroy();
            }
            for ticket in &tickets { batch.execute(self, ticket)?; }
            #[cfg(test)]
            quarantine_scan::notify(quarantine_scan::ScanPoint::BeforeSync);
            #[cfg(test)]
            if let Some(&id) = purged.first() {
                slab_operations::phase("before_purge_directory_sync", id);
            }
            durable_namespace::sync_names_for(&root, batch.plan_owners(), !restored.is_empty(), true)?;
            let mut inner = self.catalog();
            for (id, state) in transitions { set_slab_state(&mut inner.slabs, id, state); }
            batch.commit(&mut inner, &tickets)?;
            drop(inner);
            self.cleanup_purged_reservations(&purged, &trash_dir, &tickets)?;
            batch.cleanup(self, &tickets)?;
        }
        let mut inner = self.catalog();
        let stable_scan = inner.quarantine_epoch == start_epoch.saturating_add(own_changes);
        inner.delayed_destroy_earliest_unix_ms = if budget_exhausted || !stable_scan {
            None
        } else if may_publish_earliest {
            earliest_seen
        } else {
            None
        };
        // EVERY ENTRY THE ROUND EXAMINED LEFT THE DIRECTORY (destroyed or restored), and the round
        // reached the end of it: nothing is in quarantine. A stopped round, a stayer of any kind and a
        // name that is not a slab all make the counts differ, so each of them answers "not known".
        inner.quarantine_known_empty =
            stable_scan && may_publish_earliest && !budget_exhausted
                && examined == purged.len() + restored.len();
        if inner.quarantine_known_empty {
            // Nothing remains to check against a live set; later arrivals invalidate this epoch.
            inner.quarantine_checked_arrivals = arrivals_seen;
        }
        purged.sort_unstable();
        restored.sort_unstable();
        restore_blocked.sort_unstable();
        // BOTH directories, once, and before the manifest.
        //
        // The unlinks always needed the trash directory synced and always got it here -- one
        // fsync for the round, which is the shape the quarantine side has now been moved to. What
        // is new is the store ROOT: a restore renames a slab out of quarantine and back into the
        // store, and that rename used to be made durable by two fsyncs inside
        // `restore_slab_from_delayed_destroy`, once per restored slab. Syncing the root here
        // instead commits every one of this round's restores together. It was in fact already
        // reaching disk, as a side effect of `persist_slab_manifest` fsyncing the root to commit
        // its own rename -- which is exactly the kind of accident that survives until someone
        // reorders the two calls. It is stated here instead of relied upon there.
        //
        // AND ONLY WHEN THE ROUND ACTUALLY DID SOMETHING, which is the guard the collector half of
        // this stage already carries (`a_gc_round_that_reclaimed_nothing_does_not_rewrite_the_
        // manifest`) and this half did not. Both run in the same periodic round, from
        // `apply_storage_lifecycle`, and the reasoning recorded there applies unchanged: the
        // manifest write serialises every slab, fsyncs a temp file, renames it and fsyncs the
        // parent directory.
        //
        // `inner.slabs` is mutated in exactly two places in the loop above, both `set_slab_state`
        // -- one in the branch that pushes onto `restored`, one in the branch that pushes onto
        // `purged` -- and the only filesystem changes are the rename inside those restores and the
        // unlink inside those destroys. A `restore_blocked` entry moves nothing
        // (`restore_slab_from_delayed_destroy_unsynced` returns before its rename when the
        // destination is occupied) and a `retained_too_young` entry touches nothing at all. So with
        // both lists empty there is no rename and no unlink for an fsync to commit, and the
        // manifest would be rewritten with byte-identical content.
        //
        // That is the ordinary shape of a purge round, not a corner: a quarantined slab waits
        // DELAYED_DESTROY_MIN_AGE_MS -- a day -- and every round in that window walks the whole
        // trash directory and acts on none of it. Measured on a sixteen-slab quarantine: three
        // directory fsyncs plus a full manifest rewrite per round, for no durable change.
        retained_too_young.sort_unstable();
        Ok(BlockStorePurgeDelayedDestroyReport {
            purged_block_slab_ids: purged,
            purged_physical_bytes,
            retained_too_young_block_slab_ids: retained_too_young,
            retained_too_young_physical_bytes,
            restored_block_slab_ids: restored,
            restored_physical_bytes,
            restore_blocked_block_slab_ids: restore_blocked,
            processed_block_slabs: processed,
            budget_exhausted,
            max_slabs_per_round,
            examined_block_slabs: examined,
            declined_without_examining: false,
            quarantine_arrivals_seen: arrivals_seen,
        })
    }

    /// Record that a purge round checked the whole quarantine against a real live set.
    ///
    /// `arrivals_seen` is the report's `quarantine_arrivals_seen`. The caller owns the claim that
    /// the live set was real and that the round was not narrowed or cut short, because only it knows:
    /// the convenience purge entry points pass an empty live set, and a round that checked nothing
    /// must not be recorded as one that did.
    ///
    /// Clamped to the arrivals this store has actually seen, so a stale or invented count cannot make
    /// a later arrival look checked.
    pub fn note_quarantine_checked(&self, arrivals_seen: u64) {
        let mut inner = self.catalog();
        inner.quarantine_checked_arrivals = checked_arrivals_after_note(
            inner.quarantine_checked_arrivals,
            arrivals_seen,
            inner.quarantine_arrivals,
        );
    }

    /// Whether a purge round at `min_age_ms` can destroy nothing, because no slab in quarantine can
    /// have aged out. Such a round can still RESTORE a slab the live set names, so the live set it is
    /// handed must still be a real one; what changes is that an approximate one is enough, since a
    /// missed name delays a restore and cannot destroy.
    pub fn quarantine_is_too_young_to_purge(&self, min_age_ms: u64) -> bool {
        let inner = self.inner.lock().expect("block store lock poisoned");
        quarantine_too_young(
            inner.delayed_destroy_earliest_unix_ms,
            now_unix_ms(),
            min_age_ms,
        )
    }

    /// Whether a purge round would do nothing at all, answered from memory.
    ///
    /// True only when both halves hold: nothing in quarantine can have matured (the earliest arrival
    /// is known and younger than `min_age_ms`), and every slab in quarantine has been through a
    /// purge round with a real live set since it arrived, so none is waiting to be restored. A fresh
    /// process, a withdrawn earliest and a `min_age_ms` of zero all answer false, so every doubt costs
    /// a round that looks.
    ///
    /// It does NOT answer for a live set that has grown since the check. That is the caller's to rule
    /// out: a retention owner can name a quarantined slab without any slab arriving.
    pub fn quarantine_waits_for_age(&self, min_age_ms: u64) -> bool {
        let inner = self.inner.lock().expect("block store lock poisoned");
        quarantine_purge_has_nothing_to_do(
            inner.delayed_destroy_earliest_unix_ms,
            now_unix_ms(),
            min_age_ms,
            inner.quarantine_arrivals,
            inner.quarantine_checked_arrivals,
            inner.quarantine_known_empty,
        )
    }

    /// Move every quarantined slab's stamp `age_ms` into the past, so a test can reach the far
    /// side of [`DELAYED_DESTROY_MIN_AGE_MS`] without a day of wall clock.
    ///
    /// This does NOT shorten the age the purge enforces. The scheduled round still calls
    /// `purge_delayed_destroy_slabs_with_report()` with the shipped one-day default; what moves
    /// is the slab's own arrival time. So a purge observed after this is the real gate firing on
    /// a slab that is genuinely old by its own clock, which is a different and stronger claim
    /// than `purge_delayed_destroy_slabs_older_than(0)` -- that one proves only that a purge with
    /// the delay removed removes things.
    ///
    /// Returns how many descriptors moved, and a caller MUST assert that count before reading a
    /// purge result. A purge reporting zero because nothing was backdated looks exactly like a
    /// purge reporting zero because the mechanism is broken.
    /// The earliest quarantined arrival this store is currently prepared to claim.
    ///
    /// `None` is the state that forces a walk. Read directly rather than through a decline,
    /// because the rule being guarded is about WHAT A ROUND IS ENTITLED TO PUBLISH, and the
    /// consequences of publishing wrongly depend on the order the directory listing happens to
    /// return -- which is not the order of the ids, is not stable across the writes a test makes
    /// between two rounds, and is no basis for a guard. The rule itself has neither problem.
    #[cfg(test)]
    pub(crate) fn delayed_destroy_earliest_for_test(&self) -> Option<u64> {
        self.inner
            .lock()
            .expect("block store lock poisoned")
            .delayed_destroy_earliest_unix_ms
    }

    #[cfg(test)]
    pub(crate) fn backdate_delayed_destroy_stamps_for_test(
        &self,
        age_ms: u64,
    ) -> Result<usize, BlockStoreError> {
        self.backdate_named_delayed_destroy_stamps_for_test(None, age_ms)
    }

    /// As above, but only for the quarantined slabs `only` names.
    ///
    /// A quarantine whose slabs all arrived at the same moment cannot tell an earliest arrival
    /// from a latest one, and the difference between those two is the difference between a cache
    /// that is stale EARLY -- which costs a wasted walk -- and one that is stale LATE, which costs
    /// a delayed destroy. Giving part of a quarantine a different age is what makes the two
    /// distinguishable without an hour of wall clock or a sleep in a test, and naming the part by
    /// id rather than by range lets a caller pick it out of the order the directory listing
    /// actually returns -- which is the order the round will walk and is not the order of the ids.
    #[cfg(test)]
    pub(crate) fn backdate_named_delayed_destroy_stamps_for_test(
        &self,
        only: Option<&BTreeSet<u64>>,
        age_ms: u64,
    ) -> Result<usize, BlockStoreError> {
        let ids = self.catalog().namespace.history.values().map(|entry| entry.id)
            .filter(|id| only.is_none_or(|set| set.contains(id))).collect::<BTreeSet<_>>();
        let mut tickets = ids.iter().map(|id| self.slab_operation(*id)).collect::<Result<Vec<_>, _>>()?;
        self.recover_namespace(&tickets)?;
        for ticket in &mut tickets { ticket.advance(self); }
        let mut inner = self.catalog();
        let mut moved = 0usize;
        for entry in inner.namespace.history.values_mut() {
            if ids.contains(&entry.id) { entry.arrived_ms = entry.arrived_ms.saturating_sub(age_ms); }
        }
        for &block_slab_id in &ids {
            if let Some(durable_namespace::Binding::Quarantine { arrived_ms, .. }) = inner.namespace.current.get_mut(&block_slab_id) {
                *arrived_ms = arrived_ms.saturating_sub(age_ms);
            }
            if let Some(mut slab) = inner.slabs.get_mut(&block_slab_id) {
                let stamp = slab.updated_unix_ms.unwrap_or_else(now_unix_ms);
                slab.updated_unix_ms = Some(stamp.saturating_sub(age_ms));
                moved += 1;
            }
        }
        // THE ONE THING IN THE CRATE THAT MOVES AN ARRIVAL BACKWARDS, and therefore the one thing
        // that can leave `delayed_destroy_earliest_unix_ms` holding a moment LATER than the truth
        // -- the single direction that cache is not allowed to be wrong in. Every other write of
        // `updated_unix_ms` either stamps `now`, which cannot precede an arrival already counted,
        // or runs while the store is being opened, when the cache is `None` regardless. This is
        // what a clock stepping backwards would look like from the cache's side, and the answer
        // is the same in both cases: withdraw the claim and let the next round walk.
        inner.delayed_destroy_earliest_unix_ms = None;
        inner.note_quarantine_scan_change();
        inner.persist_slab_manifest_counted()?;
        for ticket in &tickets {
            let binding = inner.namespace.current.get(&ticket.completion().slab()).cloned().unwrap_or_default();
            ticket.bind_durable(self, &binding)?;
            ticket.confirm_namespace(self)?;
        }
        Ok(moved)
    }

    /// Per-slab size and block count, without decoding any block.
    ///
    /// What the reclaim planner needs out of `slab_reports()`, at the cost of a header walk
    /// instead of a CRC-and-decompress of every record in the store.
    ///
    /// A slab is read and counted only when its file is not the one last counted: the answer for
    /// a file is a function of its bytes, a sealed slab is never written again, and the written
    /// one grows, so its length (and modification time) move. Every other slab costs one `stat`.
    /// Before this the call read EVERY slab file in full on every maintenance round, so a
    /// quiet shard paid for the whole store's size each time: 3.8 ms at 100,000 keys and 13.4 ms
    /// at 300,000 inside one pressure snapshot.
    pub fn slab_block_counts(&self) -> Result<Vec<(u64, u64, u64)>, BlockStoreError> {
        self.slab_block_counts_where(false)
    }

    /// The same census over SEALED slabs only: a slab a writer still holds is left out.
    ///
    /// The maintenance loop asks for reclaim candidates on every tick, and a compaction pass never
    /// takes a writer's slab. But that slab is the one file whose length moves between ticks, so the
    /// census missed its memo on every tick after a write and read the whole slab again to count
    /// it -- for a row nothing downstream can act on. Sealed slabs never change, so on a quiet shard
    /// this census opens no file beyond one `stat` per slab.
    pub fn sealed_slab_block_counts(&self) -> Result<Vec<(u64, u64, u64)>, BlockStoreError> {
        self.slab_block_counts_where(true)
    }

    /// The slab the writer is filling and its file length now.
    #[cfg(test)]
    pub(crate) fn writer_slab_and_len_for_test(&self) -> (u64, u64) {
        let id = self.inner.lock().expect("block store lock poisoned").block_slab_id;
        (id, std::fs::metadata(self.slab_file(id)).map(|meta| meta.len()).unwrap_or(0))
    }

    fn slab_block_counts_where(&self, sealed_only: bool) -> Result<Vec<(u64, u64, u64)>, BlockStoreError> {
        self.refuse_in_slab_log_mode("counting the blocks of a slab")?;
        self.catalog().check_owned_recovery()?;
        let root = self
            .inner
            .lock()
            .expect("block store lock poisoned")
            .root
            .clone();
        let mut tally = BlockStoreReadTally::start();
        let mut out = Vec::new();
        let mut seen = BTreeSet::new();
        for block_slab_id in self.bound_slab_ids_at(&root)? {
            if sealed_only && self.is_writer_slab(block_slab_id) {
                // Left out, not forgotten: its memo stays for the full census to reuse.
                seen.insert(block_slab_id);
                continue;
            }
            let incarnation = self.slab_read_guard(block_slab_id)?;
            // Taken BEFORE the read: a file that grows in between is then recorded under the
            // shorter length, and the next call sees a mismatch and counts it again.
            let signature = crate::served_storage::metadata(self.slab_file(block_slab_id))
                .ok()
                .and_then(|meta| meta.modified().ok().map(|modified| (self.store_id(), incarnation.generation(), meta.len(), modified)));
            if let Some(signature) = signature {
                if let Some((physical_bytes, block_count)) =
                    slab_count_memo_get(&root, block_slab_id, signature)
                {
                    seen.insert(block_slab_id);
                    out.push((block_slab_id, physical_bytes, block_count));
                    continue;
                }
            }
            let bytes = LocalSlabBackend::with_owners(&root, &self.read_view.owners)
                .read_all(block_slab_id, &mut tally)?
                .into_bytes_charged_to_the_process_only();
            #[cfg(test)]
            SLAB_COUNT_FULL_READS.with(|cell| cell.set(cell.get() + 1));
            // A census miss reads the WHOLE slab to recount it. Counted outside tests too, with
            // the bytes it read, so a timed run can say how many of these a round paid for.
            crate::durability_metrics::record_scan("block_store_slab_count_full_read", 1);
            crate::durability_metrics::record_scan("block_store_slab_count_full_read_bytes", bytes.len() as u64);
            let owned_format = owned_writer::has_owned_format(&root, block_slab_id)?;
            let (block_count, physical_bytes) =
                crate::block_store::record::count_slab_blocks(&bytes, block_slab_id, owned_format);
            if let Some(signature) = signature {
                slab_count_memo_put(&root, block_slab_id, signature, physical_bytes, block_count);
                seen.insert(block_slab_id);
            }
            out.push((block_slab_id, physical_bytes, block_count));
        }
        slab_count_memo_retain(&root, &seen);
        Ok(out)
    }

    pub fn slab_reports(&self) -> Result<Vec<BlockStoreSlabReport>, BlockStoreError> {
        self.catalog().check_owned_recovery()?;
        let root = self
            .inner
            .lock()
            .expect("block store lock poisoned")
            .root
            .clone();
        let mut tally = BlockStoreReadTally::start();
        let mut reports = Vec::new();
        for block_slab_id in self.bound_slab_ids_at(&root)? {
            let _incarnation = self.slab_read_guard(block_slab_id)?;
            let bytes = LocalSlabBackend::with_owners(&root, &self.read_view.owners)
                .read_all(block_slab_id, &mut tally)?
                .into_bytes_charged_to_the_process_only();
            let owned_format = owned_writer::has_owned_format(&root, block_slab_id)?;
            reports.push(inspect_slab(&bytes, block_slab_id, owned_format));
        }
        Ok(reports)
    }

    #[cfg(test)]
    pub(crate) fn accounting_entry_visits_for_test(&self) -> usize {
        self.owned_directory.accounting_entry_visits_for_test()
    }

    /// Owner-coherent metrics, not a store-wide instantaneous transaction.
    /// Legacy counters/baseline are copied first, then one directory membership
    /// snapshot and each owner's five counters together. A newer cold owner may
    /// first appear in the next sample. Read counters are merged separately.
    pub fn stats(&self) -> BlockStoreStats {
        crate::engine::shard_guard::note_store_read();
        let mut stats = self.inner.lock().expect("block store lock poisoned").stats;
        self.write_accounting.merge_into(&mut stats);
        self.read_view.counters.merge_into(&mut stats);
        stats
    }

    /// The bytes written so far, without the store catalog's lock.
    ///
    /// `stats().bytes_written` takes the catalog lock only to copy figures the write accounting then
    /// overwrites: `bytes_written` comes from the write accounting alone. A compaction pass reads
    /// this baseline inside the shard write guard, and the catalog lock is the one a slab
    /// collection holds across its directory listing, so the pass must not wait on it there.
    pub(crate) fn compaction_write_baseline(&self) -> u64 {
        let mut stats = BlockStoreStats::default();
        self.write_accounting.merge_into(&mut stats);
        stats.bytes_written
    }

    /// Validate every record without retaining a per-block inspection inventory.
    pub(crate) fn corrupt_slab_ids(&self) -> Result<Vec<u64>, BlockStoreError> {
        self.catalog().check_owned_recovery()?;
        let root = self.inner.lock().expect("block store lock poisoned").root.clone();
        let mut tally = BlockStoreReadTally::start();
        let mut corrupt = Vec::new();
        for block_slab_id in self.bound_slab_ids_at(&root)? {
            let _incarnation = self.slab_read_guard(block_slab_id)?;
            let bytes = LocalSlabBackend::with_owners(&root, &self.read_view.owners)
                .read_all(block_slab_id, &mut tally)?
                .into_bytes_charged_to_the_process_only();
            let owned_format = owned_writer::has_owned_format(&root, block_slab_id)?;
            if record::inspect_slab_corruption(&bytes, block_slab_id, owned_format) {
                corrupt.push(block_slab_id);
            }
        }
        Ok(corrupt)
    }

    /// Open a new write-amplification window here, because the live set has just been
    /// consolidated.
    ///
    /// Records the current `bytes_written` as the window's baseline. Nothing is reset: see
    /// [`BlockStoreStats::bytes_written_at_last_compaction`] for why a baseline rather than a
    /// counter reset.
    ///
    /// THE BASELINE IS `bytes_written` AS IT STOOD BEFORE THE RELOCATION, NOT AFTER IT, so the
    /// compaction's OWN rewrite is the first thing in the new window rather than the last thing in
    /// the old one. That is the difference between a store reporting 0.000x immediately after a
    /// compaction -- true, but saying only "nothing has been written since" -- and reporting
    /// roughly 1.000x, which is the useful statement that what is on disk is about one copy of
    /// what is live. Measured on a 400-key fixture: the relocation wrote 414,400 B against 409,600
    /// B live, so the window opens at 1.012x.
    ///
    /// Called from the one inner funnel every compaction entry point routes through, so a caller
    /// cannot compact without opening a window.
    pub(crate) fn mark_write_window_at_compaction(&self, baseline: u64) {
        self.write_accounting.mark_window(baseline);
    }
}

fn should_roll_before_append(
    write_offset: u64,
    record_len: u64,
    slab_target_bytes: u64,
) -> bool {
    write_offset > 0 && write_offset.saturating_add(record_len) > slab_target_bytes
}

/// Whether the active slab has reached its target and should be rolled ahead of the next
/// append.
///
/// Deliberately NOT the same predicate as `should_roll_before_append`: that one asks "will
/// THIS record overflow the slab", which needs the record length and is only answerable on
/// the write path. This one asks "is the slab full enough to roll now", which is answerable
/// in the background with no pending record. The `write_offset > 0` guard stops a freshly
/// rolled, still-empty slab from rolling again immediately — without it a background cycle
/// would mint an empty slab every pass.
fn slab_is_at_target(write_offset: u64, slab_target_bytes: u64) -> bool {
    write_offset > 0 && write_offset >= slab_target_bytes
}

/// Bulk backfill (MATRIXARK_BULK_INGEST) defers per-append fsync + manifest
/// persistence to an explicit sync_durable(), trading crash-durability *within a
/// resumable/WAL-backed chunk* for far fewer fsyncs. The live path (env unset)
/// keeps full per-append durability.
pub(crate) fn bulk_relaxed_durability() -> bool {
    crate::engine::bulk_ingest_mode()
}

/// On the live path, defer the per-record extent-manifest persist to sync_durable()/slab-seal
/// (the manifest is reconciled from disk on open). Single-barrier default; restored to a
/// synchronous persist only under the TS_WAL_LEGACY_RECOVERY escape hatch. Moves in lockstep
/// with `block_wal_single_barrier` (the intermediate "manifest-only" relaxation is gone).
pub(crate) fn block_wal_only_sync() -> bool {
    block_wal_single_barrier()
}

/// The single-barrier default also defers the per-write data-block fdatasync -- the last non-WAL
/// synchronous barrier. This is safe ONLY because the default also switches recovery to base-only
/// replay: reload trusts only the durable dump checkpoint (whose `flush_shard_index` fsyncs every
/// block BEFORE advancing the watermark) and re-derives every post-watermark block by replaying the
/// WAL tail exactly once. A block that was written but never fsync'd is therefore rebuilt from its
/// WAL command, never left as a dangling reference. The deferred block still becomes durable at the
/// next dump (`sync_durable` fsyncs the active slab; a rolled slab is fsync'd at roll). Restored to
/// a synchronous per-write data-block fdatasync (with delta-fold recovery) only under the
/// TS_WAL_LEGACY_RECOVERY escape hatch.
pub(crate) fn block_wal_single_barrier() -> bool {
    // One reader for the hatch, in `engine`. This parsed it itself, as did index_log, and the
    // three barriers they gate have to move together -- a copy that drifted would leave one of
    // them on the legacy path and the others on the default.
    !crate::engine::wal_legacy_recovery()
}

/// Slabs are neither preallocated nor recycled, and both are deliberate.
///
/// The log does preallocate, and it measured **2.16x** cheaper per append for doing so
/// (1131 us against 2444, ranges [1042-1285] and [2442-2565], six interleaved runs). So the same
/// treatment here looks obviously worth having. It is not, and the reason is the barrier rate
/// rather than anything about files.
///
/// That win comes entirely from not persisting a new file size on every barrier. Measured across
/// group sizes, it is 65.5% at one barrier per record, 42.7% at eight, and **gone by sixty-four**:
/// with no barrier, growing a file is page-cache work and costs nothing worth reclaiming.
///
/// This path has no barrier per write. `defer_data_sync` is
/// `bulk_relaxed_durability() || block_wal_single_barrier()`, and the second is true unless legacy
/// recovery is turned back on -- so by default the per-write block fdatasync is already deferred
/// (see the note on `block_wal_only_sync`). Preallocating would remove a cost that is not being
/// paid.
///
/// Recycling a slab rather than creating and unlinking one is the same story from the other end.
/// What it saves is the create and the unlink -- and slabs are large, so that turnover is rare
/// against the writes going through them. Reusing already-allocated blocks is the other half of the
/// preallocation argument, and it lapses for the same reason.
///
/// What WOULD change the answer: making block writes synchronous again (turning
/// `TS_WAL_LEGACY_RECOVERY` on, or anything else that stops deferring that fdatasync). Then this
/// path starts paying per barrier for a file that grows per write, and both are worth revisiting
/// together -- with the group-size table above as the guide to how much is there.
impl catalog_publication::CatalogGuard<'_> {
    fn reserve_checkpoint_slab_ids(
        &mut self,
        count: u64,
    ) -> Result<std::ops::RangeInclusive<u64>, BlockStoreError> {
        self.check_owned_recovery()?;
        let highest = self.owned_highest_id
            .max(self.block_slab_id)
            .max(self.namespace.highwater.unwrap_or(0))
            .max(self.slabs.last_key_value().map_or(0, |(id, _)| *id));
        let end = highest.checked_add(count)
            .filter(|&id| count != 0 && id <= MAX_ADDRESSABLE_BLOCK_SLAB_ID)
            .ok_or(BlockAddressOutOfRange {
                block_slab_id: highest.saturating_add(count),
                offset: 0,
                block_id: None,
            })?;
        // A post-rename sync failure has an uncertain on-disk outcome. Keep the
        // larger bound in memory even when the caller receives an error.
        self.owned_highest_id = end;
        let root = self.root.clone();
        let cursor = self.block_slab_id;
        self.unlocked(|| {
            crate::served_storage::create_dir_all(&root)?;
            Ok(slab_restore_bindings::persist_restore_watermark(&root, end, cursor)?)
        })?;
        Ok(highest + 1..=end)
    }

}

fn roll_slab_inner(
    inner: &mut catalog_publication::CatalogGuard<'_>,
    retired: &mut Vec<Arc<slab_record::SlabRecord>>,
) -> Result<BlockStoreRollReport, BlockStoreError> {
    inner.check_owned_recovery()?;
    let root = inner.root.clone();
    let previous_file = inner.active_append_file.take();
    let previous_block_slab_id = inner.block_slab_id;
    let durable = inner.store().read_view.slab_log.clone();
    // The outgoing slab may hold relaxed (un-fsynced) bulk appends; make them
    // durable before we seal and stop writing to it.
    let next_from_disk = inner.unlocked(|| {
        drop(previous_file);
        if let Some(backend) = durable.as_ref() {
            // A slab log: commit the outgoing log; there is no directory to list for the next id.
            backend.sync(previous_block_slab_id)?;
            return Ok(0);
        }
        crate::served_storage::create_dir_all(&root)?;
        let prev_path = slab_path_of(&root, None, previous_block_slab_id);
        match crate::served_storage::open_append_existing(&prev_path) {
            Ok(prev) => {
            crate::durability_metrics::record_barrier("block_store_slab_roll_prev");
                prev.sync_data()?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        Ok(slab_ids_at(&root)?.into_iter().max().map_or(0, |id| id.saturating_add(1)))
    })?;
    inner.root_created = true;
    let next_from_current = inner.block_slab_id.saturating_add(1);
    let next = next_from_current
        .max(next_from_disk)
        .max(inner.namespace.highwater.map_or(0, |high| high.saturating_add(1)))
        .max(inner.owned_highest_id.saturating_add(1));
    // Never an id already issued: see the same assert in `roll_owned_writer`.
    assert!(
        next > previous_block_slab_id
            && next > inner.owned_highest_id
            && inner.namespace.highwater.map_or(true, |high| next > high),
        "slab id {next} would reuse an id already issued"
    );
    let previous_owned_highest = inner.owned_highest_id;
    inner.owned_highest_id = next;
    set_slab_state(&mut inner.slabs, next, BlockStoreSlabState::Active);
    let provisional = inner.slabs.writer_lease(next).expect("reserved legacy slab lease");
    let store = inner.store();
    if let Some(backend) = durable.as_ref() {
        // No slab file and no namespace root for a log: the backend learns the id, and the rows
        // are filled in below, since no namespace commit writes them.
        backend.adopt([next]);
    } else {
        let created = inner.unlocked(|| Ok(store.create_legacy_root(next)))?;
        if created.is_err() { set_slab_state(&mut inner.slabs, next, BlockStoreSlabState::Sealed); }
        created?;
    }
    drop(provisional);
    inner.block_slab_id = next;
    inner.write_offset = 0;
    if inner.owned_highest_id == next {
        inner.owned_highest_id = previous_owned_highest;
    }
    // The namespace commit inside `create_legacy_root` already sealed the previous slab and
    // recorded the new one in the manifest it wrote. Rewriting either row here would leave the
    // catalog ahead of disk: only rows the commit did not write are filled in.
    let transition_unix_ms = now_unix_ms();
    if let Some(mut previous) = inner.slabs.get_mut(&previous_block_slab_id) {
        if previous.state != BlockStoreSlabState::Sealed {
            previous.state = BlockStoreSlabState::Sealed;
            previous.updated_unix_ms = Some(transition_unix_ms);
        }
    }
    let new_slab = BlockStoreSlabDescriptor {
        stored_slab_id: inner.block_slab_id,
        block_slab_id: inner.block_slab_id,
        owner_shard_id: None,
        state: BlockStoreSlabState::Active,
        physical_bytes: 0,
        logical_bytes: 0,
        created_unix_ms: Some(transition_unix_ms),
        updated_unix_ms: Some(transition_unix_ms),
        first_block_id: None,
        last_block_id: None,
        readable_prefix_physical_bytes: 0,
        verified_source_mtime_unix_ms: None,
        has_corruption: false,
        first_error_offset: None,
        first_error: None,
    };
    let block_slab_id = inner.block_slab_id;
    if inner.slabs.get(&block_slab_id).is_none() {
        inner.slabs.insert(block_slab_id, new_slab, retired);
    }
    if durable.is_some() {
        inner.persist_slab_manifest_counted()?;
    }
    Ok(BlockStoreRollReport {
        previous_block_slab_id,
        new_block_slab_id: inner.block_slab_id,
    })
}

fn slab_lifecycle_states(summary: &BlockStoreSlabSummary) -> Vec<String> {
    let mut states = Vec::new();
    if summary.active_slabs > 0 {
        states.push("active".to_string());
    }
    if summary.sealed_slabs > 0 {
        states.push("sealed".to_string());
    }
    if summary.delayed_destroy_slabs > 0 {
        states.push("delayed_destroy".to_string());
    }
    if summary.purged_slabs > 0 {
        states.push("purged".to_string());
    }
    states
}

fn compute_slab_usage(
    slabs: &impl SlabView,
) -> Vec<BlockStoreSlabUsage> {
    #[derive(Debug, Clone)]
    struct SlabUsageAcc {
        usage: BlockStoreSlabUsage,
    }

    fn merged_slab_state(
        left: BlockStoreSlabState,
        right: BlockStoreSlabState,
    ) -> BlockStoreSlabState {
        use BlockStoreSlabState::*;
        match (left, right) {
            (Active, _) | (_, Active) => Active,
            (Sealed, _) | (_, Sealed) => Sealed,
            (DelayedDestroy, _) | (_, DelayedDestroy) => DelayedDestroy,
            (Purged, Purged) => Purged,
        }
    }

    let mut usage_by_slab = BTreeMap::<u64, SlabUsageAcc>::new();
    slabs.visit_descriptors(&mut |slab| {
        let (live, reclaimable, purged) = match slab.state {
            BlockStoreSlabState::Active | BlockStoreSlabState::Sealed => {
                (slab.physical_bytes, 0, 0)
            }
            BlockStoreSlabState::DelayedDestroy => (0, slab.physical_bytes, 0),
            BlockStoreSlabState::Purged => (0, 0, slab.physical_bytes),
        };
        let entry = usage_by_slab
            .entry(slab.stored_slab_id)
            .or_insert_with(|| SlabUsageAcc {
                usage: BlockStoreSlabUsage {
                    stored_slab_id: slab.stored_slab_id,
                    block_slab_id: slab.block_slab_id,
                    storage_slab_id: slab.stored_slab_id,
                    stream_slab_id: slab.block_slab_id,
                    state: slab.state,
                    used_bytes: 0,
                    live_bytes: 0,
                    reclaimable_bytes: 0,
                    purged_bytes: 0,
                    block_store_used_bytes: 0,
                    live_block_store_used_bytes: 0,
                    reclaimable_block_store_used_bytes: 0,
                    purged_block_store_used_bytes: 0,
                    first_block_id: None,
                    last_block_id: None,
                },
            });
        let usage = &mut entry.usage;
        usage.block_slab_id = usage.block_slab_id.min(slab.block_slab_id);
        usage.stream_slab_id = usage.stream_slab_id.min(slab.block_slab_id);
        usage.state = merged_slab_state(usage.state, slab.state);
        usage.used_bytes = usage.used_bytes.saturating_add(slab.physical_bytes);
        usage.live_bytes = usage.live_bytes.saturating_add(live);
        usage.reclaimable_bytes = usage.reclaimable_bytes.saturating_add(reclaimable);
        usage.purged_bytes = usage.purged_bytes.saturating_add(purged);
        usage.block_store_used_bytes = usage
            .block_store_used_bytes
            .saturating_add(slab.physical_bytes);
        usage.live_block_store_used_bytes = usage.live_block_store_used_bytes.saturating_add(live);
        usage.reclaimable_block_store_used_bytes = usage
            .reclaimable_block_store_used_bytes
            .saturating_add(reclaimable);
        usage.purged_block_store_used_bytes =
            usage.purged_block_store_used_bytes.saturating_add(purged);
        usage.first_block_id = match (usage.first_block_id, slab.first_block_id) {
            (Some(left), Some(right)) => Some(left.min(right)),
            (None, right) => right,
            (left, None) => left,
        };
        usage.last_block_id = match (usage.last_block_id, slab.last_block_id) {
            (Some(left), Some(right)) => Some(left.max(right)),
            (None, right) => right,
            (left, None) => left,
        };
    });
    usage_by_slab.into_values().map(|acc| acc.usage).collect()
}

/// The last count of each slab file, keyed by the store's root and the slab id, and valid while the
/// file's length and modification time are the ones it was counted at.
type SlabCountSignature = (usize, u64, u64, std::time::SystemTime);
type SlabCountMemo = std::collections::HashMap<(PathBuf, u64), (SlabCountSignature, u64, u64)>;

fn slab_count_memo() -> &'static Mutex<SlabCountMemo> {
    static MEMO: std::sync::OnceLock<Mutex<SlabCountMemo>> = std::sync::OnceLock::new();
    MEMO.get_or_init(|| Mutex::new(SlabCountMemo::new()))
}

fn slab_count_memo_get(
    root: &PathBuf,
    block_slab_id: u64,
    signature: SlabCountSignature,
) -> Option<(u64, u64)> {
    let memo = slab_count_memo().lock().ok()?;
    memo.get(&(root.clone(), block_slab_id))
        .filter(|(held, _, _)| *held == signature)
        .map(|(_, physical_bytes, block_count)| (*physical_bytes, *block_count))
}

fn slab_count_memo_put(
    root: &PathBuf,
    block_slab_id: u64,
    signature: SlabCountSignature,
    physical_bytes: u64,
    block_count: u64,
) {
    if let Ok(mut memo) = slab_count_memo().lock() {
        // Bounded: a process that opens many roots (tests) must not grow this without limit.
        if memo.len() > 65_536 {
            memo.clear();
        }
        memo.insert((root.clone(), block_slab_id), (signature, physical_bytes, block_count));
    }
}

/// Forget the slabs of `root` that this listing did not see: they were destroyed.
fn slab_count_memo_retain(root: &PathBuf, seen: &BTreeSet<u64>) {
    if let Ok(mut memo) = slab_count_memo().lock() {
        memo.retain(|(memo_root, block_slab_id), _| memo_root != root || seen.contains(block_slab_id));
    }
}

#[cfg(test)]
thread_local! {
    /// Slab files `slab_block_counts` read in full on this thread.
    pub(crate) static SLAB_COUNT_FULL_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

impl Default for BlockStore {
    fn default() -> Self {
        let scratch = crate::scratch::owned_scratch_dir("blocks");
        let store = Self::new(scratch.path());
        store
            .inner
            .lock()
            .expect("block store lock poisoned")
            .scratch = Some(scratch);
        store
    }
}

#[cfg(test)]
mod address_size_tests {
    use std::fs::{self, File};
    use super::*;

    /// The shape this replaced, declared here so the comparison is measured rather than argued.
    /// Rust has no spare bit pattern in a `u64` to mean "absent", so each `Option` pays a whole
    /// extra word for its tag; five of them is the cost being removed.
    #[allow(dead_code)]
    struct OptionalShape {
        block_slab_id: u64,
        offset: u64,
        length: u64,
        block_id: Option<u64>,
        object_id: Option<u64>,
        routing_bucket: Option<u32>,
        stored_slab_id: Option<u64>,
        sha256: Option<[u8; 32]>,
    }

    /// THE SUBJECT IS THE HOLDER, because the holder is what replaced this shape.
    ///
    /// `OptionalShape` spells a length, a block id and an object id beside the two address halves,
    /// so the structure it is being compared against is the one that still carries those -- which
    /// is [`ElementEntry`], not the one-word [`BlockAddress`]. Comparing the word against it would
    /// be a true assertion about the wrong pair.
    #[test]
    fn address_is_smaller_than_the_optional_shape() {
        let packed = std::mem::size_of::<ElementEntry>();
        let optional = std::mem::size_of::<OptionalShape>();
        assert!(
            packed < optional,
            "packing should shrink the address: {packed} vs {optional}"
        );
        // Guards the win rather than merely observing it: every block in the index holds one of
        // these for the life of the shard, so a regression here is a per-block regression.
        assert!(packed <= 104, "address grew to {packed} bytes");
    }

    /// Sum the widths and the slack of a laid-out struct, INDEPENDENTLY of the rows it audits.
    ///
    /// Takes the measured `(name, offset, width)` of every field and the struct's own `size_of`,
    /// and answers `(covered, padding)`, where `padding` is `total - covered`.
    ///
    /// THE OBVIOUS CROSS-CHECK IS A TAUTOLOGY, AND IS NOT HERE. It is tempting to also walk the
    /// slack between the sorted fields, add the tail, and assert that it equals `total - covered`
    /// -- "the padding from the two ends must agree with the holes I walked". This module carried
    /// exactly that, and a mutation run killed it: the walked slack is
    /// `sum(holes) + tail`, which telescopes to `total - sum(widths)`, which IS `total - covered`.
    /// The two are the same quantity written twice, so the assertion held for every input,
    /// including one with a field deliberately left off the list. An assertion that cannot fail
    /// reads as a second opinion and is not one.
    ///
    /// WHAT ACTUALLY DETECTS A MISSING FIELD is the alignment invariant. A struct whose fields
    /// are packed and then rounded cannot have `align` or more bytes of padding -- if it did, the
    /// rounding would have landed a step lower. Padding at or above the alignment therefore means
    /// the listed fields do not add up to the payload, whichever end the missing one is at. Both
    /// planted controls below -- one omitting the LAST field, one omitting a MIDDLE field -- are
    /// caught by this and only this.
    fn account(
        fields: &[(&'static str, usize, usize)],
        total: usize,
        align: usize,
    ) -> (usize, usize) {
        let mut sorted = fields.to_vec();
        sorted.sort_by_key(|(_, offset, _)| *offset);
        let mut covered = 0usize;
        let mut cursor = 0usize;
        for (name, offset, width) in &sorted {
            // Overlap is a different defect from omission, and this one IS independent: two
            // fields claiming the same byte cannot be seen in any total.
            assert!(
                *offset >= cursor,
                "field {name} at {offset} overlaps the field before it (ends at {cursor})"
            );
            covered += width;
            cursor = offset + width;
        }
        let residual = total - covered;
        assert!(
            residual < align,
            "{residual} bytes of padding in a {align}-aligned {total}-byte struct: a packed \
             layout rounded up cannot leave a whole alignment step, so a field is missing from \
             the list -- most likely the last one, where the two sums above agree with each other"
        );
        (covered, residual)
    }

    /// EVERY ONE OF THE TWENTY-FOUR BYTES, MEASURED RATHER THAN ASSUMED.
    ///
    /// The layout is `repr(Rust)`, so the compiler is free to reorder: nothing here assumes a
    /// declaration order. Each offset is measured with `offset_of!` and the padding falls out of
    /// the slack between them.
    ///
    /// WIDTH VERSUS ALIGNMENT, WHICH IS THE WHOLE POINT, AND THE PART THAT USED TO BE OVERSTATED.
    /// The payload is 23 bytes inside a 24-byte, 8-aligned struct, so there is exactly 1 byte of
    /// slack. Every field shares one eight-aligned group, which means NO SINGLE-FIELD NARROWING IS
    /// WORTH ANYTHING -- and that is still true at 24, not just at 32: halve any field here and the
    /// payload lands between 17 and 22, all of which round back to 24. The loop at the bottom
    /// asserts exactly that over the MEASURED payload rather than restating it.
    ///
    /// WHAT THAT DOES NOT SAY is that no narrowing can pay. It says no narrowing of ONE field can.
    /// Two of them together shed a whole eight bytes between them and cross the step exactly as
    /// shedding an eight-byte field does. That happened twice here. 40 -> 32 was `block_slab_id`
    /// and `offset`, 8 bytes each, becoming two halves of one word. 32 -> 24 is `routing_bucket`
    /// LEAVING (worth zero alone: 29 - 4 = 25, which rounds back to 32) beside `block_id` going
    /// from 32 bits to 16 (worth zero alone: 29 - 2 = 27, also back to 32). Both counterfactuals
    /// are asserted below, because the record of what each was worth in isolation is the whole
    /// reason the pair was available to take.
    ///
    /// PROVEN RANGES, not assumed ones. `length` is 32 bits and `block_id` is 16 because the
    /// encoder REFUSES anything wider -- `encode_block_record` errors above
    /// `BLOCK_RECORD_LENGTH_MASK` and above `u16::MAX` respectively. `length` SATURATES, because
    /// `u32::MAX` is four times the largest length that can reach it and so reads as broken;
    /// `block_id` is CHECKED, because `u16::MAX` IS the largest block id that can reach it and a
    /// saturated one would name a real block. `object_id` is a full FNV-1a hash and uses its range:
    /// measured at 18,403,644,112,878,577,117 on a seeded shard, which needs all 64 bits -- and it
    /// is the only field between this structure and 16 bytes. `address` is two 32-bit halves whose
    /// bounds are the capped slab target and the reserved sentinel ids -- see
    /// [`make_block_address_word`].
    ///
    /// `routing_bucket` used to be listed here at 4 bytes, measured at 4,294,692,422 -- all 32
    /// bits, under the whole-keyspace routing range. It is not a field any more: a block's bucket is
    /// `block_routing_bucket(object_key, ..)` over the range the store is stamped with, so the
    /// container a block is read through answers it. See the note on [`BlockAddress`].
    #[test]
    fn every_byte_of_an_address_and_of_the_holder_that_carries_it_is_accounted_for() {
        use std::mem::{align_of, offset_of, size_of};

        // THE WORD FIRST, and it is the whole structure: one field, no slack to account for.
        let word_total = size_of::<BlockAddress>();
        let word_fields: Vec<(&'static str, usize, usize)> =
            vec![("address", offset_of!(BlockAddress, address), size_of::<u64>())];
        let (word_covered, word_padding) =
            account(&word_fields, word_total, align_of::<BlockAddress>());
        println!("--- BlockAddress, {word_total} bytes, align {} ---", align_of::<BlockAddress>());
        println!("  field bytes {word_covered}, padding {word_padding}");
        assert_eq!(word_covered, 8, "one 64-bit word: the slab in the high half, the offset in the low");
        assert_eq!(
            word_padding, 0,
            "a single eight-byte field in an eight-aligned struct leaves no slack to reclaim, which is why there is no narrowing left to try here"
        );
        assert_eq!(word_total, 8);

        // AND THEN THE HOLDER, which is where the other three fields went. The accounting below is
        // the one that used to be spelled over the address, because these are the same four fields
        // -- they are simply in two structures now instead of one.
        let total = size_of::<ElementEntry>();
        let fields: Vec<(&'static str, usize, usize)> = vec![
            ("address", offset_of!(ElementEntry, address), size_of::<BlockAddress>()),
            ("length", offset_of!(ElementEntry, length), size_of::<u32>()),
            ("block_id", offset_of!(ElementEntry, block_id), size_of::<u16>()),
            ("present", offset_of!(ElementEntry, present), size_of::<u16>()),
        ];

        let (covered, padding) = account(&fields, total, align_of::<ElementEntry>());

        // THE RELOCATION, ASSERTED RATHER THAN ARGUED, and this is the assertion the whole change
        // turns on. The word shed seven bytes of sibling; the holder took exactly those seven and
        // rounded to the same sixteen the word used to occupy while it held them. Nothing was
        // saved -- the bytes moved.
        // EIGHT NOW, NOT SEVEN, AND THE MESSAGE BELOW ALREADY SAID SO. The flag word widened to
        // a `u16` when the entry's holder began borrowing its high byte: 4 + 2 + 2 = 8. The
        // literal was the only part of this assertion that did not follow, which is the whole
        // argument for stating a sum in its message -- the message was right and checkable
        // against the number beside it.
        //
        // AND THE WIDENING WAS FREE. The siblings were 4 + 2 + 1 = 7 inside an eight-byte
        // rounding, so the second presence byte was already paid for.
        assert_eq!(
            covered - word_total,
            8,
            "the siblings are the length (4), the block id (2) and the flag word (2)"
        );
        assert_eq!(
            (word_total + 7).div_ceil(8) * 8,
            total,
            "the word as an eight-aligned group plus those seven as the tail IS the holder width"
        );
        assert_eq!(
            total, 16,
            "and sixteen is what the address cost on its own before the three moved out, so this is a relocation and not a saving -- see `engine::tests::address_footprint::the_priced_shapes_for_an_address_and_its_siblings` for the same zero measured at every holder in the engine"
        );

        let mut sorted = fields.clone();
        sorted.sort_by_key(|(_, offset, _)| *offset);
        let mut cursor = 0usize;
        println!("--- ElementEntry, {total} bytes, align {} ---", align_of::<ElementEntry>());
        for (name, offset, width) in &sorted {
            let before = offset - cursor;
            println!("  +{offset:>2}  {name:<14} width {width}  padding before {before}");
            cursor = offset + width;
        }
        println!("  tail padding {}", total - cursor);
        println!("  field bytes {covered}, padding {padding}, total {total}");

        assert_eq!(covered, 16, "the payload is 16 bytes of field");
        // ZERO PADDING NOW, AND THIS IS THE DIRECT EVIDENCE THAT WIDENING THE FLAG WORD WAS FREE.
        //
        // The payload was 8 + 4 + 2 + 1 = 15 bytes of field with ONE byte of alignment padding
        // behind it. Widening the presence byte to a presence WORD spent exactly that byte: the
        // payload is 16 of field with NONE left, and `total` did not move. So the second byte of
        // flags -- the eight bits the entry's holder borrows for its spelling and its two flags --
        // cost nothing at all, which is the claim the packing rests on, asserted here rather than
        // argued in prose.
        //
        // AND THERE IS NOTHING LEFT TO SPEND. A further field on this structure now costs a whole
        // eight-byte word, which is the same floor the entry above it hit for the same reason.
        assert_eq!(padding, 0, "and none of alignment: the presence word spent the last byte");
        assert_eq!(covered + padding, total);
        assert_eq!(total, 16);
        assert_eq!(align_of::<ElementEntry>(), 8);

        // The reconstruction, not the total: the eight-aligned group plus the rounded tail.
        let eight_aligned: usize = 1 * 8;
        let tail: usize = 4 + 2 + 2;
        assert_eq!(eight_aligned + tail.div_ceil(8) * 8, total);

        // AND THIS STEP DID PAY ON ITS OWN, which is the one thing the per-field rule above never
        // said. `object_id` was a WHOLE eight-byte field in the eight-aligned group, so the group
        // went 16 -> 8 while the tail stayed 7 and rounded to 8: the payload 23 -> 15 and the width
        // 24 -> 16. Stated over the measured payload so it cannot drift.
        // TWENTY-FOUR, NOT TWENTY-THREE, AND THE EXTRA BYTE IS THE WIDENED FLAG WORD.
        //
        // The payload was 15 bytes of field when the presence was a BYTE, so before the object id
        // left it was 23. The presence is a WORD now -- the holder borrows its high eight bits --
        // which took the payload to 16 and this baseline to 24. The STEP is unchanged at 8: a
        // whole eight-byte field leaving the eight-aligned group. Only the base moved, and it
        // moved for a different change.
        assert_eq!(
            covered + 8,
            24,
            "the payload was 23 bytes before the object id left; it is {covered} now, so the step \
             this change claims is not the step it took"
        );
        assert_eq!(
            (covered + 8).div_ceil(8) * 8,
            24,
            "and 23 bytes of payload rounded to 24, which is the width this shed from"
        );

        // EACH HALF OF THE PAIR, ON ITS OWN, IS WORTH ZERO -- asserted, because that is the claim
        // this entry exists to correct and a reader who only sees 24 cannot tell which half paid.
        assert_eq!(
            (29_usize - 4).div_ceil(8) * 8,
            32,
            "shedding the 4-byte routing bucket alone leaves a payload of 25, which rounds back to \
             32: worth nothing on its own"
        );
        assert_eq!(
            (29_usize - 2).div_ceil(8) * 8,
            32,
            "narrowing the block id from 32 bits to 16 alone leaves a payload of 27, which rounds \
             back to 32: worth nothing on its own"
        );

        // AND WHAT PUTTING AN OBJECT ID BACK WOULD COST, which is why 16 is the floor for as long
        // as an id of any width would have to live here. The payload is 15, so an id at ONE byte
        // would still fit inside 16 and at TWO would push to 24 -- the same arithmetic that made a
        // per-bucket ordinal worth nothing unless it fitted in 255 objects. Kept as the record of
        // what this width is the floor OF, now measured from the shed payload rather than towards
        // it.
        assert_eq!(covered, 16, "8 address + 4 length + 2 block id + 2 flag word");
        // THE CONCLUSION HAS INVERTED: NOT EVEN AN 8-BIT ID FITS NOW.
        //
        // The paragraph above reasons from a 15-byte payload: an id at ONE byte fits inside 16
        // and at TWO pushes to 24. The payload is 16 -- the presence byte became a WORD and spent
        // the spare byte -- so an id of ANY width pushes to 24. 16 is still the floor, but it is
        // now a floor with nothing above it rather than one with a byte of room.
        //
        // This is the same consumption the entry above it records: the packing collected the
        // rounding waste once, and what it cost is every cheap future addition.
        assert_eq!(
            (covered + 1).div_ceil(8) * 8,
            24,
            "an 8-bit object id would still fit inside 16"
        );
        assert_eq!(
            (covered + 2).div_ceil(8) * 8,
            24,
            "a 16-bit object id would not: 17 rounds up to 24"
        );

        // A NARROWING THAT DOES NOT CROSS THE STEP IS WORTH ZERO. Stated as arithmetic over the
        // measured payload rather than as prose, so it cannot quietly stop being true.
        for (name, _, width) in &fields {
            if *width < 2 {
                continue;
            }
            let halved = covered - width / 2;
            assert_eq!(
                halved.div_ceil(8) * 8,
                total,
                "halving {name} ({width} -> {}) changed the rounded width, which the accounting \
                 above says is impossible",
                width / 2
            );
        }
        // The loop above is only worth having if it actually ran over every field: a `fields` list
        // that lost its wide entries would make it vacuous, and this change removed one.
        assert_eq!(
            // FOUR NOW, AND THE FOURTH IS THE FLAG WORD ITSELF. The filter takes fields of two
            // bytes or more, and the presence byte became a presence WORD when the holder began
            // borrowing its high eight bits -- so it joined the population the one-field rule is
            // asserted over. The rule is unchanged; its denominator grew by the very change that
            // widened the word.
            fields.iter().filter(|(_, _, width)| *width >= 2).count(),
            4,
            "denominator: address, length and block_id are the three fields the one-field rule is \
             asserted over -- it was four while `object_id` was one of them"
        );
    }

    /// The residual instrument must FAIL on a shape it should fail on.
    ///
    /// `account` reports padding from the two ends and cross-checks it against the slack it walked.
    /// Plant a field and leave it off the list: the two must disagree. Without this the residual
    /// could be the sum of its own rows and would report zero for anything.
    #[test]
    #[should_panic(expected = "a field is missing from the list")]
    fn the_accounting_notices_a_field_left_off_the_list() {
        use std::mem::{offset_of, size_of};

        #[repr(C)]
        struct Planted {
            a: u64,
            b: u64,
            planted: u64,
        }

        // `planted` is deliberately omitted, which is the defect this control plants. It is the
        // LAST field, which is the case the residual-against-walked-slack check alone cannot see
        // -- so this control is also the one that proves the alignment check earns its place.
        let fields: Vec<(&'static str, usize, usize)> = vec![
            ("a", offset_of!(Planted, a), size_of::<u64>()),
            ("b", offset_of!(Planted, b), size_of::<u64>()),
        ];
        account(&fields, size_of::<Planted>(), std::mem::align_of::<Planted>());
    }

    /// And the MIDDLE case, which the other check is the one to catch.
    ///
    /// Two controls rather than one, because the two assertions inside `account` fire on
    /// different defects and a single plant would leave one of them unproven.
    #[test]
    #[should_panic(expected = "a field is missing from the list")]
    fn the_accounting_notices_a_field_left_out_of_the_middle() {
        use std::mem::{offset_of, size_of};

        #[repr(C)]
        struct Planted {
            a: u64,
            planted: u64,
            z: u64,
        }

        let fields: Vec<(&'static str, usize, usize)> = vec![
            ("a", offset_of!(Planted, a), size_of::<u64>()),
            ("z", offset_of!(Planted, z), size_of::<u64>()),
        ];
        account(&fields, size_of::<Planted>(), std::mem::align_of::<Planted>());
    }

    /// And it must PASS on the same shape once the planted field is listed -- otherwise the
    /// control above would pass for any reason at all.
    #[test]
    fn the_accounting_balances_once_the_planted_field_is_listed() {
        use std::mem::{offset_of, size_of};

        #[repr(C)]
        struct Planted {
            a: u64,
            b: u64,
            planted: u64,
        }

        let fields: Vec<(&'static str, usize, usize)> = vec![
            ("a", offset_of!(Planted, a), size_of::<u64>()),
            ("b", offset_of!(Planted, b), size_of::<u64>()),
            ("planted", offset_of!(Planted, planted), size_of::<u64>()),
        ];
        let (covered, padding) =
            account(&fields, size_of::<Planted>(), std::mem::align_of::<Planted>());
        assert_eq!(covered, 24);
        assert_eq!(padding, 0);
    }

    /// A presence bit is not the same as a zero value. `0` is a legitimate OBJECT ID -- an
    /// FNV-1a hash can land on it -- so "zero means absent" would erase real values, and this is
    /// why the byte exists instead of a sentinel.
    ///
    /// THE EXAMPLE USED TO BE THE ROUTING BUCKET, whose zero is the first bucket of the whole
    /// keyspace. It is not a field any more, so the pair below is spelled over `object_id`: the
    /// claim was never about which field, it was about a zero being a value.
    ///
    /// The grouping id was a second example here and is no longer one: it is the slab's own id, so
    /// it is always known, never absent, and needs no bit.
    ///
    /// `generation` was a THIRD, and is no longer one either -- for a different reason. It is not
    /// that its zero is always absent, but that it no longer has a presence of its own to
    /// distinguish: it is `block_id.or(object_id)`, so a zero generation is present exactly when
    /// a zero `block_id` is, and that is what the second pair below states.
    #[test]
    fn zero_is_distinguishable_from_absent() {
        // THE OBJECT ID WAS THE OTHER HALF OF THIS AND IS GONE, so the pair is stated over the
        // identity that is still a field. A zero block id is a legitimate block id -- it is the
        // FIRST block of an object -- which is exactly why presence is a bit rather than a zero.
        let zero = ElementEntry::from_parts(1, 0, 0, Some(0), None);
        let absent = ElementEntry::from_parts(1, 0, 0, None, None);
        assert_eq!(zero.block_id(), Some(0));
        assert_eq!(absent.block_id(), None);
        assert_ne!(zero, absent);
        assert_eq!(zero.slab_id(), Some(1), "the slab id is derived, present either way");
        assert_eq!(absent.slab_id(), Some(1));

        // A zero generation is still distinguishable from an absent one -- through the block id it
        // is now derived from, which carries the presence bit that used to sit beside it.
        let zero_generation = ElementEntry::from_parts(1, 0, 0, Some(0), None);
        assert_eq!(zero_generation.generation(), Some(0));
        assert_eq!(absent.generation(), None);
        assert_ne!(zero_generation.generation(), absent.generation());
    }

    /// Clearing a value must clear its bit, or the next read reports a stale one as present.
    #[test]
    fn setters_track_presence_both_ways() {
        let mut address =
            ElementEntry::from_parts(1, 0, 0, Some(7), None);
        assert_eq!(address.block_id(), Some(7));
        address.set_block_id(None);
        assert_eq!(address.block_id(), None);
        address.set_block_id(Some(9));
        assert_eq!(address.block_id(), Some(9));
        // The second setter is `set_length`, since `set_object_id` went with the field. The claim
        // being tested is that one setter does not disturb another's presence bit, and it needs two
        // setters to mean anything.
        address.set_length(3);
        assert_eq!(address.length(), 3);
        assert_eq!(address.block_id(), Some(9), "one setter disturbed another");
    }

    /// The packing is an in-memory concern, and the field names are a wire concern: an address
    /// writes the short names and still reads the long ones an older index was written with.
    ///
    /// Both halves matter and they pull in opposite directions. Writing the long names again would
    /// undo the saving that shortening them bought -- fifteen characters to label an integer, once
    /// per index item forever. Failing to read them would make every index already on disk
    /// unresolvable, and the blocks it points at unreachable.
    #[test]
    fn wire_form_survives_the_packing() {
        let address = ElementEntry::from_parts(
            5,
            64,
            128,
            Some(1),
            Some(2),
        );
        let json = serde_json::to_value(&address).unwrap();
        // What is written now: the short names, and nothing else.
        // ONE WORD, TWO NUMBERS: slab 5 in the high half, offset 64 in the low half.
        assert_eq!(
            json["a"],
            make_block_address_word(5, 64),
            "the packed address word"
        );
        assert!(
            json.get("ps").is_none() && json.get("o").is_none(),
            "the split slab id and offset must not be written any more"
        );
        assert_eq!(json["l"], 128, "the length");
        // THE SLOT IS GONE, NOT WRITTEN EMPTY -- and this is asserted through `get` rather than
        // through indexing, because `json["rs"]` answers `Value::Null` for a key that is ABSENT
        // just as loudly as for one written null. The old form of this assertion was
        // `assert_eq!(json["rs"], Value::Null)`, which keeps passing after the slot is retired and
        // passes for the opposite reason. `get` can tell the two apart; indexing cannot.
        assert!(
            json.get("rs").is_none(),
            "the routing-bucket slot is retired: it must be absent, not written null"
        );
        assert!(
            json.get("h").is_none(),
            "the digest slot is retired: it must be absent, not written null"
        );
        assert!(
            json.get("b").is_none(),
            "the slab id is derived rather than written"
        );
        for long in ["page_segment_id", "offset", "routing_slot", "band_id", "object_id", "generation"] {
            assert!(
                json.get(long).is_none(),
                "{long} is a retired spelling, not something to write"
            );
        }
        assert!(json.get("present").is_none(), "presence bits must not reach the wire");

        let round_tripped: ElementEntry = serde_json::from_value(json).unwrap();
        assert_eq!(round_tripped, address, "an address written now must read back identical");
        // The old long names are NOT read. An address spelled with them has no `l`, which is
        // required, so it is refused rather than loaded as some other address.
        let long_form = serde_json::json!({
            "a": (5_u64 << 32) | 64_u64,
            "length": 128_u64,
            "page_id": 1_u64,
            "object_id": 2_u64,
            "generation": 1_u64,
            "band_id": 0_u64,
        });
        assert!(
            serde_json::from_value::<ElementEntry>(long_form).is_err(),
            "an address spelled with the retired long names was read"
        );
    }

    /// THE STORED BYTES DO NOT MOVE. An address written now is written with `g`, exactly as
    /// before, and reads back as the same address.
    ///
    /// This is the round-trip control for the derivation: `generation` stopped being a field, but
    /// it did NOT stop being a key on the wire, so an index this binary writes is loadable by one
    /// that still has the field and vice versa -- as long as the value agrees, which is the whole
    /// content of the guard below.
    #[test]
    fn the_stored_shape_does_not_move_when_the_field_becomes_derived() {
        let address = ElementEntry::from_parts(5, 64, 128, Some(1), Some(2));
        let json = serde_json::to_value(&address).unwrap();
        assert_eq!(json["g"], 1, "the generation is still WRITTEN, and still under its own key");
        assert_eq!(json["pi"], 1, "and it is still the block id it is derived from");

        let bytes = serde_json::to_vec(&address).unwrap();
        let back: ElementEntry = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(back, address);
        let rewritten = serde_json::to_vec(&back).unwrap();
        assert_eq!(
            bytes, rewritten,
            "loading and rewriting must produce the SAME bytes, not merely an equal address"
        );

        // And the derived value is the one the persisted composite key is built from, which is
        // what makes the agreement load-bearing rather than cosmetic.
        assert_eq!(back.generation(), back.block_id());
    }

    /// A STORED GENERATION THAT DISAGREES IS REFUSED, AND REFUSED BEFORE THE DECODE COMPLETES.
    ///
    /// A stored VALUE that disagrees is refused. A stored ABSENCE is not a disagreement: it is an
    /// index written before the field existed, it has always answered `None`, and it still does.
    /// Both are driven here, because the difference between them is the whole design.
    #[test]
    fn an_index_whose_generation_disagrees_is_refused_loudly() {
        let wrong_value = serde_json::json!({
            "a": 21474836544_u64, "l": 128_u64,
            "pi": 4_u64, "oi": 2_u64, "rs": 3_u32, "g": 7_u64,
        });
        let err = serde_json::from_value::<ElementEntry>(wrong_value).unwrap_err();
        let text = err.to_string();
        assert!(
            text.contains("disagrees with block_id.or(object_id)"),
            "the refusal must say what disagreed, got: {text}"
        );
        assert!(text.contains("recompute every block handle"), "and why it matters, got: {text}");

        // THE ABSENT CASE, which must LOAD rather than be refused. This is the shape of an index
        // written before the generation existed: an identity, and no generation key at all. It
        // has always answered `None`, and if deriving handed it `Some(4)` instead, every key it
        // resolves through would move -- which is the same data loss the refusal above prevents,
        // arriving from the opposite direction.
        let absent_generation = serde_json::json!({
            "a": 21474836544_u64, "l": 128_u64,
            "pi": 4_u64, "oi": 2_u64, "rs": 3_u32,
        });
        let loaded: ElementEntry = serde_json::from_value(absent_generation)
            .expect("an index written before the generation existed must still load");
        assert_eq!(
            loaded.generation(),
            None,
            "an index that stored no generation must not acquire one on load"
        );
        assert_eq!(loaded.block_id(), Some(4), "and it keeps the identity it did store");

        // THE NEGATIVE CONTROL: the guard must accept the shape it is not guarding against, or it
        // would be refusing every index rather than the disagreeing ones.
        let agreeing = serde_json::json!({
            "a": 21474836544_u64, "l": 128_u64,
            "pi": 4_u64, "oi": 2_u64, "rs": 3_u32, "g": 4_u64,
        });
        let loaded: ElementEntry = serde_json::from_value(agreeing).unwrap();
        assert_eq!(loaded.generation(), Some(4));

        // And an address with NEITHER identity carries no generation, which is agreement, not
        // disagreement -- the band the guard must exclude.
        let neither = serde_json::json!({ "a": 21474836544_u64, "l": 128_u64 });
        let loaded: ElementEntry = serde_json::from_value(neither).unwrap();
        assert_eq!(loaded.generation(), None);
    }
}

#[cfg(test)]
#[path = "block_store/large_store_scale.rs"]
mod large_store_scale;
#[cfg(test)]
mod gc_scan_window;

#[cfg(test)]
#[path = "block_store/open_read_scale.rs"]
mod open_read_scale;

#[cfg(test)]
#[path = "block_store/restore_only_tests.rs"]
mod restore_only_tests;
#[cfg(test)]
#[path = "block_store/a_block_store_reaches_storage_through_served_storage_tests.rs"]
mod a_block_store_reaches_storage_through_served_storage_tests;
#[cfg(test)]
#[path = "block_store/an_empty_quarantine_waits_tests.rs"]
mod an_empty_quarantine_waits_tests;

#[cfg(test)]
mod tests {
    use std::fs::{self, File};

    #[test]
    fn compact_carried_address_agrees_with_wire_and_round_trips() {
        for block_id in [None, Some(0), Some(17), Some(u16::MAX as u64)] {
            let entry = super::ElementEntry::from_parts(7, 23, 4096, block_id, None);
            let compact = serde_json::to_value(entry.compact_carried_row()).unwrap();
            let encoded = rmp_serde::to_vec(&entry).unwrap();
            let wire: serde_json::Value = rmp_serde::from_slice(&encoded).unwrap();
            assert_eq!(compact, wire);
            let restored: super::ElementEntry = serde_json::from_value(compact.clone()).unwrap();
            assert_eq!(restored, entry);
            assert_eq!(restored.generation(), entry.generation());
            assert!(rmp_serde::to_vec(&compact).unwrap().len()
                < rmp_serde::to_vec(&serde_json::to_value(&entry).unwrap()).unwrap().len());
        }
    }

    /// The on-disk names, and the readers that have to agree with them.
    ///
    /// A rename that edits the BUILDERS and leaves the READERS behind produces a store the
    /// engine writes and then cannot find, and nothing goes red: a directory scan that
    /// matches nothing returns an empty list, not an error, so the store simply looks new.
    /// That is what PR #1333 did to two tests for six days. The builders are pinned to
    /// literal spellings here, and the quarantine parser is round-tripped against the
    /// builder, so moving one without the other fails.
    #[test]
    fn the_on_disk_names_are_the_ones_the_readers_parse() {
        use crate::block_store::paths::{
            delayed_destroy_dir, delayed_destroy_path, slab_manifest_path, slab_path,
        };
        use crate::block_store::slab_ids::{delayed_destroy_slab_id_from_name, slab_ids_at};

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();

        assert_eq!(
            slab_path(root, 7).file_name().unwrap(),
            "block_segment_00000000000000000007.seg"
        );
        assert_eq!(
            slab_manifest_path(root).file_name().unwrap(),
            "slab_manifest.pb"
        );
        assert_eq!(
            delayed_destroy_dir(root).file_name().unwrap(),
            ".block_segment_trash"
        );

        // The quarantine parser must read what the quarantine builder writes. Move one
        // without the other and this round trip stops resolving.
        let trashed = delayed_destroy_path(root, 3);
        assert_eq!(
            delayed_destroy_slab_id_from_name(trashed.file_name().unwrap()),
            Some(3),
            "the quarantine parser must read the name the builder writes: {trashed:?}"
        );

        // And the directory scan must find a real file written under the real name. A
        // NON-ZERO count, not merely an Ok: an empty scan is what a half-rename looks like.
        std::fs::write(slab_path(root, 0), b"x").unwrap();
        std::fs::write(slab_path(root, 1), b"y").unwrap();
        let found = slab_ids_at(root).unwrap();
        assert_eq!(
            found,
            vec![0, 1],
            "the slab scan must find the slabs the builder just wrote, under {}",
            root.display()
        );
    }

    /// NO TWO FIELDS OF ONE SERDE STRUCT MAY CLAIM THE SAME WIRE NAME.
    ///
    /// A field's wire names are its `rename` -- or its identifier, when it has none -- plus every
    /// `alias`. When two fields of one struct claim the same name the result is not a compile
    /// error and not a decode error:
    ///
    ///   * on DECODE serde resolves the name to the FIRST declaration, so the other field is
    ///     never populated from the wire. Every other value in the document lands, so the symptom
    ///     is one field that is always its `default` -- a zero in a report, or an empty map in an
    ///     index -- with nothing failing anywhere.
    ///   * on ENCODE, if both claim it as the emitted name, the key is written TWICE and which one
    ///     a reader keeps is the reader's business.
    ///
    /// THIS IS NOT HYPOTHETICAL AND IT IS WHY THIS GUARD EXISTS. Widening a reader by adding an
    /// alias is normally free, which is exactly what makes it easy to add one that a sibling field
    /// already emits: `StorageGcSnapshot` carried
    /// `rename = "stale_page_tombstones", alias = "stale_block_tombstones"` on one field while the
    /// field below it emitted `stale_block_tombstones` outright. The twin pair exists on purpose --
    /// one quantity published under both words -- so the alias was aimed at a name that was never
    /// a second spelling of that field at all.
    ///
    /// The denominators are asserted first, because a walk that found nothing would hold this
    /// vacuously.
    #[test]
    fn no_two_fields_of_one_struct_claim_one_wire_name() {
        fn attribute_value<'a>(attributes: &'a str, key: &str) -> Option<&'a str> {
            let after = attributes.split_once(key)?.1;
            after.split_once('"').map(|(value, _)| value)
        }
        fn attribute_values(attributes: &str, key: &str) -> Vec<String> {
            let mut found = Vec::new();
            let mut rest = attributes;
            while let Some((_, after)) = rest.split_once(key) {
                match after.split_once('"') {
                    Some((value, tail)) => {
                        found.push(value.to_string());
                        rest = tail;
                    }
                    None => break,
                }
            }
            found
        }
        fn field_name(line: &str) -> Option<String> {
            let line = line.trim();
            if !line.ends_with(',') {
                return None;
            }
            let (head, _) = line.split_once(':')?;
            let head = head.trim();
            let head = head.rsplit(' ').next().unwrap_or(head);
            if head.is_empty() || !head.starts_with(|c: char| c.is_ascii_lowercase() || c == '_') {
                return None;
            }
            if !head
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
            {
                return None;
            }
            Some(head.to_string())
        }

        let crates_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("the crate directory has a parent")
            .to_path_buf();
        let mut files = Vec::new();
        let mut pending_dirs = vec![crates_root];
        while let Some(path) = pending_dirs.pop() {
            let Ok(entries) = std::fs::read_dir(&path) else {
                continue;
            };
            for entry in entries.flatten() {
                let entry_path = entry.path();
                if entry_path.is_dir() {
                    if entry_path.file_name().and_then(|n| n.to_str()) == Some("target") {
                        continue;
                    }
                    pending_dirs.push(entry_path);
                } else if entry_path.extension().and_then(|e| e.to_str()) == Some("rs") {
                    files.push(entry_path);
                }
            }
        }

        let mut structs_walked = 0_usize;
        let mut fields_walked = 0_usize;
        let mut collisions: Vec<String> = Vec::new();

        for file in &files {
            let Ok(text) = std::fs::read_to_string(file) else {
                continue;
            };
            let lines: Vec<&str> = text.lines().collect();
            let mut index = 0_usize;
            while index < lines.len() {
                let header = lines[index].trim();
                let is_struct = header.ends_with('{')
                    && header
                        .split_once("struct ")
                        .is_some_and(|(before, _)| before.is_empty() || before.starts_with("pub"));
                if !is_struct {
                    index += 1;
                    continue;
                }
                let name = header
                    .split_once("struct ")
                    .map(|(_, rest)| rest.trim_end_matches('{').trim())
                    .unwrap_or("?")
                    .to_string();
                let mut is_serde = false;
                let mut look_back = index;
                while look_back > 0 {
                    let previous = lines[look_back - 1].trim();
                    if previous.starts_with("#[") {
                        if previous.contains("Serialize") || previous.contains("Deserialize") {
                            is_serde = true;
                        }
                        look_back -= 1;
                        continue;
                    }
                    if previous.is_empty() || previous.starts_with("//") {
                        look_back -= 1;
                        continue;
                    }
                    break;
                }

                let mut claims: std::collections::BTreeMap<String, Vec<(String, usize, &str)>> =
                    std::collections::BTreeMap::new();
                let mut depth = 1_i32;
                let mut cursor = index + 1;
                let mut attributes = String::new();
                while cursor < lines.len() && depth > 0 {
                    let line = lines[cursor];
                    depth += line.matches('{').count() as i32;
                    depth -= line.matches('}').count() as i32;
                    if depth <= 0 {
                        break;
                    }
                    let trimmed = line.trim();
                    if trimmed.starts_with("#[") {
                        attributes.push_str(trimmed);
                        attributes.push(' ');
                        cursor += 1;
                        continue;
                    }
                    if trimmed.is_empty() || trimmed.starts_with("//") {
                        cursor += 1;
                        continue;
                    }
                    if is_serde && !attributes.contains("skip)") {
                        if let Some(field) = field_name(trimmed) {
                            fields_walked += 1;
                            let emitted = attribute_value(&attributes, "rename = \"")
                                .map(str::to_string)
                                .unwrap_or_else(|| field.clone());
                            claims.entry(emitted).or_default().push((
                                field.clone(),
                                cursor + 1,
                                "emitted",
                            ));
                            for alias in attribute_values(&attributes, "alias = \"") {
                                claims.entry(alias).or_default().push((
                                    field.clone(),
                                    cursor + 1,
                                    "accepted",
                                ));
                            }
                        }
                    }
                    attributes.clear();
                    cursor += 1;
                }
                if is_serde {
                    structs_walked += 1;
                    for (wire, claimants) in &claims {
                        let distinct: std::collections::BTreeSet<&String> =
                            claimants.iter().map(|(field, _, _)| field).collect();
                        if distinct.len() > 1 {
                            let who = claimants
                                .iter()
                                .map(|(field, line, kind)| format!("{field} ({kind}, line {line})"))
                                .collect::<Vec<_>>()
                                .join(" and ");
                            collisions.push(format!(
                                "{}: {name} publishes the wire name {wire:?} from more than one \
                                 field -- {who}",
                                file.display()
                            ));
                        }
                    }
                }
                index = cursor;
            }
        }

        assert!(
            structs_walked > 100,
            "the walk found only {structs_walked} serde-derived struct(s) over {} file(s), so \
             every check below would hold vacuously",
            files.len()
        );
        assert!(
            fields_walked > 1_000,
            "the walk found only {fields_walked} field(s), so every check below would hold \
             vacuously"
        );
        println!(
            "walked {structs_walked} serde structs and {fields_walked} fields over {} files",
            files.len()
        );
        assert!(
            collisions.is_empty(),
            "{} field pair(s) claim one wire name:\n{}\n\nA name claimed twice is resolved to the \
             FIRST declaration on decode, so the other field is never populated from the wire and \
             nothing fails. If the two fields are a twin pair publishing one quantity under both \
             words, neither needs an alias to the other -- they already both reach the wire.",
            collisions.len(),
            collisions.join("\n")
        );
    }

    /// A retired name stays retired, and a durable name is still written somewhere.
    ///
    /// The vocabulary migration -- page to block, zone to slab, slot to bucket -- used to keep every
    /// historical spelling as a serde alias so a store written by an older build still loaded. The
    /// first release carries no installed base, so those aliases are deleted, and the roster below
    /// changes meaning with them. `RETIRED_NAMES` is every spelling that was an alias and is now
    /// gone from the source: none may be quoted anywhere, so a retired spelling that comes back
    /// fails here. `DURABLE_NAMES` is the names that are still quoted by some site and must stay so.
    ///
    /// A name leaves `DURABLE_NAMES` only by moving to `RETIRED_NAMES` in the same change, so the
    /// decision is written down and the guard keeps looking.
    #[test]
    fn a_durable_name_is_never_quietly_dropped() {
        // Every spelling with the old vocabulary that some site still quotes.
        const DURABLE_NAMES: &[&str] = &[
        "active_storage_zones",
        "block_segment_id",
        "compact_pages",
        "dirty_slots",
        "dumped_slot_count",
        "expired_slot_object_scan_debt",
        "extent_id",
        "interrupted_slot_dump_installs",
        "page",
        "page_address_count",
        "page_addresses",
        "page_chain",
        "page_id",
        "page_index_count",
        "page_index_entries",
        "page_ref_key",
        "page_refs",
        "page_segment_id",
        "page_segment_stale_density_basis_points",
        "page_segments_reclaimed",
        "page_store",
        "routing_slot",
        "sealed_segment_count",
        "sealed_storage_zones",
        "segment",
        "segment_id",
        "segment_open_count",
        "segment_sealed_count",
        "segments",
        "selected_slots",
        "slot",
        "slot_dump_manifest",
        "slot_id",
        "slot_index",
        "slot_index_entry_count",
        "slot_object_ref_count",
        "slot_page_ref_count",
        "slots",
        "staged_pages",
        "stale_page_segment_count",
        "stale_page_segment_pressure",
        "storage_zone_count",
        "storage_zone_stale_bytes",
        "storage_zone_total_bytes",
        "storage_zone_used_bytes",
        "stream_segment_count",
        "unreadable_page_refs",
        "zone_id",
        "zone_version",
        "zones",
        ];

        // Retired: these spellings were removed rather than aliased, or were aliases and have
        // been deleted. The guard proves they stay gone, so coverage does not shrink by deleting
        // them from the list above -- a retired name that quietly comes back fails here.
const RETIRED_NAMES: &[&str] = &[
        "active_bands",
        "active_page_segment_ids",
        "active_page_slab_ids",
        "active_zones",
        "actual_routing_slot",
        "band_count",
        "band_lifecycle_states",
        "band_manifest_disk_consistent",
        "band_manifest_ready",
        "band_manifest_rebuild_ready",
        "band_manifest_reconciled_on_open",
        "band_manifest_writes",
        "band_state_transition_count",
        "fanout_segment_count",
        "segment_count",
        "slot_dump_manifest_id",
        "block_segment_target_bytes",
        "block_store_segment_api_ready",
        "block_store_zones",
        "blocked_page_segment_ids",
        "blocked_page_slab_ids",
        "bounded_max_dump_slots_per_round",
        "cache_slot_entry_count",
        "candidate_page_segment_ids",
        "candidate_page_slab_ids",
        "cold_slots_scanned",
        "compact_segment_address",
        "compact_segment_id",
        "compact_segment_offset",
        "compacted_page_segment_id",
        "compacted_page_slab_id",
        "configured_page_gc_raft_install_floor_segment_id",
        "corrupt_band_count",
        "corrupt_page_index_wal_snapshot_evidence_ready",
        "corrupt_page_segment_count",
        "corrupt_page_segment_ids",
        "corrupt_page_slab_count",
        "corrupt_page_slab_ids",
        "covered_slot_count",
        "delayed_destroy_bands",
        "delayed_destroy_page_segment_ids",
        "delayed_destroy_page_slab_ids",
        "delayed_destroy_purged_segments",
        "delayed_destroy_segment_count",
        "delayed_destroy_zones",
        "deleted_slot_count",
        "dirty_slot_count",
        "dirty_slot_pressure",
        "dirty_slots_committed_before_truncate",
        "discovered_page_segment_count",
        "discovered_page_slab_count",
        "durable_slot_generation_frontier_index_log_sequence",
        "durable_slot_generation_frontier_wal_sequence",
        "empty_slots",
        "end_routing_slot",
        "end_slot",
        "expected_routing_slot",
        "extent_count",
        "extent_manifest_ready",
        "first_class_slot_object_page_index_evidence",
        "first_class_slot_object_page_index_ready",
        "first_routing_slot",
        "hot_slots_scanned",
        "in_memory_slot_count",
        "index_gc_commit_dirty_slots_before_truncation",
        "indexed_page_segment_count",
        "indexed_page_slab_count",
        "installed_slot_dump_install_count",
        "interrupted_slot_dump_install_count",
        "last_compacted_zone",
        "last_routing_slot",
        "last_selected_slots",
        "legacy_page_zone_aliases_ready",
        "live_page_refs",
        "live_page_segment_count",
        "live_page_segment_ids",
        "live_page_slab_count",
        "live_page_slab_ids",
        "live_page_store_used_bytes",
        "live_routing_slot_count",
        "load_cold_slots",
        "load_cold_slots_for_expire",
        "loading_slot_count",
        "manifest_extra_stream_bands",
        "manifest_missing_stream_bands",
        "manifest_page_segment_ids",
        "manifest_page_slab_ids",
        "manifest_slot_ids",
        "max_cold_slots_per_round",
        "max_destroy_segments",
        "max_dirty_slots",
        "max_dump_slots_per_round",
        "max_expire_cold_slots_per_round",
        "max_expire_hot_slots_per_round",
        "max_hot_slots_per_round",
        "max_orphan_page_segments",
        "max_orphan_page_slabs",
        "max_stale_page_segments",
        "max_stale_page_slabs",
        "metrics_slot_count",
        "min_band_garbage_basis_points",
        "missing_dump_slot_ids",
        "missing_page_segment_ids",
        "missing_page_slab_ids",
        "missing_routing_slot_count",
        "missing_slot_generations",
        "multi_object_slots",
        "multi_page_object_slots",
        "native_packed_slot_node_hex",
        "native_packed_slot_node_len",
        "native_packed_slot_node_size",
        "native_slot_store_layout_transition_evidence",
        "native_slot_store_layout_transition_ready",
        "new_page_segment_id",
        "new_page_slab_id",
        "oldest_known_band_age_ms",
        "oldest_known_band_unix_ms",
        "oldest_known_zone_age_ms",
        "oldest_known_zone_unix_ms",
        "oldest_live_band_age_ms",
        "oldest_live_band_unix_ms",
        "oldest_live_zone_age_ms",
        "oldest_live_zone_unix_ms",
        "oldest_reclaimable_band_age_ms",
        "oldest_reclaimable_band_unix_ms",
        "oldest_reclaimable_zone_age_ms",
        "oldest_reclaimable_zone_unix_ms",
        "orphan_page_segment_count",
        "orphan_page_segment_ids",
        "orphan_page_slab_count",
        "orphan_page_slab_ids",
        "packed_pages",
        "page_count",
        "page_gc_checkpoint_floor_segment_id",
        "page_gc_raft_install_floor_segment_id",
        "page_id_continuity_ready",
        "page_in_log",
        "page_segment_ids",
        "page_segment_live_reports",
        "page_segment_manifest_ready",
        "page_segment_reports",
        "page_segments",
        "page_segments_removed",
        "page_segments_removed_physical_bytes",
        "page_segments_retained_live",
        "page_segments_retained_live_physical_bytes",
        "page_segments_retained_physical_bytes",
        "page_slab_count",
        "page_slab_id",
        "page_slab_ids",
        "page_slab_live_reports",
        "page_slab_manifest_ready",
        "page_slab_reports",
        "page_slab_stale_density_basis_points",
        "page_slabs",
        "page_slabs_reclaimed",
        "page_slabs_removed",
        "page_slabs_removed_physical_bytes",
        "page_slabs_retained_live",
        "page_slabs_retained_live_physical_bytes",
        "page_slabs_retained_physical_bytes",
        "page_store_bytes_written",
        "page_store_used_bytes",
        "page_store_writes",
        "partial_band_count",
        "partial_band_recovery_ready",
        "prepared_slot_dump_install_count",
        "previous_page_segment_id",
        "previous_page_slab_id",
        "prune_slot_dump_manifests",
        "purged_bands",
        "purged_page_segment_ids",
        "purged_page_slab_ids",
        "purged_page_store_used_bytes",
        "purged_zones",
        "reclaimable_page_segment_ids",
        "reclaimable_page_slab_ids",
        "reclaimable_page_store_used_bytes",
        "reclaimable_stale_page_segment_count",
        "reclaimable_stale_page_slab_count",
        "removed_page_segment_ids",
        "removed_page_slab_ids",
        "require_slot_dump_manifest",
        "retain_from_page_segment_id",
        "retain_from_page_slab_id",
        "retain_page_segments_from_id",
        "retain_page_slabs_from_id",
        "retained_current_page_segment_ids",
        "retained_current_page_slab_ids",
        "retained_live_bytes_page_slab_ids",
        "retained_live_page_segment_ids",
        "retained_live_page_slab_ids",
        "retained_page_segment_ids",
        "retained_page_slab_ids",
        "roll_forward_slot_dump_installs",
        "routing_slot_count",
        "routing_slots_embedded",
        "sealed_bands",
        "sealed_zones",
        "secondary_views_reconciled_from_slot_index",
        "segment_fields",
        "segment_integrity",
        "segment_samples",
        "selected_dirty_slot_count",
        "selected_dump_slots",
        "selected_page_segment_ids",
        "selected_page_slab_ids",
        "selected_routing_slots",
        "single_object_slots",
        "single_page_object_slots",
        "slot_count",
        "slot_dump_manifest_block_count",
        "slot_dump_manifest_count",
        "slot_entries",
        "slot_fields",
        "slot_first",
        "slot_ids",
        "slot_index_authority",
        "slot_layout_states_after",
        "slot_layout_transition_count",
        "slot_map",
        "slot_nodes",
        "slot_object_page_authority_ready",
        "slot_samples",
        "slot_store_layout_api_ready",
        "slot_store_runtime_module",
        "slot_summaries",
        "slot_warmup_ready",
        "source_manifest_slot_ids",
        "source_slot_coverage_missing_slot_ids",
        "stale_page_segment_ids",
        "stale_page_slab_count",
        "stale_page_slab_ids",
        "stale_page_slab_pressure",
        "start_routing_slot",
        "start_slot",
        "storage_segment_id",
        "storage_zone_id",
        "stream_segment_id",
        "total_segment_pages",
        "ttl_slot_count",
        "uncovered_slot_count",
        "unknown_slot_dump_install_count",
        "zone_count",
        "zone_descriptors",
        "zone_manifest_ready",
        "zone_stats_ready",
        "zone_summary",
        "zone_usage",
        ];

        // The list above lives inside the tree this walk reads, so every entry would match its
        // own literal and the check would verify nothing. Excise the declaration from the text
        // before searching: a name must be found because some OTHER site spells it.
        let markers = [
            concat!("const ", "DURABLE_NAMES", ": &[&str] = &["),
            concat!("const ", "RETIRED_NAMES", ": &[&str] = &["),
        ];
        // Both list literals live in the tree this walk reads, so each name would match its
        // own entry and every check would verify nothing. Excise both declarations before
        // searching: a name must be found, or missed, because some OTHER site spells it.
        let strip_list_literal = |text: &str| -> (String, usize) {
            let mut kept = text.to_string();
            let mut removed = 0_usize;
            for marker in markers {
                let Some(open) = kept.find(marker) else {
                    continue;
                };
                let Some(close_rel) = kept[open..].find("];") else {
                    continue;
                };
                let close = open + close_rel + "];".len();
                removed += close - open;
                let mut next = String::with_capacity(kept.len());
                next.push_str(&kept[..open]);
                next.push_str(&kept[close..]);
                kept = next;
            }
            (kept, removed)
        };

        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut sources = String::new();
        let mut files_read = 0_usize;
        let mut excised_bytes = 0_usize;
        let mut files_excised = 0_usize;
        let mut pending = vec![root];
        while let Some(path) = pending.pop() {
            let Ok(entries) = std::fs::read_dir(&path) else {
                continue;
            };
            for entry in entries.flatten() {
                let entry_path = entry.path();
                if entry_path.is_dir() {
                    pending.push(entry_path);
                } else if entry_path.extension().and_then(|e| e.to_str()) == Some("rs") {
                    if let Ok(text) = std::fs::read_to_string(&entry_path) {
                        files_read += 1;
                        let (kept, removed) = strip_list_literal(&text);
                        if removed > 0 {
                            files_excised += 1;
                            excised_bytes += removed;
                        }
                        sources.push_str(&kept);
                        sources.push('\n');
                    }
                }
            }
        }
        assert!(
            sources.len() > 100_000,
            "the source walk found almost nothing ({} bytes over {files_read} files); the guard \
             would pass vacuously",
            sources.len()
        );
        // Vacuity, part one: the excision must have happened, exactly once, and must have taken
        // the whole list with it. If the declaration is ever reshaped so the marker stops
        // matching, this fails instead of quietly restoring the self-matching haystack.
        assert_eq!(
            files_excised, 1,
            "expected exactly one file to hold the durable-name list; excised it from \
             {files_excised} of {files_read} files"
        );
        assert!(
            excised_bytes > 1_000,
            "the list excision removed only {excised_bytes} bytes from {files_excised} file(s); \
             the list holds {} names and cannot be that small -- the haystack would still match \
             each name against its own list entry",
            DURABLE_NAMES.len()
        );
        assert!(
            !DURABLE_NAMES.is_empty(),
            "DURABLE_NAMES is empty; there is nothing to check"
        );

        let mut missing = Vec::new();
        let mut found = 0_usize;
        for name in DURABLE_NAMES {
            let quoted = format!("\"{name}\"");
            if sources.contains(&quoted) {
                found += 1;
            } else {
                missing.push(*name);
            }
        }
        // Vacuity, part two: if the haystack ever loses its content, every name goes missing and
        // the assertion below fires -- but a haystack that matched nothing at all would be a
        // broken walk, not 260 real regressions, so say which it is.
        assert!(
            found > 0,
            "not one of the {} durable names was found outside the list itself across \
             {files_read} files ({} bytes searched, {excised_bytes} excised); the walk is broken, \
             not the vocabulary",
            DURABLE_NAMES.len(),
            sources.len()
        );
        assert!(
            missing.is_empty(),
            "durable name(s) no longer written anywhere outside the list itself: {missing:?}\n\
             ({found} of {} names still have a real site, across {files_read} files.)\n\
             If the name is genuinely gone, move it from DURABLE_NAMES to RETIRED_NAMES in the \
             same change; a retired spelling is not kept readable.",
            DURABLE_NAMES.len()
        );

        // The other direction: a retired spelling must not quietly come back. Without this,
        // deleting a name from DURABLE_NAMES would be a way to make the guard stop looking.
        assert!(
            !RETIRED_NAMES.is_empty(),
            "RETIRED_NAMES is empty; the retirement half of this guard checks nothing"
        );
        let mut resurrected = Vec::new();
        for name in RETIRED_NAMES {
            let quoted = format!("\"{name}\"");
            if sources.contains(&quoted) {
                resurrected.push(*name);
            }
        }
        assert!(
            resurrected.is_empty(),
            "retired name(s) written again outside the list itself: {resurrected:?}\n\
             These spellings were removed from the source, aliases included. Re-adding one means a\n\
             reader accepts a name nothing writes any more; decide that on purpose and move the\n\
             name back into DURABLE_NAMES in the same change."
        );
    }

    #[test]
    fn an_address_costs_far_less_than_its_field_names_used_to() {
        // `page_segment_id` is fifteen characters spent to label an integer, written once per
        // index item forever.
        let address = ElementEntry::from_parts(
            3,
            128,
            126,
            Some(9),
            Some(122110326161599232),
        );
        let encoded = serde_json::to_string(&address).unwrap();
        println!("ENCODED = {encoded} ({} bytes)", encoded.len());
        // Not vacuous: the values that ARE still carried must be there before the size claim
        // means anything.
        assert!(encoded.contains("\"l\":126"), "the length must be written: {encoded}");
        assert!(encoded.contains("\"pi\":9"), "the block id must be written: {encoded}");
        // AND THE ID HANDED TO `from_parts` MUST NOT REACH THE WIRE. The parameter is inert: an
        // address carries no identity, and the entry derives it. This assertion used to be the
        // opposite -- `assert!(encoded.contains("122110326161599232"))` -- and it is inverted
        // rather than deleted, because "the id is not written" is the claim this change makes and
        // something has to hold it.
        assert!(
            !encoded.contains("122110326161599232"),
            "the id handed to from_parts reached the wire, so the address is still storing one: \
             {encoded}"
        );
        // THE SLOT ITSELF STAYS, WRITTEN EMPTY, and that is not the same as being retired: the
        // index log packs this struct POSITIONALLY, so dropping a field shortens the array and
        // refuses every row already on disk. `"oi":null` is the stored shape now, and the served
        // index's version stamp is what pays for the value moving.
        assert!(
            encoded.contains("\"oi\":null"),
            "the identity slot must still be present and empty: {encoded}"
        );
        // The routing bucket used to be checked here as `545210715`, then as `"rs":null` once the
        // address stopped holding one and the slot was written empty. The slot is retired now, so
        // neither it nor the digest appears at all.
        for gone in ["\"rs\"", "\"h\"", "page_segment_id", "routing_slot", "object_id", "generation"] {
            assert!(!encoded.contains(gone), "{gone} should not be written any more");
        }
        // SIXTY-TWO BYTES, measured, and the number is stated because it MOVED with this change.
        //
        // AND THE FIGURE IT REPLACES WAS ALREADY STALE, which is worth recording rather than
        // quietly overwriting. The comment here read "ninety-one bytes". The two retired slots
        // spell `,"rs":null` (ten bytes) and `,"h":null` (nine), so an encoding that measures 62
        // without them measured 81 with them -- not 91. The 91 had stopped describing this
        // fixture at some earlier change and nothing failed, because the assertion beside it was
        // `encoded.len() < 100`: a bound that loose cannot notice its own prose going wrong. It is
        // an equality now for that reason.
        //
        // The nils were there because a row is read by POSITION in the index log, so a field that
        // vanishes when empty moves every field behind it -- which once shifted `generation` into
        // `object_id` until a round-trip test caught it. That reasoning is intact and it is why
        // `g` is still written; what changed is that a retired slot is not a vanishing one, and
        // `shorter_struct_against_an_existing_row` measures the difference: a positional row
        // longer than the struct decoding it is refused by LENGTH rather than reinterpreted.
        assert_eq!(
            48,
            encoded.len(),
            "the compact address width moved again when the identity slot started being written \
             empty: an 18-digit id spelled `\"oi\":122110326161599232` is 23 bytes and `\"oi\":null` \
             is 9, so 62 becomes 48. If this is not 48, say what it is and why rather than \
             widening the bound: {encoded}"
        );
        // And it round-trips through its own new form.
        let back: ElementEntry = serde_json::from_str(&encoded).unwrap();
        assert_eq!(back, address);
    }
    use super::*;

    #[test]
    fn default_store_scratch_dir_dies_with_the_last_clone() {
        let store = BlockStore::default();
        let root = store.inner.lock().unwrap().root.clone();
        assert!(root.exists(), "Default must create its scratch dir");
        let clone = store.clone();
        drop(store);
        assert!(root.exists(), "a live clone must keep the scratch dir");
        drop(clone);
        assert!(!root.exists(), "the last clone's drop must remove the scratch dir");
    }

    #[test]
    fn explicit_root_survives_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        drop(store);
        assert!(dir.path().exists(), "a caller-supplied root must never be deleted");
    }

    #[test]
    fn active_slab_torn_tail_is_fenced_on_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let a1 = store.append(b"record-one").unwrap();
        let a2 = store.append(b"record-two").unwrap();
        drop(store);
        // Simulate a crash that left a partial/torn record (no valid envelope) on the ACTIVE
        // slab past the last committed record.
        let slab = slab_path(dir.path(), a2.block_slab_id());
        let clean_len = std::fs::metadata(&slab).unwrap().len();
        {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&slab)
                .unwrap();
            file.write_all(b"\x01\x02 torn partial record without a valid envelope")
                .unwrap();
            file.sync_all().unwrap();
        }
        assert!(std::fs::metadata(&slab).unwrap().len() > clean_len);
        // Reopen: the torn tail must be physically fenced back to the readable prefix (mirrors
        // resume-at-committed-length), not left embedded mid-slab.
        let reopened = BlockStore::new(dir.path());
        assert_eq!(
            std::fs::metadata(&slab).unwrap().len(),
            clean_len,
            "torn active-slab tail must be truncated to the readable prefix on reopen"
        );
        // Committed records survive and remain readable.
        assert_eq!(reopened.read(&a1).unwrap(), b"record-one");
        assert_eq!(reopened.read(&a2).unwrap(), b"record-two");
        // A new append lands right after the fenced prefix rather than on top of a committed
        // record. Checked by OFFSET: a block id is an index inside its object now, so three
        // blocks of three different objects all being block 0 is expected and says nothing
        // about where they landed.
        let a3 = reopened.append(b"record-three").unwrap();
        assert_eq!(a3.offset(), clean_len, "a new append starts at the fenced prefix");
        assert_ne!(a3.offset(), a1.offset());
        assert_ne!(a3.offset(), a2.offset());
        assert_eq!(reopened.read(&a3).unwrap(), b"record-three");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn managed_raw_open_preserves_orphan_anchors_and_refuses_uncertain_tail_repair() {
        use std::io::Write;

        let root = tempfile::tempdir().unwrap();
        let blocks = root.path().join("blocks");
        let index = root.path().join("indexes");
        std::fs::create_dir(&index).unwrap();
        let store = BlockStore::new(&blocks);
        let addr = store.append(b"committed record").unwrap();
        let slab = slab_path(&blocks, addr.block_slab_id());
        drop(store);
        {
            let mut active = std::fs::OpenOptions::new().append(true).open(&slab).unwrap();
            active.write_all(b"\x01\x02 torn partial record without a valid envelope").unwrap();
            active.sync_all().unwrap();
        }
        let retained_bytes = std::fs::read(&slab).unwrap();
        let orphan = durable_namespace::object(&blocks, addr.block_slab_id() + 1, &durable_namespace::token());
        std::fs::write(&orphan, b"unclassified anchor bytes").unwrap();
        drop(stored_export_namespace::LocalStoredExportNamespace::issue(&blocks, &index).unwrap());

        let mut reopened = BlockStore::new(&blocks);
        assert_eq!(std::fs::read(&orphan).unwrap(), b"unclassified anchor bytes");
        assert_eq!(std::fs::read(&slab).unwrap(), retained_bytes);
        assert_eq!(reopened.read(&addr).unwrap(), b"committed record");
        assert!(reopened.begin_stored_export_census(&index, false).unwrap_err().to_string()
            .contains("cannot truncate an uncertain active slab tail"));
        assert!(reopened.append(b"do not overwrite or extend the uncertain prefix").is_err());
        assert!(reopened.gc_slabs_before(u64::MAX).unwrap_err().to_string()
            .contains("stored export census has not been admitted"));
        assert_eq!(std::fs::read(&slab).unwrap(), retained_bytes);
    }

    #[test]
    fn a_gc_round_that_reclaimed_nothing_does_not_rewrite_the_manifest() {
        // The sibling test above keeps the full manifest re-serialize off the APPEND path. The
        // block-GC path had no such guard and rewrote it unconditionally, once per round, on a
        // stage the periodic loop runs whenever block pressure holds.
        //
        // It is not a cheap write: it serialises every slab, fsyncs the temp file, renames it and
        // fsyncs the parent directory -- two fsyncs. A round that reclaimed nothing rewrites it
        // with byte-identical content, so unlike the append test the BYTES cannot tell the two
        // apart and the modification time is the observable.
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        for index in 0..8u64 {
            store.append(format!("record-{index}").as_bytes()).unwrap();
        }
        store.sync_durable().unwrap();
        let manifest = slab_manifest_path(dir.path());
        assert!(manifest.exists(), "expected the manifest to exist after a durable sync");
        let before = std::fs::metadata(&manifest).unwrap().modified().unwrap();

        // `retain_from` 0 leaves every slab above the floor, so this round walks and reclaims
        // nothing.
        let report = store.gc_slabs_before(0).unwrap();
        assert!(
            report.removed_block_slab_ids.is_empty(),
            "the fixture was supposed to reclaim nothing, but removed {:?}",
            report.removed_block_slab_ids
        );
        // The denominator: a round that walked no slabs at all would satisfy the assertion below
        // for the wrong reason.
        assert!(
            !report.retained_block_slab_ids.is_empty(),
            "the round walked no slabs, so it proves nothing about skipping the write"
        );

        let after = std::fs::metadata(&manifest).unwrap().modified().unwrap();
        assert_eq!(
            before, after,
            "a block-GC round that reclaimed nothing rewrote the slab manifest"
        );
    }

    #[test]
    fn per_append_does_not_reserialize_the_slab_manifest_on_the_default_path() {
        // MANIFEST-CONFORMANCE FOLD no-O(n) proof: on the default single-barrier path the per-append
        // slab-manifest full re-serialize (the measured O(n) aging driver -- ~961 B rewritten per
        // write, growing with the slab count) is OFF the write path. Appending many records must
        // NOT rewrite `slab_manifest.pb` each time; the catalog is deferred and made
        // durable in one shot at sync_durable()/seal. Proven by the manifest file bytes staying
        // byte-identical across a burst of appends, then changing exactly once at sync_durable.
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let manifest = slab_manifest_path(dir.path());
        // Land one append so the manifest exists at a known state, then snapshot it.
        store.append(b"seed").unwrap();
        store.sync_durable().unwrap();
        let after_seed = std::fs::read(&manifest).unwrap();
        // A burst of appends: NONE of them may rewrite the manifest (deferred off the write path).
        for i in 0..200u32 {
            store.append(format!("record-{i}").as_bytes()).unwrap();
        }
        assert_eq!(
            std::fs::read(&manifest).unwrap(),
            after_seed,
            "the slab manifest must NOT be re-serialized per append on the default path"
        );
        // The deferred catalog materializes in one shot; now it reflects the burst (bytes grew).
        store.sync_durable().unwrap();
        assert_ne!(
            std::fs::read(&manifest).unwrap(),
            after_seed,
            "sync_durable must materialize the deferred catalog exactly once"
        );
    }

    #[test]
    fn slab_catalog_folds_slabs_and_install_reconstructs_lifecycle() {
        // MANIFEST-CONFORMANCE FOLD round-trip at the block-store layer: project the slab catalog into
        // the durable SlabCatalogEntry subset, then reconstruct the slab lifecycle from that projection
        // with the slab-manifest file deleted -- proving the folded catalog is a lossless source
        // of the durable slab state (diagnostics are recomputed from the slab separately).
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.append(b"a").unwrap();
        // Seal the first slab by rolling to a new active slab.
        store.roll_slab().unwrap();
        store.append(b"b").unwrap();
        store.sync_durable().unwrap();
        let catalog = store.slab_catalog(7);
        // Two slabs: the sealed first slab and the active second slab.
        assert_eq!(catalog.len(), 2);
        assert!(catalog.iter().any(|z| z.state == crate::index_log::SlabCatalogState::Sealed));
        assert!(catalog.iter().any(|z| z.state == crate::index_log::SlabCatalogState::Active));
        assert!(catalog.iter().all(|z| z.version == 7));
        // Delete the slab-manifest file so the reopened store has no cached catalog file; it
        // reconstructs slabs from the durable slabs (reconcile-on-open), then we install the
        // folded catalog on top. The lifecycle states must match the pre-crash projection.
        let reopened = BlockStore::new(dir.path());
        std::fs::remove_file(slab_manifest_path(dir.path())).ok();
        let changed = reopened.install_slab_catalog(&catalog).unwrap();
        let recovered = reopened.slab_catalog(0);
        let state_of = |slab: u64, zs: &[crate::index_log::SlabCatalogEntry]| {
            zs.iter().find(|z| z.block_slab_id == slab).map(|z| z.state)
        };
        for entry in &catalog {
            assert_eq!(
                state_of(entry.block_slab_id, &recovered),
                Some(entry.state),
                "slab {} lifecycle must reconstruct from the folded catalog",
                entry.block_slab_id
            );
        }
        let _ = changed;
    }

    #[test]
    fn gc_slabs_removes_old_non_current_slabs() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.install_slab(0, b"current").unwrap();
        store.install_slab(1, b"old").unwrap();
        store.install_slab(2, b"keep").unwrap();

        let report = store.gc_slabs_before(2).unwrap();
        assert_eq!(report.removed_block_slab_ids, vec![0, 1]);
        assert_eq!(report.retained_block_slab_ids, vec![2]);
        assert_eq!(
            report.removed_physical_bytes,
            (b"current".len() + b"old".len()) as u64
        );
        assert_eq!(report.retained_physical_bytes, b"keep".len() as u64);
        assert!(report.retained_current_block_slab_ids.is_empty());
        assert!(report.retained_live_block_slab_ids.is_empty());
        assert_eq!(store.slab_ids().unwrap(), vec![2]);
    }

    /// The point of pre-allocation: once the background prepare has rolled a full slab, the
    /// next client append lands on the fresh one without rolling inline.
    ///
    /// Drives the threshold through the explicit-target API so the test never touches the
    /// process-wide slab-target env var.
    #[test]
    fn prepare_next_slab_takes_the_roll_off_the_append_path() {
        const TARGET: u64 = 2048;
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());

        let payload = vec![b'x'; 512];
        let mut guard = 0;
        let mut full_slab = 0;
        while !store.needs_slab_preparation_with_target(TARGET) {
            full_slab = store.append(&payload).unwrap().block_slab_id();
            guard += 1;
            assert!(guard < 200, "filled {guard} times without reaching the target");
        }

        let rolled = store
            .prepare_next_slab_with_target(TARGET)
            .unwrap()
            .expect("a slab at target must roll");
        assert_eq!(rolled.previous_block_slab_id, full_slab);
        assert!(rolled.new_block_slab_id > full_slab);

        // The next append lands on the fresh slab, and did not have to roll to get there.
        let after = store.append(&payload).unwrap();
        assert_eq!(after.block_slab_id(), rolled.new_block_slab_id);
    }

    /// Prepare must be a no-op while the slab has room, or a background cycle would shred the
    /// store into one slab per pass.
    #[test]
    fn prepare_next_slab_is_a_noop_below_target() {
        const TARGET: u64 = 1 << 20;
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.append(b"small").unwrap();

        assert!(!store.needs_slab_preparation_with_target(TARGET));
        assert!(store.prepare_next_slab_with_target(TARGET).unwrap().is_none());
        // Repeated passes must stay no-ops.
        assert!(store.prepare_next_slab_with_target(TARGET).unwrap().is_none());
        assert_eq!(store.slab_ids().unwrap().len(), 1);
    }

    /// A freshly rolled, still-empty slab must not roll again — otherwise prepare would mint
    /// an empty slab on every cycle forever.
    #[test]
    fn prepare_next_slab_does_not_roll_an_empty_slab() {
        const TARGET: u64 = 2048;
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let payload = vec![b'y'; 512];
        let mut guard = 0;
        while !store.needs_slab_preparation_with_target(TARGET) {
            store.append(&payload).unwrap();
            guard += 1;
            assert!(guard < 200, "filled {guard} times without reaching the target");
        }
        store
            .prepare_next_slab_with_target(TARGET)
            .unwrap()
            .expect("first roll");

        assert!(!store.needs_slab_preparation_with_target(TARGET));
        assert!(store.prepare_next_slab_with_target(TARGET).unwrap().is_none());
    }

    /// Pre-allocation is an optimisation, not a correctness requirement: with prepare never
    /// called, every payload written across an explicit roll must still read back.
    #[test]
    fn data_survives_when_prepare_never_runs() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let payload = vec![b'z'; 512];
        let mut addresses = Vec::new();
        for round in 0..8 {
            addresses.push(store.append(&payload).unwrap());
            if round % 3 == 2 {
                store.roll_slab().unwrap();
            }
        }
        assert!(store.slab_ids().unwrap().len() > 1, "rolls must have happened");
        for address in &addresses {
            assert_eq!(store.read(address).unwrap(), payload);
        }
    }

    /// AN ADDRESS SPELLED WITH A RETIRED NAME IS NOT READ AS THE SAME ADDRESS.
    ///
    /// The first release carries no installed base, so the long names an older index used
    /// (`address_word`, `length`, `page_id`) are not accepted. Each is tried alone, in place of the
    /// short name the writer produces, against a CONTROL that the unmodified document loads to the
    /// original address: a document that still loads equal would mean the alias is back, and one
    /// that does not load or loads as something else means the old name is not read.
    #[test]
    fn an_address_written_with_an_older_field_name_is_not_read_as_the_same_address() {
        let original = ElementEntry::from_parts(3, 128, 126, Some(9), Some(122110326161599232));
        let current = serde_json::to_value(&original).unwrap();
        assert_eq!(
            serde_json::from_value::<ElementEntry>(current.clone()).unwrap(),
            original,
            "the control: an address in the names the writer produces must load"
        );
        for (short, long) in [("a", "address_word"), ("l", "length"), ("pi", "page_id")] {
            let mut doc = current.clone();
            let object = doc.as_object_mut().unwrap();
            let value = object
                .remove(short)
                .unwrap_or_else(|| panic!("the writer does not write `{short}`"));
            object.insert(long.to_string(), value);
            let loaded = serde_json::from_value::<ElementEntry>(doc);
            assert!(
                loaded.as_ref().map_or(true, |address| *address != original),
                "an address with `{short}` spelled `{long}` loaded as the same address: the old name is read"
            );
        }
    }

    /// A SLAB DESCRIPTOR SPELLED WITH A RETIRED NAME IS NOT READ AS THE SAME DESCRIPTOR.
    ///
    /// The slab identity and the first and last block ids were page-spelled in the manifests earlier
    /// builds wrote, and `band_id`, `extent_id` and `zone_id` before that. None is accepted now.
    /// Each retired spelling is swapped in alone for the canonical key, against a control that the
    /// canonical document loads with all three values populated.
    #[test]
    fn a_slab_descriptor_spelled_with_a_retired_name_is_not_read_as_the_same_descriptor() {
        const CURRENT: &str = r#"{"stored_slab_id":7,"block_segment_id":7,"state":"sealed","physical_bytes":8192,"logical_bytes":4096,"first_block_id":11,"last_block_id":29}"#;
        let original: BlockStoreSlabDescriptor = serde_json::from_str(CURRENT).expect("the control loads");
        assert_eq!(original.block_slab_id, 7);
        assert_eq!(original.first_block_id, Some(11));
        assert_eq!(original.last_block_id, Some(29));
        // WHAT THE WRITER PRODUCES, as literal keys: the alias removal must not move a written key,
        // and only a `rename` could. Every key below is spelled out, so a renamed field fails here
        // by name instead of passing because the test reads back what it wrote.
        let written = serde_json::to_value(&original).unwrap();
        let mut keys: Vec<&str> = written.as_object().unwrap().keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "block_segment_id",
                "first_block_id",
                "has_corruption",
                "last_block_id",
                "logical_bytes",
                "physical_bytes",
                "readable_prefix_physical_bytes",
                "state",
                "stored_slab_id",
            ],
            "the slab descriptor writes a different set of keys"
        );
        for (canonical, retired) in [
            ("block_segment_id", "page_segment_id"),
            ("stored_slab_id", "band_id"),
            ("stored_slab_id", "extent_id"),
            ("stored_slab_id", "zone_id"),
            ("first_block_id", "first_page_id"),
            ("last_block_id", "last_page_id"),
        ] {
            let swapped = CURRENT.replace(&format!("\"{canonical}\":"), &format!("\"{retired}\":"));
            assert_ne!(swapped, CURRENT, "the swap of `{canonical}` did not take");
            let loaded = serde_json::from_str::<BlockStoreSlabDescriptor>(&swapped);
            assert!(
                loaded.as_ref().map_or(true, |d| *d != original),
                "a descriptor spelling `{retired}` for `{canonical}` loaded as the same descriptor: the old name is read"
            );
        }
    }

    #[test]
    fn roll_slab_moves_future_appends_to_fresh_slab() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let first = store.append(b"first").unwrap();
        assert_eq!(first.block_slab_id(), 0);

        let roll = store.roll_slab().unwrap();
        assert_eq!(roll.previous_block_slab_id, 0);
        assert_eq!(roll.new_block_slab_id, 1);
        let second = store.append(b"second").unwrap();
        assert_eq!(second.block_slab_id(), 1);
        assert_eq!(second.offset(), 0);
        assert_eq!(store.read(&first).unwrap(), b"first");
        assert_eq!(store.read(&second).unwrap(), b"second");
    }

    #[test]
    fn reopened_store_appends_to_latest_existing_slab() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let first = store.append(b"first").unwrap();
        let roll = store.roll_slab().unwrap();
        let second = store.append(b"second").unwrap();
        assert_eq!(roll.new_block_slab_id, second.block_slab_id());

        let reopened = BlockStore::new(dir.path());
        let third = reopened.append(b"third").unwrap();

        assert_eq!(third.block_slab_id(), second.block_slab_id());
        assert!(third.offset() > second.offset());
        assert_eq!(reopened.read(&first).unwrap(), b"first");
        assert_eq!(reopened.read(&second).unwrap(), b"second");
        assert_eq!(reopened.read(&third).unwrap(), b"third");
    }

    /// The manifest file as the store wrote it.
    ///
    /// A test that edits the manifest used to parse it as a JSON document and set keys by string,
    /// which the compiler could not see. It works on the TYPE now, so a renamed field is a compile
    /// error here instead of a test that quietly stops matching.
    fn read_manifest_for_test(path: &std::path::Path) -> BlockStoreSlabManifest {
        let raw = fs::read(path).expect("the manifest must be on disk");
        super::slab_manifest_wire::decode_slab_manifest(&raw).expect("the manifest must decode")
    }

    /// Put a manifest back on disk in the shape the store itself writes.
    fn write_manifest_for_test(path: &std::path::Path, manifest: &BlockStoreSlabManifest) {
        let (_, identity) = super::slab_manifest_wire::decode_slab_manifest_with_identity(&fs::read(path).unwrap()).unwrap();
        let bytes = match identity {
            Some(identity) => super::slab_manifest_wire::encode_slab_manifest_with_identity(&manifest.slabs, &identity).unwrap(),
            None => super::slab_manifest_wire::encode_slab_manifest(manifest.version, &manifest.slabs),
        };
        fs::write(
            path,
            bytes,
        )
        .unwrap();
    }

    fn legacy_slab_fixture(source: &std::path::Path) -> tempfile::TempDir {
        let legacy = tempfile::tempdir().unwrap();
        for id in slab_ids_at(source).unwrap() {
            fs::copy(slab_path(source, id), slab_path(legacy.path(), id)).unwrap();
        }
        legacy
    }

    // shared-corpus: storage_stream_manifest_disk_reconciliation;
    #[test]
    fn reopen_reconciles_manifest_missing_existing_stream_slab() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let first = store.append(b"first").unwrap();
        store.roll_slab().unwrap();
        let second = store.append(b"second").unwrap();
        drop(store);

        let manifest_path = slab_manifest_path(dir.path());
        // The manifest as a TYPE rather than a document keyed by literal strings, read in whichever
        // shape the store wrote it.
        let mut manifest = read_manifest_for_test(&manifest_path);
        assert_eq!(
            manifest.slabs.len(),
            2,
            "this guard drops one of two descriptors, so it needs both: {manifest:?}"
        );
        // DROP THE SEALED SLAB'S DESCRIPTOR, NOT THE ACTIVE ONE, and that choice is the whole
        // guard. `BlockStore::new` calls `ensure_slab_descriptor` for the ACTIVE slab id
        // immediately after `reconcile_slab_manifest_with_disk` returns, and that function
        // inserts a descriptor for exactly that one id. So a test that drops the active
        // descriptor is answered by the fallback: reconcile's own insert branch can be removed
        // outright and the test still passes. A SEALED slab present on disk with no descriptor is
        // the case nothing else repairs.
        //
        // Verified by plant: deleting the `None =>` insert in
        // `reconcile_slab_manifest_with_disk` left the active-slab version of this test green and
        // reddens this one.
        manifest
            .slabs
            .retain(|slab| slab.block_slab_id == second.block_slab_id());
        assert_eq!(
            manifest.slabs.len(),
            1,
            "no descriptor for the active slab, or more than one: {manifest:?}"
        );
        write_manifest_for_test(&manifest_path, &manifest);

        let reopened = BlockStore::new(dir.path());
        let descriptors = reopened.slab_descriptors();

        // THE LOAD-BEARING ONE: this descriptor was deleted from the manifest and the slab file
        // it describes is sealed, so `ensure_slab_descriptor` -- which only ever inserts the
        // ACTIVE id -- cannot have produced it. Only reconcile's insert branch can.
        assert!(
            descriptors
                .iter()
                .any(|slab| slab.block_slab_id == first.block_slab_id()
                    && slab.state == BlockStoreSlabState::Sealed),
            "the sealed slab is on disk with no descriptor and the open did not reconcile one \
             for it: {descriptors:?}"
        );
        // The active one is kept in the manifest here, so this is a control rather than the
        // property: it says the edit above removed one descriptor and not both.
        assert!(
            descriptors
                .iter()
                .any(|slab| slab.block_slab_id == second.block_slab_id()
                    && slab.state == BlockStoreSlabState::Active),
            "the descriptor this edit KEPT is missing, so the fixture removed more than it \
             meant to: {descriptors:?}"
        );
        assert_eq!(
            descriptors.len(),
            2,
            "exactly the two slabs on disk must be described: {descriptors:?}"
        );
        let report = reopened.stream_backed_slab_runtime_report().unwrap();
        assert!(report.slab_manifest_reconciled_on_open);
        assert!(report.slab_manifest_disk_consistent);
        assert_eq!(report.manifest_extra_stream_slabs, 0);
        assert_eq!(report.manifest_missing_stream_slabs, 0);
        assert_eq!(reopened.read(&first).unwrap(), b"first");
        assert_eq!(reopened.read(&second).unwrap(), b"second");
    }

    // shared-corpus: storage_stream_manifest_disk_reconciliation;
    #[test]
    fn reopen_restores_missing_bound_alias_from_its_exact_anchor() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let first = store.append(b"first").unwrap();
        store.roll_slab().unwrap();
        let second = store.append(b"second").unwrap();
        drop(store);

        fs::remove_file(slab_path(dir.path(), first.block_slab_id())).unwrap();

        let reopened = BlockStore::new(dir.path());
        let descriptors = reopened.slab_descriptors();

        assert!(descriptors
            .iter()
            .any(|slab| slab.block_slab_id == first.block_slab_id()
                && slab.state == BlockStoreSlabState::Sealed));
        assert!(descriptors
            .iter()
            .any(|slab| slab.block_slab_id == second.block_slab_id()
                && slab.state == BlockStoreSlabState::Active));
        let report = reopened.stream_backed_slab_runtime_report().unwrap();
        assert_eq!(reopened.read(&first).unwrap(), b"first");
        assert!(report.slab_manifest_disk_consistent);
        assert_eq!(report.manifest_extra_stream_slabs, 0);
        assert_eq!(report.manifest_missing_stream_slabs, 0);
        assert_eq!(reopened.read(&second).unwrap(), b"second");
    }

    #[test]
    fn installed_higher_slab_becomes_current_for_future_appends() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.install_slab(3, b"restored-segment").unwrap();

        let next = store.append(b"after-restore").unwrap();

        assert_eq!(next.block_slab_id(), 3);
        assert_eq!(next.offset(), b"restored-segment".len() as u64);
        assert_eq!(next.compact_slab_id(), Some(3));
        assert_eq!(
            next.compact_slab_offset(),
            Some(b"restored-segment".len() as u32)
        );
        assert_eq!(
            next.compact_slab_address(),
            Some((3_u64 << 32) | b"restored-segment".len() as u64)
        );
        let from_compact_slab = ElementEntry::from_compact_slab_address(
            next.compact_slab_address().unwrap(),
            next.length(),
        );
        assert_eq!(from_compact_slab.block_slab_id(), next.block_slab_id());
        assert_eq!(from_compact_slab.offset(), next.offset());
        assert_eq!(from_compact_slab.length, next.length);
        assert_eq!(store.read(&next).unwrap(), b"after-restore");
    }

    /// What the block envelope actually carries, and therefore what removing the index copy costs.
    ///
    /// Written before assuming: a v7 record stores a CRC32C in its checksum field, not a SHA-256
    /// (v6 and earlier stored the full digest). So dropping  from the address does NOT
    /// relocate the digest -- for a current record the SHA-256 is not recoverable at all. What
    /// survives is verification, which is the property reads depend on, and that is asserted by
    /// the corruption test below.
    #[test]
    fn the_envelope_carries_a_crc_not_a_digest() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let payload = b"digest-lives-with-the-block";
        let address = store.append(payload).unwrap();

        let path = slab_path(dir.path(), address.block_slab_id());
        let slab = fs::read(&path).unwrap();
        let start = address.offset() as usize;
        let record = &slab[start..start + address.length as usize];
        let at = record::BLOCK_RECORD_CHECKSUM_OFFSET;
        let field = &record[at..at + record::BLOCK_RECORD_CHECKSUM_LEN];

        assert_ne!(
            hex::encode(field),
            record::sha256_hex(payload),
            "if this ever matches, the envelope holds a full digest and the index copy could genuinely be relocated rather than dropped"
        );
        assert_eq!(
            field,
            crate::checksum::crc32c(payload).to_le_bytes(),
            "the field is the crc32c of the payload"
        );
        assert_eq!(
            record::BLOCK_RECORD_CHECKSUM_LEN,
            4,
            "the field is the checksum and nothing else: no padding, no marker"
        );
        // TWO PINS NOW, BECAUSE THE FOUR FIELDS ARE IN TWO STRUCTURES.
        //
        // THE ADDRESS IS ONE WORD: a 32-bit slab id in the high half and a 32-bit offset in the
        // low, with no spare bit and nothing beside it.
        //
        // THE HOLDER IS THAT WORD PLUS THE THREE FIELDS THAT USED TO SIT INSIDE IT -- `length`
        // (4), `block_id` (2) and the flag word (2). 8 + 4 + 2 + 2 = 16 in 16, which is
        // exactly what the address cost while it held them. THE MOVE WAS WORTH ZERO BYTES: the
        // word shed eight and the holder took eight back, here and at every other holder in the
        // engine. `engine::tests::address_footprint::the_priced_shapes_for_an_address_and_its_siblings`
        // measures all of them, with one control that does not move when a byte is removed and
        // one that does when a word is added.
        //
        // WHAT IT BOUGHT WAS SHAPE, NOT SIZE: four fields that were private to one opaque type
        // are four named fields on the row that holds them, each able to be narrowed or dropped on
        // its own evidence, and there is exactly one place that knows how a slab id and an offset
        // become a number.
        //
        // THE HISTORY OF THE WIDTH, KEPT BECAUSE EACH STEP IS A DIFFERENT LESSON. It was 64 while
        // the grouping id was a seventh field; it is the slab's own id, so it is read off the
        // address instead of stored. 56 while `length` and `block_id` were 64-bit fields holding
        // values the block-record encoder refuses above 2^30 and above `u16::MAX` respectively, 48
        // while `generation` was stored rather than derived, 40 while the slab id and the offset
        // were two 64-bit fields rather than two halves of one word, 32 while the routing bucket
        // was a field rather than the container's answer, 24 while the address carried an
        // `object_id` of its own, and 16 while it still carried these three. Every step before
        // this one took bytes out of the SYSTEM; this one moved them one level up, which is why it
        // is the first step in that list worth nothing.
        //
        // THIS PIN IS WHY THE SWEEP THAT MOVED THE OTHERS WAS INCOMPLETE. It lives in a test about
        // the checksum field, not in a footprint test, so a scan of the footprint files did not
        // reach it; and `cargo check` cannot see a width pin written as `assert_eq!` in a test
        // body. That sentence was written as a prediction about the next width change. It came
        // true on this one: this line was the single assertion the whole change missed, and the
        // full suite is what caught it -- nothing else could have.
        assert_eq!(std::mem::size_of::<BlockAddress>(), 8);
        assert_eq!(std::mem::size_of::<ElementEntry>(), 16);
    }

    #[test]
    fn block_address_checksum_rejects_corrupt_slab_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let address = store.append(b"verified-block").unwrap();
        // The address no longer carries a digest. The block does, and a read still verifies
        // against it -- corrupting the slab below must still be caught.
        assert_eq!(store.read(&address).unwrap(), b"verified-block");

        let path = slab_path(dir.path(), address.block_slab_id());
        let mut slab = fs::read(&path).unwrap();
        *slab.last_mut().unwrap() ^= 0xff;
        fs::write(path, slab).unwrap();
        let err = store.read(&address).unwrap_err();
        assert!(matches!(err, BlockStoreError::ChecksumMismatch { .. }));
    }

    // shared-corpus: storage_object_page_bucket_agreement_surfaces;
    #[test]
    fn block_address_matches_compact_slab_metadata_contract() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let address = store
            .append_with_block_metadata(b"address-contract", Some(4242), Some(17))
            .unwrap();

        assert_eq!(address.block_slab_id(), 0);
        assert_eq!(address.offset(), 0);
        assert!(address.length() > b"address-contract".len() as u64);
        assert_eq!(address.block_id(), Some(0));
        // The append was handed 4242 as the object id and the address does not keep one. What it
        // keeps is the generation, which is the block id.
        assert_eq!(address.generation(), Some(0));
        assert_eq!(address.slab_id(), Some(0));
        assert_eq!(address.compact_slab_id(), Some(0));
        assert_eq!(address.compact_slab_offset(), Some(0));
        assert_eq!(address.compact_slab_address(), Some(0));
        let from_compact_slab = ElementEntry::from_compact_slab_address(
            address.compact_slab_address().unwrap(),
            address.length(),
        );
        assert_eq!(
            from_compact_slab.block_slab_id(),
            address.block_slab_id()
        );
        assert_eq!(from_compact_slab.offset(), address.offset());
        assert_eq!(from_compact_slab.length, address.length);
        assert_eq!(store.read(&address).unwrap(), b"address-contract");

        assert_eq!(
            serde_json::to_value(&address).unwrap().get("sha256"),
            None,
            "an index written now omits the digest; the block envelope carries it"
        );
    }

    #[test]
    fn block_slab_records_have_self_describing_envelope() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let address = store.append(b"enveloped-block").unwrap();
        let raw = store.read_slab(address.block_slab_id()).unwrap();

        assert_eq!(address.block_id(), Some(0));
        assert_eq!(store.read(&address).unwrap(), b"enveloped-block");
    }

    #[test]
    fn block_id_mismatch_rejects_corrupt_address_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let mut address = store.append(b"identity-checked-block").unwrap();
        address.set_block_id(Some(address.block_id().unwrap() + 1));

        let err = store.read(&address).unwrap_err();
        assert!(matches!(err, BlockStoreError::CorruptBlockEnvelope { .. }));
    }

    #[test]
    fn a_slab_descriptor_carries_the_same_number_twice() {
        // A descriptor's `stored_slab_id` and its `block_slab_id` are ONE value under two names.
        // Every construction site says so: each one now writes the slab id itself into both,
        // which is what removing the identity helper made visible.
        //
        // `rolled_slabs_stamp_new_slab_ids` below pins that for an ADDRESS. This pins it for the
        // DESCRIPTOR, which is the struct that actually stores both, and where a caller picks
        // whichever name is nearer without it mattering today.
        //
        // Removing either field is a wire change -- both serialize and the compat corpora carry
        // them -- so the duplication stays. What must not happen is the two diverging quietly.
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.append(b"first").unwrap();
        store.roll_slab().unwrap();
        store.append(b"second").unwrap();

        let descriptors = store.slab_descriptors();
        assert!(
            descriptors.len() >= 2,
            "the roll should give at least two descriptors, got {}",
            descriptors.len()
        );
        for descriptor in &descriptors {
            assert_eq!(
                descriptor.stored_slab_id, descriptor.block_slab_id,
                "one unit, one id: stored_slab_id and block_slab_id must never diverge"
            );
        }
    }

    /// The stored id IS the slab id -- but across DESERIALIZATION that is trusted, not enforced,
    /// and the route where it is trusted hardest is the one an open deliberately does not look at.
    ///
    /// `a_slab_descriptor_carries_the_same_number_twice` pins the invariant on the paths that
    /// COMPUTE it: every one of them writes the slab id itself, so a descriptor this process
    /// builds cannot diverge. The manifest is the hole. `stored_slab_id` serializes, under the
    /// older `band_id` key, and `load_slab_manifest_at` keeps whatever number the file carried.
    ///
    /// Consumers then read that stored number instead of recomputing it: `gc_utility_candidates`
    /// groups slabs by it in two places, and `compute_slab_usage` keys its per-slab usage rows by
    /// it. Two slabs carrying one id are summed together there, so each one's GC utility is
    /// scored against the other one's bytes.
    ///
    /// THE ROUTE THIS GUARD EXISTS FOR IS THE SKIP. Re-inspecting a sealed slab whose size and
    /// mtime still match what it was verified against is the bulk of a cold open, so by default
    /// (`TS_REVERIFY_ALL_SLABS` unset) it is not done, and the descriptor is carried over from
    /// the manifest untouched. An earlier shape of this test opened the store TWICE and asserted
    /// the property. That reads as a guard and is not one: the stamp that arms the skip is
    /// written by the second open and only persisted afterwards, so that test skipped ZERO slabs
    /// and proved nothing about the route its own comment named. It takes THREE opens, and the
    /// skipped count is asserted non-zero HERE, as a denominator, before any property is.
    ///
    /// No manifest is believed to carry a divergent id today -- the historical grouping value was
    /// the identity too, because the grouping size and the slab size were never configured
    /// differently. This pins the consequence rather than the belief, and it is the guard the
    /// consolidation of the two names is judged against: the code now says slab everywhere, the
    /// manifest still says band, and this is where those two meet.
    #[test]
    fn a_stored_slab_id_that_disagrees_with_its_descriptor_is_normalised_on_load() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.append(b"first").unwrap();
        store.roll_slab().unwrap();
        store.append(b"second-is-a-little-longer").unwrap();
        store.roll_slab().unwrap();
        store.append(b"third").unwrap();
        drop(store);

        // OPEN TWO. The one that inspects the sealed slabs, stamps
        // `verified_source_mtime_unix_ms` onto their descriptors and writes the manifest out.
        // It skips nothing -- which is exactly why a two-open test exercises nothing.
        let warm = BlockStore::new(dir.path());
        assert_eq!(
            warm.slabs_skipped_reinspection_on_open(),
            0,
            "the second open cannot skip anything yet: it is the one doing the stamping"
        );
        drop(warm);

        let manifest_path = slab_manifest_path(dir.path());
        let mut manifest = read_manifest_for_test(&manifest_path);

        // DENOMINATOR: the manifest really has descriptors, and they really agree to begin with.
        //
        // READ AS A TYPE. The keys this used to spell out by string -- `slabs`, `stored_slab_id`,
        // `block_segment_id` -- are fields now, so a rename is a compile error here instead of a
        // test that quietly stops matching.
        assert!(
            manifest.slabs.len() >= 3,
            "the manifest must really carry descriptors: {:?}",
            manifest.slabs
        );
        for slab in manifest.slabs.iter() {
            assert_eq!(
                slab.stored_slab_id, slab.block_slab_id,
                "they agree before the edit"
            );
        }

        // Make EVERY descriptor disagree, exactly as a grouping id would have. The active slab is
        // always inspected and would be rewritten whatever this file said; the two sealed ones
        // are the point.
        for slab in manifest.slabs.iter_mut() {
            slab.stored_slab_id = 999;
        }
        write_manifest_for_test(&manifest_path, &manifest);

        // OPEN THREE. Editing the manifest does not touch the slab files, so every sealed slab
        // still matches what its descriptor was verified against and takes the skip.
        let reopened = BlockStore::new(dir.path());

        // THE DENOMINATOR FOR THE ROUTE, asserted BEFORE the property. Without it, a change that
        // quietly stopped skipping -- or a default that went back to re-verifying everything --
        // would leave everything below passing while covering nothing at all.
        let skipped = reopened.slabs_skipped_reinspection_on_open();
        assert!(
            skipped > 0,
            "this guard must actually exercise the skip route, and it skipped {skipped} slabs"
        );

        let descriptors = reopened.slab_descriptors();
        assert!(
            descriptors.len() >= 3,
            "the reopened store must really have loaded the descriptors: {descriptors:?}"
        );
        let divergent = descriptors
            .iter()
            .filter(|descriptor| descriptor.stored_slab_id != descriptor.block_slab_id)
            .collect::<Vec<_>>();

        // THE ANSWER: the open NORMALISES it. `reconcile_slab_manifest_with_disk` ends with a
        // sweep over EVERY descriptor, not merely the ones it re-read, so a manifest cannot
        // smuggle in a grouping the rest of the code would then honour.
        assert!(
            divergent.is_empty(),
            "a divergent stored band id must not survive the load, and {skipped} slabs took the \
             skip route on this open: {divergent:?}"
        );

        // AND THE CONSEQUENCE, at the consumer that groups by the stored value. Each slab is its
        // own group, so each candidate's group bytes are its own bytes and no one else's. Under a
        // shared id the two collectable slabs report each other's bytes as their group total and
        // their GC utility is scored against the wrong denominator.
        let candidates = reopened
            .gc_utility_candidates(2, Vec::<u64>::new())
            .unwrap();
        assert!(
            candidates.len() >= 2,
            "the consequence needs at least two collectable slabs: {candidates:?}"
        );
        for candidate in &candidates {
            assert_eq!(
                candidate.total_bytes, candidate.bytes,
                "each slab is its own group, so its group bytes are its own: {candidate:?}"
            );
        }
    }

    /// THE FILE THE STORE WRITES IS THE BINARY SHAPE, AND THE STORE CAN READ WHAT IT WROTE.
    ///
    /// The manifest used to be JSON, and this guard asserted which key spellings reached disk,
    /// because serde writes one name per field and a renamed Rust field changed the bytes with
    /// nothing at the type level to notice. A protobuf file has no names to drift: what reaches
    /// disk is a field number, and `the_stored_field_numbers_do_not_move` pins those against a
    /// byte fixture. What is left for this test to say is that the writer really does write the
    /// binary shape and that a store reopens from it.
    #[test]
    fn a_written_manifest_is_the_binary_shape_and_reopens() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.append(b"first").unwrap();
        store.roll_slab().unwrap();
        store.append(b"second").unwrap();
        store.sync_durable().unwrap();
        drop(store);

        let raw = fs::read(slab_manifest_path(dir.path())).expect("the manifest must be on disk");

        // It is not a JSON document: the JSON writer is gone, and a file that parsed as JSON would
        // mean a second writer had come back. The decode below is the positive half.
        assert!(
            serde_json::from_slice::<serde_json::Value>(&raw).is_err(),
            "the manifest must not be a JSON document: {:?}",
            &raw[..raw.len().min(16)]
        );

        // DENOMINATOR: it holds descriptors, so the round trip below is about something.
        let manifest = super::slab_manifest_wire::decode_slab_manifest(&raw)
            .expect("what the store wrote must decode");
        assert!(
            manifest.slabs.len() >= 2,
            "this guard needs descriptors to look at, and found {}: {manifest:?}",
            manifest.slabs.len()
        );

        let reopened = BlockStore::new(dir.path());
        let descriptors = reopened.slab_descriptors();
        assert_eq!(
            descriptors.len(),
            manifest.slabs.len(),
            "every descriptor on disk must come back: {descriptors:?}"
        );
    }

    #[test]
    fn rolled_slabs_stamp_new_slab_ids() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let first = store.append(b"first-slab").unwrap();
        let roll = store.roll_slab().unwrap();
        let second = store.append(b"second-slab").unwrap();

        assert_eq!(first.slab_id(), Some(first.block_slab_id()));
        assert_eq!(second.slab_id(), Some(second.block_slab_id()));
        assert_eq!(second.slab_id(), Some(roll.new_block_slab_id));
        assert_ne!(first.slab_id(), second.slab_id());
    }

    #[test]
    fn slab_manifest_tracks_roll_reopen_gc_and_purge() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let first = store.append(b"first-slab").unwrap();
        store.roll_slab().unwrap();
        let second = store.append(b"second-slab").unwrap();

        let slabs = store.slab_descriptors();
        assert_eq!(slabs.len(), 2);
        assert_eq!(slabs[0].block_slab_id, first.block_slab_id());
        assert_eq!(slabs[0].state, BlockStoreSlabState::Sealed);
        assert_eq!(slabs[0].first_block_id, first.block_id());
        assert_eq!(slabs[0].last_block_id, first.block_id());
        assert!(slabs[0].created_unix_ms.is_some());
        assert!(slabs[0].updated_unix_ms.is_some());
        assert_eq!(slabs[1].block_slab_id, second.block_slab_id());
        assert_eq!(slabs[1].state, BlockStoreSlabState::Active);
        assert_eq!(slabs[1].first_block_id, second.block_id());
        assert_eq!(slabs[1].last_block_id, second.block_id());
        assert!(slabs[1].created_unix_ms.is_some());
        assert!(slabs[1].updated_unix_ms.is_some());
        assert!(slab_manifest_path(dir.path()).exists());
        let initial_summary = store.slab_summary();
        assert_eq!(initial_summary.sealed_slabs, 1);
        assert_eq!(initial_summary.active_slabs, 1);
        assert_eq!(initial_summary.delayed_destroy_slabs, 0);
        assert_eq!(initial_summary.purged_slabs, 0);
        assert_eq!(
            initial_summary.sealed_physical_bytes,
            slabs[0].physical_bytes
        );
        assert_eq!(
            initial_summary.active_physical_bytes,
            slabs[1].physical_bytes
        );
        assert_eq!(
            initial_summary.live_physical_bytes,
            slabs[0].physical_bytes + slabs[1].physical_bytes
        );
        assert_eq!(initial_summary.reclaimable_physical_bytes, 0);
        assert!(initial_summary.oldest_known_slab_unix_ms.is_some());
        assert!(initial_summary.oldest_known_slab_age_ms.is_some());
        assert!(initial_summary.oldest_live_slab_unix_ms.is_some());
        assert!(initial_summary.oldest_live_slab_age_ms.is_some());
        assert!(initial_summary.oldest_reclaimable_slab_unix_ms.is_none());
        assert!(initial_summary.oldest_reclaimable_slab_age_ms.is_none());
        let initial_slab_usage = store.slab_usage();
        assert_eq!(initial_slab_usage.len(), 2);
        assert_eq!(initial_slab_usage[0].stored_slab_id, slabs[0].stored_slab_id);
        assert_eq!(
            initial_slab_usage[0].block_slab_id,
            slabs[0].block_slab_id
        );
        assert_eq!(
            initial_slab_usage[0].block_store_used_bytes,
            slabs[0].physical_bytes
        );
        assert_eq!(
            initial_slab_usage[0].live_block_store_used_bytes,
            slabs[0].physical_bytes
        );
        assert_eq!(initial_slab_usage[0].reclaimable_block_store_used_bytes, 0);
        assert_eq!(initial_slab_usage[0].purged_block_store_used_bytes, 0);

        let reopened = BlockStore::new(dir.path());
        let reopened_slabs = reopened.slab_descriptors();
        assert_eq!(reopened_slabs.len(), slabs.len());
        // The slab must survive a reopen unchanged. `verified_source_mtime_unix_ms` is excluded
        // because it is not part of the slab: it records when the descriptor was last checked
        // against the file, and the two sides differ on that for a good reason, asserted below.
        let strip = |slab: &BlockStoreSlabDescriptor| {
            let mut slab = slab.clone();
            slab.verified_source_mtime_unix_ms = None;
            slab
        };
        assert_eq!(strip(&reopened_slabs[0]), strip(&slabs[0]));
        // The original store wrote and sealed this slab without ever inspecting it, so it has
        // nothing verified to record; the reopen reconciled, which inspected it, so it does.
        assert!(
            slabs[0].verified_source_mtime_unix_ms.is_none(),
            "a slab this process only wrote has not been verified by inspection: {:?}",
            slabs[0]
        );
        assert!(
            reopened_slabs[0].verified_source_mtime_unix_ms.is_some(),
            "reopening inspected this slab, so the identity it verified should be recorded: {:?}",
            reopened_slabs[0]
        );
        assert_eq!(
            reopened_slabs[1].block_slab_id,
            slabs[1].block_slab_id
        );
        assert_eq!(reopened_slabs[1].state, slabs[1].state);
        assert_eq!(
            reopened_slabs[1].physical_bytes,
            slabs[1].physical_bytes
        );
        assert_eq!(reopened_slabs[1].logical_bytes, slabs[1].logical_bytes);
        assert_eq!(
            reopened_slabs[1].created_unix_ms,
            slabs[1].created_unix_ms
        );
        assert!(reopened_slabs[1].updated_unix_ms >= slabs[1].updated_unix_ms);

        let report = reopened
            .gc_slabs_before_with_live_refs_delayed_destroy(1, std::iter::empty())
            .unwrap();
        assert_eq!(report.delayed_destroy_block_slab_ids, vec![0]);
        let delayed = reopened.slab_descriptors();
        assert_eq!(delayed[0].state, BlockStoreSlabState::DelayedDestroy);
        assert!(delayed[0].physical_bytes > 0);
        assert_eq!(delayed[0].created_unix_ms, slabs[0].created_unix_ms);
        assert!(delayed[0].updated_unix_ms >= slabs[0].updated_unix_ms);
        assert_eq!(delayed[1].state, BlockStoreSlabState::Active);
        let delayed_summary = reopened.slab_summary();
        assert_eq!(delayed_summary.delayed_destroy_slabs, 1);
        assert_eq!(delayed_summary.active_slabs, 1);
        assert_eq!(
            delayed_summary.delayed_destroy_physical_bytes,
            delayed[0].physical_bytes
        );
        assert_eq!(
            delayed_summary.reclaimable_physical_bytes,
            delayed[0].physical_bytes
        );
        assert_eq!(
            delayed_summary.live_physical_bytes,
            delayed[1].physical_bytes
        );
        assert!(delayed_summary.oldest_known_slab_unix_ms.is_some());
        assert!(delayed_summary.oldest_live_slab_unix_ms.is_some());
        assert_eq!(
            delayed_summary.oldest_reclaimable_slab_unix_ms,
            delayed[0].updated_unix_ms
        );
        assert!(delayed_summary.oldest_reclaimable_slab_age_ms.is_some());
        let delayed_slab_usage = reopened.slab_usage();
        let delayed_first = delayed_slab_usage
            .iter()
            .find(|slab| slab.block_slab_id == first.block_slab_id())
            .unwrap();
        assert_eq!(
            delayed_first.reclaimable_block_store_used_bytes,
            delayed[0].physical_bytes
        );
        assert_eq!(delayed_first.live_block_store_used_bytes, 0);

        let purge = reopened
            .purge_delayed_destroy_slabs_older_than(0)
            .unwrap();
        assert_eq!(purge.purged_block_slab_ids, vec![0]);
        assert!(purge.purged_physical_bytes > 0);
        let purged = BlockStore::new(dir.path()).slab_descriptors();
        assert_eq!(purged[0].state, BlockStoreSlabState::Purged);
        assert_eq!(purged[0].created_unix_ms, slabs[0].created_unix_ms);
        assert!(purged[0].updated_unix_ms >= delayed[0].updated_unix_ms);
        assert_eq!(purged[1].state, BlockStoreSlabState::Active);
        let purged_summary = BlockStore::new(dir.path()).slab_summary();
        assert_eq!(purged_summary.purged_slabs, 1);
        assert_eq!(purged_summary.active_slabs, 1);
        assert_eq!(
            purged_summary.purged_physical_bytes,
            purged[0].physical_bytes
        );
        assert_eq!(purged_summary.live_physical_bytes, purged[1].physical_bytes);
        assert_eq!(purged_summary.reclaimable_physical_bytes, 0);
        let purged_slab_usage = BlockStore::new(dir.path()).slab_usage();
        let purged_first = purged_slab_usage
            .iter()
            .find(|slab| slab.block_slab_id == first.block_slab_id())
            .unwrap();
        assert_eq!(
            purged_first.purged_block_store_used_bytes,
            purged[0].physical_bytes
        );
        assert_eq!(purged_first.reclaimable_block_store_used_bytes, 0);
        assert!(purged_summary.oldest_known_slab_unix_ms.is_some());
        assert!(purged_summary.oldest_live_slab_unix_ms.is_some());
        assert!(purged_summary.oldest_reclaimable_slab_unix_ms.is_none());
        assert!(purged_summary.oldest_reclaimable_slab_age_ms.is_none());
    }

    #[test]
    fn legacy_missing_slab_manifest_rebuilds_from_existing_slabs() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let first = store.append(b"first-slab").unwrap();
        store.roll_slab().unwrap();
        let second = store.append(b"second-slab").unwrap();
        let dir = legacy_slab_fixture(dir.path());

        let rebuilt = BlockStore::new(dir.path());
        let slabs = rebuilt.slab_descriptors();

        assert_eq!(slabs.len(), 2);
        assert_eq!(slabs[0].block_slab_id, first.block_slab_id());
        assert_eq!(slabs[0].state, BlockStoreSlabState::Sealed);
        assert_eq!(slabs[0].first_block_id, first.block_id());
        assert_eq!(slabs[0].last_block_id, first.block_id());
        assert!(slabs[0].created_unix_ms.is_some());
        assert!(slabs[0].updated_unix_ms.is_some());
        assert_eq!(slabs[1].block_slab_id, second.block_slab_id());
        assert_eq!(slabs[1].state, BlockStoreSlabState::Active);
        assert_eq!(slabs[1].first_block_id, second.block_id());
        assert_eq!(slabs[1].last_block_id, second.block_id());
        assert!(slabs[1].created_unix_ms.is_some());
        assert!(slabs[1].updated_unix_ms.is_some());
        assert!(slab_manifest_path(dir.path()).exists());

        let report = rebuilt.stream_backed_slab_runtime_report().unwrap();
        assert!(report.runtime_ready, "{report:?}");
        assert_eq!(report.slab_lifecycle_states, vec!["active", "sealed"]);
        assert!(report.slab_manifest_ready);
        assert!(report.slab_manifest_rebuild_ready);
        assert!(report.slab_stats_ready);
        assert_eq!(report.slab_usage.len(), 2);
        assert_eq!(
            report
                .slab_usage
                .iter()
                .map(|slab| slab.block_store_used_bytes)
                .sum::<u64>(),
            report.physical_bytes
        );
        assert!(!report.slab_manifest_reconciled_on_open);
        assert!(report.slab_manifest_disk_consistent);
        assert_eq!(report.manifest_missing_stream_slabs, 0);
        assert_eq!(report.manifest_extra_stream_slabs, 0);
        assert_eq!(report.corrupt_slab_count, 0);
        assert_eq!(report.partial_slab_count, 0);
        assert!(report.partial_slab_recovery_ready);
        assert_eq!(report.readable_prefix_physical_bytes, report.physical_bytes);
    }

    // shared-corpus: storage_stream_partial_band_rebuild;
    #[test]
    fn partial_slab_manifest_rebuild_preserves_readable_prefix_and_reports_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let first_payload = b"sealed-readable-prefix".repeat(64);
        let first = store.append(&first_payload).unwrap();
        store.roll_slab().unwrap();
        let second = store.append(b"active-clean-tail").unwrap();

        let first_slab = slab_path(dir.path(), first.block_slab_id());
        let readable_prefix = fs::metadata(&first_slab).unwrap().len();
        OpenOptions::new()
            .append(true)
            .open(&first_slab)
            .unwrap()
            .write_all(b"partial-corrupt-tail")
            .unwrap();
        let dir = legacy_slab_fixture(dir.path());

        let rebuilt = BlockStore::new(dir.path());
        assert_eq!(rebuilt.read(&first).unwrap(), first_payload);
        assert_eq!(rebuilt.read(&second).unwrap(), b"active-clean-tail");

        let slabs = rebuilt.slab_descriptors();
        let sealed = slabs
            .iter()
            .find(|slab| slab.block_slab_id == first.block_slab_id())
            .unwrap();
        assert_eq!(sealed.state, BlockStoreSlabState::Sealed);
        assert!(sealed.has_corruption);
        assert_eq!(sealed.first_error_offset, Some(readable_prefix));
        assert_eq!(sealed.readable_prefix_physical_bytes, readable_prefix);
        assert_eq!(sealed.first_block_id, first.block_id());
        assert_eq!(sealed.last_block_id, first.block_id());
        assert!(sealed
            .first_error
            .as_deref()
            .unwrap_or_default()
            .contains("mixed raw bytes"));
        assert!(slab_manifest_path(dir.path()).exists());

        let report = rebuilt.stream_backed_slab_runtime_report().unwrap();
        assert!(!report.runtime_ready, "{report:?}");
        assert!(report.slab_manifest_ready);
        assert!(report.slab_manifest_rebuild_ready);
        assert!(!report.slab_manifest_reconciled_on_open);
        assert!(report.slab_manifest_disk_consistent);
        assert_eq!(report.manifest_missing_stream_slabs, 0);
        assert_eq!(report.manifest_extra_stream_slabs, 0);
        assert_eq!(report.slab_lifecycle_states, vec!["active", "sealed"]);
        assert_eq!(report.corrupt_slab_count, 1);
        assert_eq!(report.partial_slab_count, 1);
        assert_eq!(
            report.readable_prefix_physical_bytes,
            readable_prefix + second.length()
        );
        assert!(report.partial_slab_recovery_ready);
        assert!(!report.envelope_checksum_ready);
        assert!(report
            .blockers
            .iter()
            .any(|blocker| blocker.contains("readable prefix was preserved")));
    }

    #[test]
    fn logical_block_range_skips_record_envelopes_across_blocks() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.append(b"abc").unwrap();
        store.append(b"def").unwrap();

        assert_eq!(store.read_logical_range(0, 1, 4).unwrap(), b"bcde");
    }

    #[test]
    fn read_range_and_logical_range_drive_shared_slab_read_through() {
        // On-demand lazy recovery must cover slab-report / streaming reads too:
        // read_range and read_logical_range on a metadata-only restored node must pull a
        // not-yet-fetched checkpoint slab from shared storage on first access (previously
        // they hit a local File::open miss instead of the shared read-through).
        #[derive(Debug)]
        struct OneSlabSource {
            block_slab_id: u64,
            bytes: Vec<u8>,
        }
        impl SharedSlabSource for OneSlabSource {
            fn fetch_slab(&self, block_slab_id: u64) -> Result<Option<Vec<u8>>, BlockStoreError> {
                Ok((block_slab_id == self.block_slab_id).then(|| self.bytes.clone()))
            }
        }

        // Producer writes a real slab; capture its raw bytes to serve lazily to fresh nodes.
        let producer_dir = tempfile::tempdir().unwrap();
        let producer = BlockStore::new(producer_dir.path());
        producer.append(b"abc").unwrap();
        producer.append(b"def").unwrap();
        let raw = producer.read_slab(0).unwrap();
        drop(producer);

        // read_range: fresh node, slab absent locally, shared source attached.
        let range_dir = tempfile::tempdir().unwrap();
        let range_node = BlockStore::new(range_dir.path());
        range_node.attach_shared_slab_source(Arc::new(OneSlabSource {
            block_slab_id: 0,
            bytes: raw.clone(),
        }));
        assert!(
            !range_node.slab_ids().unwrap().contains(&0),
            "slab must not be installed before the range read"
        );
        assert_eq!(range_node.stats().shared_slab_fetches, 0);
        let raw_prefix = range_node.read_range(0, 0, 3).unwrap();
        assert_eq!(
            range_node.stats().shared_slab_fetches, 1,
            "read_range must fetch the missing slab exactly once"
        );
        assert_eq!(raw_prefix.len(), 3);
        assert_eq!(raw, range_node.read_slab(0).unwrap());
        // Cached now: a second range read must not re-fetch.
        let _ = range_node.read_range(0, 0, 3).unwrap();
        assert_eq!(
            range_node.stats().shared_slab_fetches, 1,
            "cached slab: no re-fetch"
        );

        // read_logical_range: independent fresh node so its fetch count starts at 0.
        let logical_dir = tempfile::tempdir().unwrap();
        let logical_node = BlockStore::new(logical_dir.path());
        logical_node.attach_shared_slab_source(Arc::new(OneSlabSource {
            block_slab_id: 0,
            bytes: raw.clone(),
        }));
        assert_eq!(logical_node.stats().shared_slab_fetches, 0);
        let logical = logical_node.read_logical_range(0, 1, 4).unwrap();
        assert_eq!(
            logical_node.stats().shared_slab_fetches, 1,
            "read_logical_range must fetch the missing slab exactly once"
        );
        assert_eq!(logical, b"bcde");
    }

        /// A record written by the streaming encoder must still decode, and vice versa.
    ///
    /// The block-record encoder used to build a zstd compressor per call; it now holds one per
    /// thread, which removed about 80% of what a write allocates. The two APIs frame a stream
    /// differently, so the STORED BYTES changed -- and a stored-byte change is only safe if a
    /// record written by either build reads on either.
    ///
    /// This pins that both ways round, which a round-trip test through one encoder cannot: it
    /// would pass just as happily if the format had shifted under it.
    #[test]
    fn block_records_written_by_either_encoder_decode() {
        let payload: Vec<u8> = (0..4096u32).map(|i| ((i * 7 + (i >> 3)) % 251) as u8).collect();
        let level = 3;

        // What the old encoder produced, byte for byte.
        let streaming = zstd::stream::encode_all(std::io::Cursor::new(&payload[..]), level)
            .expect("streaming encode");
        // What the held compressor produces now.
        let bulk = {
            let mut compressor = zstd::bulk::Compressor::new(level).expect("compressor");
            compressor.compress(&payload).expect("bulk encode")
        };

        assert_ne!(
            streaming, bulk,
            "if these ever match, this test is no longer proving anything and should be removed"
        );

        // The decode path a reader takes, given the exact payload length from the header.
        for (label, blob) in [("streaming", &streaming), ("bulk", &bulk)] {
            let mut decompressor = zstd::bulk::Decompressor::new().expect("decompressor");
            let back = decompressor
                .decompress(blob, payload.len())
                .unwrap_or_else(|error| panic!("{label} record failed the bulk decode: {error}"));
            assert_eq!(back, payload, "{label} record decoded to the wrong bytes");

            // And the streaming fallback the decoder uses above its size ceiling.
            let back = zstd::stream::decode_all(std::io::Cursor::new(&blob[..]))
                .unwrap_or_else(|error| panic!("{label} record failed the streaming decode: {error}"));
            assert_eq!(back, payload, "{label} record decoded to the wrong bytes");
        }
    }

    #[test]
    fn compressed_block_records_round_trip_and_remain_logical() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let first_payload = b"prefix-".repeat(80);
        let second_payload = b"suffix-".repeat(80);
        let first = store.append(&first_payload).unwrap();
        let second = store.append(&second_payload).unwrap();
        let raw = store.read_slab(first.block_slab_id()).unwrap();

        assert!(first.length() < (record::BLOCK_RECORD_HEADER_LEN + first_payload.len()) as u64);
        assert!(second.length() < (record::BLOCK_RECORD_HEADER_LEN + second_payload.len()) as u64);
        assert_eq!(store.read(&first).unwrap(), first_payload);
        assert_eq!(store.read(&second).unwrap(), second_payload);

        let logical_offset = first_payload.len() as u64 - 3;
        let logical = store
            .read_logical_range(first.block_slab_id(), logical_offset, 12)
            .unwrap();
        let mut expected = Vec::new();
        expected.extend_from_slice(&first_payload[first_payload.len() - 3..]);
        expected.extend_from_slice(&second_payload[..9]);
        assert_eq!(logical, expected);
        assert_eq!(record::block_record_compression_byte(&raw), BLOCK_RECORD_COMPRESSION_ZSTD);

        let stats = store.stats();
        assert_eq!(stats.writes, 2);
        assert_eq!(
            stats.logical_bytes_written,
            (first_payload.len() + second_payload.len()) as u64
        );
        assert_eq!(stats.compressed_records_written, 2);
        assert_eq!(stats.compressed_records_read, 4);
        assert!(stats.compression_bytes_saved > 0);
        assert!(stats.bytes_written < stats.logical_bytes_written);
        assert!(stats.logical_bytes_read >= stats.bytes_read);
    }

    // shared-corpus: storage_stream_backed_band_runtime;
    #[test]
    fn stream_backed_slab_runtime_report_covers_roll_read_manifest_and_delayed_destroy() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let first_payload = b"slab-stream-first-".repeat(96);
        let second_payload = b"slab-stream-second-".repeat(96);
        let first = store
            .append_with_block_metadata(&first_payload, Some(11), Some(7))
            .unwrap();
        let second = store
            .append_with_block_metadata(&second_payload, Some(12), Some(7))
            .unwrap();
        assert_eq!(first.block_slab_id(), second.block_slab_id());

        let logical_offset = first_payload.len() as u64 - 8;
        let logical = store
            .read_logical_range(first.block_slab_id(), logical_offset, 16)
            .unwrap();
        let mut expected = Vec::new();
        expected.extend_from_slice(&first_payload[first_payload.len() - 8..]);
        expected.extend_from_slice(&second_payload[..8]);
        assert_eq!(logical, expected);

        let roll = store.roll_slab().unwrap();
        let third_payload = b"slab-stream-third-".repeat(96);
        let third = store
            .append_with_block_metadata(&third_payload, Some(13), Some(8))
            .unwrap();
        assert_eq!(third.block_slab_id(), roll.new_block_slab_id);
        let before_gc = store.stream_backed_slab_runtime_report().unwrap();
        assert!(before_gc.runtime_ready, "{before_gc:?}");
        assert_eq!(before_gc.active_slabs, 1);
        assert_eq!(before_gc.sealed_slabs, 1);
        assert_eq!(before_gc.slab_lifecycle_states, vec!["active", "sealed"]);
        assert_eq!(before_gc.stream_record_count, 3);
        assert_eq!(before_gc.first_block_id, first.block_id());
        assert_eq!(before_gc.last_block_id, third.block_id());
        assert!(before_gc.block_id_continuity_ready);
        assert!(before_gc.slab_manifest_rebuild_ready);
        assert!(before_gc.slab_stats_ready);
        assert_eq!(before_gc.slab_usage.len(), 2);
        assert_eq!(
            before_gc
                .slab_usage
                .iter()
                .map(|slab| slab.block_store_used_bytes)
                .sum::<u64>(),
            before_gc.physical_bytes
        );
        assert!(before_gc.logical_stream_bytes_read >= 16);
        assert!(before_gc.slab_state_transition_count >= 2);

        let delayed = store
            .gc_slabs_before_with_live_refs_delayed_destroy(
                roll.new_block_slab_id,
                [roll.new_block_slab_id],
            )
            .unwrap();
        assert_eq!(
            delayed.delayed_destroy_block_slab_ids,
            vec![roll.previous_block_slab_id]
        );

        let reopened = BlockStore::new(dir.path());
        assert_eq!(reopened.read(&third).unwrap(), third_payload);
        let report = reopened.stream_backed_slab_runtime_report().unwrap();
        assert!(report.runtime_ready, "{report:?}");
        assert_eq!(report.active_slabs, 1);
        assert_eq!(report.delayed_destroy_slabs, 1);
        assert_eq!(
            report.slab_lifecycle_states,
            vec!["active", "delayed_destroy"]
        );
        assert!(report.slab_count >= 2);
        assert!(report.stream_slab_count >= 1);
        assert!(report.logical_stream_read_ready);
        assert!(report.append_roll_ready);
        assert!(report.slab_manifest_ready);
        assert!(report.slab_manifest_rebuild_ready);
        assert!(report.slab_stats_ready);
        assert!(report
            .slab_usage
            .iter()
            .any(|slab| slab.state == BlockStoreSlabState::DelayedDestroy
                && slab.reclaimable_block_store_used_bytes > 0));
        assert!(report
            .slab_usage
            .iter()
            .any(|slab| slab.state == BlockStoreSlabState::Active
                && slab.live_block_store_used_bytes > 0));
        assert!(report.envelope_checksum_ready);
        assert!(report.compression_stream_ready);
        assert!(report.delayed_destroy_ready);
        assert!(!report.purge_lifecycle_ready);
        assert!(report.logical_bytes >= third_payload.len() as u64);
        assert_eq!(report.stream_record_count, 1);
        assert_eq!(report.first_block_id, third.block_id());
        assert_eq!(report.last_block_id, third.block_id());
        assert!(report.block_id_continuity_ready);
        assert!(report.blockers.is_empty());
        assert!(report
            .evidence
            .iter()
            .any(|item| item.contains("logical stream reads span records")));
        assert!(report
            .evidence
            .iter()
            .any(|item| item.contains("page-id continuity")));

        let purge = reopened
            .purge_delayed_destroy_slabs_older_than(0)
            .unwrap();
        assert_eq!(
            purge.purged_block_slab_ids,
            vec![roll.previous_block_slab_id]
        );
        let purged = BlockStore::new(dir.path())
            .stream_backed_slab_runtime_report()
            .unwrap();
        assert!(purged.runtime_ready, "{purged:?}");
        assert_eq!(purged.active_slabs, 1);
        assert_eq!(purged.delayed_destroy_slabs, 0);
        assert_eq!(purged.purged_slabs, 1);
        assert_eq!(purged.slab_lifecycle_states, vec!["active", "purged"]);
        assert!(purged.slab_stats_ready);
        assert!(purged
            .slab_usage
            .iter()
            .any(|slab| slab.state == BlockStoreSlabState::Purged
                && slab.purged_block_store_used_bytes > 0));
        assert!(purged.purge_lifecycle_ready);
        assert!(purged.append_roll_ready);
        assert!(purged.block_id_continuity_ready);
    }

    #[test]
    fn slab_reports_describe_block_counts_bytes_and_compression() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let first_payload = b"prefix-".repeat(80);
        let second_payload = b"suffix-".repeat(80);
        let first = store.append(&first_payload).unwrap();
        let second = store.append(&second_payload).unwrap();

        let reports = store.slab_reports().unwrap();

        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].block_slab_id, first.block_slab_id());
        assert_eq!(reports[0].physical_bytes, first.length() + second.length());
        assert_eq!(
            reports[0].logical_bytes,
            (first_payload.len() + second_payload.len()) as u64
        );
        assert_eq!(reports[0].block_count, 2);
        assert_eq!(reports[0].compressed_records, 2);
        assert_eq!(
            reports[0].readable_prefix_physical_bytes,
            reports[0].physical_bytes
        );
        assert!(!reports[0].has_corruption);
        assert_eq!(reports[0].first_error_offset, None);
        assert_eq!(reports[0].first_block_id, first.block_id());
        assert_eq!(reports[0].last_block_id, second.block_id());
        assert_eq!(reports[0].block_index_count, 2);
        assert_eq!(reports[0].block_index_entries.len(), 2);
        assert_eq!(
            reports[0].block_index_entries[0].block_slab_id,
            first.block_slab_id()
        );
        assert_eq!(reports[0].block_index_entries[0].offset, first.offset());
        assert_eq!(reports[0].block_index_entries[0].length, first.length());
        assert_eq!(
            reports[0].block_index_entries[0].compact_slab_address,
            first.compact_slab_address()
        );
        assert_eq!(
            reports[0].block_index_entries[0].compact_slab_id,
            first.compact_slab_id()
        );
        assert_eq!(
            reports[0].block_index_entries[0].compact_slab_offset,
            first.compact_slab_offset()
        );
        assert_eq!(reports[0].block_index_entries[0].block_id, first.block_id());
        assert_eq!(
            reports[0].block_index_entries[0].block_size,
            first_payload.len() as u64
        );
        assert!(reports[0].block_index_entries[0].stored_size < first_payload.len() as u64);
        assert!(!reports[0].block_index_entries[0].dirty);
        assert!(!reports[0].block_index_entries[0].deleted);
        assert!(!reports[0].block_index_entries[0].block_in_log);
        assert_eq!(reports[0].block_index_entries[1].offset, second.offset());
        assert_eq!(reports[0].block_index_entries[1].length, second.length());
        assert_eq!(reports[0].block_index_entries[1].block_id, second.block_id());
        assert_eq!(reports[0].first_error, None);
    }

    #[test]
    fn slab_reports_capture_first_corrupt_record_error() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let first = store.append(b"healthy").unwrap();
        let second = store.append(b"damaged").unwrap();
        let path = slab_path(dir.path(), second.block_slab_id());
        let mut slab = fs::read(&path).unwrap();
        *slab.last_mut().unwrap() ^= 0xff;
        fs::write(path, slab).unwrap();

        let reports = store.slab_reports().unwrap();

        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].block_count, 1);
        assert_eq!(reports[0].logical_bytes, b"healthy".len() as u64);
        assert_eq!(reports[0].readable_prefix_physical_bytes, first.length());
        assert!(reports[0].has_corruption);
        assert_eq!(reports[0].first_error_offset, Some(first.length()));
        assert_eq!(reports[0].first_block_id, first.block_id());
        assert_eq!(reports[0].last_block_id, first.block_id());
        let error = reports[0]
            .first_error
            .as_ref()
            .expect("corrupt second record should be reported");
        assert!(error.contains("checksum") || error.contains("corrupt page envelope"));
    }

    #[test]
    fn corruption_only_scan_matches_detailed_slab_inspection() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let first = store.append(&b"compressible-record-".repeat(100)).unwrap();
        store.append(b"second record").unwrap();
        let path = slab_path(dir.path(), first.block_slab_id());
        let healthy = fs::read(&path).unwrap();
        let mut corrupted = healthy.clone();
        *corrupted.last_mut().unwrap() ^= 0xff;
        let mut truncated = healthy.clone();
        truncated.pop();
        for bytes in [healthy, corrupted, truncated, Vec::new(), b"legacy raw bytes".to_vec()] {
            fs::write(&path, bytes).unwrap();
            let expected = store.slab_reports().unwrap().into_iter()
                .filter(|report| report.has_corruption)
                .map(|report| report.block_slab_id)
                .collect::<Vec<_>>();
            assert_eq!(store.corrupt_slab_ids().unwrap(), expected);
        }
    }

    #[test]
    fn block_record_compression_policy_can_disable_or_raise_threshold() {
        let payload = b"policy-controlled-".repeat(80);

        let disabled_dir = tempfile::tempdir().unwrap();
        let disabled_store = BlockStore::with_options(
            disabled_dir.path(),
            BlockStoreOptions {
                compression_enabled: false,
                ..BlockStoreOptions::default()
            },
        );
        let disabled_address = disabled_store.append(&payload).unwrap();
        let disabled_raw = disabled_store
            .read_slab(disabled_address.block_slab_id())
            .unwrap();

        // Stated from the values that went in, because a varint header has no fixed length: it
        // is the fixed part, one varint per number, and the compression codec.
        let expected_header = record::BLOCK_RECORD_HEADER_LEN;
        assert_eq!(
            disabled_address.length(),
            (expected_header + payload.len()) as u64
        );
        assert_eq!(
            expected_header,
            record::BLOCK_RECORD_HEADER_LEN,
            "one header size, whatever the values"
        );
        assert_eq!(record::block_record_compression_byte(&disabled_raw), BLOCK_RECORD_COMPRESSION_NONE);
        assert_eq!(disabled_store.read(&disabled_address).unwrap(), payload);
        assert_eq!(disabled_store.stats().compressed_records_written, 0);
        assert_eq!(disabled_store.stats().compression_bytes_saved, 0);

        let threshold_dir = tempfile::tempdir().unwrap();
        let threshold_store = BlockStore::with_options(
            threshold_dir.path(),
            BlockStoreOptions {
                compression_min_bytes: payload.len() + 1,
                ..BlockStoreOptions::default()
            },
        );
        let threshold_address = threshold_store.append(&payload).unwrap();
        let threshold_raw = threshold_store
            .read_slab(threshold_address.block_slab_id())
            .unwrap();

        let threshold_header = record::BLOCK_RECORD_HEADER_LEN;
        assert_eq!(
            threshold_address.length(),
            (threshold_header + payload.len()) as u64
        );
        assert_eq!(record::block_record_compression_byte(&threshold_raw), BLOCK_RECORD_COMPRESSION_NONE);
        assert_eq!(threshold_store.read(&threshold_address).unwrap(), payload);
        assert_eq!(threshold_store.stats().compressed_records_written, 0);
        assert_eq!(threshold_store.stats().compression_bytes_saved, 0);
    }

    #[test]
    fn block_envelope_rejects_corrupt_compressed_payload() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let address = store.append(&b"compress-me-".repeat(80)).unwrap();
        let path = slab_path(dir.path(), address.block_slab_id());
        let mut slab = fs::read(&path).unwrap();
        *slab.last_mut().unwrap() ^= 0xff;
        fs::write(path, slab).unwrap();

        let err = store.read(&address).unwrap_err();
        assert!(matches!(
            err,
            BlockStoreError::ChecksumMismatch { .. } | BlockStoreError::CorruptBlockEnvelope { .. }
        ));
    }

    #[test]
    fn block_envelope_rejects_corrupt_header_lengths() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let address = store.append(b"header-checked-block").unwrap();
        let path = slab_path(dir.path(), address.block_slab_id());
        let mut slab = fs::read(&path).unwrap();
        // Make the block say it is far larger than the record holds. The size sits at a
        // constant offset now, so this corrupts the number itself rather than payload bytes,
        // which would only be caught by the checksum.
        let size_at = record::BLOCK_RECORD_LENGTH_OFFSET;
        slab[size_at] = 0xFF;
        slab[size_at + 1] = 0xFF;
        slab[size_at + 2] = 0xFF;
        slab[size_at + 3] = 0x3F;
        fs::write(path, slab).unwrap();

        let err = store.read(&address).unwrap_err();
        assert!(
            matches!(err, BlockStoreError::CorruptBlockEnvelope { .. }),
            "expected a corrupt envelope, got {err:?}"
        );
    }

    #[test]
    fn bytes_without_a_block_record_header_are_refused_so_a_zeroed_slab_cannot_read_back_clean() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let address = ElementEntry::from_parts(0, 0, b"alteredblock".len() as u64, None, None);
        // The bytes are installed through the store, so the slab's incarnation is published and
        // the only thing standing between them and a clean read is the record header.
        store.install_slab(address.block_slab_id(), b"alteredblock").unwrap();

        let err = store.read(&address).unwrap_err();
        assert!(
            matches!(err, BlockStoreError::CorruptBlockEnvelope { .. }),
            "bytes that do not start with the block record magic must be refused, got {err:?}"
        );
    }

    #[test]
    fn gc_slabs_retains_live_index_references_below_floor() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.install_slab(0, b"current").unwrap();
        store.install_slab(1, b"live").unwrap();
        store.install_slab(2, b"stale").unwrap();
        store.install_slab(3, b"keep").unwrap();

        let report = store.gc_slabs_before_with_live_refs(3, [1_u64]).unwrap();
        assert_eq!(report.removed_block_slab_ids, vec![0, 2]);
        assert_eq!(report.retained_block_slab_ids, vec![1, 3]);
        assert_eq!(
            report.removed_physical_bytes,
            (b"current".len() + b"stale".len()) as u64
        );
        assert_eq!(
            report.retained_physical_bytes,
            (b"live".len() + b"keep".len()) as u64
        );
        assert!(report.retained_current_block_slab_ids.is_empty());
        assert_eq!(report.retained_live_block_slab_ids, vec![1]);
        assert_eq!(report.retained_live_physical_bytes, b"live".len() as u64);
        assert_eq!(store.slab_ids().unwrap(), vec![1, 3]);
    }

    /// A freshly quarantined slab is NOT purged; one that has waited long enough is.
    ///
    /// "Delayed destroy" quarantined the file and then deleted every file it found, so the delay
    /// lasted only until something called purge -- a slab set aside a second earlier went with the
    /// rest. The hazard is written down in the compaction commit path: a reclaim that quarantines
    /// and purges, followed by a reload of an index that still names the slab, dangles at a
    /// deleted slab.
    ///
    /// Both directions are asserted because either alone is passable by a broken purge: one that
    /// never deleted anything would satisfy the first, and one that ignored the age would satisfy
    /// the second.
    #[test]
    fn a_quarantined_slab_waits_before_it_is_destroyed() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.install_slab(0, b"stale").unwrap();
        store.install_slab(1, b"live").unwrap();
        store
            .gc_slabs_before_with_live_refs_delayed_destroy(1, [1_u64])
            .unwrap();
        assert_eq!(
            store.delayed_destroy_slab_ids().unwrap(),
            vec![0],
            "the slab is in quarantine to begin with"
        );

        // A day has not passed, so the purge declines and SAYS it declined.
        let held = store
            .purge_delayed_destroy_slabs_older_than(DELAYED_DESTROY_MIN_AGE_MS)
            .unwrap();
        assert!(
            held.purged_block_slab_ids.is_empty(),
            "a slab quarantined moments ago must not be destroyed"
        );
        assert_eq!(
            held.retained_too_young_block_slab_ids,
            vec![0],
            "and the report must say why it is still there"
        );
        assert_eq!(held.retained_too_young_physical_bytes, b"stale".len() as u64);
        assert_eq!(
            store.delayed_destroy_slab_ids().unwrap(),
            vec![0],
            "the file is still in quarantine"
        );

        // Old enough -- expressed as a zero age rather than by waiting an hour.
        let purged = store.purge_delayed_destroy_slabs_older_than(0).unwrap();
        assert_eq!(
            purged.purged_block_slab_ids,
            vec![0],
            "a slab past its wait is destroyed"
        );
        assert!(
            purged.retained_too_young_block_slab_ids.is_empty(),
            "and nothing is held back once it is old enough"
        );
        assert!(
            store.delayed_destroy_slab_ids().unwrap().is_empty(),
            "quarantine is empty afterwards"
        );
    }

    /// The destroy re-checks liveness, and a slab that comes back live is UN-QUARANTINED.
    ///
    /// The shape the re-check exists for: the collector quarantines a slab nothing references,
    /// and only afterwards does something -- a dump manifest whose embedded index installs blocks
    /// in it -- start needing it again. The purge that runs next is the irreversible step, and
    /// before this it consulted only a directory listing and a timestamp.
    ///
    /// THE THREE OUTCOMES ARE ASSERTED SEPARATELY. A purge that destroyed nothing at all would
    /// satisfy "the live slab survived"; one that restored everything would satisfy it too and
    /// free nothing; and a restore that only declined to unlink, leaving the file in the trash
    /// directory, would satisfy both while the slab stayed unreadable by path. So this asserts
    /// that the dead slab WAS destroyed, that the live slab was NOT, and that the live slab is
    /// back where a reader looks for it.
    #[test]
    fn a_quarantined_slab_that_is_live_again_is_returned_not_destroyed() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.install_slab(0, b"needed-again").unwrap();
        store.install_slab(1, b"really-stale").unwrap();
        store.install_slab(2, b"current").unwrap();
        store
            .gc_slabs_before_with_live_refs_delayed_destroy(2, [2_u64])
            .unwrap();

        // THE DENOMINATOR. Both slabs are really in quarantine, and really out of the store, so
        // the assertions below are about a purge that had two things to act on.
        assert_eq!(
            store.delayed_destroy_slab_ids().unwrap(),
            vec![0, 1],
            "both slabs were really quarantined"
        );
        assert_eq!(
            store.slab_ids().unwrap(),
            vec![2],
            "and really left the store, so a reader cannot reach either by path"
        );

        // Slab 0 became live again after it was quarantined. Slab 1 did not.
        let report = store
            .purge_delayed_destroy_slabs_checked(0, [0_u64])
            .unwrap();

        assert_eq!(
            report.restored_block_slab_ids,
            vec![0],
            "the slab that came back live is taken out of quarantine"
        );
        assert_eq!(
            report.restored_physical_bytes,
            b"needed-again".len() as u64
        );
        assert_eq!(
            report.purged_block_slab_ids,
            vec![1],
            "and the one that is genuinely dead is still destroyed -- the re-check is not a \
             blanket refusal to reclaim"
        );
        assert_eq!(report.purged_physical_bytes, b"really-stale".len() as u64);
        assert!(report.restore_blocked_block_slab_ids.is_empty());

        // The repair is the rename, not the reprieve: the slab is READABLE BY PATH again.
        assert_eq!(
            store.slab_ids().unwrap(),
            vec![0, 2],
            "the restored slab is back in the store where a reader looks for it"
        );
        assert_eq!(
            store.read_slab(0).unwrap(),
            b"needed-again".to_vec(),
            "and its bytes are intact"
        );
        assert!(
            store.delayed_destroy_slab_ids().unwrap().is_empty(),
            "quarantine is empty: one restored, one destroyed, nothing stranded"
        );
    }

    /// A quarantined slab the manifest does not name still gets a grace window.
    ///
    /// THIS IS A SECOND LINE, NOT THE FIRST. `reconcile_slab_manifest_with_disk` already walks the
    /// trash directory on every open and stamps a `DelayedDestroy` descriptor onto every file it
    /// finds there, described or not -- so the crash window inside the collector's loop (rename
    /// each slab, persist the manifest once at the end, die in between) is repaired at the next
    /// open, and within a live process the rename and the state write happen back to back under
    /// one lock. The descriptor-less slab is therefore not reachable through the ordinary API,
    /// which is why this constructs one directly.
    ///
    /// It is guarded anyway because the purge's own reading of the case was the OPPOSITE policy:
    /// a slab with no descriptor was destroyed on sight, with the whole hour skipped. That is a
    /// dangerous default to leave standing behind a repair in a different module -- the repair
    /// can be narrowed, skipped for speed, or run after the purge, and then the destroy is
    /// immediate again with nothing to say so.
    ///
    /// Asserted in BOTH directions, because one alone is passable: a purge that never destroyed
    /// an undescribed slab at all would satisfy the first assertion and leak the bytes for ever.
    #[test]
    fn a_quarantined_slab_with_no_descriptor_still_waits() {
        // An id no slab in this store uses: a fresh store already opens slab 0 active, and
        // reusing that id would collide with a descriptor that legitimately exists.
        const ORPHAN: u64 = 7;
        let dir = tempfile::tempdir().unwrap();

        // A file in quarantine that the manifest never learned about.
        let trash = delayed_destroy_dir(dir.path());
        fs::create_dir_all(&trash).unwrap();
        fs::write(
            trash.join(format!("block_segment_{ORPHAN:020}.seg.deleted.1")),
            b"orphaned-by-a-crash",
        )
        .unwrap();

        let store = BlockStore::new(dir.path());
        store.install_slab(1, b"current").unwrap();
        // Remove only rebuildable statistics, retaining the migrated identity.
        let mut retired = Vec::new();
        store.catalog().slabs.remove_descriptor(ORPHAN, &mut retired);
        drop(retired);

        assert_eq!(
            store.delayed_destroy_slab_ids().unwrap(),
            vec![ORPHAN],
            "DENOMINATOR: the slab is really in quarantine, so the purge has something to act on"
        );
        assert!(
            !store
                .slab_descriptors()
                .iter()
                .any(|descriptor| descriptor.block_slab_id == ORPHAN),
            "DENOMINATOR: and it really has no descriptor, so this exercises the fallback"
        );

        // The hour has not passed by ANY clock, so the purge must decline.
        let held = store
            .purge_delayed_destroy_slabs_older_than(DELAYED_DESTROY_MIN_AGE_MS)
            .unwrap();
        assert!(
            held.purged_block_slab_ids.is_empty(),
            "a slab quarantined moments ago must keep its grace even with no descriptor"
        );
        assert_eq!(
            held.retained_too_young_block_slab_ids,
            vec![ORPHAN],
            "and the report must say it was held, not that there was nothing to do"
        );

        // But it is still reclaimable: the fallback grants a window, it does not grant immunity.
        let purged = store.purge_delayed_destroy_slabs_older_than(0).unwrap();
        assert_eq!(
            purged.purged_block_slab_ids,
            vec![ORPHAN],
            "past its wait, an undescribed slab is destroyed like any other"
        );
        assert!(store.delayed_destroy_slab_ids().unwrap().is_empty());
    }

    /// A purge told which slabs it may destroy destroys those and leaves the rest ALONE.
    ///
    /// The half of the per-slab reclaim gate that lives in this file. Once the collector stops
    /// being suppressed by a single pinned slab, a round runs whenever ANY candidate is free --
    /// and a purge that still swept the whole trash directory would then destroy the quarantined
    /// slabs the dependency plan had specifically blocked. That converts a suppressed reclaim
    /// into lost data, which is why the list and the gate move together.
    ///
    /// The two outcomes are asserted SEPARATELY. A purge that destroyed nothing would satisfy
    /// "the blocked slab survived"; one that destroyed everything would satisfy "the free slab
    /// was reclaimed". Only both together say the list was actually consulted.
    #[test]
    fn a_purge_handed_a_slab_list_leaves_the_rest_in_quarantine() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.install_slab(0, b"free-to-go").unwrap();
        store.install_slab(1, b"pinned-by-a-follower").unwrap();
        store.install_slab(2, b"current").unwrap();
        store
            .gc_slabs_before_with_live_refs_delayed_destroy(2, [2_u64])
            .unwrap();

        // DENOMINATOR: the purge really has two slabs to act on, so "one survived" is a choice
        // it made rather than a directory that was empty.
        assert_eq!(
            store.delayed_destroy_slab_ids().unwrap(),
            vec![0, 1],
            "both slabs were really quarantined"
        );

        // Slab 1 is blocked upstream; only slab 0 is free.
        let report = store
            .purge_delayed_destroy_slabs_selected(
                0,
                Vec::<u64>::new(),
                Some([0_u64].into_iter().collect()),
            )
            .unwrap();

        assert_eq!(
            report.purged_block_slab_ids,
            vec![0],
            "the free slab is reclaimed -- one blocked slab no longer suppresses the others"
        );
        assert!(
            report.retained_too_young_block_slab_ids.is_empty(),
            "the blocked slab is not reported as too young: it was never considered, and saying \
             'not yet' about it would describe a wait that is not what is holding it"
        );
        assert_eq!(
            store.delayed_destroy_slab_ids().unwrap(),
            vec![1],
            "and the blocked slab is still in quarantine, undestroyed"
        );

        // Unnarrowed, it takes the rest: the list narrows this round, it does not retire a slab.
        let rest = store.purge_delayed_destroy_slabs_older_than(0).unwrap();
        assert_eq!(
            rest.purged_block_slab_ids,
            vec![1],
            "once nothing blocks it, the slab is reclaimed on a later round"
        );
    }

    /// One uncapped purge round against `slabs` quarantined slabs, timed, then one capped round
    /// against the same fixture. Prints; returns nothing. The body of the two scale tests below.
    ///
    /// Split out of the loop it used to be so each size is a test of its own and can be RUN on
    /// its own. The 80,000 arm writes eighty thousand files and is the expensive half; on a box
    /// short of disk, running the 8,000 arm alone is a real measurement, whereas running neither
    /// and scaling the other is not a measurement at all.
    fn purge_at_scale_arm(slabs: u64) {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());

        // The quarantine state is built DIRECTLY rather than by installing and collecting
        // N slabs. Installing is the harness, not the subject: it summarises every slab and
        // periodically rewrites the manifest. What is being measured is the purge -- the round
        // that the re-check and the slab list changed, and the one that holds the store lock
        // while it unlinks.
        let started = std::time::Instant::now();
        let trash = delayed_destroy_dir(dir.path());
        fs::create_dir_all(&trash).unwrap();
        for id in 0..slabs {
            fs::write(
                trash.join(format!("block_segment_{id:020}.seg.deleted.{id}")),
                b"slab",
            )
            .unwrap();
        }
        let setup_ms = started.elapsed().as_secs_f64() * 1e3;

        // DENOMINATOR: the quarantine really is the size claimed, so the counts below are
        // about a purge that had that much to decide.
        assert_eq!(
            store.delayed_destroy_slab_ids().unwrap().len() as u64,
            slabs,
            "every slab must really be in quarantine before the purge runs"
        );

        // A tenth are live again; a further tenth are blocked upstream. Disjoint, so each
        // outcome has its own denominator and one cannot cover for another.
        let live = (0..slabs).filter(|id| id % 10 == 0).collect::<Vec<_>>();
        let blocked = (0..slabs).filter(|id| id % 10 == 1).collect::<Vec<_>>();
        let selected = (0..slabs).filter(|id| id % 10 != 1).collect::<BTreeSet<_>>();
        assert!(!live.is_empty() && !blocked.is_empty());

        // ONE ROUND WITH THE CAP OFF -- the shape this change is about, kept runnable so the
        // number it replaces can still be produced rather than only quoted.
        let started = std::time::Instant::now();
        let report = store
            .purge_delayed_destroy_slabs_capped(0, live.clone(), Some(selected.clone()), 0)
            .unwrap();
        let purge_ms = started.elapsed().as_secs_f64() * 1e3;

        let expected_purged = slabs - live.len() as u64 - blocked.len() as u64;
        // THREE HALVES, SEPARATELY.
        assert_eq!(
            report.restored_block_slab_ids.len(),
            live.len(),
            "every live slab was restored"
        );
        assert_eq!(
            report.purged_block_slab_ids.len() as u64,
            expected_purged,
            "every slab that was neither live nor blocked was destroyed"
        );
        assert!(
            !report.budget_exhausted,
            "an uncapped round must not report a budget it did not have"
        );
        assert_eq!(
            store.delayed_destroy_slab_ids().unwrap().len(),
            blocked.len(),
            "and exactly the blocked slabs are still in quarantine"
        );
        // The restored slabs are back in the store, readable by path.
        let present = store.slab_ids().unwrap().into_iter().collect::<BTreeSet<_>>();
        assert!(
            live.iter().all(|id| present.contains(id)),
            "every restored slab is readable by path again"
        );

        println!(
            "  {slabs:>6} quarantined: setup {setup_ms:>9.1} ms   UNCAPPED purge {purge_ms:>9.1} ms \
             ({:>6} destroyed, {:>5} restored, {:>5} held)   per slab {:.4} ms",
            report.purged_block_slab_ids.len(),
            report.restored_block_slab_ids.len(),
            blocked.len(),
            purge_ms / slabs as f64,
        );

        // And now ONE ROUND UNDER THE SHIPPED CAP, on a freshly rebuilt quarantine of the same
        // size. This is the number that matters: how long the store lock is held by a round the
        // scheduler actually runs.
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let trash = delayed_destroy_dir(dir.path());
        fs::create_dir_all(&trash).unwrap();
        for id in 0..slabs {
            fs::write(
                trash.join(format!("block_segment_{id:020}.seg.deleted.{id}")),
                b"slab",
            )
            .unwrap();
        }
        assert_eq!(
            store.delayed_destroy_slab_ids().unwrap().len() as u64,
            slabs,
            "the capped round must face the same size quarantine as the uncapped one"
        );
        let started = std::time::Instant::now();
        let capped = store
            .purge_delayed_destroy_slabs_selected(0, live.clone(), Some(selected))
            .unwrap();
        let capped_ms = started.elapsed().as_secs_f64() * 1e3;
        assert_eq!(
            capped.processed_block_slabs, DELAYED_DESTROY_MAX_SLABS_PER_ROUND,
            "a capped round against a quarantine far larger than its budget spends all of it"
        );
        assert!(
            capped.budget_exhausted,
            "and says there is more to do -- otherwise a caller stops draining"
        );
        println!(
            "  {slabs:>6} quarantined:                    CAPPED purge {capped_ms:>9.1} ms \
             ({:>6} destroyed, {:>5} restored) at a budget of {}",
            capped.purged_block_slab_ids.len(),
            capped.restored_block_slab_ids.len(),
            DELAYED_DESTROY_MAX_SLABS_PER_ROUND,
        );
    }

    /// The re-checked, list-narrowed purge at 8,000 slabs, capped and uncapped. Prints.
    ///
    ///   cargo test -p temporalstore-rust --lib the_purge_at_scale \
    ///       -- --ignored --nocapture --test-threads=1
    ///
    /// Ignored because it creates eight thousand files; the correctness guards run in CI, and
    /// this answers the question correctness cannot -- what ONE purge round costs while it holds
    /// the store lock, with the cap off and with the cap on.
    ///
    /// Every count is asserted as a separate half. Five defects in this area each presented as
    /// one half full and the other zero, and a combined total hid all of them.
    #[test]
    #[ignore]
    fn the_purge_at_scale() {
        purge_at_scale_arm(8_000);
    }

    /// The same measurement at 80,000 slabs, where the unbounded round was measured at 58.7 s.
    ///
    ///   cargo test -p temporalstore-rust --lib the_purge_at_eighty_thousand_slabs \
    ///       -- --ignored --nocapture --test-threads=1
    ///
    /// SEPARATE FROM THE 8,000 ARM BECAUSE IT IS THE EXPENSIVE ONE. It writes eighty thousand
    /// files twice over and wants real disk headroom; on a box that cannot spare it, the 8,000
    /// arm above still produces a measurement, and this one should be reported as not run rather
    /// than scaled up from the other.
    #[test]
    #[ignore]
    fn the_purge_at_eighty_thousand_slabs() {
        purge_at_scale_arm(80_000);
    }

    /// Build a quarantine of `slabs` files directly, without installing or collecting anything.
    ///
    /// The collector is not the subject of the purge guards below, and going through it would
    /// make each of them pay for a full install of every slab.
    fn quarantine_fixture(store: &BlockStore, root: &std::path::Path, slabs: u64) {
        let trash = delayed_destroy_dir(root);
        fs::create_dir_all(&trash).unwrap();
        for id in 0..slabs {
            let path = trash.join(format!("block_segment_{id:020}.seg.deleted.{id}"));
            fs::write(
                &path,
                b"slab",
            )
            .unwrap();
        }
        durable_namespace::adopt_legacy_fixture(store);
    }

    /// A capped purge must ADVANCE: each round must move to slabs the last one did not touch, and
    /// the whole quarantine must be drained in the number of rounds the budget predicts.
    ///
    /// THE ROUND COUNT IS COMPUTED BEFORE THE RUN AND THE RUN IS GIVEN MORE ROUNDS THAN IT NEEDS.
    /// A loop that stops at exactly the predicted number cannot tell a cap that finished from a
    /// cap that stalled on its last round and was cut off -- both end with the loop exhausted.
    /// Running past the prediction and asserting there was nothing left to do makes those two
    /// outcomes different.
    ///
    /// The per-round sets are asserted DISJOINT as well as exhaustive. Exhaustive alone would be
    /// satisfied by a cap that re-walked the same slabs and happened to get through them; disjoint
    /// alone would be satisfied by a cap that destroyed three slabs and then stopped for ever.
    #[test]
    fn a_capped_purge_advances_and_drains_in_the_rounds_its_budget_predicts() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let slabs = 500u64;
        let budget = 40usize;
        quarantine_fixture(&store, dir.path(), slabs);

        // DENOMINATOR: the quarantine really holds what the arithmetic below assumes.
        assert_eq!(
            store.delayed_destroy_slab_ids().unwrap().len() as u64,
            slabs,
            "every slab must really be in quarantine before the first round"
        );

        let live = (0..slabs).filter(|id| id % 10 == 0).collect::<Vec<_>>();
        let blocked = (0..slabs).filter(|id| id % 10 == 1).collect::<BTreeSet<_>>();
        let selected = (0..slabs).filter(|id| id % 10 != 1).collect::<BTreeSet<_>>();
        let expected_destroyed = (0..slabs)
            .filter(|id| id % 10 != 0 && id % 10 != 1)
            .collect::<BTreeSet<_>>();
        // Work is a destroy or a restore. The blocked slabs are named by nobody, so they are
        // never work, and a budget spent on them would be a budget spent on nothing.
        let work = expected_destroyed.len() + live.len();
        let predicted_rounds = work.div_ceil(budget);
        assert_eq!(
            (work, predicted_rounds),
            (450, 12),
            "the prediction is arithmetic on the fixture, stated before the run"
        );
        // The budget must not divide the work exactly: a round that spends its budget as the work
        // runs out still reports `budget_exhausted`, so an evenly-dividing fixture takes one extra
        // empty round whose existence depends on `read_dir` order. A partial last round does not.
        assert_ne!(work % budget, 0, "the last round must be a partial one");
        // Deliberately more rounds than predicted, so "finished" and "stalled" look different.
        let allowed_rounds = predicted_rounds + 8;

        let mut rounds = 0usize;
        let mut per_round_touched: Vec<BTreeSet<u64>> = Vec::new();
        let mut all_destroyed = BTreeSet::new();
        let mut all_restored = BTreeSet::new();
        loop {
            let report = store
                .purge_delayed_destroy_slabs_capped(
                    0,
                    live.clone(),
                    Some(selected.clone()),
                    budget,
                )
                .unwrap();
            let touched = report
                .purged_block_slab_ids
                .iter()
                .chain(report.restored_block_slab_ids.iter())
                .copied()
                .collect::<BTreeSet<_>>();
            assert_eq!(
                touched.len(),
                report.processed_block_slabs,
                "the round's own count of what it did must match what it reported doing"
            );
            all_destroyed.extend(report.purged_block_slab_ids.iter().copied());
            all_restored.extend(report.restored_block_slab_ids.iter().copied());
            per_round_touched.push(touched);
            rounds += 1;
            if !report.budget_exhausted {
                break;
            }
            assert_eq!(
                report.processed_block_slabs, budget,
                "a round that says it ran out of budget must have SPENT the budget; anything \
                 less means it stopped for some other reason and is calling it a budget"
            );
            assert!(
                rounds <= allowed_rounds,
                "the drain did not finish in {allowed_rounds} rounds, which is {} more than the \
                 {predicted_rounds} its budget predicts -- that is a stall, not a slow cap",
                allowed_rounds - predicted_rounds
            );
        }

        // IT ADVANCED: no round revisited a slab an earlier round had already dealt with.
        let mut seen = BTreeSet::new();
        for (index, touched) in per_round_touched.iter().enumerate() {
            assert!(
                touched.is_disjoint(&seen),
                "round {index} acted on a slab an earlier round had already finished with; the \
                 set the cap processes must MOVE"
            );
            seen.extend(touched.iter().copied());
        }
        // AND IT FINISHED, in exactly the rounds the budget predicted.
        assert_eq!(
            rounds, predicted_rounds,
            "draining {work} slabs at {budget} a round must take {predicted_rounds} rounds"
        );
        assert_eq!(
            all_destroyed, expected_destroyed,
            "every slab that was neither live nor blocked was destroyed, across the rounds"
        );
        assert_eq!(
            all_restored,
            live.iter().copied().collect::<BTreeSet<_>>(),
            "and every live slab was restored, across the rounds"
        );
        assert_eq!(
            store
                .delayed_destroy_slab_ids()
                .unwrap()
                .into_iter()
                .collect::<BTreeSet<_>>(),
            blocked,
            "exactly the blocked slabs are left in quarantine"
        );
        // One more round finds nothing to do -- the drain is over, not merely paused.
        let after = store
            .purge_delayed_destroy_slabs_capped(0, live.clone(), Some(selected), budget)
            .unwrap();
        assert_eq!(
            (after.processed_block_slabs, after.budget_exhausted),
            (0, false),
            "a round after the drain must do nothing and must not claim there is more"
        );
    }

    /// A quarantine that is almost entirely slabs the caller has NOT named must still drain the
    /// few it has.
    ///
    /// THIS IS THE STALL THE CAP HAS TO NOT HAVE. Nine hundred of these thousand slabs are
    /// blocked upstream; they are skipped every round and they stay in the directory, so they are
    /// in front of the loop again next round. A budget charged for every ENTRY THE LOOP LOOKS AT
    /// rather than for every slab it ACTS ON would spend all ten of each round's units on the
    /// same blocked slabs and destroy nothing, for ever -- and from the outside that is
    /// indistinguishable from a cap that is merely conservative.
    ///
    /// A hundred rounds is the entry-counted cost; twelve is the work-counted one. The assertion
    /// is on twelve.
    ///
    /// THE BUDGET DELIBERATELY DOES NOT DIVIDE THE WORK. 100 slabs at 10 a round would finish in
    /// ten full rounds -- and a round that spends its budget exactly as the work runs out still
    /// reports `budget_exhausted`, so the drain takes an eleventh, empty round whose existence
    /// depends on where in directory order the last actionable slab happened to sit. At 9 a round
    /// the last round is always partial, always walks to the end of the directory, and always
    /// reports the drain finished: twelve rounds, whatever order `read_dir` returns.
    #[test]
    fn a_capped_purge_is_not_starved_by_the_slabs_it_must_skip() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let slabs = 1_000u64;
        let budget = 9usize;
        quarantine_fixture(&store, dir.path(), slabs);

        // DENOMINATORS, both halves, before anything runs.
        let selected = (0..slabs).filter(|id| id % 10 == 0).collect::<BTreeSet<_>>();
        assert_eq!(
            store.delayed_destroy_slab_ids().unwrap().len() as u64,
            slabs,
            "a thousand slabs really are in quarantine"
        );
        assert_eq!(
            selected.len(),
            100,
            "and only a hundred of them are this caller's business -- the other nine hundred are \
             what the loop has to walk past"
        );

        let predicted_rounds = selected.len().div_ceil(budget);
        assert_eq!(predicted_rounds, 12, "stated before the run");
        assert_ne!(
            selected.len() % budget,
            0,
            "the budget must not divide the work, or the last round's report depends on where in \
             directory order the final actionable slab sits"
        );
        let allowed_rounds = predicted_rounds + 5;

        let mut rounds = 0usize;
        let mut destroyed = BTreeSet::new();
        loop {
            let report = store
                .purge_delayed_destroy_slabs_capped(
                    0,
                    Vec::<u64>::new(),
                    Some(selected.clone()),
                    budget,
                )
                .unwrap();
            destroyed.extend(report.purged_block_slab_ids.iter().copied());
            rounds += 1;
            if !report.budget_exhausted {
                break;
            }
            assert!(
                rounds <= allowed_rounds,
                "after {rounds} rounds the drain has destroyed {} of {}; a budget spent on \
                 entries examined instead of work done would look exactly like this",
                destroyed.len(),
                selected.len()
            );
        }
        assert_eq!(
            rounds, predicted_rounds,
            "the skipped slabs must cost the loop a walk, never a unit of budget"
        );
        assert_eq!(
            destroyed, selected,
            "and every slab the caller did name was destroyed"
        );
        assert_eq!(
            store.delayed_destroy_slab_ids().unwrap().len(),
            900,
            "with the nine hundred it did not name still in quarantine"
        );
    }

    /// The cap must bound HOW MANY slabs a round reaches, never what happens to one it reached.
    ///
    /// Every slab here is live, so every slab the round touches must go through the last-chance
    /// re-check and come back OUT of quarantine, readable by path again. A cap that reached a
    /// slab and skipped the re-check to save time would destroy live data, which is the one
    /// failure this whole path exists to prevent.
    #[test]
    fn a_capped_purge_re_checks_liveness_for_every_slab_it_reaches() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let slabs = 60u64;
        let budget = 7usize;
        quarantine_fixture(&store, dir.path(), slabs);
        let live = (0..slabs).collect::<Vec<_>>();

        // DENOMINATOR: the store holds none of these yet, so "readable by path" below is the
        // restore's doing and not a file that was already there.
        assert_eq!(
            store.delayed_destroy_slab_ids().unwrap().len() as u64,
            slabs,
            "every slab is in quarantine"
        );
        assert!(
            store.slab_ids().unwrap().is_empty(),
            "and none of them is in the store"
        );

        let mut restored = BTreeSet::new();
        let mut rounds = 0usize;
        loop {
            let report = store
                .purge_delayed_destroy_slabs_capped(0, live.clone(), None, budget)
                .unwrap();
            assert!(
                report.purged_block_slab_ids.is_empty(),
                "a live slab must never be destroyed, capped round or not"
            );
            restored.extend(report.restored_block_slab_ids.iter().copied());
            rounds += 1;
            if !report.budget_exhausted {
                break;
            }
            assert_eq!(
                report.restored_block_slab_ids.len(),
                budget,
                "a full round restores exactly its budget -- the cap limits the count, not the \
                 treatment"
            );
            assert!(rounds <= 20, "60 slabs at 7 a round must not take 20 rounds");
        }
        assert_eq!(
            restored.len() as u64,
            slabs,
            "every live slab came back out of quarantine"
        );
        assert_eq!(
            store.slab_ids().unwrap().len() as u64,
            slabs,
            "and every one of them is readable by path again"
        );
        assert!(
            store.delayed_destroy_slab_ids().unwrap().is_empty(),
            "with nothing left in quarantine"
        );
    }

    /// The collector's victim order is LARGEST SLAB FIRST, not the highest-garbage order its sort
    /// key is written to express -- and that is why the collector's own per-round budget stays
    /// OFF while the purge gets one.
    ///
    /// `can_the_block_gc_garbage_floor_bind` establishes the premise and asserts it in CI: every
    /// candidate reports `used_bytes == 0`, so every candidate reports the same zero live
    /// fraction. This test states the CONSEQUENCE for ordering. With the first sort key uniform
    /// and the second (`utility_score`) uniform too, the first key that can separate two
    /// candidates is physical size, descending. The order the comment above the sort describes is
    /// therefore not the order that happens.
    ///
    /// NOTHING IS PUBLISHED HERE, AND THAT IS THE POINT. `used_bytes` now means live block bytes
    /// on the slab whenever an index has published a tally, and
    /// `a_published_live_tally_makes_used_bytes_mean_live_block_bytes` shows that ordering coming
    /// out highest-garbage first. This store has no publisher, so it exercises the unpublished
    /// arm -- which is still what a bare `BlockStore` does, and still orders by size.
    ///
    /// AN UNBOUNDED COLLECTOR DOES NOT CARE -- it takes every candidate, so the order only
    /// decides what happens first. A BUDGETED ONE DOES: the budget makes the order decide who
    /// SURVIVES, and here the survivors would be the smallest files, chosen by a rule nobody
    /// wrote down and unrelated to how much garbage they hold. Worse, it can starve: small slabs
    /// keep losing to every larger slab that arrives later.
    ///
    /// The purge cap has neither problem, which is the asymmetry behind treating the two
    /// differently. Its budget is spent on work, every slab it charges for LEAVES the trash
    /// directory, and the set it has left to do strictly shrinks -- so nothing it defers can be
    /// deferred for ever, whatever order the directory hands it.
    ///
    /// If this test starts failing because the order changed, the question of whether to budget
    /// the collector is open again and should be re-asked rather than assumed.
    #[test]
    fn the_collector_victim_order_is_size_while_every_candidate_reports_zero_used_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        // Sizes deliberately disagree with id order, so an assertion about the resulting order
        // cannot be satisfied by the slabs merely coming back in the order they were made.
        store.install_slab(0, &vec![b'a'; 200]).unwrap();
        store.install_slab(1, &vec![b'b'; 800]).unwrap();
        store.install_slab(2, &vec![b'c'; 400]).unwrap();
        store.install_slab(3, &vec![b'd'; 100]).unwrap();
        store.install_slab(4, b"current").unwrap();

        let candidates = store.gc_utility_candidates(4, Vec::<u64>::new()).unwrap();
        // DENOMINATOR: there really are four candidates to order.
        assert_eq!(
            candidates.len(),
            4,
            "four slabs are below the retention floor and collectable"
        );
        // THE PREMISE, restated where the consequence is drawn, so this test fails on its own
        // terms if used bytes ever start meaning live block bytes.
        assert!(
            candidates
                .iter()
                .all(|candidate| candidate.used_bytes == 0
                    && candidate.utility_basis_points == 0),
            "every candidate reports a zero live fraction, so the garbage key carries no \
             information to sort by: {candidates:?}"
        );
        assert!(
            candidates
                .iter()
                .all(|candidate| candidate.utility_score == 0),
            "and the categorical score is uniform too, so it cannot separate them either"
        );

        let order = candidates
            .iter()
            .map(|candidate| candidate.block_slab_id)
            .collect::<Vec<_>>();
        assert_eq!(
            order,
            vec![1, 2, 0, 3],
            "the order that actually results is descending physical size (800, 400, 200, 100 \
             bytes of payload), not anything about garbage"
        );

        // So a budget of two would destroy the two LARGEST and leave the two smallest.
        let plan = store
            .gc_policy_plan(
                4,
                Vec::<u64>::new(),
                &BlockStoreGcPolicy::max_slabs(2),
            )
            .unwrap();
        assert_eq!(
            plan.selected_block_slab_ids,
            vec![1, 2],
            "a budgeted collector picks its victims by file size; the survivors are the small \
             slabs, for no reason connected to how much of them is garbage"
        );

        // AND THE SHIPPED POLICY LEAVES THAT BUDGET OFF.
        assert_eq!(
            BlockStoreGcPolicy::with_slab_garbage_floor(
                crate::engine::reports::DEFAULT_BLOCK_GC_MIN_SLAB_GARBAGE_BASIS_POINTS,
                None,
            )
            .max_destroy_slabs,
            0,
            "the collector's per-round budget is off, and stays off until used bytes mean live \
             block bytes within the slab"
        );
    }

    /// Quarantining N slabs must cost a FIXED number of directory fsyncs, not two per slab.
    ///
    /// RUN AT TWO SIZES AND COMPARED, because a single size cannot tell a constant from a
    /// coefficient. Measured on the unhoisted loop with `strace -y -e trace=fsync`: quarantining
    /// 199 slabs issued 199 fsyncs of the trash directory and 199 of the store root; 799 slabs
    /// issued 799 and 799. Hoisted, both sizes must issue the same small number.
    ///
    /// THE NON-ZERO ASSERTION IS NOT DECORATION. Deleting every fsync in the module makes both
    /// counts zero, which satisfies "the count does not grow with the slab count" perfectly --
    /// a mutation that removes the durability this test is standing next to would PASS on the
    /// equality alone. The floor is what makes the guard about hoisting the fsyncs rather than
    /// about having none.
    #[test]
    fn quarantining_a_round_of_slabs_fsyncs_its_directories_once_not_once_per_slab() {
        let mut measured: Vec<(u64, usize, u64)> = Vec::new();
        for slabs in [16u64, 64] {
            let dir = tempfile::tempdir().unwrap();
            let store = BlockStore::new(dir.path());
            for id in 0..slabs {
                store.install_slab(id, b"slab-contents").unwrap();
            }
            let before = super::paths::directory_fsyncs();
            let report = store
                .gc_slabs_before_with_live_refs_delayed_destroy(slabs - 1, [slabs - 1])
                .unwrap();
            let fsyncs = super::paths::directory_fsyncs() - before;
            // DENOMINATOR: the round really quarantined nearly every slab, so a small fsync
            // count is a hoist and not an empty round.
            assert_eq!(
                report.delayed_destroy_block_slab_ids.len() as u64,
                slabs - 1,
                "the round must really have quarantined {} slabs",
                slabs - 1
            );
            measured.push((slabs, report.delayed_destroy_block_slab_ids.len(), fsyncs));
        }

        let (small, small_quarantined, small_fsyncs) = measured[0];
        let (large, large_quarantined, large_fsyncs) = measured[1];
        assert!(
            large_quarantined > small_quarantined * 3,
            "the two sizes must really differ, or 'the count did not grow' says nothing"
        );
        assert_eq!(
            small_fsyncs, large_fsyncs,
            "quarantining {small_quarantined} slabs cost {small_fsyncs} directory fsyncs and \
             {large_quarantined} cost {large_fsyncs}; a count that tracks the slab count is the \
             per-slab fsync back again"
        );
        // Two for the round's renames, one for the manifest that records them.
        assert_eq!(
            small_fsyncs, 4,
            "a quarantine round syncs the store root and the trash directory once each, and the \
             manifest write syncs the root once more"
        );
        assert!(
            small_fsyncs >= 2,
            "and it must still sync BOTH directories -- a round that syncs nothing would satisfy \
             the equality above while making the renames undurable"
        );
    }

    /// A purge round that DESTROYED AND RESTORED NOTHING must not fsync, and must not rewrite the
    /// slab manifest.
    ///
    /// The collector half of this stage already has the guard --
    /// `a_gc_round_that_reclaimed_nothing_does_not_rewrite_the_manifest` -- and the reasoning it
    /// records applies word for word here: the manifest write "serialises every slab, fsyncs the
    /// temp file, renames it and fsyncs the parent directory", on a stage the periodic loop runs
    /// whenever block pressure holds. The purge runs in the SAME round as the collector, from
    /// `apply_storage_lifecycle`, and had no such guard: it synced both directories and rewrote the
    /// manifest on every round, including the rounds where every quarantined slab was still inside
    /// its grace window and the round therefore touched nothing at all -- which is what a purge
    /// round looks like for the whole hour after a quarantine.
    ///
    /// Counted rather than timed: how many fsyncs a round issues is the shape itself and reads the
    /// same on a loaded box as on an idle one.
    #[test]
    fn a_purge_round_that_acted_on_nothing_does_not_fsync_or_rewrite_the_manifest() {
        fn arm(
            min_age_ms: u64,
            live_block_slab_ids: Vec<u64>,
        ) -> (u64, bool, BlockStorePurgeDelayedDestroyReport) {
            let dir = tempfile::tempdir().unwrap();
            let store = BlockStore::new(dir.path());
            for index in 0..8u64 {
                store.append(format!("record-{index}").as_bytes()).unwrap();
            }
            store.sync_durable().unwrap();
            quarantine_fixture(&store, dir.path(), 16);
            let manifest = slab_manifest_path(dir.path());
            assert!(manifest.exists(), "the fixture needs a manifest to leave alone");
            let mtime_before = std::fs::metadata(&manifest).unwrap().modified().unwrap();
            let fsyncs_before = super::paths::directory_fsyncs();
            let report = store
                .purge_delayed_destroy_slabs_capped(min_age_ms, live_block_slab_ids, None, 0)
                .unwrap();
            let fsyncs = super::paths::directory_fsyncs() - fsyncs_before;
            let mtime_after = std::fs::metadata(&manifest).unwrap().modified().unwrap();
            (fsyncs, mtime_before != mtime_after, report)
        }

        // Nothing is old enough, so the round walks all sixteen entries and acts on none of them.
        let (idle_fsyncs, idle_rewrote, idle) = arm(u64::MAX, Vec::new());
        // THE DENOMINATOR: the round really did walk the quarantine. A round that found an empty
        // directory would satisfy everything below for the wrong reason.
        // Sixteen files sit in quarantine, and one of them names the writer's own active slab,
        // which a purge never touches, so fifteen are examined.
        assert_eq!(
            idle.retained_too_young_block_slab_ids.len(),
            15,
            "the idle round must have examined the fifteen purgeable quarantined slabs: {idle:?}"
        );
        assert_eq!(idle.processed_block_slabs, 0, "and charged its budget for none: {idle:?}");
        assert!(idle.purged_block_slab_ids.is_empty(), "{idle:?}");
        assert!(idle.restored_block_slab_ids.is_empty(), "{idle:?}");

        // THE TWO HALVES, ASSERTED SEPARATELY.
        assert_eq!(
            idle_fsyncs, 0,
            "a purge round that destroyed and restored nothing issued {idle_fsyncs} directory \
             fsyncs; there is no rename and no unlink for them to commit"
        );
        assert!(
            !idle_rewrote,
            "and it rewrote the slab manifest with byte-identical content: {idle:?}"
        );

        // THE CONTROL, on the same fixture: a round that DOES act still syncs and still writes.
        // Without this the assertions above are satisfied by a purge that stopped working.
        let (busy_fsyncs, _, busy) = arm(0, Vec::new());
        assert_eq!(
            busy.purged_block_slab_ids.len(),
            15,
            "the control round must really have destroyed the fifteen purgeable slabs: {busy:?}"
        );
        assert!(
            busy_fsyncs >= 3,
            "a round that unlinked sixteen slabs must still sync both directories and the \
             manifest rename, but issued {busy_fsyncs}"
        );

        // THE OTHER HALF OF THE CONDITION, ON ITS OWN. A round can do work without destroying
        // anything: a slab that came back live is RENAMED out of quarantine and back into the
        // store, and that rename needs the same two directory fsyncs an unlink does. Without this
        // arm the guard passes while testing only the purged half -- verified by mutation:
        // narrowing the condition to `!purged.is_empty()` alone left all 79 tests green.
        //
        // Nothing is old enough to destroy, and ids 8..16 are named live. Ids 0..8 stay put
        // (too young), so this round restores and destroys nothing.
        let (restore_fsyncs, _, restore) = arm(u64::MAX, (8..16).collect::<Vec<u64>>());
        assert_eq!(
            restore.restored_block_slab_ids,
            (8..16).collect::<Vec<u64>>(),
            "the restore-only round must really have restored eight slabs: {restore:?}"
        );
        assert!(
            restore.purged_block_slab_ids.is_empty(),
            "and destroyed none, which is the whole point of this arm: {restore:?}"
        );
        assert!(
            restore_fsyncs >= 3,
            "a round that renamed eight slabs back into the store must still sync both \
             directories and the manifest rename, but issued {restore_fsyncs}"
        );
    }

    /// A purge round's directory fsyncs must not track the number of slabs it RESTORES.
    ///
    /// The unlinks were already batched to one trash-directory fsync per round. The restores were
    /// not: each one fsynced the trash directory and the store root, so a round that restored
    /// eight thousand slabs issued sixteen thousand fsyncs to commit renames that travel between
    /// the same two directories.
    ///
    /// Compared against a round that restores NOTHING, on the same fixture size, so the number
    /// being held constant is the restore count and not the round.
    #[test]
    fn a_purge_round_fsyncs_its_directories_once_however_many_slabs_it_restores() {
        let mut measured: Vec<(usize, usize, u64)> = Vec::new();
        for live_count in [0u64, 48] {
            let dir = tempfile::tempdir().unwrap();
            let store = BlockStore::new(dir.path());
            let slabs = 64u64;
            quarantine_fixture(&store, dir.path(), slabs);
            assert_eq!(
                store.delayed_destroy_slab_ids().unwrap().len() as u64,
                slabs,
                "the fixture is the same size in both arms"
            );
            let live = (0..live_count).collect::<Vec<_>>();
            let before = super::paths::directory_fsyncs();
            let report = store
                .purge_delayed_destroy_slabs_capped(0, live, None, 0)
                .unwrap();
            let fsyncs = super::paths::directory_fsyncs() - before;
            // DENOMINATORS: both halves of the round really happened.
            assert_eq!(
                report.restored_block_slab_ids.len() as u64,
                live_count,
                "the round restored what this arm asked it to"
            );
            assert_eq!(
                report.purged_block_slab_ids.len() as u64,
                slabs - live_count,
                "and destroyed the rest"
            );
            measured.push((
                report.restored_block_slab_ids.len(),
                report.purged_block_slab_ids.len(),
                fsyncs,
            ));
        }

        let (no_restores, _, no_restore_fsyncs) = measured[0];
        let (many_restores, _, many_restore_fsyncs) = measured[1];
        assert_eq!(no_restores, 0);
        assert_eq!(many_restores, 48);
        assert_eq!(
            (no_restore_fsyncs, many_restore_fsyncs), (4, 5),
            "restoring any positive number adds one root-directory barrier, never one per slab"
        );
        assert!(
            no_restore_fsyncs >= 2,
            "and the round must still sync both directories -- zero would satisfy the equality \
             while leaving every rename undurable"
        );
    }

    /// What a quarantine round leaves on disk must not change when the fsyncs move.
    ///
    /// The hoist widens the window in which a crash can leave the batch half-applied; it must not
    /// change the outcome of the round that COMPLETES. A store reopened from the same root has to
    /// see the same thing either way: every quarantined slab gone from the store, every one of
    /// them in the trash directory, and the manifest agreeing.
    #[test]
    fn a_quarantine_round_is_durable_as_a_whole_after_the_fsyncs_are_hoisted() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let slabs = 32u64;
        for id in 0..slabs {
            store.install_slab(id, b"slab-contents").unwrap();
        }
        // DENOMINATOR: everything is in the store before the round.
        assert_eq!(store.slab_ids().unwrap().len() as u64, slabs);
        assert!(store.delayed_destroy_slab_ids().unwrap().is_empty());

        let report = store
            .gc_slabs_before_with_live_refs_delayed_destroy(slabs - 1, [slabs - 1])
            .unwrap();
        assert_eq!(report.delayed_destroy_block_slab_ids.len() as u64, slabs - 1);
        drop(store);

        let reopened = BlockStore::new(dir.path());
        assert_eq!(
            reopened.slab_ids().unwrap(),
            vec![slabs - 1],
            "only the current slab is left in the store after a reopen"
        );
        assert_eq!(
            reopened.delayed_destroy_slab_ids().unwrap().len() as u64,
            slabs - 1,
            "and every quarantined slab is still in the trash directory"
        );
        // The manifest agrees with the directory: each quarantined slab reads as DelayedDestroy.
        let quarantined = reopened
            .delayed_destroy_slab_ids()
            .unwrap()
            .into_iter()
            .collect::<BTreeSet<_>>();
        let states = reopened
            .inner
            .lock()
            .unwrap()
            .slabs
            .iter()
            .filter(|(id, _)| quarantined.contains(id))
            .map(|(_, slab)| slab.state)
            .collect::<Vec<_>>();
        assert_eq!(
            states.len() as u64,
            slabs - 1,
            "every quarantined slab has a descriptor after the reopen"
        );
        assert!(
            states
                .iter()
                .all(|state| matches!(state, BlockStoreSlabState::DelayedDestroy)),
            "and each one reads as DelayedDestroy -- the manifest written after the renames \
             agrees with the directory the renames produced"
        );
    }

    #[test]
    fn delayed_destroy_gc_quarantines_stale_slabs_before_purge() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.install_slab(0, b"current").unwrap();
        store.install_slab(1, b"stale").unwrap();
        store.install_slab(2, b"live").unwrap();
        store.install_slab(3, b"keep").unwrap();

        let report = store
            .gc_slabs_before_with_live_refs_delayed_destroy(3, [2_u64])
            .unwrap();

        assert_eq!(report.removed_block_slab_ids, vec![0, 1]);
        assert_eq!(report.delayed_destroy_block_slab_ids, vec![0, 1]);
        assert_eq!(
            report.removed_physical_bytes,
            (b"current".len() + b"stale".len()) as u64
        );
        assert_eq!(
            report.delayed_destroy_physical_bytes,
            report.removed_physical_bytes
        );
        assert_eq!(report.retained_block_slab_ids, vec![2, 3]);
        assert_eq!(report.retained_live_block_slab_ids, vec![2]);
        assert_eq!(report.retained_live_physical_bytes, b"live".len() as u64);
        assert_eq!(store.slab_ids().unwrap(), vec![2, 3]);
        assert_eq!(store.delayed_destroy_slab_ids().unwrap(), vec![0, 1]);
        let delayed_reports = store.delayed_destroy_slab_reports().unwrap();
        assert_eq!(delayed_reports.len(), 2);
        assert_eq!(delayed_reports[0].block_slab_id, 0);
        assert_eq!(delayed_reports[0].physical_bytes, b"current".len() as u64);
        assert!(delayed_reports[0].modified_unix_ms.is_some());
        assert_eq!(delayed_reports[1].block_slab_id, 1);
        assert_eq!(delayed_reports[1].physical_bytes, b"stale".len() as u64);
        assert!(delayed_reports[1].modified_unix_ms.is_some());

        let purge = store.purge_delayed_destroy_slabs_older_than(0).unwrap();
        assert_eq!(purge.purged_block_slab_ids, vec![0, 1]);
        assert_eq!(
            purge.purged_physical_bytes,
            (b"current".len() + b"stale".len()) as u64
        );
        assert!(store.delayed_destroy_slab_ids().unwrap().is_empty());
        assert!(store.delayed_destroy_slab_reports().unwrap().is_empty());
        assert_eq!(store.slab_ids().unwrap(), vec![2, 3]);
    }

    /// A PUBLISHED LIVE TALLY MAKES `used_bytes` MEAN LIVE BLOCK BYTES, AND THE FLOOR THEN BINDS.
    ///
    /// The arithmetic on its own, with the tally supplied directly rather than earned by a
    /// workload, because the question here is whether the MACHINERY works: given a slab that is
    /// 90% live, does the shipped 4,000 basis-point garbage floor exclude it?
    ///
    /// It does, and that is new. The figure `used_bytes` used to carry summed the file sizes of
    /// the slabs grouped under the same stored id that are NOT collectable -- and since the
    /// candidate filter is the exact negation of that test, and a stored id names exactly one
    /// slab, no candidate could ever contribute to its own used bytes. Every candidate read 0,
    /// 10,000 bp of garbage, and the floor excluded nothing at any setting.
    ///
    /// WHAT THIS DOES NOT SAY. It does not say the floor starts excluding slabs in a running
    /// store. `can_the_block_gc_garbage_floor_bind` is where that is measured, and the answer
    /// there is still no -- for a reason that lives in the CANDIDATE PREDICATE and not in this
    /// arithmetic: a collector candidate is a slab that no live block points at, so its maintained
    /// live bytes are genuinely zero. The two tests answer different halves of the same question,
    /// and both are needed: this one that the knob is real, that one that nothing in a running
    /// store currently presents it with a partially-live candidate.
    #[test]
    fn a_published_live_tally_makes_used_bytes_mean_live_block_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        // Equal sizes, so nothing below can be satisfied by the slabs merely differing in size --
        // which is the key the order actually used to fall through to.
        store.install_slab(0, &vec![b'a'; 1_000]).unwrap();
        store.install_slab(1, &vec![b'b'; 1_000]).unwrap();
        store.install_slab(2, &vec![b'c'; 1_000]).unwrap();
        store.install_slab(3, b"current").unwrap();

        // THE PREMISE, restated where it is about to be overturned.
        let before = store.gc_utility_candidates(3, Vec::<u64>::new()).unwrap();
        assert_eq!(
            before.len(),
            3,
            "three slabs are below the retention floor and collectable"
        );
        assert!(
            before
                .iter()
                .all(|candidate| candidate.used_bytes == 0
                    && candidate.utility_basis_points == 0),
            "with nothing published, every candidate reports the old zero: {before:?}"
        );

        store.publish_live_block_bytes(BTreeMap::from([
            (
                0_u64,
                BlockStoreSlabLive {
                    live_block_refs: 2,
                    live_bytes: 200,
                },
            ),
            (
                1_u64,
                BlockStoreSlabLive {
                    live_block_refs: 9,
                    live_bytes: 900,
                },
            ),
        ]));

        let after = store.gc_utility_candidates(3, Vec::<u64>::new()).unwrap();
        assert_eq!(after.len(), 3, "the same three candidates: {after:?}");
        let by_id = |block_slab_id: u64| {
            after
                .iter()
                .find(|candidate| candidate.block_slab_id == block_slab_id)
                .unwrap_or_else(|| panic!("candidate {block_slab_id} missing from {after:?}"))
        };
        assert_eq!(by_id(0).used_bytes, 200);
        assert_eq!(by_id(0).total_bytes, 1_000);
        assert_eq!(by_id(0).stale_bytes, 800);
        assert_eq!(by_id(0).utility_basis_points, 2_000);
        assert_eq!(by_id(1).used_bytes, 900);
        assert_eq!(by_id(1).utility_basis_points, 9_000);
        // Absent from the published tally is ZERO LIVE BYTES, not "unknown": the publisher walks
        // its whole index, so a slab it did not name holds nothing live.
        assert_eq!(by_id(2).used_bytes, 0);
        assert_eq!(by_id(2).utility_basis_points, 0);

        // HIGHEST GARBAGE FIRST, which is what the sort comment has always claimed and what a
        // uniformly zero first key could never deliver.
        assert_eq!(
            after
                .iter()
                .map(|candidate| candidate.block_slab_id)
                .collect::<Vec<_>>(),
            vec![2, 0, 1],
            "ascending live fraction is descending garbage: {after:?}"
        );

        let plan = store
            .gc_policy_plan(
                3,
                Vec::<u64>::new(),
                &BlockStoreGcPolicy::with_slab_garbage_floor(4_000, None),
            )
            .unwrap();
        // THE DENOMINATOR: three candidates were offered to the floor.
        assert_eq!(plan.candidate_count, 3, "{plan:?}");
        assert_eq!(
            plan.skipped_by_policy_count, 1,
            "the 90%-live slab is 1,000 bp of garbage and the floor is 4,000, so the floor \
             excludes it -- which it could not do for any slab, at any setting, before a tally \
             was published: {plan:?}"
        );
        assert_eq!(
            plan.selected_block_slab_ids,
            vec![2, 0],
            "and the two above the floor are selected, most-garbage first: {plan:?}"
        );
        assert_eq!(plan.candidate_used_bytes, 1_100);
        assert_eq!(plan.candidate_total_bytes, 3_000);

        // The read-only whole-store view agrees with what the plan was handed.
        let fractions = store.slab_live_fractions().unwrap();
        assert_eq!(fractions.len(), 4, "every slab, not just the candidates");
        let live_points = fractions
            .iter()
            .map(|fraction| fraction.live_basis_points)
            .collect::<Vec<_>>();
        assert_eq!(live_points, vec![2_000, 9_000, 0, 0], "{fractions:?}");
    }

    /// A slab the PUBLISHED TALLY still credits with live bytes is not reclaimed, however little
    /// of it is live.
    ///
    /// The tally's own header says it "only ever KEEPS a slab; it never grants permission to delete
    /// one". Its only consumer was the garbage floor, and a floor is a threshold: at the shipped
    /// 4,000 basis points a slab that is 20% live is 8,000 bp of garbage and clears it. So the
    /// tally could keep a slab only once it was more than 60% live.
    ///
    /// Two arms on ONE fixture, differing only in whether a tally was published, so the number the
    /// assertions move is the tally and not the store.
    #[test]
    fn a_slab_the_tally_still_credits_with_live_bytes_is_not_reclaimed() {
        fn arm(publish: bool) -> (BlockStoreGcReport, Vec<u64>) {
            let dir = tempfile::tempdir().unwrap();
            let store = BlockStore::new(dir.path());
            // Equal sizes: nothing below can be satisfied by the slabs merely differing in length.
            store.install_slab(0, &vec![b'a'; 1_000]).unwrap();
            store.install_slab(1, &vec![b'b'; 1_000]).unwrap();
            store.install_slab(2, b"current").unwrap();
            if publish {
                // Slab 0 is 20% live -- 8,000 bp of garbage, which clears the shipped 4,000 floor.
                // Slab 1 is named nowhere, which the publisher's contract reads as zero live bytes.
                store.publish_live_block_bytes(BTreeMap::from([(
                    0_u64,
                    BlockStoreSlabLive {
                        live_block_refs: 2,
                        live_bytes: 200,
                    },
                )]));
            }
            // The caller's live id set is EMPTY in both arms. That is the disagreement being
            // tested: the walk says nothing is live, the tally says slab 0 is.
            let report = store
                .gc_slabs_before_with_live_refs(2, Vec::<u64>::new())
                .unwrap();
            let left = store.slab_ids().unwrap();
            (report, left)
        }

        let (without, left_without) = arm(false);
        let (with, left_with) = arm(true);

        // THE DENOMINATOR, and the control. With no tally published the check reads zero and the
        // round reclaims both slabs below the floor, exactly as it did before.
        assert_eq!(
            without.removed_block_slab_ids,
            vec![0, 1],
            "the unpublished arm must reclaim both candidates, or the arm below proves nothing: \
             {without:?}"
        );
        assert!(
            without.retained_live_bytes_block_slab_ids.is_empty(),
            "nothing was published, so nothing can be held back by a tally: {without:?}"
        );
        assert_eq!(without.retained_live_bytes_physical_bytes, 0);
        assert_eq!(left_without, vec![2], "only the current slab survives: {left_without:?}");

        // THE TWO HALVES, ASSERTED SEPARATELY.
        //
        // Half one: the slab the tally credits is held back, named, and still on disk.
        assert_eq!(
            with.retained_live_bytes_block_slab_ids,
            vec![0],
            "the 20%-live slab must be refused, not merely under-selected: {with:?}"
        );
        assert_eq!(
            with.retained_live_bytes_physical_bytes, 1_000,
            "and reported at its own physical size: {with:?}"
        );
        assert!(
            with.retained_block_slab_ids.contains(&0),
            "a refused slab is retained: {with:?}"
        );
        assert!(
            left_with.contains(&0),
            "and its file is still in the store: {left_with:?}"
        );

        // Half two: the round still did its work on the slab the tally agrees is dead. A check
        // that refused everything would satisfy half one and be useless.
        assert_eq!(
            with.removed_block_slab_ids,
            vec![1],
            "the slab with no tallied live bytes is still reclaimed: {with:?}"
        );
        assert!(
            !left_with.contains(&1),
            "and its file is gone: {left_with:?}"
        );
        assert_eq!(left_with, vec![0, 2], "{left_with:?}");

        // The refusal is not double-counted as an ordinary live-set retention: the caller's id set
        // was empty in both arms, so that list must stay empty.
        assert!(
            with.retained_live_block_slab_ids.is_empty(),
            "the caller named no live slabs, so `retained_live` must not absorb the refusal: \
             {with:?}"
        );
    }

    #[test]
    fn utility_gc_selects_low_utility_stale_slabs_with_bound() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.install_slab(0, b"small").unwrap();
        store.install_slab(1, b"largest-stale-segment").unwrap();
        store.install_slab(2, b"live-segment").unwrap();
        store.install_slab(3, b"current-segment").unwrap();

        let candidates = store.gc_utility_candidates(3, [2_u64]).unwrap();
        assert_eq!(
            candidates
                .iter()
                .map(|candidate| candidate.block_slab_id)
                .collect::<Vec<_>>(),
            vec![1, 0]
        );
        assert!(candidates
            .iter()
            .all(|candidate| candidate.utility_score == 0));
        assert!(candidates
            .iter()
            .all(|candidate| candidate.utility_basis_points == 0));
        assert!(candidates.iter().all(|candidate| candidate.used_bytes == 0));
        assert!(candidates
            .iter()
            .all(|candidate| candidate.stale_bytes == candidate.total_bytes));
        assert!(candidates
            .iter()
            .all(|candidate| candidate.created_unix_ms.is_some()));
        assert!(candidates
            .iter()
            .all(|candidate| candidate.updated_unix_ms.is_some()));
        assert!(candidates
            .iter()
            .all(|candidate| candidate.age_ms.is_some()));

        let no_op = store
            .gc_slabs_before_with_live_refs_utility(3, [2_u64], 0, true)
            .unwrap();
        assert!(no_op.removed_block_slab_ids.is_empty());
        assert_eq!(no_op.removed_physical_bytes, 0);
        assert_eq!(store.slab_ids().unwrap(), vec![0, 1, 2, 3]);

        let report = store
            .gc_slabs_before_with_live_refs_utility(3, [2_u64], 1, true)
            .unwrap();
        assert_eq!(report.removed_block_slab_ids, vec![1]);
        assert_eq!(report.delayed_destroy_block_slab_ids, vec![1]);
        assert_eq!(
            report.removed_physical_bytes,
            b"largest-stale-segment".len() as u64
        );
        assert_eq!(
            report.delayed_destroy_physical_bytes,
            b"largest-stale-segment".len() as u64
        );
        assert_eq!(report.retained_block_slab_ids, vec![0, 2, 3]);
        assert_eq!(report.retained_live_block_slab_ids, vec![2]);
        assert_eq!(
            report.retained_live_physical_bytes,
            b"live-segment".len() as u64
        );
        assert_eq!(store.slab_ids().unwrap(), vec![0, 2, 3]);
        assert_eq!(store.delayed_destroy_slab_ids().unwrap(), vec![1]);
        let delayed_reports = store.delayed_destroy_slab_reports().unwrap();
        assert_eq!(delayed_reports.len(), 1);
        assert_eq!(delayed_reports[0].block_slab_id, 1);
        assert_eq!(
            delayed_reports[0].physical_bytes,
            b"largest-stale-segment".len() as u64
        );
        assert!(delayed_reports[0].modified_unix_ms.is_some());
    }

    #[test]
    fn slab_garbage_floor_gates_reclaim_by_garbage_ratio() {
        // garbage-ratio GC conformance: reclaim is gated on a minimum slab garbage ratio
        // (garbage = 10_000 - slab live-fraction). Floor 0 (the default) reclaims every
        // eligible slab as before; a floor above a slab's garbage ratio excludes it.
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.install_slab(0, b"stale-a").unwrap();
        store.install_slab(1, b"stale-b").unwrap();
        store.install_slab(2, b"kept-above-floor").unwrap();
        let floor_zero = store
            .gc_policy_plan(
                2,
                Vec::<u64>::new(),
                &BlockStoreGcPolicy::with_slab_garbage_floor(0, None),
            )
            .unwrap();
        assert_eq!(floor_zero.selected_block_slab_ids, vec![0, 1]);
        assert_eq!(floor_zero.skipped_by_policy_count, 0);
        let floor_impossible = store
            .gc_policy_plan(
                2,
                Vec::<u64>::new(),
                &BlockStoreGcPolicy::with_slab_garbage_floor(10_001, None),
            )
            .unwrap();
        assert!(floor_impossible.selected_block_slab_ids.is_empty());
        assert_eq!(floor_impossible.skipped_by_policy_count, 2);
    }

    /// The per-round budget is INERT on the production path, and that is now written down.
    ///
    /// `BlockStoreGcPolicy` can bound a round two ways -- a slab count and a physical-byte total
    /// -- and `policy_gc_plans_and_applies_byte_bounded_destroy` proves both work. Neither binds
    /// in production: `with_slab_garbage_floor` is the only constructor the scheduled cycle uses
    /// and it sets both to 0, which means "no limit". The operator path does not even reach the
    /// policy layer, and the purge takes no budget at all.
    ///
    /// A capability that is implemented, tested, and switched off everywhere it would matter is
    /// the hardest kind to notice: the tests are green, the struct looks complete, and nothing
    /// says the shipped path opted out. This test is what says it. It is deliberately an
    /// assertion of the CURRENT state rather than a fix -- changing a shipped default is a policy
    /// call, and the recommendation attached to this work is that the PURGE should be capped
    /// (unbounded unlinking under the store lock, linear in quarantine depth) while the
    /// COLLECTOR's budget should stay off until the victim ordering it would truncate is the
    /// intended one. Capping a wrong order makes the wrong slabs survive.
    ///
    /// So: when someone switches a budget on, this test fails, and the failure is the review
    /// prompt. It cannot go back to being inert quietly.
    #[test]
    fn the_production_gc_policy_ships_with_both_round_budgets_off() {
        let shipped = BlockStoreGcPolicy::with_slab_garbage_floor(
            crate::engine::reports::DEFAULT_BLOCK_GC_MIN_SLAB_GARBAGE_BASIS_POINTS,
            None,
        );
        assert_eq!(
            shipped.max_destroy_slabs, 0,
            "the slab-count budget is off on this constructor, which the scheduled cycle no \
             longer builds its policy from -- it fills the whole policy from its request. \
             Turning a budget on HERE is still a policy change for every other caller"
        );
        assert_eq!(
            shipped.max_destroy_physical_bytes, 0,
            "and so is the byte budget"
        );

        // The halves are separate: a budget being CONSTRUCTIBLE is not a budget being APPLIED,
        // and asserting only the first would leave the shipped path unexamined. This is the
        // second half -- the plumbing works, so 0 really does mean "chose not to", not "cannot".
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.install_slab(0, b"a").unwrap();
        store.install_slab(1, b"b").unwrap();
        store.install_slab(2, b"current").unwrap();
        let bounded = store
            .gc_policy_plan(2, Vec::<u64>::new(), &BlockStoreGcPolicy::max_slabs(1))
            .unwrap();
        assert_eq!(
            bounded.selected_block_slab_ids.len(),
            1,
            "a budget of one really does bound a round: {bounded:?}"
        );
        assert_eq!(bounded.skipped_by_budget_count, 1);
        let unbounded = store.gc_policy_plan(2, Vec::<u64>::new(), &shipped).unwrap();
        assert_eq!(
            unbounded.selected_block_slab_ids.len(),
            2,
            "and the shipped policy bounds nothing: {unbounded:?}"
        );
        assert_eq!(unbounded.skipped_by_budget_count, 0);
    }

    /// A BYTE BUDGET SMALLER THAN ONE SLAB ADMITS ONE SLAB AND THEN YIELDS.
    ///
    /// This is the behaviour that separates a spending bound from a refusal, driven through the
    /// real planner rather than re-derived from the arithmetic. Under the overshoot form the
    /// budget once had -- `selected + candidate.bytes > ceiling` from a `selected` of 0 -- a
    /// ceiling below one candidate rejected the FIRST candidate and every candidate behind it, so
    /// the stage selected nothing and went on selecting nothing every round. MEASURED: on that
    /// form this test fails with 0 slabs selected against the 1 asserted here.
    ///
    /// BOTH HALVES ARE ASSERTED, and neither alone would do: "exactly one slab selected" also
    /// holds if nothing was ever offered, and "one candidate turned away by the budget" also holds
    /// if none was admitted. The candidate count is the denominator for both.
    #[test]
    fn a_sub_slab_byte_budget_admits_one_slab_then_yields() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.install_slab(0, b"first-collectable-slab").unwrap();
        store.install_slab(1, b"second-collectable-slab").unwrap();
        store.install_slab(2, b"current").unwrap();

        // ONE BYTE: smaller than either candidate, the shape that used to close the gate
        // permanently. The count bound is off, so the byte bound is the only thing acting.
        let policy = BlockStoreGcPolicy {
            max_scan_slabs: 0,
            scan_after_slab_id: None,
            max_destroy_slabs: 0,
            max_destroy_physical_bytes: 1,
            max_utility_score: None,
            min_age_ms: None,
            min_slab_garbage_basis_points: None,
        };
        let plan = store.gc_policy_plan(2, Vec::<u64>::new(), &policy).unwrap();

        assert_eq!(
            plan.candidate_count, 2,
            "DENOMINATOR: this says nothing unless both slabs were offered: {plan:?}"
        );
        assert_eq!(
            plan.selected_block_slab_ids.len(),
            1,
            "a one-byte budget must still admit the first candidate; a bound that selects nothing \
             has switched the stage off rather than bounded it: {plan:?}"
        );
        assert_eq!(
            plan.skipped_by_budget_count, 1,
            "and the candidate behind it must be turned away BY THE BUDGET, or the budget did not \
             bind at all: {plan:?}"
        );
    }

    #[test]
    fn policy_gc_plans_and_applies_byte_bounded_destroy() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.install_slab(0, b"small").unwrap();
        store.install_slab(1, b"largest-stale-segment").unwrap();
        store.install_slab(2, b"live-segment").unwrap();
        store.install_slab(3, b"current-segment").unwrap();

        let policy = BlockStoreGcPolicy {
            max_scan_slabs: 0,
            scan_after_slab_id: None,
            max_destroy_slabs: 2,
            max_destroy_physical_bytes: b"small".len() as u64,
            max_utility_score: Some(0),
            min_age_ms: Some(0),
            min_slab_garbage_basis_points: None,
        };
        let plan = store.gc_policy_plan(3, [2_u64], &policy).unwrap();
        assert_eq!(plan.retain_from_block_slab_id, 3);
        assert_eq!(plan.candidate_count, 2);
        assert_eq!(
            plan.candidate_physical_bytes,
            (b"small".len() + b"largest-stale-segment".len()) as u64
        );
        assert_eq!(plan.candidate_total_bytes, plan.candidate_physical_bytes);
        assert_eq!(plan.candidate_used_bytes, 0);
        assert_eq!(plan.candidate_stale_bytes, plan.candidate_physical_bytes);
        assert_eq!(plan.candidate_utility_basis_points, 0);
        // A SPENDING bound: nothing has been spent when the first candidate is considered, so
        // the highest-garbage candidate is admitted even though it alone exceeds the ceiling,
        // and the round yields behind it. Under the overshoot form this budget once had, that
        // first candidate was REFUSED and the small one behind it taken -- so once every
        // candidate was oversized, a round selected nothing at all.
        assert_eq!(plan.selected_block_slab_ids, vec![1]);
        assert_eq!(
            plan.selected_physical_bytes,
            b"largest-stale-segment".len() as u64
        );
        assert_eq!(plan.skipped_by_policy_count, 0);
        assert_eq!(plan.skipped_by_policy_physical_bytes, 0);
        assert_eq!(plan.skipped_by_budget_count, 1);
        assert_eq!(plan.skipped_by_budget_physical_bytes, b"small".len() as u64);
        assert_eq!(
            plan.candidates
                .iter()
                .map(|candidate| candidate.block_slab_id)
                .collect::<Vec<_>>(),
            vec![1, 0]
        );

        let report = store
            .gc_slabs_before_with_live_refs_policy(3, [2_u64], policy, true)
            .unwrap();
        assert_eq!(report.removed_block_slab_ids, vec![1]);
        assert_eq!(report.delayed_destroy_block_slab_ids, vec![1]);
        assert_eq!(report.retained_block_slab_ids, vec![0, 2, 3]);
        assert_eq!(store.slab_ids().unwrap(), vec![0, 2, 3]);
        assert_eq!(store.delayed_destroy_slab_ids().unwrap(), vec![1]);
    }

    /// Install, quarantine and purge, timed apart.
    ///
    /// A purge round used to unlink every quarantined slab with the store's lock held, so the
    /// round was unbounded in the amount of work it did. Whether that is the expensive part, or
    /// whether getting there is, is what this separates -- an earlier attempt timed all three
    /// together at twenty thousand slabs and did not finish in an hour.
    ///
    /// THE PURGE IS NOW DRAINED IN ROUNDS, because one call no longer finishes it. The longest
    /// single round is what the lock hold costs and is printed beside the total; a total alone
    /// would say the cap had made things slower while hiding that the thing it bounds got
    /// shorter. The round count is printed too: at 3,200 slabs and a budget of 1,000 it is the
    /// four that the arithmetic predicts, so a drain that quietly stopped early would show up
    /// here as a count that is too small rather than as a number nobody checks.
    #[test]
    fn quarantine_and_purge_timed_by_phase() {
        for slabs in [200u64, 800, 3_200] {
            let dir = tempfile::tempdir().unwrap();
            let store = BlockStore::new(dir.path());

            let started = std::time::Instant::now();
            for id in 0..slabs {
                store.install_slab(id, b"slab-contents").unwrap();
            }
            let install = started.elapsed().as_secs_f64() * 1e3;

            let started = std::time::Instant::now();
            let quarantined = store
                .gc_slabs_before_with_live_refs_delayed_destroy(slabs - 1, [slabs - 1])
                .unwrap()
                .delayed_destroy_block_slab_ids
                .len();
            let quarantine = started.elapsed().as_secs_f64() * 1e3;
            // DENOMINATOR: the purge below really has this much to drain.
            assert_eq!(
                quarantined as u64,
                slabs - 1,
                "the quarantine phase must really have set aside {} slabs",
                slabs - 1
            );

            let expected_rounds = quarantined.div_ceil(DELAYED_DESTROY_MAX_SLABS_PER_ROUND);
            let started = std::time::Instant::now();
            let mut destroyed = 0usize;
            let mut rounds = 0usize;
            let mut longest_round_ms = 0.0f64;
            loop {
                let round_started = std::time::Instant::now();
                let report = store.purge_delayed_destroy_slabs_older_than(0).unwrap();
                let round_ms = round_started.elapsed().as_secs_f64() * 1e3;
                longest_round_ms = longest_round_ms.max(round_ms);
                destroyed += report.purged_block_slab_ids.len();
                rounds += 1;
                if !report.budget_exhausted {
                    break;
                }
                assert!(
                    rounds <= expected_rounds + 4,
                    "the drain of {quarantined} slabs did not finish in {} rounds",
                    expected_rounds + 4
                );
            }
            let purge = started.elapsed().as_secs_f64() * 1e3;
            assert_eq!(
                destroyed, quarantined,
                "the rounds together must destroy every quarantined slab"
            );
            assert_eq!(
                rounds, expected_rounds,
                "and must take the number of rounds the budget predicts"
            );

            println!(
                "  {slabs:>5} slabs: install {install:>9.1} ms ({:>6.3} ms each)   quarantine \
                 {quarantine:>9.1} ms   purge {purge:>8.1} ms over {rounds} round(s), longest \
                 round {longest_round_ms:>7.1} ms ({destroyed} destroyed)",
                install / slabs as f64,
            );
        }
    }

    /// A slab roll writes the whole slab manifest, and the counter must SAY SO.
    ///
    /// `slab_manifest_writes` is `pub` on this crate and documented "times the whole slab manifest
    /// was written out". It was incremented at ONE of the twelve places that write it -- the
    /// periodic write inside `install_slab` -- so a store that only rolled reported zero while
    /// every roll wrote a whole manifest. Downstream forks read the same field.
    ///
    /// A DELTA ACROSS A REAL ROLL, not an absolute. An apparatus wired to nothing reads zero
    /// before and zero after and would pass an absolute of zero; the delta is what says the roll
    /// is the thing being counted. The roll report is asserted FIRST so a roll that never happened
    /// cannot pass as a roll that wrote nothing.
    #[test]
    fn a_slab_roll_is_counted_as_a_manifest_write() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.append(b"before-the-roll").unwrap();

        let before = store.stats().slab_manifest_writes;
        let report = store.roll_slab().unwrap();
        let after = store.stats().slab_manifest_writes;

        assert_ne!(
            report.new_block_slab_id, report.previous_block_slab_id,
            "the roll must actually have rolled, or the delta below is measuring nothing"
        );
        assert!(
            after >= before + 1,
            "a roll wrote the whole slab manifest but slab_manifest_writes moved {before} -> \
             {after}; this field is pub on a crate other people build on"
        );
    }

    /// And it counts ONE PER WRITE, not "at least once ever".
    ///
    /// The second direction on the same field. A counter bumped once at the first roll and never
    /// again satisfies the delta above; it does not satisfy this. `roll_slab` persists the
    /// manifest exactly once, so five rolls must move the number by exactly five -- an equality,
    /// which is what a mutant that moves the increment somewhere cheaper has to break.
    #[test]
    fn five_slab_rolls_count_their_intent_and_completion_publications() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.append(b"before-the-rolls").unwrap();

        let before = store.stats().slab_manifest_writes;
        let mut rolled = 0u64;
        for _ in 0..5 {
            let report = store.roll_slab().unwrap();
            assert_ne!(
                report.new_block_slab_id, report.previous_block_slab_id,
                "every one of these must be a real roll"
            );
            rolled += 1;
        }
        let after = store.stats().slab_manifest_writes;

        assert_eq!(rolled, 5, "the denominator: five rolls were attempted and five happened");
        assert_eq!(
            after - before,
            10,
            "five rolls owe ten identity publications; slab_manifest_writes moved {before} -> {after}"
        );
    }

    /// Installing slabs must not cost more as the store fills up.
    ///
    /// Writing the slab manifest costs the whole manifest, so writing it per install made
    /// installing n slabs cost n manifests: measured at 111.7 ms per install with two hundred slabs
    /// in the store and 270.7 ms with eight hundred. Written every so often instead, both are about
    /// 5.4 ms and the cost stops tracking the size of the store.
    ///
    /// Counted rather than timed. A duration would assert the right thing on an idle machine and
    /// something else entirely on a busy one; the number of manifest writes is the shape itself.
    #[test]
    fn installing_slabs_durably_binds_each_new_incarnation() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let slabs = 512u64;
        let before = store.stats().slab_manifest_writes;
        for id in 0..slabs {
            store.install_slab(id, b"slab-contents").unwrap();
        }
        let writes = store.stats().slab_manifest_writes;
        assert_eq!(writes - before, slabs * 2, "one intent and completion per physical install");
        // And it is still correct: a reopen sees every slab, whether or not the last write landed.
        drop(store);
        let reopened = BlockStore::new(dir.path());
        assert_eq!(
            reopened.slab_ids().unwrap().len(),
            slabs as usize,
            "every installed slab must still be there after a reopen"
        );
    }

    /// The roll predicate answered at its threshold, which nothing asked it before.
    ///
    /// `should_roll_before_append` is called on EVERY append, and the shipped slab target is a
    /// GiB. Every test in this crate writes a few KB into a tempdir, so
    /// `write_offset + record_len > slab_target_bytes` is false in all of them and only the
    /// `write_offset > 0` conjunct is ever exercised. Measured by mutation: replacing the whole
    /// predicate with `false` -- an append that can never roll, one slab for ever -- leaves all
    /// 82 block-store tests green, while replacing it with the bare `write_offset > 0` is caught
    /// at once. So the half that decides WHEN to roll was untested and the half that decides
    /// whether a slab is empty was not.
    ///
    /// This asks the predicate directly, at numbers a fixture cannot reach, which is the only way
    /// to reach the threshold without seeding a gibibyte. Both predicates are here because they
    /// are deliberately different and the difference is the thing worth pinning: one asks "will
    /// THIS record overflow", the other "is the slab full enough to roll now".
    #[test]
    fn the_roll_predicates_answer_at_their_thresholds() {
        // THE EMPTY-SLAB GUARD. A freshly rolled slab must not roll again, however large the
        // record: without this a background cycle mints an empty slab every pass.
        assert!(
            !should_roll_before_append(0, 10_000, 100),
            "an empty slab never rolls, even for a record larger than the whole target"
        );
        assert!(!slab_is_at_target(0, 100), "an empty slab is never at target");

        // THE THRESHOLD ITSELF, asserted on both sides of the boundary and ON it. A record that
        // exactly fills the target is written where it is; the first byte past it rolls.
        assert!(
            !should_roll_before_append(90, 10, 100),
            "a record that exactly fills the target does not roll: 90 + 10 == 100"
        );
        assert!(
            should_roll_before_append(90, 11, 100),
            "the first byte past the target rolls: 90 + 11 > 100"
        );
        assert!(
            should_roll_before_append(100, 1, 100),
            "a slab already at target rolls for any non-empty record"
        );
        assert!(
            !should_roll_before_append(100, 0, 100),
            "and a zero-length record at the target does not"
        );

        // `slab_is_at_target` answers the OTHER question, with no record in hand, and its
        // boundary is inclusive where the one above is exclusive.
        assert!(
            !slab_is_at_target(99, 100),
            "under target is not at target"
        );
        assert!(
            slab_is_at_target(100, 100),
            "exactly at target IS at target -- inclusive, unlike should_roll_before_append"
        );
        assert!(slab_is_at_target(101, 100), "and past it stays at target");

        // THE DENOMINATOR FOR WHY THIS TEST HAS TO ASK DIRECTLY: the shipped target is large
        // enough that no tempdir fixture in this crate crosses it.
        let shipped = effective_block_slab_target_bytes();
        assert!(
            shipped >= 1 << 20,
            "the shipped slab target is {shipped} bytes; a fixture-driven roll test would have \
             to write that much, which is why this one asks the predicate instead"
        );
    }

    /// THE CEILING THE ADDRESS WORD RESTS ON, ASKED AT THE CAP AND NOT AT THE FIXTURE DEFAULT.
    ///
    /// The low half of an address holds `0 ..= u32::MAX`, and what keeps a recorded offset inside
    /// that is the roll predicate, not arithmetic. The claim is "an offset can never EQUAL the
    /// slab target", and the two assertions below are the whole proof of it at the largest target
    /// an operator may now configure -- one that a fixture would have to write four gibibytes to
    /// reach, which is why this asks the predicate directly.
    ///
    /// The fixture default proves nothing here: at a 1 GiB target every offset fits in 30 bits
    /// and the boundary is never approached. This campaign has twice shipped a premise that was
    /// true at the default and false at what an operator is told to set.
    #[test]
    fn an_offset_can_never_equal_the_slab_target_so_the_low_half_holds_it() {
        let cap = crate::storage_config::MAX_BLOCK_SLAB_TARGET_BYTES;
        assert_eq!(
            cap - 1,
            MAX_ADDRESSABLE_BLOCK_OFFSET,
            "the cap and the addressable offset must be one apart, or one of them is wrong"
        );

        // THE HIGHEST OFFSET A STORE CAN RECORD. At a target of 2^32 a record starting at
        // 2^32 - 1 does not roll, so that offset IS reachable -- and it is exactly u32::MAX.
        assert!(
            !should_roll_before_append(MAX_ADDRESSABLE_BLOCK_OFFSET, 1, cap),
            "an offset of u32::MAX must still be writable at the capped target, or the ceiling \
             is lower than the cap says"
        );

        // AND THE FIRST OFFSET IT CANNOT. At the target itself, any record at all rolls, so no
        // record is ever recorded at an offset equal to the target. `record_len >= 1` is what
        // makes this total: `encode_block_record` always emits at least a header.
        assert!(
            should_roll_before_append(cap, 1, cap),
            "an offset equal to the target must roll; if it did not, the usable ceiling would be \
             the target minus one RECORD rather than minus one BYTE"
        );
        assert!(
            crate::block_store::record::BLOCK_RECORD_HEADER_LEN >= 1,
            "a zero-length record would make the roll predicate's strict comparison reachable at \
             the target itself, and the offset would not fit"
        );

        // The round trip AT that ceiling, through the real constructor rather than through the
        // packing helpers alone.
        let at_ceiling = ElementEntry::try_from_parts(
            MAX_ADDRESSABLE_BLOCK_SLAB_ID,
            MAX_ADDRESSABLE_BLOCK_OFFSET,
            4,
            Some(1),
            Some(2),
        )
        .expect("the ceiling itself must be addressable");
        assert_eq!(at_ceiling.block_slab_id(), MAX_ADDRESSABLE_BLOCK_SLAB_ID);
        assert_eq!(at_ceiling.offset(), MAX_ADDRESSABLE_BLOCK_OFFSET);

        // And through the stored form, because that is where a merged word is actually carried.
        let stored = serde_json::to_string(&at_ceiling).expect("address serializes");
        let back: ElementEntry = serde_json::from_str(&stored).expect("address round-trips");
        assert_eq!(back, at_ceiling, "the ceiling did not survive the stored form");
    }

    /// A SLAB ID THAT DOES NOT FIT IS REFUSED. Fed one, and the refusal is the assertion.
    ///
    /// The control is the half that matters: the value one below is ACCEPTED, so this is a
    /// boundary and not a constructor that refuses everything. And the truncation that would have
    /// happened instead is spelled out -- `as u32` on the refused id produces a small, entirely
    /// plausible slab id, which is why saturating or narrowing here would be corruption rather
    /// than a visible failure.
    #[test]
    fn an_out_of_range_slab_id_is_refused_rather_than_truncated() {
        let too_large = MAX_ADDRESSABLE_BLOCK_SLAB_ID + 3; // past the two reserved sentinels too
        let refused = ElementEntry::try_from_parts(too_large, 0, 4, Some(1), None)
            .expect_err("a slab id past the addressable range must be refused");
        assert_eq!(refused.block_slab_id, too_large);
        assert!(
            refused.to_string().contains("does not fit the address word"),
            "the refusal does not say what is wrong: {refused}"
        );

        let accepted =
            ElementEntry::try_from_parts(MAX_ADDRESSABLE_BLOCK_SLAB_ID, 0, 4, Some(1), None)
                .expect("the largest addressable slab id must be accepted");
        assert_eq!(accepted.block_slab_id(), MAX_ADDRESSABLE_BLOCK_SLAB_ID);

        assert_ne!(
            u64::from(too_large as u32),
            too_large,
            "this id survives a truncation, so it does not demonstrate what the refusal prevents"
        );
    }

    /// AN OFFSET THAT DOES NOT FIT IS REFUSED. Fed one, with the same two controls.
    #[test]
    fn an_out_of_range_offset_is_refused_rather_than_truncated() {
        let too_large = MAX_ADDRESSABLE_BLOCK_OFFSET + 1;
        let refused = ElementEntry::try_from_parts(1, too_large, 4, Some(1), None)
            .expect_err("an offset past the addressable range must be refused");
        assert_eq!(refused.offset, too_large);
        assert!(
            refused.to_string().contains("does not fit the address word"),
            "the refusal does not say what is wrong: {refused}"
        );

        let accepted =
            ElementEntry::try_from_parts(1, MAX_ADDRESSABLE_BLOCK_OFFSET, 4, Some(1), None)
                .expect("the largest addressable offset must be accepted");
        assert_eq!(accepted.offset(), MAX_ADDRESSABLE_BLOCK_OFFSET);

        // Truncated, this offset is ZERO -- the first record in the slab. A read following it
        // would return a real block's bytes, with no error anywhere.
        assert_eq!(
            too_large as u32, 0,
            "this offset does not truncate to a plausible one, so it does not demonstrate what \
             the refusal prevents"
        );
    }

    /// The infallible spelling RAISES the same refusal rather than truncating.
    #[test]
    #[should_panic(expected = "does not fit the address word")]
    fn from_parts_panics_on_an_address_it_cannot_name() {
        let _ = ElementEntry::from_parts(1, MAX_ADDRESSABLE_BLOCK_OFFSET + 1, 4, Some(1), None);
    }

    /// THE TWO SENTINELS ARE ADDRESSABLE AND RESERVED, WHICH ARE DIFFERENT CLAIMS.
    ///
    /// Addressable: they survive the word, so a log-resident block stays recognisable as one.
    /// Reserved: they are above every slab id a store mints, so no real slab can ever be mistaken
    /// for one. A sentinel that satisfied only the first would collide with a real slab.
    #[test]
    fn the_log_resident_sentinels_are_addressable_and_reserved() {
        for sentinel in [
            crate::engine::HOT_BLOCK_SLAB_ID,
            crate::wal_record::WAL_LOG_SLAB_ID,
        ] {
            assert!(
                sentinel > MAX_ADDRESSABLE_BLOCK_SLAB_ID,
                "sentinel {sentinel} is inside the mintable range"
            );
            let address = ElementEntry::try_from_parts(sentinel, 7, 4, None, Some(9))
                .expect("a sentinel address must be constructible");
            assert_eq!(address.block_slab_id(), sentinel);
            assert_eq!(address.offset(), 7);
            assert!(crate::wal_record::is_wal_resident(address.block_slab_id()));
        }
    }

    /// THE STORED SHAPE CARRIES ONE WORD, AND THE SPLIT SPELLING IS REFUSED BY NAME.
    ///
    /// THE MUTANT THIS EXISTS TO KILL is a one-line change: give the merged field
    /// `alias = "ps"`. An index written before the merge would then load, silently, with its slab
    /// id read as a whole address word -- slab 0 and an offset of whatever the slab id was. Every
    /// read through it would go to the wrong place and nothing would report anything. So this
    /// feeds the conversion exactly that document and requires a failure.
    #[test]
    fn a_split_address_is_refused_and_a_merged_one_round_trips() {
        let address = ElementEntry::from_parts(3, 4096, 128, Some(1), Some(2));
        let stored = serde_json::to_value(&address).expect("address serializes");
        let object = stored.as_object().expect("the stored address is a map");
        assert!(
            object.contains_key("a"),
            "the stored address does not carry the merged word: {stored}"
        );
        assert!(
            !object.contains_key("ps") && !object.contains_key("o"),
            "the stored address still carries the split spelling: {stored}"
        );
        assert_eq!(
            object.get("a").and_then(serde_json::Value::as_u64),
            Some(make_block_address_word(3, 4096)),
            "the stored word is not the two halves packed"
        );
        let back: ElementEntry = serde_json::from_value(stored).expect("address round-trips");
        assert_eq!(back, address);

        // The split spelling, exactly as an older binary wrote it.
        for split in [
            serde_json::json!({"ps": 3, "o": 4096, "l": 128, "pi": 1, "oi": 2, "rs": 7}),
        ] {
            let refused = serde_json::from_value::<ElementEntry>(split.clone())
                .expect_err("a split address must not load: {split}");
            assert!(
                refused.to_string().contains("no address word")
                    && refused.to_string().contains("two separate fields"),
                "the split address {split} failed for some other reason: {refused}"
            );
        }

        // AND IT MUST NOT LOAD AS A DEFAULT EITHER. The refusal above is only worth something if
        // the same document would otherwise have produced slab 0 offset 0 -- a real address for
        // the first block of the first slab. Nothing here may come back at all.
        let split = serde_json::json!({"ps": 3, "o": 4096, "l": 128, "pi": 1});
        assert!(
            serde_json::from_value::<ElementEntry>(split).is_err(),
            "a split address produced an address rather than a failure"
        );
    }

    /// THE POSITIONAL ENCODING REFUSES THE OLD RECORD TOO, AND FOR A DIFFERENT REASON.
    ///
    /// The index log packs an address as an ARRAY: a field is a position, not a name, so there
    /// are no unknown keys to notice and the JSON refusal above says nothing about it. What
    /// protects it is the array LENGTH -- an address written before the merge is THREE elements
    /// longer than this struct has fields, and the three have separate causes:
    ///
    ///   * ONE because the slab id and the offset became a single word.
    ///   * TWO because `rs` and `h` were retired from the wire struct. That is why this number
    ///     moved: it was ONE while those slots were still written as nil.
    ///
    /// The distinction matters because only the first was a REINTERPRETATION risk -- an old `ps`
    /// read as the new `a` is a well-formed address for a different block. The other two are a
    /// shorter array meeting a longer one, which `shorter_struct_against_an_existing_row` shows is
    /// refused by length rather than reinterpreted.
    ///
    /// This builds the old array by hand and requires the decode to fail. Without it the merge
    /// would rest on an assumption about `rmp_serde`'s tolerance for a length mismatch, and a
    /// tolerant decoder would read the old `ps` as the new `a` -- exactly the silent
    /// mis-parse the whole migration exists to prevent.
    #[test]
    fn a_positionally_packed_split_address_does_not_decode_as_a_merged_one() {
        let address = ElementEntry::from_parts(3, 4096, 128, Some(1), Some(2));
        let mut merged = Vec::new();
        address
            .serialize(&mut rmp_serde::Serializer::new(&mut merged))
            .expect("the merged address packs positionally");
        let round_tripped: ElementEntry =
            rmp_serde::from_slice(&merged).expect("and unpacks again");
        assert_eq!(round_tripped, address);

        // The old shape: the same values with the slab id and the offset as two elements, AND the
        // two retired slots still present -- eight elements against this struct's five.
        let mut split = Vec::new();
        (
            3u64,
            4096u64,
            128u64,
            Some(1u64),
            Some(2u64),
            Some(7u32),
            Some(1u64),
            None::<String>,
        )
            .serialize(&mut rmp_serde::Serializer::new(&mut split))
            .expect("the split address packs positionally");
        // The msgpack fixarray header is `0x90 | n`, so the element COUNT is readable straight
        // off the first byte -- which is the property the refusal rests on, and comparing byte
        // lengths would not have shown it (the halves carry the same numbers either way).
        assert_eq!(merged[0] & 0xF0, 0x90, "the merged form is a fixarray");
        assert_eq!(split[0] & 0xF0, 0x90, "and so is the split one");
        // BOTH COUNTS ARE STATED, not just their difference: a relationship that holds can hold
        // at the wrong pair of numbers, and these two moved for different reasons.
        assert_eq!(
            5,
            (merged[0] & 0x0F) as usize,
            "the merged address packs FIVE elements -- `a`, `l`, `pi`, `oi`, `g`. It was seven \
             until `rs` and `h` were retired; if this is not five, the struct changed and the \
             split fixture below no longer describes what it is being compared against"
        );
        assert_eq!(
            8,
            (split[0] & 0x0F) as usize,
            "the pre-merge shape packs EIGHT elements: slab, offset, length, page_id, object_id, \
             routing_slot, generation, sha256"
        );
        assert_eq!(
            (split[0] & 0x0F) as usize,
            (merged[0] & 0x0F) as usize + 3,
            "the old shape must be exactly three elements longer than the new one -- one because \
             two u64 fields became one word, two because `rs` and `h` left the struct; if the \
             counts matched, the length is not what separates them"
        );
        assert!(
            rmp_serde::from_slice::<ElementEntry>(&split).is_err(),
            "a positionally packed SPLIT address decoded as a merged one; it would have read \
             slab {} as the whole address word",
            3
        );
    }

    /// `make` and `extract` are inverses across the corners, including the ones a store reaches.
    #[test]
    fn the_address_word_packs_and_unpacks_at_every_corner() {
        let corners = [
            (0u32, 0u32),
            (0, u32::MAX),
            (u32::MAX, 0),
            (u32::MAX, u32::MAX),
            (1, 4096),
            (MAX_ADDRESSABLE_BLOCK_SLAB_ID as u32, u32::MAX),
        ];
        for (slab, offset) in corners {
            let word = make_block_address_word(slab, offset);
            assert_eq!(extract_block_slab_id(word), slab, "slab half of {word}");
            assert_eq!(extract_block_offset(word), offset, "offset half of {word}");
        }
        // The halves must not bleed into each other: the same slab with two offsets differs only
        // in the low half, and the same offset in two slabs only in the high half.
        assert_eq!(
            make_block_address_word(1, 0) ^ make_block_address_word(1, u32::MAX),
            u64::from(u32::MAX)
        );
        assert_eq!(
            make_block_address_word(0, 1) ^ make_block_address_word(u32::MAX, 1),
            u64::from(u32::MAX) << 32
        );
    }

    /// A roll never hands back an id a slab file on disk already holds.
    ///
    /// THIS IS WHAT MAKES A STALE ADDRESS SAFE. A block address names (slab, offset, length); if
    /// a roll could mint an id a file already occupies, a reader holding an address into the old
    /// slab would resolve into a DIFFERENT record's bytes at the same offset. The record header
    /// carries only the block ordinal: the object-id and routing-bucket cross-checks in
    /// `decode_block_record` cannot fire, and the slab-id one has been removed as vacuous -- it
    /// compared the slab a reader opened against itself. That leaves monotonic ids, the
    /// stored-length check and the block ordinal.
    ///
    /// IT DOES NOT LEAVE THE PAYLOAD CHECKSUM, whatever the shape of the sentence suggests. The
    /// checksum is a CRC32C over a record's own payload, so any intact record verifies no matter
    /// who asked for it;
    /// `the_payload_checksum_cannot_tell_one_record_from_another_at_the_same_address` in
    /// `engine::tests::address_footprint` serves an address a different record and shows it comes
    /// back clean. So this derivation is not one defence of several -- under it there is nothing.
    ///
    /// `roll_slab_inner` derives the next id TWICE, from the in-memory id and from the highest id
    /// on disk, and takes the larger. Both derivations were unguarded: dropping the disk half
    /// (`next_from_current.max(next_from_disk)` -> `next_from_current`) left all 82 block-store
    /// tests green. A `max` over two derivations is caught only when BOTH are broken, so the disk
    /// half needs a case where it is the one that wins -- which is this one.
    #[test]
    fn a_roll_never_mints_an_id_a_slab_file_already_holds() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.append(b"the first record").unwrap();

        // A slab file the store does not know about, above the active id. A metadata-only
        // restore, a checkpoint install and a crash mid-roll all reach this state: files on disk
        // whose ids run ahead of the id the store is holding.
        let stranded = 5u64;
        let stranded_bytes = b"bytes that must survive the roll".to_vec();
        fs::write(slab_path(dir.path(), stranded), &stranded_bytes).unwrap();

        // DENOMINATORS, before the roll: the store's own id is BELOW the stranded one, so the
        // disk half of the derivation is the half that has to win here. Without this the test
        // would pass on a store that never needed the disk scan at all.
        // Read the directory itself: an unbound file at a slab name is never listed as a slab
        // of this store, but it still holds its id.
        let active_before = crate::block_store::slab_ids::slab_ids_at(dir.path()).unwrap();
        assert!(!store.slab_ids().unwrap().contains(&stranded));
        assert!(
            active_before.contains(&stranded),
            "the stranded slab really is on disk: {active_before:?}"
        );
        assert!(
            active_before.iter().copied().max().unwrap() == stranded,
            "and it really is the highest id present: {active_before:?}"
        );

        let report = store.roll_slab().unwrap();

        assert!(
            report.new_block_slab_id > stranded,
            "the roll must mint an id above every slab file on disk, not {} which sits at or \
             below the stranded {stranded}",
            report.new_block_slab_id
        );
        assert_eq!(
            fs::read(slab_path(dir.path(), stranded)).unwrap(),
            stranded_bytes,
            "and the stranded slab's bytes must be untouched -- a reused id overwrites them"
        );

        // The ids only ever go up from here: a second roll must clear the first.
        let second = store.roll_slab().unwrap();
        assert!(
            second.new_block_slab_id > report.new_block_slab_id,
            "slab ids are monotonic: {} then {}",
            report.new_block_slab_id,
            second.new_block_slab_id
        );
    }

    /// Build `slabs` sealed slab files directly, then open a store over them.
    ///
    /// Installing them through the append path would measure the harness: every append summarises
    /// the slab set and periodically rewrites the manifest, so the install would cost far more
    /// than the one roll that is the subject. What is wanted is a store whose DIRECTORY and whose
    /// MANIFEST both already hold `slabs` entries, which is the state a long-running shard is in.
    ///
    /// The files are empty, so each descriptor carries a zero where a live one carries a real byte
    /// count. That makes the manifest bytes below a FLOOR rather than a live figure -- a live
    /// descriptor's numbers are wider -- and leaves the growth RATE, which is what the two sizes
    /// are being compared for, unchanged.
    fn rolled_store_fixture(root: &std::path::Path, slabs: u64) -> BlockStore {
        fs::create_dir_all(root).unwrap();
        let mut block_slab_id = 0u64;
        while block_slab_id < slabs {
            File::create(slab_path(root, block_slab_id)).unwrap();
            block_slab_id += 1;
        }
        BlockStore::new(root)
    }

    fn slab_count_full_reads() -> u64 {
        SLAB_COUNT_FULL_READS.with(|cell| cell.get())
    }

    /// A slab that has not changed is counted once, not on every call, and one that grew is counted
    /// again. The call used to read every slab file in full every time.
    #[test]
    fn a_slab_that_has_not_changed_is_not_read_again_to_be_counted() {
        let dir = tempfile::tempdir().unwrap();
        let store = rolled_store_fixture(dir.path(), 6);
        let start = slab_count_full_reads();
        let first = store.slab_block_counts().unwrap();
        let after_first = slab_count_full_reads();
        assert_eq!(after_first - start, 6, "the first call counts every slab");
        let second = store.slab_block_counts().unwrap();
        assert_eq!(first, second, "an unchanged store counts the same");
        assert_eq!(
            slab_count_full_reads(),
            after_first,
            "the second call read a slab file it had already counted",
        );
        // A write to one slab moves its length, so exactly that slab is counted again.
        {
            let mut file = OpenOptions::new()
                .append(true)
                .open(slab_path(dir.path(), 3))
                .unwrap();
            file.write_all(&[0u8; 16]).unwrap();
        }
        let third = store.slab_block_counts().unwrap();
        assert_eq!(slab_count_full_reads(), after_first + 1, "only the changed slab is read");
        assert_eq!(third.len(), first.len());
    }

    /// One roll against a store that already holds `slabs` slabs, timed and counted. Prints;
    /// returns nothing. The body of the two scale tests below.
    ///
    /// MEASURED, debug profile, both arms back to back at load 13.6 falling to 9.8:
    ///
    ///                          8,000 slabs   80,000 slabs      ratio
    ///     one roll              1,188.10 ms    11,979.76 ms    10.08x
    ///       directory scan         10.31 ms       105.68 ms    10.25x
    ///       the rest            1,177.79 ms    11,874.08 ms    10.08x
    ///     manifest bytes          2,813,816      28,297,816    10.06x
    ///     directory fsyncs                2               2     FLAT
    ///
    /// So the BARRIER COUNT is flat and the BYTES and the WALL TIME are linear, and the linear
    /// half is almost entirely the manifest: the directory scan is 0.9% of the roll. A roll holds
    /// the block-store mutex for all of it, so at 80,000 slabs every append and every read that
    /// touches the store waits twelve seconds behind one roll. The wall times are a debug build
    /// and a loaded box; the RATIO is the part that carries.
    ///
    /// Split so each size is a test of its own and can be RUN on its own: the 80,000 arm writes
    /// eighty thousand files, and on a box short of disk the 8,000 arm alone is still a real
    /// measurement, whereas scaling one arm up to the other is not a measurement at all.
    fn roll_at_scale_arm(slabs: u64) {
        let dir = tempfile::tempdir().unwrap();

        let started = std::time::Instant::now();
        let store = rolled_store_fixture(dir.path(), slabs);
        let open_ms = started.elapsed().as_secs_f64() * 1e3;

        // DENOMINATORS, both halves separately: the DIRECTORY really holds that many slabs, and
        // so does the MANIFEST. A roll scans the first and rewrites the second, so a measurement
        // taken with either one short is measuring a smaller store than it claims.
        assert_eq!(
            store.slab_ids().unwrap().len() as u64,
            slabs,
            "every slab must really be on disk before the roll is timed"
        );
        let summary_before = store.slab_summary();
        assert_eq!(
            summary_before.active_slabs + summary_before.sealed_slabs,
            slabs,
            "and every slab must really carry a descriptor in the manifest"
        );

        let manifest_path = slab_manifest_path(dir.path());
        let manifest_bytes_before = fs::metadata(&manifest_path).unwrap().len();
        assert!(
            manifest_bytes_before > 0,
            "the manifest must be on disk before the roll, or the rewrite below is not a rewrite"
        );

        // WHICH OF THE TWO HALVES THE TIME GOES TO. A roll does two things that both grow with the
        // slab count: it rescans the slab directory to derive the next id, and it rewrites the
        // whole manifest. `slab_ids()` is exactly the scan the roll performs, so timing it alone
        // splits the total and says which half a fix would have to address -- without which the
        // number below is a cost with no address.
        let started = std::time::Instant::now();
        let scanned = store.slab_ids().unwrap().len() as u64;
        let directory_scan_ms = started.elapsed().as_secs_f64() * 1e3;
        assert_eq!(
            scanned, slabs,
            "the timed scan really walked every slab, or it is not the roll's scan"
        );

        // THE MEASUREMENT. One roll, with the store lock held for all of it.
        let fsyncs_before = super::paths::directory_fsyncs();
        let started = std::time::Instant::now();
        let report = store.roll_slab().unwrap();
        let roll_ms = started.elapsed().as_secs_f64() * 1e3;
        let directory_fsyncs_per_roll = super::paths::directory_fsyncs() - fsyncs_before;

        let manifest_bytes_after = fs::metadata(&manifest_path).unwrap().len();

        assert!(
            report.new_block_slab_id >= slabs,
            "the roll must mint an id above every slab file on disk, not {}",
            report.new_block_slab_id
        );

        println!(
            "  {slabs:>6} slabs: open {open_ms:>9.1} ms   ROLL {roll_ms:>8.2} ms   \
             (directory scan {directory_scan_ms:>7.2} ms, rest {:>8.2} ms)   \
             manifest {manifest_bytes_before:>10} -> {manifest_bytes_after:>10} bytes \
             ({:>5} bytes/slab)   directory fsyncs {directory_fsyncs_per_roll}",
            roll_ms - directory_scan_ms,
            manifest_bytes_before / slabs.max(1),
        );
    }

    /// What ONE roll costs on a shard already holding 8,000 slabs. Prints.
    ///
    ///   cargo test -p temporalstore-rust --lib the_roll_at_scale \
    ///       -- --ignored --nocapture --test-threads=1
    ///
    /// Ignored because it creates eight thousand files; the correctness guards run in CI, and this
    /// answers the question correctness cannot -- what a roll costs while it holds the store lock,
    /// on a directory and a manifest that have been accumulating for the life of the shard.
    #[test]
    #[ignore]
    fn the_roll_at_scale() {
        roll_at_scale_arm(8_000);
    }

    /// The same measurement at 80,000 slabs, the size at which the purge round was 58.7 s.
    ///
    ///   cargo test -p temporalstore-rust --lib the_roll_at_eighty_thousand_slabs \
    ///       -- --ignored --nocapture --test-threads=1
    ///
    /// SEPARATE FROM THE 8,000 ARM BECAUSE IT IS THE EXPENSIVE ONE, and on a box that cannot spare
    /// the disk it should be reported as not run rather than scaled up from the other.
    #[test]
    #[ignore]
    fn the_roll_at_eighty_thousand_slabs() {
        roll_at_scale_arm(80_000);
    }

    /// A roll issues the same number of directory fsyncs whatever the shard has accumulated.
    ///
    /// THIS PINS THE HALF OF THE ROLL THAT IS FLAT, and it is worth pinning precisely because the
    /// other half is not: a roll rescans the whole slab directory and rewrites the whole manifest,
    /// so its BYTES and its WALL TIME both grow with the slab count. The barrier COUNT does not,
    /// and the reason is structural -- `roll_slab_inner` fsyncs the outgoing slab, the incoming
    /// slab and the store root once each, and `persist_slab_manifest` fsyncs one temp file and one
    /// directory, none of them per slab.
    ///
    /// That is exactly the property a per-slab fsync destroys, and the quarantine side of this
    /// file has already had one: a single-slab rename-and-fsync helper handed to a loop re-synced
    /// the same two directories once per iteration, which is how 2 fsyncs per round became 2 per
    /// slab. A roll has no loop today, so the way this regresses is someone adding one -- and the
    /// count is what notices, at any size, without writing eighty thousand files.
    ///
    /// TEN TIMES THE SLABS, chosen to match the ratio the two ignored arms above are compared at,
    /// at a size a CI run can afford.
    #[test]
    fn a_roll_costs_the_same_directory_fsyncs_at_any_slab_count() {
        let small_dir = tempfile::tempdir().unwrap();
        let small = rolled_store_fixture(small_dir.path(), 4);
        let large_dir = tempfile::tempdir().unwrap();
        let large = rolled_store_fixture(large_dir.path(), 40);

        // DENOMINATOR: the two fixtures really do differ by the factor the claim rests on. Without
        // this the test passes on two stores of the same size, which compares nothing.
        let small_slabs = small.slab_ids().unwrap().len();
        let large_slabs = large.slab_ids().unwrap().len();
        assert_eq!(small_slabs, 4, "the small fixture really holds four slabs");
        assert_eq!(large_slabs, 40, "the large fixture really holds forty");

        let before = super::paths::directory_fsyncs();
        small.roll_slab().unwrap();
        let small_fsyncs = super::paths::directory_fsyncs() - before;

        let before = super::paths::directory_fsyncs();
        large.roll_slab().unwrap();
        let large_fsyncs = super::paths::directory_fsyncs() - before;

        // A VACUITY FLOOR. A roll that issued no directory fsync at all would satisfy the equality
        // below while making the slab and the manifest rename both non-durable, which is the
        // opposite of the property being pinned.
        assert!(
            small_fsyncs >= 2,
            "a roll must fsync at least the store root for the new slab and for the manifest \
             rename, not {small_fsyncs}"
        );
        assert_eq!(
            small_fsyncs, large_fsyncs,
            "ten times the slabs must not cost more directory fsyncs: {small_fsyncs} at \
             {small_slabs} slabs against {large_fsyncs} at {large_slabs}"
        );

        // And the other half of the shape, asserted rather than left implied: the manifest the
        // roll rewrote IS larger on the larger store, so the two rolls were not doing equal work.
        let small_manifest = fs::metadata(slab_manifest_path(small_dir.path()))
            .unwrap()
            .len();
        let large_manifest = fs::metadata(slab_manifest_path(large_dir.path()))
            .unwrap()
            .len();
        assert!(
            large_manifest > small_manifest * 5,
            "the larger store's manifest must be the larger write: {small_manifest} against \
             {large_manifest}"
        );
    }

    /// A blocked restore costs the purge a walk, never a unit of its budget.
    ///
    /// THE BUDGET IS SPENT ON WORK DONE, and `purge_delayed_destroy_slabs_capped` names three
    /// reasons a slab is skipped -- not named by the caller's list, not old enough yet, and
    /// live-but-blocked. `a_capped_purge_is_not_starved_by_the_slabs_it_must_skip` passes
    /// `min_age_ms` of 0 and an empty live set, so it reaches exactly ONE of the three: the
    /// caller's-list skip. The other two were unmeasured, and the live-but-blocked one is the
    /// one with a six-line comment defending the decision. Adding `processed += 1` to the
    /// blocked-restore branch -- the exact inversion that comment forbids -- left all 82
    /// block-store tests green.
    ///
    /// `restore_blocked_block_slab_ids` was asserted in one place in the crate, and asserted
    /// EMPTY, so no test had ever produced a blocked restore at all.
    ///
    /// The invariant asserted per round is the one that cannot be satisfied by accident:
    /// `processed_block_slabs` equals the slabs that LEFT the trash directory this round, which
    /// is restores plus destroys and nothing else. A budget charged for a skip breaks it
    /// immediately, whatever order `read_dir` happens to hand the entries back in.
    #[test]
    fn a_blocked_restore_does_not_spend_the_purge_budget() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let slabs = 50u64;
        let blocked = 8u64;
        let budget = 5usize;
        quarantine_fixture(&store, dir.path(), slabs);

        // Occupy the destination of the first `blocked` ids. `restore_slab_from_delayed_destroy_
        // unsynced` returns false without moving anything when a file already sits where the
        // slab would land, so these are live, reached, and cannot be restored.
        let mut occupied = BTreeSet::new();
        let mut id = 0u64;
        while id < blocked {
            fs::write(slab_path(dir.path(), id), b"an id already in use").unwrap();
            occupied.insert(id);
            id += 1;
        }

        // DENOMINATORS, both halves, before the run.
        assert_eq!(
            store.delayed_destroy_slab_ids().unwrap().len() as u64,
            slabs,
            "every slab is in quarantine"
        );
        // Counted as files in the store root: a file written straight there is not bound to a
        // slab identity, so the store's own listing does not show it.
        let occupied_files = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| {
                let name = entry.file_name().to_string_lossy().into_owned();
                name.starts_with("block_segment_") && name.ends_with(".seg")
            })
            .count() as u64;
        assert_eq!(
            occupied_files, blocked,
            "and exactly the blocked ids are already occupied in the store"
        );

        let restorable = slabs - blocked;
        let predicted_rounds = (restorable as usize).div_ceil(budget);
        assert_ne!(
            restorable as usize % budget,
            0,
            "the budget must not divide the work, or the last round's report depends on where in \
             directory order the final actionable slab sits"
        );
        let allowed_rounds = predicted_rounds + 5;

        let live = (0..slabs).collect::<Vec<_>>();
        let mut rounds = 0usize;
        let mut restored = BTreeSet::new();
        let mut blocked_seen = BTreeSet::new();
        loop {
            let report = store
                .purge_delayed_destroy_slabs_capped(0, live.clone(), None, budget)
                .unwrap();
            // THE HALF THAT CATCHES THE INVERSION, asserted every round: budget is charged for
            // slabs that LEFT the directory, and a blocked restore left nothing.
            assert_eq!(
                report.processed_block_slabs,
                report.restored_block_slab_ids.len() + report.purged_block_slab_ids.len(),
                "budget is spent on work done; a blocked restore moved nothing and must not be \
                 charged for: {report:?}"
            );
            assert!(
                report.purged_block_slab_ids.is_empty(),
                "every slab here is live, so none may be destroyed: {report:?}"
            );
            restored.extend(report.restored_block_slab_ids.iter().copied());
            blocked_seen.extend(report.restore_blocked_block_slab_ids.iter().copied());
            rounds += 1;
            if !report.budget_exhausted {
                break;
            }
            assert!(
                rounds <= allowed_rounds,
                "after {rounds} rounds {} of {restorable} slabs have been restored; a budget \
                 charged for the blocked slabs it walks past would look exactly like this",
                restored.len()
            );
        }

        // THE OTHER HALF: the drain finished in the rounds the budget predicts, so the eight
        // blocked slabs cost the loop a walk and nothing else.
        assert_eq!(
            rounds, predicted_rounds,
            "the blocked slabs must cost the loop a walk, never a unit of budget"
        );
        assert_eq!(
            restored.len() as u64,
            restorable,
            "every restorable slab came back out of quarantine"
        );
        assert_eq!(
            blocked_seen, occupied,
            "and every blocked slab was reported blocked, not restored and not destroyed"
        );
        assert_eq!(
            store.delayed_destroy_slab_ids().unwrap().len() as u64,
            blocked,
            "the blocked slabs stay in quarantine: not destroyed, not restored"
        );
    }

    /// One manifest persist costs the same number of `write(2)` calls at ten times the slabs.
    ///
    /// AS OF THE BINARY WRITER THE PERSIST IS ONE `write_all`, so the flat count is one. What follows
    /// is why the counter exists: it was put in when the manifest was a JSON document emitted in
    /// fragments.
    ///
    /// THIS PINS THE HALF OF THE PERSIST THAT IS NOW FLAT. `persist_slab_manifest` used to hand
    /// `serde_json` a bare `File`, and `serde_json` writes a document in fragments -- a key, a
    /// colon, a number, a comma -- one syscall each. Measured under `strace` at 8,000 slabs, two
    /// persists of a 2,813,816-byte manifest cost 1,600,144 `write` calls, 3.5 bytes apiece and
    /// 97.8% of the process's syscall time. The BYTES of a manifest are linear in the slab count
    /// and will stay linear; the SYSCALLS no longer are, because a buffer absorbs the fragments.
    ///
    /// Counted rather than timed, for the reason the directory-fsync guard above is: the count
    /// reads the same on a loaded box as on an idle one, and it is the shape that regressed.
    ///
    /// The way this regresses is someone unwrapping the buffer -- writing at the `File` again, or
    /// serialising to it before the buffer is in place -- and at these sizes the count goes from a
    /// handful to tens of thousands, so it is not a close call.
    #[test]
    fn a_manifest_persist_costs_the_same_writes_at_ten_times_the_slabs() {
        let small_dir = tempfile::tempdir().unwrap();
        let small = rolled_store_fixture(small_dir.path(), 40);
        let large_dir = tempfile::tempdir().unwrap();
        let large = rolled_store_fixture(large_dir.path(), 400);

        // DENOMINATOR, both halves: the two fixtures really differ by the factor the claim rests
        // on. Without it this passes on two stores of the same size, which compares nothing.
        let small_slabs = small.slab_ids().unwrap().len();
        let large_slabs = large.slab_ids().unwrap().len();
        assert_eq!(small_slabs, 40, "the small fixture really holds forty slabs");
        assert_eq!(large_slabs, 400, "the large fixture really holds four hundred");

        let before = manifest_file_writes();
        small.roll_slab().unwrap();
        let small_writes = manifest_file_writes() - before;

        let before = manifest_file_writes();
        large.roll_slab().unwrap();
        let large_writes = manifest_file_writes() - before;

        // A VACUITY FLOOR. A persist that issued no write at all would satisfy the equality below
        // while leaving the manifest empty, which is the opposite of the property being pinned.
        assert!(
            small_writes >= 1,
            "a persist must write the manifest at least once, not {small_writes}"
        );

        // AND A SECOND DENOMINATOR: the document is a real one. Without this the counts could
        // both be 1 because the manifest is trivially small, and the guard would pin nothing. Four
        // hundred descriptors at roughly fifty bytes each is about 20,000 bytes; the floor sits well
        // under that so it fails on an empty file and not on a field being added or removed.
        let large_manifest_bytes = fs::metadata(slab_manifest_path(large_dir.path()))
            .unwrap()
            .len();
        assert!(
            large_manifest_bytes >= 8_000,
            "the larger manifest must be a real document, not {large_manifest_bytes} bytes"
        );

        assert_eq!(
            small_writes, large_writes,
            "ten times the slabs must not cost more manifest writes: {small_writes} at \
             {small_slabs} slabs against {large_writes} at {large_slabs}"
        );
        // And an absolute ceiling, so the equality cannot be satisfied by both sides regressing
        // together. The buffer is 256 KiB and the larger manifest is well under it.
        assert!(
            large_writes <= 4,
            "one persist must cost a handful of syscalls, not {large_writes}"
        );
    }
}

/// WHAT A SHORTER WIRE STRUCT DOES TO AN ALREADY-WRITTEN ROW, driven rather than reasoned about.
///
/// `BlockAddressWire` used to carry three slots the in-memory address does not hold -- `rs` (the
/// routing bucket), `g` (the generation) and `h` (the digest) -- and the stated reason for keeping
/// them was that the index log packs this struct POSITIONALLY, so deleting a field shortens the
/// array and shifts every field after it.
///
/// THAT COMMENT WAS RIGHT ABOUT THE CASE IT DESCRIBED, and it is quoted here rather than
/// contradicted, because the obvious reading of its departure is that it was wrong and the nil
/// slot should come back. Deleting `rs` ALONE does shift `g` and `h` down one, and an
/// already-written row would then hand its bucket to the generation check and its generation to
/// the digest parser -- failing while describing the wrong thing. What it did not say is what a
/// reader does when the row is simply LONGER than the struct, which is the case that actually
/// arises, and which is measured below.
///
/// The four arms are the two encodings this tree uses crossed with the two removals:
///
///   * SEVEN -> FIVE is what this change did: `rs` and `h` retired, `g` kept.
///   * SEVEN -> FOUR is what retiring `g` as well would do, and is measured here so the follow-up
///     that needs the version stamp can point at the reason rather than restate it.
#[cfg(test)]
mod shorter_struct_against_an_existing_row {
    use serde::{Deserialize, Serialize};

    /// The seven-field shape as it stood, in declaration order.
    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct SevenSlots {
        a: Option<u64>,
        l: u64,
        pi: Option<u64>,
        oi: Option<u64>,
        rs: Option<u32>,
        g: Option<u64>,
        h: Option<u64>,
    }

    /// THIS CHANGE: `rs` and `h` gone, `g` kept. Note this is NOT a suffix removal -- `g` moves
    /// from position five to position four -- so the positional path is safe here because of the
    /// LENGTH check, not because nothing moved.
    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct FiveSlots {
        a: Option<u64>,
        l: u64,
        pi: Option<u64>,
        oi: Option<u64>,
        g: Option<u64>,
    }

    /// THE FOLLOW-UP: all three gone. This one IS a suffix removal, because `rs`, `g` and `h` are
    /// the last three in declaration order.
    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct FourSlots {
        a: Option<u64>,
        l: u64,
        pi: Option<u64>,
        oi: Option<u64>,
    }

    const GENERATION: u64 = 11;

    fn seven() -> SevenSlots {
        SevenSlots {
            a: Some(0x0000_0007_0000_002A),
            l: 4096,
            pi: Some(GENERATION),
            oi: Some(0xFEED_FACE_CAFE_BEEF),
            rs: Some(513),
            g: Some(GENERATION),
            h: None,
        }
    }

    fn pack_positional<T: Serialize>(value: &T) -> Vec<u8> {
        let mut out = Vec::new();
        let mut ser = rmp_serde::Serializer::new(&mut out);
        value.serialize(&mut ser).expect("positional encode");
        out
    }

    fn pack_named<T: Serialize>(value: &T) -> Vec<u8> {
        let mut out = Vec::new();
        let mut ser = rmp_serde::Serializer::new(&mut out).with_struct_map();
        value.serialize(&mut ser).expect("named encode");
        out
    }

    /// THE POSITIONAL PATH -- the index log -- refuses a row longer than the struct, for BOTH
    /// removals. This is what makes retiring a slot a break that announces itself rather than a
    /// silent reinterpretation, and it is the arm that would have blocked the change had it
    /// failed.
    #[test]
    fn a_longer_positional_row_is_refused_by_length_for_either_removal() {
        let packed = pack_positional(&seven());
        let control: SevenSlots =
            rmp_serde::from_slice(&packed).expect("its own shape round-trips");
        assert_eq!(control, seven(), "the control: seven fields still read as seven");

        let five: Result<FiveSlots, _> = rmp_serde::from_slice(&packed);
        match five {
            Ok(value) => panic!(
                "a seven-element positional row decoded SILENTLY into the five-field struct as \
                 {value:?}, so retiring `rs` and `h` would be a reinterpretation rather than a \
                 break and the slots must come back"
            ),
            Err(error) => println!("  positional, 7 -> 5 (this change): REFUSED with {error}"),
        }

        let four: Result<FourSlots, _> = rmp_serde::from_slice(&packed);
        match four {
            Ok(value) => panic!(
                "a seven-element positional row decoded SILENTLY into the four-field struct as \
                 {value:?}"
            ),
            Err(error) => println!("  positional, 7 -> 4 (follow-up): REFUSED with {error}"),
        }
    }

    /// THE CASE THIS MODULE NEVER DROVE: A ROW **SHORT AT ITS TAIL**.
    ///
    /// Every arm above asks what a LONGER row does to a shorter struct, and the answer is a loud
    /// refusal. Nothing here asked the other direction, and `BlockAddressWire`'s own
    /// documentation says why it matters: `generation`'s PRESENCE is `ADDRESS_HAS_GENERATION`, so
    /// a four-slot row that defaults it to `None` is not a smaller address -- it is an address
    /// that has LOST one. Measured here rather than assumed: the decoded entry comes back with
    /// `present: 1`, so the generation bit (`1 << 3`) is CLEAR and the row reads as carrying no
    /// generation at all. `block_index_written_key` renders the ref key from it, so a dropped
    /// generation moves the key the block is filed under -- an omitted ref key "restores to a
    /// different handle entirely", which is the consequence recorded against index version 6.
    ///
    /// AND THE INDEX LOG HAS NO VERSION OF ITS OWN -- its container byte holds a codec and a
    /// record SHAPE, not a version, as `BlockAddressWire` states. So `SHARD_INDEX_FORMAT_VERSION`
    /// cannot refuse a short address array there; it guards the NAMED served index. The arity is
    /// the only thing that can, which is exactly why `IndexItemRow` checks one one struct up. The
    /// documented follow-up that retires `g` would write four slots, and this is what refuses
    /// them to a reader that still expects five.
    ///
    /// `index_log`'s `IndexItemRow` closes exactly this hole one struct up, where the same
    /// defaulting turned a stored TOMBSTONE into a LIVE row and brought back a deleted object
    /// with no error anywhere. This is that defect one struct down.
    #[test]
    fn a_shorter_positional_row_is_refused_rather_than_defaulting_its_generation() {
        let four = FourSlots {
            a: Some(0x0000_0007_0000_002A),
            l: 4096,
            pi: Some(GENERATION),
            oi: Some(0xFEED_FACE_CAFE_BEEF),
        };
        let packed = pack_positional(&four);

        // THE CONTROL, so a refusal below cannot come from an instrument that refuses everything:
        // the full five-slot row MUST still load, and load with its generation PRESENT.
        let full = FiveSlots {
            a: Some(0x0000_0007_0000_002A),
            l: 4096,
            pi: Some(GENERATION),
            oi: Some(0xFEED_FACE_CAFE_BEEF),
            g: Some(GENERATION),
        };
        let full_packed = pack_positional(&full);
        let loaded: super::ElementEntry = rmp_serde::from_slice(&full_packed)
            .expect("the control: a complete five-slot address still loads");
        assert_eq!(
            loaded.generation(),
            Some(GENERATION),
            "the control must load its generation PRESENT, or this test proves nothing about the short row below"
        );

        let short: Result<super::ElementEntry, _> = rmp_serde::from_slice(&packed);
        match short {
            Ok(value) => panic!(
                "a FOUR-slot positional address decoded SILENTLY as {value:?}: `generation` came back ABSENT although the row never said so, and a generation that goes missing MOVES the ref key the block is filed under, so the block is restored under a different handle entirely"
            ),
            Err(error) => println!("  positional, 4 slots against 5: REFUSED with {error}"),
        }
    }

    /// THE NAMED PATH KEEPS `g` BY NAME, WHICH IS WHY THIS CHANGE NEEDS NO VERSION STAMP.
    ///
    /// The served index is a map, so retiring `rs` and `h` drops two keys nothing read. `g` is
    /// found by its own name wherever it sits, so an already-written index still loads with its
    /// generation PRESENT -- and presence is the whole meaning, since it becomes
    /// `ADDRESS_HAS_GENERATION`. Nothing moves, so nothing needs refusing.
    #[test]
    fn a_named_row_keeps_g_by_name_which_is_why_this_change_needs_no_stamp() {
        let packed = pack_named(&seven());
        let five: FiveSlots = rmp_serde::from_slice(&packed)
            .expect("a named row tolerates keys the struct stopped declaring");
        println!("  named, 7 keys -> 5 fields (this change): {five:?}");
        assert_eq!(
            five.g,
            Some(GENERATION),
            "`g` must survive by NAME -- if it did not, every address from an existing index \
             would load with no generation and every block handle would move"
        );
        assert_eq!(five.a, seven().a, "and the fields that remain keep their values");
        assert_eq!(five.oi, seven().oi, "including the object id");
    }

    /// AND WHY RETIRING `g` TOO IS A DIFFERENT CHANGE: the named path drops it in SILENCE.
    ///
    /// This is the measurement the follow-up rests on. An index written before that removal would
    /// load with no generation on any address -- not an error, not a nil to notice, simply absent
    /// -- and `BlockAddress::generation` would answer `None` for every block, moving every handle
    /// it resolves through. `engine::SHARD_INDEX_FORMAT_VERSION` is what converts that silent
    /// misread into a refusal the caller answers by replaying the WAL.
    #[test]
    fn a_named_row_drops_g_in_silence_which_is_why_retiring_it_needs_the_stamp() {
        let packed = pack_named(&seven());
        let four: FourSlots = rmp_serde::from_slice(&packed)
            .expect("a named row tolerates keys the struct stopped declaring");
        println!("  named, 7 keys -> 4 fields (follow-up): {four:?} -- `g` is simply gone");
        assert_eq!(
            four.oi,
            seven().oi,
            "the remaining values are intact, which is exactly what makes the loss quiet: \
             nothing about this row looks wrong"
        );
    }
}

/// THE SHARED PAYLOAD OF A RESIDENT ENTRY AND A LOG ROW: where one element of one object
/// lives.
///
/// # WHY IT LIVES HERE AND NOT BESIDE THE MAP THAT HOLDS IT
///
/// It began in `engine::hash_field_map` as that map's level-2 value. It is now also the
/// payload of `index_log::IndexItem`, and that decides the module: `IndexItem` is `pub` in a
/// `pub` module while `hash_field_map` is PRIVATE, so a public field of a type declared there
/// cannot compile (E0446). `block_store` is public and already holds the [`BlockAddress`] that
/// is the whole payload, so the type sits beside the thing it wraps.
///
/// MOVED, NOT COPIED. Two structures describing one fact drift -- this is the tree that has
/// had the same field name mean three things in one file -- and the point of sharing the
/// payload is that there is ONE place a field's meaning is defined.
///
/// # WHY THIS IS A NAMED TYPE AND NOT STILL A BARE ADDRESS
///
/// The resident block entry is being RELOCATED into this position. Today an element of a hash is
/// described twice: once by a [`BlockAddress`] in this map, and once by a 56-byte `BlockIndex` in
/// the bucket index, keyed by a hash of the object key, the model id, the element name and five
/// address terms. The entry here can be KEY-INDEPENDENT -- the object key is the level-one key and
/// the element name is the level-two key, so the value does not have to name either -- which is the
/// whole reason the relocation is worth anything.
///
/// This step introduces the type and moves nothing else. That is deliberate: the inner vector is
/// private precisely so the value can be reconsidered "without another fifty-site rewrite", and
/// introducing the type is what buys that for the two steps after this one. A single change
/// carrying the type, the authority move and a format stamp would be unreviewable.
///
/// # THE WIDTH, AND WHAT THE NEXT STEP COSTS
///
/// 16 bytes today, which is exactly the address: this type adds NOTHING to the value yet, and the
/// assert below says so rather than leaving it to be believed. The end state is 24 -- one packed
/// flags byte over the address is 17 bytes of field in an eight-aligned group -- and the
/// counterfactual is asserted beside the width, because the arithmetic is the claim.
///
/// # WHAT IS DELIBERATELY NOT HERE: THE MODEL ID
///
/// A `BlockIndex` carries a one-byte `model_id`, and relocating it into this value would cost
/// nothing in width -- 16 + 1 + 1 still rounds to 24, so the byte is free. It is still wrong.
/// `rebuild_unserialized_model_maps_from_bucket_index` filters `entry.kind.as_str() != "hash"`
/// BEFORE inserting here, so every element in this map is hash-kind BY CONSTRUCTION: the map
/// determines the kind, and storing it in the value would make one fact answerable from two
/// places. That is the defect #2084 removed, where a log-resident flag was stored beside an
/// address that already derived it and three sites wrote it without consulting the address at
/// all. It is also the precedent [`BlockAddress`] set when `routing_bucket` left it: a field that
/// was a cache of a pure function of the key, whose walk-based readers now take the bucket they
/// are walking. A reader here takes the kind of the map it is reading.
///
/// A free byte is the easiest kind of redundant stored fact to ship, which is why this says so.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(try_from = "BlockAddressRow", into = "BlockAddressWire")]
pub struct ElementEntry {
    /// WHERE the element lives: one opaque word, the slab in the high half and the offset in the
    /// low. See [`BlockAddress`].
    address: BlockAddress,
    /// HOW MANY BYTES it covers, and it is held rather than recomputed because
    /// [`BlockStore::read`] needs it BEFORE it can read: the length is what sizes the read. There
    /// is no I/O-free way to recover it, which is the whole reason it travels with the address
    /// instead of being derived at a read site.
    length: u32,
    /// WHICH BLOCK of the object this is. Sixteen bits because THE ENCODER REFUSES ANYTHING WIDER,
    /// and CHECKED rather than saturated -- see [`ElementEntry::try_from_wire_parts`] and
    /// [`narrow_block_id`]. Held for the same reason as the length: the live filter and
    /// `BlockIndex::log_backed` read it precisely SO THAT they answer with no block read.
    block_id: u16,
    /// ABSENCE AS SEMANTICS, WHICH IS WHY THIS IS A BIT AND NOT A ZERO.
    ///
    /// Two bits of the eight: whether the block id is set at all, and whether a generation is
    /// present at all. Neither can be spelled as a sentinel VALUE, and that is the point of the
    /// byte rather than an accident of it.
    ///
    ///   * ZERO IS A LEGAL BLOCK ID, so "block id 0 means no block id" would silently erase a real
    ///     first block -- and `block_id()` answering `Some(0)` versus `None` is the difference
    ///     between a block that lives in a slab and one that still lives in the log.
    ///   * A GENERATION CAN BE ABSENT WHILE AN IDENTITY IS PRESENT. An index written before the
    ///     generation existed carries a block id and no generation key anywhere, and has always
    ///     loaded with `generation() == None`. Deriving presence from the identity would hand it a
    ///     generation it never had and move every key it resolves through, so the PRESENCE comes
    ///     off the wire and only the VALUE is derived. See [`ElementEntry::generation`].
    ///
    /// IN-MEMORY ONLY, AND NEVER A WIRE FIELD. The bit numbering keeps the holes that the retired
    /// routing-bucket and object-id bits left, because nothing stored depends on it and a hole is
    /// cheaper to read than a renumbering. `wire_form_survives_the_packing` holds that: it asserts the
    /// serialized form carries no `present` key at all.
    present: u16,
}

// EQUALITY AND HASHING EXCLUDE THE HOLDER'S LENT BITS, AND THAT IS NOT A REFINEMENT -- A DERIVE
// HERE IS WRONG BY CONSTRUCTION AND SHIPPED A REAL DEFECT.
//
// The high eight bits of `present` are STORAGE LENT TO THE HOLDER: `BlockIndex` keeps its model
// spelling and its dirty and deleted flags there. They are not part of WHERE the element lives,
// so two addresses naming the same bytes must compare equal whether or not a holder is currently
// borrowing that space.
//
// WHAT THE DERIVE DID, MEASURED RATHER THAN FEARED. `bucket_dump_install_preflight_report`
// compares a dump manifest's entries against the resident ones:
//
//     (Some(manifest_address), Some(current_address)) => {
//         if manifest_address != current_address { stale_block_conflicts.push(object_key); }
//     }
//
// The manifest side is deserialized, so its holder bits are ZERO -- `present` is not a wire
// field. The current side is resident and lives inside a `BlockIndex`, so its holder bits carry
// the spelling and both flags. Under a derived `PartialEq` those never match, so EVERY block read
// as a stale conflict and every merged dump install refused its own preflight. That is a
// production defect, not a test artefact.
//
// `Hash` is written to agree with `Eq`, because a type where equal values hash differently
// breaks every `HashMap` holding it, silently.
impl ElementEntry {
    /// Positional address state accepted by the existing carried-state reader.
    pub(crate) fn compact_carried_row(
        &self,
    ) -> (Option<u64>, u64, Option<u64>, Option<u64>, Option<u64>) {
        let wire = BlockAddressWire::from(self.clone());
        (
            wire.address,
            wire.length,
            wire.block_id,
            wire.object_id,
            wire.generation
        )
    }

    /// The flag word with the holder's lent bits masked off: the presence bits alone, which ARE
    /// part of this address's identity because they say whether the block id and generation exist.
    fn identity_flags(&self) -> u16 {
        self.present & PRESENCE_BITS_MASK
    }
}

impl PartialEq for ElementEntry {
    fn eq(&self, other: &Self) -> bool {
        self.address == other.address
            && self.length == other.length
            && self.block_id == other.block_id
            && self.identity_flags() == other.identity_flags()
    }
}

impl Eq for ElementEntry {}
/// THE HOLDER'S LENT BITS ARE NOT PART OF THE ADDRESS'S IDENTITY.
///
/// This module exists because a DERIVED `PartialEq` here shipped a production defect: the dump
/// install preflight compares a manifest's addresses against the resident ones, the manifest side
/// is deserialized with zero holder bits and the resident side is held by a `BlockIndex` with its
/// spelling and flags in those bits, so every block compared unequal and every merged install
/// refused its own preflight. Nothing in the type system objects to that, so it is asserted here.
///
/// rust-internal: drives this crate's own address equality, no product behaviour
#[cfg(test)]
mod lent_bits_are_not_address_identity {
    use super::*;
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    fn digest(address: &ElementEntry) -> u64 {
        let mut hasher = DefaultHasher::new();
        address.hash(&mut hasher);
        hasher.finish()
    }

    #[test]
    fn an_address_is_equal_whether_or_not_a_holder_borrows_its_flag_word() {
        let bare = ElementEntry::from_parts(7, 4_096, 64, Some(3), Some(11));
        let mut held = bare.clone();
        held.set_holder_bits(0b0101_1010);

        // THE BITS MUST ACTUALLY DIFFER, or this asserts nothing at all.
        assert_eq!(0, bare.holder_bits(), "a bare address must carry no holder bits");
        assert_eq!(
            0b0101_1010,
            held.holder_bits(),
            "set_holder_bits dropped its write, so the comparison below is vacuous"
        );

        assert_eq!(
            bare, held,
            "an address held by a `BlockIndex` compared unequal to the same address off the wire. \
             That is the dump-preflight defect: the manifest side has zero holder bits and the \
             resident side does not, so every block reads as a stale conflict"
        );
        assert_eq!(
            digest(&bare),
            digest(&held),
            "equal addresses hashed differently, which breaks every map holding one silently"
        );
    }

    #[test]
    fn every_identity_term_still_separates_two_addresses() {
        // THE CONTROLS. Masking the lent bits must not mask anything that IS identity -- an
        // equality that ignores too much is worse than one that ignores too little, because it
        // makes a stale conflict invisible instead of universal.
        let base = ElementEntry::from_parts(7, 4_096, 64, Some(3), Some(11));
        let cases = [
            ("slab", ElementEntry::from_parts(8, 4_096, 64, Some(3), Some(11))),
            ("offset", ElementEntry::from_parts(7, 8_192, 64, Some(3), Some(11))),
            ("length", ElementEntry::from_parts(7, 4_096, 65, Some(3), Some(11))),
            ("block id", ElementEntry::from_parts(7, 4_096, 64, Some(4), Some(11))),
            ("block id absent", ElementEntry::from_parts(7, 4_096, 64, None, Some(11))),
        ];
        for (term, other) in &cases {
            assert_ne!(
                &base, other,
                "two addresses differing in {term} compared EQUAL, so this equality ignores part \
                 of the address itself and a real stale conflict would go unreported"
            );
        }
        println!("  {} identity terms each separate two addresses", cases.len());

        // AND THE TERM THAT IS NOT INDEPENDENT, asserted rather than dropped in silence.
        //
        // "generation absent" was a sixth case here and it was WRONG. `try_from_parts` sets
        // `has_generation = block_id.is_some()` and its fifth argument is inert, so a generation
        // cannot be varied on its own at all. The control failed and the CONTROL was at fault:
        // the equality it accused is correct. Deleting the case silently would leave the next
        // reader free to re-add it, so the derivation it tripped over is pinned here instead.
        let with_object_id = ElementEntry::from_parts(7, 4_096, 64, Some(3), Some(11));
        let without_object_id = ElementEntry::from_parts(7, 4_096, 64, Some(3), None);
        assert_eq!(
            with_object_id, without_object_id,
            "the fifth argument is inert, so these are one address; if they ever differ, it is no",
        );
        assert_eq!(
            with_object_id.generation().is_some(),
            with_object_id.block_id().is_some(),
            "a generation exists exactly when a block id does, which is why generation presence",
        );
    }
}

impl std::hash::Hash for ElementEntry {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.address.hash(state);
        self.length.hash(state);
        self.block_id.hash(state);
        self.identity_flags().hash(state);
    }
}

/// SIXTEEN BYTES, AND THAT IS THE SAME SIXTEEN THE ADDRESS USED TO COST ON ITS OWN.
///
/// This structure is where `length`, `block_id` and `present` went when [`BlockAddress`] became one
/// word. The width is asserted, and the arithmetic that produces it is asserted beside
/// `BlockAddress` itself -- the word as an eight-aligned group, these three as the tail -- so
/// neither width can move without the other being checked.
///
/// # WHAT THIS COSTS `IndexItem`, STATED BECAUSE IT IS PARTLY A REVERSAL
///
/// `index_log::IndexItem` carried `address`, `size`, `in_log` and `block_id` side by side and they
/// were CONSOLIDATED into this one payload, because all three of the others are derivations of the
/// address: `size` is the length, `block_id` is the block id, `in_log` is the block id being
/// absent. What that bought was ONE place where the meaning of each is defined, and it is the fix
/// that removed a stored log-resident flag three sites were writing without consulting the address.
///
/// THIS CHANGE TAKES PART OF THAT BACK, and deliberately. The three are explicit fields again --
/// not on the ROW, which is what drifted, but on the payload the row and the resident entry SHARE.
/// So there is still exactly one place each is defined, and `IndexItem` still holds no copy of any
/// of them: it reads them through this type. The derivation `in_log == block_id().is_none()` is
/// still a derivation and still has one home, [`ElementEntry::log_resident`]. What is given up is
/// the stronger property that the address alone answered everything -- and that property is what
/// made the address 16 bytes, which is the trade this change is.
const _: () = assert!(std::mem::size_of::<ElementEntry>() == 16);

impl ElementEntry {
    /// Build a holder from the parts a caller has.
    ///
    /// There is deliberately no digest parameter: the index does not hold one, and a parameter the
    /// constructor discarded would invite a caller to pass a freshly computed digest believing it
    /// was kept. The block envelope carries the digest that a read verifies against.
    ///
    /// There is deliberately no `generation` parameter either, and for the SAME reason. Every
    /// production caller passed exactly `block_id.or(object_id)`, so keeping the parameter and
    /// discarding its VALUE would have invited a caller to pass an independent generation believing
    /// it was kept. A generation is therefore PRESENT exactly when a block id is present to derive
    /// it from.
    ///
    /// `object_id` IS STILL A PARAMETER AND ONLY ITS PRESENCE IS CONSUMED, which is the one shape
    /// of "accepted and not kept" this file permits: there is no object id field for a value to
    /// disagree with, and what the argument decides is a real effect a caller can observe through
    /// [`ElementEntry::generation`]. Removing it would move 114 call sites to say nothing new.
    pub fn from_parts(
        block_slab_id: u64,
        offset: u64,
        length: u64,
        block_id: Option<u64>,
        object_id: Option<u64>,
    ) -> Self {
        match Self::try_from_parts(block_slab_id, offset, length, block_id, object_id) {
            Ok(entry) => entry,
            Err(out_of_range) => panic!("{out_of_range}"),
        }
    }

    /// THE CHECKED CONSTRUCTOR. See [`BlockAddress::try_from_slab_and_offset`] for the address
    /// half; the block id is checked here, because it is held here.
    pub fn try_from_parts(
        block_slab_id: u64,
        offset: u64,
        length: u64,
        block_id: Option<u64>,
        _object_id: Option<u64>,
    ) -> Result<Self, BlockAddressOutOfRange> {
        // A GENERATION EXISTS EXACTLY WHEN A BLOCK ID DOES, and the round trip is what settled it.
        //
        // This read `block_id.is_some() || object_id.is_some()` on the reasoning that a bit set
        // with no value to go with it was unobservable, since `generation()` answers `None` either
        // way. THAT WAS WRONG. An entry built with an object id and NO block id carried
        // `ADDRESS_HAS_GENERATION` while the wire could represent no generation at all -- `g` is
        // derived from the block id and there is none -- so it decoded back with the bit CLEAR and
        // the two compared unequal. `index_log::the_address_repeats_round_trip` measured exactly
        // that: `present: 8` out, `present: 0` back.
        //
        // So presence follows the only identity the structure keeps. `object_id` is INERT here.
        let has_generation = block_id.is_some();
        Self::try_from_wire_parts(block_slab_id, offset, length, block_id, has_generation)
    }

    /// The constructor the STORED form uses, which is the only one that may say whether a
    /// generation is present independently of the identities.
    ///
    /// An index written before the generation existed carries a `page_id` and no generation key at
    /// all, and it has always loaded with `generation() == None`. Deriving presence from the
    /// identities would hand it a generation it never had, and every key it resolves through would
    /// move. So the wire says, and only the wire: [`ElementEntry::from_parts`] derives the bit
    /// because for a freshly built entry the two are the same thing.
    ///
    /// The VALUE is still derived either way. [`TryFrom<BlockAddressWire>`] refuses any stored
    /// generation that would disagree with it, so a `true` here always means a value that matches
    /// what the writer recorded.
    pub(crate) fn try_from_wire_parts(
        block_slab_id: u64,
        offset: u64,
        length: u64,
        block_id: Option<u64>,
        has_generation: bool,
    ) -> Result<Self, BlockAddressOutOfRange> {
        let address = BlockAddress::try_from_slab_and_offset(block_slab_id, offset)?;
        // A BLOCK ID IS CHECKED, NOT SATURATED, AND IT IS THE ONLY NARROW FIELD THAT HAS TO BE.
        //
        // `narrow` saturates a length at `u32::MAX`, which is four times the largest length
        // `encode_block_record` will accept -- so a saturated length is a value no writer could
        // have produced and reads as broken. A block id has no such headroom: the encoder ceiling
        // IS `u16::MAX`, so saturating there would hand a too-large block id the address of the
        // LARGEST LEGAL BLOCK of the same object, which `decode_block_record`'s block-id arm would
        // then happily confirm against that block's own record. That is the address-word hazard one
        // level down, so it takes the address word's answer: refuse.
        //
        // AND THE ERROR SAYS WHICH HALF REFUSED. `block_id` is `Some` here and `None` in the
        // address-word arm above, which is what lets the message blame the block ordinal rather
        // than the word, or the word rather than the ordinal.
        if block_id.is_some_and(|value| value > MAX_ADDRESSABLE_BLOCK_ID) {
            return Err(BlockAddressOutOfRange {
                block_slab_id,
                offset,
                block_id,
            });
        }
        let mut present = 0u16;
        if block_id.is_some() {
            present |= ADDRESS_HAS_BLOCK_ID;
        }
        if has_generation {
            present |= ADDRESS_HAS_GENERATION;
        }
        Ok(Self {
            address,
            length: narrow(length),
            block_id: block_id.unwrap_or_default() as u16,
            present,
        })
    }

    pub fn from_compact_slab_address(compact_slab_address: u64, length: u64) -> Self {
        Self::from_parts(
            compact_extract_slab_id(compact_slab_address) as u64,
            compact_extract_slab_offset(compact_slab_address) as u64,
            length,
            None,
            None,
        )
    }

    pub fn address(&self) -> &BlockAddress {
        &self.address
    }

    pub fn address_mut(&mut self) -> &mut BlockAddress {
        &mut self.address
    }

    pub fn into_address(self) -> BlockAddress {
        self.address
    }

    /// How many bytes this block covers.
    ///
    /// Answers in 64 bits, as it always has, over a 32-bit field. See the note on the field for
    /// what bounds it: the block-record encoder refuses a record wider than
    /// `BLOCK_RECORD_LENGTH_MASK`, which is a quarter of what this field holds.
    pub fn length(&self) -> u64 {
        u64::from(self.length)
    }

    /// Set the byte count, saturating rather than truncating. See [`narrow`].
    pub fn set_length(&mut self, value: u64) {
        self.length = narrow(value);
    }

    pub fn block_id(&self) -> Option<u64> {
        (self.present & ADDRESS_HAS_BLOCK_ID != 0).then_some(u64::from(self.block_id))
    }

    /// PANICS on a block id the encoder would refuse, rather than narrowing it.
    ///
    /// Same doctrine as [`ElementEntry::from_parts`]: every caller's value is bounded by
    /// construction -- the record decoder's comes off the wire as a `u16` already -- and a
    /// truncated block id names a different block of the same object. See
    /// [`ElementEntry::try_from_wire_parts`] for why this one cannot saturate.
    pub fn set_block_id(&mut self, value: Option<u64>) {
        self.block_id = narrow_block_id(value.unwrap_or_default());
        self.set_present(ADDRESS_HAS_BLOCK_ID, value.is_some());
    }

    /// Whether this block still lives in the log rather than in a slab, DERIVED from the block id.
    ///
    /// ONE HOME FOR THE DERIVATION, which is what the consolidation on this type bought and what
    /// this keeps. `block_id()` is `None` exactly while the block is log-resident, so a stored flag
    /// beside it could only agree or disagree -- and it did both, at three sites each way, before
    /// the flag was removed.
    pub fn log_resident(&self) -> bool {
        self.block_id().is_none()
    }

    /// THE VALUE IS DERIVED; THE PRESENCE IS STILL A BIT.
    ///
    /// Every production write site passed `block_id.or(object_id)` into the field this once
    /// computes. Measured on a seeded shard, the stored value equalled this expression on 120,080
    /// of 120,080 live addresses at 80,000 records and 12,008 of 12,008 at 8,000, and differed on
    /// none. So the eight bytes that held it are gone.
    ///
    /// THE BIT STAYS, and it is not a leftover. An index written before the generation existed
    /// carries an identity and no generation key, and has always answered `None` here; deriving
    /// presence from the identity would hand it a generation it never had and move every key it
    /// resolves through. The bit costs nothing -- the presence byte was already here -- and it is
    /// what lets the oldest stored spelling keep loading unchanged.
    pub fn generation(&self) -> Option<u64> {
        if self.present & ADDRESS_HAS_GENERATION == 0 {
            return None;
        }
        self.block_id()
    }

    fn set_present(&mut self, bit: u16, on: bool) {
        if on {
            self.present |= bit;
        } else {
            self.present &= !bit;
        }
    }

    /// The eight bits this type sets aside for whatever holds it, returned verbatim.
    ///
    /// This type assigns them NO meaning -- see the note on [`HOLDER_BITS_SHIFT`]. Neither
    /// accessor disturbs the presence bits beside them.
    pub fn holder_bits(&self) -> u8 {
        ((self.present & HOLDER_BITS_MASK) >> HOLDER_BITS_SHIFT) as u8
    }

    /// Replace the holder's eight bits, leaving every presence bit exactly as it was.
    pub fn set_holder_bits(&mut self, bits: u8) {
        self.present =
            (self.present & PRESENCE_BITS_MASK) | (u16::from(bits) << HOLDER_BITS_SHIFT);
    }

    /// The slab and offset packed into one word, which is what the stored form carries.
    pub fn address_word(&self) -> u64 {
        self.address.address_word()
    }

    /// The offset of this block inside its slab.
    pub fn offset(&self) -> u64 {
        self.address.offset()
    }

    /// The slab this block is in.
    pub fn block_slab_id(&self) -> u64 {
        self.address.block_slab_id()
    }

    /// The slab this block is in, as an `Option` because every caller reads it as one.
    pub fn slab_id(&self) -> Option<u64> {
        self.address.slab_id()
    }

    pub fn compact_slab_id(&self) -> Option<u32> {
        self.address.compact_slab_id()
    }

    pub fn compact_slab_offset(&self) -> Option<u32> {
        self.address.compact_slab_offset()
    }

    pub fn compact_slab_address(&self) -> Option<u64> {
        self.address.compact_slab_address()
    }
}

/// THE DISPLACED-ENTRY WIDTH, which a doc comment in this file had stale.
///
/// The header above priced an insert as "a shift of a 48-byte entry per displaced field". That was
/// true when the address was 24 bytes; the pair is 40 now. Asserted instead of corrected in prose,
/// because the prose went stale silently once already.
///
/// UNMOVED BY THE WORD SHRINKING, which is the point worth keeping here: the address went from 16
/// to 8 and this pair did not move, because the seven bytes came here instead.
const _: () = assert!(std::mem::size_of::<(String, ElementEntry)>() == 40);

#[cfg(test)]
mod reads_do_not_take_the_store_mutex;

#[cfg(test)]
mod compaction_baseline_tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn compaction_baseline_matches_write_accounting_without_the_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.append(b"legacy bytes").unwrap();
        store.append_block_of_object_for_shard(7, b"selected owner", Some(1), None, 0).unwrap();
        store.append_block_of_object_for_shard(42, b"peer owner", Some(2), None, 0).unwrap();
        let expected = store.stats().bytes_written;
        assert!(expected > 0);
        let source = store.clone();
        let guard = store.inner.lock().unwrap();
        let attempts = store.inner.lock_attempts.load(std::sync::atomic::Ordering::Relaxed);
        let (send, receive) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            send.send(source.compaction_write_baseline()).unwrap();
        });
        let observed = receive.recv_timeout(Duration::from_secs(3));
        let attempts_after = store.inner.lock_attempts.load(std::sync::atomic::Ordering::Relaxed);
        drop(guard);
        worker.join().unwrap();
        assert_eq!(observed.unwrap(), expected);
        assert_eq!(attempts_after, attempts);
        assert_eq!(store.compaction_write_baseline(), store.stats().bytes_written);
    }
}
