// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! WHAT THE BYTES PER OBJECT INSIDE `slot_index` ARE, TERM BY TERM.
//!
//! # THIS MODULE'S HEADLINE PROPOSAL HAS LANDED, AND THE FIGURE IT DECOMPOSES MOVED WITH IT
//!
//! Read the rest of this header as the 226.35 B/object state it was written against. It is
//! **176.35 B/object** now, measured on the same corpus and the same range, and the step is
//! EXACTLY the 50.0 B/object this module predicted for two of its own terms -- `entry/object_key`
//! at 30.0 and `entry/model_id` at 20.0. A block entry no longer restates the `object_key` and
//! `model_id` that the composite key it is filed under already spells; the decoder parses the key
//! (`index_log::block_ref_key_parts`), which is the load-path change named below as the whole cost
//! of taking that direction, and `SHARD_INDEX_FORMAT_VERSION` moved 26 -> 27.
//!
//! THE PER-BLOCK CLASS CARRIES THE WHOLE OF THE STEP: 177.015 -> 127.015 B/object, with per-bucket
//! at 49.331 and per-shard at 0.004 unmoved. Four things in this module changed with it, each
//! named where it is:
//!
//!   * `entry/object_key` and `entry/model_id` are GONE from `TERMS`, and an entry that writes
//!     either lands in the `no-unclassified` panic.
//!   * `block/map_key/kind` and `block/map_key/object_key` are `Identity` rather than `Redundancy`:
//!     the key is the only copy, and there is no reconstructor left to name.
//!   * `key-restates-the-entry` is retired and `address-restates-the-key` stands in its place --
//!     the surviving duplication runs the other way.
//!   * `the_page_keys_characters_are_not_read_back_by_the_decoder` is
//!     `the_block_keys_characters_are_read_back_by_the_decoder_now`: a handle-keyed block index is
//!     REFUSED where it used to decode byte-identically.
//!
//! AND THE THIRD FIELD DID NOT GO. `address` is still written twice and will stay: its five VALUES
//! are in the key, the two PRESENCE bits beside them are not, and
//! `the_key_a_block_is_filed_under_inverts_exactly::the_presence_bits_of_an_address_are_not_in_the_key_it_renders`
//! builds the colliding states and asserts the keys identical. Its container price is still
//! measured here, because pricing a block is what makes it a decision.
//!
//! WHY THIS EXISTS. On the routing range a deployment runs, `0..1023`, `slot_index` was 226.35 B
//! per stored object and 79.30% of the served index on the one stream that partitions exactly --
//! both
//! taken as a division at 8,000 objects, which is the quantity named throughout and not the 274.75
//! B/object SLOPE published beside it for the whole stream. That share was established without
//! anything being said about what is inside it. "The index is big and `slot_index` is most of it" is
//! not a number anyone can act on. This module names every byte of the 226, says how each term
//! scales, says which terms are reconstructible from other terms, and prices the removals on the
//! artefact that lands rather than only on the stream that names fields.
//!
//! # THE THREE SURFACES, NAMED AT EVERY NUMBER
//!
//!   * `json_stream` -- the struct's JSON serialization. The one stream that PARTITIONS exactly: a
//!     JSON object is one opening brace plus, per entry, its quoted name, a colon, its value and
//!     one separator byte (a comma, or the closing brace for the last). Every per-term attribution
//!     here is on this and nowhere else.
//!   * `msgpack_payload` -- the pre-compression payload the default codec writes, pulled back out
//!     of the shipped container by decompressing it. Reported as a total; no term is attributed on
//!     it, because this module's partition identity is a JSON identity.
//!   * `container` -- what lands on disk: `TSIDX\x01`, the codec id, the stamp, and a ZSTD FRAME.
//!     **A byte figure on this cannot name a field.** What is taken on it is a DIFFERENCE between
//!     two whole artefacts -- the index as written and the index with one term removed -- which
//!     measures the thing varied instead of attributing bytes, and is labelled as such everywhere.
//!
//! # WHAT IT MEASURED
//!
//! THE 50 CHARGED TERMS SUM TO 1,810,793 B AT 8,000 OBJECTS IN 1,024 BUCKETS, which is 226.349
//! B/object and 79.30% of the 285.43 B/object stream -- the published figures, reproduced by a
//! partition rather than by a division of the whole. Nothing is a remainder and nothing is unnamed.
//! 51 terms are DECLARED; the 51st is `node/tombstone_elements`, the one key the encoder writes
//! only for a bucket that has had a removal, and its absence from this fixture is asserted rather
//! than tolerated. Nine of the 51 are redundancy, each with a named reconstructor and each
//! reconstruction asserted on every block or bucket of the corpus:
//!
//! ```text
//!     payload      407,144 B     50.893 B/object    22.48%
//!     identity     654,694 B     81.837 B/object    36.16%
//!     envelope     293,725 B     36.716 B/object    16.22%
//!     redundancy   455,230 B     56.904 B/object    25.14%
//! ```
//!
//! AND THE PUBLISHED 226.35 IS A DIVISION AT 8,000 OBJECTS, NOT A SLOPE. On this range those are
//! different quantities and the difference is not small: `slot_index` grows 273.87 B/object over
//! 500 -> 2,000 objects and 201.07 over 2,000 -> 8,000, because the bucket count SATURATES at
//! 1,024. A figure quoted without saying which of the two it is travels wrong, so both are measured
//! here, the division is the one pinned against the published value, and the arm says which is
//! which.
//!
//! THE WHOLE OF IT IS THREE SCALES AND NOT TWO:
//!
//! ```text
//!     per-block      1,416,120 B    177.015 B/object    78.20%    linear in the store
//!     per-bucket      394,644 B     49.331 B/object    21.79%    212.38 -> 49.33 as buckets saturate
//!     per-shard            29 B      0.004 B/object     0.00%    two field names and three braces
//! ```
//!
//! A taxonomy of "grows" and "bounded" has nowhere to put the middle class, and the middle class is
//! the whole of the difference between this range's figure and the unbounded one: it is the only
//! class that is not a line, and the three classes are asserted to account for the whole of each
//! half of the sweep exactly.
//!
//! AND THE CLASS OF EVERY TERM IS MEASURED, NEVER READ OFF ITS NAME. `slot_index/bucket_map` is
//! bucket-keyed and holds one entry per BUCKET; the `block_index` inside each of those holds one
//! entry per BLOCK, 7.81 of them per bucket on this range -- so a name-based reading of the
//! structure under `bucket_map` is wrong by that factor. Every term declares a scale and the sweep
//! asserts it against the measured instance count at three store sizes: all 50 held, exactly.
//!
//! EVERY PER-BLOCK FACT IS WRITTEN TWICE, AND THE TWO COPIES ARE NOT THE SAME PRICE. A block's
//! object, kind and address are written once inside its composite map key --
//! `{kind}:{object_key}:{element_name}:{slab}:{offset}:{length}:{block_id}:{generation}` -- and once
//! as the `object_key`, `model_id` and `address` fields of the entry filed under it:
//!
//! ```text
//!     the composite MAP KEY           41.008 B/object    18.12% of `slot_index`
//!     the ENTRY's three fields       101.007 B/object    44.62%
//!                                    ---------------    ------
//!                                    142.015 B/object    62.74%
//! ```
//!
//! The same five address values are 12.008 B/object as decimals inside the key and 53.008 B/object
//! as the named `address` object beside it -- 4.41x, and every byte of the difference is field
//! names, braces, separators and a nil slot rather than a value. JSON field names are 94.099
//! B/object of the 226, 41.57% of the whole.
//!
//! THE RECONSTRUCTION IS ASSERTED, NOT ARGUED. The key is rebuilt from the entry's OWN WRITTEN
//! BYTES -- the address decoded back through its production `Deserialize`, the string re-formatted
//! by this module rather than by `block_index_written_key`, which would have compared one renderer
//! with itself -- and matched character for character on all 8,000 blocks. `node/routing_slot` is
//! rebuilt from the map key its bucket is filed under, on all 1,024.
//!
//! AND THE KEY'S CHARACTERS ARE NOT READ BACK. The decoder takes the block index as a
//! `BTreeMap<String, StoredBlockEntry>` and consumes it with `into_values()`, so what the map key
//! spells reaches nothing. Measured rather than read off the source: every page key in a 2,000-key
//! index is replaced by the decimal of its handle, fed to the production decoder, and re-encoded --
//! and the `slot_index` that comes back is byte-identical to the undoctored one's, with the
//! instrument proved able to fire by a one-character change to one entry's `object_key`.
//!
//! AND THE LARGEST PER-BUCKET TERM RESTATES THE BLOCKS BESIDE IT. `node/object_index` is 22.603
//! B/object, second only to the entry's `object_key`, and it holds the ids of the objects a bucket
//! carries. Those ids are a pure function of the shard, the kind and the object key -- all three of
//! which the block entries in the SAME BUCKET write -- so on all 1,024 buckets the written
//! `object_index` is EXACTLY the set derivable from its own blocks. Derived here rather than through
//! `engine::hashing::stable_block_object_id`, which bumps two process-wide atomics per call in a
//! test build that other arms read and reset: a probe calling it 8,000 times would move a counter
//! it is not measuring.
//!
//! AND TWO SLOTS ARE WRITTEN FOR NOTHING ON EVERY BLOCK. The composite's element name slot is empty on
//! all 8,000 blocks -- `block_index_written_key` passes a literal `None` -- so one of its seven
//! separators delimits a hole. And a stored address writes `oi` as null on all 8,000, because
//! `impl From<ElementEntry> for BlockAddressWire` fills it from a literal `None` too -- the type it
//! converts from has no such field to read: 9.000 B/object of JSON for a slot the only conversion
//! that builds one cannot fill.
//!
//! # WHAT A REMOVAL IS WORTH, AND THE BIGGEST-LOOKING ONE IS WORTH LESS THAN NOTHING
//!
//! Duplication is not byte cost: the container is a zstd frame, and a term's weight there is not
//! its weight on the stream. Every removal is therefore priced on both, at two key shapes and two
//! store sizes -- four points -- and the direction of each headline price is asserted at all four.
//!
//! ```text
//!     removal                          stream B/obj     container B/obj (padded -> scattered)
//!     block key -> the handle                 19.6           -5.14 to -6.77      COSTS
//!     block key -> drop the empty slot         1.0           +0.12 to -0.71      noise
//!     address -> drop the nil `oi`           10.0           +0.06 to +0.29      ~free
//!     entry -> drop `object_key`             30.0           +2.34 to +2.96
//!     entry -> drop `model_id`               20.0           +0.26 to +0.37
//!     entry -> drop `address`                54.0           +4.27 to +4.52
//!     entry -> drop all three                104.0          +6.72 to +7.17      PAYS
//! ```
//!
//! THE COMPOSITE KEY IS ALREADY FREE WHERE IT IS PAID. It is the most duplicated structure in the
//! index and also the most COMPRESSIBLE one -- sorted, sharing long prefixes, mostly repeating
//! decimal runs -- so replacing it with the hash the live map already keys the block by removes 19.6
//! B/object of stream and lands a container 5.1 to 6.8 B/object LARGER, on all four points. A
//! removal whose stream saving is real and whose artefact saving is negative is a measured
//! negative, and it is the one a reader of the 41 B/object figure would have reached for first.
//!
//! THE OTHER DIRECTION PAYS: 104.0 B/object of stream and 6.7 to 7.2 B/object of container out of a
//! shipped 29.1 to 41.5, which is 17% to 23% of the artefact. WHAT IT REQUIRES IS NAMED RATHER THAN
//! GLOSSED -- the decoder would have to PARSE the key, which today it does not, so this is a
//! load-path change and not a byte change, and the two sides are mutually exclusive: exactly one
//! copy of each fact may go.
//!
//! # NOTHING IS A REMAINDER, AND AN UNNAMED KEY IS A PANIC
//!
//! The term vocabulary is CLOSED. Every byte attributed goes through [`Tally::add`], which resolves
//! its label in [`TERMS`] and panics on a label that is not declared there; and every field name
//! the walk meets is dispatched through a `match` whose fallback is a panic naming the key. A
//! decomposition can be wrong in every term and still sum to the whole when its last term is
//! "everything else", because the remainder absorbs the error -- so there is no such term, and two
//! independent sum identities are asserted: the whole of `slot_index` against the sum of all terms,
//! and the block-level subtree against the sum of the block-level terms alone. The second is what
//! would catch a term charged at the wrong level, which is the error the 7.81x name would invite.
//!
//! Every term is asserted NON-ZERO except the one that is structurally empty, which is asserted
//! EXACTLY zero and named for it.
//!
//! NO PRODUCTION CODE CHANGES HERE AND NO STORED SHAPE MOVES, so no `SHARD_INDEX_FORMAT_VERSION`
//! step is owed.
//!
//! rust-internal: measures this crate's own index codec, no product behaviour

use super::*;
use std::collections::BTreeMap;

const SHARD: u64 = 41;

/// The shipped routing range's end bucket -- the default an operator is told to set, and the range
/// every headline figure here is taken on.
const SHIPPED_END_BUCKET: u32 = 1023;
/// The key width the published per-object index figures were taken at.
const PUBLISHED_WIDTH: usize = 14;
/// The store sizes every slope is fitted over. A per-key figure taken at one point over a hash
/// table is a sawtooth, so nothing here is divided out of a single reading.
const SIZES: [usize; 3] = [500, 2_000, 8_000];
/// The corpus the headline decomposition and the counterfactuals are taken on.
const HEADLINE_KEYS: usize = 8_000;
/// `-` and six digits.
const TAIL_WIDTH: usize = 7;
/// The byte a padded key's run is made of.
const PAD_BYTE: u8 = b'q';

/// What a fixture key's leading bytes are made of. The content figures do not care; the CONTAINER
/// figures care enormously, so both ends are measured and neither is quoted alone.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum KeyShape {
    /// A constant run plus the ordinal -- the shape the published per-object figures were taken
    /// on, and near-perfectly compressible. A LOWER bound on every container figure.
    Padded,
    /// The same width with pseudorandom letters, so the keys share no structure. The UPPER bound.
    Scattered,
}

impl KeyShape {
    fn label(self) -> &'static str {
        match self {
            KeyShape::Padded => "padded",
            KeyShape::Scattered => "scattered",
        }
    }
}

fn pad_of(ordinal: usize, width: usize, shape: KeyShape) -> Vec<u8> {
    let pad = width - TAIL_WIDTH;
    match shape {
        KeyShape::Padded => vec![PAD_BYTE; pad],
        KeyShape::Scattered => {
            let mut state = (ordinal as u64)
                .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                ^ 0xD1B5_4A32_D192_ED03;
            state |= 1;
            (0..pad)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    b'a' + (state % 26) as u8
                })
                .collect()
        }
    }
}

fn key_text(ordinal: usize, width: usize, shape: KeyShape) -> String {
    let mut text = String::from_utf8(pad_of(ordinal, width, shape))
        .expect("the padding is ASCII by construction");
    text.push_str(&format!("-{ordinal:06}"));
    assert_eq!(text.len(), width, "the key must be exactly the width asked for");
    text
}

// =================================================================================================
// THE CLOSED VOCABULARY
// =================================================================================================

/// HOW A TERM GROWS, AND THERE ARE THREE OF THESE AND NOT TWO.
///
/// A two-class taxonomy of "grows with the store" and "bounded" has nowhere to put a term that
/// grows with the BUCKET count on a range where buckets saturate: per object such a term falls
/// without ever reaching a constant, which is both sub-linear and unbounded. That class is where
/// the amortisation the shipped range exists for happens, so it is named.
#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord)]
enum Scale {
    /// One instance per stored block. The block count is asserted against the object count.
    PerBlock,
    /// One instance per resident bucket.
    PerBucket,
    /// One instance in the whole index.
    PerShard,
}

impl Scale {
    fn label(self) -> &'static str {
        match self {
            Scale::PerBlock => "per-block",
            Scale::PerBucket => "per-bucket",
            Scale::PerShard => "per-shard",
        }
    }
}

/// WHAT A TERM IS, and `Redundancy` is only ever assigned where the reconstruction is ASSERTED
/// below rather than argued in prose.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Nature {
    /// A stored state value nothing else in the index states.
    Payload,
    /// A name or an address a reader needs in order to reach the thing.
    Identity,
    /// Structure: punctuation, and the JSON field names a named encoding spends on every entry.
    Envelope,
    /// Reconstructible, character for character, from another term of the same index. Every term
    /// in this class has its reconstruction asserted on every block or bucket of the corpus.
    Redundancy,
}

impl Nature {
    fn label(self) -> &'static str {
        match self {
            Nature::Payload => "payload",
            Nature::Identity => "identity",
            Nature::Envelope => "envelope",
            Nature::Redundancy => "redundancy",
        }
    }
}

/// EVERY TERM `slot_index` IS MADE OF, AND NOTHING ELSE MAY BE CHARGED.
///
/// `(label, scale, nature, what reconstructs it)`. [`Tally::add`] resolves its label here and
/// PANICS on one that is not declared, so a byte can only be attributed to a term somebody named.
/// The fourth column is empty for everything that is not `Redundancy`, and non-empty for
/// everything that is -- asserted by [`the_term_table_is_well_formed`].
#[allow(clippy::type_complexity)]
const TERMS: &[(&str, Scale, Nature, &str)] = &[
    // ---- per-shard: the two envelopes between the shard and the buckets ----
    ("slot_index/field_name", Scale::PerShard, Nature::Envelope, ""),
    ("slot_index/open_brace", Scale::PerShard, Nature::Envelope, ""),
    ("bucket_map/field_name", Scale::PerShard, Nature::Envelope, ""),
    // `objects` IS THE SECOND KEY OF THE CORE INDEX, and it is charged as ONE subtree rather than
    // decomposed. This walk is a decomposition of the BLOCK index -- what a bucket, a node and an
    // entry each spend -- and the object rows are a different structure with its own arms
    // (`ObjectSlotWire`'s record and element array). Charging the subtree whole keeps the part-sum
    // clause honest without this test growing a second decomposition it would then have to keep
    // current; `one_record_per_object` is where the row's own bytes are accounted.
    ("objects/field_name", Scale::PerShard, Nature::Envelope, ""),
    ("objects/field_tail", Scale::PerShard, Nature::Envelope, ""),
    ("objects/subtree", Scale::PerShard, Nature::Payload, ""),
    ("container_maps/field_name", Scale::PerShard, Nature::Envelope, ""),
    ("container_maps/field_tail", Scale::PerShard, Nature::Envelope, ""),
    ("container_maps/subtree", Scale::PerShard, Nature::Payload, ""),
    ("bucket_map/field_tail", Scale::PerShard, Nature::Envelope, ""),
    ("bucket_map/open_brace", Scale::PerShard, Nature::Envelope, ""),
    // ---- per-bucket: the map entry, the node envelope and the node's own eleven fields ----
    ("bucket/map_key", Scale::PerBucket, Nature::Identity, ""),
    ("bucket/map_key_colon", Scale::PerBucket, Nature::Envelope, ""),
    ("bucket/map_entry_tail", Scale::PerBucket, Nature::Envelope, ""),
    ("node/open_brace", Scale::PerBucket, Nature::Envelope, ""),
    ("node/field_tails", Scale::PerBucket, Nature::Envelope, ""),
    (
        "node/routing_slot",
        Scale::PerBucket,
        Nature::Redundancy,
        "the bucket's own map key, which it is filed under",
    ),
    ("node/layout", Scale::PerBucket, Nature::Payload, ""),
    ("node/dirty", Scale::PerBucket, Nature::Payload, ""),
    ("node/deleted", Scale::PerBucket, Nature::Payload, ""),
    ("node/meta_loaded", Scale::PerBucket, Nature::Payload, ""),
    ("node/loading", Scale::PerBucket, Nature::Payload, ""),
    ("node/in_memory", Scale::PerBucket, Nature::Payload, ""),
    ("node/ttl_ms", Scale::PerBucket, Nature::Payload, ""),
    ("node/dirty_generation", Scale::PerBucket, Nature::Payload, ""),
    (
        "node/object_index",
        Scale::PerBucket,
        Nature::Redundancy,
        "the stable object id of each block entry in the same bucket, from its kind and object key",
    ),
    ("node/deleted_object_index", Scale::PerBucket, Nature::Identity, ""),
    ("node/tombstone_elements", Scale::PerBucket, Nature::Payload, ""),
    ("node/page_index/field_name", Scale::PerBucket, Nature::Envelope, ""),
    ("block_index/open_brace", Scale::PerBucket, Nature::Envelope, ""),
    // ---- per-block: the composite map key, split into the eight slots it composes ----
    ("block/map_key_quotes", Scale::PerBlock, Nature::Envelope, ""),
    // AND THESE TWO STOPPED BEING REDUNDANCY, WHICH IS THE WHOLE OF WHAT THIS MODULE'S HEADLINE
    // PROPOSAL BOUGHT. They were classed `Redundancy` with the entry's own fields named as their
    // reconstructor, because the entry wrote both again. It does not: the decoder parses them out
    // of this key now (`index_log::block_ref_key_parts`), so the key is the ONLY copy and the only
    // copy of a fact a reader needs is `Identity`. A term is only `Redundancy` where a
    // reconstructor is NAMED, and there is nothing left to name.
    ("block/map_key/kind", Scale::PerBlock, Nature::Identity, ""),
    ("block/map_key/object_key", Scale::PerBlock, Nature::Identity, ""),
    (
        "block/map_key/element_name_slot",
        Scale::PerBlock,
        Nature::Envelope,
        "",
    ),
    (
        "block/map_key/block_slab_id",
        Scale::PerBlock,
        Nature::Redundancy,
        "the entry's own `address.a` word, high half",
    ),
    (
        "block/map_key/offset",
        Scale::PerBlock,
        Nature::Redundancy,
        "the entry's own `address.a` word, low half",
    ),
    (
        "block/map_key/length",
        Scale::PerBlock,
        Nature::Redundancy,
        "the entry's own `address.l` slot",
    ),
    (
        "block/map_key/block_id",
        Scale::PerBlock,
        Nature::Redundancy,
        "the entry's own `address.pi` slot",
    ),
    (
        "block/map_key/generation",
        Scale::PerBlock,
        Nature::Redundancy,
        "the entry's own `address.g` slot",
    ),
    ("block/map_key/separators", Scale::PerBlock, Nature::Envelope, ""),
    ("block/map_key/empty_slot_separator", Scale::PerBlock, Nature::Envelope, ""),
    ("block/map_key_colon", Scale::PerBlock, Nature::Envelope, ""),
    ("block/map_entry_tail", Scale::PerBlock, Nature::Envelope, ""),
    // ---- per-block: the entry the key is filed against ----
    ("entry/open_brace", Scale::PerBlock, Nature::Envelope, ""),
    ("entry/field_tails", Scale::PerBlock, Nature::Envelope, ""),
    // `entry/object_key` AND `entry/model_id` ARE GONE FROM THIS TABLE BECAUSE THEY ARE GONE FROM
    // THE INDEX. They were 30.0 and 20.0 B/object of stream and the two cheapest halves of the
    // 104.0 this module priced; the entry writes three keys now. Deleted rather than left at zero:
    // `Tally::add` panics on a label the table does not declare, so a term kept here would be a
    // term something could still be charged to, and `the_slot_index_term_table_is_well_formed`
    // asserts every declared term is non-zero except the one named structurally empty.
    ("entry/address/field_name", Scale::PerBlock, Nature::Envelope, ""),
    ("entry/address/open_brace", Scale::PerBlock, Nature::Envelope, ""),
    ("entry/address/field_tails", Scale::PerBlock, Nature::Envelope, ""),
    ("entry/address/a", Scale::PerBlock, Nature::Identity, ""),
    ("entry/address/l", Scale::PerBlock, Nature::Payload, ""),
    ("entry/address/pi", Scale::PerBlock, Nature::Identity, ""),
    ("entry/address/oi", Scale::PerBlock, Nature::Identity, ""),
    ("entry/address/g", Scale::PerBlock, Nature::Identity, ""),
    ("entry/dirty", Scale::PerBlock, Nature::Payload, ""),
    ("entry/deleted", Scale::PerBlock, Nature::Payload, ""),
];

/// The one term that is structurally empty and is asserted EXACTLY zero rather than non-zero.
const STRUCTURALLY_EMPTY: &str = "block/map_key/element_name_slot";

/// The declared scale and nature of a label, or a panic naming the label.
fn declared(label: &str) -> (Scale, Nature, &'static str) {
    TERMS
        .iter()
        .find(|(name, ..)| *name == label)
        .map(|(_, scale, nature, reconstructor)| (*scale, *nature, *reconstructor))
        .unwrap_or_else(|| {
            panic!(
                "[CLAUSE no-unclassified] `{label}` is charged bytes and is not declared in \
                 `TERMS`, so this decomposition has a term nobody named and its sum would be \
                 arithmetic over an unknown set"
            )
        })
}

/// One term's reading: its bytes, how many instances were charged, and how many of its bytes are
/// the JSON field name a named encoding spends on it.
#[derive(Clone, Copy, Default, Debug)]
struct Row {
    bytes: usize,
    instances: usize,
    name_bytes: usize,
}

/// The accumulator. Every byte of `slot_index` goes through [`Tally::add`] exactly once.
#[derive(Default)]
struct Tally {
    rows: BTreeMap<&'static str, Row>,
}

impl Tally {
    /// Charge `bytes` to `label`, of which `name_bytes` are the JSON key and its colon.
    fn add(&mut self, label: &'static str, bytes: usize, name_bytes: usize) {
        declared(label);
        let row = self.rows.entry(label).or_default();
        row.bytes += bytes;
        row.instances += 1;
        row.name_bytes += name_bytes;
    }

    fn total(&self) -> usize {
        self.rows.values().map(|row| row.bytes).sum()
    }

    /// The bytes charged to every term at a given scale.
    fn at_scale(&self, scale: Scale) -> usize {
        self.rows
            .iter()
            .filter(|entry| declared(entry.0).0 == scale)
            .map(|entry| entry.1.bytes)
            .sum()
    }

    fn of_nature(&self, nature: Nature) -> usize {
        self.rows
            .iter()
            .filter(|entry| declared(entry.0).1 == nature)
            .map(|entry| entry.1.bytes)
            .sum()
    }

    fn bytes_of(&self, label: &str) -> usize {
        self.rows.get(label).map(|row| row.bytes).unwrap_or(0)
    }

    /// The bytes charged to a named GROUP of terms, refusing a label that was never charged -- so a
    /// group cannot quietly shrink because one of its members was renamed.
    fn sum_of(&self, labels: &[&str]) -> usize {
        labels
            .iter()
            .map(|label| {
                let row = self.rows.get(label).unwrap_or_else(|| {
                    panic!(
                        "[CLAUSE group-is-whole] `{label}` is named in a group total and was never \
                         charged, so the group is summing over a term that is not in the index"
                    )
                });
                row.bytes
            })
            .sum()
    }
}

/// EVERY TERM THE BLOCK ENTRY'S COMPOSITE MAP KEY IS MADE OF, and nothing else.
///
/// Named as a list rather than matched by a prefix so that a term added under `block/` later has to
/// be put in or left out ON PURPOSE. [`Tally::sum_of`] refuses a member that was not charged.
const BLOCK_KEY_TERMS: &[&str] = &[
    "block/map_key_quotes",
    "block/map_key/kind",
    "block/map_key/object_key",
    "block/map_key/element_name_slot",
    "block/map_key/block_slab_id",
    "block/map_key/offset",
    "block/map_key/length",
    "block/map_key/block_id",
    "block/map_key/generation",
    "block/map_key/separators",
    "block/map_key/empty_slot_separator",
];

/// THE ENTRY FIELDS WHOSE VALUES THE COMPOSITE KEY RESTATES, envelope included -- because removing
/// a field removes its JSON name and its separator too, and a report counting only the value would
/// understate what the field costs.
///
/// TWO MEMBERS LEFT WHEN THE PROPOSAL LANDED. `entry/object_key` and `entry/model_id` were the
/// first two rows; the entry does not write them any more. What remains restated is the ADDRESS,
/// and it is restated for good: its five values are in the key, and the two PRESENCE bits beside
/// them are not, so it cannot be reconstructed. See
/// `the_key_a_block_is_filed_under_inverts_exactly::the_presence_bits_of_an_address_are_not_in_the_key_it_renders`.
const ENTRY_RESTATED_TERMS: &[&str] = &[
    "entry/address/field_name",
    "entry/address/open_brace",
    "entry/address/field_tails",
    "entry/address/a",
    "entry/address/l",
    "entry/address/pi",
    "entry/address/oi",
    "entry/address/g",
];

/// The five address values as the composite key renders them: decimals and nothing else.
const KEY_ADDRESS_TERMS: &[&str] = &[
    "block/map_key/block_slab_id",
    "block/map_key/offset",
    "block/map_key/length",
    "block/map_key/block_id",
    "block/map_key/generation",
];

/// The same five values as the named `address` object beside the key writes them.
const ENTRY_ADDRESS_TERMS: &[&str] = &[
    "entry/address/field_name",
    "entry/address/open_brace",
    "entry/address/field_tails",
    "entry/address/a",
    "entry/address/l",
    "entry/address/pi",
    "entry/address/oi",
    "entry/address/g",
];

const FNV1A64_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV1A64_PRIME: u64 = 0x0000_0100_0000_01b3;

fn fnv1a_update(hash: &mut u64, bytes: &[u8]) {
    for byte in bytes {
        *hash ^= u64::from(*byte);
        *hash = hash.wrapping_mul(FNV1A64_PRIME);
    }
}

/// THE STABLE OBJECT ID FOR A SHARD, A KIND AND A KEY -- WRITTEN OUT HERE, AND NOT FOR STYLE.
///
/// `engine::hashing::stable_block_object_id` bumps two PROCESS-WIDE atomics on every call in a test
/// build, and other arms in this suite reset and read them. A probe that called it once per block
/// over an 8,000-object corpus would move a counter it is not measuring, in a binary that runs its
/// tests in one process -- a measurement perturbing the suite it is meant to be measured in.
///
/// AND IT IS ALSO THE HONEST FORM OF THE CLAIM. What is being shown is that the WRITTEN block
/// entries carry enough to rebuild the written `object_index`; an independent implementation over
/// their bytes is what shows that, where calling the engine's own would be the engine agreeing with
/// itself. The cost is that this is a GOLDEN: a change to the derivation breaks it, which is the
/// right direction -- the ids are a stored shape.
fn stable_object_id_from_the_written_terms(shard: u64, kind: &str, key: &str) -> u64 {
    let mut hash = FNV1A64_OFFSET_BASIS;
    fnv1a_update(&mut hash, shard.to_string().as_bytes());
    fnv1a_update(&mut hash, b":");
    fnv1a_update(&mut hash, kind.as_bytes());
    fnv1a_update(&mut hash, b":");
    fnv1a_update(&mut hash, key.as_bytes());
    hash
}

/// The bytes a JSON value occupies on its own.
fn jlen(value: &serde_json::Value) -> usize {
    serde_json::to_vec(value).expect("a value serializes").len()
}

/// The bytes a JSON object key occupies, quotes included.
fn klen(name: &str) -> usize {
    serde_json::to_vec(name).expect("a name serializes").len()
}

// =================================================================================================
// THE FIXTURE
// =================================================================================================

/// One store's reading: the shard's three surfaces, and the structures the decomposition walks.
struct Reading {
    objects: usize,
    blocks: usize,
    buckets: usize,
    width: usize,
    shape: KeyShape,
    /// The whole shard as a JSON value, which is what the partition is taken on.
    value: serde_json::Value,
    json_len: usize,
    msgpack_len: usize,
    container_len: usize,
    /// The shipped msgpack payload framed again at zstd-3, the level the codec-1 counterfactual is
    /// taken at. The shipped container is written at a lower level, so the two container arms
    /// differ by the level as well as by the format unless they are compared on this figure.
    container_at_counterfactual_level_len: usize,
    /// Every block's written map key paired with the handle the live map files it under, joined on
    /// the renderer the encoder itself uses. Used to price a handle-keyed block index; NOT used for
    /// the reconstruction claim, which goes the other way, from the entry's written bytes.
    handles_by_written_key: BTreeMap<String, u64>,
}

fn reading_on(keys: usize, width: usize, shape: KeyShape, end_routing_bucket: u32) -> Reading {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = TemporalEngine::with_local_dirs(
        64,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "what-the-slot-index-is-made-of".to_string(),
        shard_uri: "local://what-the-slot-index-is-made-of/41".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: end_routing_bucket,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(
        response.status.ok,
        "[CLAUSE seed-landed] the fixture could not load shard {SHARD} on 0..{end_routing_bucket}: \
         {:?}",
        response.status
    );

    for ordinal in 0..keys {
        let response = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet {
                key: key_text(ordinal, width, shape),
                value: vec![b'v'; 128],
            },
        });
        assert!(response.status.ok, "the seed must ack at {ordinal}: {response:?}");
    }

    engine.shards.with_state(SHARD, |shard_state| {
        let shard = shard_state.expect("shard is loaded");
        assert_eq!(
            keys,
            shard.strings().len(),
            "[CLAUSE seed-landed] the fixture acked {keys} string object(s) and the index holds {}, so \
             the denominator every figure below is taken against is not the corpus",
            shard.strings().len()
        );

        let buckets = shard.bucket_index.bucket_map.len();
        let blocks: usize = shard
            .bucket_index
            .bucket_map
            .values()
            .map(|node| node.block_index.len())
            .sum();

        // THE JOIN FROM A WRITTEN KEY TO THE HANDLE THE LIVE MAP FILES THE BLOCK UNDER.
        //
        // Built through the encoder's own renderer, which is legitimate HERE and nowhere else in this
        // module: this is bookkeeping for a counterfactual, not the redundancy claim. The claim is
        // taken in the other direction -- the key rebuilt from the entry's WRITTEN BYTES -- because a
        // comparison against `block_index_written_key` would be a renderer compared with itself.
        let identity_keys = crate::engine::state::BlockKeysByPosition::from_homes(&shard.bucket_index.objects, &shard.bucket_index.object_block_lookup,
            &shard.bucket_index.hashes,
            &shard.bucket_index.sets,
            &shard.bucket_index.zsets,
            &shard.bucket_index.lists,);
        let mut handles_by_written_key = BTreeMap::new();
        for node in shard.bucket_index.bucket_map.values() {
            let identities = crate::engine::state::block_identities_in(node, &identity_keys);
            for (handle, block) in node.block_index.iter() {
                let object_key = identities.get(handle).unwrap_or_else(|| {
                    panic!(
                        "[CLAUSE join-total] the block at handle {handle} in bucket {} has no identity \
                         beside it, so no counterfactual over block keys can be priced",
                        node.routing_bucket
                    )
                });
                let written = crate::engine::state::block_index_written_key(object_key, block);
                assert!(
                    handles_by_written_key.insert(written.clone(), *handle).is_none(),
                    "[CLAUSE join-total] two blocks render the written key `{written}`, so a key is not \
                     a block's name and the join below is not one-to-one"
                );
            }
        }
        assert_eq!(
            handles_by_written_key.len(),
            blocks,
            "[CLAUSE join-total] the join names {} block(s) against {blocks} resident",
            handles_by_written_key.len()
        );

        let container = crate::engine::encode_index_bytes(shard);
        let msgpack = msgpack_payload_of(&container);
        let frame_start = container
            .windows(4)
            .position(|window| window == [0x28, 0xb5, 0x2f, 0xfd])
            .expect("the container must hold a zstd frame");
        let container_at_counterfactual_level_len = frame_start
            + zstd::stream::encode_all(msgpack.as_slice(), COUNTERFACTUAL_ZSTD_LEVEL)
                .expect("the payload compresses")
                .len();
        let json = serde_json::to_vec(shard).expect("the index must serialize as JSON");
        let value = serde_json::to_value(shard).expect("the index must serialize as a value");

        Reading {
            objects: keys,
            blocks,
            buckets,
            width,
            shape,
            value,
            json_len: json.len(),
            msgpack_len: msgpack.len(),
            container_len: container.len(),
            container_at_counterfactual_level_len,
            handles_by_written_key,
        }
    })
}

/// The pre-compression payload the default codec writes, pulled back out of the container.
fn msgpack_payload_of(container: &[u8]) -> Vec<u8> {
    const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];
    let start = container
        .windows(4)
        .position(|window| window == ZSTD_MAGIC)
        .expect("the container must hold a zstd frame, or this is not the shipped artefact");
    assert!(
        start < 32,
        "the zstd magic is {start} bytes into the container, too far to be its header"
    );
    zstd::stream::decode_all(&container[start..]).expect("the container's frame must decompress")
}

impl Reading {
    fn object(&self) -> &serde_json::Map<String, serde_json::Value> {
        self.value.as_object().expect("the served index is a JSON object")
    }

    /// The bytes the `slot_index` entry occupies in the shard's own stream: its quoted name, its
    /// colon and its value. The same quantity the published 226.35 B/object is a division of.
    fn slot_index_entry_bytes(&self) -> usize {
        let value = self
            .object()
            .get("slot_index")
            .expect("the core index is written under `slot_index`");
        klen("slot_index") + 1 + jlen(value)
    }
}

// =================================================================================================
// THE WALK
// =================================================================================================

/// The eight slots a block's written key composes, in the order the composite writes them.
struct KeySlots {
    kind: String,
    object_key: String,
    element_name: String,
    block_slab_id: String,
    offset: String,
    length: String,
    block_id: String,
    generation: String,
}

/// Split a written block key into its eight slots, and REFUSE a key the split does not recompose.
///
/// The five numbers are taken from the right, because an object key may contain a colon while a
/// rendered `u64` may not. The recomposition is asserted rather than assumed: a split that does
/// not rebuild its input is a guess, and every per-slot byte figure below would inherit it.
fn split_written_key(key: &str) -> KeySlots {
    let mut from_right = key.rsplitn(6, ':');
    let generation = from_right.next().expect("a key has a last slot").to_string();
    let block_id = from_right.next().unwrap_or_default().to_string();
    let length = from_right.next().unwrap_or_default().to_string();
    let offset = from_right.next().unwrap_or_default().to_string();
    let block_slab_id = from_right.next().unwrap_or_default().to_string();
    let head = from_right.next().unwrap_or_default();
    let mut from_left = head.splitn(2, ':');
    let kind = from_left.next().unwrap_or_default().to_string();
    let rest = from_left.next().unwrap_or_default();
    // The element name slot is the LAST colon-separated run of the head's tail, and the object key is
    // everything before it -- so an object key holding a colon stays in one slot.
    let (object_key, element_name) = match rest.rfind(':') {
        Some(at) => (rest[..at].to_string(), rest[at + 1..].to_string()),
        None => (rest.to_string(), String::new()),
    };
    let slots = KeySlots {
        kind,
        object_key,
        element_name,
        block_slab_id,
        offset,
        length,
        block_id,
        generation,
    };
    let recomposed = format!(
        "{}:{}:{}:{}:{}:{}:{}:{}",
        slots.kind,
        slots.object_key,
        slots.element_name,
        slots.block_slab_id,
        slots.offset,
        slots.length,
        slots.block_id,
        slots.generation
    );
    assert_eq!(
        recomposed, key,
        "[CLAUSE key-split-recomposes] the eight-slot split of a written block key does not rebuild \
         it, so every per-slot figure taken from it is a guess"
    );
    slots
}

/// A node field that is not one of the twelve the encoder writes is a PANIC naming it.
fn node_field_label(name: &str) -> &'static str {
    match name {
        "routing_slot" => "node/routing_slot",
        "layout" => "node/layout",
        "dirty" => "node/dirty",
        "deleted" => "node/deleted",
        "meta_loaded" => "node/meta_loaded",
        "loading" => "node/loading",
        "in_memory" => "node/in_memory",
        "ttl_ms" => "node/ttl_ms",
        "dirty_generation" => "node/dirty_generation",
        "object_index" => "node/object_index",
        "deleted_object_index" => "node/deleted_object_index",
        "tombstone_elements" => "node/tombstone_elements",
        other => panic!(
            "[CLAUSE no-unclassified] a bucket node writes the key `{other}`, which this \
             decomposition does not name -- its bytes would be absorbed by whatever term was \
             charged last, and the sum would still balance"
        ),
    }
}

/// The four container maps the core index writes beside `objects`.
const CONTAINER_MAPS: [&str; 4] = ["hashes", "sets", "zsets", "lists"];

/// An address slot that is not one of the five the wire declares is a PANIC naming it.
fn address_field_label(name: &str) -> &'static str {
    match name {
        "a" => "entry/address/a",
        "l" => "entry/address/l",
        "pi" => "entry/address/pi",
        "oi" => "entry/address/oi",
        "g" => "entry/address/g",
        other => panic!(
            "[CLAUSE no-unclassified] a stored address writes the slot `{other}`, which this \
             decomposition does not name"
        ),
    }
}

/// THE WHOLE OF `slot_index`, CHARGED TERM BY TERM, WITH THREE SUM IDENTITIES ASSERTED.
///
/// Returns the tally, the block-level subtotal measured independently, and the reconstruction count.
struct Walked {
    tally: Tally,
    /// The bytes of every `block_index` VALUE, summed over buckets and measured directly off the
    /// JSON rather than from the tally. The second, independent identity: a term charged at the
    /// bucket level that belongs at the block level balances the whole and breaks this.
    block_subtree_bytes: usize,
    /// Blocks whose written key was rebuilt from the entry's own written bytes, character for
    /// character.
    keys_reconstructed: usize,
    /// Buckets whose `routing_slot` field was rebuilt from the map key it is filed under.
    slots_reconstructed: usize,
    /// Buckets whose written `object_index` is exactly the set of ids derivable from the kinds and
    /// object keys of the block entries written in that same bucket.
    buckets_whose_object_index_is_derivable: usize,
    /// Blocks whose stored address writes its `oi` slot as JSON null.
    ///
    /// `impl From<ElementEntry> for BlockAddressWire` fills `object_id` with a LITERAL `None` --
    /// the type it converts from has no such field to read -- so this is a property of the writer
    /// and not of a workload. Counted rather than asserted from the source, because a count is
    /// what fails when the literal stops being one.
    nil_object_id_slots: usize,
}

fn walk(reading: &Reading) -> Walked {
    let mut tally = Tally::default();

    let slot_index = reading
        .object()
        .get("slot_index")
        .expect("the core index is written under `slot_index`");
    tally.add("slot_index/field_name", klen("slot_index") + 1, klen("slot_index") + 1);
    tally.add("slot_index/open_brace", 1, 0);

    let core = slot_index.as_object().expect("the core index writes an object");
    const CONTAINER_MAPS: [&str; 4] = ["hashes", "sets", "zsets", "lists"];
    for name in core.keys() {
        assert!(
            name == "bucket_map"
                || name == "objects"
                || CONTAINER_MAPS.contains(&name.as_str()),
            "[CLAUSE no-unclassified] the core index writes the key `{name}`, which this \
             decomposition does not name"
        );
    }
    let container_maps_present: Vec<&str> =
        CONTAINER_MAPS.iter().copied().filter(|name| core.contains_key(*name)).collect();
    assert_eq!(
        core.len(),
        2 + container_maps_present.len(),
        "[CLAUSE no-unclassified] the core index writes {} key(s); this walk charges the \
         punctuation of `bucket_map`, `objects` and the container maps it finds ({:?})",
        core.len(),
        container_maps_present
    );
    // THE FOUR CONTAINER MAPS, EACH CHARGED WHOLE. A store of string objects writes them empty,
    // so they cost a fixed handful of bytes per shard; a store of containers charges their rows
    // to `container_maps/subtree` and is not decomposed further here.
    // ONE CHARGE PER TERM: a per-shard term is one instance, so the four maps are summed first.
    let names_len: usize = container_maps_present.iter().map(|n| klen(n) + 1).sum();
    let subtrees_len: usize = container_maps_present
        .iter()
        .map(|n| jlen(core.get(*n).expect("present")))
        .sum();
    tally.add("container_maps/field_name", names_len, names_len);
    tally.add("container_maps/field_tail", container_maps_present.len(), 0);
    tally.add("container_maps/subtree", subtrees_len, 0);
    // THE OBJECT ROWS, AS ONE SUBTREE. See the term table on why this is charged whole.
    let objects = core
        .get("objects")
        .expect("the core index writes `objects`");
    // THE FOUR CONTAINER MAPS ARE ROW SUBTREES OF THE SAME KIND, so they are charged to the same
    // terms -- a name, a tail, and the whole subtree -- SUMMED INTO ONE CHARGE PER TERM, because a
    // term's instance count is part of what the scale clause reads: `objects/field_name` is a
    // per-shard term and must be charged once, not once per map.
    let mut name_bytes = klen("objects") + 1;
    let mut tails = 1usize;
    let mut subtree_bytes = jlen(objects);
    for name in CONTAINER_MAPS {
        let map = core
            .get(name)
            .unwrap_or_else(|| panic!("the core index writes `{name}`"));
        name_bytes += klen(name) + 1;
        tails += 1;
        subtree_bytes += jlen(map);
    }
    tally.add("objects/field_name", name_bytes, name_bytes);
    tally.add("objects/field_tail", tails, 0);
    tally.add("objects/subtree", subtree_bytes, 0);
    tally.add("bucket_map/field_name", klen("bucket_map") + 1, klen("bucket_map") + 1);
    tally.add("bucket_map/field_tail", 1, 0);

    let bucket_map = core
        .get("bucket_map")
        .expect("the core index writes `bucket_map`")
        .as_object()
        .expect("the bucket map writes an object");
    assert_eq!(
        bucket_map.len(),
        reading.buckets,
        "[CLAUSE part-sum] the written bucket map holds {} node(s) against {} resident",
        bucket_map.len(),
        reading.buckets
    );
    assert!(
        !bucket_map.is_empty(),
        "[CLAUSE part-sum] the bucket map is empty, so there is nothing here to decompose"
    );
    tally.add("bucket_map/open_brace", 1, 0);

    let mut block_subtree_bytes = 0usize;
    let mut keys_reconstructed = 0usize;
    let mut slots_reconstructed = 0usize;
    let mut nil_object_id_slots = 0usize;
    let mut buckets_whose_object_index_is_derivable = 0usize;
    let mut blocks_seen = 0usize;

    for (bucket_key, node_value) in bucket_map.iter() {
        tally.add("bucket/map_key", klen(bucket_key), 0);
        tally.add("bucket/map_key_colon", 1, 0);
        tally.add("bucket/map_entry_tail", 1, 0);

        let node = node_value.as_object().expect("a bucket node writes an object");
        tally.add("node/open_brace", 1, 0);
        tally.add("node/field_tails", node.len(), 0);

        for (field, value) in node.iter() {
            if field == "block_index" {
                tally.add("node/page_index/field_name", klen(field) + 1, klen(field) + 1);
                continue;
            }
            let label = node_field_label(field);
            tally.add(label, klen(field) + 1 + jlen(value), klen(field) + 1);
            if field == "routing_slot" {
                // RECONSTRUCTED FROM THE MAP KEY, measured per bucket. The map key is a JSON
                // object key and so a quoted decimal; the field is a number. Both are parsed and
                // compared as numbers, which is the comparison that says one restates the other.
                let from_key: u64 = bucket_key
                    .parse()
                    .expect("a bucket map key is a rendered routing bucket");
                let from_field = value
                    .as_u64()
                    .expect("`routing_slot` is written as a number");
                assert_eq!(
                    from_key, from_field,
                    "[CLAUSE routing-slot-restates-the-map-key] bucket `{bucket_key}` holds \
                     `routing_slot` {from_field}, so the field is not a restatement of the key and \
                     its bytes are not redundancy"
                );
                slots_reconstructed += 1;
            }
        }

        // THE IDS THE NODE WRITES, held while the blocks beside them are walked.
        let written_object_ids: std::collections::BTreeSet<u64> = node
            .get("object_index")
            .expect("a bucket node writes `object_index`")
            .as_array()
            .expect("`object_index` writes an array")
            .iter()
            .map(|id| id.as_u64().expect("an object id is written as a number"))
            .collect();
        let mut derived_object_ids: std::collections::BTreeSet<u64> =
            std::collections::BTreeSet::new();

        let block_index = node
            .get("block_index")
            .expect("a bucket node writes `block_index`");
        block_subtree_bytes += jlen(block_index);
        let blocks = block_index.as_object().expect("the block index writes an object");
        assert!(
            !blocks.is_empty(),
            "[CLAUSE no-empty-block-index] bucket `{bucket_key}` writes an EMPTY block index, and \
             this walk charges one separator byte per entry -- an empty object's second brace has \
             no entry to be charged to, so the partition identity would be off by one per such \
             bucket"
        );
        tally.add("block_index/open_brace", 1, 0);

        for (block_key, entry_value) in blocks.iter() {
            blocks_seen += 1;
            // QUOTES AND NOTHING ELSE. `klen` is the JSON rendering, so this difference is the two
            // quotes plus any escaping; the fixture's keys hold none, and the assertion is what
            // keeps the label honest rather than letting an escape hide inside an envelope term.
            assert_eq!(
                klen(block_key) - block_key.len(),
                2,
                "[CLAUSE map-key-quotes-are-two] the written block key `{block_key}` renders {} B \
                 wider than its characters, so it carries escaping and this term is not quotes",
                klen(block_key) - block_key.len()
            );
            tally.add("block/map_key_quotes", klen(block_key) - block_key.len(), 0);
            tally.add("block/map_key_colon", 1, 0);
            tally.add("block/map_entry_tail", 1, 0);

            let slots = split_written_key(block_key);
            tally.add("block/map_key/kind", slots.kind.len(), 0);
            tally.add("block/map_key/object_key", slots.object_key.len(), 0);
            tally.add("block/map_key/element_name_slot", slots.element_name.len(), 0);
            tally.add("block/map_key/block_slab_id", slots.block_slab_id.len(), 0);
            tally.add("block/map_key/offset", slots.offset.len(), 0);
            tally.add("block/map_key/length", slots.length.len(), 0);
            tally.add("block/map_key/block_id", slots.block_id.len(), 0);
            tally.add("block/map_key/generation", slots.generation.len(), 0);
            // SEVEN SEPARATORS, AND ONE OF THEM DELIMITS A SLOT THAT IS ALWAYS EMPTY. Charged
            // apart from the other six because what it is worth to remove is a different number.
            tally.add("block/map_key/separators", 6, 0);
            tally.add("block/map_key/empty_slot_separator", 1, 0);

            let entry = entry_value.as_object().expect("a block entry writes an object");
            tally.add("entry/open_brace", 1, 0);
            tally.add("entry/field_tails", entry.len(), 0);
            for (field, value) in entry.iter() {
                match field.as_str() {
                    // NO `object_key` AND NO `model_id` ARMS. They are the key's own second and
                    // first slots, the decoder reads them back out of it, and the entry writes
                    // neither -- so an entry carrying one lands in the `no-unclassified` panic
                    // below, which is the tripwire that says the field came back.
                    "dirty" => {
                        tally.add("entry/dirty", klen(field) + 1 + jlen(value), klen(field) + 1)
                    }
                    "deleted" => {
                        tally.add("entry/deleted", klen(field) + 1 + jlen(value), klen(field) + 1)
                    }
                    "address" => {
                        tally.add(
                            "entry/address/field_name",
                            klen(field) + 1,
                            klen(field) + 1,
                        );
                        let address =
                            value.as_object().expect("a stored address writes an object");
                        tally.add("entry/address/open_brace", 1, 0);
                        tally.add("entry/address/field_tails", address.len(), 0);
                        for (slot, slot_value) in address.iter() {
                            let label = address_field_label(slot);
                            tally.add(
                                label,
                                klen(slot) + 1 + jlen(slot_value),
                                klen(slot) + 1,
                            );
                            if slot == "oi" && slot_value.is_null() {
                                nil_object_id_slots += 1;
                            }
                        }
                    }
                    other => panic!(
                        "[CLAUSE no-unclassified] a block entry writes the key `{other}`, which \
                         this decomposition does not name"
                    ),
                }
            }

            // ---- THE RECONSTRUCTION, AND HALF OF IT IS CLOSED BECAUSE THE PROPOSAL LANDED ----
            //
            // THIS CLAUSE WAS `key-restates-the-entry` AND IT HAS INVERTED. It rebuilt the whole
            // block key from the entry's own written `object_key`, `model_id` and `address`, and
            // asserted the result was the key the entry is filed under -- which was the evidence
            // that the key held nothing the entry did not, so calling it redundancy was fair. The
            // entry writes neither name now, so that comparison has ONE SOURCE on two of its
            // terms and would be a renderer compared with itself. It is RETIRED rather than
            // weakened: a comparison that cannot disagree is worse than no comparison, because its
            // name goes on claiming the stronger thing.
            //
            // WHAT SURVIVES IS THE OTHER DIRECTION, WHICH IS WHERE THE REMAINING DUPLICATION IS.
            // The entry's `address` still restates five of the key's slots, so the address is
            // decoded back out of the written value through its production `Deserialize` -- which
            // is what a load has in hand -- and compared against the five decimals in the key,
            // read by THIS MODULE'S splitter and not by the production parse.
            let decoded: crate::ElementEntry = serde_json::from_value(
                entry
                    .get("address")
                    .expect("a block entry writes `address`")
                    .clone(),
            )
            .expect("a written address decodes through its own production impl");
            assert_eq!(
                (
                    slots.block_slab_id.as_str(),
                    slots.offset.as_str(),
                    slots.length.as_str(),
                    slots.block_id.as_str(),
                    slots.generation.as_str(),
                ),
                (
                    decoded.block_slab_id().to_string().as_str(),
                    decoded.offset().to_string().as_str(),
                    decoded.length().to_string().as_str(),
                    decoded.block_id().unwrap_or_default().to_string().as_str(),
                    decoded.generation().unwrap_or_default().to_string().as_str(),
                ),
                "[CLAUSE address-restates-the-key] the five decimals in the block key {block_key:?} \
                 are not what the entry's own written address spells, so the address is not a \
                 restatement of them and classing it redundancy would be wrong"
            );
            keys_reconstructed += 1;

            // AND THE OBJECT ID THE NODE FILES THIS BLOCK'S OBJECT UNDER, FROM THE KEY'S OWN TWO
            // NAME SLOTS -- which is where those two terms live now, and the reason this arm still
            // has content: the ids in `node/object_index` are derived from a kind and an object key
            // that the entry no longer carries, so the derivation reads the key.
            //
            // A LIVE block only: a removal's id goes to `deleted_object_index`, and this fixture
            // performs none -- which `optional-stays-absent` pins.
            if !entry
                .get("deleted")
                .expect("a block entry writes `deleted`")
                .as_bool()
                .expect("`deleted` is written as a boolean")
            {
                derived_object_ids.insert(stable_object_id_from_the_written_terms(
                    SHARD,
                    &slots.kind,
                    &slots.object_key,
                ));
            }
        }

        if derived_object_ids == written_object_ids {
            buckets_whose_object_index_is_derivable += 1;
        }
    }

    assert_eq!(
        blocks_seen, reading.blocks,
        "[CLAUSE part-sum] the walk saw {blocks_seen} written block(s) against {} resident",
        reading.blocks
    );

    Walked {
        tally,
        block_subtree_bytes,
        keys_reconstructed,
        slots_reconstructed,
        buckets_whose_object_index_is_derivable,
        nil_object_id_slots,
    }
}

/// Print one tally as a table, and assert every declared term is non-zero (or exactly zero where
/// it is structurally empty).
fn report(reading: &Reading, walked: &Walked) {
    let tally = &walked.tally;
    let whole = reading.slot_index_entry_bytes();
    let per = |bytes: usize| bytes as f64 / reading.objects as f64;

    println!();
    println!(
        "================ `slot_index` TERM BY TERM, {} OBJECTS IN {} BUCKETS ON 0..{} \
         ({} KEYS, WIDTH {}) ================",
        reading.objects,
        reading.buckets,
        SHIPPED_END_BUCKET,
        reading.shape.label(),
        reading.width
    );
    println!(
        "  {:<38} {:>12} {:>10} {:>11} {:>12} {:>12} {:>8}",
        "term", "bytes", "instances", "B/object", "% slot_index", "scale", "nature"
    );
    let mut ordered: Vec<(&'static str, Row)> =
        tally.rows.iter().map(|entry| (*entry.0, *entry.1)).collect();
    ordered.sort_by(|left, right| right.1.bytes.cmp(&left.1.bytes).then(left.0.cmp(right.0)));
    for (label, row) in ordered.iter() {
        let (scale, nature, _) = declared(label);
        println!(
            "  {:<38} {:>12} {:>10} {:>11.3} {:>11.2}% {:>12} {:>8}",
            label,
            row.bytes,
            row.instances,
            per(row.bytes),
            100.0 * row.bytes as f64 / whole as f64,
            scale.label(),
            nature.label()
        );
    }
    println!(
        "  {:<38} {:>12} {:>10} {:>11.3} {:>11.2}%",
        "TOTAL",
        tally.total(),
        "",
        per(tally.total()),
        100.0 * tally.total() as f64 / whole as f64
    );

    println!();
    println!("  BY SCALE");
    for scale in [Scale::PerBlock, Scale::PerBucket, Scale::PerShard] {
        let bytes = tally.at_scale(scale);
        println!(
            "    {:<12} {:>12} B  {:>9.3} B/object  {:>6.2}%",
            scale.label(),
            bytes,
            per(bytes),
            100.0 * bytes as f64 / whole as f64
        );
    }
    println!("  BY NATURE");
    for nature in [Nature::Payload, Nature::Identity, Nature::Envelope, Nature::Redundancy] {
        let bytes = tally.of_nature(nature);
        println!(
            "    {:<12} {:>12} B  {:>9.3} B/object  {:>6.2}%",
            nature.label(),
            bytes,
            per(bytes),
            100.0 * bytes as f64 / whole as f64
        );
    }
    let name_tax: usize = tally.rows.values().map(|row| row.name_bytes).sum();
    println!(
        "  JSON FIELD NAMES, a cross-cut and not a term: {name_tax} B = {:.3} B/object = {:.2}% \
         -- what a NAMED encoding spends on keys. The served index is msgpack `with_struct_map` \
         for a stated reason: the positional form mis-reads a struct that skipped an absent \
         optional, so this is a priced DECLINE and not a finding.",
        per(name_tax),
        100.0 * name_tax as f64 / whole as f64
    );
}

// =================================================================================================
// THE COUNTERFACTUAL SURFACES
// =================================================================================================

/// The zstd level the codec-1 counterfactual is encoded at. The shipped container is written at a
/// different, lower level, so any comparison between the two arms is made at THIS level.
const COUNTERFACTUAL_ZSTD_LEVEL: i32 = 3;

/// The container `TSIDX\x01` codec 1 writes: the magic, the codec id, and a zstd-3 frame over the
/// struct's JSON.
///
/// THIS WAS A PRODUCTION CONTAINER ARM OF THIS STORE AND NOT A SURFACE INVENTED HERE.
/// The retired `engine::wrap_index_json` wrote exactly this whenever the codec was not the binary
/// one; no reader takes it any more. It is used for every counterfactual below for one
/// reason: a doctored stream has to be RE-ENCODED, and the only re-encoding this module can take
/// that is byte-for-byte what production writes is the JSON one. A msgpack payload rebuilt from a
/// `serde_json::Value` is NOT that -- measured: it differs from the production payload at byte 4,
/// because a `Value` writes its keys sorted while the struct writes them in declaration order, and
/// the reordering alone moves the compressed size by 5%. So the counterfactual is taken on the
/// container arm it can be taken on exactly, and
/// [`what_removing_a_redundant_slot_index_term_would_cost_the_shipped_container`] asserts how far
/// the two container arms are apart before quoting a price from either.
fn json_container_bytes(value: &serde_json::Value) -> usize {
    const MAGIC: &[u8] = b"TSIDX\x01";
    const CODEC_BYTE: usize = 1;
    const ZSTD_LEVEL: i32 = COUNTERFACTUAL_ZSTD_LEVEL;
    let json = serde_json::to_vec(value).expect("the doctored index serializes");
    let payload =
        zstd::stream::encode_all(json.as_slice(), ZSTD_LEVEL).expect("the payload compresses");
    MAGIC.len() + CODEC_BYTE + payload.len()
}

/// The removals this module prices, each one a term the decomposition classified as redundancy.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Candidate {
    /// Nothing is changed. The CONTROL: it must reproduce the undoctored stream byte for byte, or
    /// every price below is a price of the doctoring machinery rather than of a removal.
    Control,
    /// The block index is keyed by the handle the LIVE map already keys it by, rendered as a
    /// decimal, in place of the composite.
    BlockKeyBecomesTheHandle,
    /// The composite loses the slot that is always empty, and the separator that delimits it.
    BlockKeyDropsTheEmptySlot,
    /// The entry loses `address`, whose five values its own map key spells.
    ///
    /// Priced and BLOCKED, and the reason is not a scope decision. The five VALUES are in the key;
    /// the two PRESENCE bits beside them are not. `block_index_written_key` renders
    /// `block_id().unwrap_or_default()`, and `ElementEntry::block_id()` is `None` EXACTLY while a
    /// block is log-resident -- so a staged block and the first block of an object in a slab render
    /// ONE key and differ in `log_backed()`, which has production readers.
    /// `the_key_a_block_is_filed_under_inverts_exactly::the_presence_bits_of_an_address_are_not_in_the_key_it_renders`
    /// builds both and asserts the keys identical. Trimming the address slot-wise instead is
    /// blocked independently: `BlockAddressWire` is shared with the index log, which packs it
    /// POSITIONALLY.
    EntryDropsAddress,
    /// The stored address loses its `oi` slot, which the writer fills from a literal `None`.
    ///
    /// Priced and DECLINED, with the reason in the source rather than in this comment: the index
    /// log packs the same struct POSITIONALLY, so a slot skipped here shortens that array and
    /// shifts every slot after it. Pricing a decline is what makes it a decision.
    AddressDropsTheAlwaysNilSlot,
}

impl Candidate {
    fn label(self) -> &'static str {
        match self {
            Candidate::Control => "control: nothing removed",
            Candidate::BlockKeyBecomesTheHandle => "block key -> the live map's handle",
            Candidate::BlockKeyDropsTheEmptySlot => "block key -> drop the always-empty slot",
            Candidate::EntryDropsAddress => "entry -> drop `address` (BLOCKED)",
            Candidate::AddressDropsTheAlwaysNilSlot => "address -> drop the always-nil `oi` slot",
        }
    }
}

/// `slot_index` as it would be written with one term removed.
///
/// A BYTE-WEIGHT COUNTERFACTUAL, AND THAT IS ALL IT CLAIMS TO BE. It says what the artefact would
/// weigh, not that the result loads -- except for the one candidate whose loadability is MEASURED,
/// by [`the_page_keys_characters_are_not_read_back_by_the_decoder`], which feeds the doctored bytes
/// to the production decoder.
fn doctor(reading: &Reading, candidate: Candidate) -> serde_json::Value {
    let mut value = reading.value.clone();
    {
        let bucket_map = value
            .get_mut("slot_index")
            .expect("slot_index")
            .get_mut("bucket_map")
            .expect("bucket_map")
            .as_object_mut()
            .expect("an object");
        for node in bucket_map.values_mut() {
            let block_index = node
                .get("block_index")
                .expect("block_index")
                .as_object()
                .expect("an object")
                .clone();
            let mut replacement = serde_json::Map::with_capacity(block_index.len());
            for (block_key, entry_value) in block_index.iter() {
                let mut entry = entry_value.clone();
                let fields = entry.as_object_mut().expect("a block entry is an object");
                let new_key = match candidate {
                    Candidate::Control
                    | Candidate::EntryDropsAddress
                    | Candidate::AddressDropsTheAlwaysNilSlot => block_key.clone(),
                    Candidate::BlockKeyBecomesTheHandle => reading
                        .handles_by_written_key
                        .get(block_key)
                        .unwrap_or_else(|| {
                            panic!(
                                "[CLAUSE join-total] the written key `{block_key}` has no handle \
                                 beside it, so this counterfactual cannot be priced"
                            )
                        })
                        .to_string(),
                    Candidate::BlockKeyDropsTheEmptySlot => {
                        let slots = split_written_key(block_key);
                        assert!(
                            slots.element_name.is_empty(),
                            "[CLAUSE empty-slot-is-empty] the element name slot of `{block_key}` holds \
                             `{}`, so dropping it would drop a term rather than a hole",
                            slots.element_name
                        );
                        format!(
                            "{}:{}:{}:{}:{}:{}:{}",
                            slots.kind,
                            slots.object_key,
                            slots.block_slab_id,
                            slots.offset,
                            slots.length,
                            slots.block_id,
                            slots.generation
                        )
                    }
                };
                match candidate {
                    Candidate::EntryDropsAddress => {
                        fields.remove("address").expect("address was written");
                    }
                    Candidate::AddressDropsTheAlwaysNilSlot => {
                        let address = fields
                            .get_mut("address")
                            .expect("address was written")
                            .as_object_mut()
                            .expect("an object");
                        let was = address.remove("oi").expect("the `oi` slot was written");
                        assert!(
                            was.is_null(),
                            "[CLAUSE empty-slot-is-empty] the `oi` slot of a block in this fixture \
                             holds `{was}`, so dropping it would drop a value rather than a hole"
                        );
                    }
                    Candidate::Control
                    | Candidate::BlockKeyBecomesTheHandle
                    | Candidate::BlockKeyDropsTheEmptySlot => {}
                }
                assert!(
                    replacement.insert(new_key.clone(), entry).is_none(),
                    "[CLAUSE doctoring-is-one-to-one] the doctored block index files two entries \
                     under `{new_key}`, so this candidate loses a block rather than bytes"
                );
            }
            *node.get_mut("block_index").expect("block_index") =
                serde_json::Value::Object(replacement);
        }
    }
    value
}

/// The bytes the `slot_index` entry of a (possibly doctored) shard value occupies.
fn slot_index_entry_bytes_of(value: &serde_json::Value) -> usize {
    let entry = value
        .as_object()
        .expect("a shard value is an object")
        .get("slot_index")
        .expect("slot_index");
    klen("slot_index") + 1 + jlen(entry)
}

// =================================================================================================

/// THE TERM TABLE IS WELL FORMED BEFORE ANY FIXTURE RUNS.
///
/// One conclusion: the vocabulary every byte below is charged against has no duplicate label, and
/// `Redundancy` is assigned exactly where a reconstructor is named. A class whose membership is a
/// matter of prose is a class that drifts, and the cost of finding that out is one run.
#[test]
fn the_slot_index_term_table_is_well_formed() {
    let mut seen: BTreeMap<&str, usize> = BTreeMap::new();
    for (label, ..) in TERMS.iter() {
        *seen.entry(label).or_default() += 1;
    }
    let duplicates: Vec<&&str> = seen
        .iter()
        .filter(|(_, count)| **count > 1)
        .map(|(label, _)| label)
        .collect();
    assert!(
        duplicates.is_empty(),
        "[CLAUSE table-unique] these labels are declared more than once: {duplicates:?} -- a \
         repeated label silently merges two terms and the sum still balances"
    );
    for (label, _, nature, reconstructor) in TERMS.iter() {
        match nature {
            Nature::Redundancy => assert!(
                !reconstructor.is_empty(),
                "[CLAUSE redundancy-names-its-source] `{label}` is classed as redundancy and names \
                 nothing that reconstructs it, so the class is an opinion"
            ),
            _ => assert!(
                reconstructor.is_empty(),
                "[CLAUSE redundancy-names-its-source] `{label}` is classed `{}` and names \
                 `{reconstructor}` as reconstructing it -- a term with a reconstructor belongs in \
                 the redundancy class or the class is wrong",
                nature.label()
            ),
        }
    }
    assert_eq!(
        declared(STRUCTURALLY_EMPTY).0,
        Scale::PerBlock,
        "[CLAUSE table-unique] the structurally empty term must be a per-block one, or the \
         exemption below exempts the wrong thing"
    );
    println!();
    println!(
        "  {} term(s) declared, {} of them redundancy with a named reconstructor",
        TERMS.len(),
        TERMS
            .iter()
            .filter(|(_, _, nature, _)| *nature == Nature::Redundancy)
            .count()
    );
}

// =================================================================================================

/// WHAT `slot_index` IS MADE OF ON THE SHIPPED ROUTING RANGE, TERM BY TERM.
///
/// One conclusion: the full partition of the `slot_index` entry at the amortised regime, every term
/// named, non-zero, classed by a measured scale, and summing to the whole by two independent
/// identities.
///
/// THE ASSERTION ORDER IS LOAD-BEARING. A plant stops at the first failing assertion, so the
/// fixture-regime clauses come first: a corpus that did not land and a fixture that never reached
/// the amortised regime are refused BEFORE any byte is read as a finding. Each message carries a
/// `[CLAUSE <name>]` tag so a plant's verdict comes from the panic text.
#[test]
fn what_the_slot_index_is_made_of_on_the_shipped_routing_range() {
    let reading = reading_on(
        HEADLINE_KEYS,
        PUBLISHED_WIDTH,
        KeyShape::Padded,
        SHIPPED_END_BUCKET,
    );

    // ---- FIXTURE REGIME FIRST ----
    assert!(
        reading.buckets < reading.objects,
        "[CLAUSE amortised-regime] the fixture put {} object(s) in {} bucket(s), so no bucket \
         holds more than one and the per-bucket terms amortise over nothing -- this is the \
         unbounded regime wearing the shipped range's name",
        reading.objects,
        reading.buckets
    );
    let occupancy = reading.objects as f64 / reading.buckets as f64;
    assert!(
        occupancy > 4.0,
        "[CLAUSE amortised-regime] {occupancy:.2} object(s) per bucket is not the regime the \
         published 226.35 B/object was taken in (7.81), so the per-bucket terms below amortise \
         over the wrong denominator"
    );
    assert_eq!(
        reading.blocks, reading.objects,
        "[CLAUSE one-block-an-object] the fixture holds {} block(s) for {} object(s), so a per-BLOCK \
         term and a per-OBJECT term are different quantities here and every B/object figure below \
         would silently be a B/block figure",
        reading.blocks, reading.objects
    );

    let walked = walk(&reading);
    let tally = &walked.tally;
    let whole = reading.slot_index_entry_bytes();

    // ---- IDENTITY ONE: THE WHOLE ----
    assert_eq!(
        tally.total(),
        whole,
        "[CLAUSE part-sum-whole] the {} declared term(s) charge {} B against a {whole}-byte \
         `slot_index` entry, so some bytes are unattributed -- and an \"everything else\" column is \
         exactly what this identity exists instead of",
        tally.rows.len(),
        tally.total()
    );

    // ---- IDENTITY TWO: THE BLOCK SUBTREE, MEASURED SEPARATELY ----
    //
    // THIS IS THE ONE THAT CATCHES A TERM CHARGED AT THE WRONG LEVEL. `bucket_map` is bucket-keyed
    // and the `block_index` inside it is block-keyed at 7.81 entries a bucket, so a term moved
    // between those two levels is wrong by that factor and the whole still balances.
    let block_level: usize = tally
        .rows
        .iter()
        .filter(|entry| {
            let label: &str = entry.0;
            label.starts_with("block/")
                || label.starts_with("entry/")
                || label == "block_index/open_brace"
        })
        .map(|entry| entry.1.bytes)
        .sum();
    assert_eq!(
        block_level, walked.block_subtree_bytes,
        "[CLAUSE part-sum-block-subtree] the block-level terms charge {block_level} B against {} B of \
         written block index, so a term is charged at the bucket level that belongs at the block \
         level or the reverse -- the error the bucket-keyed NAME of this structure invites",
        walked.block_subtree_bytes
    );

    // ---- EVERY DECLARED TERM WAS CHARGED, AND EVERY CHARGED TERM IS NON-ZERO ----
    //
    // `node/tombstone_elements` is the one optional key: the encoder writes it only for a bucket
    // that has had a removal, and this fixture performs none. It is named rather than tolerated,
    // and its ABSENCE is asserted -- a term that quietly appeared would otherwise be absorbed.
    const OPTIONAL: &[&str] = &["node/tombstone_elements"];
    for (label, scale, ..) in TERMS.iter() {
        let row = tally.rows.get(label).copied().unwrap_or_default();
        if OPTIONAL.contains(label) {
            assert_eq!(
                row.instances, 0,
                "[CLAUSE optional-stays-absent] `{label}` was charged {} time(s) and this fixture \
                 performs no removal, so the fixture is not the one these figures describe",
                row.instances
            );
            continue;
        }
        assert!(
            row.instances > 0,
            "[CLAUSE every-term-charged] `{label}` is declared and was never charged, so either \
             the encoder stopped writing it or this walk stopped finding it, and the partition \
             above is of a different index than the table describes"
        );
        if *label == STRUCTURALLY_EMPTY {
            assert_eq!(
                row.bytes, 0,
                "[CLAUSE structurally-empty] `{label}` holds {} B; it is the always-absent \
                 element name the key composer passes as a literal `None`, and content there means \
                 the composite now names something",
                row.bytes
            );
            continue;
        }
        assert!(
            row.bytes > 0,
            "[CLAUSE every-term-nonzero] `{label}` is charged {} instance(s) and 0 B, so it is a \
             zero wearing a name and its bytes went into whichever term was charged next",
            row.instances
        );
        let _ = scale;
    }

    // ---- THE TWO RECONSTRUCTIONS, COUNTED ----
    assert_eq!(
        walked.keys_reconstructed, reading.blocks,
        "[CLAUSE address-restates-the-key] {} of {} block(s) write an address whose five values are \
         exactly the five decimals in the key they are filed under",
        walked.keys_reconstructed, reading.blocks
    );
    assert_eq!(
        walked.slots_reconstructed, reading.buckets,
        "[CLAUSE routing-slot-restates-the-map-key] {} of {} bucket(s) restate their map key in \
         `routing_slot`",
        walked.slots_reconstructed, reading.buckets
    );
    // THE SECOND-LARGEST TERM, AND IT IS NOT CLASSED BY ITS NAME EITHER. `node/object_index` holds
    // the ids of the objects a bucket carries, and those ids are a pure function of the shard, the
    // kind and the object key -- all three of which the block entries in the SAME BUCKET write. So
    // the question is answerable by derivation, and it is answered on every bucket rather than
    // argued from the shape.
    assert_eq!(
        walked.buckets_whose_object_index_is_derivable, reading.buckets,
        "[CLAUSE object-index-restates-the-blocks] {} of {} bucket(s) write an `object_index` that \
         is exactly the set of ids derivable from the kinds and object keys of their own block \
         entries -- a bucket that writes an id no block beside it accounts for carries something \
         the blocks do not, and calling this term redundancy would be wrong",
        walked.buckets_whose_object_index_is_derivable, reading.buckets
    );

    report(&reading, &walked);

    // ---- THE TWO COPIES OF EACH PER-BLOCK FACT, AND EXACTLY ONE OF THEM IS NEEDED ----
    //
    // The key side and the entry side state the same three facts -- the object, the kind and the
    // address -- and the reconstruction above was asserted in the direction that matters: the key
    // is rebuildable from the entry. So a block can be written with the key or with the fields, and
    // the two sides are NOT the same price, which is the whole point of pricing them apart.
    let key_side = tally.sum_of(BLOCK_KEY_TERMS);
    let entry_side = tally.sum_of(ENTRY_RESTATED_TERMS);
    let key_address = tally.sum_of(KEY_ADDRESS_TERMS);
    let entry_address = tally.sum_of(ENTRY_ADDRESS_TERMS);
    println!();
    println!("================ THE SAME THREE FACTS, WRITTEN TWICE ================");
    println!(
        "  the composite MAP KEY        {key_side:>10} B = {:>8.3} B/object = {:>5.2}% of \
         `slot_index`",
        key_side as f64 / reading.objects as f64,
        100.0 * key_side as f64 / whole as f64
    );
    println!(
        "  the ENTRY's three fields     {entry_side:>10} B = {:>8.3} B/object = {:>5.2}% of \
         `slot_index`",
        entry_side as f64 / reading.objects as f64,
        100.0 * entry_side as f64 / whole as f64
    );
    println!(
        "  together                     {:>10} B = {:>8.3} B/object = {:>5.2}% of `slot_index`",
        key_side + entry_side,
        (key_side + entry_side) as f64 / reading.objects as f64,
        100.0 * (key_side + entry_side) as f64 / whole as f64
    );
    assert!(
        key_side > 0 && entry_side > 0,
        "[CLAUSE two-copies] one of the two sides is 0 B, so there is only one copy and nothing \
         here is redundancy"
    );
    println!(
        "  AND THE FIVE ADDRESS VALUES ARE NOT THE SAME PRICE ON THE TWO SIDES. As decimals inside \
         the key they are {key_address} B = {:.3} B/object; as the named `address` object beside it \
         they are {entry_address} B = {:.3} B/object -- {:.2}x, and the difference is field names, \
         braces, separators and a nil slot rather than any value.",
        key_address as f64 / reading.objects as f64,
        entry_address as f64 / reading.objects as f64,
        entry_address as f64 / key_address as f64
    );
    assert!(
        entry_address > key_address,
        "[CLAUSE the-named-address-costs-more] the named `address` object is {entry_address} B \
         against {key_address} B of decimals in the key, so the direction this arm reports is wrong"
    );

    // ---- A SLOT THE WRITER FILLS WITH A LITERAL `None`, ON EVERY BLOCK ----
    assert_eq!(
        walked.nil_object_id_slots, reading.blocks,
        "[CLAUSE the-nil-slot-is-always-nil] {} of {} stored address(es) write `oi` as null; \
         `impl From<ElementEntry> for BlockAddressWire` fills it from a LITERAL `None`, so a block \
         carrying a value there means that literal has stopped being one and this term is no \
         longer a hole",
        walked.nil_object_id_slots, reading.blocks
    );
    println!(
        "  THE `oi` SLOT IS NULL ON ALL {} BLOCKS and costs {:.3} B/object. The writer fills it \
         from a literal `None` -- the type it converts from has no such field -- and the reader \
         consumes it only as the right-hand side of `block_id.or(object_id)`. It is not skipped \
         for a reason the source states: the index log packs this struct POSITIONALLY, so a \
         `skip_serializing_if` here shortens the array and shifts every slot after it.",
        walked.nil_object_id_slots,
        tally.bytes_of("entry/address/oi") as f64 / reading.objects as f64
    );

    println!();
    println!("================ THE ANSWER AT {} OBJECTS ================", reading.objects);
    println!(
        "  `slot_index` is {whole} B = {:.2} B/object, against json_stream {:.2} B/object in all \
         ({:.2}%).",
        whole as f64 / reading.objects as f64,
        reading.json_len as f64 / reading.objects as f64,
        100.0 * whole as f64 / reading.json_len as f64
    );
    println!(
        "  {} object(s) in {} bucket(s) = {occupancy:.2} per bucket; {} block(s), one an object.",
        reading.objects, reading.buckets, reading.blocks
    );
    println!(
        "  THE BLOCK ENTRY'S MAP KEY is {:.3} B/object of it, and every character of it was rebuilt \
         from the entry it is filed against, on all {} blocks.",
        (tally.bytes_of("block/map_key_quotes")
            + tally.bytes_of("block/map_key/kind")
            + tally.bytes_of("block/map_key/object_key")
            + tally.bytes_of("block/map_key/element_name_slot")
            + tally.bytes_of("block/map_key/block_slab_id")
            + tally.bytes_of("block/map_key/offset")
            + tally.bytes_of("block/map_key/length")
            + tally.bytes_of("block/map_key/block_id")
            + tally.bytes_of("block/map_key/generation")
            + tally.bytes_of("block/map_key/separators")
            + tally.bytes_of("block/map_key/empty_slot_separator")) as f64
            / reading.objects as f64,
        reading.blocks
    );
    println!(
        "  msgpack_payload {:.2} B/object and shipped container {:.2} B/object, NEITHER of which \
         names a field: the first is not the stream this partition is taken on and the second is a \
         zstd frame.",
        reading.msgpack_len as f64 / reading.objects as f64,
        reading.container_len as f64 / reading.objects as f64
    );
    println!();
}

// =================================================================================================

/// HOW EACH TERM OF `slot_index` SCALES WITH THE STORE, AND WHETHER ITS DECLARED CLASS IS TRUE.
///
/// One conclusion: the slope of every term over a swept store, with each term's DECLARED scale
/// checked against its MEASURED instance count at every size.
///
/// THIS IS WHERE THE CLASSIFICATION IS EARNED. A name-based reading of `slot_index/bucket_map` says
/// bucket-keyed and is wrong by the bucket occupancy for everything inside its `block_index`. So no
/// term is classed by its name: a term declared per-block whose instance count is not EXACTLY the
/// block count fails here, and so does a per-bucket term that is not exactly the bucket count and a
/// per-shard term that is not exactly one. An earlier probe on this structure reported 3 -> 1 -> 0
/// copies per object as the store grew, from a ceiling that did not move with the corpus; an
/// identity asserted at three sizes is what refuses that shape of result.
#[test]
fn how_each_term_of_the_slot_index_scales_with_the_store() {
    let readings: Vec<Reading> = SIZES
        .into_iter()
        .map(|keys| reading_on(keys, PUBLISHED_WIDTH, KeyShape::Padded, SHIPPED_END_BUCKET))
        .collect();
    let walks: Vec<Walked> = readings.iter().map(walk).collect();

    println!();
    println!(
        "================ THE STORE SWEEP ON 0..{SHIPPED_END_BUCKET}, {PUBLISHED_WIDTH}-BYTE KEYS \
         ================"
    );
    println!(
        "  {:>8} {:>9} {:>8} {:>12} {:>14} {:>16} {:>12}",
        "objects", "buckets", "obj/bkt", "blocks", "slot_index B", "B/object", "json B/object"
    );
    for reading in readings.iter() {
        println!(
            "  {:>8} {:>9} {:>8.2} {:>12} {:>14} {:>16.2} {:>13.2}",
            reading.objects,
            reading.buckets,
            reading.objects as f64 / reading.buckets as f64,
            reading.blocks,
            reading.slot_index_entry_bytes(),
            reading.slot_index_entry_bytes() as f64 / reading.objects as f64,
            reading.json_len as f64 / reading.objects as f64
        );
    }

    // ---- FIXTURE REGIME, AT EVERY POINT ----
    for reading in readings.iter() {
        assert_eq!(
            reading.blocks, reading.objects,
            "[CLAUSE one-block-an-object] {} object(s) hold {} block(s)",
            reading.objects, reading.blocks
        );
    }
    let large = readings.last().expect("a largest reading");
    assert!(
        large.objects as f64 / large.buckets as f64 > 4.0,
        "[CLAUSE amortised-regime] the largest point is {:.2} object(s) per bucket",
        large.objects as f64 / large.buckets as f64
    );

    // ---- THE DECLARED SCALE AGAINST THE MEASURED INSTANCE COUNT, AT EVERY SIZE ----
    for (reading, walked) in readings.iter().zip(walks.iter()) {
        for (label, row) in walked.tally.rows.iter() {
            let (scale, ..) = declared(label);
            let expected = match scale {
                Scale::PerBlock => reading.blocks,
                Scale::PerBucket => reading.buckets,
                Scale::PerShard => 1,
            };
            assert_eq!(
                row.instances, expected,
                "[CLAUSE scale-is-measured] `{label}` is declared {} and was charged {} \
                 instance(s) at {} object(s) in {} bucket(s), where that class means {expected} -- \
                 so the class was read off the term's NAME and not off the bytes",
                scale.label(),
                row.instances,
                reading.objects,
                reading.buckets
            );
        }
    }

    // ---- THE PER-TERM SLOPE ----
    let small = &readings[0];
    let small_walk = &walks[0];
    let large_walk = walks.last().expect("a largest walk");
    let span = (large.objects - small.objects) as f64;
    println!();
    println!(
        "================ THE SLOPE OF EACH TERM OVER {} -> {} OBJECTS (json_stream) ================",
        small.objects, large.objects
    );
    println!(
        "  {:<38} {:>13} {:>13} {:>12} {:>12} {:>12}",
        "term", "B at small", "B at large", "slope B/obj", "constant B", "scale"
    );
    let mut labels: Vec<&'static str> = large_walk.tally.rows.keys().copied().collect();
    let slope_of = |label: &str| -> f64 {
        let at_small = small_walk.tally.bytes_of(label) as f64;
        let at_large = large_walk.tally.bytes_of(label) as f64;
        (at_large - at_small) / span
    };
    labels.sort_by(|left, right| {
        slope_of(right)
            .partial_cmp(&slope_of(left))
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(left.cmp(right))
    });
    let mut slope_total = 0.0f64;
    let mut constant_total = 0.0f64;
    for label in labels.iter() {
        let at_small = small_walk.tally.bytes_of(label) as f64;
        let at_large = large_walk.tally.bytes_of(label) as f64;
        let slope = (at_large - at_small) / span;
        let constant = at_small - slope * small.objects as f64;
        slope_total += slope;
        constant_total += constant;
        let (scale, ..) = declared(label);
        println!(
            "  {:<38} {:>13.0} {:>13.0} {:>12.3} {:>12.0} {:>12}",
            label,
            at_small,
            at_large,
            slope,
            constant,
            scale.label()
        );
    }
    println!(
        "  {:<38} {:>13} {:>13} {:>12.3} {:>12.0}",
        "TOTAL", "", "", slope_total, constant_total
    );

    // ---- THE SLOPE BY SCALE, WHICH IS WHAT THE THREE CLASSES BUY ----
    println!();
    println!("================ THE SLOPE BY SCALE ================");
    for scale in [Scale::PerBlock, Scale::PerBucket, Scale::PerShard] {
        let at_small = small_walk.tally.at_scale(scale) as f64;
        let at_large = large_walk.tally.at_scale(scale) as f64;
        let slope = (at_large - at_small) / span;
        println!(
            "  {:<12} {:>10.0} B -> {:>10.0} B   slope {:>8.3} B/object   {:>8.3} -> {:>8.3} \
             B/object as written",
            scale.label(),
            at_small,
            at_large,
            slope,
            at_small / small.objects as f64,
            at_large / large.objects as f64
        );
    }
    println!(
        "  THE MIDDLE CLASS IS WHY THERE ARE THREE. The bucket count saturates on this range -- {} \
         bucket(s) at {} objects and {} at {} -- so the per-bucket terms grow and then stop, and \
         per object they fall without ever being constant. A \"grows / bounded\" taxonomy has \
         nowhere to put that, and it is where the amortisation this range exists for happens.",
        small.buckets, small.objects, large.buckets, large.objects
    );

    // ---- `slot_index` IS NOT A LINE ON THIS RANGE, AND EXACTLY ONE CLASS IS WHY ----
    //
    // THE PUBLISHED 226.35 B/object IS A DIVISION AT THE TOP OF THIS SWEEP, NOT A SLOPE, and on
    // this range those are different quantities: the bucket count SATURATES, so the per-bucket
    // class contributes 212 B/object at 500 objects and 49 at 8,000. Quoting a slope and a
    // division under one name is how a figure becomes fiction, so both are measured here, each is
    // named, and the clauses below say which one the decomposition decomposes.
    let middle = &readings[1];
    let middle_walk = &walks[1];
    let half = |low: &Reading, high: &Reading| -> f64 {
        (high.slot_index_entry_bytes() as f64 - low.slot_index_entry_bytes() as f64)
            / (high.objects - low.objects) as f64
    };
    let half_at_scale = |low: (&Reading, &Walked), high: (&Reading, &Walked), scale: Scale| -> f64 {
        (high.1.tally.at_scale(scale) as f64 - low.1.tally.at_scale(scale) as f64)
            / (high.0.objects - low.0.objects) as f64
    };
    let lower = half(small, middle);
    let upper = half(middle, large);
    let division = large.slot_index_entry_bytes() as f64 / large.objects as f64;

    println!();
    println!("================ A SLOPE AND A DIVISION ARE NOT THE SAME NUMBER HERE ================");
    println!(
        "  whole-sweep slope {slope_total:.2} B/object; lower half ({} -> {}) {lower:.2}; upper \
         half ({} -> {}) {upper:.2}; DIVISION at {} objects {division:.2} B/object.",
        small.objects, middle.objects, middle.objects, large.objects, large.objects
    );
    println!(
        "  {:<12} {:>14} {:>14} {:>14}",
        "scale", "lower half", "upper half", "division@top"
    );
    for scale in [Scale::PerBlock, Scale::PerBucket, Scale::PerShard] {
        println!(
            "  {:<12} {:>14.3} {:>14.3} {:>14.3}",
            scale.label(),
            half_at_scale((small, small_walk), (middle, middle_walk), scale),
            half_at_scale((middle, middle_walk), (large, large_walk), scale),
            large_walk.tally.at_scale(scale) as f64 / large.objects as f64
        );
    }

    // THE PUBLISHED FIGURE IS THE DIVISION, so that is what is pinned.
    //
    // 226.35 -> 176.35 WHEN THE ENTRY STOPPED RESTATING ITS KEY, and the step is EXACTLY the 50.0
    // B/object this module predicted for those two fields: `entry/object_key` at 30.0 and
    // `entry/model_id` at 20.0, on the same corpus and the same range. That is the prediction
    // closing on its own measurement rather than a figure being re-goldened, which is why the
    // arithmetic is written here beside the new value.
    //
    // THE PER-BLOCK CLASS CARRIES THE WHOLE OF IT: 177.015 -> 127.015 B/object, while per-bucket
    // stays at 49.331 and per-shard at 0.004. A step that had moved the per-bucket class would be
    // a step in something other than the block entry.
    // 176.35 -> 242.51 WHEN THE CONSOLIDATED OBJECT MAP MOVED UNDER `slot_index`.
    //
    // THIS IS NOT THE STORED INDEX GETTING BIGGER, and that distinction is the whole of why the
    // number is re-goldened rather than treated as a regression. `objects` was a TOP-LEVEL key of
    // the serialized `ShardState`; it is a field of `CoreIndex` now, written inside `slot_index`,
    // because the encoder composes every live block's written key from the refs in each object's
    // slot and cannot reach a sibling field. The same bytes are in the image, one level down -- so
    // the WHOLE image is unchanged and this figure, which is `slot_index`'s own division, rises by
    // exactly what the object rows cost. `SHARD_INDEX_FORMAT_VERSION` 30 is what the move paid.
    //
    // The step is charged to one term, `objects/subtree`, and deliberately not decomposed: this
    // walk is a decomposition of the BLOCK index, and the object rows are a different structure
    // with their own arms. `one_record_per_object` is where their bytes are accounted.
    // 242.51 -> 218.51 B/OBJECT AT 8,000 OBJECTS: exactly 24.00 B/object less, and the cause is
    // #3073, which wrote an object's row by position. The row was a keyed map
    // `{"r":{"a":..,"n":..,"f":..,"m":..,"u":..}}` and is now `[[..,..,..,..,..]]`: 26 bytes of
    // wrapper and field names are gone and 2 brackets are added, a net 24 per object. The figure is
    // the measured division. The clause went unseen because the walk above panicked on the
    // unnamed container maps before it reached this line.
    let published = 218.51f64;
    assert!(
        (division - published).abs() / published < 0.005,
        "[CLAUSE matches-the-published-division] `slot_index` divides to {division:.2} B/object at \
         {} object(s) against the published {published:.2} for this range, so the decomposition is \
         of a different quantity than the figure it claims to decompose",
        large.objects
    );

    // THE PER-BLOCK CLASS IS THE LINE. Its two half-slopes must agree: a per-block term whose cost
    // moved with the store would mean the per-object figure has no single value at all.
    let block_lower = half_at_scale((small, small_walk), (middle, middle_walk), Scale::PerBlock);
    let block_upper = half_at_scale((middle, middle_walk), (large, large_walk), Scale::PerBlock);
    assert!(
        (block_lower - block_upper).abs() / block_upper < 0.05,
        "[CLAUSE the-per-block-class-is-a-line] the per-block class grows {block_lower:.3} B/object \
         over the lower half and {block_upper:.3} over the upper, so the class that is supposed to \
         be one cost per stored block is not"
    );

    // AND THE PER-BUCKET CLASS IS THE NON-LINEARITY, because the range bounds it.
    assert_eq!(
        large.buckets,
        SHIPPED_END_BUCKET as usize + 1,
        "[CLAUSE the-per-bucket-class-saturates] the largest point holds {} bucket(s) on a range \
         of {} -- the per-bucket class has not saturated, so the fall in its per-object cost below \
         is not the saturation this arm attributes it to",
        large.buckets,
        SHIPPED_END_BUCKET as usize + 1
    );
    let bucket_small = small_walk.tally.at_scale(Scale::PerBucket) as f64 / small.objects as f64;
    let bucket_large = large_walk.tally.at_scale(Scale::PerBucket) as f64 / large.objects as f64;
    assert!(
        bucket_small / bucket_large > 3.0,
        "[CLAUSE the-per-bucket-class-saturates] the per-bucket class is {bucket_small:.2} \
         B/object at {} objects and {bucket_large:.2} at {}, a fall of only {:.2}x -- too little to \
         be the amortisation that makes this range's figure different from the unbounded one",
        small.objects,
        large.objects,
        bucket_small / bucket_large
    );

    // THE THREE CLASSES ACCOUNT FOR THE WHOLE OF EACH HALF, exactly. An accounting identity rather
    // than a threshold on one class: a term misfiled between two classes changes two of the three
    // and leaves the total alone, and only this equation sees that it still adds up by accident.
    for (name, low, high) in [
        ("lower", (small, small_walk), (middle, middle_walk)),
        ("upper", (middle, middle_walk), (large, large_walk)),
    ]
    .map(|(name, low, high)| (name, low, high))
    {
        let whole = (high.0.slot_index_entry_bytes() as f64 - low.0.slot_index_entry_bytes() as f64)
            / (high.0.objects - low.0.objects) as f64;
        let summed: f64 = [Scale::PerBlock, Scale::PerBucket, Scale::PerShard]
            .into_iter()
            .map(|scale| half_at_scale(low, high, scale))
            .sum();
        assert!(
            (whole - summed).abs() < 1e-6,
            "[CLAUSE classes-account-for-the-whole] on the {name} half the whole grows \
             {whole:.6} B/object and the three classes grow {summed:.6} between them"
        );
    }
    println!();
}

// =================================================================================================

/// WHAT REMOVING A REDUNDANT TERM WOULD COST, ON THE PAYLOAD AND ON A CONTAINER THAT LANDS.
///
/// One conclusion: per candidate removal, the saving on `json_stream` and the saving on the
/// `TSIDX\x01` codec-1 container, taken on BOTH key shapes -- because duplication is not byte cost
/// and a padded fixture reports almost none of it.
///
/// THE TWO CONTAINER ARMS ARE COMPARED BEFORE EITHER IS QUOTED. The counterfactual has to be
/// RE-ENCODED, and the only re-encoding this module can take byte-for-byte as production writes it
/// is the JSON one, so the prices are on the codec-1 container. How good a proxy that is for the
/// msgpack one is not assumed: the clause below asserts the two baselines are within a few percent
/// of each other, measured, and the figure is printed beside every price.
#[test]
fn what_removing_a_redundant_slot_index_term_would_cost_the_shipped_container() {
    // THREE CANDIDATES LEFT, AND THE THREE THAT LEFT ARE THE ONES THAT LANDED.
    //
    // `EntryDropsObjectKey`, `EntryDropsModelId` and `EntryDropsWhatTheKeyRestates` priced the
    // removal of the entry's `object_key` and `model_id` at +2.34 to +2.96 and +0.26 to +0.37
    // B/object of container, and the pair of them plus the address at +6.72 to +7.17. The first
    // two are IN the index now, so a counterfactual that removes them cannot be built -- the
    // fields are not there to remove, and `doctor`'s own
    // `fields.remove("object_key").expect("object_key was written")` is what said so when it
    // panicked on the first run after the change.
    //
    // RETIRED RATHER THAN REPAIRED, which is this tree's rule for a measurement whose proposal has
    // landed: a counterfactual kept against a shape that no longer exists is a measurement nothing
    // can read. What the landed figure is instead is measured on the production encoder, before
    // and after, by
    // `the_key_a_block_is_filed_under_inverts_exactly::what_the_entry_restating_its_key_costs_the_shipped_container`.
    //
    // `EntryDropsAddress` STAYS, because it has NOT landed and is blocked rather than deferred --
    // see the variant's own note. Pricing a block is what makes it a decision.
    const CANDIDATES: [Candidate; 5] = [
        Candidate::Control,
        Candidate::BlockKeyBecomesTheHandle,
        Candidate::BlockKeyDropsTheEmptySlot,
        Candidate::AddressDropsTheAlwaysNilSlot,
        Candidate::EntryDropsAddress,
    ];

    // TWO KEY SHAPES AND TWO STORE SIZES, BECAUSE A SIGN TAKEN ONCE IS AN ATTRIBUTION. The two
    // headline candidates below are asserted by the DIRECTION of their container delta, and a
    // direction read off one measurement is a claim about that measurement. Four points, and the
    // clause names which four it held on.
    for shape in [KeyShape::Padded, KeyShape::Scattered] {
        for objects in [2_000usize, HEADLINE_KEYS] {
        let reading = reading_on(objects, PUBLISHED_WIDTH, shape, SHIPPED_END_BUCKET);
        assert!(
            reading.buckets < reading.objects,
            "[CLAUSE amortised-regime] {} object(s) in {} bucket(s)",
            reading.objects,
            reading.buckets
        );

        let baseline_stream = slot_index_entry_bytes_of(&reading.value);
        let baseline_container = json_container_bytes(&reading.value);
        let shipped_container = reading.container_len;
        let shipped_at_counterfactual_level = reading.container_at_counterfactual_level_len;
        // THE ARMS ARE COMPARED AT ONE COMPRESSION LEVEL. The shipped container moved from zstd-3
        // to zstd-1, which grew it by up to 18% with the payload unchanged, so a comparison against
        // the zstd-3 counterfactual was measuring the level and calling it the format. The limit
        // below is unchanged; what moved is the figure it is applied to.
        let apart = (baseline_container as f64 - shipped_at_counterfactual_level as f64).abs()
            / shipped_at_counterfactual_level as f64;

        println!();
        println!(
            "================ WHAT A REMOVAL IS WORTH, {} KEYS, {} OBJECTS ================",
            shape.label(),
            reading.objects
        );
        println!(
            "  baseline: json_stream `slot_index` {baseline_stream} B = {:.2} B/object; whole \
             json_stream {} B; codec-1 container {baseline_container} B = {:.2} B/object; SHIPPED \
             msgpack container {shipped_container} B = {:.2} B/object -- the two container arms are \
             {:.2}% apart at zstd-3 (the shipped payload at zstd-3 is \
             {shipped_at_counterfactual_level} B).",
            baseline_stream as f64 / reading.objects as f64,
            reading.json_len,
            baseline_container as f64 / reading.objects as f64,
            shipped_container as f64 / reading.objects as f64,
            100.0 * apart
        );
        assert!(
            apart < 0.20,
            "[CLAUSE container-arms-agree] the codec-1 container is {:.2}% away from the shipped \
             document one, which is too far for a price taken on the first to be quoted about the \
             second",
            100.0 * apart
        );

        println!(
            "  {:<42} {:>14} {:>13} {:>14} {:>13} {:>10}",
            "candidate", "stream saved", "B/object", "container saved", "B/object", "coll'pse"
        );
        for candidate in CANDIDATES {
            let doctored = doctor(&reading, candidate);
            let stream = slot_index_entry_bytes_of(&doctored);
            let container = json_container_bytes(&doctored);
            let stream_saved = baseline_stream as i64 - stream as i64;
            let container_saved = baseline_container as i64 - container as i64;
            if candidate == Candidate::Control {
                // ---- THE CONTROL, AND IT IS THE FIRST THING CHECKED ----
                let rebuilt = serde_json::to_vec(&doctored).expect("the control serializes");
                let original = serde_json::to_vec(&reading.value).expect("the baseline serializes");
                assert_eq!(
                    rebuilt, original,
                    "[CLAUSE doctoring-control] rebuilding the block index without changing \
                     anything did not reproduce the stream, so every saving below is partly the \
                     cost of the doctoring itself"
                );
                assert_eq!(
                    stream_saved, 0,
                    "[CLAUSE doctoring-control] the control saves {stream_saved} B of stream"
                );
                assert_eq!(
                    container_saved, 0,
                    "[CLAUSE doctoring-control] the control saves {container_saved} B of container"
                );
            }
            let collapse = if container_saved == 0 {
                f64::INFINITY
            } else {
                stream_saved as f64 / container_saved as f64
            };
            println!(
                "  {:<42} {:>14} {:>13.3} {:>14} {:>13.3} {:>10.2}x",
                candidate.label(),
                stream_saved,
                stream_saved as f64 / reading.objects as f64,
                container_saved,
                container_saved as f64 / reading.objects as f64,
                collapse
            );
            if candidate != Candidate::Control {
                assert!(
                    stream_saved > 0,
                    "[CLAUSE a-removal-removes-bytes] `{}` saves {stream_saved} B of stream, so \
                     either the term was not written or the doctoring did not reach it",
                    candidate.label()
                );
            }

            // ---- THE TWO SIGNS THIS ARM EXISTS TO PIN ----
            //
            // THE BIGGEST-LOOKING REDUNDANCY IS NOT WORTH REMOVING, and that is a measured
            // negative rather than a caution. The composite key is the most duplicated structure
            // in the index and it is also the most COMPRESSIBLE one: sorted, sharing long
            // prefixes, and mostly decimal runs that repeat. The handle the live map already keys
            // the block by is a hash, so a stream that looks 19 B/object shorter lands LARGER.
            if candidate == Candidate::BlockKeyBecomesTheHandle {
                assert!(
                    container_saved <= 0,
                    "[CLAUSE the-key-is-free-on-the-artefact] re-keying the block index by its \
                     handle saved {container_saved} B of container at {} {} object(s) -- the \
                     recorded direction is that it COSTS, and a flip here is the finding changing \
                     rather than the fixture",
                    reading.objects,
                    shape.label()
                );
            }
            // AND THE OTHER DIRECTION IS WORTH TAKING, on the artefact and not only on the stream.
            //
            // THE CLAUSE MOVED ONTO WHAT IS LEFT OF THAT DIRECTION, because the two cheap thirds of
            // it have LANDED and the counterfactual for them cannot be built any more. It read
            // `EntryDropsWhatTheKeyRestates` -- all three fields at once -- and asserted the
            // container saving positive and over 10%. What remains removable on the entry side is
            // the ADDRESS, which is the largest of the three at +4.27 to +4.52 B/object; its sign
            // is what this clause pins now, so the direction the whole module turns on is still
            // asserted at every one of the four points rather than taken on trust from a figure
            // that is now in the commit log.
            if candidate == Candidate::EntryDropsAddress {
                assert!(
                    container_saved > 0,
                    "[CLAUSE the-entry-side-pays-on-the-artefact] dropping the `address` the key \
                     restates saved {container_saved} B of container at {} {} object(s) -- the \
                     recorded direction is that the entry side PAYS, and a flip here is the \
                     finding changing rather than the fixture",
                    reading.objects,
                    shape.label()
                );
            }
        }
        println!(
            "  `collapse` is stream bytes per container byte: how much of the saving the zstd frame \
             was already taking, and a NEGATIVE one is a removal that makes the artefact bigger. On \
             {} keys this is the {} end of the range, and neither end may be quoted on its own.",
            shape.label(),
            match shape {
                KeyShape::Padded => "optimistic (a constant run plus an ordinal compresses)",
                KeyShape::Scattered => "pessimistic (the keys share no structure)",
            }
        );
        }
    }
    println!();
    println!("================ WHICH DIRECTION IS THE ONE WORTH TAKING ================");
    println!(
        "  The three per-block facts -- the object, the kind and the address -- are each written \
         TWICE: once inside the composite map key, once as fields of the entry filed under it. \
         EXACTLY ONE of the two sides may go, never both, and the two sides are nothing like the \
         same price on the artefact."
    );
    println!(
        "  DROPPING THE KEY COSTS. It is 41 B/object of stream and the most compressible structure \
         in the index -- sorted, sharing prefixes, mostly repeating decimal runs -- so replacing it \
         with the hash the live map already keys the block by lands a LARGER container on every \
         point measured above."
    );
    println!(
        "  DROPPING THE ENTRY'S THREE FIELDS PAID, and it was the larger term as well: 104 B/object \
         of stream and 6.7 to 7.2 B/object of container out of 29 to 42, because a named encoding \
         spends its bytes on field names, braces, a nil slot and separators that the key spends on \
         digits."
    );
    println!(
        "  TWO THIRDS OF THAT HAS SINCE LANDED, which is why only three candidates are priced \
         above. `object_key` and `model_id` are off the entry at `SHARD_INDEX_FORMAT_VERSION` 27 \
         and the decoder PARSES the key -- the load-path change this module named as the whole \
         cost. `the_block_keys_characters_are_read_back_by_the_decoder_now` is the same arm as the \
         one that measured they were not, with its subject inverted."
    );
    println!(
        "  AND THE THIRD IS BLOCKED, not deferred. The address's five VALUES are in the key and the \
         two PRESENCE bits beside them are not: a log-resident block and the first block of an \
         object in a slab render ONE key and differ in `log_backed()`. Its container price stays \
         priced here, and `the_presence_bits_of_an_address_are_not_in_the_key_it_renders` is why \
         it is not taken."
    );
    println!();
}

// =================================================================================================

/// THE BLOCK KEY'S CHARACTERS ARE READ BACK NOW, AND THIS TEST'S SUBJECT INVERTED RATHER THAN MOVED.
///
/// # WHAT IT USED TO SAY, AND WHY THE NAME CHANGED WITH THE FACT
///
/// It was `the_page_keys_characters_are_not_read_back_by_the_decoder`, and it measured exactly
/// that: an index whose every block key was replaced by the decimal of the handle the live map files
/// that block under decoded to the same `slot_index`, BYTE FOR BYTE, as the undoctored one. The
/// composite key was a name the writer composed and the reader discarded -- `block_index` decoded as
/// a `BTreeMap<String, StoredBlockEntry>` consumed by `into_values()`.
///
/// That was the measurement the proposal rested on and it is the measurement the proposal ENDED.
/// The decoder parses the key now (`index_log::block_ref_key_parts`), and
/// `block_index_and_identities` iterates the map rather than its values. So the old claim is FALSE,
/// and this test is renamed rather than re-goldened: a test whose NAME asserts the opposite of what
/// it checks is worse than a stale golden, because the name is what a future reader greps for.
///
/// # WHAT IT SAYS NOW, AND IT IS A STRONGER STATEMENT THAN THE EQUALITY IT REPLACES
///
/// Re-keying every block by its handle does not produce an equal index. It does not produce an index
/// at all: the decode REFUSES, because a decimal handle is not an eight-slot composite and the one
/// place a block's object can be read from is the name it is filed under. A silent misread is the
/// failure this change could have had, and a refusal naming the key is what it has instead.
///
/// AND THE CHARACTERS ARE PROVED TO REACH THE DECODED INDEX. One character of ONE block key's
/// object-key slot is changed -- the key left a well-formed composite -- and the decoded
/// `slot_index` must MOVE. Under the old behaviour that doctoring changed nothing at all, which is
/// the whole difference this change makes, measured in one assertion.
#[test]
fn the_block_keys_characters_are_read_back_by_the_decoder_now() {
    let reading = reading_on(2_000, PUBLISHED_WIDTH, KeyShape::Padded, SHIPPED_END_BUCKET);
    assert!(
        reading.buckets < reading.objects,
        "[CLAUSE amortised-regime] {} object(s) in {} bucket(s)",
        reading.objects,
        reading.buckets
    );

    // SPLIT INTO A FALLIBLE DOOR AND AN INFALLIBLE ONE, because the refusal is now part of the
    // subject: one arm below needs the `Err` and the others need the bytes.
    let try_the_decoder = |value: &serde_json::Value| -> Result<Vec<u8>, String> {
        let bytes = serde_json::to_vec(value).expect("the index serializes");
        // THE STRUCT'S OWN DESERIALIZER: `decode_index_bytes` reads the msgpack container and
        // nothing else, and what this closure asks -- does the decoder read the key's characters
        // back -- is the struct's to answer, which is what the retired plain-JSON arm called.
        let decoded = serde_json::from_slice::<crate::engine::state::ShardState>(&bytes)
            .map_err(|error| error.to_string())?;
        let again = serde_json::to_value(&decoded).expect("the decoded index re-serializes");
        Ok(serde_json::to_vec(
            again
                .as_object()
                .expect("an object")
                .get("slot_index")
                .expect("slot_index"),
        )
        .expect("slot_index serializes"))
    };
    let through_the_decoder = |value: &serde_json::Value| -> Vec<u8> {
        try_the_decoder(value)
            .expect("a served index in plain JSON is a shape the struct's deserializer accepts")
    };

    let baseline = through_the_decoder(&reading.value);
    assert!(
        !baseline.is_empty(),
        "[CLAUSE the-round-trip-carries-blocks] the decoded `slot_index` is empty, so the \
         comparison below would hold for an index that lost everything"
    );
    assert!(
        baseline.len() > 64 * reading.objects,
        "[CLAUSE the-round-trip-carries-blocks] the decoded `slot_index` is {} B for {} object(s), \
         which is too little to be carrying one block each",
        baseline.len(),
        reading.objects
    );

    // ---- THE INVERSION: A HANDLE-KEYED BLOCK INDEX IS REFUSED, NOT SILENTLY EQUAL ----
    let rekeyed = try_the_decoder(&doctor(&reading, Candidate::BlockKeyBecomesTheHandle));
    let refusal = match rekeyed {
        Ok(bytes) => panic!(
            "[CLAUSE block-key-is-read] re-keying every block index by its handle still DECODES, to \
             a {} B `slot_index` against the baseline's {} -- the key is the only source of a \
             block's object now, so a decimal handle in its place has to be refused and not read",
            bytes.len(),
            baseline.len()
        ),
        Err(message) => message,
    };
    assert!(
        refusal.contains("is not a block-ref key"),
        "[CLAUSE block-key-is-read] the handle-keyed index was refused with {refusal:?}, which is \
         not the key parse refusing -- a refusal for some other reason would pass this arm while \
         saying nothing about whether the key is read"
    );

    // ---- AND THE CHARACTERS REACH THE DECODED INDEX, WHICH IS WHAT THE OLD CLAIM DENIED ----
    //
    // ONE CHARACTER OF ONE BLOCK KEY'S OBJECT-KEY SLOT, and the key stays a well-formed composite --
    // so what is measured is the decoder READING the slot, not the decoder refusing a malformed
    // name. Under the old behaviour this doctoring moved nothing at all.
    let mut tampered = reading.value.clone();
    let mut touched = 0usize;
    {
        let bucket_map = tampered
            .get_mut("slot_index")
            .expect("slot_index")
            .get_mut("bucket_map")
            .expect("bucket_map")
            .as_object_mut()
            .expect("an object");
        for node in bucket_map.values_mut() {
            if touched > 0 {
                break;
            }
            let blocks = node
                .get_mut("block_index")
                .expect("block_index")
                .as_object_mut()
                .expect("an object");
            let Some(was) = blocks.keys().next().cloned() else { continue };
            let slots = split_written_key(&was);
            let mut object_key = slots.object_key.clone();
            assert!(
                !object_key.is_empty(),
                "[CLAUSE instrument-fires] the key {was:?} names an empty object, so changing a \
                 character of it is not possible and the tamper below would be a no-op"
            );
            object_key.replace_range(0..1, "Z");
            let now = format!(
                "{}:{}:{}:{}:{}:{}:{}:{}",
                slots.kind,
                object_key,
                slots.element_name,
                slots.block_slab_id,
                slots.offset,
                slots.length,
                slots.block_id,
                slots.generation
            );
            assert_ne!(now, was, "the tamper must change the key");
            let entry = blocks.remove(&was).expect("the key was just read from this map");
            blocks.insert(now, entry);
            touched += 1;
        }
    }
    assert_eq!(
        touched, 1,
        "[CLAUSE instrument-fires] the tamper reached {touched} block(s) and must reach exactly \
         one, or a comparison that fails says nothing about which change caused it"
    );
    let tampered_out = through_the_decoder(&tampered);
    assert_ne!(
        tampered_out, baseline,
        "[CLAUSE block-key-is-read] changing one character of ONE block key's object-key slot left \
         the decoded `slot_index` byte-identical, so the decoder is not reading the slot and the \
         identity it files that block under came from somewhere else"
    );

    println!();
    println!("================ THE BLOCK KEY IS WRITTEN AND READ ================");
    println!(
        "  {} object(s), {} block(s), {} bucket(s), baseline `slot_index` {} B.",
        reading.objects,
        reading.blocks,
        reading.buckets,
        baseline.len()
    );
    println!("  every block key replaced by its handle -> REFUSED: {refusal}");
    println!(
        "  one character changed in ONE block key's object-key slot moves the decoded index ({} B \
         against {} B) -- under the shape this change replaced it moved NOTHING.",
        tampered_out.len(),
        baseline.len()
    );
    println!();
}

// =================================================================================================

/// THE SAME DECOMPOSITION ON THE RANGE `load_shard` LEAVES BEHIND -- THE SECONDARY COLUMN.
///
/// One conclusion: the per-scale split of `slot_index` on `0..u32::MAX`, where a key's routing
/// bucket is effectively unique so every per-bucket cost divides by ONE object. It is reported
/// beside the shipped range and never instead of it: the tree's own prose says this is not the
/// regime a meta-server-managed shard runs on, and the two differ by nearly 2x.
///
/// THE REGIME IS ASSERTED IN THE OPPOSITE DIRECTION from the shipped arm: here a fixture in which
/// buckets amortised at all would be measuring something else under this range's name.
#[test]
fn what_the_slot_index_is_made_of_on_the_unbounded_routing_range() {
    let reading = reading_on(2_000, PUBLISHED_WIDTH, KeyShape::Padded, u32::MAX);
    assert_eq!(
        reading.buckets, reading.objects,
        "[CLAUSE unbounded-regime] {} object(s) landed in {} bucket(s) on the unbounded range, so \
         the per-bucket terms amortise here and this is not the regime this arm is named for",
        reading.objects, reading.buckets
    );
    let walked = walk(&reading);
    let whole = reading.slot_index_entry_bytes();
    assert_eq!(
        walked.tally.total(),
        whole,
        "[CLAUSE part-sum-whole] the terms charge {} B against a {whole}-byte entry on the \
         unbounded range",
        walked.tally.total()
    );

    println!();
    println!(
        "================ `slot_index` BY SCALE ON 0..u32::MAX, {} OBJECTS IN {} BUCKETS \
         ================",
        reading.objects, reading.buckets
    );
    for scale in [Scale::PerBlock, Scale::PerBucket, Scale::PerShard] {
        let bytes = walked.tally.at_scale(scale);
        println!(
            "  {:<12} {:>12} B  {:>9.3} B/object  {:>6.2}%",
            scale.label(),
            bytes,
            bytes as f64 / reading.objects as f64,
            100.0 * bytes as f64 / whole as f64
        );
    }
    // ---- BUCKET COST PLUS THE EXPLICIT V33 OWNER/BOUNDS LEDGER, SIDE BY SIDE ----
    //
    // THE SAME CORPUS ON THE SHIPPED RANGE, so the comparison is between two ROUTING RANGES and not
    // between two store sizes. Without this the claim "the fall is the per-bucket class" would be a
    // reading of two figures taken at different sizes, which is the shape of comparison this tree
    // keeps a record of getting wrong.
    let shipped = reading_on(
        reading.objects,
        PUBLISHED_WIDTH,
        KeyShape::Padded,
        SHIPPED_END_BUCKET,
    );
    assert_eq!(
        shipped.objects, reading.objects,
        "[CLAUSE one-corpus-two-ranges] the two columns must be the same corpus"
    );
    assert!(
        shipped.buckets < shipped.objects,
        "[CLAUSE amortised-regime] the shipped-range column put {} object(s) in {} bucket(s)",
        shipped.objects,
        shipped.buckets
    );
    let shipped_walk = walk(&shipped);
    let owner_unbounded = owner_row_ledger(&reading, u32::MAX);
    let owner_shipped = owner_row_ledger(&shipped, SHIPPED_END_BUCKET);
    // The old coarse `objects/subtree` subtotal remains part of the full structural walk.
    // This independent, closed ledger decomposes it before attributing the range delta.
    assert_eq!(owner_unbounded.values().sum::<usize>(), walked.tally.bytes_of("objects/subtree"));
    assert_eq!(owner_shipped.values().sum::<usize>(), shipped_walk.tally.bytes_of("objects/subtree"));
    for term in owner_unbounded.keys() {
        if *term != "owner/filed" && *term != "bounds/end" {
            assert_eq!(owner_unbounded[term], owner_shipped[term],
                "range-blind owner term {term}");
        }
    }
    let per_object = |bytes: usize| bytes as f64 / reading.objects as f64;
    println!();
    println!("================ THE SAME CORPUS ON BOTH RANGES, BY SCALE ================");
    println!(
        "  {:<12} {:>16} {:>16} {:>14}",
        "scale", "0..u32::MAX", "0..1023", "difference"
    );
    for scale in [Scale::PerBlock, Scale::PerBucket, Scale::PerShard] {
        println!(
            "  {:<12} {:>16.3} {:>16.3} {:>14.3}",
            scale.label(),
            per_object(walked.tally.at_scale(scale)),
            per_object(shipped_walk.tally.at_scale(scale)),
            per_object(walked.tally.at_scale(scale)) - per_object(shipped_walk.tally.at_scale(scale))
        );
    }
    println!(
        "  {:<12} {:>16.3} {:>16.3} {:>14.3}",
        "WHOLE",
        per_object(whole),
        per_object(shipped.slot_index_entry_bytes()),
        per_object(whole) - per_object(shipped.slot_index_entry_bytes())
    );

    // THE PER-BLOCK CLASS DOES NOT KNOW WHICH RANGE IT IS ON. The owner-row ledger below
    // separately accounts for the filed IDs and bounds that do know the range.
    //
    // THE EXACT CLAUSE AND THE TOLERANT ONE, AND THE EXACT ONE IS NOT DERIVED FROM IT. The two
    // columns write the same objects in the same order, and a per-block term depends only on the
    // block's own key and address -- so the two totals are not merely close, they are the SAME
    // BYTES, and a tolerance wide enough to survive rounding is wider than drifts worth catching.
    let block_unbounded_bytes = walked.tally.at_scale(Scale::PerBlock);
    let block_shipped_bytes = shipped_walk.tally.at_scale(Scale::PerBlock);
    assert_eq!(
        block_unbounded_bytes, block_shipped_bytes,
        "[CLAUSE the-per-block-class-is-range-blind] the per-block class is {block_unbounded_bytes} B \
         unbounded and {block_shipped_bytes} B on the shipped range for the SAME corpus -- a \
         per-block term depends only on the block's own key and address, so a difference here means \
         one of them does not"
    );
    let block_unbounded = per_object(block_unbounded_bytes);
    let block_shipped = per_object(block_shipped_bytes);
    assert!(
        (block_unbounded - block_shipped).abs() / block_shipped < 0.02,
        "[CLAUSE the-per-block-class-is-range-blind] the per-block class is {block_unbounded:.3} \
         B/object unbounded and {block_shipped:.3} on the shipped range -- if it moves with the \
         routing range then the fall between the two published columns is not the one class this \
         arm attributes it to"
    );
    let whole_difference = per_object(whole) - per_object(shipped.slot_index_entry_bytes());
    let bucket_difference = per_object(walked.tally.at_scale(Scale::PerBucket))
        - per_object(shipped_walk.tally.at_scale(Scale::PerBucket));
    let filed_delta = owner_unbounded["owner/filed"] as i64 - owner_shipped["owner/filed"] as i64;
    let bounds_delta = owner_unbounded["bounds/end"] as i64 - owner_shipped["bounds/end"] as i64;
    let bucket_delta = walked.tally.at_scale(Scale::PerBucket) as i64
        - shipped_walk.tally.at_scale(Scale::PerBucket) as i64;
    assert_eq!(whole as i64 - shipped.slot_index_entry_bytes() as i64,
        bucket_delta + filed_delta + bounds_delta,
        "no unclassified range-sensitive byte outside buckets, filed owner IDs and bounds");
    let owner_difference = (filed_delta + bounds_delta) as f64 / reading.objects as f64;
    let bucket_residual = whole_difference - owner_difference;
    assert!(
        (bucket_residual - bucket_difference).abs() / bucket_residual < 0.02,
        "after the exact owner/bounds ledger, the remaining range delta must be per-bucket"
    );
    println!("  explicit owner filed delta {filed_delta} B; bounds delta {bounds_delta} B");
    println!(
        "  `slot_index` is {:.2} B/object here against {:.2} on the shipped range, and {:.3} of the \
         {:.3} B/object difference is the per-bucket class (the owner/bounds delta is above): EVERY per-bucket term divides by \
         ONE object on this range. The per-block class does not move. Read the two columns together \
         or neither.",
        per_object(whole),
        per_object(shipped.slot_index_entry_bytes()),
        bucket_difference,
        whole_difference
    );
    println!();
}

// A second-level ledger for the v33 String subtree. No engine hashing counters are touched:
// each tuple key/filed ID/address is joined to the independently written block-map entry.
fn owner_row_ledger(reading: &Reading, end: u32) -> BTreeMap<&'static str, usize> {
    let core = &reading.value["slot_index"];
    let objects = core["objects"].as_object().expect("model tables");
    let owner = objects["string"].as_array().expect("v33 String tuple");
    assert_eq!(owner.len(), 3, "no unclassified tuple field");
    assert_eq!(owner[0], "string_owner_rows_v1");
    assert_eq!(owner[1], serde_json::json!([0, end]));
    let rows = owner[2].as_array().unwrap();
    assert_eq!(rows.len(), reading.objects);
    assert!(!rows.is_empty());
    let mut expected = BTreeMap::new();
    for (bucket, node) in core["bucket_map"].as_object().unwrap() {
        let bucket: u32 = bucket.parse().unwrap();
        for (key, block) in node["block_index"].as_object().unwrap() {
            let parts = crate::index_log::block_ref_key_parts(key).expect("written block identity");
            assert_eq!(parts.kind, "string");
            assert!(expected.insert(parts.object_key.to_owned(), (bucket, block["address"].clone())).is_none());
        }
    }
    assert_eq!(expected.len(), reading.objects);
    let mut ledger = BTreeMap::new();
    ledger.insert("objects/punctuation", 1 + objects.len()); // open brace, commas, close
    ledger.insert("objects/names", objects.keys().map(|name| klen(name) + 1).sum());
    let mut other = 0;
    for (name, table) in objects {
        assert!(crate::engine::storage_bucket_internals::StoredModelKind::from_stored_name(name).is_some(),
            "unclassified model {name}");
        if name != "string" {
            assert!(table.as_object().unwrap().is_empty(), "String-only corpus");
            other += jlen(table);
        }
    }
    assert!(other > 0, "other model envelopes are explicitly charged");
    ledger.insert("objects/other-models", other);
    ledger.insert("owner/version", jlen(&owner[0]));
    ledger.insert("owner/tuple-punctuation", 4); // open, two commas, close
    ledger.insert("bounds/punctuation", 3); // open, comma, close
    ledger.insert("bounds/start", 1);
    ledger.insert("bounds/end", jlen(&serde_json::json!(end)));
    ledger.insert("owner/row-list-open", 1);
    for name in ["owner/filed", "owner/verified", "owner/key", "owner/slot", "owner/row-punctuation"] {
        ledger.insert(name, 0);
    }
    for value in rows {
        let row = value.as_array().unwrap();
        assert_eq!(row.len(), 4, "no unclassified owner field");
        let key = row[2].as_str().unwrap();
        let (bucket, address) = expected.remove(key).expect("unique real written String key");
        assert_eq!(row[0], serde_json::json!(bucket));
        assert_eq!(row[1], true);
        let slot: crate::engine::object_record::ObjectSlot = serde_json::from_value(row[3].clone()).unwrap();
        assert_eq!(serde_json::to_value(slot.address()).unwrap(), address,
            "owner and block address agree for {key}");
        for (term, field) in ["owner/filed", "owner/verified", "owner/key", "owner/slot"].into_iter().zip(row) {
            *ledger.get_mut(term).unwrap() += jlen(field);
        }
        // Row open + three commas + row close + outer comma (or last outer close).
        *ledger.get_mut("owner/row-punctuation").unwrap() += 6;
    }
    assert!(expected.is_empty(), "every independently written key was represented");
    assert!(ledger.values().all(|bytes| *bytes > 0));
    assert_eq!(ledger.values().sum::<usize>(), jlen(&core["objects"]), "owner ledger part-sum-whole");
    ledger
}

#[test]
fn owner_row_ledger_refuses_unclassified_fields_keys_bounds_and_addresses() {
    let mut reading = reading_on(2, PUBLISHED_WIDTH, KeyShape::Padded, SHIPPED_END_BUCKET);
    let original = reading.value.clone();
    owner_row_ledger(&reading, SHIPPED_END_BUCKET);
    for control in 0..5 {
        reading.value = original.clone();
        let owner = &mut reading.value["slot_index"]["objects"]["string"];
        match control {
            0 => owner.as_array_mut().unwrap().push(serde_json::Value::Null),
            1 => owner[2][0][2] = serde_json::json!("not-a-written-object"),
            2 => owner[1][1] = serde_json::json!(SHIPPED_END_BUCKET - 1),
            3 => owner[2][0][3] = owner[2][1][3].clone(),
            4 => owner[0] = serde_json::json!("string_owner_rows_v99"),
            _ => unreachable!(),
        }
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            owner_row_ledger(&reading, SHIPPED_END_BUCKET)
        })).is_err(), "negative control {control} must not fit the ledger");
    }
}
