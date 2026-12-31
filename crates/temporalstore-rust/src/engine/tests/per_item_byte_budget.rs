// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A BYTE BUDGET for the structures that exist once per stored item.
//!
//! Most of this engine reaches for a 64-bit integer by default and that is the right default: a
//! sequence number, a hash, a timestamp and a byte count all want the full width, and a structure
//! that exists once per shard can be as fat as it likes. `ShardState` is 1,888 bytes and there is
//! one of it. What is different about the handful of structures below is that their count is the
//! CORPUS: one per stored address, one per block-index entry, one per routing bucket. At those
//! counts a byte is a megabyte, and nothing in this tree stopped one of them growing.
//!
//! WHAT THIS MODULE IS FOR. Two things, and the second is the durable one:
//!
//!   * `what_the_per_item_structures_cost_at_two_corpus_sizes` measures `size_of` x COUNT at two
//!     corpus sizes ten times apart, so a structure is ranked by what it actually costs the store
//!     rather than by how wide it looks. A fat struct with one instance is not a finding.
//!   * `every_per_item_structure_states_its_width_and_its_padding` pins each width against a
//!     literal and reports the FIELD SUM beside it. The literals are the budget. A field added to
//!     any of these structures fails this test by name, which is the thing that did not exist
//!     before: the widths below have moved several times and nothing ever failed.
//!
//! WIDTH IS NOT THE SAME PROBLEM AS PADDING, and the two want opposite fixes. Rust reorders
//! fields, so a structure whose size exceeds its field sum is wasting ALIGNMENT, and narrowing a
//! field in it changes nothing at all -- `BlockLookupRef` is 12 bytes of field in 16 bytes of
//! struct and no narrowing of either field moves it. A structure whose fields fill it is wasting
//! WIDTH, and narrowing one helps only if the sum crosses an 8-byte boundary. `BlockAddress` is
//! the only candidate here where it does, and only when TWO fields narrow together: one alone
//! takes 53 bytes of field to 49 and leaves the struct at 56.
//!
//! THERE IS A THIRD THING A FIELD CAN BE WASTING, and `BucketNode` was. An `Option<u64>` is 16
//! bytes for 8 bytes of number, because a `u64` has no value it does not use and the
//! discriminant has nowhere to go but a word of its own. That is neither width nor alignment:
//! the number is exactly as wide as it needs to be and the struct has no slack to reclaim. It is
//! a DISCRIMINANT with no niche to sit in, and the fix is to make one -- `Option<NonZeroU64>` is
//! 8. `every_byte_of_the_bucket_node_is_accounted_for` states the whole of that structure field
//! by field, `what_each_declined_shape_of_the_bucket_node_would_cost` prices the three shapes
//! that were considered for it and declined, and
//! `the_stored_spelling_of_a_bucket_node_did_not_move` drives the constraint that decides which
//! of them can be taken at all.
//!
//! THE COUNTS ARE MEASURED, NOT ASSUMED. Every denominator below is read off a seeded shard and
//! asserted non-zero before anything is divided by it, because a walk over an empty shard reports
//! "0 bytes over 0 items", which reads exactly like a structure that costs nothing.
#![allow(clippy::all)]
use super::*;
use std::mem::{align_of, size_of};
use std::sync::Arc;

use crate::block_store::{ElementEntry, BlockStoreSlabDescriptor};
use crate::engine::state::{
    BlockIndex, BlockIndexMap, BlockLookupRef, BlockRefs, BucketFlags, BucketLayoutState, BucketNode,
    BucketTtl,
    DeletedObjectIndex, DirtyKeySet, ModelKey, ObjectIndex,
    WalResidentBlock,
};

// Imported as a NAME rather than spelled out at the call site: the counting-allocator gate in
// `alloc_probe.rs` walks back from every line quoting the probe's full path to the nearest
// `#[test]`, and a helper spelling it out would be reported as reading the probe outside a test.
#[cfg(feature = "alloc-probe")]
use crate::alloc_probe::Probe;
use crate::index_log::{IndexItem, IndexItemKind, SlabCatalogEntry};

/// One structure in the budget: what it costs, and what its own fields add up to.
///
/// `fields` is written out as a sum of `size_of` over the DECLARED field types rather than as a
/// number, so it is a statement about the declaration and moves when the declaration does.
struct Budgeted {
    name: &'static str,
    size: usize,
    align: usize,
    /// For a struct, the sum of its field widths. For an ENUM, the width of its widest arm --
    /// so the slack reported beside it is the discriminant plus any alignment, not padding
    /// alone. `ObjectIndex` reads as 8 bytes of arm in 16 for exactly that reason, and it is not
    /// waste that a narrower field could reclaim.
    fields: usize,
    /// Whether the count of this structure grows with the corpus. A `false` row is a CONTROL:
    /// it is here to be ranked last, and it is the reason "rank by width" is the wrong ranking.
    per_item: bool,
}

impl Budgeted {
    fn padding(&self) -> usize {
        self.size.saturating_sub(self.fields)
    }
}

/// THE BUDGET. Each `size` literal is the ceiling; each `fields` expression is what the
/// declaration adds up to today.
fn budget() -> Vec<Budgeted> {
    let arc_str = size_of::<Arc<str>>();
    let opt_u64 = size_of::<Option<u64>>();
    let string = size_of::<String>();
    vec![
        Budgeted {
            name: "ElementEntry",
            size: size_of::<ElementEntry>(),
            align: align_of::<ElementEntry>(),
            // address               : u64  (slab id in the high 32 bits, offset in the low 32)
            // length                : u32
            // block_id              : u16
            // present               : u8
            //
            // `object_id` was a second u64 here until it became DERIVED from the terms beside the
            // address -- the shard, the stored model spelling and the object key -- so it is not a
            // field any more and not a row here. It was a WHOLE eight-byte field in the eight-aligned
            // group, which is why shedding it alone paid where no single NARROWING here ever has:
            // payload 23 -> 15, struct 24 -> 16.
            //
            // `generation` was a third u64 here until it became derived from `block_id.or(object_id)`;
            // it is now the block id alone, and still not a row.
            // `block_slab_id` and `offset` were two more u64s until they became the two halves of
            // `address` -- two rows became one for the same reason, and by the same eight bytes.
            // `routing_bucket` was a third u32 until it stopped being held at all: a block's bucket
            // is `block_routing_bucket(object_key, ..)` over the range the store is stamped with,
            // so the container a block is read through answers it. `block_id` narrowed from 32 bits
            // to 16 in the same change, and NEITHER of those is worth anything on its own -- four
            // bytes off 29 is 25 and two off 29 is 27, both of which round back to 32. Together
            // they shed six and the struct crosses to 24.
            fields: size_of::<u64>() + size_of::<u32>() + size_of::<u16>() + size_of::<u8>(),
            per_item: true,
        },
        Budgeted {
            name: "BlockIndex",
            size: size_of::<BlockIndex>(),
            align: align_of::<BlockIndex>(),
            // model_id             : StoredModelKind, ONE BYTE -- it was a second `Arc<str>`
            //                        until the spelling became the one-byte discriminant of the
            //                        seventeen-element set `model_kind_registry` declares
            // address              : BlockAddress
            // dirty/deleted       : bool x 2
            //
            // `element_name: Option<Arc<str>>` STOOD BETWEEN `model_id` AND `address` AND WENT ONE LEG
            // AGO: sixteen bytes, the whole of this row's 56 -> 40. `object_key: Arc<str>` goes
            // here: another sixteen, and the whole of 40 -> 24.
            //
            // AND THREE TERMS CAME OUT THAT HAD NO FIELD BEHIND THEM AT ALL. This list carried
            // `kind: IndexItemKind` and `routing_bucket: u32` after `65c7fc562` retired both from
            // `BlockIndex`, and the row's own impossibility check -- fields must fit inside the
            // struct -- did not fire, because 40 bytes of claimed field fit inside a 40-byte
            // struct exactly. It fires the moment the width moves, which is how this was found:
            // the sixth live instance of a decomposition that had stopped describing the type.
            // AND NOW THE SUM IS THE ADDRESS AND NOTHING BESIDE IT. The three terms above are
            // not fields of this structure any more: the spelling is five bits and the two
            // flags are one bit each, all three inside the flag word `ElementEntry` lends its
            // holder. Leaving them here would fire the row's own impossibility check -- 19
            // bytes of claimed field inside a 16-byte struct -- which is the check that found
            // the last decomposition to stop describing this type, and it would be right.
            fields: size_of::<ElementEntry>(),
            per_item: true,
        },
        Budgeted {
            name: "BlockIndexMap",
            size: size_of::<BlockIndexMap>(),
            align: align_of::<BlockIndexMap>(),
            // WIDEST ARM: `Many(Vec<(u64, BlockIndex)>)` -- the block list's header, and nothing
            // wider. The single-block arm holds a handle and a BOX, which is sixteen bytes, and both
            // it and `Empty` ride pointer niches so neither adds a discriminant word.
            //
            // IT USED TO BE `u64 + BlockIndex`, the whole entry held inline, and that is what made
            // this the widest field of `BucketNode`. Leaving that spelling here after the arm was
            // boxed did not fail as a width -- it failed as an IMPOSSIBILITY: the row's fields added
            // up to 80 inside a 24-byte struct, which is the check three lines of arithmetic below
            // and the reason it exists rather than a plain width pin.
            fields: size_of::<Vec<(u64, BlockIndex)>>(),
            per_item: true,
        },
        Budgeted {
            name: "BucketNode",
            size: size_of::<BucketNode>(),
            align: align_of::<BucketNode>(),
            // routing_bucket u32, layout, the packed flag byte, ttl_ms BucketTtl, THREE u64
            // sequences, the live object index, the tombstone index, one BlockIndexMap, and the
            // ELEVENTH FIELD -- the tombstone element rows, one word.
            //
            // THE ELEVENTH WAS MISSING HERE WHILE THE WIDTH PIN BESIDE IT WAS CORRECT, which is the
            // shape this crate has a recorded case of: this row's own `slack` column printed 10 for
            // a structure whose real slack is 2, and it PASSED, because the arm asserts the WIDTH
            // and prints the field sum. A field set that is short by a word and a slack that is
            // long by a word add up to the same total.
            fields: size_of::<u32>()
                + size_of::<BucketLayoutState>()
                + size_of::<BucketFlags>()
                + size_of::<BucketTtl>()
                + 3 * size_of::<u64>()
                + size_of::<ObjectIndex>()
                + size_of::<DeletedObjectIndex>()
                + size_of::<BlockIndexMap>()
                + size_of::<TombstoneElements>(),
            per_item: true,
        },
        Budgeted {
            name: "BlockLookupRef",
            size: size_of::<BlockLookupRef>(),
            align: align_of::<BlockLookupRef>(),
            fields: size_of::<u32>() + size_of::<u64>(),
            per_item: true,
        },
        Budgeted {
            name: "BlockRefs",
            size: size_of::<BlockRefs>(),
            align: align_of::<BlockRefs>(),
            // Widest arm: Many(Vec<BlockLookupRef>).
            fields: size_of::<Vec<BlockLookupRef>>(),
            per_item: true,
        },
        // `ElementNameBlocks`, `ElementNameList` AND `ObjectBlockRefs` HAD ROWS HERE, ALL THREE AT 40.
        //
        // They were the three wrappers between an object and its block refs, and all three are
        // deleted: the lookup now holds a `BlockRefs` per object directly, which is the row above.
        // `ElementNameBlocks` was the one row in this list that still had an `opt_arc_str` term --
        // the always-`None` element name -- which is why that binding is gone from the top of this
        // function with it.
        Budgeted {
            name: "ObjectIndex",
            size: size_of::<ObjectIndex>(),
            align: align_of::<ObjectIndex>(),
            // Widest arm: Many(Box<BTreeSet<u64>>), which is one pointer.
            fields: size_of::<Box<std::collections::BTreeSet<u64>>>(),
            per_item: true,
        },
        Budgeted {
            name: "DirtyKeySet",
            size: size_of::<DirtyKeySet>(),
            align: align_of::<DirtyKeySet>(),
            // Widest arm: One(Arc<str>).
            fields: arc_str,
            per_item: true,
        },
        Budgeted {
            name: "WalResidentBlock",
            size: size_of::<WalResidentBlock>(),
            align: align_of::<WalResidentBlock>(),
            fields: 2 * size_of::<u64>(),
            per_item: true,
        },
        Budgeted {
            name: "IndexItem",
            size: size_of::<IndexItem>(),
            align: align_of::<IndexItem>(),
            // kind, routing_bucket, TWO String handles (the composite block handle and the
            // model spelling), the Arc<str> object key it shares with the resident entry,
            // object_id, the shared Option<ElementEntry> payload, deleted.
            //
            // THREE FIELDS LEFT AND ONE WAS RENAMED. `block_id`, `size` and `in_log` were each a
            // derivation of the address -- `block_id()`, `length()` and `block_id().is_none()` --
            // and are computed where they are written instead. The address itself is now reached
            // through the payload the resident model map also holds.
            //
            // AND THE ELEMENT NAME LEFT TOO, WHICH IS THE 120 -> 104 PINNED BELOW. The
            // `size_of::<Option<Arc<str>>>()` term that stood in this sum is REMOVED rather than
            // the total adjusted, so the sum is still reconstructed from the declaration and still
            // fails naming a field that moved: 118 -> 102 inside a 104-byte struct. With the term
            // still in, this row printed a field sum of 118 against a size of 104 and the
            // `fields <= size` assertion below would have fired -- masked only because the width
            // pin panicked three lines earlier. No row in this list holds an `Option<Arc<str>>`
            // any more, which is what the `BlockIndex` row above already says of the `opt_arc_str`
            // binding.
            //
            // THERE IS A SECOND, INDEPENDENT COPY OF THIS DECOMPOSITION, and whoever moves this
            // width next needs both. `index_log::tests::what_every_byte_of_an_index_item_is_spent_on`
            // reconstructs the same struct as an eight-aligned group plus a tail, and the same
            // sixteen bytes took that group 112 -> 96. Two copies of one decomposition that DIFFER
            // are not duplicates: correcting one and leaving the other leaves the stale half to be
            // read as current.
            fields: size_of::<IndexItemKind>()
                + size_of::<u32>()
                + 2 * string
                + size_of::<std::sync::Arc<str>>()
                + size_of::<u64>()
                + size_of::<Option<crate::block_store::ElementEntry>>()
                + size_of::<bool>(),
            per_item: true,
        },
        Budgeted {
            name: "SlabCatalogEntry",
            size: size_of::<SlabCatalogEntry>(),
            align: align_of::<SlabCatalogEntry>(),
            fields: 4 * size_of::<u64>()
                + size_of::<crate::index_log::SlabCatalogState>()
                + 5 * opt_u64,
            per_item: false,
        },
        Budgeted {
            name: "BlockStoreSlabDescriptor",
            size: size_of::<BlockStoreSlabDescriptor>(),
            align: align_of::<BlockStoreSlabDescriptor>(),
            // Two slab ids, two byte counts and the readable prefix; the lifecycle state; seven
            // optional u64s (owner, created, updated, first/last block id, verified mtime, first error
            // offset); the corruption flag; and the first error text.
            fields: 5 * size_of::<u64>()
                + size_of::<crate::block_store::BlockStoreSlabState>()
                + 7 * opt_u64
                + size_of::<bool>()
                + size_of::<Option<String>>(),
            per_item: false,
        },
        // CONTROLS. One instance each, per shard, and the widest things in the engine. They are
        // in the table so the ranking below has something to rank them BELOW: if this module
        // ordered by width instead of by width x count, these two would head the list and the
        // whole exercise would point at the wrong structures.
        Budgeted {
            name: "ShardState (control: one per shard)",
            size: size_of::<crate::engine::state::ShardState>(),
            align: align_of::<crate::engine::state::ShardState>(),
            fields: 0,
            per_item: false,
        },
        Budgeted {
            name: "CoreIndex (control: one per shard)",
            size: size_of::<crate::engine::state::CoreIndex>(),
            align: align_of::<crate::engine::state::CoreIndex>(),
            fields: 0,
            per_item: false,
        },
    ]
}

/// THE BUDGET, PINNED. Every per-item width, with its field sum and its padding beside it.
///
/// The literals here and the `const _: () = assert!(size_of::<T>() == N)` beside each declaration
/// say the same thing twice on purpose. The const assertion is what stops a growth landing: it is
/// a BUILD failure, so it cannot be skipped, filtered out or marked ignored. This test is what
/// says WHY each number is what it is, and separates the two different wastes -- a field that is
/// wider than its range needs, and the bytes the aligner inserted between fields -- because they
/// do not have the same fix and one of them has no fix at this layer at all.
#[test]
fn every_per_item_structure_states_its_width_and_its_padding() {
    let rows = budget();
    // THE ANTI-SHRINK GUARD, WHICH CAUGHT THIS CHANGE AND IS NOW TWO-SIDED.
    //
    // It read `rows.len() >= 15` with the note that "a shrinking list is how a structure stops
    // being watched", and it did its job: three rows went when `ElementNameBlocks`, `ElementNameList`
    // and `ObjectBlockRefs` were deleted, the list went from 17 to 14, and the arm went red.
    //
    // IT IS NOT LOWERED TO 14. A `>=` is satisfied on whichever side an edit moves, so moving the
    // floor down to meet a shrink is the one repair that cannot fail again for the same reason.
    // The count is stated EXACTLY instead: a row added deliberately edits this number, and a row
    // that quietly disappears does not get to.
    //
    // 14 IS JUSTIFIED AND NOT MERELY MEASURED. The distinction this guard protects is between a
    // structure that stopped being watched and one that no longer EXISTS to watch, and only the
    // first is a defect. All three of the removed rows are gone from `engine_storage_state.rs` entirely -- an
    // object maps straight to its `BlockRefs`, which keeps its own row above -- so there is
    // nothing left for them to be watched for.
    assert_eq!(
        14,
        rows.len(),
        "the budget lists {} structures and should list 14: 17 before the three wrappers between \
         an object and its block refs were deleted, and a list that shrinks for any other reason \
         is how a structure stops being watched",
        rows.len()
    );

    println!(
        "{:<38} {:>6} {:>6} {:>7} {:>8}  {}",
        "structure", "size", "align", "fields", "slack", "counted per"
    );
    for row in &rows {
        println!(
            "{:<38} {:>6} {:>6} {:>7} {:>8}  {}",
            row.name,
            row.size,
            row.align,
            if row.fields == 0 { 0 } else { row.fields },
            if row.fields == 0 { 0 } else { row.padding() },
            if row.per_item { "stored item" } else { "shard or slab" }
        );
    }

    // --- The pinned widths. ---
    assert_eq!(16, size_of::<ElementEntry>(), "ElementEntry width moved");
    // 40, not the 56 it was before the entry stopped naming its element. The two `assert_ne!`
    // partners that stood below this are gone: they sat under an `assert_eq!` that panics first,
    // so they were unreachable on every change that could have fired them, and their messages
    // -- "BlockIndex is 39, so 40 is an upper bound here" -- asserted a reachability an
    // 8-aligned type does not have. The alignments are pinned below instead, where this
    // module's own `padding()` column is taken over them.
    // SIXTEEN, AND IT IS THE ADDRESS EXACTLY. The 24 this read was 19 bytes of field rounded
    // up to a multiple of eight, so five of every twenty-four were standing empty. The
    // spelling and the two flags moved into the flag word the address already carries, which
    // emptied the tail completely -- and a tail pays nothing until it reaches zero, because a
    // remainder of one byte rounds up the same whole word a remainder of three does.
    assert_eq!(16, size_of::<BlockIndex>(), "BlockIndex width moved");
    assert_eq!(24, size_of::<BlockIndexMap>(), "BlockIndexMap width moved");
    assert_eq!(96, size_of::<BucketNode>(), "BucketNode width moved");
    assert_eq!(16, size_of::<BlockLookupRef>(), "BlockLookupRef width moved");
    assert_eq!(24, size_of::<BlockRefs>(), "BlockRefs width moved");
    // THE THREE 40s THAT STOOD HERE ARE GONE WITH THEIR TYPES. `ElementNameBlocks`, `ElementNameList`
    // and `ObjectBlockRefs` were the wrappers between an object and its refs; the lookup now holds
    // a `BlockRefs` per object, so that is the width to pin -- pinned above as a bare equality,
    // because the `!= 23` / `!= 25` pair that stood here was dominated by it and unreachable for
    // an 8-aligned type besides.
    //
    // THE ALIGNMENTS, WHICH THE WIDTHS ABOVE DO NOT ENTAIL. A width pin admits every alignment
    // that divides it, and this module's `padding()` column is derived from the `align` each row
    // carries -- so the alignment is the premise of every padding figure printed above and was
    // pinned nowhere.
    assert_eq!(8, align_of::<BlockIndex>(), "BlockIndex alignment moved");
    assert_eq!(8, align_of::<BlockRefs>(), "BlockRefs alignment moved");
    assert_eq!(16, size_of::<ObjectIndex>(), "ObjectIndex width moved");
    assert_eq!(8, size_of::<DeletedObjectIndex>(), "DeletedObjectIndex width moved");
    assert_eq!(24, size_of::<DirtyKeySet>(), "DirtyKeySet width moved");
    assert_eq!(16, size_of::<WalResidentBlock>(), "WalResidentBlock width moved");
    // 104, NOT 120, BECAUSE AN ELEMENT NAME LEFT THE ROW. `IndexItem::element_name` was an
    // `Option<Arc<str>>`; `Arc<str>` is a fat pointer, so the option cost two whole words with its
    // discriminant in the pointer's niche, and those sixteen bytes are the whole of the step. It is
    // the SAME sixteen bytes, for the SAME reason, as the `BlockIndex` row's 56 -> 40 pinned above:
    // both structures held that one name, and they gave it up one step apart.
    //
    // THE EXACTNESS IS PINNED WHERE THE TYPE IS DECLARED, NOT HERE. `index_log.rs` carries
    // `size_of::<IndexItem>() == 104` with `!= 103` and `!= 105` beside it as const assertions the
    // build evaluates, so 104 is exact rather than a bound. A second bracketing pair here would be
    // dominated by the equality below and unreachable for an 8-aligned type besides -- the same
    // reason the note on the three 40s above gives for not keeping one.
    assert_eq!(104, size_of::<IndexItem>(), "IndexItem width moved");
    // The owner shard is a fifth optional u64, counted once per slab.
    assert_eq!(120, size_of::<SlabCatalogEntry>(), "SlabCatalogEntry width moved");
    assert_eq!(
        184,
        size_of::<BlockStoreSlabDescriptor>(),
        "BlockStoreSlabDescriptor width moved"
    );

    // --- The field sums, so a width change says whether it was a field or the aligner. ---
    for row in &rows {
        if row.fields == 0 {
            continue;
        }
        assert!(
            row.fields <= row.size,
            "{}: its fields add up to {} inside a {}-byte struct, which is impossible -- the \
             field list in this module has drifted from the declaration",
            row.name,
            row.fields,
            row.size
        );
    }

    // --- Non-vacuity: the padding arithmetic must discriminate, not report a constant. ---
    let with_padding = rows.iter().filter(|r| r.fields > 0 && r.padding() > 0).count();
    let without_padding = rows.iter().filter(|r| r.fields > 0 && r.padding() == 0).count();
    assert!(
        with_padding > 0 && without_padding > 0,
        "the padding column reports {with_padding} padded and {without_padding} unpadded \
         structures; with either at zero it is a constant and says nothing"
    );

    // --- The two named cases, so the classification itself is guarded. ---
    // WIDTH-BOUND: the fields fill the struct, so narrowing one can move it.
    let address = rows.iter().find(|r| r.name == "ElementEntry").expect("row");
    assert!(
        address.padding() < 8,
        "ElementEntry carries {} bytes of padding; at 8 or more it is alignment-bound and the \
         narrowing this module justifies would not have moved it",
        address.padding()
    );
    // ALIGNMENT-BOUND: a quarter of it is padding and no narrowing of either field helps.
    let lookup = rows.iter().find(|r| r.name == "BlockLookupRef").expect("row");
    assert_eq!(
        4,
        lookup.padding(),
        "BlockLookupRef is the worked example of an alignment problem: 12 bytes of field in 16. \
         If that is no longer true the module's own explanation is stale"
    );
}

// -------------------------------------------------------------------------------------------
// TRUNCATION. The two narrowed fields, at and past their boundary.
// -------------------------------------------------------------------------------------------

/// A LENGTH THAT DOES NOT FIT SATURATES; IT NEVER WRAPS.
///
/// This is the mutant that matters for this change. `length` was a `u64` and is a `u32`; the
/// conversion sits in `BlockAddress::from_parts`, which every construction goes through. A
/// conversion written `as u32` compiles, passes every existing test, and turns a 4 GiB length
/// into a small one -- a read that then returns the wrong bytes with no error anywhere. The
/// saturating form cannot do that: what comes back is larger than any length the encoder will
/// ever accept, so it reads as broken rather than as plausible.
///
/// `BLOCK_RECORD_LENGTH_MASK` is why this is a boundary and not a cliff: `encode_block_record`
/// REFUSES a record above 0x3FFF_FFFF bytes, so a real length is at most 2^30 plus a header --
/// a quarter of what the field now holds.
#[test]
fn a_length_that_does_not_fit_the_field_saturates_rather_than_wrapping() {
    let just_under = ElementEntry::from_parts(1, 0, u64::from(u32::MAX) - 1, None, None);
    assert_eq!(
        u64::from(u32::MAX) - 1,
        just_under.length(),
        "a length inside the field must round-trip exactly"
    );

    for over in [
        u64::from(u32::MAX) + 1,
        u64::from(u32::MAX) + 2,
        1u64 << 32,
        (1u64 << 32) + 7,
        u64::MAX,
    ] {
        let address = ElementEntry::from_parts(1, 0, over, None, None);
        assert_eq!(
            u64::from(u32::MAX),
            address.length(),
            "a length of {over} must saturate to {}, not wrap to {}",
            u32::MAX,
            over as u32
        );
        // The discriminating half: for every value whose low 32 bits are NOT already the
        // saturation value, truncation and saturation give different answers, and this is the
        // one that fails under `as u32`. `u64::MAX` is excluded because its low bits ARE
        // `u32::MAX`, so it cannot tell the two apart -- a case that passes either way is not a
        // test of which one ran.
        if over as u32 != u32::MAX {
            assert_ne!(
                over as u32 as u64,
                address.length(),
                "a length of {over} came back as its low 32 bits -- that is the truncation this \
                 field was narrowed under the promise of not doing"
            );
        }
    }

    // And the saturated value is outside what the encoder will ever produce, so it cannot be
    // mistaken for a real length.
    assert!(
        u64::from(u32::MAX) > u64::from(crate::block_store::BLOCK_RECORD_LENGTH_MASK),
        "the saturation value must sit above the largest length a record can hold, or a \
         saturated address is indistinguishable from a valid one"
    );
}

/// A BLOCK ID THAT DOES NOT FIT SATURATES TOO, and the field has four billion times the headroom
/// the write path allows: `encode_block_record` refuses a block id above `u16::MAX`.
#[test]
fn a_block_id_that_does_not_fit_the_field_saturates_rather_than_wrapping() {
    let real = ElementEntry::from_parts(1, 0, 64, Some(u64::from(u16::MAX)), None);
    assert_eq!(
        Some(u64::from(u16::MAX)),
        real.block_id(),
        "the largest block id the encoder accepts must round-trip exactly"
    );

    // A BLOCK ID ABOVE THE CEILING IS NOW REFUSED, NOT SATURATED, and the difference is the whole
    // reason the field could narrow to sixteen bits.
    //
    // `length` may saturate: `u32::MAX` is four times the largest length `encode_block_record`
    // accepts, so a saturated length is a value no writer could have produced and reads as broken.
    // `u16::MAX` IS the largest block id the encoder accepts, so saturating there would produce a
    // perfectly legal block id -- the LARGEST LEGAL BLOCK of the same object -- and
    // `decode_block_record`'s block-id arm, the one cross-check on a read that can actually fire,
    // would confirm it against that block's own record. That is the address-word hazard one level
    // down, so it takes the address word's answer: refuse.
    for over in [u64::from(u16::MAX) + 1, 1u64 << 33, u64::MAX] {
        let refused = ElementEntry::try_from_parts(1, 0, 64, Some(over), None)
            .expect_err("a block id of {over} must be refused, not narrowed");
        assert_eq!(
            Some(over),
            refused.block_id,
            "the refusal must name the block id that did not fit, not the address word"
        );
        assert!(
            refused.to_string().contains("does not fit the block id field"),
            "the refusal must say which half of the structure refused: {refused}"
        );
    }

    // AND THE VALUE THE OLD SATURATION COULD NOT DISTINGUISH IS STILL THE PROBE VALUE. `u64::MAX`
    // cannot test a narrowing: its low bits ARE the ceiling, so truncation and saturation agree on
    // it and an `as u16` write passes. A mutation run scored exactly that against the old 32-bit
    // field. `MAX + 1` is the value that kills it, in both directions.
    const OVER: u64 = (1u64 << 33) + 5;
    assert_ne!(
        u64::from(OVER as u16),
        u64::from(u16::MAX),
        "the probe value must distinguish truncation from a refusal, or this test cannot fail"
    );
    assert!(
        ElementEntry::try_from_parts(1, 0, 64, Some(OVER), None).is_err(),
        "the constructor must refuse a block id of {OVER}, not narrow it to {}",
        OVER as u16
    );

    // The setter is the second write path into the same field and has to agree with the first --
    // by panicking, which is the same doctrine `from_parts` uses for an out-of-range address word.
    let mut address = ElementEntry::from_parts(1, 0, 64, None, None);
    address.set_block_id(Some(u64::from(u16::MAX)));
    assert_eq!(
        Some(u64::from(u16::MAX)),
        address.block_id(),
        "the largest legal block id must still go through the setter"
    );
    address.set_block_id(None);
    assert_eq!(None, address.block_id(), "clearing the field must still clear it");
}

/// AND THE SETTER REFUSES TOO, which is the half a constructor test cannot reach.
///
/// `set_block_id` is the second write path into the same field. It panics rather than returning,
/// because every caller's value is bounded by construction -- the record decoder's comes off the
/// wire as a `u16` already -- and the doctrine is `from_parts`'s: a truncated block id names a
/// different block of the same object, so it is refused rather than narrowed.
#[test]
#[should_panic(expected = "does not fit the block id field")]
fn the_block_id_setter_refuses_a_value_the_encoder_would_refuse() {
    let mut address = ElementEntry::from_parts(1, 0, 64, None, None);
    address.set_block_id(Some((1u64 << 33) + 5));
}

/// THE CONTROL ON THE EXPLANATION: EXACTLY THE STRUCTURES THAT HOLD AN ADDRESS MOVED.
///
/// The mechanism claimed for this change is that `BlockAddress` lost eight bytes, and that every
/// structure holding one inline lost them with it. That predicts movement for THREE of the per-item
/// structures this module prices and NO movement for the rest -- so the rest are the control, and
/// "no movement" is 0.00% over a stated denominator rather than an absence of complaint.
///
/// WHY A CONTROL IS NEEDED HERE. Three widths moved in one change, and a reader has no way to tell a
/// change that narrowed an address from one that narrowed something all three happen to share. The
/// thirteen structures that do NOT hold an address are what separates the two: if any of them had
/// moved, the explanation would be wrong whatever the three did.
///
/// THREE AND NOT FIVE, AND THE ASSERTION IS WHAT SAID SO. `BlockIndexMap` and `BucketNode` held a
/// block entry -- and therefore an address -- INLINE until #1975 put the single block behind a pointer.
/// They are now 24 and 88 whatever the entry weighs, so they belong in the control group, and this
/// test reported the reclassification rather than absorbing it: it failed with `BlockIndexMap holds 1
/// address(es) inline and moved by 56 bytes, not 8`. That is the row landing in the wrong list, which
/// is the failure the `addresses` column exists to produce. What the eight bytes are worth in those
/// two structures is now a HEAP figure, measured in `inline_arm_trade.rs`: eight bytes on every entry
/// slot in the request column, and -324.44 B a bucket on the chunk column at the shipped routing
/// range and 40,000 records, where every bucket holds a block LIST.
///
/// THE WIDTHS ARE READ, NOT WRITTEN DOWN. Each row states how many addresses the structure holds,
/// and the assertion is that the structures holding one are exactly the ones whose width is
/// consistent with the eight bytes -- so a structure that started holding an address would land in
/// the wrong list rather than quietly widening.
///
/// rust-internal: reads the engine's own declarations, no product behaviour
#[test]
fn only_the_structures_that_hold_an_address_moved() {
    // (name, width now, width before this change, addresses held inline)
    //
    // The "before" column is history and is written down; every "now" is read off the type. A row
    // whose two columns differ by anything but 8 x addresses is a row this change did not explain.
    //
    // THE COLUMN IS RELATIVE TO THE LATEST CHANGE, NOT TO THE OLDEST. It read 32 / 72 / 168 while
    // the previous step was the one being explained; those are now two steps back, and leaving them
    // would make each holder row report a delta of 16 and fail as "something else moved with it".
    // The step this column explains is `object_id` leaving the address: 24 -> 16, 64 -> 56,
    // 160 -> 152.
    let rows: Vec<(&str, usize, usize, usize)> = vec![
        ("ElementEntry", size_of::<ElementEntry>(), 24, 1),
        ("BlockIndex", size_of::<BlockIndex>(), 64, 1),
        ("IndexItem", size_of::<crate::index_log::IndexItem>(), 160, 1),
        // Held an address inline until #1975 boxed the single-block arm; 24 and 88 whatever the
        // entry weighs now, so they are control rows and not holder rows.
        ("BlockIndexMap", size_of::<BlockIndexMap>(), 24, 0),
        // 96 AND 96, AND THE `before` COLUMN MOVED WITH IT. This row's claim is that a structure
        // holding no `ElementEntry` inline did not move when the address shed -- and it did not.
        // What moved it since is a DIFFERENT change, named rather than absorbed: the node gained
        // one word, `tombstone_elements`, when a removal's element name left the block entries. So
        // both columns are 96 and the row still says what it was written to say; freezing the
        // `before` at 88 would have made this arm report an address defect for a field that holds
        // no address.
        ("BucketNode", size_of::<BucketNode>(), 96, 0),
        ("BlockLookupRef", size_of::<BlockLookupRef>(), 16, 0),
        ("BlockRefs", size_of::<BlockRefs>(), 24, 0),
        ("ObjectIndex", size_of::<ObjectIndex>(), 16, 0),
        ("DeletedObjectIndex", size_of::<DeletedObjectIndex>(), 8, 0),
        ("DirtyKeySet", size_of::<DirtyKeySet>(), 24, 0),
        ("WalResidentBlock", size_of::<WalResidentBlock>(), 16, 0),
        ("SlabCatalogEntry", size_of::<SlabCatalogEntry>(), 120, 0),
        (
            "BlockStoreSlabDescriptor",
            size_of::<BlockStoreSlabDescriptor>(),
            184,
            0,
        ),
        // THREE CONTROL ROWS ADDED TO REPLACE THE THREE THE ELEMENT NAME COLLAPSE DELETED, AND THE
        // FLOOR BELOW IS NOT LOWERED TO MEET THE SHRINK.
        //
        // `ElementNameBlocks`, `ElementNameList` and `ObjectBlockRefs` were control rows here, all
        // three at 40 and all three holding no address. Deleting them took the control group from
        // 13 to 10 and failed the `control >= 12` guard -- correctly, because that guard's reason
        // is about the control's POWER: "below twelve the control cannot distinguish 'nothing else
        // moved' from 'nothing else was looked at'". That reason has nothing to do with which
        // types happen to exist, so lowering the floor would weaken exactly what it protects while
        // making the arm green. The group is refilled instead.
        //
        // Each of these holds no `ElementEntry` inline, so each predicts NO movement, and each has
        // its own `const _: () = assert!(size_of::<T>() == N)` beside its declaration in `engine_storage_state.rs`
        // -- so the literal in the `before` column here is cross-checked by the build rather than
        // being a second, driftable copy of the width.
        ("ModelKey", size_of::<ModelKey>(), 16, 0),
        ("BucketTtl", size_of::<BucketTtl>(), 8, 0),
        ("BucketFlags", size_of::<BucketFlags>(), 1, 0),
    ];

    // DENOMINATORS FIRST, both of them.
    let holders = rows.iter().filter(|row| row.3 > 0).count();
    let control = rows.iter().filter(|row| row.3 == 0).count();
    assert_eq!(
        3, holders,
        "the mechanism predicts movement for the three structures holding an address inline; this \
         list names {holders}. `BlockIndexMap` and `BucketNode` were holders until #1975 boxed the \
         single-block arm -- if either is a holder again, the entry is back inside the node"
    );
    assert!(
        control >= 12,
        "only {control} structures in the control group. Below twelve the control cannot \
         distinguish \"nothing else moved\" from \"nothing else was looked at\" -- and it gained two \
         when #1975 took the block entry out of the node"
    );

    println!("=== what moved, and what the mechanism says should not have ===");
    let mut moved = 0usize;
    for (name, now, before, addresses) in &rows {
        let delta = *before as i64 - *now as i64;
        println!(
            "  {name:<26} {before:>5} -> {now:>5}  ({delta:>+3}) addresses inline {addresses}"
        );
        if delta != 0 {
            moved += 1;
        }
        if *addresses == 0 {
            assert_eq!(
                *before, *now,
                "{name} holds no `ElementEntry` inline and moved from {before} to {now}. The \
                 mechanism this change claims predicts no movement here, so either the claim is \
                 wrong or this structure has started holding an address"
            );
        } else {
            // WHAT A LATER, UNRELATED CHANGE ALSO TOOK. The `before` column is the width before
            // the address shed, and this row's claim is about the shed alone. A structure that
            // has since lost bytes for another reason would make the delta disagree and fail
            // saying "something else moved with it" -- true, but it reads as an address defect.
            // So the other mover is NAMED and subtracted, and the address claim stays checked
            // against a live `size_of` rather than being frozen into a constant or restated as a
            // width the struct never had.
            let later = match *name {
                // `object_key` and `element_name` became the shared names the resident entry
                // holds: two 24-byte owned strings became a 16-byte pointer each (16 B). And
                // `block_id` and `size` left as fields because both were derivations of the
                // address, which takes two more whole words (16 B) out of the eight-aligned
                // group. `in_log` left too and is worth nothing here: it was a tail bool the
                // aligner was already padding, so the tail went 7 -> 6 of 8. None of this is
                // the address shed, so all 32 are named and subtracted.
                //
                // AND SIXTEEN MORE, BECAUSE THE ELEMENT NAME THEN LEFT THIS ROW TOO. The
                // `element_name` the paragraph above names as a name this row SHARED with the
                // resident entry is now gone from both. It was an `Option<Arc<str>>` in the
                // eight-aligned group -- a fat pointer plus a niche discriminant, so two whole
                // words -- and it is the whole of this row's 120 -> 104. 32 + 16 = 48.
                //
                // THIS ROW AND THE `BlockIndex` ROW BELOW NOW CARRY THE SAME KIND OF TERM FOR THE
                // SAME KIND OF REASON: one structure each, both of which held that one name, each
                // subtracting its own sixteen bytes so the ADDRESS claim stays checked against a
                // live `size_of` instead of being frozen into a constant. Without this term the row
                // would fail saying "something else moved with it unaccounted" -- true, and it
                // would read as an address defect.
                "IndexItem" => 48i64,
                // THE ENTRY GAVE UP ITS ELEMENT NAME, SIXTEEN BYTES, AND THAT IS NOT THE ADDRESS
                // SHED EITHER. `BlockIndex::element_name` was an `Option<Arc<str>>` sitting in the
                // eight-aligned group; dropping it takes two whole words out, so this row's total
                // delta is 24 where the address alone accounts for 8. Named and subtracted here
                // for exactly the reason the comment above gives: without it the row would fail
                // saying "something else moved with it unaccounted" -- true, and it would read as
                // an address defect.
                //
                // AND SIXTEEN MORE AGAIN, BECAUSE THE ENTRY THEN GAVE UP ITS OWN COPY OF THE
                // IDENTITY. `BlockIndex::object_key` was an `Arc<str>` in the eight-aligned group
                // -- a fat pointer, two whole words -- so this row's total delta is 40 where the
                // address alone accounts for 8. The two name terms are named and subtracted for
                // one reason: without them the row fails saying "something else moved with it
                // unaccounted", which is true and reads as an address defect.
                //
                // AND EIGHT MORE, WHICH IS THE TAIL AND NOT THE ADDRESS. The spelling and the
                // two flags are no longer fields at all: five bits and two bits now sit in the
                // flag word the address lends its holder. Those three bytes of field were
                // nineteen inside a twenty-four-byte struct, so emptying the tail returned the
                // whole word the aligner was rounding up to -- 24 -> 16. That is a tail, not
                // an address, so it is named and subtracted here like the two names above it.
                // 16 + 16 + 8 = 40, and the address claim below stays checked against a live
                // `size_of`.
                "BlockIndex" => 40i64,
                _ => 0,
            };
            assert_eq!(
                8 * *addresses as i64,
                delta - later,
                "{name} holds {addresses} address(es) inline and moved by {delta} bytes, of which \
                 {later} is accounted to a later change, leaving {} and not {}. A structure \
                 holding one address loses exactly the eight bytes the address lost -- more means \
                 something else moved with it unaccounted, less means the address is not held \
                 inline",
                delta - later,
                8 * *addresses
            );
        }
    }
    assert_eq!(
        holders, moved,
        "{moved} of the {} structures moved and {holders} hold an address; the two sets have to be \
         the same set",
        rows.len()
    );
    println!(
        "  {moved} of {} structures moved, and they are exactly the {holders} that hold an address \
         inline; the other {control} are 0 bytes",
        rows.len()
    );
}

/// `set_length` IS A WRITE PATH, and a setter that quietly drops its write is invisible to every
/// test that only ever reads a length back out of a constructor.
///
/// The slab inspector is its one production caller -- it walks a slab and stamps each record's
/// framed length onto the address it reports -- so a no-op here makes an inspection report every
/// record as zero-length. A mutation run found this uncovered.
#[test]
fn setting_a_length_after_the_fact_writes_it_and_saturates_it() {
    let mut address = ElementEntry::from_parts(1, 0, 0, None, None);
    assert_eq!(0, address.length(), "it starts at the length it was built with");

    address.set_length(4_096);
    assert_eq!(4_096, address.length(), "the setter must actually write");

    address.set_length(17);
    assert_eq!(17, address.length(), "and must overwrite what was there");

    // The same discriminating value as above: low bits that are not the saturation value.
    const OVER: u64 = (1u64 << 33) + 5;
    address.set_length(OVER);
    assert_eq!(
        u64::from(u32::MAX),
        address.length(),
        "the setter must saturate, not keep the low 32 bits"
    );
}

/// THE STORED FORM DID NOT MOVE.
///
/// `BlockAddress` serializes through `BlockAddressWire`, which holds `length` as a `u64` and
/// `block_id` as an `Option<u64>` and is untouched by this change. That is what makes the
/// narrowing resident-only: an index written before it reads back identically, and an index
/// written after it is byte-identical to one written before. If this test fails, a stored format
/// has moved and the change is not what its own pull request says it is.
///
/// AND THEN IT MOVED, IN EXACTLY ONE SLOT, AND THIS TEST IS WHAT SAID SO.
///
/// The sentence above is the contract this test was written to hold, and it fired: `object_id` left
/// `BlockAddress`, so `From<BlockAddress> for BlockAddressWire` -- handed an address and nothing
/// else -- can no longer produce a value for `oi`, and the golden below now reads `"oi":null` where
/// it read a real id. Nothing but running this could have said so, which is why the test is restated
/// rather than deleted: it remains the tripwire, now pinned to the shape that is actually written.
///
/// WHAT PAYS FOR IT is `engine::SHARD_INDEX_FORMAT_VERSION` at 6 -- 4 was reserved while main held 3,
/// the tombstone took main to 5, and a stamp may only increase. The slot STAYS on the wire because
/// the index log packs this struct positionally and retiring it would shorten the array and refuse
/// every existing row; it is written empty because there is no identity in scope at the point it is
/// written. An old row carrying a real `oi` beside a `g` that agrees with it still DECODES -- both
/// sides of that cross-check come off the wire -- and then yields an address whose
/// `ADDRESS_HAS_GENERATION` bit is set while `generation()` answers `None`. The stamp refusing the
/// load is the only point at which that is visible, and `block_entry_names::
/// a_store_stamped_with_the_wrong_struct_version_is_refused_before_it_is_decoded` drives it.
///
/// THE EARLIER NOTE, KEPT because it is the other half of the same slot's history: `generation`
/// became DERIVED as `block_id.or(object_id)` rather than stored, and for every address the engine
/// then produced the spelling was unchanged, because every production constructor already passed
/// exactly that expression. The fixture's independent generation was what had to move that time.
#[test]
fn the_stored_form_moved_in_one_slot_and_the_version_stamp_pays_for_it() {
    // THE SLAB AND THE OFFSET AT THEIR ADDRESSABLE MAXIMUMS, taken from the constants rather than
    // written as a literal. This fixture used to carry a slab id of 9,876,543,210 -- above 2^32 --
    // to state that the stored form kept 64-bit slab coordinates whatever the resident fields did.
    // That premise is GONE: the two coordinates are now the two halves of one 32/32 word, so a
    // slab id that large is refused rather than stored, and the largest one there is is what this
    // pins instead.
    let slab = crate::block_store::MAX_ADDRESSABLE_BLOCK_SLAB_ID;
    let offset = crate::block_store::MAX_ADDRESSABLE_BLOCK_OFFSET;
    let address = ElementEntry::from_parts(
        slab,
        offset,
        1_048_576,
        Some(7),
        Some(0xDEAD_BEEF_CAFE_F00D),
    );
    let word = crate::block_store::make_block_address_word(slab as u32, offset as u32);
    let json = serde_json::to_string(&address).expect("an address serializes");
    // `rs` AND `h` ARE GONE, and `g` is the only optional slot left. They used to be written as
    // nil because the index log packs this struct positionally and a field that vanishes when
    // empty moves every field behind it. Neither was ever read, and a slot carrying no meaning
    // does not need holding open: `block_store::shorter_struct_against_an_existing_row` measures
    // that a positional row LONGER than the struct decoding it is refused by length rather than
    // reinterpreted, so a retired dead slot cannot shift anything silently.
    //
    // `g` stays because its PRESENCE is the meaning -- it becomes `ADDRESS_HAS_GENERATION` -- and
    // the named served-index path would drop it in silence, which needs the format-version stamp
    // rather than this reasoning.
    // `oi` IS WRITTEN NULL, AND THAT IS THE MOVE. The address was built WITH an object id -- the
    // parameter is still there and its presence still decides `has_generation` -- and the wire
    // cannot carry the value because the struct no longer holds one to carry.
    assert_eq!(
        format!("{{\"a\":{word},\"l\":1048576,\"pi\":7,\"oi\":null,\"g\":7}}"),
        json,
        "the stored spelling of an address moved AGAIN, beyond the one slot this change moved"
    );
    // AND THE SLOT IS STILL THERE, which is a separate fact from what it holds: a positional row
    // that lost a field shifts every field behind it, so `oi` being PRESENT and null is what keeps
    // the index log readable.
    assert!(
        json.contains("\"oi\":"),
        "the `oi` slot must stay on the wire even written empty, or the index log's positional \
         rows shift: {json}"
    );
    assert!(
        !json.contains("\"ps\"") && !json.contains("\"o\":"),
        "the split slab id and offset are still being written: {json}"
    );
    let back: ElementEntry = serde_json::from_str(&json).expect("it reads back");
    assert_eq!(address, back, "an address must round-trip through its stored form");
    assert_eq!(
        (back.block_slab_id(), back.offset()),
        (slab, offset),
        "the packed word did not unpack to the two numbers that went into it"
    );

    // A stored length or block id above the resident field is already outside what the encoder
    // can have written, so reading one is reading a corrupt index. It must come back saturated,
    // never truncated: a truncated length is a plausible number and a saturated one is not.
    // NO generation key here, deliberately. Besides the saturation it was written for, this
    // is the shape of an index written before the generation existed: an identity and no
    // generation at all. It must LOAD, and it must not acquire one.
    // A STORED LENGTH ABOVE THE RESIDENT FIELD SATURATES; A STORED BLOCK ID IS REFUSED. The two are
    // not the same case and this is where the difference is driven: `u32::MAX` is four times the
    // largest length the encoder accepts, so a saturated length is a value no writer could have
    // produced and reads as broken. `u16::MAX` IS the largest block id it accepts, so a saturated
    // one is a legal block id for a different block of the same object -- which
    // `decode_block_record`'s block-id arm would then confirm against that block's own record.
    //
    // NO generation key here, deliberately. Besides the saturation it was written for, this is the
    // shape of an index written before the generation existed: an identity and no generation at all.
    // It must LOAD, and it must not acquire one.
    let wide_length = "{\"a\":4294967296,\"l\":4294967296}";
    let read: ElementEntry =
        serde_json::from_str(wide_length).expect("a wide stored length still loads");
    assert_eq!(u64::from(u32::MAX), read.length(), "a wide stored length saturates");
    assert_eq!(
        None,
        read.generation(),
        "an index that stored no generation must not acquire one when the field is derived"
    );

    let wide_block_id = "{\"a\":4294967296,\"l\":64,\"pi\":4294967296}";
    let refusal = serde_json::from_str::<ElementEntry>(wide_block_id)
        .expect_err("a stored block id above the field's ceiling must be REFUSED, not narrowed");
    assert!(
        refusal.to_string().contains("does not fit the block id field"),
        "the refusal must name the block id rather than the address word: {refusal}"
    );

    // AND THE LARGEST LEGAL ONE STILL LOADS, or the refusal above is a ceiling set too low.
    let at_ceiling = "{\"a\":4294967296,\"l\":64,\"pi\":65535}";
    let read: ElementEntry =
        serde_json::from_str(at_ceiling).expect("the encoder's own ceiling must load");
    assert_eq!(Some(u64::from(u16::MAX)), read.block_id());
}

// -------------------------------------------------------------------------------------------
// WHAT THEY COST, AT TWO CORPUS SIZES.
// -------------------------------------------------------------------------------------------

/// How many of each structure a seeded shard actually holds.
#[derive(Default)]
struct ItemCounts {
    records: usize,
    bucket_nodes: usize,
    block_index_entries: usize,
    model_map_addresses: usize,
    object_block_refs: usize,
    block_lookup_refs: usize,
    dirty_key_sets: usize,
    wal_resident_blocks: usize,
}

impl ItemCounts {
    /// Every resident `BlockAddress`: the one each model-map entry holds, plus the one inside
    /// every block-index entry. The two are separate copies of the same address, which is why
    /// this structure's count is roughly twice the record count rather than equal to it.
    fn block_addresses(&self) -> usize {
        self.model_map_addresses + self.block_index_entries
    }
}

fn count_items(shard: &crate::engine::state::ShardState) -> ItemCounts {
    let mut counts = ItemCounts::default();
    counts.model_map_addresses = shard.strings().len()
        + shard.features().values().map(|series| series.len()).sum::<usize>()
        + shard.bucket_index.hashes.values().map(|fields| fields.len()).sum::<usize>()
        + shard.bucket_index.sets.values().map(|members| members.len()).sum::<usize>()
        + shard.bucket_index.zsets.values().map(|members| members.len()).sum::<usize>()
        + shard.bucket_index.lists.values().map(|items| items.len()).sum::<usize>();
    counts.records = shard.strings().len() + shard.features().values().map(|s| s.len()).sum::<usize>();
    counts.bucket_nodes = shard.bucket_index.bucket_map.len();
    counts.block_index_entries = shard
        .bucket_index
        .bucket_map
        .values()
        .map(|bucket| bucket.block_index.len())
        .sum();
    counts.object_block_refs = shard.bucket_index.every_object_with_refs().count();
    counts.block_lookup_refs = shard
        .bucket_index
        .every_object_with_refs()
        .map(|(_, _, entry)| entry.len())
        .sum();
    // One `DirtyKeySet` per dirty BUCKET, and the measured distribution is one key per bucket at
    // both corpus sizes -- `every_dirty_bucket_holds_its_one_key_inline` walks the shard and
    // reports it. So the dirty-object count is the set count here, and the comment says which
    // measurement that leans on rather than assuming it.
    counts.dirty_key_sets = shard.dirty_objects.len();
    counts.wal_resident_blocks = shard.wal_resident_blocks.len();
    counts
}

/// THE MEASUREMENT. `size_of` x count, at two corpus sizes ten times apart.
///
/// Ranked by the product, which is the only ranking that answers the question this module asks.
/// `BlockStoreSlabDescriptor` is the reason: it is 184 bytes against `BlockLookupRef`'s 16, and a
/// store holding a gigabyte of blocks has ONE of it and eighty thousand of the other.
///
/// A per-item figure that is FLAT across the two corpus sizes is what makes the total multiply
/// out to any scale. One that grows is a finding in itself, and the per-structure rows say which
/// structure grew.
///
/// THE STORE PATH LENGTH IS HELD CONSTANT across the two arms and asserted below: `tempfile`
/// names every directory with the same number of characters, and a path length that moved between
/// arms would move allocation counts with it.
#[test]
fn what_the_per_item_structures_cost_at_two_corpus_sizes() {
    let mut per_record: Vec<(&'static str, f64, f64)> = Vec::new();
    let mut path_lengths: Vec<usize> = Vec::new();

    for (label, strings_n, series_keys, series_points) in [
        ("8,000 records", 4_000usize, 4usize, 1_000usize),
        ("80,000 records", 40_000usize, 40usize, 1_000usize),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        path_lengths.push(dir.path().as_os_str().len());
        let engine = budget_engine(dir.path());
        budget_seed(&engine, strings_n, series_keys, series_points);

        engine.shards.with_state(1, |state| {
            let shard = state.expect("shard is loaded");
            let counts = count_items(shard);

            // --- Denominators, asserted before anything divides by them. ---
            assert_eq!(
                strings_n + series_keys * series_points,
                counts.records,
                "denominator: the shard must hold every record seeded"
            );
            assert!(
                counts.bucket_nodes > 0,
                "denominator: no routing buckets, so every per-bucket figure below is a zero that \
                 means nothing"
            );
            assert!(
                counts.block_index_entries > 0,
                "denominator: no block-index entries, so the structure this module is about is absent"
            );
            assert!(
                counts.object_block_refs > 0 && counts.block_lookup_refs > 0,
                "denominator: the object lookup is empty"
            );

            let rows: Vec<(&'static str, usize, usize)> = vec![
                ("ElementEntry", size_of::<ElementEntry>(), counts.block_addresses()),
                ("BucketNode", size_of::<BucketNode>(), counts.bucket_nodes),
                ("BlockIndex (inside BucketNode)", size_of::<BlockIndex>(), counts.block_index_entries),
                ("BlockLookupRef", size_of::<BlockLookupRef>(), counts.block_lookup_refs),
                ("BlockRefs (one per object in the lookup)", size_of::<BlockRefs>(), counts.object_block_refs),
                ("DirtyKeySet", size_of::<DirtyKeySet>(), counts.dirty_key_sets),
                ("WalResidentBlock", size_of::<WalResidentBlock>(), counts.wal_resident_blocks),
            ];

            let mut ranked = rows.clone();
            ranked.sort_by_key(|(_, width, count)| std::cmp::Reverse(width * count));

            println!("\n=== {label}: per-item structures ranked by size_of x count ===");
            println!("  records={} buckets={} block entries={} model-map addresses={}",
                counts.records, counts.bucket_nodes, counts.block_index_entries,
                counts.model_map_addresses);
            println!(
                "  {:<32} {:>6} {:>10} {:>12} {:>12}",
                "structure", "width", "count", "total bytes", "per record"
            );
            let mut total = 0usize;
            for (name, width, count) in &ranked {
                let bytes = width * count;
                total += bytes;
                println!(
                    "  {:<32} {:>6} {:>10} {:>12} {:>12.2}",
                    name,
                    width,
                    count,
                    bytes,
                    bytes as f64 / counts.records as f64
                );
            }
            println!(
                "  {:<32} {:>6} {:>10} {:>12} {:>12.2}",
                "TOTAL (structure payload only)",
                "",
                "",
                total,
                total as f64 / counts.records as f64
            );

            // BlockIndex is NOT added into the total separately: every block entry lives inside a
            // BucketNode's own `BlockIndexMap`, so its bytes are already inside the BucketNode row.
            // Counting it twice would report a win twice.
            let counted: usize = rows
                .iter()
                .filter(|(name, _, _)| *name != "BlockIndex (inside BucketNode)")
                .map(|(_, width, count)| width * count)
                .sum();
            for (name, width, count) in &rows {
                per_record.push((
                    name,
                    (width * count) as f64 / counts.records as f64,
                    counts.records as f64,
                ));
            }
            println!(
                "  payload without double-counting the nested block entries: {} B, {:.2} B/record",
                counted,
                counted as f64 / counts.records as f64
            );
        })
    }

    assert_eq!(
        2,
        path_lengths.len(),
        "both arms must have run, or the flatness claim below compares one arm with itself"
    );
    assert_eq!(
        path_lengths[0], path_lengths[1],
        "the store path length moved between arms ({} then {}); allocation counts move with it",
        path_lengths[0], path_lengths[1]
    );

    // --- Flatness. Every per-item figure must hold across a tenfold corpus. ---
    println!("\n=== flatness across a tenfold corpus ===");
    let half = per_record.len() / 2;
    for index in 0..half {
        let (name, small, _) = per_record[index];
        let (name_big, big, _) = per_record[index + half];
        assert_eq!(name, name_big, "the two arms reported structures in different orders");
        let ratio = if small > 0.0 { big / small } else { 1.0 };
        println!("  {name:<32} {small:>8.2} -> {big:>8.2} B/record  ({ratio:.3}x)");
        assert!(
            ratio < 1.25,
            "{name} costs {small:.2} B/record at 8,000 records and {big:.2} at 80,000 ({ratio:.3}x) \
             -- it is growing with the corpus, which is a finding and not a budget"
        );
    }
}

fn budget_engine(dir: &std::path::Path) -> Arc<TemporalEngine> {
    let engine = Arc::new(TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    ));
    engine.load_shard(1);
    engine
}

fn budget_seed(engine: &TemporalEngine, strings_n: usize, series_keys: usize, series_points: usize) {
    for chunk_start in (0..strings_n).step_by(1_000) {
        let commands = (chunk_start..(chunk_start + 1_000).min(strings_n))
            .map(|i| Command::StringSet {
                key: format!("s{i}"),
                value: vec![b'v'; 32],
            })
            .collect::<Vec<_>>();
        if commands.is_empty() {
            continue;
        }
        let response = engine.batch_execute(crate::types::BatchExecuteRequest {
            shard_id: 1,
            commands,
        });
        assert!(response.status.ok, "string seed must ack: {:?}", response.status);
    }
    for k in 0..series_keys {
        for chunk_start in (0..series_points).step_by(500) {
            let points = (chunk_start..(chunk_start + 500).min(series_points))
                .map(|t| crate::types::FeaturePoint {
                    timestamp_ms: 1_700_000_000_000 + t as u64,
                    value: vec![b'f'; 32],
                })
                .collect::<Vec<_>>();
            if points.is_empty() {
                continue;
            }
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::FeatureAppend {
                    key: format!("f{k}"),
                    points,
                },
            });
            assert!(response.status.ok, "feature seed must ack: {:?}", response.status);
        }
    }
}

// -------------------------------------------------------------------------------------------
// THE WIDEST PER-ITEM STRUCTURE, BYTE BY BYTE.
//
// `BucketNode` exists once per routing bucket, which is once per key that routes to a bucket of
// its own, and the ranking above puts it first at both corpus sizes. This section says what its
// bytes ARE -- every field with its own width and alignment, the sum beside `size_of`, and the
// slack named separately -- and then prices the three shapes that were considered for it and
// declined, so the decline is a number rather than an opinion.
// -------------------------------------------------------------------------------------------

/// One declared field of `BucketNode`.
///
/// The widths are `size_of` over the DECLARED types, never literals, so this table moves when the
/// declaration does instead of going quietly stale beside it.
struct Field {
    name: &'static str,
    ty: &'static str,
    size: usize,
    align: usize,
}

fn bucket_node_fields() -> Vec<Field> {
    macro_rules! field {
        ($name:literal, $ty:ty) => {
            Field {
                name: $name,
                ty: stringify!($ty),
                size: size_of::<$ty>(),
                align: align_of::<$ty>(),
            }
        };
    }
    vec![
        field!("routing_bucket", u32),
        field!("layout", BucketLayoutState),
        field!("flags", BucketFlags),
        field!("ttl_ms", BucketTtl),
        field!("dirty_generation", u64),
        field!("first_dirty_wal_sequence", u64),
        field!("first_dirty_index_log_sequence", u64),
        field!("object_index", ObjectIndex),
        field!("deleted_object_index", DeletedObjectIndex),
        field!("block_index", BlockIndexMap),
        field!("tombstone_elements", TombstoneElements),
    ]
}

/// EVERY BYTE OF THE BUCKET NODE, ACCOUNTED FOR.
///
/// Ten fields, their widths summed, and the difference against `size_of` named as what it is:
/// the aligner's, not any field's. The sum is the discriminating half. A width that is stated
/// without its field sum cannot tell a structure that is FULL from one that is half padding, and
/// those two want opposite fixes -- one wants a narrower field, the other cannot be helped by any
/// narrowing at all.
///
/// HOW RUST LAYS THIS OUT, and it is the whole explanation of the number. Fields reorder freely,
/// so the layout is two groups: everything of alignment 8 packs solid, and everything smaller
/// fills the tail, which is then rounded up to the struct's own alignment. Here that is 160 bytes
/// of eight-aligned field and 6 bytes of small field rounded to 8.
///
/// THE TAIL USED TO BE TEN BYTES AND THE RULE WRITTEN HERE WAS TOO STRONG. It said NOTHING in the
/// ten-byte tail could be narrowed to any effect, because the tail was already inside a rounding.
/// That is true of narrowing ONE field and it is what the per-field verdict below still says --
/// 9, 6 and 4 all round back to 16 -- but it was read as though it applied to the tail as a
/// whole, and it does not. Five `bool` became five BITS, four bytes left at once, and the tail
/// crossed the step: 10-in-16 became 6-in-8 and the structure lost eight bytes. The rule that
/// survives is the last clause, which was right all along: only a change that takes the tail to 8
/// bytes or fewer, or that takes a whole word out of the eight-aligned group, moves this
/// structure at all. Packing was such a change; narrowing any single tail field is not.
///
/// AND THE OTHER CLAUSE IS WHAT TOOK IT TO 168. `last_dump_sequence` was a whole word of the
/// eight-aligned group, and removing it takes that word out without touching the tail: 160 + 8.
/// Removed bytes LEAVE, where a narrowed field's bytes move into the tail and are handed straight
/// back at six -- which is why a removal crosses the step here and a narrowing does not.
#[test]
fn every_byte_of_the_bucket_node_is_accounted_for() {
    let fields = bucket_node_fields();
    assert_eq!(
        11,
        fields.len(),
        "the field table lists {} fields; `BucketNode` has eleven and a table that has drifted \
         from the declaration proves nothing about it",
        fields.len()
    );

    println!("\n=== BucketNode, field by field ===");
    println!("  {:<34} {:<20} {:>5} {:>6}", "field", "declared type", "size", "align");
    let mut eight_aligned = 0usize;
    let mut tail = 0usize;
    for field in &fields {
        println!(
            "  {:<34} {:<20} {:>5} {:>6}",
            field.name, field.ty, field.size, field.align
        );
        if field.align == align_of::<BucketNode>() {
            eight_aligned += field.size;
        } else {
            tail += field.size;
        }
    }
    let sum: usize = fields.iter().map(|field| field.size).sum();
    let size = size_of::<BucketNode>();
    let slack = size - sum;
    println!("  {:<34} {:<20} {:>5}", "SUM OF FIELDS", "", sum);
    println!("  {:<34} {:<20} {:>5}", "size_of::<BucketNode>()", "", size);
    println!(
        "  {:<34} {:<20} {:>5}   <- the aligner, not any field",
        "SLACK", "", slack
    );
    println!(
        "  groups: {eight_aligned} B of eight-aligned field + {tail} B of small field, the tail \
         rounded up to {}",
        size - eight_aligned
    );

    // 94 AND 96, NOT 86 AND 88, AND THE EXTRA WORD IS NAMED. `tombstone_elements` is the eleventh
    // field: ONE WORD, holding the element name of each tombstone this bucket carries, which the
    // block ENTRIES stopped carrying. It is `Option<Box<Vec<_>>>` rather than a `Vec` for exactly
    // the reason this table exists -- the node's count is the bucket count, so three words a
    // bucket to carry nothing in almost every bucket is not a trade and one word is.
    //
    // IT LANDED IN THE EIGHT-ALIGNED GROUP AND COST A WHOLE WORD. The tail was 6 rounded to 8 and
    // is untouched, so the slack is still 2 and the step is the full eight bytes: this structure
    // had no room to absorb it. Against it, `BlockIndex` -- one per BLOCK, which is what the index
    // is made of -- went 56 to 40. Eight bytes a bucket for sixteen bytes a block.
    assert_eq!(94, sum, "the fields of BucketNode add up to {sum}, not 94");
    assert_eq!(96, size, "BucketNode is {size} bytes wide, not 96");
    assert_eq!(2, slack, "BucketNode carries {slack} bytes of alignment slack, not 2");

    // The layout rule itself, asserted rather than described: the eight-aligned group packs
    // solid and the rest is one rounding.
    let align = align_of::<BucketNode>();
    assert_eq!(8, align, "BucketNode's alignment moved, and the arithmetic below assumes 8");
    // 80, AND EVERY BYTE THAT HAS EVER LEFT THIS STRUCTURE LEFT THIS GROUP -- none has come out of
    // the tail. In order: the address inside the inline block entry shed a derived `generation`;
    // `last_dump_sequence` left the node; that same address merged its slab id and its offset into
    // ONE WORD; the page entry's model spelling stopped being a sixteen-byte fat pointer to a string
    // from a closed set of seventeen, which was the first step to take TWO words at once (168 -> 152
    // -> 136); and then the block index stopped holding that entry INLINE at all, which took SEVEN
    // words in one step, 136 -> 80. The tail is still six because the five flags became five bits,
    // which is the other half of the structure entirely and no change to the block entry can reach it.
    // 88 AND NOT 80: the eight-aligned group gained `tombstone_elements`, one word, when a
    // removal's element name left the block entries for the bucket that holds them. It is the only
    // byte this structure has ever GAINED, and it came into the same group every earlier step came
    // out of -- which is why it cost a whole word rather than disappearing into the tail's rounding.
    assert_eq!(88, eight_aligned, "the eight-aligned group is {eight_aligned} B, not 88");
    assert_eq!(6, tail, "the tail group is {tail} B, not 6");
    assert_eq!(
        eight_aligned + tail.div_ceil(align) * align,
        size,
        "the two groups plus one rounding must reconstruct the width exactly, or the layout is \
         not what this test says it is"
    );

    // --- WIDTH OR ALIGNMENT, field by field, and the verdict is arithmetic. ---
    //
    // A field is a WIDTH candidate only if taking bytes off it takes bytes off the struct.
    // Inside the tail that is false until the tail itself drops past a multiple of the
    // alignment, and every field in the tail here is one byte or four.
    println!("\n=== which fields could move this structure, and which could not ===");
    for field in &fields {
        let verdict = if field.align < align {
            // In the rounding. Narrowing it cannot cross the boundary on its own -- but note
            // that REMOVING enough of them at once can, which is how the tail got to six.
            "ALIGNMENT -- inside a 6-in-8 rounding; narrowing it alone moves nothing"
        } else if field.size % align == 0 && field.size > align {
            "WIDTH -- a whole number of words, and every word of it is paid per bucket"
        } else {
            "WIDTH -- one word, and losing it would take a word off the struct"
        };
        println!("  {:<34} {}", field.name, verdict);
    }
    let tail_fields = fields.iter().filter(|field| field.align < align).count();
    assert_eq!(
        3,
        tail_fields,
        "three fields sit in the tail rounding -- the routing bucket, the layout and the packed \
         flag byte -- and this test found {tail_fields}"
    );
    let tail_bytes: usize = fields
        .iter()
        .filter(|field| field.align < align)
        .map(|field| field.size)
        .sum();
    assert!(
        tail_bytes.div_ceil(align) * align > tail_bytes,
        "the tail is {tail_bytes} B and fills its rounding exactly; the claim that narrowing a \
         tail field changes nothing is only true while it does not"
    );

    // --- THE BIGGEST SINGLE FIELD, AND IT IS NO LONGER THE BLOCK INDEX. ---
    //
    // This assertion used to read the other way: `block_index` held a whole block entry INLINE and
    // was over HALF the structure, which is what made it the field an accounting had to lead with.
    // The entry is behind a pointer now, so the block index is a quarter of the node and the widest
    // field is whichever the table says -- asserted to be found rather than named, so a future
    // narrowing moves it instead of leaving this comment describing the wrong one.
    let block = fields
        .iter()
        .find(|field| field.name == "block_index")
        .expect("block_index is a field of BucketNode");
    assert!(
        block.size * 2 < size,
        "the block index is {} of {size} bytes. It is supposed to be well under half the structure \
         now that its single-block arm holds a pointer rather than a whole entry; if it is over half \
         again, the inline entry has come back or another payload has joined it",
        block.size
    );
    let widest = fields
        .iter()
        .max_by_key(|field| field.size)
        .expect("BucketNode has fields");
    println!(
        "  widest field: {} at {} B of {size} ({:.1}% of the structure) -- the block index is {} B",
        widest.name,
        widest.size,
        100.0 * widest.size as f64 / size as f64,
        block.size
    );
    assert!(
        widest.size * 2 < size,
        "the widest single field is {} at {} B of {size}. No single field is supposed to dominate \
         this structure any more, and one that does is the next thing to account for",
        widest.name,
        widest.size
    );
}

// -------------------------------------------------------------------------------------------
// THE THREE SHAPES CONSIDERED AND DECLINED, PRICED.
//
// Each is a MIRROR: a struct built from the same field types, so it is a statement about widths
// and not a guess. `mirror_is_faithful` is the control -- it fails if a mirror stops describing
// the declaration, which is the only way these numbers could quietly become fiction.
// -------------------------------------------------------------------------------------------

/// The node as it stands. If this is not `size_of::<BucketNode>()` every mirror below is fiction.
#[allow(dead_code)]
struct MirrorLive {
    routing_bucket: u32,
    layout: BucketLayoutState,
    flags: BucketFlags,
    ttl_ms: BucketTtl,
    dirty_generation: u64,
    first_dirty_wal_sequence: u64,
    first_dirty_index_log_sequence: u64,
    object_index: ObjectIndex,
    deleted_object_index: DeletedObjectIndex,
    block_index: BlockIndexMap,
    // CARRIED BY EVERY MIRROR, so the DISTANCES below stay the prices. This module's own
    // rule: a mirror is the live declaration plus ONE historical difference, so a word the
    // live node gains has to be gained here too or every price is measured against a shape
    // this engine does not have.
    tombstone_elements: TombstoneElements,
}

/// The node as it was before #1958, with the countdown spending a word on its discriminant AND
/// the tombstone index spending sixteen bytes on a case it is almost never in.
#[allow(dead_code)]
struct MirrorWideTtl {
    routing_bucket: u32,
    layout: BucketLayoutState,
    dirty: bool,
    deleted: bool,
    meta_loaded: bool,
    loading: bool,
    in_memory: bool,
    ttl_ms: Option<u64>,
    dirty_generation: u64,
    first_dirty_wal_sequence: u64,
    first_dirty_index_log_sequence: u64,
    object_index: ObjectIndex,
    deleted_object_index: ObjectIndex,
    block_index: BlockIndexMap,
    // CARRIED BY EVERY MIRROR, so the DISTANCES below stay the prices. This module's own
    // rule: a mirror is the live declaration plus ONE historical difference, so a word the
    // live node gains has to be gained here too or every price is measured against a shape
    // this engine does not have.
    tombstone_elements: TombstoneElements,
}

/// The node immediately before this change: the live shape with the tombstone index still held
/// as the full enum.
#[allow(dead_code)]
struct MirrorWideTombstone {
    routing_bucket: u32,
    layout: BucketLayoutState,
    dirty: bool,
    deleted: bool,
    meta_loaded: bool,
    loading: bool,
    in_memory: bool,
    ttl_ms: BucketTtl,
    dirty_generation: u64,
    first_dirty_wal_sequence: u64,
    first_dirty_index_log_sequence: u64,
    object_index: ObjectIndex,
    deleted_object_index: ObjectIndex,
    block_index: BlockIndexMap,
    // CARRIED BY EVERY MIRROR, so the DISTANCES below stay the prices. This module's own
    // rule: a mirror is the live declaration plus ONE historical difference, so a word the
    // live node gains has to be gained here too or every price is measured against a shape
    // this engine does not have.
    tombstone_elements: TombstoneElements,
}

/// The five flags folded into one byte -- the shape that SHIPPED, held here as a control on the
/// live mirror rather than as a proposal.
#[allow(dead_code)]
struct MirrorPackedFlags {
    routing_bucket: u32,
    layout: BucketLayoutState,
    flags: u8,
    ttl_ms: BucketTtl,
    dirty_generation: u64,
    first_dirty_wal_sequence: u64,
    first_dirty_index_log_sequence: u64,
    object_index: ObjectIndex,
    deleted_object_index: DeletedObjectIndex,
    block_index: BlockIndexMap,
    // CARRIED BY EVERY MIRROR, so the DISTANCES below stay the prices. This module's own
    // rule: a mirror is the live declaration plus ONE historical difference, so a word the
    // live node gains has to be gained here too or every price is measured against a shape
    // this engine does not have.
    tombstone_elements: TombstoneElements,
}

/// The node immediately BEFORE this change: the same fields with the five flags as five
/// independent `bool`, which is ten bytes of tail rounded to sixteen.
#[allow(dead_code)]
struct MirrorLooseFlags {
    routing_bucket: u32,
    layout: BucketLayoutState,
    dirty: bool,
    deleted: bool,
    meta_loaded: bool,
    loading: bool,
    in_memory: bool,
    ttl_ms: BucketTtl,
    dirty_generation: u64,
    first_dirty_wal_sequence: u64,
    first_dirty_index_log_sequence: u64,
    object_index: ObjectIndex,
    deleted_object_index: DeletedObjectIndex,
    block_index: BlockIndexMap,
    // CARRIED BY EVERY MIRROR, so the DISTANCES below stay the prices. This module's own
    // rule: a mirror is the live declaration plus ONE historical difference, so a word the
    // live node gains has to be gained here too or every price is measured against a shape
    // this engine does not have.
    tombstone_elements: TombstoneElements,
}

/// The two transient log claims moved out of the node into a side map of dirty buckets.
#[allow(dead_code)]
struct MirrorHoistedClaims {
    routing_bucket: u32,
    layout: BucketLayoutState,
    flags: BucketFlags,
    ttl_ms: BucketTtl,
    dirty_generation: u64,
    object_index: ObjectIndex,
    deleted_object_index: DeletedObjectIndex,
    block_index: BlockIndexMap,
    // CARRIED BY EVERY MIRROR, so the DISTANCES below stay the prices. This module's own
    // rule: a mirror is the live declaration plus ONE historical difference, so a word the
    // live node gains has to be gained here too or every price is measured against a shape
    // this engine does not have.
    tombstone_elements: TombstoneElements,
}

/// The inline block entry held behind a pointer instead.
///
/// ITS `Many` ARM IS THE SHIPPED LIST, which is what makes the only difference between this mirror
/// and the declaration the arm under discussion. It used to spell that arm as a `BTreeMap`, which
/// stopped being true at #1963 and went unnoticed because a tree header and a list header are both
/// 24 bytes -- a mirror can be stale in TYPE while agreeing in WIDTH, and this one was.
#[allow(dead_code)]
enum MirrorBoxedBlockIndexMap {
    Empty,
    One(u64, Box<BlockIndex>),
    Many(Vec<(u64, BlockIndex)>),
}

/// The block index WITH the inline single-block arm -- the shape that was dropped.
///
/// Kept beside the boxed one because the three shapes are what a proposal to bring the arm back
/// would have to argue between, and a shape that exists only as an absence cannot be priced.
/// `inline_arm_trade.rs` prices all three at both routing ranges.
#[allow(dead_code)]
enum MirrorInlineBlockIndexMap {
    Empty,
    One(u64, BlockIndex),
    Many(Vec<(u64, BlockIndex)>),
}

/// The node as it was before the single-block entry was boxed: every field the same, and the block index
/// still holding a whole entry inline.
#[allow(dead_code)]
struct MirrorInlineBlock {
    routing_bucket: u32,
    layout: BucketLayoutState,
    flags: BucketFlags,
    ttl_ms: BucketTtl,
    dirty_generation: u64,
    first_dirty_wal_sequence: u64,
    first_dirty_index_log_sequence: u64,
    object_index: ObjectIndex,
    deleted_object_index: DeletedObjectIndex,
    block_index: MirrorInlineBlockIndexMap,
    // CARRIED BY EVERY MIRROR, so the DISTANCES below stay the prices. This module's own
    // rule: a mirror is the live declaration plus ONE historical difference, so a word the
    // live node gains has to be gained here too or every price is measured against a shape
    // this engine does not have.
    tombstone_elements: TombstoneElements,
}

#[allow(dead_code)]
struct MirrorBoxedBlock {
    routing_bucket: u32,
    layout: BucketLayoutState,
    flags: BucketFlags,
    ttl_ms: BucketTtl,
    dirty_generation: u64,
    first_dirty_wal_sequence: u64,
    first_dirty_index_log_sequence: u64,
    object_index: ObjectIndex,
    deleted_object_index: DeletedObjectIndex,
    block_index: MirrorBoxedBlockIndexMap,
    // CARRIED BY EVERY MIRROR, so the DISTANCES below stay the prices. This module's own
    // rule: a mirror is the live declaration plus ONE historical difference, so a word the
    // live node gains has to be gained here too or every price is measured against a shape
    // this engine does not have.
    tombstone_elements: TombstoneElements,
}

/// WHAT EACH DECLINED SHAPE WOULD ACTUALLY BUY, IN BYTES PER BUCKET.
///
/// THE CONTROL COMES FIRST. `MirrorLive` is built from the same field types as the declaration
/// and has to agree with it exactly; if it does not, every other row here is describing a
/// structure this engine does not have, and the test says so rather than printing numbers.
///
/// THE ONE THAT WAS TAKEN. `MirrorWideTtl` is the shape before this change and `MirrorLive` is
/// the shape after: eight bytes, and they came off because the countdown stopped needing a word
/// for its discriminant. It is the only one of the four whose stored spelling does not move --
/// the countdown is one JSON key either way, and the serde impls unbias across it.
///
/// THE OTHER ONE THAT WAS TAKEN, AND IT WAS DECLINED HERE FIRST. Folding the five flags into a
/// byte is worth the same eight bytes. The decline was written on blast radius -- `dirty`,
/// `deleted`, `meta_loaded`, `loading` and `in_memory` are five keys of the stored index and 90
/// sites across the engine, and holding the stored spelling still means a hand-written
/// serializer for the node. Every clause of that was accurate and it still cost eight bytes a
/// bucket to believe. What made it payable was doing the rewrite from the COMPILER'S error
/// positions rather than from a grep: the flags became accessors of the same name, so the sites
/// are still `dirty` and `meta_loaded` to anything that reads this tree, and the enumeration ran
/// to zero errors rather than to zero sites of a shape -- which is what caught the four
/// multi-line assignments a line-oriented pass had quietly turned into reads.
///
/// THE ONE THAT WAS DECLINED ON WHERE THE COST WOULD GO. The two `#[serde(skip)]` log claims are
/// sixteen bytes and touch no stored shape at all, which makes them the cheapest bytes here to
/// reach -- but only if they move somewhere cheaper, and a side map keyed by bucket costs its own
/// key, its own pair and its own B-tree node for every bucket that is dirty. The measurement that
/// decides it is the dirty FRACTION, which the corpus probe prints; at the fraction this store
/// runs at it is not a win.
///
/// THE ONE THAT IS A LOSS, AND THE ONLY ONE WHOSE SIGN IS NOT OBVIOUS. Putting the inline block
/// entry behind a pointer takes the most off the struct of anything here -- and then pays it
/// back with interest, because almost every bucket holds exactly one block and would allocate for
/// it. The allocation is rounded up by the allocator, so the pair costs MORE than the inline form
/// it replaced, plus an indirection on every block read and an allocation on every bucket.
#[test]
fn what_each_declined_shape_of_the_bucket_node_would_cost() {
    // --- The control. Nothing below means anything without it. ---
    assert_eq!(
        size_of::<BucketNode>(),
        size_of::<MirrorLive>(),
        "the mirror of the live declaration is {} bytes against the declaration's {}; the mirrors \
         have drifted and every price below is fiction",
        size_of::<MirrorLive>(),
        size_of::<BucketNode>()
    );

    let live = size_of::<BucketNode>();
    let wide_ttl = size_of::<MirrorWideTtl>();
    let wide_tombstone = size_of::<MirrorWideTombstone>();
    let loose = size_of::<MirrorLooseFlags>();
    let packed = size_of::<MirrorPackedFlags>();
    let hoisted = size_of::<MirrorHoistedClaims>();
    let boxed = size_of::<MirrorBoxedBlock>();
    let inline_block = size_of::<MirrorInlineBlock>();

    println!("\n=== what each shape makes the node ===");
    println!("  {:<44} {:>5} {:>9}", "shape", "bytes", "vs live");
    for (name, bytes) in [
        ("the node as it stands", live),
        ("with the five flags back as five bools (before)", loose),
        ("with the tombstone index back at the full enum as well", wide_tombstone),
        ("with the countdown back at two words as well", wide_ttl),
        ("the packed-flag mirror, which must equal the live shape", packed),
        ("with the two transient log claims hoisted out", hoisted),
        ("with the block entry held INLINE again (before)", inline_block),
        ("with a single-block arm re-added, behind a pointer", boxed),
    ] {
        println!(
            "  {:<44} {:>5} {:>+9}",
            name,
            bytes,
            bytes as i64 - live as i64
        );
    }

    // --- The change this module documents. ---
    //
    // EVERY ABSOLUTE FIGURE HERE IS EIGHT BYTES LOWER THAN IT WAS, TWICE OVER, AND NO DIFFERENCE
    // MOVED. Each mirror is the live declaration plus one historical difference, so when the live
    // node loses a word every mirror loses it too -- and it has to, or the differences below would
    // be measured against a shape this engine does not have. `last_dump_sequence` left the
    // eight-aligned group whole, and the address inside the inline block entry merged its two slab
    // coordinates into one word out of that same group, which is the same reason the two earlier
    // eight-byte changes came out of it whole.
    // AND EVERY ABSOLUTE FIGURE IS NOW SEVENTY-TWO BYTES LOWER AGAIN, FOR THE SAME REASON AND ON
    // THE LARGEST STEP YET: the block index stopped holding its single entry inline. Every mirror here
    // carries `BlockIndexMap` (or a variant of it that differs only in the arm under discussion),
    // so all of them lost the same 72 bytes and not one DIFFERENCE below moved.
    assert_eq!(
        120, wide_ttl,
        "the shape before #1958 was 208 bytes, 200 once the address inside the inline block entry \
         shed its derived generation, 192 once the node stopped carrying a per-bucket \
         last_dump_sequence, 184 once that address merged its two slab coordinates, 168 once the \
         block entry's model spelling became one byte, and 112 once the block index stopped holding \
         that entry inline; it reads as {wide_ttl}, so the mirrors have drifted from the history \
         they claim to price"
    );
    assert_eq!(
        112, wide_tombstone,
        "the shape before #1961 was 200 bytes, 192 once the address shed its derived generation, \
         184 once the node stopped carrying a per-bucket last_dump_sequence, 176 once that address \
         merged its two slab coordinates, 160 once the block entry's model spelling became one byte, \
         and 104 once the block index stopped holding that entry inline; it reads as \
         {wide_tombstone}, so the eight bytes that change claims are not the eight bytes it took"
    );
    assert_eq!(96, live, "the node is {live} bytes, not 96");
    assert_eq!(
        104, loose,
        "the shape before the flags were packed was 184 bytes, 176 once the node stopped carrying a \
         per-bucket last_dump_sequence, 168 once the address inside the inline block entry merged \
         its two slab coordinates, 152 once that entry's model spelling became one byte, and 96 \
         once the block index stopped holding the entry inline -- this mirror holds the same block \
         index, so it moves with the live shape every time and the EIGHT BYTES BETWEEN THEM is \
         still what packing the flags is worth. Which is the point of pricing by the DISTANCE \
         between mirrors rather than by either width: FIVE changes to the block entry and its index \
         have moved both, and not one of them has moved this price. It reads as {loose}, so the row \
         that prices this change is not describing the shape it replaced"
    );
    assert_eq!(
        8,
        wide_tombstone - loose,
        "holding the tombstone index as one nullable pointer is priced at eight bytes a bucket, \
         against the loose-flag shape it was measured on; it measured {}",
        wide_tombstone - loose
    );

    // --- WHAT THIS CHANGE TOOK, and the control that says the mirror describes it. ---
    //
    // `MirrorPackedFlags` is built from a bare `u8` where the declaration now has `BucketFlags`.
    // They must come out the same width, or the newtype is costing something a byte does not.
    assert_eq!(
        live, packed,
        "the packed-flag mirror is {packed} B against the declaration's {live}; `BucketFlags` is \
         not laying out as the byte it wraps"
    );
    assert_eq!(
        8,
        loose - live,
        "folding the five flags into one byte is priced at eight bytes a bucket; it measured {}",
        loose - live
    );

    // --- The one still on the table. ---
    assert_eq!(
        16,
        live - hoisted,
        "hoisting the two transient claims is priced at sixteen bytes a bucket; it measured {}",
        live - hoisted
    );

    // --- WHAT THE INLINE ENTRY COST, AND WHY BOXING IT TURNED OUT TO BE THE ANSWER. ---
    //
    // THIS ROW USED TO PRICE A PROPOSAL AND NOW PRICES A CHANGE THAT HAPPENED. The block index held
    // its single block INLINE, and the row asked whether that entry should go behind a POINTER. The
    // answer was no, on a measurement, and the measurement was taken over a population where every
    // bucket held exactly one block -- which was a property of `load_shard` defaulting the routing
    // range to the whole `u32` keyspace, not of any workload. #1973 made 1023 the default, the
    // population inverted, and the entry went behind the pointer after all.
    //
    // AND THE INTERESTING READING IS THAT BOXING COSTS THE SAME WIDTH AS DROPPING THE ARM. Measured,
    // a boxed single-block arm lays out in the SAME bytes as a two-arm shape with no single-block case
    // at all -- the compiler finds room for the third tag without growing the enum -- so boxing
    // recovers exactly the width dropping would. The two are separated by the HEAP, not by the
    // struct: a boxed entry is one allocation of the entry's own size, and a one-entry list is one
    // allocation of the growth policy's first block. `inline_arm_trade.rs` measures both at both
    // routing ranges in both allocator columns rather than ranking them here.
    //
    // THE CHUNK FIGURE STAYS DERIVED, WHICH IS #1974's CORRECTION AND IT SURVIVES THIS CHANGE. It
    // was the literal 112 that a 104-byte entry needed, and the entry has been 88 and is now 72 --
    // so the literal had been describing a shape this engine did not have for two changes. glibc
    // serves a request from a chunk of `max(32, round_up(request + 8, 16))`, and #1969 corrected
    // that to a FLOOR rather than an equality: a 104-byte request read 128 against the documented
    // 112. It is a FLOOR that is wanted here, and it is printed rather than added to a struct width,
    // because the pair arithmetic that used to consume it was pricing a proposal that has since been
    // taken.
    const ALLOCATOR_CHUNK_FOR_A_BLOCK_ENTRY: usize =
        if size_of::<BlockIndex>() + 8 < 32 { 32 } else { (size_of::<BlockIndex>() + 8 + 15) / 16 * 16 };
    assert!(
        ALLOCATOR_CHUNK_FOR_A_BLOCK_ENTRY >= size_of::<BlockIndex>(),
        "the derived chunk floor is {ALLOCATOR_CHUNK_FOR_A_BLOCK_ENTRY} B for a {} B entry, which is \
         below the entry itself and would under-price every boxed arm",
        size_of::<BlockIndex>()
    );
    assert_eq!(
        inline_block - live,
        size_of::<MirrorInlineBlockIndexMap>() - size_of::<BlockIndexMap>(),
        "the node's saving must be exactly the block index's: it is {} B against the index's {} B, \
         so something other than the arm moved between these two mirrors",
        inline_block - live,
        size_of::<MirrorInlineBlockIndexMap>() - size_of::<BlockIndexMap>()
    );
    assert!(
        inline_block > live,
        "the node with the entry held inline is {inline_block} B against the shipped {live} B; if \
         the two are equal the inline entry was never costing width and the change that boxed it \
         bought nothing"
    );
    println!(
        "\n  boxing the inline entry took the node {inline_block} -> {live} B ({:+} B a bucket), \
         which is exactly the block index's own {} -> {} B",
        live as i64 - inline_block as i64,
        size_of::<MirrorInlineBlockIndexMap>(),
        size_of::<BlockIndexMap>()
    );
    assert_eq!(
        live, boxed,
        "re-adding a boxed single-block arm reads as {boxed} B against the shipped {live} B. \
         Measured, the two lay out identically -- the third arm's tag rides the same niche -- and if \
         they have separated then boxing has started to cost or save width on its own and this row \
         is no longer describing why the two were decided on the heap instead"
    );
    assert!(
        boxed < inline_block,
        "a boxed arm is {boxed} B against {inline_block} B held inline; boxing is supposed to \
         recover the width, which is what made it a candidate at all"
    );
    println!(
        "  re-adding that arm BOXED would cost {boxed} B -- the SAME width as the shipped shape, \
         so the two differ only on the heap: a boxed entry is one allocation of {} B, a one-entry \
         list is one allocation of the growth policy's first block",
        size_of::<BlockIndex>()
    );
    println!(
        "  the block entry is {} B and its derived chunk FLOOR is \
         {ALLOCATOR_CHUNK_FOR_A_BLOCK_ENTRY} B; what a chunk holding one actually costs is READ from \
         the allocator in `inline_arm_trade.rs`, over the real bucket population, rather than \
         assumed here -- a carried chunk figure is how a published byte table in this campaign got \
         its sign wrong",
        size_of::<BlockIndex>()
    );
}

// -------------------------------------------------------------------------------------------
// THE STORED SHAPE, DRIVEN IN BOTH DIRECTIONS.
// -------------------------------------------------------------------------------------------

/// A bucket node with every field set to something distinguishable, for the wire tests.
fn wire_fixture(ttl_ms: Option<u64>) -> BucketNode {
    BucketNode {
        wal_address_absence: Default::default(),
        routing_bucket: 7,
        layout: BucketLayoutState::SingleBlockObject,
        flags: BucketFlags::default().with(BucketFlags::DIRTY, false).with(BucketFlags::DELETED, false).with(BucketFlags::META_LOADED, true).with(BucketFlags::LOADING, false).with(BucketFlags::IN_MEMORY, true),
        ttl_ms: BucketTtl::from_ms(ttl_ms),
        dirty_generation: 3,
        first_dirty_wal_sequence: 41,
        first_dirty_index_log_sequence: 42,
        object_index: [42u64].into_iter().collect(),
        deleted_object_index: DeletedObjectIndex::default(),
        block_index: BlockIndexMap::default(),
        // NO TOMBSTONE IN THIS FIXTURE, so the wire tests measure the ordinary node: the key is
        // skipped when the rows are empty, which is what keeps a bucket that has never had a
        // removal spelling exactly what it always did.
        tombstone_elements: TombstoneElements::default(),
    }
}

/// THE STORED SPELLING OF A BUCKET NODE DID NOT MOVE.
///
/// # THE GOLDEN BELOW WAS RE-CAPTURED FOR THE WRITER FLIP, AND THAT IS NOT THIS TEST'S SUBJECT
///
/// The bytes held here said `page_index` where the node now writes `block_index`. That key moved
/// under the page-to-block writer flip -- a separate, STAMPED change -- and this golden was left
/// behind by it, so the module read FAILED on main while the advisory lib step reported nothing.
/// Two tests in this file carried it, six literals between them.
///
/// The claim this test makes is about the TTL COUNTDOWN, which is the field its own change
/// touched, and that claim is untouched: the countdown is still written identically whether it
/// is held biased in memory or not. A key renamed deliberately elsewhere, with a stamp, is not
/// a counter-example to it -- so the golden is corrected rather than the subject rewritten.
///
/// WHAT THIS SAYS ABOUT THE GUARD. A byte golden is only as current as the last writer that
/// moved, and nothing here ties the two together: neither of these test names is pinned in CI,
/// and the suite that would have run them carries `continue-on-error`. So a writer flip can
/// leave a golden stale and no gate says so. The fix for that is a pinned name, not a comment.
///
/// This is the constraint the whole subject runs into, and it is why the accounting above ends
/// where it does: `BucketNode` is written into the shard index, so its field names ARE a stored
/// format and a resident-layout change that alters one of them is not a resident-layout change.
///
/// The countdown is the one field this change touched, and it is held differently in memory and
/// written identically to disk. Both directions are DRIVEN rather than argued:
///
///   * NEW WRITE. The node serializes to the exact bytes below -- `ttl_ms` as a bare number or
///     `null`, in the same position, with no key added and none removed.
///   * OLD READ. The spellings an index written before this change can contain -- a number, a
///     zero, `null`, and the key absent entirely -- all load, and load to the value they meant.
///
/// THE ZERO IS THE CASE THAT MATTERS. A countdown of zero is a bucket whose expiry is due, and
/// the biased representation has to keep it distinct from absent; a version of this change that
/// read zero as absent passes every other assertion in this module.
#[test]
fn the_stored_spelling_of_a_bucket_node_did_not_move() {
    // --- NEW WRITE: the exact bytes. ---
    // `wire_fixture` HOLDS NO BLOCKS, so there is no object to name in any arm of this module.
    let with_ttl =
        serde_json::to_string(&crate::engine::state::NodeNamedBy(&wire_fixture(Some(5_000)), &[])).expect("a node serializes");
    assert_eq!(
        "{\"routing_slot\":7,\"layout\":\"SingleBlockObject\",\"dirty\":false,\"deleted\":false,\
         \"meta_loaded\":true,\"loading\":false,\"in_memory\":true,\"ttl_ms\":5000,\
         \"dirty_generation\":3,\"object_index\":[42],\
         \"deleted_object_index\":[],\"block_index\":{}}",
        with_ttl,
        "the stored spelling of a bucket node moved"
    );
    // TWELVE KEYS, NOT THIRTEEN, AND THAT IS THE DELIBERATE PART OF THIS CHANGE.
    // `last_dump_sequence` is not written any more -- the node does not hold it. It is still
    // ACCEPTED on the way in, which is what the OLD READ fixtures below carry it for.
    assert!(
        !with_ttl.contains("last_dump_sequence"),
        "the node still writes a last_dump_sequence it does not hold: {with_ttl}"
    );
    let without =
        serde_json::to_string(&crate::engine::state::NodeNamedBy(&wire_fixture(None), &[])).expect("a node serializes");
    assert!(
        without.contains("\"ttl_ms\":null"),
        "an absent countdown must still be written as null, not omitted: {without}"
    );
    let at_zero =
        serde_json::to_string(&crate::engine::state::NodeNamedBy(&wire_fixture(Some(0)), &[])).expect("a node serializes");
    assert!(
        at_zero.contains("\"ttl_ms\":0"),
        "a countdown of zero must be written as 0, not as null and not as 1: {at_zero}"
    );

    // --- The two sides must not agree by accident. ---
    assert_ne!(
        without, at_zero,
        "absent and zero must not write the same bytes, or the wire has lost the distinction \
         this representation was built to keep"
    );

    // --- OLD READ: every spelling an index written before this change can hold. ---
    for (stored, expected) in [
        ("5000", Some(5_000u64)),
        ("0", Some(0)),
        ("null", None),
        ("18446744073709551615", Some(u64::MAX - 1)),
    ] {
        let json = format!(
            "{{\"routing_slot\":7,\"layout\":\"SingleBlockObject\",\"dirty\":false,\
             \"deleted\":false,\"meta_loaded\":true,\"loading\":false,\"in_memory\":true,\
             \"ttl_ms\":{stored},\"dirty_generation\":3,\"last_dump_sequence\":11,\
             \"object_ids\":[42],\"page_refs\":{{}}}}"
        );
        let node: BucketNode = serde_json::from_str(&json).expect("a stored node loads");
        assert_eq!(
            expected,
            node.ttl_ms.ms(),
            "a stored countdown of {stored} loaded as {:?}",
            node.ttl_ms.ms()
        );
    }

    // The key absent entirely: an index older than the field.
    let missing = "{\"routing_slot\":7,\"layout\":\"Empty\",\"dirty\":false,\"deleted\":false,\
                   \"meta_loaded\":true,\"loading\":false,\"in_memory\":false,\
                   \"dirty_generation\":0,\"last_dump_sequence\":0}";
    let node: BucketNode = serde_json::from_str(missing).expect("a node without the key loads");
    assert_eq!(None, node.ttl_ms.ms(), "a missing countdown key must load as absent");

    // --- ROUND TRIP, at the values that discriminate. ---
    for ms in [None, Some(0), Some(1), Some(5_000), Some(u64::MAX - 1)] {
        let node = wire_fixture(ms);
        let json = serde_json::to_string(&crate::engine::state::NodeNamedBy(&node, &[])).expect("a node serializes");
        let back: BucketNode = serde_json::from_str(&json).expect("a node loads");
        assert_eq!(ms, back.ttl_ms.ms(), "a countdown of {ms:?} did not round-trip");
    }
}

/// THE BIAS SATURATES AT THE TOP, AND NOWHERE ELSE.
///
/// A representation that gains a byte by giving up a value has to say which value, and has to
/// come back wrong in a direction that reads as wrong. Every countdown below `u64::MAX` survives
/// exactly; `u64::MAX` alone comes back one millisecond short, which is 584,542,046 years after
/// the deadline either way.
///
/// THE PROBE VALUES ARE CHOSEN SO TRUNCATION AND SATURATION DISAGREE. A wrapping bias would turn
/// `u64::MAX` into a countdown of zero -- an expiry that is due -- which is both plausible and
/// wrong, and is the mutant this test exists to kill.
#[test]
fn the_biased_countdown_saturates_at_the_top_and_is_exact_below_it() {
    for ms in [0u64, 1, 2, 5_000, 1 << 32, u64::MAX - 2, u64::MAX - 1] {
        assert_eq!(
            Some(ms),
            BucketTtl::from_ms(Some(ms)).ms(),
            "a countdown of {ms} must round-trip through the biased representation exactly"
        );
    }

    let top = BucketTtl::from_ms(Some(u64::MAX));
    assert_eq!(
        Some(u64::MAX - 1),
        top.ms(),
        "the one countdown the bias cannot hold must saturate one below the top"
    );
    assert_ne!(
        Some(0),
        top.ms(),
        "a countdown of u64::MAX came back as zero -- that is a wrapping bias, and zero means an \
         expiry that is due"
    );
    assert!(top.is_some(), "a saturated countdown is still a countdown, not an absence");

    // Absent and zero are two states, not one.
    assert_eq!(None, BucketTtl::ABSENT.ms());
    assert!(!BucketTtl::ABSENT.is_some());
    assert_eq!(Some(0), BucketTtl::from_ms(Some(0)).ms());
    assert!(
        BucketTtl::from_ms(Some(0)).is_some(),
        "a countdown of zero must report as present; a bucket whose expiry is due is exactly \
         what `ttl_bucket_count` is counting"
    );
    assert_ne!(
        BucketTtl::ABSENT,
        BucketTtl::from_ms(Some(0)),
        "absent and zero must not compare equal"
    );
    assert_eq!(BucketTtl::ABSENT, BucketTtl::default(), "a fresh node holds no countdown");
}

/// THE COUNTDOWN REACHES BOTH REPORTS, AND AN EMPTY EXPIRY TABLE CLEARS IT.
///
/// The representation is held by the tests above; this is its other half, and it exists because a
/// mutation run said it did not. Three production readers carry the countdown out of the node --
/// `refresh_bucket_runtime_flags`, which computes it, and the two reports that publish it -- and
/// a mutant in each of the three survived every test in the tree that names a bucket flag:
///
///   * `refresh_bucket_runtime_flags` leaving a countdown of ZERO where it should clear. Zero is
///     "this bucket's expiry is due", so this one does not read as a bug anywhere; it reads as a
///     store whose every bucket is about to expire.
///   * `bucket_store::runtime_report` publishing `ttl_ms: None` on every row. `ttl_bucket_count`
///     is computed from the node and not from the row, so the count stays right while every row
///     says the opposite.
///   * `storage_physical_index_report` doing the same.
///
/// `bucket_store_reports_all_layout_states_and_runtime_flags` builds its nodes by hand and never
/// runs a refresh; `bucket_runtime_flags_match_full_sweep` compares the targeted refresh against
/// a full sweep, so a mutation in the shared computation moves both sides and cancels. Neither
/// could have caught any of the three, which is why the value is asserted here and not the flag.
#[test]
fn the_countdown_reaches_both_reports_and_an_empty_expiry_table_clears_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = budget_engine(dir.path());
    for key in ["countdown-a", "countdown-b"] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: key.to_string(),
                value: vec![b'v'; 16],
            },
        });
        assert!(response.status.ok, "the seed must ack: {:?}", response.status);
    }

    // --- NOTHING EXPIRES. Every bucket must report ABSENT, not a countdown of zero. ---
    {
        engine.shards.with_state(1, |state| {
            let shard = state.expect("shard is loaded");
            assert!(
                !shard.bucket_index.bucket_map.is_empty(),
                "denominator: no buckets, so every assertion below is vacuous"
            );
            for (routing_bucket, bucket) in &shard.bucket_index.bucket_map {
                assert_eq!(
                    None,
                    bucket.ttl_ms.ms(),
                    "bucket {routing_bucket} holds nothing that expires and reports a countdown of \
                     {:?}; a countdown of zero here means every bucket in the store is due",
                    bucket.ttl_ms.ms()
                );
                assert!(!bucket.ttl_ms.is_some(), "bucket {routing_bucket} reports a countdown it does not have");
            }
            let report = crate::engine::bucket_store::runtime_report(shard);
            assert_eq!(
                0, report.ttl_bucket_count,
                "no key has an expiry, so no bucket should be counted as holding one"
            );
            assert!(
                report.buckets.iter().all(|row| row.ttl_ms.is_none()),
                "a published row carries a countdown no bucket holds"
            );
        })
    }

    // --- ONE KEY IS ARMED. The VALUE has to arrive, not just the flag. ---
    const ARMED_MS: u64 = 600_000;
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::CommonExpire {
            key: "countdown-a".to_string(),
            ttl_ms: ARMED_MS,
        },
    });
    assert!(response.status.ok, "arming must ack: {:?}", response.status);

    // Bucket TTL is a reporting statistic refreshed at the index flush boundary.
    engine.flush_shard_index(1);
    {
        engine.shards.with_state(1, |state| {
            let shard = state.expect("shard is loaded");
            let report = crate::engine::bucket_store::runtime_report(shard);
            assert_eq!(1, report.ttl_bucket_count, "exactly one bucket now holds an expiry");
            let armed: Vec<u64> = report.buckets.iter().filter_map(|row| row.ttl_ms).collect();
            assert_eq!(
                1,
                armed.len(),
                "exactly one published row must carry the countdown; {} did",
                armed.len()
            );
            // The BOUNDS are what make this a test of the value rather than of its presence: zero is
            // what a cleared countdown looks like, and ARMED_MS + 1 is what the stored bias looks
            // like if it ever escapes the accessor.
            assert!(
                armed[0] > 0 && armed[0] <= ARMED_MS,
                "the published countdown is {}; it must be a real number of milliseconds, neither \
                 zero nor the biased value the node holds internally",
                armed[0]
            );
        })
    }

    let physical = engine.storage_physical_index_report(1);
    let published: Vec<u64> = physical
        .bucket_nodes
        .iter()
        .filter_map(|bucket| bucket.ttl_ms)
        .collect();
    assert_eq!(
        1,
        published.len(),
        "the physical index report must publish the countdown too; {} of its {} bucket rows \
         carried one",
        published.len(),
        physical.bucket_nodes.len()
    );
    assert!(
        published[0] > 0 && published[0] <= ARMED_MS,
        "the physical report published a countdown of {}",
        published[0]
    );
    let persisted = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::CommonPersist { key: "countdown-a".to_string() },
    });
    assert!(persisted.status.ok);
    engine.flush_shard_index(1);
    engine.shards.with_state(1, |state| {
        let report = crate::engine::bucket_store::runtime_report(state.unwrap());
        assert_eq!(report.ttl_bucket_count, 0);
        assert!(report.buckets.iter().all(|row| row.ttl_ms.is_none()));
    });
    assert!(engine.storage_physical_index_report(1).bucket_nodes.iter().all(|row| row.ttl_ms.is_none()));
}

// -------------------------------------------------------------------------------------------
// WHAT IT COSTS AT TWO LARGE CORPUS SIZES, AND WHAT AN INSTRUMENT THAT IS NOT `size_of` SEES.
// -------------------------------------------------------------------------------------------

/// The counting allocator, used here as the SECOND instrument.
///
/// `Clone` on a `BTreeMap` rebuilds the tree node for node, so the bytes charged across one
/// `clone()` are the map's own nodes -- the key array, the value array, the node header and every
/// slot a node has not filled. That number is measured by the allocator and owes nothing to
/// `size_of` x count, which is what makes the difference between them a reading rather than an
/// identity. A residual computed from one instrument twice cannot notice anything.
#[cfg(feature = "alloc-probe")]
fn clone_alloc_bytes<T: Clone>(value: &T) -> u64 {
    let probe = Probe::start();
    let copy = value.clone();
    let counts = probe.stop();
    std::hint::black_box(&copy);
    drop(copy);
    counts.alloc_bytes
}

/// THE PLANTED MARKER. Recovered exactly, or every residual below is noise.
///
/// The failure this guards against is the one that reads as good news: an instrument that reports
/// near zero makes a structure look free. A megabyte is planted and has to come back as a
/// megabyte -- not less, which would be blindness, and not much more, which would be the probe
/// charging for something other than the clone.
#[cfg(feature = "alloc-probe")]
#[test]
fn the_clone_instrument_recovers_a_planted_megabyte_exactly() {
    const PLANTED: usize = 1 << 20;
    let marker: Vec<u8> = vec![0xA5; PLANTED];
    let measured = clone_alloc_bytes(&marker);
    println!(
        "planted {PLANTED} B, instrument charged {measured} B ({:.4}x)",
        measured as f64 / PLANTED as f64
    );
    assert_eq!(
        PLANTED as u64, measured,
        "the clone instrument charged {measured} B for a planted {PLANTED} B; a residual taken \
         with it would be measuring the instrument"
    );
}

/// WHAT THE BUCKET NODE COSTS AT TWO LARGE CORPUS SIZES, IN TOTAL AND PER RECORD.
///
/// Two corpora three times apart, both large, because the question this module exists to answer
/// is what the structure costs a STORE and not what it costs one bucket. The per-record figure is
/// the one that multiplies out to any scale, and it is only usable if it is flat -- a per-record
/// cost that grows with the corpus is a finding, not a budget, and the flatness check below says
/// which of the two it is.
///
/// THE STORE PATH LENGTH IS HELD CONSTANT and asserted: `tempfile` names every directory with the
/// same number of characters, and allocation bytes move with the path at about six bytes per
/// character, so an arm whose path was one character longer would report a different residual for
/// a reason that has nothing to do with the structure.
///
/// THE DIRTY FRACTION IS PRINTED because it is what prices the one decline this module could not
/// settle from widths alone: the two `#[serde(skip)]` log claims are sixteen bytes that touch no
/// stored shape, and moving them into a side map keyed by bucket is a win exactly when few
/// buckets are dirty and a loss when most are.
///
/// THE RESIDUAL IS THE POINT OF THE SECOND INSTRUMENT. `size_of` x count is what the node
/// occupies; the map that holds the nodes charges more than that, and the difference -- key
/// arrays, node headers, unfilled slots and whatever each node owns on the heap -- is reported
/// rather than assumed away, so a change in it is visible.
#[test]
fn what_the_bucket_node_costs_at_two_large_corpus_sizes() {
    let mut path_lengths: Vec<usize> = Vec::new();
    let mut per_record: Vec<(usize, f64)> = Vec::new();

    for (label, strings_n, series_keys, series_points) in [
        ("80,000 records", 40_000usize, 40usize, 1_000usize),
        ("240,000 records", 120_000usize, 120usize, 1_000usize),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        path_lengths.push(dir.path().as_os_str().len());
        let engine = budget_engine(dir.path());
        budget_seed(&engine, strings_n, series_keys, series_points);

        engine.shards.with_state(1, |state| {
            let shard = state.expect("shard is loaded");
            let counts = count_items(shard);

            assert_eq!(
                strings_n + series_keys * series_points,
                counts.records,
                "denominator: the shard must hold every record seeded"
            );
            assert!(
                counts.bucket_nodes > 0,
                "denominator: no routing buckets, so every figure below divides by nothing"
            );

            let width = size_of::<BucketNode>();
            let accounted = width * counts.bucket_nodes;
            // The width this structure carried before the tombstone index stopped spending a
            // sixteen-byte enum on a case it is in 2.32% of the time. A literal, because the shape it
            // names no longer exists to be measured; `what_each_declined_shape_of_the_bucket_node_
            // would_cost` holds a mirror of it to 200, and a mirror of the shape before that to 208,
            // so neither literal can drift away from what it claims.
            const WIDTH_BEFORE: usize = 200;
            let before = WIDTH_BEFORE * counts.bucket_nodes;

            let dirty_buckets = shard
                .bucket_index
                .bucket_map
                .values()
                .filter(|bucket| bucket.dirty())
                .count();

            println!("\n=== {label} ===");
            println!(
                "  records={} buckets={} block entries={}",
                counts.records, counts.bucket_nodes, counts.block_index_entries
            );
            println!(
                "  BucketNode: {width} B x {} = {accounted} B ({:.2} MiB), {:.2} B/record",
                counts.bucket_nodes,
                accounted as f64 / (1024.0 * 1024.0),
                accounted as f64 / counts.records as f64
            );
            println!(
                "  before this change: {WIDTH_BEFORE} B x {} = {before} B ({:.2} MiB), {:.2} B/record \
                 -- and 208 B x that before #1958",
                counts.bucket_nodes,
                before as f64 / (1024.0 * 1024.0),
                before as f64 / counts.records as f64
            );
            println!(
                "  SAVED: {} B ({:.2} MiB), {:.2} B/record, {:.1}% of the structure",
                before - accounted,
                (before - accounted) as f64 / (1024.0 * 1024.0),
                (before - accounted) as f64 / counts.records as f64,
                100.0 * (before - accounted) as f64 / before as f64
            );
            println!(
                "  dirty buckets: {dirty_buckets} of {} ({:.1}%)",
                counts.bucket_nodes,
                100.0 * dirty_buckets as f64 / counts.bucket_nodes as f64
            );

            #[cfg(feature = "alloc-probe")]
            {
                let measured = clone_alloc_bytes(&shard.bucket_index.bucket_map);
                let residual = measured as i64 - accounted as i64;
                println!(
                    "  the map that holds them, charged by the allocator: {measured} B ({:.2} MiB)",
                    measured as f64 / (1024.0 * 1024.0)
                );
                println!(
                    "  RESIDUAL outside the node widths: {residual} B, {:.2} B/bucket -- key arrays, \
                     node headers, unfilled slots and what each node owns on the heap",
                    residual as f64 / counts.bucket_nodes as f64
                );
                assert!(
                    residual > 0,
                    "the allocator charged {measured} B for a map of {} nodes whose widths add up to \
                     {accounted} B; a residual at or below zero means the two instruments are not \
                     independent and the subtraction is an identity",
                    counts.bucket_nodes
                );
            }

            per_record.push((
                counts.records,
                accounted as f64 / counts.records as f64,
            ));
        })
    }

    assert_eq!(2, path_lengths.len(), "both arms must have run");
    assert_eq!(
        path_lengths[0], path_lengths[1],
        "the store path length moved between arms ({} then {}); allocation bytes move with it at \
         about six bytes a character",
        path_lengths[0], path_lengths[1]
    );

    let (small_records, small) = per_record[0];
    let (big_records, big) = per_record[1];
    assert!(
        big_records > small_records,
        "the second arm must be the larger corpus, or the flatness claim compares nothing"
    );
    let ratio = big / small;
    println!(
        "\n=== flatness: {small:.2} B/record at {small_records} -> {big:.2} B/record at \
         {big_records} ({ratio:.3}x) ==="
    );
    assert!(
        ratio < 1.25,
        "BucketNode costs {small:.2} B/record at {small_records} records and {big:.2} at \
         {big_records} ({ratio:.3}x) -- it is growing with the corpus, which is a finding and not \
         a budget"
    );
}

// -------------------------------------------------------------------------------------------
// THE OBJECT SIDE OF THE NODE: HOW MANY OBJECTS A BUCKET ACTUALLY HOLDS.
//
// `object_index` and `deleted_object_index` are 16 bytes each and both are `ObjectIndex`, which
// already tiers: `Empty` costs nothing beyond the tag, `One` holds the id inline, and only
// `Many` allocates. Whether that tiering is the right shape -- and whether a further tier would
// pay -- is a question about the DISTRIBUTION of objects per bucket, and a mean cannot answer
// it. A mean of 1.02 is consistent with "almost every bucket holds one" and with "most hold one
// and a handful hold thousands", and those have opposite answers.
//
// So this reports a HISTOGRAM, at two corpus sizes, over a seed that produces every model shape
// the engine files into buckets -- and asserts that the multi-object case is reached at all,
// because a fixture that only ever produces one object per bucket cannot tell a correct tiering
// from a constant.
// -------------------------------------------------------------------------------------------

/// The objects-per-bucket distribution of one shard, for one of the two object indexes.
#[derive(Default)]
struct Occupancy {
    /// `buckets[n]` is how many buckets hold exactly `n` objects, for `n` up to 8; everything
    /// above lands in `over_eight` and is described by `max` and `total`.
    buckets: [usize; 9],
    over_eight: usize,
    max: usize,
    total_objects: usize,
    total_buckets: usize,
}

impl Occupancy {
    fn observe(&mut self, len: usize) {
        self.total_buckets += 1;
        self.total_objects += len;
        self.max = self.max.max(len);
        if len <= 8 {
            self.buckets[len] += 1;
        } else {
            self.over_eight += 1;
        }
    }

    fn at_least(&self, n: usize) -> usize {
        let below: usize = self.buckets[..n.min(9)].iter().sum();
        self.total_buckets - below
    }

    fn mean(&self) -> f64 {
        if self.total_buckets == 0 {
            0.0
        } else {
            self.total_objects as f64 / self.total_buckets as f64
        }
    }

    fn report(&self, label: &str) {
        println!("  {label}: {} buckets, {} objects, mean {:.4}, max {}",
            self.total_buckets, self.total_objects, self.mean(), self.max);
        for n in 0..=8 {
            if self.buckets[n] == 0 {
                continue;
            }
            println!(
                "    holds {n:>2}: {:>8} buckets  ({:>6.2}%)",
                self.buckets[n],
                100.0 * self.buckets[n] as f64 / self.total_buckets as f64
            );
        }
        if self.over_eight > 0 {
            println!(
                "    holds >8: {:>8} buckets  ({:>6.2}%)",
                self.over_eight,
                100.0 * self.over_eight as f64 / self.total_buckets as f64
            );
        }
    }
}

fn occupancy_of(shard: &crate::engine::state::ShardState) -> (Occupancy, Occupancy) {
    let mut live = Occupancy::default();
    let mut tombstones = Occupancy::default();
    for bucket in shard.bucket_index.bucket_map.values() {
        live.observe(bucket.object_index.object_count());
        tombstones.observe(bucket.deleted_object_index.object_count());
    }
    (live, tombstones)
}

/// A seed that produces every model shape this engine files into a bucket, not just the two the
/// rest of this module uses.
///
/// The shapes matter to the question, because they reach the object index differently. A string
/// and a feature series are one object each: one key, no element name, one id. A hash, a set, a
/// zset and a list are one object PER MEMBER, because the object id is hashed over
/// `shard:kind:key:element_name` and the member name is the element name -- while the ROUTING bucket is
/// hashed over the key alone. So a single hash with eight fields files eight distinct object ids
/// into one bucket, and a seed without them cannot produce the multi-object case on purpose.
///
/// `deletes` then removes a fraction of the string keys, which is the only thing that writes
/// `deleted_object_index` at all.
///
/// `collections` selects the mix: with it off the seed is strings and feature series only, which
/// is the shape the rest of this module seeds and the one that produces no multi-object bucket
/// at all.
fn objside_seed(engine: &TemporalEngine, scale: usize, collections: bool) {
    // Strings: one object per key, the shape the rest of the module seeds.
    for chunk_start in (0..scale * 4).step_by(1_000) {
        let commands = (chunk_start..(chunk_start + 1_000).min(scale * 4))
            .map(|i| Command::StringSet {
                key: format!("s{i}"),
                value: vec![b'v'; 32],
            })
            .collect::<Vec<_>>();
        if commands.is_empty() {
            continue;
        }
        let response = engine.batch_execute(crate::types::BatchExecuteRequest {
            shard_id: 1,
            commands,
        });
        assert!(response.status.ok, "string seed must ack: {:?}", response.status);
    }

    // Hashes: eight fields per key, so eight element name object ids on one routing key.
    let commands = (0..if collections { scale } else { 0 })
        .flat_map(|i| {
            (0..8).map(move |f| Command::HashSet {
                key: format!("h{i}"),
                field: format!("f{f}"),
                value: vec![b'h'; 24],
            })
        })
        .collect::<Vec<_>>();
    for chunk in commands.chunks(1_000) {
        let response = engine.batch_execute(crate::types::BatchExecuteRequest {
            shard_id: 1,
            commands: chunk.to_vec(),
        });
        assert!(response.status.ok, "hash seed must ack: {:?}", response.status);
    }

    // Sorted sets and lists: four members each, the same one-object-per-member shape.
    let collection_keys = if collections { scale } else { 0 };
    let commands = (0..collection_keys)
        .flat_map(|i| {
            (0..4).map(move |m| Command::ZSetAdd {
                key: format!("z{i}"),
                member: format!("m{m}").into_bytes(),
                score: m as f64,
            })
        })
        .chain((0..collection_keys).flat_map(|i| {
            (0..4).map(move |m| Command::ListPush {
                key: format!("l{i}"),
                member: format!("i{m}").into_bytes(),
                left: false,
            })
        }))
        .chain((0..collection_keys).flat_map(|i| {
            (0..4).map(move |m| Command::SetAdd {
                key: format!("t{i}"),
                member: format!("e{m}").into_bytes(),
            })
        }))
        .collect::<Vec<_>>();
    for chunk in commands.chunks(1_000) {
        let response = engine.batch_execute(crate::types::BatchExecuteRequest {
            shard_id: 1,
            commands: chunk.to_vec(),
        });
        assert!(response.status.ok, "collection seed must ack: {:?}", response.status);
    }

    // Feature series: one object, many points.
    for k in 0..(scale / 100).max(1) {
        for chunk_start in (0..1_000usize).step_by(500) {
            let points = (chunk_start..(chunk_start + 500).min(1_000))
                .map(|t| crate::types::FeaturePoint {
                    timestamp_ms: 1_700_000_000_000 + t as u64,
                    value: vec![b'f'; 32],
                })
                .collect::<Vec<_>>();
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::FeatureAppend {
                    key: format!("f{k}"),
                    points,
                },
            });
            assert!(response.status.ok, "feature seed must ack: {:?}", response.status);
        }
    }

    // Deletes: one string key in twenty. The only writer of `deleted_object_index`.
    let commands = (0..scale * 4)
        .step_by(20)
        .map(|i| Command::CommonDelete { key: format!("s{i}") })
        .collect::<Vec<_>>();
    for chunk in commands.chunks(1_000) {
        let response = engine.batch_execute(crate::types::BatchExecuteRequest {
            shard_id: 1,
            commands: chunk.to_vec(),
        });
        assert!(response.status.ok, "delete seed must ack: {:?}", response.status);
    }
}

/// THE DISTRIBUTION, AS A HISTOGRAM, AT TWO CORPUS SIZES AND TWO SHAPE MIXES.
///
/// This is the measurement the object side of the node turns on, and it is reported before any
/// representation is priced, because the numbers decide which representations are even worth
/// pricing. A MEAN CANNOT ANSWER IT: a mean near one is consistent with "almost every bucket
/// holds one object" and with "most hold one and a few hold hundreds", and those two want
/// opposite representations.
///
/// TWO MIXES, because the answer is not a property of the engine alone. A string or a feature
/// series is ONE object: one key, no element name, one id, one bucket. A hash, a set, a sorted set
/// or a list is one object PER MEMBER, because the object id is hashed over
/// `shard:kind:key:element_name` while the ROUTING bucket is hashed over the key alone -- so a hash
/// with eight fields files eight distinct ids into the one bucket its key routes to. A store of
/// strings and series therefore has NO multi-object buckets at all, and a store with collections
/// in it has as many objects in a bucket as that key has members. Reporting one mix and calling
/// it the distribution would have been reporting the seed.
///
/// THE MULTI-OBJECT CASE IS ASSERTED PRESENT in the mix that is supposed to produce it, and
/// asserted ABSENT in the mix that is not. A fixture that only ever produces one object per
/// bucket would report a perfect histogram for a representation that had thrown the second
/// object away; a fixture whose two mixes could not be told apart would prove that the mix is
/// not what decides this.
///
/// THE STORE PATH LENGTH IS HELD CONSTANT across the arms and asserted, the same way the other
/// corpus tests in this module hold it: allocation bytes move with the path at about six bytes a
/// character. Counts are immune to it, and these are counts -- the assertion is here so the arms
/// stay comparable if a later reader adds an allocator reading to them.
#[test]
fn how_many_objects_a_bucket_holds_at_two_corpus_sizes_and_two_shape_mixes() {
    let mut path_lengths: Vec<usize> = Vec::new();
    // (mix, records, mean, share holding exactly one, share holding two or more, tombstone share)
    let mut summary: Vec<(&'static str, usize, f64, f64, f64, f64)> = Vec::new();

    for (mix, collections) in [("strings and series only", false), ("every model shape", true)] {
        for (size, scale) in [("small corpus", 2_000usize), ("large corpus", 20_000usize)] {
            let dir = tempfile::tempdir().expect("tempdir");
            path_lengths.push(dir.path().as_os_str().len());
            let engine = TemporalEngine::with_local_dirs(
                64 * 1024 * 1024, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
            );
            let end_routing_bucket = if collections { (scale * 8 - 1) as u32 } else { u32::MAX };
            assert!(engine.load_shard_with(crate::control::LoadShardRequest {
                shard_id: 1, load_version: 0, local_node_id: None, shard_uri: String::new(),
                start_routing_bucket: 0, end_routing_bucket, readonly: false, table_name: String::new(),
            }).status.ok);
            objside_seed(&engine, scale, collections);

            engine.shards.with_state(1, |state| {
                let shard = state.expect("shard is loaded");
                let (live, tombstones) = occupancy_of(shard);
                let counts = count_items(shard);

                assert!(
                    live.total_buckets > 0,
                    "denominator: no routing buckets, so every share below divides by nothing"
                );
                assert!(
                    live.total_objects > 0,
                    "denominator: the shard holds no objects, so the histogram is a row of zeroes"
                );

                println!("\n=== {mix}, {size}: objects per bucket ===");
                println!("  buckets={} records={}", live.total_buckets, counts.records);
                live.report("object_index (live)");
                tombstones.report("deleted_object_index (tombstones)");

                let multi = live.at_least(2);
                // The single case has to be reached in BOTH mixes, or the histogram is a constant.
                assert!(
                    live.buckets[1] > 0,
                    "{mix}: no bucket holds exactly one object; the inline arm was never built"
                );
                if collections {
                    assert!(
                        multi > 0,
                        "{mix}: the fixture produced {} buckets and not one of them holds two \
                         objects; a histogram from a fixture that cannot reach the multi-object case \
                         cannot tell a correct representation from a constant",
                        live.total_buckets
                    );
                    assert!(
                        live.max >= 2,
                        "{mix}: the widest bucket holds {} object(s); the multi-entry arm was never \
                         constructed",
                        live.max
                    );
                } else {
                    // The CONTROL on the claim that the mix is what decides this. If a store of
                    // strings and series also produced multi-object buckets, the explanation above
                    // would be wrong and the two mixes would not be measuring different things.
                    assert_eq!(
                        0, multi,
                        "{mix}: {multi} buckets hold two or more objects, but a string and a series \
                         are one object each -- either routing is colliding keys into one bucket or \
                         the explanation this module gives for the multi-object case is wrong"
                    );
                }

                let single_share = 100.0 * live.buckets[1] as f64 / live.total_buckets as f64;
                let multi_share = 100.0 * multi as f64 / live.total_buckets as f64;
                let carrying = tombstones.total_buckets - tombstones.buckets[0];
                let tombstone_share = 100.0 * carrying as f64 / tombstones.total_buckets as f64;
                println!(
                    "  SHARES: exactly one {single_share:.2}%, two or more {multi_share:.2}%, \
                     buckets carrying any tombstone {tombstone_share:.2}%"
                );
                summary.push((
                    mix,
                    counts.records,
                    live.mean(),
                    single_share,
                    multi_share,
                    tombstone_share,
                ));
            })
        }
    }

    assert_eq!(4, path_lengths.len(), "all four arms must have run");
    let first = path_lengths[0];
    for (at, length) in path_lengths.iter().enumerate() {
        assert_eq!(
            first, *length,
            "the store path length moved at arm {at} ({first} then {length})"
        );
    }

    println!("\n=== the distribution, summarised ===");
    println!(
        "  {:<26} {:>9} {:>8} {:>10} {:>12} {:>12}",
        "mix", "records", "mean", "holds one", "holds two+", "tombstoned"
    );
    for (mix, records, mean, single, multi, tomb) in &summary {
        println!(
            "  {mix:<26} {records:>9} {mean:>8.4} {single:>9.2}% {multi:>11.2}% {tomb:>11.2}%"
        );
    }

    // --- FLATNESS: each mix must report the same distribution at both corpus sizes. ---
    for pair in [(0usize, 1usize), (2usize, 3usize)] {
        let (mix, small_records, small_mean, small_one, _, small_tomb) = summary[pair.0];
        let (mix_big, big_records, big_mean, big_one, _, big_tomb) = summary[pair.1];
        assert_eq!(mix, mix_big, "the summary rows are not paired by mix");
        assert!(big_records > small_records, "the second arm must be the larger corpus");
        assert!(
            (big_one - small_one).abs() < 1.0,
            "{mix}: {small_one:.2}% of buckets hold one object at {small_records} records and \
             {big_one:.2}% at {big_records}; the distribution is moving with the corpus, which \
             is a finding and not a budget"
        );
        assert!(
            (big_tomb - small_tomb).abs() < 1.0,
            "{mix}: the tombstone-carrying share moved from {small_tomb:.2}% to {big_tomb:.2}% \
             across the corpus"
        );
        println!(
            "  {mix}: mean {small_mean:.4} -> {big_mean:.4} across a tenfold corpus"
        );
    }

    // --- THE TWO MIXES MUST DIFFER, or the seed is not what this test says it is. ---
    let simple_multi = summary[1].4;
    let mixed_multi = summary[3].4;
    assert!(
        mixed_multi > simple_multi + 10.0,
        "the two mixes reported {simple_multi:.2}% and {mixed_multi:.2}% of buckets holding two \
         or more objects; if the mix does not change the distribution then one seed was used \
         twice and this test compares an arm with itself"
    );
}

// -------------------------------------------------------------------------------------------
// THE CANDIDATES FOR THE OBJECT SIDE, MEASURED AGAINST EACH OTHER.
//
// Each shape below is a MIRROR built from the same field types as the live declaration, so the
// widths are measurements and not estimates, and the mirror is checked against the declaration
// FIRST -- without that check every row is fiction.
// -------------------------------------------------------------------------------------------

/// The shape BEFORE this change: the same tiering with a search tree in the rare arm.
#[derive(Clone)]
enum MirrorTiered {
    Empty,
    One(u64),
    Many(Box<BTreeSet<u64>>),
}

/// The DECLARATION, restated: the same tiering with the rare arm holding a sorted run.
///
/// Checked against `ObjectIndex` twice below -- once on width, and once on what the allocator
/// charges for a clone of the whole distribution, which is the check that would catch a mirror
/// that had the right width and the wrong arm.
#[derive(Clone)]
enum MirrorSortedRun {
    Empty,
    One(u64),
    Many(Box<Vec<u64>>),
}

/// No tiering at all: one heap set per bucket, always. Eight bytes of field.
#[derive(Clone)]
struct MirrorAlwaysBoxed(Box<BTreeSet<u64>>);

/// No tiering and no box: the set held inline, which is what the field was before the tiering.
#[derive(Clone)]
struct MirrorInline(BTreeSet<u64>);

/// The DECLARATION of the tombstone side, restated: absence costs a pointer and nothing else.
#[derive(Clone)]
struct MirrorAbsentIsFree(Option<Box<ObjectIndex>>);

fn mirror_tiered(ids: &[u64]) -> MirrorTiered {
    match ids.len() {
        0 => MirrorTiered::Empty,
        1 => MirrorTiered::One(ids[0]),
        _ => MirrorTiered::Many(Box::new(ids.iter().copied().collect())),
    }
}

fn mirror_sorted_run(ids: &[u64]) -> MirrorSortedRun {
    match ids.len() {
        0 => MirrorSortedRun::Empty,
        1 => MirrorSortedRun::One(ids[0]),
        _ => {
            let mut run = ids.to_vec();
            run.sort_unstable();
            MirrorSortedRun::Many(Box::new(run))
        }
    }
}

fn mirror_absent_is_free(ids: &[u64]) -> MirrorAbsentIsFree {
    if ids.is_empty() {
        MirrorAbsentIsFree(None)
    } else {
        MirrorAbsentIsFree(Some(Box::new(ids.iter().copied().collect())))
    }
}

/// The ids each bucket's live and tombstone indexes hold, read off a seeded shard.
fn object_id_rows(shard: &crate::engine::state::ShardState) -> (Vec<Vec<u64>>, Vec<Vec<u64>>) {
    let mut live = Vec::new();
    let mut tombstones = Vec::new();
    for bucket in shard.bucket_index.bucket_map.values() {
        live.push(bucket.object_index.iter().copied().collect::<Vec<u64>>());
        tombstones.push(bucket.deleted_object_index.iter().copied().collect::<Vec<u64>>());
    }
    (live, tombstones)
}

/// EVERY CANDIDATE'S WIDTH, AND THE MIRROR CHECKED AGAINST THE DECLARATION FIRST.
///
/// The check is the whole reason these are numbers. A mirror that has drifted from the live type
/// reports whatever it was last written to report, and the table underneath it stays plausible.
#[test]
fn what_each_shape_of_the_object_index_would_cost_in_width() {
    // --- The controls: each mirror of a LIVE shape must be that shape. ---
    assert_eq!(
        size_of::<ObjectIndex>(),
        size_of::<MirrorSortedRun>(),
        "the mirror of the live tiering is {} bytes against the declaration's {}; it has drifted \
         and every row below is fiction",
        size_of::<MirrorSortedRun>(),
        size_of::<ObjectIndex>()
    );
    assert_eq!(
        align_of::<ObjectIndex>(),
        align_of::<MirrorSortedRun>(),
        "the mirror's alignment does not match the declaration's"
    );
    assert_eq!(
        size_of::<DeletedObjectIndex>(),
        size_of::<MirrorAbsentIsFree>(),
        "the mirror of the tombstone side is {} bytes against the declaration's {}",
        size_of::<MirrorAbsentIsFree>(),
        size_of::<DeletedObjectIndex>()
    );

    let rows: Vec<(&str, usize, &str)> = vec![
        ("rare arm a search tree (before)", size_of::<MirrorTiered>(), "Empty / One(u64) / Many(Box<BTreeSet>)"),
        ("rare arm a sorted run (the live shape)", size_of::<MirrorSortedRun>(), "Empty / One(u64) / Many(Box<Vec>)"),
        ("no tiering, always boxed", size_of::<MirrorAlwaysBoxed>(), "Box<BTreeSet> only"),
        ("no tiering, held inline", size_of::<MirrorInline>(), "BTreeSet held in the node"),
        ("absence costs a pointer (the tombstone side)", size_of::<MirrorAbsentIsFree>(), "Option<Box<ObjectIndex>>"),
    ];
    println!("{:<32} {:>6}  {}", "shape", "width", "representation");
    for (name, width, note) in &rows {
        println!("{name:<32} {width:>6}  {note}");
    }

    // --- The widths that decide the accounting. ---
    assert_eq!(16, size_of::<ObjectIndex>(), "ObjectIndex width moved");
    assert_eq!(8, size_of::<DeletedObjectIndex>(), "DeletedObjectIndex width moved");
    assert_eq!(16, size_of::<MirrorTiered>(), "the tree in the rare arm cost the same width");
    assert_eq!(8, size_of::<MirrorAlwaysBoxed>(), "a bare box is one pointer");
    assert_eq!(24, size_of::<MirrorInline>(), "an inline BTreeSet is three words");
    assert_eq!(8, size_of::<MirrorAbsentIsFree>(), "Option<Box<T>> rides the null niche");

    // --- WHY THE TIERING CANNOT REACH EIGHT BYTES, stated as a property and not an opinion. ---
    //
    // The eight-byte form of this shape is a single word that holds either an object id or a
    // pointer, told apart by a bit the id does not use. This engine's object id is
    // `stable_block_object_id`, a 64-bit FNV-1a over `shard:kind:key`, and it reserves
    // nothing: the assertion below walks real keys and shows the ids reaching both ends of the
    // range, so there is no bit a tag could take without losing ids.
    let mut low_bit_set = 0usize;
    let mut high_bit_set = 0usize;
    let mut sampled = 0usize;
    for i in 0..4_096u64 {
        let id = crate::engine::hashing::stable_block_object_id(1, "string", &format!("s{i}"));
        sampled += 1;
        if id & 1 == 1 {
            low_bit_set += 1;
        }
        if id & (1 << 63) != 0 {
            high_bit_set += 1;
        }
    }
    assert_eq!(4_096, sampled, "the id sample must have run");
    println!(
        "object ids over {sampled} real keys: {low_bit_set} with the low bit set, \
         {high_bit_set} with the high bit set"
    );
    assert!(
        low_bit_set > 0 && high_bit_set > 0,
        "an object id that never set the low bit ({low_bit_set}) or never set the high bit \
         ({high_bit_set}) would leave a tag somewhere to sit; it sets both, so the one-word form \
         of this tiering would drop ids"
    );
    // And it is not merely that both occur: both occur often enough that no bit is a tag.
    assert!(
        low_bit_set > sampled / 4 && high_bit_set > sampled / 4,
        "the id sample must show both bits in general use, not as rare outliers"
    );
}

/// WHAT THE OBJECT SIDE COSTS, EVERY SHAPE, ON THE MEASURED DISTRIBUTION.
///
/// Width is only half of this structure's cost: the rare arm allocates, and at the measured
/// occupancy the rare arm is not rare. This charges every candidate with the counting allocator
/// over the SAME object-id rows read off a seeded shard, so the comparison is between
/// representations of one distribution rather than between two guesses.
///
/// The `Vec` that holds the mirrors allocates too, and its own allocation is subtracted and
/// reported rather than folded in, so a width difference between candidates cannot be mistaken
/// for a heap difference.
///
/// THE STORE PATH LENGTH IS HELD CONSTANT and asserted: allocation bytes move with the path at
/// about six bytes a character.
#[cfg(feature = "alloc-probe")]
#[test]
#[ignore = "seeds two corpora and charges five representations; run by name"]
fn what_the_object_side_of_the_bucket_node_costs() {
    let mut path_lengths: Vec<usize> = Vec::new();
    let mut per_bucket: Vec<(&'static str, f64)> = Vec::new();

    for (label, scale) in [("small corpus", 2_000usize), ("large corpus", 20_000usize)] {
        let dir = tempfile::tempdir().expect("tempdir");
        path_lengths.push(dir.path().as_os_str().len());
        let engine = budget_engine(dir.path());
        objside_seed(&engine, scale, true);

        let (live_rows, tombstone_rows, block_indexes, block_arms) = {
            engine.shards.with_state(1, |state| {
                let shard = state.expect("shard is loaded");
                let (live, dead) = object_id_rows(shard);
                // THE NEXT TERM, carried out of the same shard so it is the same distribution.
                let blocks: Vec<BlockIndexMap> = shard
                    .bucket_index
                    .bucket_map
                    .values()
                    .map(|bucket| bucket.block_index.clone())
                    .collect();
                let mut arms = [0usize; 3];
                for bucket in shard.bucket_index.bucket_map.values() {
                    let at = match bucket.block_index.len() {
                        0 => 0,
                        1 => 1,
                        _ => 2,
                    };
                    arms[at] += 1;
                }
                (live, dead, blocks, arms)
            })
        };
        let buckets = live_rows.len();
        assert!(buckets > 0, "denominator: no buckets, so every per-bucket figure is nothing");
        let multi = live_rows.iter().filter(|ids| ids.len() >= 2).count();
        assert!(
            multi > 0,
            "the fixture reached no multi-object bucket, so the rare arm was never built and \
             four of the five rows below would be measuring the same empty shape"
        );

        // Built once, outside the probe, so what the probe charges is the CLONE and not the
        // construction.
        let tiered: Vec<MirrorTiered> = live_rows.iter().map(|ids| mirror_tiered(ids)).collect();
        let sorted: Vec<MirrorSortedRun> =
            live_rows.iter().map(|ids| mirror_sorted_run(ids)).collect();
        let always: Vec<MirrorAlwaysBoxed> = live_rows
            .iter()
            .map(|ids| MirrorAlwaysBoxed(Box::new(ids.iter().copied().collect())))
            .collect();
        let inline: Vec<MirrorInline> = live_rows
            .iter()
            .map(|ids| MirrorInline(ids.iter().copied().collect()))
            .collect();

        let tomb_tiered: Vec<MirrorTiered> =
            tombstone_rows.iter().map(|ids| mirror_tiered(ids)).collect();
        let tomb_absent: Vec<MirrorAbsentIsFree> =
            tombstone_rows.iter().map(|ids| mirror_absent_is_free(ids)).collect();

        // THE DECLARATIONS THEMSELVES, charged the same way. These are the controls: a mirror
        // that matched on width and not on arm would pass every width assertion and report a
        // heap figure for a shape the engine does not have.
        let declared_live: Vec<ObjectIndex> = live_rows
            .iter()
            .map(|ids| ids.iter().copied().collect::<ObjectIndex>())
            .collect();
        let declared_tomb: Vec<DeletedObjectIndex> = tombstone_rows
            .iter()
            .map(|ids| ids.iter().copied().collect::<DeletedObjectIndex>())
            .collect();
        let declared_live_bytes = clone_alloc_bytes(&declared_live);
        let declared_tomb_bytes = clone_alloc_bytes(&declared_tomb);

        // The spine each candidate's vector allocates for itself, charged separately so it is
        // not read as heap the representation owns.
        let spine = |width: usize| (width * buckets) as u64;

        let sorted_bytes = clone_alloc_bytes(&sorted);
        assert_eq!(
            declared_live_bytes, sorted_bytes,
            "the declaration charged {declared_live_bytes} B and its mirror {sorted_bytes} B for \
             the same ids; the mirror is not describing the live arm and the table below is \
             fiction"
        );
        let absent_bytes = clone_alloc_bytes(&tomb_absent);
        assert_eq!(
            declared_tomb_bytes, absent_bytes,
            "the tombstone declaration charged {declared_tomb_bytes} B and its mirror \
             {absent_bytes} B for the same ids"
        );

        let rows: Vec<(&'static str, usize, u64)> = vec![
            ("live index: rare arm a search tree (before)", size_of::<MirrorTiered>(), clone_alloc_bytes(&tiered)),
            ("live index: rare arm a sorted run (now)", size_of::<ObjectIndex>(), declared_live_bytes),
            ("live index: no tiering, always boxed", size_of::<MirrorAlwaysBoxed>(), clone_alloc_bytes(&always)),
            ("live index: no tiering, held inline", size_of::<MirrorInline>(), clone_alloc_bytes(&inline)),
        ];

        println!("\n=== {label}: {buckets} buckets, {multi} of them multi-object ===");
        println!(
            "  {:<40} {:>6} {:>14} {:>14} {:>12}",
            "shape", "width", "heap bytes", "field bytes", "total/bucket"
        );
        for (name, width, charged) in &rows {
            let heap = charged.saturating_sub(spine(*width));
            let field = spine(*width);
            println!(
                "  {:<40} {:>6} {:>14} {:>14} {:>12.2}",
                name,
                width,
                heap,
                field,
                (heap + field) as f64 / buckets as f64
            );
            per_bucket.push((name, (heap + field) as f64 / buckets as f64));
        }

        let tomb_rows: Vec<(&'static str, usize, u64)> = vec![
            ("tombstone index: the full enum (before)", size_of::<MirrorTiered>(), clone_alloc_bytes(&tomb_tiered)),
            ("tombstone index: absence costs a pointer (now)", size_of::<DeletedObjectIndex>(), declared_tomb_bytes),
        ];
        for (name, width, charged) in &tomb_rows {
            let heap = charged.saturating_sub(spine(*width));
            let field = spine(*width);
            println!(
                "  {:<40} {:>6} {:>14} {:>14} {:>12.2}",
                name,
                width,
                heap,
                field,
                (heap + field) as f64 / buckets as f64
            );
            per_bucket.push((name, (heap + field) as f64 / buckets as f64));
        }

        // --- THE SAVING, AND THE SHARE THE TOMBSTONE TRADE TURNS ON. ---
        // What the probe charges for a clone of one of these vectors is ALREADY the field
        // bytes plus the heap: the clone reallocates the vector's own spine, which is exactly
        // `width x buckets`. Adding the spine on top would count the field bytes twice -- at the
        // OLD width in the before arm and the NEW width in the after arm, which inflates the
        // saving by exactly the difference being claimed.
        //
        // THE CONTROL FOR THAT, and it is available for free: in the before arm the tombstone
        // side holds nothing at all on the heap, every bucket being in the arm that allocates
        // nothing, so what the probe charges for it must be the spine EXACTLY. If it is not,
        // the charge is not what this arithmetic assumes and both totals are wrong.
        let tomb_before_charge = clone_alloc_bytes(&tomb_tiered);
        assert_eq!(
            spine(size_of::<MirrorTiered>()),
            tomb_before_charge,
            "a vector of {buckets} indexes that allocate nothing was charged \
             {tomb_before_charge} B against a spine of {} B; the probe is charging for \
             something other than the clone and the totals below are not what they say",
            spine(size_of::<MirrorTiered>())
        );

        let before = clone_alloc_bytes(&tiered) + tomb_before_charge;
        let now = declared_live_bytes + declared_tomb_bytes;
        assert!(
            now < before,
            "the object side charges {now} B where the shape before charged {before} B; the \
             change this module documents is not a saving on this distribution"
        );
        let carrying = tombstone_rows.iter().filter(|ids| !ids.is_empty()).count();
        println!(
            "  OBJECT SIDE: {before} B before, {now} B now -- saved {} B ({:.2} MiB), \
             {:.2} B/bucket",
            before - now,
            (before - now) as f64 / (1024.0 * 1024.0),
            (before - now) as f64 / buckets as f64
        );
        println!(
            "  buckets carrying a tombstone: {carrying} of {buckets} ({:.2}%) -- the pointer \
             shape wins below about a quarter and loses above it",
            100.0 * carrying as f64 / buckets as f64
        );
        assert!(
            carrying * 4 < buckets,
            "{carrying} of {buckets} buckets carry a tombstone; above about a quarter the \
             nullable-pointer shape costs more than the enum it replaced and the decision \
             recorded here is stale"
        );

        // --- THE BLOCK INDEX, PRICED RATHER THAN NAMED -- AND IT IS NO LONGER THE DOMINANT TERM. ---
        //
        // This note used to read "the block index is 104 of the node's 176 -- 56.5%" and name it as
        // the next thing to change. It WAS changed: the single block is behind a pointer now, the block
        // index is a 24-byte list header, and it is now a quarter of the node rather than over
        // half. What the note got right is the question it posed -- whether an inline arm earns its
        // width -- and what it could not see is that the answer depends on the ROUTING RANGE, which
        // decides how many buckets hold exactly one block. `inline_arm_trade.rs` is that
        // measurement. The census and the allocator reading below are still the right place for the
        // NEXT change to start, and they are measured here rather than assumed.
        let block_charge = clone_alloc_bytes(&block_indexes);
        let block_spine = spine(size_of::<BlockIndexMap>());
        let block_heap = block_charge.saturating_sub(block_spine);
        let block_multi = block_arms[2];
        assert_eq!(
            buckets,
            block_arms.iter().sum::<usize>(),
            "the block arm census counted {} buckets against {buckets}",
            block_arms.iter().sum::<usize>()
        );
        println!(
            "  NEXT TERM -- the block index: {} B of field x {buckets} = {block_spine} B, plus \
             {block_heap} B on the heap ({:.2} B/bucket), {:.1}% of the node's width",
            size_of::<BlockIndexMap>(),
            block_heap as f64 / buckets as f64,
            100.0 * size_of::<BlockIndexMap>() as f64 / size_of::<BucketNode>() as f64
        );
        println!(
            "    its arms: {} buckets hold no block, {} hold exactly one (inline), {block_multi} \
             hold several (a map) -- {:.2}% on the map arm",
            block_arms[0],
            block_arms[1],
            100.0 * block_multi as f64 / buckets as f64
        );
        if block_multi > 0 {
            println!(
                "    the map arm alone charges {:.1} B a bucket that is on it",
                block_heap as f64 / block_multi as f64
            );
        }

        std::hint::black_box((&tiered, &sorted, &always, &inline, &tomb_tiered, &tomb_absent));
        std::hint::black_box((&declared_live, &declared_tomb, &block_indexes));
    }

    assert_eq!(2, path_lengths.len(), "both arms must have run");
    assert_eq!(
        path_lengths[0], path_lengths[1],
        "the store path length moved between arms ({} then {}); allocation bytes move with it",
        path_lengths[0], path_lengths[1]
    );

    println!("\n=== flatness across the two corpora ===");
    let half = per_bucket.len() / 2;
    for index in 0..half {
        let (name, small) = per_bucket[index];
        let (name_big, big) = per_bucket[index + half];
        assert_eq!(name, name_big, "the two arms reported shapes in different orders");
        let ratio = if small > 0.0 { big / small } else { 1.0 };
        println!("  {name:<44} {small:>9.2} -> {big:>9.2} B/bucket  ({ratio:.3}x)");
        assert!(
            ratio < 1.25,
            "{name} costs {small:.2} B/bucket at the small corpus and {big:.2} at the large \
             ({ratio:.3}x) -- it grows with the corpus, which is a finding and not a budget"
        );
    }
}

/// THE READ PATH, PRICED. A representation that makes the common lookup slower to make the
/// structure smaller is declined here, with the number that declines it.
///
/// `contains` is the read this structure exists for: the object fold asks it once per block, and
/// the delete path asks it once per key. The sweep below asks it over the WHOLE measured
/// distribution rather than over one object, because a microbench on a single index measures the
/// wrong regime -- a bucket holding one id and a bucket holding eight take different paths and
/// the distribution is nearly half and half.
///
/// ABBA ORDER, not interleaving. The two arms run A, B, B, A and each arm's two readings are
/// summed, so a warm-up or a drift that favours whichever ran first cancels instead of being
/// attributed to a representation.
#[test]
fn the_read_path_of_each_object_index_shape_is_priced() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
    );
    engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1, load_version: 0, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 0, end_routing_bucket: 1023, readonly: false, table_name: String::new(),
    });
    objside_seed(&engine, 2_000, true);

    let live_rows = {
        engine.shards.with_state(1, |state| {
            let shard = state.expect("shard is loaded");
            object_id_rows(shard).0
        })
    };
    let buckets = live_rows.len();
    assert!(buckets > 0, "denominator: no buckets to sweep");
    let multi = live_rows.iter().filter(|ids| ids.len() >= 2).count();
    assert!(
        multi > 0,
        "the sweep reached no multi-object bucket, so it prices only the arm the two shapes share"
    );

    let tiered: Vec<MirrorTiered> = live_rows.iter().map(|ids| mirror_tiered(ids)).collect();
    // The AFTER arm is the declaration itself, not a mirror of it: a read-path comparison that
    // timed a mirror would be timing something the engine does not run.
    let sorted: Vec<ObjectIndex> = live_rows
        .iter()
        .map(|ids| ids.iter().copied().collect::<ObjectIndex>())
        .collect();

    // Every id that is present, plus one that is not, per bucket. The absent probe is what makes
    // this a search rather than a hit on the first element.
    let probes: Vec<Vec<u64>> = live_rows
        .iter()
        .map(|ids| {
            let mut probe = ids.clone();
            probe.push(0xFFFF_FFFF_FFFF_FFFF);
            probe
        })
        .collect();

    let sweep_tiered = || {
        let mut hits = 0usize;
        for (index, probe) in probes.iter().enumerate() {
            for id in probe {
                let found = match &tiered[index] {
                    MirrorTiered::Empty => false,
                    MirrorTiered::One(held) => held == id,
                    MirrorTiered::Many(set) => set.contains(id),
                };
                hits += usize::from(found);
            }
        }
        hits
    };
    let sweep_sorted = || {
        let mut hits = 0usize;
        for (index, probe) in probes.iter().enumerate() {
            for id in probe {
                hits += usize::from(sorted[index].contains(id));
            }
        }
        hits
    };

    const ROUNDS: usize = 40;
    let mut tree_ns = 0u128;
    let mut run_ns = 0u128;
    let mut tree_hits = 0usize;
    let mut run_hits = 0usize;

    // A, B, B, A -- repeated, so an order effect cancels rather than being attributed.
    for _ in 0..ROUNDS {
        let t0 = std::time::Instant::now();
        tree_hits += sweep_tiered();
        tree_ns += t0.elapsed().as_nanos();

        let t1 = std::time::Instant::now();
        run_hits += sweep_sorted();
        run_ns += t1.elapsed().as_nanos();

        let t2 = std::time::Instant::now();
        run_hits += sweep_sorted();
        run_ns += t2.elapsed().as_nanos();

        let t3 = std::time::Instant::now();
        tree_hits += sweep_tiered();
        tree_ns += t3.elapsed().as_nanos();
    }

    // --- The two arms must agree on the ANSWER, or the faster one is faster at being wrong. ---
    assert_eq!(
        tree_hits, run_hits,
        "the two representations answered {tree_hits} and {run_hits} hits over the same probes; \
         a timing comparison between shapes that disagree is meaningless"
    );
    let probe_count: usize = probes.iter().map(|p| p.len()).sum();
    assert!(
        tree_hits > 0,
        "the sweep found nothing; a `contains` that never hits prices only the miss path"
    );
    assert!(
        tree_hits < probe_count * 2 * ROUNDS,
        "the sweep hit on every probe including the absent one, so the miss path was never taken"
    );

    let lookups = (probe_count * 2 * ROUNDS) as f64;
    println!(
        "{buckets} buckets ({multi} multi-object), {probe_count} probes, {ROUNDS} ABBA rounds"
    );
    println!(
        "  tree in the rare arm : {:>12} ns total, {:>7.2} ns/lookup",
        tree_ns,
        tree_ns as f64 / lookups
    );
    println!(
        "  sorted run in it     : {:>12} ns total, {:>7.2} ns/lookup",
        run_ns,
        run_ns as f64 / lookups
    );
    println!(
        "  the run is {:.3}x the tree's time per lookup",
        run_ns as f64 / tree_ns as f64
    );
}

// -------------------------------------------------------------------------------------------
// DIRECTION DECIDES THE TEST.
//
// An object index that LOSES an entry is silent data loss: the object is still in the store, the
// bucket still routes to it, and nothing finds it -- `object_manager`'s fold stops reporting it
// and the delete path stops retiring its blocks. An index that KEEPS too much is merely fat. So
// every assertion below is the strong form: the FULL SET of entries, element by element, against
// a control built with the container the arm used to be, in both the single and the multi case,
// and with the transition driven in both directions -- a bucket that grows from one object to
// many, and one that shrinks back.
// -------------------------------------------------------------------------------------------

/// The control: what a search-tree set makes of the same operations.
///
/// It is the container this arm held before, so a disagreement between the two is exactly the
/// regression this change could cause, and the comparison is against something that was already
/// correct rather than against a second copy of the code under test.
fn control_set(ids: &[u64]) -> BTreeSet<u64> {
    ids.iter().copied().collect()
}

fn entries(index: &ObjectIndex) -> Vec<u64> {
    index.iter().copied().collect()
}

/// THE SLOT ARRAY IS DEDUPLICATED AFTER EVERY MUTATION, AND WHAT IT WRITES IS STILL ASCENDING.
///
/// WHAT THIS TEST USED TO SAY. It was
/// `the_sorted_run_stays_sorted_and_deduplicated_through_every_mutation`, and it asserted that
/// ITERATION was strictly ascending -- because the arm was a sorted run, the stored spelling was the
/// iteration order, and `contains` answered by bisection. ALL THREE HAVE NOW MOVED: the arm is a SLOT
/// ARRAY so iteration is in slot order, `contains` is a walk, and the stored spelling is the slot
/// array itself.
///
/// THE THIRD MOVED LAST AND THIS TEST IS WHERE IT IS RECORDED. It read "the stored spelling is still
/// ascending, because the Serialize impl sorts rather than taking the container's order", and that
/// was true until a slot had to survive a load: a sorted spelling cannot carry a position, so the
/// wire became slot order with a null for a placeholder and the format stamp paid for it. RESTATED
/// rather than re-goldened -- the assertion that reversed is called out at the point it reversed.
///
/// SO THE CLAIM SPLITS IN TWO AND BOTH HALVES ARE DRIVEN HERE. The SET is unchanged -- same ids, no
/// duplicates, same membership answers, compared element by element against the container the arm
/// used to be. The ORDER claim is now that the WIRE is the SLOT ARRAY: `serde_json` of the index must
/// be the ids in the slots they were filed into, which for this fixture is not ascending.
///
/// AND THE FIXTURE IS CHOSEN SO SLOT ORDER IS NOT ASCENDING, which is the only way either half can
/// fail visibly: every id but the first belongs BEFORE something already filed, so an implementation
/// that wrote slot order would write them backwards and an implementation that compacted would
/// renumber on every remove.
#[test]
fn the_slot_array_stays_deduplicated_and_what_it_writes_is_now_the_slot_array() {
    let inserted = [900u64, 5, 700, 1, 800, 0, u64::MAX, 400];
    let mut index = ObjectIndex::default();
    let mut control = BTreeSet::new();

    for (step, id) in inserted.iter().enumerate() {
        let index_said = index.insert(*id);
        let control_said = control.insert(*id);
        assert_eq!(
            control_said, index_said,
            "step {step}: inserting {id} answered {index_said}, the control answered \
             {control_said}"
        );
        assert_eq!(
            control.iter().copied().collect::<Vec<u64>>(),
            index.sorted_ids(),
            "step {step}: after inserting {id} the array and the control hold different entries"
        );
        // THE WIRE IS THE SLOT ARRAY, stated directly rather than inferred from the comparison
        // above. REVERSED: this asserted the written sequence was strictly ASCENDING, which was the
        // claim that no stored byte moved. The element type is nullable now, because a placeholder
        // is a stored position rather than an omission.
        let written: Vec<Option<u64>> =
            serde_json::from_str(&serde_json::to_string(&index).expect("serializes"))
                .expect("a sequence of nullable ids");
        assert_eq!(
            inserted[..=step].iter().map(|id| Some(*id)).collect::<Vec<Option<u64>>>(),
            written,
            "step {step}: what the index writes is not the slots it filed: {written:?}"
        );
        // AND THE SET IT WRITES IS STILL WHAT IT HOLDS, which is the half that did not move.
        let mut written_ids: Vec<u64> = written.iter().filter_map(|slot| *slot).collect();
        written_ids.sort_unstable();
        assert_eq!(
            control.iter().copied().collect::<Vec<u64>>(),
            written_ids,
            "step {step}: what the index writes is not what it holds"
        );
        // And the slot an id is in is the slot it was given. Every id filed so far keeps its
        // position, which an append-or-refill array guarantees and a sorted run did not.
        for (expected_slot, filed) in inserted[..=step].iter().enumerate() {
            assert_eq!(
                index.slot_of(filed),
                Some(expected_slot),
                "step {step}: id {filed} moved off slot {expected_slot}, so an insert renumbered it"
            );
        }
    }

    // SLOT ORDER IS NOT ASCENDING on this fixture, which is what makes the two halves above
    // distinguishable. Asserted, because a fixture that happened to file in order would pass an
    // ASCENDING Serialize impl and a positional one alike -- the direction of the trap reversed
    // with the change, and the control is still the thing that closes it.
    let slot_order: Vec<u64> = entries(&index);
    assert_eq!(
        inserted.to_vec(),
        slot_order,
        "the ids are not in the slots they were filed into, so nothing above observes stability"
    );
    assert_ne!(
        slot_order,
        index.sorted_ids(),
        "the fixture's slot order is already ascending, so an ascending Serialize impl would pass \
         the wire assertions above for the wrong reason"
    );

    // Re-inserting every id must change nothing and must answer false.
    for id in &inserted {
        assert!(!index.insert(*id), "re-inserting {id} reported a new entry");
    }
    assert_eq!(
        control.iter().copied().collect::<Vec<u64>>(),
        index.sorted_ids(),
        "re-inserting every held id changed the set"
    );
    assert_eq!(inserted.len(), index.object_count(), "a duplicate reached the array");
    assert_eq!(
        inserted.len(),
        index.slot_count(),
        "re-inserting a held id took a new slot, so the array grows on a no-op"
    );

    // Removing, in a different order, and an id that was never held. The slot a REMOVAL leaves is a
    // placeholder, so every id above it keeps its position -- the half a sorted run got wrong.
    assert!(!index.remove(&123_456), "removing an absent id reported a removal");
    let highest = index.slot_of(&400).expect("400 is filed");
    for id in [700u64, 0, u64::MAX, 900] {
        let slot_of_victim = index.slot_of(&id).expect("the victim is filed");
        assert!(index.remove(&id), "removing held id {id} reported nothing");
        control.remove(&id);
        assert_eq!(
            control.iter().copied().collect::<Vec<u64>>(),
            index.sorted_ids(),
            "after removing {id} the array and the control disagree"
        );
        assert_eq!(
            index.id_at(slot_of_victim),
            None,
            "the slot {id} was in did not become a placeholder, so the array compacted"
        );
        assert_eq!(
            index.slot_of(&400),
            Some(highest),
            "removing {id} moved id 400 off slot {highest}: the hole was closed rather than left"
        );
    }

    // And the fixture reached both arms, or it proved one of them and not the other.
    assert!(
        matches!(index, ObjectIndex::Many(_)),
        "the fixture never built the multi-entry arm, so it cannot tell it from a constant"
    );
}

/// THE TRANSITION, DRIVEN IN BOTH DIRECTIONS.
///
/// One object becomes many and many becomes one again, and at every step the whole set is compared
/// element by element against the control. Compared as a SET, through `sorted_ids`: the arm is a slot
/// array now, so its iteration order is the order ids were FILED and not an ordering of ids, and a
/// comparison against a search tree's order would be comparing two different questions.
///
/// THE SHRINK DIRECTION IS THE ONE THAT CAN LOSE AN ENTRY SILENTLY, and it has a second hazard now.
/// It used to be only "which id survives" -- an implementation taking the first rather than the only
/// keeps the count right and the contents wrong. The slot array adds "does the survivor keep its
/// slot", and the two cases below differ by exactly that: removing the LAST of two leaves the survivor
/// in slot 0 with nothing above it, so giving the allocation back renumbers nothing and is allowed;
/// removing the FIRST of two leaves the survivor in slot 1, so giving it back would renumber the
/// survivor to slot 0 and retire slot 1. That is the collapse #2023 drove as "the collapse retired
/// ordinal 1", and it is the one that no longer happens. Both are driven, because an implementation
/// that refused BOTH collapses would keep a box for the rest of a bucket's life and an implementation
/// that allowed both would lose the slot.
#[test]
fn an_object_set_survives_growing_past_one_and_shrinking_back() {
    // Chosen so "keep the first" and "keep the last" give different answers at every shrink.
    let ids = [500u64, 100, 900, 300];

    let mut index = ObjectIndex::default();
    let mut control: BTreeSet<u64> = BTreeSet::new();

    assert!(index.is_empty(), "a fresh index must be empty");
    assert_eq!(0, index.object_count(), "a fresh index must hold nothing");
    assert_eq!(0, index.slot_count(), "a fresh index must have no slots either");

    // --- GROW: Empty -> One -> Many. ---
    index.insert(ids[0]);
    control.insert(ids[0]);
    assert!(
        matches!(index, ObjectIndex::One(held) if held == ids[0]),
        "one id must be held inline"
    );
    assert_eq!(control_set(&ids[..1]).into_iter().collect::<Vec<u64>>(), index.sorted_ids());
    assert_eq!(
        index.slot_of(&ids[0]),
        Some(0),
        "the inline id must answer slot 0, or `One` and a one-slot array are distinguishable"
    );

    for (at, id) in ids.iter().enumerate().skip(1) {
        index.insert(*id);
        control.insert(*id);
        assert!(
            matches!(index, ObjectIndex::Many(_)),
            "at {at} ids the index must have taken the multi-entry arm"
        );
        assert_eq!(
            control.iter().copied().collect::<Vec<u64>>(),
            index.sorted_ids(),
            "growing to {} ids lost or gained an entry",
            at + 1
        );
        assert_eq!(
            index.slot_of(id),
            Some(at),
            "id {id} did not append into slot {at}, so growing renumbers"
        );
        for held in &control {
            assert!(index.contains(held), "the index stopped finding {held} after growing");
        }
    }
    assert_eq!(
        ids.len(),
        index.slot_count(),
        "growing by appends left {} slots for {} ids",
        index.slot_count(),
        ids.len()
    );

    // --- SHRINK: Many -> One -> Empty, removing back down from the TOP. Every victim is the last
    // slot, so every removal trims a tail and nothing is left holding a placeholder -- which is what
    // makes the array end at `Empty` rather than at an array of holes.
    for id in ids.iter().rev() {
        index.remove(id);
        control.remove(id);
        assert_eq!(
            control.iter().copied().collect::<Vec<u64>>(),
            index.sorted_ids(),
            "shrinking past {id} lost or kept the wrong entry"
        );
        for held in &control {
            assert!(index.contains(held), "the index stopped finding {held} after shrinking");
            assert!(
                index.slot_of(held).is_some(),
                "{held} is contained but has no slot, so the two readers disagree"
            );
        }
        assert_eq!(control.len(), index.object_count(), "the count disagrees with the control");
        assert_eq!(
            control.len(),
            index.slot_count(),
            "removing from the TOP left {} slots for {} ids, so a tail of placeholders was kept",
            index.slot_count(),
            control.len()
        );
    }

    assert!(index.is_empty(), "removing every id must leave the index empty");
    assert!(
        matches!(index, ObjectIndex::Empty),
        "an index that has been emptied must be back in the arm that costs nothing, or a bucket \
         that briefly held two objects keeps an allocation for the rest of its life"
    );

    // --- THE TWO COLLAPSES, which differ by whether anything would be renumbered. ---
    //
    // (i) REMOVE THE LAST OF TWO. The survivor is in slot 0 with no slot above it, so `One` and the
    // array are indistinguishable through `slot_of`/`id_at` and the allocation goes back.
    let mut two: ObjectIndex = [500u64, 100].into_iter().collect();
    assert_eq!(two.slot_of(&500), Some(0), "500 was filed first and must hold slot 0");
    assert_eq!(two.slot_of(&100), Some(1), "100 was filed second and must hold slot 1");
    assert!(two.remove(&100), "removing the id in the last slot must report a removal");
    assert!(
        matches!(two, ObjectIndex::One(500)),
        "after shrinking to one the remaining id must be 500, held inline; it is {two:?}"
    );
    assert_eq!(two.id_at(0), Some(500), "slot 0 must still name 500");
    assert_eq!(two.id_at(1), None, "there must be no slot 1");

    // (ii) REMOVE THE FIRST OF TWO. The survivor is in slot 1, so the arm must STAY, placeholder and
    // all. This is the case the old `shrink` collapsed, retiring slot 1 and renumbering the survivor.
    let mut two: ObjectIndex = [500u64, 100].into_iter().collect();
    assert!(two.remove(&500), "removing the id in slot 0 must report a removal");
    assert!(
        matches!(two, ObjectIndex::Many(_)),
        "the arm collapsed with a live id in slot 1: that renumbers the survivor to slot 0 and \
         retires slot 1. It is {two:?}"
    );
    assert_eq!(two.object_count(), 1, "one id must be left");
    assert_eq!(two.slot_count(), 2, "the placeholder must still occupy slot 0");
    assert_eq!(two.id_at(0), None, "slot 0 must be a placeholder");
    assert_eq!(two.id_at(1), Some(100), "slot 1 must still name 100");
    assert_eq!(two.sorted_ids(), vec![100u64], "the survivor is not the right id");
    // And removing the survivor gives everything back, because no live slot is left to preserve.
    assert!(two.remove(&100), "removing the survivor must report a removal");
    assert!(matches!(two, ObjectIndex::Empty), "an emptied array must cost nothing; it is {two:?}");
}

/// THE TOMBSTONE SIDE HAS EXACTLY ONE SPELLING FOR "NOTHING", AND GIVES THE ALLOCATION BACK.
///
/// The shape only pays while a bucket that carries no tombstone costs one null pointer, so a
/// bucket that carried one and had it cleared has to return to that state rather than keeping an
/// empty box for the rest of its life. Two buckets holding no tombstone must also compare equal,
/// which they cannot if "nothing" has two spellings.
#[test]
fn the_tombstone_index_gives_its_allocation_back_when_it_empties() {
    let mut tombstones = DeletedObjectIndex::default();
    assert!(tombstones.is_empty(), "a fresh tombstone index holds nothing");
    assert_eq!(0, tombstones.object_count());
    assert!(!tombstones.contains(&7), "a fresh index cannot contain anything");
    assert!(!tombstones.remove(&7), "removing from a fresh index reports nothing");
    assert_eq!(
        DeletedObjectIndex::default(),
        tombstones,
        "an index that has never held anything must equal a fresh one"
    );

    tombstones.extend([9u64, 4, 9]);
    // SORTED, not iterated: the arm is a slot array, so `iter` yields the order the ids were filed
    // (9 then 4) while `sorted_ids` -- which is what the Serialize impl writes -- is ascending.
    assert_eq!(vec![9u64, 4], tombstones.iter().copied().collect::<Vec<u64>>());
    assert_eq!(vec![4u64, 9], tombstones.sorted_ids());
    assert_eq!(2, tombstones.object_count(), "the repeated id must have collapsed");
    assert!(tombstones.contains(&9) && tombstones.contains(&4));
    assert_ne!(
        DeletedObjectIndex::default(),
        tombstones,
        "an index holding two ids must not equal an empty one"
    );

    assert!(tombstones.remove(&4));
    assert_eq!(vec![9u64], tombstones.iter().copied().collect::<Vec<u64>>());
    assert!(tombstones.remove(&9));
    assert!(tombstones.is_empty(), "removing the last id must leave it empty");
    assert_eq!(
        DeletedObjectIndex::default(),
        tombstones,
        "an index emptied by removal must compare EQUAL to a fresh one; it does not, so \
         `nothing` has two spellings and the empty state is still carrying an allocation"
    );

    // The round trip: emptied, it writes and loads as the empty sequence it always did.
    let json = serde_json::to_string(&tombstones).expect("serializes");
    assert_eq!("[]", json, "an emptied tombstone index must still spell itself []");
    let loaded: DeletedObjectIndex = serde_json::from_str("[]").expect("loads");
    assert_eq!(DeletedObjectIndex::default(), loaded, "an empty sequence must load as nothing");
    let loaded: DeletedObjectIndex = serde_json::from_str("[5,5,2]").expect("loads");
    assert_eq!(
        vec![5u64, 2],
        loaded.iter().copied().collect::<Vec<u64>>(),
        "a loaded sequence arrives in the slots the WIRE order hands out: it is re-filed through \
         `insert`, so 5 takes slot 0 and 2 takes slot 1"
    );
    assert_eq!(
        vec![2u64, 5],
        loaded.sorted_ids(),
        "a loaded sequence must still be DEDUPLICATED, and sortable back to what the tree form \
         iterated"
    );
    assert_eq!(
        "[2,5]",
        serde_json::to_string(&loaded).expect("serializes"),
        "and must WRITE ascending whatever slots it loaded into, or a reload would move the bytes"
    );
}

/// THE STORED SPELLING OF THE OBJECT SIDE DID NOT MOVE, DRIVEN IN BOTH DIRECTIONS.
///
/// The strings below are CAPTURED BYTES, not expectations written by hand: each one is what a
/// binary built at `5f86d420f` wrote for the same fixture, read out of that binary's own output.
/// Driving it that way is the point -- the two representations are different containers holding
/// the same ids, and whether they write the same sequence is a question about two binaries and
/// not about one reading of the code.
///
///   * NEW WRITE, OLD BYTES. Every fixture serializes to exactly the string the older binary
///     wrote for it, key for key and element for element.
///   * OLD WRITE, NEW READ. Every one of those strings loads here and recovers the object sets
///     ELEMENT BY ELEMENT, compared against a control built from the container the arm used to
///     hold -- so a run that arrived out of order, short an id, or carrying a duplicate fails.
///
/// The sets span the cases that can differ: nothing, one, several, and the extremes of the id
/// range -- `0` and `u64::MAX`, which are where a representation that reserved a bit for a tag
/// would have lost an id.
#[test]
fn the_stored_spelling_of_the_object_side_moved_in_exactly_the_live_object_list() {
    // (name, live ids, tombstone ids, the bytes `5f86d420f` wrote)
    let fixtures: Vec<(&str, Vec<u64>, Vec<u64>, &str)> = vec![
        (
            "nothing on either side",
            vec![],
            vec![],
            "{\"routing_slot\":7,\"layout\":\"MultiObject\",\"dirty\":true,\"deleted\":false,\
             \"meta_loaded\":true,\"loading\":false,\"in_memory\":true,\"ttl_ms\":5000,\
             \"dirty_generation\":3,\"last_dump_sequence\":11,\"object_index\":[],\
             \"deleted_object_index\":[],\"block_index\":{}}",
        ),
        (
            "one object, no tombstone",
            vec![42],
            vec![],
            "{\"routing_slot\":7,\"layout\":\"MultiObject\",\"dirty\":true,\"deleted\":false,\
             \"meta_loaded\":true,\"loading\":false,\"in_memory\":true,\"ttl_ms\":5000,\
             \"dirty_generation\":3,\"last_dump_sequence\":11,\"object_index\":[42],\
             \"deleted_object_index\":[],\"block_index\":{}}",
        ),
        (
            "one object, one tombstone",
            vec![42],
            vec![42],
            "{\"routing_slot\":7,\"layout\":\"MultiObject\",\"dirty\":true,\"deleted\":false,\
             \"meta_loaded\":true,\"loading\":false,\"in_memory\":true,\"ttl_ms\":5000,\
             \"dirty_generation\":3,\"last_dump_sequence\":11,\"object_index\":[42],\
             \"deleted_object_index\":[42],\"block_index\":{}}",
        ),
        (
            "several objects and several tombstones, both ends of the id range",
            vec![9, 1, u64::MAX, 0, 7],
            vec![u64::MAX, 0],
            "{\"routing_slot\":7,\"layout\":\"MultiObject\",\"dirty\":true,\"deleted\":false,\
             \"meta_loaded\":true,\"loading\":false,\"in_memory\":true,\"ttl_ms\":5000,\
             \"dirty_generation\":3,\"last_dump_sequence\":11,\
             \"object_index\":[0,1,7,9,18446744073709551615],\
             \"deleted_object_index\":[0,18446744073709551615],\"block_index\":{}}",
        ),
        (
            "several objects, no tombstone",
            vec![300, 200, 100],
            vec![],
            "{\"routing_slot\":7,\"layout\":\"MultiObject\",\"dirty\":true,\"deleted\":false,\
             \"meta_loaded\":true,\"loading\":false,\"in_memory\":true,\"ttl_ms\":5000,\
             \"dirty_generation\":3,\"last_dump_sequence\":11,\"object_index\":[100,200,300],\
             \"deleted_object_index\":[],\"block_index\":{}}",
        ),
    ];

    assert_eq!(5, fixtures.len(), "all five captured spellings must be driven");
    // WHAT MOVED, AS A LITERAL PAIR PER FIXTURE and never computed from the node under test.
    //
    // The live object list is written in SLOT order now rather than ascending, so the two fixtures
    // that file more than one object in a non-ascending order write different bytes. Every other
    // byte -- including the whole tombstone side, which stays ascending because nothing names a
    // tombstone by slot -- is still compared against what the older binary wrote.
    //
    // Stated as (fixture, old spelling, new spelling) rather than re-captured wholesale, so the
    // diff says which field moved and a move anywhere else still fails the equality below.
    let object_list_moved: [(&str, &str, &str); 2] = [
        (
            "several objects and several tombstones, both ends of the id range",
            "\"object_index\":[0,1,7,9,18446744073709551615]",
            "\"object_index\":[9,1,18446744073709551615,0,7]",
        ),
        (
            "several objects, no tombstone",
            "\"object_index\":[100,200,300]",
            "\"object_index\":[300,200,100]",
        ),
    ];
    let mut reached_moved = 0usize;
    let mut round_trip_bytes_differed = 0usize;
    let mut reached_unmoved = 0usize;
    let mut reached_multi_live = 0usize;
    let mut reached_multi_dead = 0usize;

    for (name, live, dead, captured) in &fixtures {
        let node = BucketNode {
            wal_address_absence: Default::default(),
            routing_bucket: 7,
            layout: BucketLayoutState::MultiObject,
            flags: BucketFlags::default().with(BucketFlags::DIRTY, true).with(BucketFlags::DELETED, false).with(BucketFlags::META_LOADED, true).with(BucketFlags::LOADING, false).with(BucketFlags::IN_MEMORY, true),
            ttl_ms: BucketTtl::from_ms(Some(5_000)),
            dirty_generation: 3,
            first_dirty_wal_sequence: 41,
            first_dirty_index_log_sequence: 42,
            object_index: live.iter().copied().collect(),
            deleted_object_index: dead.iter().copied().collect(),
            block_index: BlockIndexMap::default(),
            tombstone_elements: TombstoneElements::default(),
        };
        if live.len() >= 2 {
            reached_multi_live += 1;
        }
        if dead.len() >= 2 {
            reached_multi_dead += 1;
        }

        // --- NEW WRITE, against the bytes the older binary produced, MINUS ONE KEY. ---
        //
        // `last_dump_sequence` is the only difference, and it is DERIVED from the captured string
        // rather than written out again by hand: the expectation is the older binary's own bytes
        // with that one key deleted, so every other byte is still being compared against what
        // `5f86d420f` wrote. The assertion below that the deletion changed something is what stops
        // this reading as an equality against itself.
        let mut expected_now = captured.replace("\"last_dump_sequence\":11,", "");
        match object_list_moved.iter().find(|(fixture, _, _)| fixture == name) {
            Some((_, was, now)) => {
                assert!(
                    expected_now.contains(was),
                    "{name}: the captured spelling does not contain {was}, so the stated move is \
                     against bytes this fixture never wrote"
                );
                expected_now = expected_now.replace(was, now);
                assert!(
                    !expected_now.contains(was),
                    "{name}: the stated move left the old spelling in place"
                );
                reached_moved += 1;
            }
            None => {
                // Nothing to move: with fewer than two objects filed, slot order IS ascending, so
                // the positional spelling and the ascending one are the same bytes.
                assert!(
                    live.len() < 2,
                    "{name}: {} objects are filed and no move is stated for this fixture, so a \
                     spelling that moved would be read as one that did not",
                    live.len()
                );
                reached_unmoved += 1;
            }
        }
        assert_ne!(
            *captured, expected_now,
            "{name}: the captured spelling does not contain the key this change removes, so the \
             expectation below is the captured string unmodified and proves nothing about the \
             removal"
        );
        let written = serde_json::to_string(&crate::engine::state::NodeNamedBy(&node, &[])).expect("a node serializes");
        assert_eq!(
            expected_now, written,
            "{name}: the stored spelling moved against what 5f86d420f wrote, in some way other \
             than dropping last_dump_sequence"
        );

        // --- OLD WRITE, NEW READ, element by element against the control. ---
        let loaded: BucketNode = serde_json::from_str(captured).expect("the older bytes must load");
        let control_live: Vec<u64> = control_set(live).into_iter().collect();
        let control_dead: Vec<u64> = control_set(dead).into_iter().collect();
        assert_eq!(
            control_live,
            loaded.object_index.iter().copied().collect::<Vec<u64>>(),
            "{name}: the live object set did not come back element for element"
        );
        assert_eq!(
            control_dead,
            loaded.deleted_object_index.iter().copied().collect::<Vec<u64>>(),
            "{name}: the tombstone set did not come back element for element"
        );
        assert_eq!(control_live.len(), loaded.object_index.object_count(), "{name}: live count moved");
        assert_eq!(
            control_dead.len(),
            loaded.deleted_object_index.object_count(),
            "{name}: tombstone count moved"
        );
        for id in &control_live {
            assert!(loaded.object_index.contains(id), "{name}: {id} loaded but cannot be found");
        }
        for id in &control_dead {
            assert!(
                loaded.deleted_object_index.contains(id),
                "{name}: tombstone {id} loaded but cannot be found"
            );
        }

        // AND WHAT IT LOADED WRITES BACK TO ITS OWN BYTES, which is a DIFFERENT expectation from
        // the new write above and was briefly conflated with it.
        //
        // The new write is in slot order, because a freshly built node filed its objects in the
        // fixture's order. A node LOADED from the older ascending bytes has its objects in
        // ASCENDING slots -- that is where the old loader would have put them too -- so it
        // re-serializes as the ascending sequence it came from. An older index therefore rewrites
        // as itself and no store renumbers by being read.
        //
        // So this compares against the captured bytes WITHOUT the stated move applied, and the
        // assertion below that the two expectations differ is what stops this reading as a
        // duplicate of the one above.
        let expected_round_trip = captured.replace("\"last_dump_sequence\":11,", "");
        let round =
            serde_json::to_string(&crate::engine::state::NodeNamedBy(&loaded, &[])).expect("a loaded node re-serializes");
        assert_eq!(
            expected_round_trip, round,
            "{name}: a load-then-write did not round-trip to the bytes it was read from, so \
             reading an older index moves its slots"
        );
        if object_list_moved.iter().any(|(fixture, _, _)| fixture == name) {
            assert_ne!(
                expected_round_trip, expected_now,
                "{name}: the new write and the load-then-write expect the same bytes on a fixture \
                 whose spelling moved, so one of the two assertions is redundant"
            );
            round_trip_bytes_differed += 1;
        }
    }

    // --- NON-VACUITY: the fixtures must reach the arms this change touched. ---
    assert!(
        round_trip_bytes_differed == 2,
        "{round_trip_bytes_differed} fixtures showed a new write and a load-then-write expecting \
         different bytes. Both fixtures whose spelling moved must, or the claim that an older index \
         rewrites as itself is not being driven"
    );
    assert!(
        reached_moved == 2,
        "the stated move was applied to {reached_moved} fixtures, not the two that file more than \
         one object out of order. A move applied to none would make every equality below an \
         equality against the old bytes"
    );
    assert!(
        reached_unmoved >= 2,
        "only {reached_unmoved} fixtures were asserted NOT to move, so nothing here shows the \
         change is confined to the arm that holds several objects"
    );
    assert!(
        reached_multi_live >= 2,
        "only {reached_multi_live} fixtures hold two or more objects; the arm this change \
         rewrote would barely be driven"
    );
    assert!(
        reached_multi_dead >= 1,
        "no fixture holds two or more tombstones, so the tombstone side's boxed arm is untested"
    );

    // --- A SPELLING THAT DIFFERS MUST BE SEEN TO DIFFER. ---
    //
    // The control for the comparison above: every assertion in this test is an equality against
    // a captured string, and an equality that cannot fail proves nothing. One byte is changed in
    // a captured spelling and the same comparison must reject it.
    let (_, _, _, captured) = &fixtures[3];
    let injected = captured.replace("\"object_index\":[0,1,7,9", "\"object_index\":[1,7,9");
    assert_ne!(*captured, injected.as_str(), "the injection must change the string");
    let short: BucketNode = serde_json::from_str(&injected).expect("the injected bytes load");
    assert_ne!(
        vec![0u64, 1, 7, 9, u64::MAX],
        short.object_index.iter().copied().collect::<Vec<u64>>(),
        "a spelling with an id removed compared EQUAL to the full one; the element-by-element \
         comparison above cannot report a difference and proves nothing"
    );
    assert_eq!(4, short.object_index.object_count(), "the injected spelling must hold one id fewer");
}

/// A TOMBSTONE'S ELEMENT NAME IS ON THE WIRE, AND AN ORDINARY NODE STILL SPELLS WHAT IT DID.
///
/// The element a removal is about moved OFF the block entry and onto the bucket, which makes it a
/// stored format in a new place. Two things have to hold and they pull in opposite directions, so
/// both are driven here rather than one being inferred from the other:
///
///   * A NODE WITH NO REMOVAL MUST NOT GROW A KEY.
///     `the_stored_spelling_of_a_bucket_node_did_not_move` above is that half, and it asserts the
///     exact byte string -- so the skip-when-empty is already held by a golden that fails on an
///     added key. This arm only re-states the consequence: the key is ABSENT, not `[]`.
///   * A NODE WITH A REMOVAL MUST CARRY THE ELEMENT AND READ IT BACK. Without this the row is
///     written and dropped, and a removal survives a reload as a tombstone entry nothing can
///     identify: the next re-add cannot find it to clear, so it is restated for ever, and the
///     retention stops being bounded at one row per distinct element removed. That is the
///     "a removal must keep working across a cold reload" property, at the layer that decides it.
///
/// THE ROUND TRIP IS THE ASSERTION, not the presence of the key. A key that is written and then
/// IGNORED on the way in -- which is what an unlisted name does, because the node's field resolver
/// maps anything it does not know to `Ignore` -- produces exactly the same serialized bytes as a
/// key that works. So the row is read back and compared whole.
#[test]
fn a_bucket_nodes_tombstone_rows_survive_the_wire() {
    let address =
        crate::block_store::ElementEntry::from_parts(3, 128, 48, Some(2), Some(99));
    let mut node = wire_fixture(Some(5_000));
    node.record_tombstone_element(
        &std::sync::Arc::from("tw/set"),
        crate::engine::storage_bucket_internals::stored_model_kind("set"),
        "6d2d31",
        &address,
    );
    assert_eq!(
        1,
        node.tombstone_elements.len(),
        "the fixture did not record a row, so the round trip below would hold vacuously"
    );

    let bytes = serde_json::to_string(&crate::engine::state::NodeNamedBy(&node, &[])).expect("a node serializes");
    assert!(
        bytes.contains("\"tombstone_elements\":"),
        "a node holding a removal did not write the element it is about: {bytes}"
    );
    assert!(
        bytes.contains("6d2d31"),
        "the key is written but the element name is not in it: {bytes}"
    );

    // AND THE EMPTY NODE IS STILL SILENT, stated here beside its opposite so the two cannot drift.
    let empty =
        serde_json::to_string(&crate::engine::state::NodeNamedBy(&wire_fixture(Some(5_000)), &[])).expect("a node serializes");
    assert!(
        !empty.contains("tombstone_elements"),
        "a bucket that has never had a removal grew a key: {empty}"
    );

    let back: BucketNode = serde_json::from_str(&bytes).expect("a node deserializes");
    assert_eq!(
        node.tombstone_elements, back.tombstone_elements,
        "the tombstone rows did not survive the wire: wrote {:?}, read {:?}",
        node.tombstone_elements, back.tombstone_elements
    );
    assert_eq!(
        Some((3, 128, 48)),
        back.tombstone_element_block(
            "tw/set",
            crate::engine::storage_bucket_internals::stored_model_kind("set"),
            "6d2d31"
        ),
        "the reloaded node cannot answer which block this element's tombstone is on, which is the \
         question a re-add asks to clear it"
    );
}
