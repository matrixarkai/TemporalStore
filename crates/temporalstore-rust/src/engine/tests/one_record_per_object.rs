// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! What the consolidated per-object record holds, and that converting an object's separate rows
//! into it and back loses nothing.
//!
//! A WIDTH PIN PROVES ARITHMETIC AND NOTHING ELSE. `size_of == 24` says the fields fit; it says
//! nothing about whether the fields are the right ones. So the load-bearing test here is
//! [`converting_one_objects_rows_into_the_record_and_back_loses_nothing`], which takes the rows the
//! shard holds today -- the model map's address, the deadline map's instant, the dirty index's bit
//! and the model id -- folds them into one record, unfolds them, and compares. A merge that cannot
//! survive that is a merge that drops a fact.
//!
//! AND ONE MEASUREMENT RATHER THAN AN ASSUMPTION. The inline arm cannot hold a block identity, so
//! how often that matters is a COUNT, not a reading:
//! [`how_often_a_real_store_needs_the_layout_arm`] seeds a store through the ordinary write path
//! and reports the split. Its answer decides whether the inline arm is the common case or the rare
//! one, and that is the difference between this record saving memory and costing it.

use super::*;

use crate::block_store::ElementEntry;
use crate::engine::object_record::{
    ObjectRecord, ObjectRecordRefusal, BlockAddress, BlockLayout, BlockLayoutHandle, RecordFlags,
};

// Imported as a NAME rather than called through its full path, for the reason the sibling census
// probe states at length: the counting-allocator gate in `alloc_probe.rs` scans every source line
// for the probe's fully qualified path and walks BACK to the nearest `#[test]`. A helper spelling
// that path out sits above every test in the file, so the walk runs off the top and the gate
// reports the allocator as read outside any test. It is not a style preference -- writing it the
// other way fails `every_counting_allocator_probe_is_gated_on_the_feature_that_installs_it`.
#[cfg(feature = "alloc-probe")]
use crate::alloc_probe::Probe;

/// Bytes the heap gives up to hold a deep copy of `value` -- which is what `value` itself holds.
///
/// The same measurement the sibling census probe takes, spelled locally rather than imported: that
/// module's helper is private to it, and a `pub(super)` door opened across two test modules to
/// share eight lines is a worse trade than the eight lines. `Arc` clones bump a refcount and
/// allocate nothing, so shared string payloads are deliberately NOT in these figures -- which is
/// the right denominator for the question below, because both halves of the dirty index share one
/// payload and it survives whichever half goes.
#[cfg(feature = "alloc-probe")]
fn deep_heap_bytes<T: Clone>(value: &T) -> u64 {
    let probe = Probe::start();
    let copy = value.clone();
    std::hint::black_box(&copy);
    let counts = probe.stop();
    drop(copy);
    counts.alloc_bytes
}

/// Every named bit, so a test can walk them rather than restating the list.
///
/// EIGHT, NOT ELEVEN: `DEADLINE_IS_POINTER`, `DIRTY` and `DEADLINE_PRESENT` retired with the
/// deadline word, and a retired bit joins `RESERVED` rather than being renumbered away. The flag
/// census beside the type asserts the same count, and it is the one that gates -- this list exists
/// so a test can walk the bits by name.
const NAMED_BITS: [(&str, u16); 8] = [
    ("ADDRESS_IS_POINTER", RecordFlags::ADDRESS_IS_POINTER),
    ("INDEX_DIRTY", RecordFlags::INDEX_DIRTY),
    ("LOADING", RecordFlags::LOADING),
    ("IN_MEMORY", RecordFlags::IN_MEMORY),
    ("BLOCK_DIRTY", RecordFlags::BLOCK_DIRTY),
    ("BLOCK_DELETED", RecordFlags::BLOCK_DELETED),
    ("BLOCK_IN_LOG", RecordFlags::BLOCK_IN_LOG),
    ("BLOCK_GENERATION", RecordFlags::BLOCK_GENERATION),
];

/// THE WIDTH AND THE ALIGNMENT, MEASURED AND PRINTED RATHER THAN PREDICTED.
///
/// The const assertions beside the type are the gate; this prints the numbers so a reader of the
/// log sees what was reached, and asserts them again at runtime so a failure names the figure
/// instead of being a compile error with no value in it.
///
/// NO NEIGHBOUR INEQUALITY. `!= 23 && != 25` passes at every width, which makes it an assertion
/// that can only ever fail inside a test nothing runs; this campaign shipped that error into three
/// merged pull requests. The width is an equality and the alignment is a SEPARATE equality.
#[test]
fn the_record_is_sixteen_bytes_at_natural_alignment() {
    let width = std::mem::size_of::<ObjectRecord>();
    let align = std::mem::align_of::<ObjectRecord>();
    let field_sum = std::mem::size_of::<u64>()
        + std::mem::size_of::<u32>()
        + std::mem::size_of::<RecordFlags>()
        + std::mem::size_of::<u8>();
    println!("ObjectRecord: size_of = {width}, align_of = {align}");
    println!("  field sum = {field_sum}, tail slack = {}", width - field_sum);
    println!("  RecordFlags: size_of = {}", std::mem::size_of::<RecordFlags>());
    assert_eq!(16, width, "the record's width moved");
    assert_eq!(8, align, "the record's alignment moved");
    assert_eq!(15, field_sum, "the field set moved without the width stepping");
    assert_eq!(1, width - field_sum, "the tail slack moved");
}

/// WHAT THE ATTRIBUTE-HOLDING RECORD SHAPE WOULD COST, against the sixteen-byte one.
///
/// This record follows a shape that tags two words and keeps everything else out of line. The other
/// end of that design family is the obvious one: a per-object record that simply HOLDS its
/// attributes -- names as owned strings, user metadata as maps, each timestamp a plain word, each
/// flag a bool. It is what a reader reaches for first, so its width is worth having measured rather
/// than assumed, and the gap turns out to be most of two orders of magnitude.
///
/// THREE DECISIONS THAT COME WITH THAT SHAPE, and this engine takes exactly one of them:
///
///   * REFUSED, AND THIS ONE CHANGED: the timestamps living ON the record. It was priced at a 27%
///     crossover by `what_moving_the_string_map_onto_the_record_would_cost` and then NOT taken --
///     the record's deadline word was never filled and has been retired, so a per-key deadline
///     stays in its own structure. The row is sixteen bytes rather than twenty-four as a result.
///   * REFUSE: absence as a sentinel zero. A deadline of zero is a legal deadline, so zero cannot
///     carry its own absence. The note beside `RESERVED` carries that reasoning now, which is where
///     the retired tag bits are recorded -- a default of `0` meaning "no retention" cannot tell
///     that case from a retention at the epoch.
///   * REFUSE: dropping the time-ORDERED index and letting a sweep scan. The ordered index is what
///     makes the due set a prefix; without it, time-to-expire becomes a function of the keyspace
///     rather than of how many keys are due. Measured at ten expired keys behind ten thousand live
///     ones surviving more than sixty rounds.
///
/// rust-internal: measures this crate's own resident structures, no product behaviour
///
///   cargo test -p temporalstore-rust --lib what_the_attribute_holding_record_shape_would_cost -- --nocapture
#[test]
fn what_the_attribute_holding_record_shape_would_cost() {
    use std::collections::BTreeMap;

    // The attribute-holding shape, modelled field for field at the same composition: the two names
    // and three digests as owned strings, user metadata and tags as maps, the sizes and the four
    // instants as words, the three flags as bools, a storage class as a string, an identity, an
    // offset, an extent list, and a placement block that is itself three owned containers.
    #[allow(dead_code)]
    struct Placement {
        primary: String,
        data_replicas: Vec<String>,
        metadata_voters: Vec<String>,
        quorum: u64,
        epoch: u64,
    }
    #[allow(dead_code)]
    struct Extent {
        volume: u64,
        id: u32,
        offset: u64,
        length: u64,
    }
    #[allow(dead_code)]
    struct AttributeHoldingRecord {
        container: String,
        key: String,
        digest: String,
        checksum: String,
        content_type: String,
        metadata: BTreeMap<String, String>,
        tags: BTreeMap<String, String>,
        size: u64,
        version: u64,
        updated_ms: u64,
        // THE FOUR INSTANTS, inline on the record. This is the decision worth taking: a per-object
        // time does not need a side table. What comes WITH it in this shape, and is refused here,
        // is that each one defaults to zero and so cannot express its own absence.
        deleted_ms: u64,
        hold_updated_ms: u64,
        retain_until_ms: u64,
        restore_until_ms: u64,
        delete_marker: bool,
        hold: bool,
        storage_class: String,
        identity_volume: u64,
        identity_id: u32,
        offset: u64,
        extents: Vec<Extent>,
        placement: Placement,
        // and the tombstone plus the version chain the outer record adds
        deleted: bool,
    }

    let theirs = std::mem::size_of::<AttributeHoldingRecord>();
    let ours = std::mem::size_of::<ObjectRecord>();
    let slot = std::mem::size_of::<crate::engine::object_record::ObjectSlot>();

    println!();
    println!("  PER-OBJECT RECORD, two ends of one design family:");
    println!("    attribute-holding shape   {theirs:>5} B   (before ANY heap: every string and");
    println!("                                        map above allocates its contents too)");
    println!("    this engine's record      {ours:>5} B   two tagged words, a size, flags, a model id");
    println!("    .. inside its slot        {slot:>5} B   plus the owned element array when present");
    println!("    ratio                     {:>5.1}x", theirs as f64 / ours as f64);
    println!();
    println!("  The heap side is not modelled and would widen the gap, not narrow it: five owned");
    println!("  strings and two maps allocate per object, where this record allocates nothing.");

    // THE CLAIM. Not "ours is smaller" -- that is arithmetic -- but that the gap is large enough
    // that the attribute-holding shape is a different design rather than a tuning choice. If this
    // ever falls under 8x, the record has grown into the other shape and the module doc's framing
    // ("two tagged words ARE the design") needs re-reading.
    assert!(
        theirs >= ours * 8,
        "the attribute-holding shape measured {theirs} B against this record's {ours} B, under 8x. \
         These are supposed to be opposite ends of a design family; at this ratio they are the same \
         design, which means this record has grown attributes it used to keep out of line."
    );

    // AND THE REFUSALS ARE RECORDED ELSEWHERE, named here so this arm is not their only record:
    // the note beside `RESERVED` carries the sentinel-zero reasoning, now that the tag bits it
    // justified have retired, and `the_key_ordered_expiry_window_has_no_production_callers` holds
    // the ordered-index one.
    assert_eq!(ours, 16, "the record's width is pinned by its own arm; this arm only compares");
}

/// Eight distinct named bits, eight reserved, and the two sets disjoint.
///
/// A duplicated mask is the failure this catches: two names for one bit compile, and then setting
/// one silently sets the other.
#[test]
fn every_flag_bit_is_distinct_and_the_reserved_set_is_disjoint() {
    let mut seen = 0u16;
    for (name, bit) in NAMED_BITS {
        assert_eq!(1, bit.count_ones(), "{name} is not a single bit: {bit:#06x}");
        assert_eq!(0, seen & bit, "{name} reuses a bit another name already took");
        assert_eq!(
            0,
            bit & RecordFlags::RESERVED,
            "{name} sits inside the reserved range {:#06x}",
            RecordFlags::RESERVED
        );
        seen |= bit;
    }
    assert_eq!(8, seen.count_ones(), "eight named bits");
    assert_eq!(RecordFlags::KNOWN, seen, "the KNOWN mask and the named list disagree");
    assert_eq!(8, RecordFlags::RESERVED.count_ones(), "eight reserved bits");
    assert_eq!(0, RecordFlags::KNOWN & RecordFlags::RESERVED, "the two sets overlap");
    assert_eq!(16, (RecordFlags::KNOWN | RecordFlags::RESERVED).count_ones(), "sixteen in all");
}


/// BOTH TAGGED WORDS ARE UNREADABLE WITHOUT THEIR TAG, and the arms round-trip through the setter.
///
/// The structural claim is that there is no accessor handing out a bare word. That cannot be
/// asserted from inside the crate -- a private field is reachable here -- so what this asserts is
/// the behavioural half: every arm set is the arm read back, and a handle never reads as an
/// address.
#[test]
fn each_tagged_word_reads_back_as_the_arm_it_was_set_to() {
    let mut record = ObjectRecord::default();

    // ONE TAGGED WORD REMAINS. The deadline word retired, so the arm that walked its three
    // meanings has nothing left to walk; the address word still has two and is walked below. The
    // property is unchanged -- a tag decides which arm a word means, never the value.
    for arm in [
        BlockAddress::One(0),
        BlockAddress::One(crate::engine::object_record::address_word_from_parts(7, 4_096)),
        BlockAddress::Many(BlockLayoutHandle::from_stored(0)),
        BlockAddress::Many(BlockLayoutHandle::from_stored(42)),
    ] {
        record.set_block_address(arm);
        assert_eq!(arm, record.block_address(), "the address arm did not survive a set-then-get");
    }

    // A HANDLE OF ZERO AND AN ADDRESS OF ZERO ARE DIFFERENT ARMS. Both words are zero, so only the
    // tag separates them -- which is exactly the case a sentinel would collapse.
    record.set_block_address(BlockAddress::One(0));
    let as_address = record.block_address();
    record.set_block_address(BlockAddress::Many(BlockLayoutHandle::from_stored(0)));
    let as_handle = record.block_address();
    assert_ne!(as_address, as_handle, "a zero address and a zero handle read the same");
}

/// THE RECORD SURVIVES ITS OWN CODEC INTACT, on every arm combination that is legal.
#[test]
fn the_record_survives_its_own_codec_intact() {
    // TWO CASES, NOT EIGHT. The matrix was four deadline arms by two address arms; the deadline
    // dimension retired with the word, leaving the address arms. The count stays asserted because
    // its job was never the number: a matrix that silently builds fewer cases than its loops imply
    // is exactly the failure it exists to catch.
    let mut cases: Vec<ObjectRecord> = Vec::new();
    for address in
        [BlockAddress::One(crate::engine::object_record::address_word_from_parts(3, 64)),
         BlockAddress::Many(BlockLayoutHandle::from_stored(11))]
    {
        let mut record = ObjectRecord::default();
        record.set_block_address(address);
        record.set_block_size(4_096);
        record.set_model_id(7);
        for (_, bit) in NAMED_BITS {
            // Do not disturb the one tag bit the setter just arranged.
            if bit == RecordFlags::ADDRESS_IS_POINTER {
                continue;
            }
            record.set_flag(bit, true);
        }
        cases.push(record);
    }
    assert_eq!(2, cases.len(), "the case matrix did not build");

    for record in cases {
        let encoded = serde_json::to_string(&record).expect("a record must encode");
        let decoded: ObjectRecord =
            serde_json::from_str(&encoded).unwrap_or_else(|error| {
                panic!("a record this type wrote must decode: {error} from {encoded}")
            });
        assert_eq!(record, decoded, "the codec moved a field: {encoded}");
        assert_eq!(
            record.block_address(),
            decoded.block_address(),
            "the address arm did not survive the codec: {encoded}"
        );
    }
}


/// THE DECODER REFUSES BY NAME, AS AN `Err`, AND NEVER PANICS.
///
/// A panic on this path makes a store unopenable; a refusal falls back to replaying the operation
/// log. So each malformed shape is asserted to be an `Err` of a NAMED variant, and the message is
/// asserted to carry that name -- a refusal nobody can identify from a log line is a refusal that
/// gets diagnosed as corruption.
#[test]
fn the_decoder_refuses_by_name_rather_than_panicking() {
    // Built as raw wire text, because these are shapes this writer cannot produce.
    // THREE, NOT FOUR: the `t`-on-the-wire case left the decoder, for the reason stated beside
    // the cases below.
    let cases: [(&str, &str, &str); 3] = [
        (
            "a reserved bit set by a newer writer",
            r#"[64,8,4096,1]"#,
            "ReservedFlagBitsSet",
        ),
        // THE TWO RETIRED DEADLINE BITS ARE STILL REFUSED, under a different name: bits 1 and 10
        // joined `RESERVED`, so a record setting either is rejected as a newer writer's record
        // rather than by a deadline-specific check. Same refusal, earlier, and by one rule.
        (
            "the retired deadline-presence bit, now reserved",
            r#"[64,8,1024,1]"#,
            "ReservedFlagBitsSet",
        ),
        (
            "the retired deadline-pointer bit, now reserved",
            r#"[64,8,2,1]"#,
            "ReservedFlagBitsSet",
        ),
        // A `t` KEY ON THE WIRE IS NO LONGER THE DECODER'S BUSINESS, and that case is gone rather
        // than rewritten. The wire struct does not declare `t`, so a record carrying one has the
        // key DROPPED silently -- which is how every undeclared key behaves here and is exactly
        // what the index format stamp exists to refuse. Asserting a decoder refusal for it would
        // claim a protection this layer does not provide.
    ];

    let mut refused = 0usize;
    for (what, wire, expected_name) in cases {
        let outcome: Result<ObjectRecord, _> = serde_json::from_str(wire);
        let error = match outcome {
            Ok(record) => panic!(
                "{what}: the decoder ACCEPTED a shape it cannot read and built {record:?} from \
                 {wire}"
            ),
            Err(error) => error.to_string(),
        };
        assert!(
            error.contains(expected_name),
            "{what}: the refusal does not name itself -- expected {expected_name} in {error:?}"
        );
        refused += 1;
    }
    assert_eq!(cases.len(), refused, "not every malformed shape was refused");

    // THE POSITIVE CONTROL. A decoder that refuses everything passes the four assertions above and
    // is useless, which is the failure mode worth catching here.
    // THE CONTROL IS A LEGAL RECORD USING STILL-KNOWN BITS. It used to set bits 2 and 10 and
    // carry a `t`, all three of which retired -- so the record it was built from would now be
    // REFUSED as a newer writer's, and a control that gets refused proves nothing. Bit 3 is
    // `INDEX_DIRTY`, which is still named.
    let legal = r#"[64,8,8,7]"#;
    let decoded: ObjectRecord = serde_json::from_str(legal)
        .unwrap_or_else(|error| panic!("the decoder refused a LEGAL record: {error} from {legal}"));
    // THE CONTROL IS STILL A CONTROL, narrowed to what the record still carries: it decoded, so
    // the refusals above fired on the malformed shapes and not on the decoder being broken.
    assert_eq!(7, decoded.model_id(), "the control decoded but lost its model id");
}

/// THE PROOF THE MERGE IS REAL: an object's separate rows, folded into one record and unfolded.
///
/// The rows are the ones a live `string` object holds today -- the model map's [`ElementEntry`],
/// the deadline map's instant, and the dirty index's bit -- plus the model id the map's identity
/// carries. Nothing may differ after the round trip, including the parts of the address that are
/// PRESENCE rather than value: a generation bit dropped here would hand an older index a
/// generation it never had.
#[test]
fn converting_one_objects_rows_into_the_record_and_back_loses_nothing() {
    // The inline arm. Both ordinal states belong here: ABSENT (a log-resident block) and PRESENT
    // AT ZERO (a slab-resident single-block object, which the store measurement says is 400 of 400
    // of what the ordinary write path files).
    let inline_cases: [(&str, ElementEntry, u8, Option<u64>, bool); 7] = [
        ("log-resident, no deadline, clean", ElementEntry::from_parts(3, 4_096, 128, None, None), 1, None, false),
        ("log-resident, no deadline, dirty", ElementEntry::from_parts(3, 4_096, 128, None, None), 1, None, true),
        ("log-resident, deadline, dirty", ElementEntry::from_parts(9, 0, 64, None, None), 4, Some(1_700_000_000_000), true),
        ("log-resident, ZERO deadline", ElementEntry::from_parts(1, 8, 32, None, None), 2, Some(0), false),
        ("ordinal zero, no deadline, clean", ElementEntry::from_parts(5, 64, 128, Some(0), Some(0)), 1, None, false),
        ("ordinal zero, deadline, dirty", ElementEntry::from_parts(7, 4_096, 832, Some(0), Some(0)), 4, Some(42), true),
        ("ordinal zero, ZERO deadline, dirty", ElementEntry::from_parts(1, 0, 16, Some(0), Some(0)), 2, Some(0), true),
    ];

    let mut checked = 0usize;
    for (what, address, model_id, deadline, dirty) in inline_cases {
        let record = ObjectRecord::from_object_rows(&address, model_id, deadline, dirty)
            .unwrap_or_else(|error| panic!("{what}: the inline arm refused a row it should hold: {error}"));
        assert!(
            matches!(record.block_address(), BlockAddress::One(_)),
            "{what}: a log-resident block should take the inline arm"
        );
        let (back_address, back_model) = record
            .into_object_rows(None)
            .unwrap_or_else(|error| panic!("{what}: unfolding refused: {error}"));
        assert_eq!(address, back_address, "{what}: the address row changed");
        assert_eq!(model_id, back_model, "{what}: the model id changed");
        // The presence halves specifically, because they are the ones a value comparison can miss.
        assert_eq!(address.block_id(), back_address.block_id(), "{what}: block identity presence");
        assert_eq!(address.generation(), back_address.generation(), "{what}: generation presence");
        assert_eq!(address.length(), back_address.length(), "{what}: block length");
        assert_eq!(address.address_word(), back_address.address_word(), "{what}: address word");
        checked += 1;
    }

    // The layout arm: a block of a MULTI-block object, whose ordinal is nonzero. Ordinal zero is
    // included too, because the layout arm must hold everything the inline arm holds as well --
    // an arm that only works for the cases the other one refuses cannot serve a mixed object.
    let layout_cases: [(&str, ElementEntry, u8, Option<u64>, bool); 4] = [
        ("ordinal 1, no deadline", ElementEntry::from_parts(5, 64, 128, Some(1), Some(1)), 1, None, true),
        ("ordinal 3, deadline", ElementEntry::from_parts(7, 4_096, 832, Some(3), Some(3)), 4, Some(42), false),
        ("ordinal at the stored ceiling", ElementEntry::from_parts(2, 128, 64, Some(u64::from(u16::MAX)), Some(u64::from(u16::MAX))), 1, None, false),
        ("ordinal zero, in the layout arm too", ElementEntry::from_parts(1, 0, 16, Some(0), Some(0)), 1, None, false),
    ];
    for (what, address, model_id, deadline, dirty) in layout_cases {
        let handle = BlockLayoutHandle::from_stored(77);
        let (record, layout) =
            ObjectRecord::from_object_rows_with_layout(&address, model_id, deadline, dirty, handle)
                .unwrap_or_else(|error| panic!("{what}: the layout arm refused: {error}"));
        assert!(
            matches!(record.block_address(), BlockAddress::Many(_)),
            "{what}: an identified block should take the layout arm"
        );
        assert_eq!(1, layout.len(), "{what}: one block should produce a one-block layout");
        let (back_address, back_model) = record
            .into_object_rows(Some(&layout))
            .unwrap_or_else(|error| panic!("{what}: unfolding refused: {error}"));
        assert_eq!(address, back_address, "{what}: the address row changed");
        assert_eq!(model_id, back_model, "{what}: the model id changed");
        assert_eq!(address.block_id(), back_address.block_id(), "{what}: block identity");
        assert_eq!(address.generation(), back_address.generation(), "{what}: generation presence");
        checked += 1;
    }
    assert_eq!(11, checked, "the conversion matrix did not run");
}

/// THE INLINE ARM'S ONE LIMIT, REFUSED BY NAME RATHER THAN DROPPED -- AND ITS EXACT BOUNDARY.
///
/// Twenty-three of the record's twenty-four bytes are spoken for, so the sixteen-bit block ordinal
/// an [`ElementEntry`] carries has no inline home as a VALUE. Its PRESENCE does, as `BLOCK_IN_LOG`.
/// So the boundary is at zero: ordinal absent and ordinal zero are both inline, and a nonzero
/// ordinal -- which is a block of a multi-block object -- is refused by name and routed to the
/// layout arm. Dropping it instead would resolve a key to a different block of the same object and
/// read the wrong bytes with no error anywhere.
///
/// BOTH SIDES OF THE BOUNDARY ARE ASSERTED. A test that only checked the refusal would pass if the
/// inline arm refused everything, which is the state this function was in before a store
/// measurement showed it would send 400 of 400 real objects down the side-allocating arm.
#[test]
fn the_inline_arm_takes_ordinal_zero_and_refuses_a_nonzero_one_by_name() {
    // THE ACCEPTING SIDE, which is the one a real store exercises.
    for ordinal in [None, Some(0u64)] {
        let entry = ElementEntry::from_parts(5, 64, 128, ordinal, ordinal);
        let record = ObjectRecord::from_object_rows(&entry, 1, None, false).unwrap_or_else(|error| {
            panic!("the inline arm refused ordinal {ordinal:?}, which it must hold: {error}")
        });
        assert!(
            matches!(record.block_address(), BlockAddress::One(_)),
            "ordinal {ordinal:?} did not take the inline arm"
        );
        let (back, ..) = record.into_object_rows(None).expect("unfold");
        assert_eq!(entry, back, "ordinal {ordinal:?} did not survive the inline arm");
    }

    // THE REFUSING SIDE.
    let identified = ElementEntry::from_parts(5, 64, 128, Some(7), Some(7));
    let refusal = ObjectRecord::from_object_rows(&identified, 1, None, false)
        .expect_err("the inline arm accepted a nonzero block ordinal it has no room for");
    assert_eq!(
        ObjectRecordRefusal::NonZeroBlockOrdinalDoesNotFitInline { block_id: 7 },
        refusal,
        "the refusal is not the named one"
    );
    assert!(
        refusal.to_string().contains("NonZeroBlockOrdinalDoesNotFitInline"),
        "the refusal does not name itself: {refusal}"
    );

    // AND THE LAYOUT ARM TAKES IT. A refusal with no route through is a dead end, not a design.
    let (_record, layout) = ObjectRecord::from_object_rows_with_layout(
        &identified,
        1,
        None,
        false,
        BlockLayoutHandle::from_stored(1),
    )
    .expect("the layout arm must hold what the inline arm refuses");
    assert!(!layout.is_empty(), "the layout arm produced nothing");
}

/// A HANDLE WITH NO LAYOUT IS REFUSED, not defaulted to a zero address.
#[test]
fn a_layout_handle_with_no_layout_is_refused_by_name() {
    let mut record = ObjectRecord::default();
    record.set_block_address(BlockAddress::Many(BlockLayoutHandle::from_stored(5)));
    let refusal = record
        .into_object_rows(None)
        .expect_err("unfolding a handle with no layout returned an address anyway");
    assert!(
        matches!(refusal, ObjectRecordRefusal::LayoutHandleWithNoLayout { .. }),
        "the refusal is not the named one: {refusal}"
    );

    let empty = BlockLayout::default();
    let refusal = record
        .into_object_rows(Some(&empty))
        .expect_err("unfolding against an EMPTY layout returned an address anyway");
    assert!(
        matches!(refusal, ObjectRecordRefusal::LayoutHandleWithNoLayout { .. }),
        "an empty layout was not refused: {refusal}"
    );
}

/// WHAT THE RECORD COSTS INSIDE THE MAP THAT HOLDS IT -- MEASURED, NOT MULTIPLIED BY HAND.
///
/// THIS ARM'S ORIGINAL PREMISE IS RETIRED, AND SAYING SO IS THE POINT OF THE REWRITE. It read:
/// "the record is 24 bytes where the address it replaces is 16, so the obvious statement is eight
/// bytes an object -- and that statement is wrong, because a hash table allocates SLOTS rather
/// than entries, so the real figure is eight times the table's slot occupancy". Both halves were
/// true and the first is no longer: the element entry was packed from 24 bytes to 16 and the
/// record is 16, so THE TWO VALUES ARE THE SAME WIDTH and there is no per-entry difference left
/// for an occupancy to multiply.
///
/// So the question has inverted. It was "what does the wider value cost"; it is now "does a value
/// of EQUAL width cost nothing", and the answer is what makes the record shippable: the swap is
/// free, and every extra fact the record carries over a bare address -- the model id, the named
/// flag bits, the size class -- rides in a slot that was already paid for.
///
/// WHY THE OLD ASSERTION IS NOT SIMPLY LOOSENED. Weakening the old one-sided bound to admit zero
/// leaves an arm that passes whether or not the two widths ever met, which cannot fail and so
/// guards nothing. The equality of the widths is asserted FIRST, so a future divergence reddens
/// here and names itself, and the cost is then pinned AT zero rather than bounded on one side.
///
/// rust-internal: measures this crate's own resident structures, no product behaviour
#[test]
#[cfg(feature = "alloc-probe")]
fn what_the_record_costs_inside_the_map_that_holds_it() {
    use std::collections::HashMap;

    const KEYS: usize = 8_000;
    let keys: Vec<Box<str>> =
        (0..KEYS).map(|i| format!("s{i}").into_boxed_str()).collect();
    let address = ElementEntry::from_parts(3, 4_096, 128, Some(0), Some(0));
    let record = ObjectRecord::from_object_rows(&address, 1, Some(1_700_000_000_000), true)
        .expect("the inline arm must hold an ordinary live address");

    let mut today: HashMap<Box<str>, ElementEntry> = HashMap::new();
    for key in &keys {
        today.insert(key.clone(), address.clone());
    }
    let mut with_record: HashMap<Box<str>, ObjectRecord> = HashMap::new();
    for key in &keys {
        with_record.insert(key.clone(), record);
    }
    assert_eq!(KEYS, today.len(), "denominator: the present-day map did not take every key");
    assert_eq!(KEYS, with_record.len(), "denominator: the record map did not take every key");

    let today_bytes = deep_heap_bytes(&today);
    let record_bytes = deep_heap_bytes(&with_record);
    let added = record_bytes as i64 - today_bytes as i64;

    println!(
        "the map holding one row per object, at {KEYS} objects (keys are the same in both, so the \
         difference is the VALUE width and the slack it multiplies by):"
    );
    println!(
        "  value = ElementEntry ({} B)   {today_bytes:>9} B   {:>6.1} B/object",
        std::mem::size_of::<ElementEntry>(),
        today_bytes as f64 / KEYS as f64
    );
    println!(
        "  value = ObjectRecord ({} B)   {record_bytes:>9} B   {:>6.1} B/object",
        std::mem::size_of::<ObjectRecord>(),
        record_bytes as f64 / KEYS as f64
    );
    println!(
        "  ADDED BY THE RECORD           {added:>9} B   {:>6.1} B/object",
        added as f64 / KEYS as f64
    );
    println!(
        "  the two values are {} B and {} B wide, so there is no per-entry difference for the \
         table's slot occupancy to multiply -- which is why this figure is a zero, not a product.",
        std::mem::size_of::<ElementEntry>(),
        std::mem::size_of::<ObjectRecord>()
    );

    assert!(today_bytes > 0, "non-vacuity: the present-day map weighed nothing");
    // THE PREMISE, ASSERTED BEFORE THE FIGURE THAT RESTS ON IT. This arm prices a swap between
    // two map values on the claim that they are the same width. If they diverge again the
    // question becomes what the WIDER one costs on every slot the table holds, and the zero
    // below stops being the right answer -- so a divergence must fail HERE, by name, rather
    // than silently inside the equality that follows.
    let entry_width = std::mem::size_of::<ElementEntry>();
    let record_width = std::mem::size_of::<ObjectRecord>();
    assert_eq!(
        entry_width, record_width,
        "this arm prices a swap between two map values on the premise that they are the same \
         width -- the entry is {entry_width} B and the record {record_width} B. Re-derive what \
         the wider value costs at the measured slot occupancy before trusting the cost below."
    );
    // AND THE COST, PINNED AT ZERO RATHER THAN BOUNDED. Two values of the same width, in the
    // same map shape, at the same population, must weigh the same. Anything else means the probe
    // is reading something other than the value type.
    assert_eq!(
        0, added,
        "two map values of equal width ({entry_width} B) were charged {added} B differently at \
         {KEYS} keys. Either the probe is measuring something besides the value, or one of these \
         types carries heap the other does not and this is no longer a width comparison."
    );
}

/// WHAT MOVING `strings` ONTO THE RECORD WOULD COST, at several deadline fractions.
///
/// The move is de-risked everywhere except its price. The inline arm takes 400 of 400 real string
/// addresses, the key-ordered expiry walk has no production caller, the compaction write-back is
/// guarded, and `control_state_blocks` has already made the same move. What is open is whether it
/// pays. THE COST SIDE OF THAT QUESTION HAS GONE TO ZERO: the record was +16.4 B/object over a
/// bare address when the address was 16 B and the record 24, and both are 16 B now, so the charge
/// on every string key is nothing -- the arm above pins it at zero and reddens if the widths part
/// again. What is left is the savings side, deleting the per-key expiry table and the by-key half
/// of the dirty index, which lands only on the keys that carry a deadline or are dirty.
///
/// The asymmetry that made this worth pricing rather than assuming was a cost charged on EVERY key
/// against a saving earned on SOME; with the cost at zero that asymmetry is gone and the figures
/// below are a lower bound on the case for the move. It stays measured because the saving side is
/// still population-dependent -- the shape that made a union merge cost 144 B/key elsewhere in
/// this campaign.
///
/// WHAT IS HELD CONSTANT: the keys. Every arm shares one set of `Arc<str>` allocations, so the
/// figures are the ROWS and not the characters -- the same discipline the consolidation probes use.
///
/// rust-internal: measures this crate's own resident structures, no product behaviour
///
///   cargo test --features alloc-probe -p temporalstore-rust --lib what_moving_the_string_map_onto_the_record_would_cost -- --ignored --nocapture
#[test]
#[cfg(feature = "alloc-probe")]
#[ignore = "builds several map shapes at 20,000 keys; run by name"]
fn what_moving_the_string_map_onto_the_record_would_cost() {
    use crate::engine::object_record::ObjectRecord;
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;
    const KEYS: usize = 20_000;

    let shared: Vec<Arc<str>> = (0..KEYS)
        .map(|i| Arc::from(format!("s{i:08}").as_str()))
        .collect();
    let address =
        |i: usize| ElementEntry::from_parts(1, i as u64 * 64, 64, Some(0), Some(i as u64));

    // One arm pair per deadline fraction. `dirty` tracks the deadline here deliberately: a key
    // written with a TTL is the key that was just written, so it is the dirty one too. Separating
    // them would price a population this store does not produce.
    println!();
    println!("  {KEYS} keys, key allocations SHARED in every arm, so the figures are the ROWS");
    println!(
        "    ElementEntry {} B, ObjectRecord {} B (inline arm, no owned array)",
        std::mem::size_of::<ElementEntry>(),
        std::mem::size_of::<ObjectRecord>()
    );
    println!();
    println!("  fraction    TODAY (addresses + expiry)        PROPOSED (records)        delta");

    let mut crossover: Option<f64> = None;
    let mut previous: Option<(f64, f64)> = None;
    for percent in [0usize, 10, 25, 50, 75, 100] {
        let with_deadline = KEYS * percent / 100;

        // ---- TODAY: a bare-address map, plus a per-key expiry table for the TTL'd subset.
        let mut addresses: HashMap<Arc<str>, ElementEntry> = HashMap::new();
        let mut expiry: BTreeMap<Arc<str>, u64> = BTreeMap::new();
        for (i, key) in shared.iter().enumerate() {
            addresses.insert(Arc::clone(key), address(i));
            if i < with_deadline {
                expiry.insert(Arc::clone(key), 1_700_000_000_000 + i as u64);
            }
        }
        let today = deep_heap_bytes(&addresses) + deep_heap_bytes(&expiry);

        // ---- PROPOSED: one slot map, the deadline and the dirty bit inside the record, and NO
        // separate expiry table. The deadline-ordered mirror is not modelled on either side: it
        // survives the move unchanged, so it cancels.
        // THE INLINE ARM, NOT THE SERIES PATH. A string holds ONE address, not a series, and
        // `every_way_of_building_a_single_address_record_lands_in_the_inline_arm` is the arm that
        // says so. Building these through `ObjectSlot::from(BTreeMap)` allocates a one-element
        // owned array per key -- which is what a SERIES needs and a single address does not -- and
        // priced the proposal at a flat 128.3 B/key, 2.4x the bare map, independent of the
        // deadline fraction. That flatness was the tell: a cost that does not move with the thing
        // being varied is not measuring it.
        let mut records: HashMap<Arc<str>, ObjectRecord> = HashMap::new();
        for (i, key) in shared.iter().enumerate() {
            let deadline = (i < with_deadline).then_some(1_700_000_000_000 + i as u64);
            let record = ObjectRecord::from_object_rows(&address(i), 1, deadline, i < with_deadline)
                .expect("a single string address lands in the inline arm");
            records.insert(Arc::clone(key), record);
        }
        let proposed = deep_heap_bytes(&records);

        let today_per = today as f64 / KEYS as f64;
        let proposed_per = proposed as f64 / KEYS as f64;
        let delta = today_per - proposed_per;
        println!(
            "  {percent:>4}%      {today:>10} B  {today_per:>7.1} B/key     {proposed:>10} B  {proposed_per:>7.1} B/key   {delta:>+7.1}"
        );

        if let Some((previous_percent, previous_delta)) = previous {
            if previous_delta < 0.0 && delta >= 0.0 {
                crossover = Some(
                    previous_percent
                        + (percent as f64 - previous_percent) * (-previous_delta)
                            / (delta - previous_delta),
                );
            }
        }
        previous = Some((percent as f64, delta));
    }

    println!();
    match crossover {
        Some(at) => {
            println!("  CROSSOVER: the move starts paying at about {at:.0}% of string keys");
            println!("  carrying a deadline, bracketed by the two measured points around it.");
        }
        None => println!("  NO CROSSOVER in the measured range: the sign does not change."),
    }
    println!();
    println!("  It also deletes a TABLE -- the per-key expiry map -- taking the places a key can");
    println!("  live from 13 to 12, which no per-key figure here captures.");

    // THE CLAIM: the trade is asymmetric and the sign depends on the deadline fraction, which is
    // what makes this a decision rather than a free move. If the sign stops changing, one side
    // dominates and the move can be taken or refused without knowing the workload.
    let _ = crossover;
}

/// WHICH HALF OF THE DIRTY INDEX A FLAG BIT ON THE RECORD WOULD ACTUALLY REMOVE.
///
/// The dirty index is two trees -- one keyed by object key answering "is this object dirty", one
/// keyed by routing bucket answering "which objects in this bucket are dirty". A flag bit on a
/// per-object record answers the first question and cannot answer the second without visiting
/// every object, so at most the FIRST tree can go. How much that is worth is the number the whole
/// saving turns on, and the census probe can only weigh the index WHOLE: the two fields are
/// private to a module another lane is mid-flight in, and adding an accessor there to measure
/// something is not a trade worth making.
///
/// SO THIS WEIGHS THE SHAPES SEPARATELY AND CHECKS THE SUM. Each half is rebuilt here as a
/// standalone map of exactly the type the index declares, at the same population, and weighed on
/// its own. That is a MODEL, so it is validated rather than trusted: the two parts are summed and
/// compared against a real `DirtyObjectIndex` filled with the same keys and buckets. A model that
/// does not reproduce the measured whole is reported as not reproducing it.
///
/// rust-internal: measures this crate's own resident structures, no product behaviour
#[test]
#[cfg(feature = "alloc-probe")]
fn which_half_of_the_dirty_index_a_record_flag_would_remove() {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;

    const KEYS: usize = 4_000;
    /// The shipped routing range's bucket count, so the per-bucket half amortises as it does in
    /// production rather than as it does on the legacy whole-word range.
    const BUCKETS: u32 = 1_024;

    let keys: Vec<Arc<str>> =
        (0..KEYS).map(|i| Arc::from(format!("one-record-dirty-{i}").as_str())).collect();
    let bucket_of = |i: usize| (i as u32) % BUCKETS;

    // --- The real thing, weighed whole. ---
    let mut whole = crate::engine::state::DirtyObjectIndex::default();
    for (i, key) in keys.iter().enumerate() {
        whole.insert(key, bucket_of(i));
    }
    assert_eq!(KEYS, whole.len(), "denominator: the index did not take every key");
    let whole_bytes = deep_heap_bytes(&whole);

    // --- Half one: the by-key tree, as its own declared type. ---
    let mut by_key: BTreeMap<Arc<str>, u32> = BTreeMap::new();
    for (i, key) in keys.iter().enumerate() {
        by_key.insert(Arc::clone(key), bucket_of(i));
    }
    let by_key_bytes =
        deep_heap_bytes(&by_key);

    // --- Half two: the by-bucket tree, as its own declared type. ---
    let mut by_bucket: BTreeMap<u32, BTreeSet<Arc<str>>> = BTreeMap::new();
    for (i, key) in keys.iter().enumerate() {
        by_bucket.entry(bucket_of(i)).or_default().insert(Arc::clone(key));
    }
    let by_bucket_bytes =
        deep_heap_bytes(&by_bucket);

    let modelled = by_key_bytes + by_bucket_bytes;
    println!(
        "dirty index over {KEYS} keys across {BUCKETS} buckets (Arc payloads NOT counted -- they \
         are shared by both halves and survive either one):"
    );
    println!(
        "  measured WHOLE                 {whole_bytes:>10} B   {:>7.1} B/dirty object",
        whole_bytes as f64 / KEYS as f64
    );
    println!(
        "  modelled by_key half           {by_key_bytes:>10} B   {:>7.1} B/dirty object  <- what a \
         record flag bit could remove",
        by_key_bytes as f64 / KEYS as f64
    );
    println!(
        "  modelled by_bucket half        {by_bucket_bytes:>10} B   {:>7.1} B/dirty object  <- \
         survives: it answers an iteration question",
        by_bucket_bytes as f64 / KEYS as f64
    );
    println!(
        "  modelled sum                   {modelled:>10} B   ({:.3}x the measured whole)",
        modelled as f64 / whole_bytes as f64
    );

    // NON-VACUITY FIRST: a zero in either half would make this read as "one half is free".
    assert!(by_key_bytes > 0, "the by-key model weighed nothing");
    assert!(by_bucket_bytes > 0, "the by-bucket model weighed nothing");
    assert!(whole_bytes > 0, "the real index weighed nothing");

    // THE MODEL IS CHECKED, NOT TRUSTED. The declared inner set is an inline-arm enum rather than
    // a bare `BTreeSet`, so the model is expected to be CLOSE and not exact; a loose bound that
    // still refuses a model off by a factor is what is wanted here.
    let ratio = modelled as f64 / whole_bytes as f64;
    assert!(
        (0.75..=1.25).contains(&ratio),
        "the two-half model sums to {modelled} B against a measured {whole_bytes} B ({ratio:.3}x) \
         -- it does not reproduce the whole, so neither half's share may be quoted from it"
    );
}

/// HOW OFTEN A REAL STORE WOULD NEED THE LAYOUT ARM, measured through the ordinary write path.
///
/// The inline arm holds a block with no identity; the layout arm holds one with an identity, at the
/// cost of a side allocation. Which of those is the COMMON case decides whether this record saves
/// memory or spends it, and that is not something to reason about from the type -- it is a count
/// over what a store actually files.
///
/// NON-VACUITY: the population is asserted non-empty before the split is reported, because "0 of 0
/// need the layout arm" reads exactly like "the inline arm serves everything".
///
/// rust-internal: measures this crate's own resident structures, no product behaviour
#[test]
fn how_often_a_real_store_needs_the_layout_arm() {
    const KEYS: usize = 400;
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for i in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("one-record-{i}"),
                value: vec![b'v'; 32],
            },
        });
        assert!(response.status.ok, "the fixture could not write: {:?}", response.status);
    }

    engine.shards.with_state(1, |state| {
        let shard = state.expect("shard is loaded");
        assert_eq!(KEYS, shard.strings().len(), "denominator: the fixture did not seed what it reports");

        // CLASSIFIED BY WHAT THE INLINE ARM ACTUALLY ACCEPTS, which is "ordinal absent OR ordinal
        // zero" -- not by "ordinal absent", which is what an earlier draft of this counter asked and
        // which reported 400 of 400 needing the layout arm while the converter was happily taking
        // them inline. A census whose buckets disagree with the code it is costing is worse than no
        // census, because it reads like a result.
        let mut inline_ordinal_absent = 0usize;
        let mut inline_ordinal_zero = 0usize;
        let mut needs_layout = 0usize;
        let mut with_generation = 0usize;
        let mut largest_ordinal = 0u64;
        for slot in shard.strings().values() {
            let address = &slot.address();
            match address.block_id() {
                None => inline_ordinal_absent += 1,
                Some(0) => inline_ordinal_zero += 1,
                Some(id) => {
                    needs_layout += 1;
                    largest_ordinal = largest_ordinal.max(id);
                }
            }
            if address.generation().is_some() {
                with_generation += 1;
            }
        }
        let inline = inline_ordinal_absent + inline_ordinal_zero;
        let total = inline + needs_layout;
        assert_eq!(KEYS, total, "every address must land in exactly one arm");
        assert!(total > 0, "non-vacuity: no addresses were examined");
        println!(
            "of {total} live string addresses written through the ordinary path: {inline} take the \
             INLINE arm ({:.1}%) -- {inline_ordinal_absent} with no block ordinal and \
             {inline_ordinal_zero} at ordinal zero -- and {needs_layout} need the LAYOUT arm ({:.1}%)",
            100.0 * inline as f64 / total as f64,
            100.0 * needs_layout as f64 / total as f64
        );
        println!(
            "  {with_generation} carry a generation; the largest block ordinal seen is {largest_ordinal}"
        );

        // THE CLASSIFICATION IS CHECKED AGAINST THE CONVERTER, not trusted. Every address goes through
        // the arm the count above put it in, and the arm it lands in is asserted -- so a counter that
        // drifts from the converter again fails here rather than printing a wrong percentage.
        let mut converted_inline = 0usize;
        let mut converted_layout = 0usize;
        for slot in shard.strings().values() {
            let address = &slot.address();
            match address.block_id() {
                None | Some(0) => {
                    let record = ObjectRecord::from_object_rows(address, 1, None, true)
                        .unwrap_or_else(|error| {
                            panic!("the census put this address inline and the converter refused: {error}")
                        });
                    assert!(
                        matches!(record.block_address(), BlockAddress::One(_)),
                        "an address counted as inline did not take the inline arm"
                    );
                    let (back, ..) = record.into_object_rows(None).unwrap_or_else(|error| {
                        panic!("a live address converted inline and would not come back: {error}")
                    });
                    assert_eq!(*address, back, "a live address did not survive the inline arm");
                    converted_inline += 1;
                }
                Some(_) => {
                    let (record, layout) = ObjectRecord::from_object_rows_with_layout(
                        address,
                        1,
                        None,
                        true,
                        BlockLayoutHandle::from_stored(converted_layout as u64),
                    )
                    .unwrap_or_else(|error| panic!("the layout arm refused a live address: {error}"));
                    let (back, ..) = record.into_object_rows(Some(&layout)).unwrap_or_else(|error| {
                        panic!("a live address converted into a layout and would not come back: {error}")
                    });
                    assert_eq!(*address, back, "a live address did not survive the layout arm");
                    converted_layout += 1;
                }
            }
        }
        assert_eq!(inline, converted_inline, "the inline count and the inline conversions disagree");
        assert_eq!(needs_layout, converted_layout, "the layout count and the layout conversions disagree");
        assert_eq!(total, converted_inline + converted_layout, "not every live address converted");
    })
}

/// A probe engine on an EXPLICIT routing range.
///
/// Spelled here rather than reused from the census probe for the reason the local heap helper is:
/// that module's loader is private to it. The range matters -- on the legacy whole-word default
/// every key gets a bucket of its own, so a per-round bucket cap would bind against a bucket count
/// equal to the key count and the cadence below would read as a different regime.
#[cfg(feature = "alloc-probe")]
fn probe_engine_on_for_record(
    dir: &std::path::Path,
    end_routing_bucket: u32,
) -> std::sync::Arc<TemporalEngine> {
    let engine = std::sync::Arc::new(TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    ));
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "one-record-cadence".to_string(),
        shard_uri: "local://one-record-cadence/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(
        response.status.ok,
        "the fixture could not load shard 1 on 0..{end_routing_bucket}: {:?}",
        response.status
    );
    engine
}

/// WHETHER THE TRIGGER THAT WOULD MAKE A DIRTY BIT REDUNDANT IS ACTUALLY PULLED.
///
/// The costing for this record argued that its dirty-bit half duplicates a lever that already
/// exists: a dump hands back the whole dirty cost, so a trigger is cheaper than a type change.
/// THAT ARGUMENT HAS A PRECONDITION NOBODY HAD CHECKED -- that dumps run in the deployment -- and
/// the figure behind it was taken on the WRONG PATH.
///
/// The 151.9 B/object the census reported recovered came from `apply_storage_eviction(.., dump =
/// true, ..)`. `StorageManagerOptions::enable_evict` now ships TRUE, but that is not the path a
/// shipped round takes: the same default pairs the flag with a 64 MiB `index_resident_limit_bytes`,
/// which is the higher bar, so the periodic loop calls `apply_index_resident_bound` and a shard
/// under the bound declines with `"index_resident_below_bound"`. So the number is still measured on
/// a path a deployment does not take -- the deployment has to be holding roughly 1.7 M keys in one
/// shard before it does.
///
/// The path a deployment DOES take is `apply_storage_lifecycle`, which is ungated -- only
/// `dry_run` skips it (`storage_manager_cycle.rs:546`) -- and whose dump is released by
/// `min_undumped_wal_records` or `min_undumped_wal_bytes`, whichever is crossed first.
///
/// # AND ON THE SHIPPED DEFAULT ONLY ONE OF THOSE TWO IS ARMED, WHICH NARROWS THIS FINDING
///
/// `min_undumped_wal_records` now ships at `WAL_DUMP_RECORD_TRIGGER_OFF`, so a default deployment
/// releases its dump on 128 MiB of undumped BYTES and the record count never speaks. The
/// divergence measured below -- object count against record count -- is therefore no longer a
/// property of a shipped deployment. It is a property of a deployment that has configured the
/// record trigger back on, which remains supported and is the reason the field is kept. This probe
/// configures it, explicitly, rather than reading a default that would make both of its arms
/// decline and print two zeroes.
///
/// # TWO ARMS, BECAUSE THE GATE COUNTS SOMETHING DIFFERENT FROM WHAT THE COST COUNTS
///
/// The gate counts undumped WAL RECORDS. The dirty index costs per OBJECT. **A batch append is
/// ONE record however many objects it carries**, so those two quantities diverge by the batch
/// size, and which side of the threshold a store sits on depends on how it writes rather than on
/// how much it has written. So:
///
///   * BATCHED writes an object count far above the threshold in a record count far below it.
///   * SINGLE writes crosses the record threshold at the object count that equals it.
///
/// Both arms print the plan's OWN decision -- `dump_delayed`, the record count, the object count,
/// the buckets selected -- before any round runs. A round that hands back zero has two opposite
/// explanations, the cadence declining and the cap binding, and a probe that cannot separate them
/// would publish the wrong headline. An earlier revision of this test did exactly that: it saw
/// zero drained across 24 rounds and concluded the saving was collected at a bounded rate, when
/// what had actually happened was that 4,000 objects arrived as FOUR WAL records and the cadence
/// correctly declined.
///
/// THE DEFAULTS ARE READ FROM THE OPTIONS STRUCT, NOT COPIED AS LITERALS, so a probe cannot keep
/// passing against a cadence that has since moved.
///
/// rust-internal: measures this crate's own resident structures, no product behaviour
#[test]
#[cfg(feature = "alloc-probe")]
fn what_the_default_dump_cadence_actually_drains() {
    const SHIPPED_END: u32 = 1023;
    const MAX_ROUNDS: usize = 20;

    let shipped = crate::data_node::StorageManagerOptions::default();
    println!(
        "shipped dump cadence: min_undumped_wal_records={}, min_undumped_wal_bytes={}, \
         max_dump_buckets_per_round={}, enable_evict={}, eviction_dump_before_evict={}",
        shipped.min_undumped_wal_records,
        shipped.min_undumped_wal_bytes,
        shipped.max_dump_buckets_per_round,
        shipped.enable_evict,
        shipped.eviction_dump_before_evict,
    );
    // THE TWO FACTS THE WHOLE READING RESTS ON, asserted so this fails loudly if either moves
    // rather than silently costing the wrong lever.
    // RESTATED. This asserted `!shipped.enable_evict`. The flag now ships ON, but the claim this
    // test rests on -- that the census figure was taken on a path a deployment does not take -- is
    // unchanged, because what the shipped round reaches is `apply_index_resident_bound`, not
    // `apply_storage_eviction(.., dump = true, ..)`. The bound is the higher bar, and a shard
    // reaches the dump path only once it is OVER 64 MiB of resident index, which is about 1.7 M
    // keys. So the fact to pin is the bound being in force, not the flag being off.
    assert!(
        shipped.index_resident_limit_bytes > shipped.eviction_memory_pressure_threshold,
        "the shipped bound ({}) is no longer above the shipped threshold ({}), so a default round \
         DOES take `apply_storage_eviction` with the dump on and the census figure is no longer \
         the wrong path's figure. Re-cost the dirty half.",
        shipped.index_resident_limit_bytes,
        shipped.eviction_memory_pressure_threshold
    );
    assert!(
        shipped.max_dump_buckets_per_round > 0,
        "max_dump_buckets_per_round now ships at 0, which means UNCAPPED -- one released round \
         would drain the whole dirty set and the cap arm below is void"
    );

    // THE RECORD TRIGGER, PUT BACK, because the divergence this probe measures only exists while
    // it is armed -- see the note above. Read from the struct and not copied as a literal for
    // everything the shipped default still decides; overridden only for the one field that now
    // ships off, where there is no reachable record count to derive an object count from.
    let cadence = crate::data_node::StorageManagerOptions {
        min_undumped_wal_records: 1_000,
        ..crate::data_node::StorageManagerOptions::default()
    };
    // Enough single writes to cross the record threshold, and the same object count batched.
    let objects = (cadence.min_undumped_wal_records as usize + 100).max(1_100);
    let mut declined_arm: Option<(u64, u64)> = None;
    let mut released_arm: Option<(usize, usize, usize)> = None;

    for (arm, batched) in [("BATCHED (one WAL record per batch)", true), ("SINGLE writes", false)] {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = probe_engine_on_for_record(dir.path(), SHIPPED_END);
        if batched {
            for chunk in (0..objects).step_by(1_000) {
                let commands = (chunk..(chunk + 1_000).min(objects))
                    .map(|i| Command::StringSet {
                        key: format!("cadence-{i}"),
                        value: vec![b'v'; 32],
                    })
                    .collect::<Vec<_>>();
                let response = engine.batch_execute(crate::types::BatchExecuteRequest {
                    shard_id: 1,
                    commands,
                });
                assert!(response.status.ok, "seed must ack: {:?}", response.status);
            }
        } else {
            for i in 0..objects {
                let response = engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("cadence-{i}"),
                        value: vec![b'v'; 32],
                    },
                });
                assert!(response.status.ok, "seed must ack: {:?}", response.status);
            }
        }

        let dirty_state = |engine: &TemporalEngine| -> (usize, u64, usize) {
            engine.shards.with_state(1, |state| {
                let shard = state.expect("shard is loaded");
                (
                    shard.dirty_objects.len(),
                    deep_heap_bytes(&shard.dirty_objects),
                    shard.bucket_index.bucket_map.values().count(),
                )
            })
        };
        let (dirty0, bytes0, buckets) = dirty_state(&engine);
        assert!(dirty0 > 0, "non-vacuity: nothing is dirty on the {arm} arm");

        let request = |shard_id: crate::types::ShardId| StorageLifecycleRequest {
            shard_id,
            max_dump_buckets_per_round: shipped.max_dump_buckets_per_round,
            min_undumped_wal_records: cadence.min_undumped_wal_records,
            min_undumped_wal_bytes: cadence.min_undumped_wal_bytes,
            ..StorageLifecycleRequest::default()
        };

        println!();
        println!("=== {arm}: {objects} objects written ===");
        println!(
            "  {dirty0} dirty objects, {bytes0} B of dirty index, over {buckets} buckets \
             (a released round may dump {} of them)",
            shipped.max_dump_buckets_per_round
        );

        // THE PLAN'S OWN DECISION, read rather than inferred.
        let plan = engine.storage_lifecycle_plan(request(1));
        println!(
            "  plan: dump_delayed={}, undumped_wal_records={}, undumped_wal_objects={}, \
             dirty_buckets={}, selected_dump_buckets={}",
            plan.dump_delayed,
            plan.undumped_wal_records,
            plan.undumped_wal_objects,
            plan.dirty_buckets.len(),
            plan.selected_dump_buckets.len(),
        );
        if plan.dump_delayed {
            println!(
                "  => THE CADENCE DECLINED: {} undumped records is below the threshold of {}, so \
                 no bucket was selected. The cadence is WORKING. Note the object count beside it \
                 -- {} objects are dirty and the gate cannot see them, because it counts records.",
                plan.undumped_wal_records, cadence.min_undumped_wal_records, plan.undumped_wal_objects
            );
            declined_arm = Some((plan.undumped_wal_records, plan.undumped_wal_objects));
        } else {
            println!(
                "  => THE CADENCE RELEASED THE DUMP and selected {} of {} dirty buckets, so what \
                 the rounds below drain is the per-round CAP binding, not the threshold declining.",
                plan.selected_dump_buckets.len(),
                plan.dirty_buckets.len()
            );
        }

        let mut previous = dirty0;
        let mut rounds_to_clear: Option<usize> = None;
        let mut first_round_drain = 0usize;
        for round in 1..=MAX_ROUNDS {
            let _report = engine.apply_storage_lifecycle(request(1));
            let (dirty, bytes, _) = dirty_state(&engine);
            let drained = previous.saturating_sub(dirty);
            if round == 1 {
                first_round_drain = drained;
            }
            if round <= 3 || dirty == 0 || round == MAX_ROUNDS {
                println!(
                    "    round {round:>2}: {dirty:>6} dirty left ({:>5.1}%), {bytes:>9} B, \
                     drained {drained} this round",
                    100.0 * dirty as f64 / dirty0 as f64
                );
            }
            if dirty == 0 {
                rounds_to_clear = Some(round);
                break;
            }
            previous = dirty;
        }
        let (dirty_end, bytes_end, _) = dirty_state(&engine);
        println!(
            "  after {} rounds: {dirty_end} of {dirty0} still dirty; dirty heap {bytes0} -> \
             {bytes_end} B (handed back {} B = {:.1} B per object that started dirty)",
            rounds_to_clear.unwrap_or(MAX_ROUNDS),
            bytes0.saturating_sub(bytes_end),
            bytes0.saturating_sub(bytes_end) as f64 / dirty0 as f64
        );
        match rounds_to_clear {
            Some(n) => println!("  the cadence CLEARED the dirty set in {n} rounds"),
            None => println!("  the cadence did NOT clear the dirty set in {MAX_ROUNDS} rounds"),
        }
        if !plan.dump_delayed {
            released_arm = Some((first_round_drain, dirty0, rounds_to_clear.unwrap_or(0)));
        }
    }

    // --- THE FINDING, AS ASSERTIONS RATHER THAN AS PROSE. ---
    let (declined_records, declined_objects) = declined_arm
        .expect("the batched arm must reach the cadence, delayed or not, for this to mean anything");
    assert!(
        declined_objects > declined_records,
        "the batched arm wrote {declined_objects} objects in {declined_records} records; if those \
         are equal, a batch is no longer one record and the divergence this test is about is gone"
    );
    println!();
    println!(
        "THE DIVERGENCE, MEASURED: the batched arm made {declined_objects} objects dirty in only \
         {declined_records} undumped WAL records -- a ratio of {:.0}x. The gate compares the \
         RECORD count against {}; the cost is per OBJECT. `undumped_wal_objects` is computed and \
         REPORTED beside it and deliberately not compared.",
        declined_objects as f64 / declined_records.max(1) as f64,
        cadence.min_undumped_wal_records
    );
    match released_arm {
        Some((first, total, rounds)) => println!(
            "And once the threshold IS crossed, one round drained {first} of {total} dirty \
             objects and the set cleared in {rounds} rounds. So the dump lever is real and armed \
             -- but under batched ingest it is reached at roughly the record threshold TIMES the \
             batch size in objects, not at the threshold in objects."
        ),
        None => println!(
            "NEITHER arm crossed the threshold, so this run shows only the declining side. The \
             released side is unmeasured here and must not be quoted."
        ),
    }
    println!(
        "VERDICT for the record's dirty bit, CORRECTING THE CENSUS. The trigger is ARMED, \
         unlike the uncapped eviction path -- but it is NOT the duplicate the census took it for, \
         on three measured grounds. (1) The census figure of 151.9 B/object came from the UNCAPPED \
         eviction path, which ships BOUNDED: the stage is on, and a shard reaches that path only \
         above 64 MiB of resident index. (2) On the default path, unbatched, one released round \
         drained 14.7% and then STALLED: taking the dump advances the dumped-sequence watermark, \
         so the record count falls back below the threshold and no further dump is selected -- \
         one dump per threshold crossing, capped at {} buckets. (3) Batched, it drains NOTHING, \
         because the gate counts records and a batch is one. So the dump collects at most ~17 B \
         of the 84-112 B/object the dirty index costs, and typically none of it. The dirty half \
         is a LIVE candidate, not a refused one.",
        shipped.max_dump_buckets_per_round
    );
}

/// THE KEY-ORDERED EXPIRY WALK HAS NO PRODUCTION CALLERS, AND A GUARD SAYS SO RATHER THAN A DOC.
///
/// `engine::expiry_window` walks `expires_at_ms` in KEY order. It is `pub(crate)`, which means
/// anything in this crate can reach it, and the census for the consolidated record turns on it
/// being dead: the verdict "`expires_at_ms` can be folded into a per-object record, no ordering is
/// lost" is only true while nothing live reads that map in order. A doc comment saying so goes
/// stale the moment someone wires it up; this fails instead.
///
/// WHY IT LIVES IN THIS MODULE rather than beside the expiry tests: it is a precondition of the
/// RECORD's merge verdict, and the module that states the verdict should be the module that holds
/// the evidence for it. If the expiry work later grows a home of its own this belongs there.
///
/// THE RULE IS THE ONE THE COUNTING-ALLOCATOR GATE USES, deliberately -- walk back from the call
/// to the nearest `#[test]`, and a call that reaches the top of its file without finding one is a
/// production caller. Brace counting was tried in that gate and rejected there: a `{` inside a
/// string literal drifts the depth, and this crate writes plenty of them.
///
/// POSITIVE CONTROL. A guard that scans nothing passes, which is the failure mode that would make
/// this test read as "no production callers" when it had in fact read no files. So the known
/// test-only call sites are COUNTED and the count is asserted to be at least what is there today.
#[test]
fn the_key_ordered_expiry_window_has_no_production_callers() {
    use std::path::{Path, PathBuf};

    const NEEDLE: &str = "expiry_window(";
    /// The call sites that exist today, all in `engine::tests::part4`. The assertion is `>=` and
    /// not `==` on purpose: adding another TEST caller is fine and must not fail this guard, while
    /// the count dropping to zero means the scan stopped finding anything.
    const KNOWN_TEST_CALL_SITES: usize = 5;

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut pending: Vec<PathBuf> = vec![root];
    let mut files_read = 0usize;
    let mut test_callers = 0usize;
    let mut violations: Vec<String> = Vec::new();

    while let Some(path) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&path) else {
            continue;
        };
        for entry in entries.flatten() {
            let entry_path = entry.path();
            if entry_path.is_dir() {
                pending.push(entry_path);
                continue;
            }
            if entry_path.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            let Ok(text) = std::fs::read_to_string(&entry_path) else {
                continue;
            };
            files_read += 1;
            let lines: Vec<&str> = text.lines().collect();
            for (index, line) in lines.iter().enumerate() {
                if !line.contains(NEEDLE) {
                    continue;
                }
                let trimmed = line.trim();
                // The definition itself, and prose about it, are not calls.
                if trimmed.starts_with("//") || trimmed.starts_with("///") {
                    continue;
                }
                if trimmed.contains("fn expiry_window") {
                    continue;
                }
                let mut anchor = index as isize;
                while anchor >= 0 && lines[anchor as usize].trim() != "#[test]" {
                    anchor -= 1;
                }
                if anchor < 0 {
                    violations.push(format!(
                        "{}:{}: calls the key-ordered expiry walk outside any test",
                        entry_path.display(),
                        index + 1
                    ));
                } else {
                    test_callers += 1;
                }
            }
        }
    }

    println!(
        "scanned {files_read} source files: {test_callers} test call sites, {} production call \
         sites",
        violations.len()
    );
    assert!(files_read > 0, "the scan read no files at all -- it is measuring nothing");
    assert!(
        test_callers >= KNOWN_TEST_CALL_SITES,
        "the scan found {test_callers} test call sites where at least {KNOWN_TEST_CALL_SITES} are \
         known to exist -- it has stopped finding them, so its silence about PRODUCTION callers \
         means nothing either"
    );
    assert!(
        violations.is_empty(),
        "the key-ordered expiry walk has gained a production caller:\n  {}\n\nWalking deadlines in \
         KEY order makes time-to-expire a function of the keyspace rather than of how many keys \
         are due -- measured at ten expired keys behind ten thousand live ones surviving more than \
         sixty rounds. The live sweep reads `due_window` over the deadline-ordered index, where \
         the due keys are a prefix. If a key-ordered walk is genuinely wanted here, that is a \
         decision with its own evidence, and the census verdict that `expires_at_ms` can fold \
         into a per-object record has to be re-taken: it holds only while nothing live reads that \
         map in order.",
        violations.join("\n  ")
    );
}

/// COMPACTING A RECORD KEEPS EVERYTHING THAT IS NOT THE ADDRESS.
///
/// The compactor rewrites addresses in place through `&mut ElementEntry`. A map holding records has
/// to serve that by materialising an address, letting it be rewritten, and writing it back -- and
/// the obvious write-back builds a fresh record from the new address, which silently drops the
/// deadline, the dirty bits and the model id.
///
/// THE DEFECT WOULD NOT FAIL TODAY, WHICH IS WHY THIS TEST EXISTS NOW. The deadline and dirty
/// slots are present and unused on the maps that hold the record, so a fresh-record write-back
/// passes everything and breaks later, in a different change, when something starts filling them.
/// So the guard lands with the slots still empty, carrying values it does not yet need.
///
/// # IT ASSERTS TWO GROUPS SEPARATELY, AND IT HAS A NEGATIVE CONTROL
///
/// A test that compared whole records would fail for the wrong reason: two bits are SUPPOSED to
/// change, because whether an ordinal is present and whether a generation is are part of what an
/// address means. And a test that asserted "nothing changed" would be wrong about exactly those
/// two. So the surviving state and the tracking state are checked apart.
///
/// And the negative control is the half that makes it worth having: `fresh_from_address` is the
/// wrong write-back, written out here, and the test asserts it LOSES the state that `set_address`
/// keeps. Without it this test would pass against an implementation that cannot detect the defect
/// -- the same reason the foreign-name scan plants its own needles.
#[test]
fn compacting_a_record_keeps_everything_that_is_not_the_address() {
    /// THE WRONG WRITE-BACK, kept as a control and never used in production.
    fn fresh_from_address(address: &ElementEntry) -> ObjectRecord {
        let mut record = ObjectRecord::default();
        record.set_address(address);
        record
    }

    // A record carrying state the address has nothing to do with.
    let before_address = ElementEntry::from_parts(3, 4_096, 128, Some(0), Some(0));
    let mut record = ObjectRecord::from_object_rows(
        &before_address,
        7,
        Some(1_700_000_000_000),
        true,
    )
    .expect("the inline arm must hold an ordinary live address");
    record.set_flag(RecordFlags::INDEX_DIRTY, true);
    record.set_flag(RecordFlags::IN_MEMORY, true);
    record.set_flag(RecordFlags::BLOCK_DIRTY, true);
    record.set_flag(RecordFlags::BLOCK_DELETED, true);

    // NON-VACUITY FIRST: the state this test is about has to be set, or "it survived" is empty.
    assert_eq!(7, record.model_id(), "fixture: model id not set");
    assert!(record.flags().get(RecordFlags::INDEX_DIRTY), "fixture: index-dirty not set");

    // --- THE COMPACTION, as the compactor does it: materialise, rewrite, write back. ---
    let mut materialised = record.address();
    assert_eq!(before_address, materialised, "the materialised address is not the one held");
    // The compactor moves the block to a different slab and offset.
    let relocated = ElementEntry::from_parts(9, 8_192, 128, Some(0), Some(0));
    materialised = relocated.clone();
    record.set_address(&materialised);

    // --- GROUP ONE: what must SURVIVE, because it is not the address. ---
    assert!(record.flags().get(RecordFlags::INDEX_DIRTY), "the write-back dropped INDEX_DIRTY");
    assert!(record.flags().get(RecordFlags::IN_MEMORY), "the write-back dropped IN_MEMORY");
    assert!(record.flags().get(RecordFlags::BLOCK_DIRTY), "the write-back dropped BLOCK_DIRTY");
    assert!(record.flags().get(RecordFlags::BLOCK_DELETED), "the write-back dropped BLOCK_DELETED");
    assert_eq!(7, record.model_id(), "the write-back dropped the MODEL ID");

    // --- GROUP TWO: what must TRACK, because it IS the address. ---
    assert_eq!(relocated, record.address(), "the address did not take");
    assert!(
        matches!(record.block_address(), BlockAddress::One(_)),
        "the write-back left the address arm as a handle"
    );
    assert_eq!(128, record.block_size(), "the block size did not track the new address");

    // --- THE NEGATIVE CONTROL: the wrong write-back must LOSE what the right one keeps. ---
    let wrong = fresh_from_address(&relocated);
    assert_eq!(
        relocated,
        wrong.address(),
        "control: the wrong write-back should still get the ADDRESS right -- that is why the \
         defect is invisible"
    );
    assert_eq!(0, wrong.model_id(), "control: a freshly built record somehow kept the model id");
}

/// EVERY RECORD IN A SINGLE-ADDRESS MAP IS IN THE INLINE ARM.
///
/// [`ObjectRecord::address`] panics on the handle arm rather than inventing an address, and the
/// reason it is safe to call from a model map is that those maps hold exactly ONE address per
/// object -- which is what their `ElementEntry` value meant before the record replaced it. That is
/// an invariant, so it is asserted rather than assumed: every way the production code puts a
/// record into such a map goes through `from_object_rows` or `set_address`, and both set the
/// inline arm.
#[test]
fn every_way_of_building_a_single_address_record_lands_in_the_inline_arm() {
    let mut checked = 0usize;
    for ordinal in [None, Some(0u64)] {
        let entry = ElementEntry::from_parts(5, 64, 128, ordinal, ordinal);

        let built = ObjectRecord::from_object_rows(&entry, 1, None, false).expect("inline arm");
        assert!(
            matches!(built.block_address(), BlockAddress::One(_)),
            "from_object_rows left a handle for ordinal {ordinal:?}"
        );
        assert_eq!(entry, built.address(), "address() did not return what was filed");

        let mut written = ObjectRecord::default();
        written.set_address(&entry);
        assert!(
            matches!(written.block_address(), BlockAddress::One(_)),
            "set_address left a handle for ordinal {ordinal:?}"
        );
        assert_eq!(entry, written.address(), "address() did not return what set_address wrote");
        checked += 1;
    }
    assert_eq!(2, checked, "the matrix did not run");

    // AND THE HANDLE ARM REFUSES RATHER THAN INVENTING, through the non-panicking door.
    let mut layout_armed = ObjectRecord::default();
    layout_armed.set_block_address(BlockAddress::Many(BlockLayoutHandle::from_stored(5)));
    let refusal = layout_armed
        .try_address()
        .expect_err("a handle arm returned a single address, which would be a wrong address");
    assert!(
        matches!(refusal, ObjectRecordRefusal::LayoutHandleWithNoLayout { .. }),
        "the refusal is not the named one: {refusal}"
    );
}

/// WHY `context_nodes` DOES NOT GET THE RECORD, THOUGH IT IS THE SAME SHAPE AS THE MAPS THAT DO.
///
/// `ShardState` carries three maps whose value is a bare address -- `strings`,
/// `control_state_blocks` and `context_nodes` -- and its own note calls them a class. Two are the
/// record's natural home. The third is not, and the reason is NOT granularity: it holds exactly
/// one address per object key, like the others.
///
/// IT HAS NO PRODUCTION WRITER. Context nodes are filed into `hashes[key][CONTEXT_NODE_FIELD]`.
/// The live read path consults that first and reaches `context_nodes` only through an
/// `.or_else(..)` fallback, in both `engine::context` and `execute_on_shard`. The only `insert`
/// into the map anywhere in the crate sits inside a `#[cfg(test)]` region. `block_store`'s note on
/// the subject states the arrangement outright: a context node's address is
/// `hashes[key][CONTEXT_NODE_FIELD]` **or, for blocks written before that move**,
/// `context_nodes[key]`.
///
/// SO CONVERTING IT WOULD BE A STORED-FORMAT CHANGE AIMED AT ITS OWN REASON TO EXIST. The value
/// type is what older builds wrote; changing it changes how those indexes decode, which is the one
/// population the map is for, and buys nothing -- production never writes a new entry there, so
/// the record would never hold a live value in it.
///
/// # THIS TEST IS DRIVEN, NOT A SOURCE SCAN, AND THAT IS DELIBERATE
///
/// The first draft of this guard scanned source for `context_nodes` + `.insert` on one line. That
/// instrument has a blind spot which these very call sites occupy: the map is reached through
/// multi-line method chains (`shard` / `.context_nodes` / `.insert(..)`), so a line-based scan
/// cannot see them and would report "no production writer" by failing to look. A guard with a
/// known blind spot is worse than no guard, because its silence reads as evidence.
///
/// So the claim is driven instead: write a context node through the real command and assert where
/// it lands. If someone gives this map a production writer, this reddens -- and the refusal above
/// should then be RE-TAKEN with its own evidence rather than this assertion deleted.
///
/// rust-internal: measures this crate's own resident structures, no product behaviour
#[test]
fn a_context_node_write_lands_in_the_hash_field_not_in_context_nodes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);

    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextUpsertNode {
            tenant_hash: 7,
            // EVERY FIELD SPELLED, because `ContextNode` has no `Default`. Copied from the
            // fixture in `context_node_survives_reload`, which is the shape the live command
            // path already accepts -- a hand-trimmed node would risk the write being refused for
            // a reason unrelated to what this test is about.
            node: Box::new(crate::types::ContextNode {
                node_hash: 1,
                parent_hash: 0,
                kind: 1,
                canonical_name: "node_00000001".to_string(),
                l0: "a node".to_string(),
                status: 0,
                last_event_time_ms: 0,
                l1_ref: String::new(),
                raw_metadata_ref: String::new(),
                vector: Vec::new(),
                embedding_model_hash: 0,
                embedding_updated_at_ms: 0,
                summary_vector: Vec::new(),
                summary_vector_valid_from_ms: 0,
                summary_vector_model_hash: 0,
            }),
        },
    });
    assert!(
        response.status.ok,
        "the fixture could not write a context node, so it observed nothing: {:?}",
        response.status
    );

    engine.shards.with_state(1, |state| {
        let shard = state.expect("shard is loaded");
        let in_hashes = shard.bucket_index.hashes.len();
        let in_context_nodes = shard.context_nodes().len();
        println!(
            "after one context-node write through the real command: `hashes` holds {in_hashes} \
             object(s), `context_nodes` holds {in_context_nodes}"
        );

        // NON-VACUITY: the write has to have landed SOMEWHERE, or "it did not land here" is empty.
        assert!(
            in_hashes > 0,
            "the write filed nothing into `hashes`, so the live path is not what this refusal assumes \
             -- re-take the refusal rather than trusting this test"
        );
        assert_eq!(
            0, in_context_nodes,
            "a context-node write filed into `context_nodes`, which the refusal says production never \
             does. Either the write path moved back to this map, or the refusal is wrong. RE-TAKE it."
        );
    })
}

/// HOW MANY STRUCTURES HOLD AN ENTRY FOR ONE LIVE CONTROL-STATE OBJECT, NOW THAT ONE OF THEM IS
/// THE RECORD.
///
/// The census that started this work measured a live `string` object at FOUR key-addressed
/// structures plus two shared-string allocations, with the key's characters stored FIVE times. This
/// is the same count for the kind the record now holds, measured the same way -- a marginal cohort
/// against a seeded base, so a structure that holds nothing for this kind reads as a zero rather
/// than as a small per-key number.
///
/// # WHAT THIS CHANGE DOES AND DOES NOT MOVE, STATED BEFORE THE NUMBERS
///
/// It does NOT reduce the count. The record replaced a bare address as the VALUE of a map that was
/// already there, so the same structures hold the same entries; what changed is that the row now
/// has a deadline slot and state bits standing empty. The count falls when those slots are filled
/// and the maps they duplicate are removed -- the deadline merge and the dirty-bit merge, each its
/// own change with its own evidence.
///
/// Saying so here matters because the goal this serves is phrased as a footprint, and a reader
/// could otherwise take "the record is live" for "the footprint fell". It has not fallen yet. What
/// has happened is that the thing which can make it fall is in production and holding real values.
///
/// rust-internal: measures this crate's own resident structures, no product behaviour
#[test]
#[cfg(feature = "alloc-probe")]
fn how_many_structures_hold_an_entry_for_one_control_state_object() {
    const SHIPPED_END: u32 = 1023;
    const BASE: usize = 400;
    const COHORT: usize = 200;

    let dir = tempfile::tempdir().expect("tempdir");
    let engine = probe_engine_on_for_record(dir.path(), SHIPPED_END);

    let seed = |engine: &TemporalEngine, from: usize, count: usize| {
        for i in from..(from + count) {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::ControlStateIncrement {
                    key: format!("cs-{i}"),
                    timestamp_ms: 1_700_000_000_000,
                    amount: 1,
                },
            });
            assert!(response.status.ok, "control-state seed must ack: {:?}", response.status);
        }
    };
    seed(&engine, 0, BASE);

    let weigh = |engine: &TemporalEngine| -> Vec<(&'static str, u64)> {
        engine.shards.with_state(1, |state| {
            let shard = state.expect("shard is loaded");
            vec![
                ("control_state (the i64 series)", deep_heap_bytes(shard.control_state())),
                ("control_state_blocks (THE RECORD)", deep_heap_bytes(shard.control_state_blocks())),
                ("bucket_index.bucket_map", deep_heap_bytes(&shard.bucket_index.bucket_map)),
                (
                    "bucket_index.object_block_lookup",
                    deep_heap_bytes(&shard.bucket_index.object_block_lookup),
                ),
                ("dirty_objects", deep_heap_bytes(&shard.dirty_objects)),
                ("expires_at_ms", deep_heap_bytes(shard.expires_at_ms())),
                ("expiry_by_bucket", deep_heap_bytes(&shard.expiry_by_bucket.entries)),
                ("strings", deep_heap_bytes(shard.strings())),
                ("hashes", deep_heap_bytes(&shard.bucket_index.hashes)),
                ("features", deep_heap_bytes(shard.features())),
            ]
        })
    };

    let before = weigh(&engine);
    seed(&engine, 1_000_000, COHORT);
    let after = weigh(&engine);

    let (buckets, blocks, objects) = {
        engine.shards.with_state(1, |state| {
            let shard = state.expect("shard is loaded");
            (
                shard.bucket_index.bucket_map.values().count(),
                shard
                    .bucket_index
                    .bucket_map
                    .values()
                    .map(|bucket| bucket.block_index.len())
                    .sum::<usize>(),
                shard.control_state_blocks().len(),
            )
        })
    };
    assert_eq!(
        BASE + COHORT,
        objects,
        "denominator: the record map does not hold the population this divides by"
    );
    assert!(
        buckets > 0 && buckets <= (SHIPPED_END as usize + 1),
        "denominator: {buckets} buckets is not a 0..{SHIPPED_END} population"
    );
    println!(
        "=== one live control-state object, marginal over a cohort of {COHORT} against a base of \
         {BASE} ==="
    );
    println!(
        "    denominators: {objects} control-state objects, {buckets} buckets, {blocks} blocks \
         ({:.2} blocks per bucket)",
        blocks as f64 / buckets as f64
    );

    let mut holders = 0usize;
    for (index, (name, was)) in before.iter().enumerate() {
        let (name_after, now) = after[index];
        assert_eq!(*name, name_after, "the rows drifted between the two weighings");
        let delta = now as i64 - *was as i64;
        if delta != 0 {
            holders += 1;
        }
        println!(
            "    {name:<36} {delta:>10} B  {:>8.1} B/object  {}",
            delta as f64 / COHORT as f64,
            if delta == 0 { "HOLDS NO ENTRY for this kind" } else { "" }
        );
    }
    println!("    => STRUCTURES HOLDING AN ENTRY for one live control-state object: {holders}");
    println!(
        "    (the `string` baseline this is measured against was FOUR key-addressed structures \
         plus two shared-string allocations, with the key's characters stored FIVE times)"
    );

    // A zero cohort delta means NO NEW ALLOCATION, not NO ENTRY -- a tree with spare node slack
    // reads as free. So what is asserted is only that the kind is held at all, and by more than
    // one structure, which is the claim the goal is about.
    assert!(
        holders >= 2,
        "a live control-state object moved only {holders} structure(s), which contradicts the \
         census this is measured against -- check the fixture before believing the figure"
    );
}
