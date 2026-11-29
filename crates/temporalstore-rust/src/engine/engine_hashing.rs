// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Stable object/block hashing + routing-bucket helpers, split from engine.rs.
use super::*;

pub(super) fn routing_bucket_count(start_routing_bucket: u32, end_routing_bucket: u32) -> u32 {
    if end_routing_bucket < start_routing_bucket {
        return 0;
    }
    end_routing_bucket
        .saturating_sub(start_routing_bucket)
        .saturating_add(1)
}

pub(super) fn bucket_for_object(key: &str, start_routing_bucket: u32, routing_bucket_count: u32) -> u32 {
    note_routing_bucket_derivation(key);
    if routing_bucket_count == 0 {
        return start_routing_bucket;
    }
    start_routing_bucket + (stable_object_hash(routing_key(key)) % routing_bucket_count as u64) as u32
}

/// THE STRING A KEY'S BUCKET IS DERIVED FROM: the key itself, except for a control-state family key.
///
/// A key's control-state families (`control_state:<family>:<key>`, see
/// `product_model::control_state_family_key`) are written, expired and deleted together with the
/// key: `associated_record_keys` expands a delete, a persist and a deadline to all four. Hashed on
/// their full spelling they landed in up to four buckets, so one log record changed several
/// buckets. A bucket's dump state then could not decide on its own whether a record was already in
/// its image. Routed on the base key, a key and its families share one bucket, and every record
/// touches exactly one.
///
/// Only the three family names the engine writes are recognised, so an ordinary key that happens to
/// start with the same prefix keeps its own route. This is the ONE place that rule lives: every
/// bucket derivation goes through `bucket_for_object`, and
/// `every_bucket_derivation_goes_through_the_one_routing_function` fails on a new site that hashes a
/// key into a bucket some other way.
pub(super) fn routing_key(key: &str) -> &str {
    let Some(rest) = key.strip_prefix("control_state:") else {
        return key;
    };
    match rest.split_once(':') {
        Some(("h" | "cpc" | "fol", base)) if !base.is_empty() => base,
        _ => key,
    }
}

/// WHAT DERIVING A BLOCK'S BUCKET COSTS, COUNTED, AND ONLY UNDER TEST.
///
/// The read path used to read a block's bucket off its `BlockAddress` and now derives it from the
/// object key, so what that costs is a number this tree owes rather than an argument. It is a COUNT
/// and not a timing, because a timing on a shared box moves with whatever is building next door.
///
/// `#[cfg(test)]` DELIBERATELY, which is the one place these counters differ from
/// `BLOCK_LOOKUP_ENTRIES_EXAMINED`. That one is charged in production because a block lookup is a walk
/// whose length an operator may need to see. This is one FNV-1a pass over a short borrowed string,
/// and two relaxed atomics per read to measure it would cost more than the thing being measured --
/// which is itself the answer the counters exist to report. A count does not vary with the build
/// profile, so measuring it in a test build measures the shipped number.
#[cfg(test)]
pub(super) static ROUTING_BUCKET_DERIVATIONS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
/// The bytes FNV-1a was walked over, summed. This is the work: the hash is one xor and one multiply
/// per byte of key, so the byte total IS the instruction count up to a constant.
#[cfg(test)]
pub(super) static ROUTING_BUCKET_KEY_BYTES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
fn note_routing_bucket_derivation(key: &str) {
    ROUTING_BUCKET_DERIVATIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    ROUTING_BUCKET_KEY_BYTES.fetch_add(key.len() as u64, std::sync::atomic::Ordering::Relaxed);
}

#[cfg(not(test))]
#[inline(always)]
fn note_routing_bucket_derivation(_key: &str) {}

#[cfg(test)]
pub(crate) fn reset_routing_bucket_derivations() {
    ROUTING_BUCKET_DERIVATIONS.store(0, std::sync::atomic::Ordering::Relaxed);
    ROUTING_BUCKET_KEY_BYTES.store(0, std::sync::atomic::Ordering::Relaxed);
}

#[cfg(test)]
pub(crate) fn routing_bucket_derivations() -> (u64, u64) {
    (
        ROUTING_BUCKET_DERIVATIONS.load(std::sync::atomic::Ordering::Relaxed),
        ROUTING_BUCKET_KEY_BYTES.load(std::sync::atomic::Ordering::Relaxed),
    )
}

/// THE SAME TWO NUMBERS FOR THE OBJECT IDENTITY, WHICH IS THE OTHER HASH A READ PAYS FOR.
///
/// A read already walks its key once to place it in a bucket, and the counters above are what that
/// costs. Deriving the object identity rather than reading it off the block entry walks the SAME key
/// a second time, and these are what THAT costs -- so the pair of them is the whole price of the
/// entry no longer carrying the id, stated as a count of passes and a count of bytes.
///
/// A COUNT AND NOT A TIMING, for the reason the routing-bucket counters state and this tree has
/// measured: an instrument on this path read 485x idle against 11x busy off identical code. A count
/// does not move with whatever is building next door.
///
/// `#[cfg(test)]` for the same reason as well. Two relaxed atomics per derivation would cost more
/// than one FNV-1a pass over a short borrowed string, which is itself the answer these report.
#[cfg(test)]
pub(super) static OBJECT_ID_DERIVATIONS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
/// The bytes the identity hash was walked over, summed. One xor and one multiply a byte, so this
/// is the instruction count up to a constant -- the same accounting as `ROUTING_BUCKET_KEY_BYTES`.
///
/// COUNTED OVER KIND AND KEY BOTH, because both are terms of the hash. The routing bucket walks the
/// key alone, so these two byte totals are NOT comparable as a ratio without saying so, and the
/// probe that reads them prints each with its own denominator.
#[cfg(test)]
pub(super) static OBJECT_ID_KEY_BYTES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
fn note_object_id_derivation(kind: &str, key: &str) {
    OBJECT_ID_DERIVATIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    OBJECT_ID_KEY_BYTES.fetch_add((kind.len() + key.len()) as u64, std::sync::atomic::Ordering::Relaxed);
}

#[cfg(not(test))]
#[inline(always)]
fn note_object_id_derivation(_kind: &str, _key: &str) {}

#[cfg(test)]
pub(crate) fn reset_object_id_derivations() {
    OBJECT_ID_DERIVATIONS.store(0, std::sync::atomic::Ordering::Relaxed);
    OBJECT_ID_KEY_BYTES.store(0, std::sync::atomic::Ordering::Relaxed);
}

#[cfg(test)]
pub(crate) fn object_id_derivations() -> (u64, u64) {
    (
        OBJECT_ID_DERIVATIONS.load(std::sync::atomic::Ordering::Relaxed),
        OBJECT_ID_KEY_BYTES.load(std::sync::atomic::Ordering::Relaxed),
    )
}

const FNV1A64_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV1A64_PRIME: u64 = 0x0000_0100_0000_01b3;

pub(super) fn stable_object_hash(key: &str) -> u64 {
    stable_object_hash_bytes(key.as_bytes())
}

pub(super) fn stable_object_hash_bytes(bytes: &[u8]) -> u64 {
    let mut hash = FNV1A64_OFFSET_BASIS;
    stable_object_hash_update(&mut hash, bytes);
    hash
}

/// Initial value for a streaming stable_object_hash_update sequence.
pub(super) fn stable_object_hash_begin() -> u64 {
    FNV1A64_OFFSET_BASIS
}

pub(super) fn stable_object_hash_update(hash: &mut u64, bytes: &[u8]) {
    for byte in bytes {
        *hash ^= *byte as u64;
        *hash = hash.wrapping_mul(FNV1A64_PRIME);
    }
}

pub(super) fn stable_object_hash_update_u64_decimal(hash: &mut u64, mut value: u64) {
    let mut buf = [0_u8; 20];
    let mut pos = buf.len();
    if value == 0 {
        pos -= 1;
        buf[pos] = b'0';
    } else {
        while value > 0 {
            pos -= 1;
            buf[pos] = b'0' + (value % 10) as u8;
            value /= 10;
        }
    }
    stable_object_hash_update(hash, &buf[pos..]);
}

/// THE IDENTITY OF AN OBJECT, WHICH IS ITS KIND AND ITS KEY AND NOTHING ELSE.
///
/// The element name USED to be folded in here, and the consequence was that an object held exactly
/// one block: a hash of twenty-five fields was twenty-five objects that happened to share a key.
/// #1986 recorded the result as "the object id names a block's triple, not an object" -- a
/// description of this defect, not a property to preserve.
///
/// THE PARAMETER IS REMOVED RATHER THAN IGNORED. Keeping `element_name: Option<&str>` and dropping
/// its value on the floor would leave all twenty-six call sites compiling while the meaning
/// changed underneath them, and the fifteen that pass a real element name are exactly the sites
/// whose identity MOVES. Removing it makes the compiler name every one.
///
/// The element has not gone anywhere: `BlockIndex::element_name` is its own serialized field, the
/// registry key is `(u64, Option<Arc<str>>)` since #2013, and `StagedBlock` carries it. What
/// changes is only what the ID means -- the object, not the block.
pub(crate) fn stable_block_object_id(shard_id: ShardId, kind: &str, key: &str) -> u64 {
    note_object_id_derivation(kind, key);
    let mut hash = FNV1A64_OFFSET_BASIS;
    stable_object_hash_update_u64_decimal(&mut hash, shard_id as u64);
    stable_object_hash_update(&mut hash, b":");
    stable_object_hash_update(&mut hash, kind.as_bytes());
    stable_object_hash_update(&mut hash, b":");
    stable_object_hash_update(&mut hash, key.as_bytes());
    hash
}

/// WHICH BLOCK A READ WANTS, STATED BY THE CALLER AND NOT READ OFF THE ADDRESS.
///
/// THIS TYPE EXISTS TO MAKE "I CANNOT SAY" A BUILD FAILURE. `engine::read_block_bytes` used to take
/// the element alone and recover the object from `address.object_id()`, an `Option` it consumed with
/// `and_then`. That shape is safe for the routing bucket, where an absent value only weakens a cache
/// key, and it is NOT safe here: `block_in_wal::read_block` serves a block whose only durable copy is
/// its WAL record, so a reader that cannot name the object does not read a stale block -- it reads
/// MISSING for a durably acknowledged write, which is the exact hole `block_in_wal` exists to close.
/// An `Option<u64>` threaded to the same sites compiles with `None` and loses a block in silence.
///
/// SO THERE IS NO CONSTRUCTOR THAT TAKES AN ID. [`BlockIdentity::of`] takes the TERMS -- the shard,
/// the kind and the key -- and derives the identity here. A caller cannot pass an id it computed
/// somewhere else, cannot pass a stale one it found on an address, and cannot pass none at all: the
/// compiler names every site that has no key in hand. That is the same doctrine
/// `compaction::compact_block_addresses` states for the routing bucket, where
/// `Item = (u32, &mut BlockAddress)` "makes the caller say it, and the compiler name any caller
/// that cannot" -- one level stricter, because the terms rather than the answer are what crosses.
///
/// THE ELEMENT IS PART OF THE IDENTITY, NOT AN OPTION BESIDE IT. `None` means the block IS its whole
/// object -- a string, a control state -- and `Some` names the element within it, exactly as
/// `BlockIndex::element_name` beside the address does. One WAL record carries many blocks and picks one
/// out of itself by identity, so a read handed only the object answers with the FIRST block of that
/// object: another element's bytes rather than a miss. Keeping the two halves in one value is what
/// stops a site passing the object and forgetting the element.
///
/// AND THE ELEMENT NAME IS NOT A TERM OF THE HASH, which is the part that moved under #2019. The
/// object id is `(shard, kind, key)` and names the OBJECT; the element names the element and is
/// carried beside the id rather than folded into it. Both fields are here for that reason: they
/// answer two different questions and a single number cannot answer both.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct BlockIdentity<'a> {
    object_id: u64,
    element_name: Option<&'a str>,
}

impl<'a> BlockIdentity<'a> {
    /// THE ONLY CONSTRUCTOR, AND IT TAKES THE TERMS RATHER THAN THE ANSWER.
    ///
    /// Deriving here rather than accepting a `u64` is the whole point of the type: a caller that
    /// holds the key can always produce an identity, and a caller that does not cannot produce one
    /// at all. There is deliberately no `from_object_id`, for the reason
    /// [`BlockAddress::from_parts`] has no `generation` parameter -- a constructor that accepted a
    /// precomputed value would invite a caller to pass one that disagrees with the terms, which is
    /// the single thing a derivation cannot honour.
    pub(super) fn of(shard_id: ShardId, kind: &str, key: &str, element_name: Option<&'a str>) -> Self {
        Self {
            object_id: stable_block_object_id(shard_id, kind, key),
            element_name,
        }
    }

    /// The object this block belongs to.
    pub(super) fn object_id(self) -> u64 {
        self.object_id
    }

    /// Which element of that object, or `None` when the block is the whole of it.
    pub(super) fn element_name(self) -> Option<&'a str> {
        self.element_name
    }
}

pub(super) fn block_routing_bucket(key: &str, start_routing_bucket: u32, end_routing_bucket: u32) -> u32 {
    bucket_for_object(
        key,
        start_routing_bucket,
        routing_bucket_count(start_routing_bucket, end_routing_bucket),
    )
}

#[cfg(test)]
mod derived_bucket_range {
    use super::block_routing_bucket;

    /// A DERIVED BUCKET IS INSIDE THE RANGE IT WAS DERIVED ON, and two places rely on that rather
    /// than filtering for it.
    ///
    /// `rebuild_bucket_block_ownership` and `bucket_object_block_ownership_report_from_entries` both
    /// used to carry `if routing_bucket < start || routing_bucket > end { continue; }` after this
    /// call. That filter existed for a bucket carried EXPLICITLY on a `BlockAddress`, which no
    /// address carries any more -- so its only remaining input would be this function, and this is
    /// the statement that says it has nothing to catch. Asserted over many keys and several ranges,
    /// because "start + hash % count" is obviously in range right up until `count` is zero.
    #[test]
    fn a_derived_bucket_is_always_inside_the_range_it_was_derived_on() {
        // The degenerate range is the interesting one: `end < start` makes the count zero, and a
        // modulo by zero would panic rather than return anything at all.
        let ranges = [
            (0u32, u32::MAX),
            (0, 1023),
            (1024, 2047),
            (7, 7),
            (u32::MAX - 1, u32::MAX),
            (5, 4),
        ];
        let mut checked = 0usize;
        for (start, end) in ranges {
            for i in 0..2_000u32 {
                let key = format!("k{i}:{start}:{end}");
                let bucket = block_routing_bucket(&key, start, end);
                checked += 1;
                if end < start {
                    assert_eq!(
                        bucket, start,
                        "a degenerate range must answer its start, not panic or wrap"
                    );
                    continue;
                }
                assert!(
                    bucket >= start && bucket <= end,
                    "key {key} routed to {bucket}, outside {start}..={end}"
                );
            }
        }
        assert_eq!(
            checked,
            ranges.len() * 2_000,
            "denominator: every key of every range has to be checked, or this passes by not looking"
        );
    }

    /// THE CONTROL, because a range check that cannot fail is not a range check.
    ///
    /// The same assertion against a range the bucket was NOT derived on has to break -- otherwise
    /// the loop above would pass for a function that ignored its arguments entirely.
    #[test]
    fn the_range_assertion_fails_against_a_range_the_bucket_was_not_derived_on() {
        let mut outside = 0usize;
        for i in 0..2_000u32 {
            let key = format!("control{i}");
            let bucket = block_routing_bucket(&key, 0, u32::MAX);
            if bucket > 1023 {
                outside += 1;
            }
        }
        assert!(
            outside > 1_900,
            "only {outside} of 2,000 whole-keyspace buckets landed above 1023, so the check above \
             is not discriminating between ranges"
        );
    }
}

#[cfg(test)]
mod family_key_routing {
    use super::{block_routing_bucket, routing_key};

    /// EVERY KEY ONE RECORD CAN TOUCH LANDS IN ONE BUCKET.
    ///
    /// A delete, a persist and a deadline act on `associated_record_keys(key)`: the key and its
    /// three control-state families. Over many keys and several routing ranges, all four must route
    /// to the key's own bucket, so a record never changes two buckets. Hashing any family on its
    /// full spelling fails this at once: four independent buckets out of hundreds almost never agree.
    #[test]
    fn a_key_and_its_control_state_families_route_to_one_bucket() {
        for (start, end) in [(0u32, 1023u32), (0, 63), (512, 767), (7, 7)] {
            for item in 0..2_000 {
                let key = format!("family-route-{item:05}");
                let keys = crate::engine::associated_record_keys(&key);
                // NON-VACUITY: the expansion really carries the three families.
                assert_eq!(keys.len(), 4, "{key}: {keys:?}");
                let own = block_routing_bucket(&key, start, end);
                for touched in &keys {
                    assert_eq!(block_routing_bucket(touched, start, end), own,
                        "{touched} routes apart from {key} on {start}..={end}");
                }
            }
        }
        // And for each family the engine writes, by its own spelling.
        for family in [
            crate::engine::ControlStateFamily::Counter,
            crate::engine::ControlStateFamily::Distinct,
            crate::engine::ControlStateFamily::Selection,
        ] {
            let spelled = crate::engine::product_model::control_state_family_key(family, "base");
            assert_eq!(routing_key(&spelled), "base", "{spelled}");
        }
    }

    /// Only the three family spellings are rerouted; every other key keeps its own route.
    #[test]
    fn only_the_family_spellings_route_on_their_base_key() {
        for (key, routed) in [
            ("plain", "plain"),
            ("control_state:h:k", "k"),
            ("control_state:cpc:a:b", "a:b"),
            ("control_state:fol:k", "k"),
            ("control_state:other:k", "control_state:other:k"),
            ("control_state:h:", "control_state:h:"),
            ("control_state:h", "control_state:h"),
            ("xcontrol_state:h:k", "xcontrol_state:h:k"),
        ] {
            assert_eq!(routing_key(key), routed, "{key}");
        }
    }

    /// EVERY BUCKET DERIVATION GOES THROUGH THE ONE ROUTING FUNCTION.
    ///
    /// A source scan, comments excluded: a non-comment line that reduces a hash modulo a bucket
    /// count is a bucket derivation, and it may live only in this file (`bucket_for_object`) or in
    /// `selected_owner_absence.rs`. That file streams the hash of keys no family key can take (see its
    /// `entity` and `dirty` arms) and routes every other key through `block_routing_bucket`. A new site
    /// elsewhere would route family keys apart from their base key, which is what this exists to stop.
    #[test]
    fn every_bucket_derivation_goes_through_the_one_routing_function() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let allowed = ["engine/engine_hashing.rs", "engine/selected_owner_absence.rs"];
        let mut offenders = Vec::new();
        let mut allowed_hits = 0usize;
        let mut scanned = 0usize;
        let mut stack = vec![root.clone()];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() { stack.push(path); continue; }
                if path.extension().and_then(|ext| ext.to_str()) != Some("rs") { continue; }
                let relative = path.strip_prefix(&root).unwrap().to_string_lossy().replace('\\', "/");
                if relative.contains("/tests/") || relative.ends_with("_tests.rs") { continue; }
                scanned += 1;
                let text = std::fs::read_to_string(&path).unwrap();
                for (number, line) in text.lines().enumerate() {
                    let code = line.split("//").next().unwrap_or("");
                    let hashes = code.contains("stable_object_hash") || code.contains("hash %");
                    let reduces = code.contains('%') && (code.contains("bucket_count") || code.contains("u64::from(count)"));
                    if hashes && reduces {
                        if allowed.contains(&relative.as_str()) {
                            allowed_hits += 1;
                        } else {
                            offenders.push(format!("{relative}:{}: {}", number + 1, line.trim()));
                        }
                    }
                }
            }
        }
        // NON-VACUITY: the scan read the tree, and it does see the allowed site.
        assert!(scanned > 100, "scanned only {scanned} files");
        assert!(allowed_hits >= 2, "the scan matched {allowed_hits} known derivations; it cannot see one");
        assert!(offenders.is_empty(), "bucket derivations outside the routing function:\n{}", offenders.join("\n"));
    }
}
