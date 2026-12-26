// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Sample tails: a merge write into a stored sample kept as a tail beside the sample instead of
//! rewriting it. See `docs/WINDOW_REDUCE_SAMPLE_TAILS.md` for the whole design.
//!
//! A tail is the ordered list of merge writes a stored sample has not absorbed yet. Each write is
//! kept exactly as the request carried it (its packed cells, no re-encoding). The value a reader
//! sees is the FOLD: the stored sample with every write merged into it, in order, by the same
//! [`FlatCells::merge`] a whole-sample write uses. A write into a sample is a merge of the
//! request into the sample as it stands, so replaying the writes one after another IS what the
//! whole-sample path has always done, and the folded bytes are the bytes it would have stored.
//!
//! This module is pure: it decides nothing about where the tails live. It owns
//!
//! * [`Tail`] and [`SampleTails`]: the writes of each stamp of one key, bounded, with a canonical
//!   byte form (the index image) and the form of one write as a log item ([`TailItem`]);
//! * [`fold_value`]: base plus tail to the value a whole-sample write would have stored;
//! * [`plan_tail_write`]: whether a request can ride as one more tail write, with the counts the
//!   write's receipt needs, or must be stored whole;
//! * the in-memory memo of a hot sample's member set, which keeps the cost of a tail write
//!   independent of the size of the sample. The memo is a cache: it is never stored and never
//!   compared, and a tail without one rebuilds it from the stored sample on the next write.
//!
//! # BOUNDS
//!
//! At most [`MAX_TAIL_STAMPS`] stamps of a key hold a tail, a tail holds at most
//! [`MAX_TAIL_WRITES`] writes and at most `max(`[`MIN_TAIL_CELLS`]`, base cells / 8)` cells as the
//! requests carried them. A write that would pass a bound is stored whole, which folds the tail.

// The engine calls into this module only when the switch below is on, which no build but a test turns
// on; the allowance stays until that switch is a real setting (see the Status section of the design
// note).
#![allow(dead_code)]

use std::collections::BTreeSet;

use super::cell_set::{
    split_value_raw, validate_cells_in_request, CellHeader, FlatCells, Member, MemberRef, MAX_CELLS_PER_SAMPLE,
};
use crate::types::{decode_varint, encode_bytes_field, encode_varint_field};

/// WHETHER MERGE WRITES MAY RIDE AS TAIL WRITES AT ALL.
///
/// On in every build. A test turns it off for its own thread when it is about the whole-sample path.
/// Every path that replaces or removes a sample (a whole write, a rollup, a removal, a trim, an expiry,
/// a key delete) clears the sample's tail in the same log record. A replica runs every command it is
/// given, so each applies this setting itself; the answers a command gets and the values a read
/// returns are the same either way, but what a replica stores is not, so nodes of one cluster should
/// run the same setting.
#[cfg(test)]
thread_local! {
    static TAILS_ON_HERE: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
}

/// The same switch for every thread, which a measurement of concurrent readers and writers needs and
/// no ordinary test sets: those use the per-thread one above.
#[cfg(test)]
static TAILS_ON_EVERYWHERE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

#[cfg(test)]
pub(crate) fn tails_enabled() -> bool {
    TAILS_ON_HERE.with(|on| on.get()) || TAILS_ON_EVERYWHERE.load(std::sync::atomic::Ordering::Relaxed)
}

#[cfg(test)]
pub(crate) fn set_tails_enabled_everywhere(on: bool) {
    TAILS_ON_EVERYWHERE.store(on, std::sync::atomic::Ordering::Relaxed);
}

#[cfg(not(test))]
pub(crate) fn tails_enabled() -> bool {
    true
}

#[cfg(test)]
pub(crate) fn set_tails_enabled(on: bool) {
    TAILS_ON_HERE.with(|flag| flag.set(on));
}

/// Stamps of one key that may hold a tail at once.
pub(crate) const MAX_TAIL_STAMPS: usize = 4;
/// Writes one tail may hold.
pub(crate) const MAX_TAIL_WRITES: usize = 256;
/// The least number of cells a tail may hold, whatever the size of its sample.
pub(crate) const MIN_TAIL_CELLS: usize = 64;

/// Cells (as the requests carried them) a tail over a sample of `base_cells` may hold.
pub(crate) fn tail_cell_room(base_cells: usize) -> usize {
    MIN_TAIL_CELLS.max(base_cells / 8)
}

fn owned(member: MemberRef<'_>) -> Member {
    match member {
        MemberRef::U64(v) => Member::U64(v),
        MemberRef::Bytes(b) => Member::Bytes(b.to_vec()),
    }
}

/// One merge write of a tail: the request's packed cells, and how many cells that is.
#[derive(Clone, Debug, PartialEq, Eq)]
struct TailWrite {
    cells: usize,
    packed: Vec<u8>,
}

/// The most fold bytes all tails hold together. A cache past it holds nothing more: the read that
/// finds no entry folds as it did before the cache existed.
const FOLD_CACHE_BUDGET_BYTES: usize = 64 << 20;
/// The largest fold one tail keeps.
const FOLD_CACHE_ENTRY_MAX_BYTES: usize = 512 << 10;
/// Bytes held by every fold cache right now.
static FOLD_CACHE_HELD_BYTES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

#[cfg(test)]
thread_local! {
    /// Folds this thread has computed (a cache hit computes none), for a test to count.
    static FOLDS_HERE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn folds_computed_here() -> usize {
    FOLDS_HERE.with(|n| n.get())
}

fn hash_of(bytes: &[u8]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut hasher);
    hasher.finish()
}

struct CachedFold {
    /// The stored sample the fold was made from, by length and hash: a different base is a miss.
    base_len: usize,
    base_hash: u64,
    folded: std::sync::Arc<Vec<u8>>,
}

/// THE FOLD OF A TAIL, REMEMBERED WHILE THE TAIL DOES NOT CHANGE.
///
/// A read of a tailed sample folds it (decode the base, merge the writes, encode); without this every
/// read of a quiet key paid that again. The entry is dropped by every push, so it is never stale
/// against the tail; it is checked against the base it was made from, so it is never stale against
/// that either. It is a cache: never stored, never replicated, shared by the copies of a tail (a ranked
/// read reads a copy, and would otherwise start cold every time) until one of them takes a write and
/// gets its own, and its total size is bounded (`FOLD_CACHE_BUDGET_BYTES`), so a store of many tailed keys cannot grow it without limit.
#[derive(Default)]
struct FoldCache {
    entry: std::sync::Mutex<Option<CachedFold>>,
}

impl FoldCache {
    fn get(&self, base: &[u8]) -> Option<std::sync::Arc<Vec<u8>>> {
        let hash = hash_of(base);
        let held = self.entry.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        held.as_ref()
            .filter(|c| c.base_len == base.len() && c.base_hash == hash)
            .map(|c| std::sync::Arc::clone(&c.folded))
    }

    fn put(&self, base: &[u8], folded: &std::sync::Arc<Vec<u8>>) {
        use std::sync::atomic::Ordering;
        let size = folded.len();
        if size > FOLD_CACHE_ENTRY_MAX_BYTES {
            return;
        }
        let hash = hash_of(base);
        let mut held = self.entry.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(old) = held.take() {
            FOLD_CACHE_HELD_BYTES.fetch_sub(old.folded.len(), Ordering::Relaxed);
        }
        // Reserve the bytes or keep nothing.
        let mut seen = FOLD_CACHE_HELD_BYTES.load(Ordering::Relaxed);
        loop {
            if seen + size > FOLD_CACHE_BUDGET_BYTES {
                return;
            }
            match FOLD_CACHE_HELD_BYTES.compare_exchange(seen, seen + size, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(now) => seen = now,
            }
        }
        *held = Some(CachedFold { base_len: base.len(), base_hash: hash, folded: std::sync::Arc::clone(folded) });
    }

    fn clear(&self) {
        let mut held = self.entry.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(old) = held.take() {
            FOLD_CACHE_HELD_BYTES.fetch_sub(old.folded.len(), std::sync::atomic::Ordering::Relaxed);
        }
    }

    fn held_bytes(&self) -> usize {
        self.entry.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).as_ref().map_or(0, |c| c.folded.len())
    }
}

impl Drop for FoldCache {
    fn drop(&mut self) {
        self.clear();
    }
}

impl std::fmt::Debug for FoldCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FoldCache({} bytes)", self.held_bytes())
    }
}

/// The writes of one stamp not yet folded into its stored sample.
#[derive(Clone, Debug, Default)]
pub(crate) struct Tail {
    /// Cells of the stored sample the first write merged into: sizes the room of the tail.
    base_cells: usize,
    writes: Vec<TailWrite>,
    /// Cells of all writes, as the requests carried them.
    cells: usize,
    /// The members of the folded sample, when known. A cache.
    members: Option<BTreeSet<Member>>,
    /// The folded bytes a read made, while no write has been added since. A cache.
    folded: std::sync::Arc<FoldCache>,
}

impl PartialEq for Tail {
    fn eq(&self, other: &Self) -> bool {
        self.base_cells == other.base_cells && self.writes == other.writes
    }
}
impl Eq for Tail {}

impl Tail {
    pub(crate) fn new(base_cells: usize) -> Tail {
        Tail { base_cells, writes: Vec::new(), cells: 0, members: None, folded: std::sync::Arc::default() }
    }

    pub(crate) fn write_count(&self) -> usize {
        self.writes.len()
    }

    pub(crate) fn cells(&self) -> usize {
        self.cells
    }

    pub(crate) fn base_cells(&self) -> usize {
        self.base_cells
    }

    /// Bytes of folded sample this tail keeps for repeated reads (0 when none).
    pub(crate) fn fold_cache_bytes(&self) -> usize {
        self.folded.held_bytes()
    }

    /// Whether the member set is held, so a write needs no decode of the stored sample.
    pub(crate) fn has_memo(&self) -> bool {
        self.members.is_some()
    }

    /// Bytes the tail holds in memory for its writes.
    pub(crate) fn bytes(&self) -> usize {
        self.writes.iter().map(|w| w.packed.len()).sum()
    }

    fn has_room_for(&self, cells: usize) -> bool {
        self.writes.len() < MAX_TAIL_WRITES && self.cells + cells <= tail_cell_room(self.base_cells)
    }

    /// Adds one write and gives this tail a fold cache of its own. A copy of the tail (a ranked read
    /// takes one) keeps sharing the cache it had, which still answers for the writes it holds; this
    /// tail no longer shares it, since its writes are no longer the copy's.
    fn append(&mut self, write: TailWrite) {
        self.cells += write.cells;
        self.writes.push(write);
        self.folded = std::sync::Arc::new(FoldCache::default());
    }

    /// Adds one write. `new_members` are the members the write created, to keep the memo (when
    /// held) equal to the folded sample.
    pub(crate) fn push(&mut self, write: &PlannedWrite) {
        self.append(TailWrite { cells: write.cells, packed: write.packed.clone() });
        if let Some(members) = self.members.as_mut() {
            members.extend(write.new_members.iter().cloned());
        }
    }

    /// Installs a member set built by [`plan_tail_write`].
    pub(crate) fn install_memo(&mut self, members: BTreeSet<Member>) {
        self.members = Some(members);
    }
}

/// The tails of one key, by the stamp of the sample each belongs to.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SampleTails {
    stamps: std::collections::BTreeMap<u64, Tail>,
}

impl SampleTails {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.stamps.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.stamps.len()
    }

    pub(crate) fn tail(&self, stamp: u64) -> Option<&Tail> {
        self.stamps.get(&stamp)
    }

    pub(crate) fn tail_mut(&mut self, stamp: u64) -> Option<&mut Tail> {
        self.stamps.get_mut(&stamp)
    }

    /// Whether a sample at `stamp` may start a tail: it has one already, or there is a free slot.
    pub(crate) fn can_hold(&self, stamp: u64) -> bool {
        self.stamps.contains_key(&stamp) || self.stamps.len() < MAX_TAIL_STAMPS
    }

    /// The tail of `stamp`, started over a base of `base_cells` when it has none.
    pub(crate) fn tail_or_start(&mut self, stamp: u64, base_cells: usize) -> Result<&mut Tail, String> {
        if !self.can_hold(stamp) {
            return Err(format!("{MAX_TAIL_STAMPS} samples of the key already hold a tail"));
        }
        Ok(self.stamps.entry(stamp).or_insert_with(|| Tail::new(base_cells)))
    }

    /// The stamps whose tails should be folded to make room for a tail at `stamp`: none while
    /// there is room, else the oldest tails (never `stamp`), enough to leave one free slot.
    pub(crate) fn fold_to_make_room(&self, stamp: u64) -> Vec<u64> {
        if self.can_hold(stamp) {
            return Vec::new();
        }
        let surplus = self.stamps.len() + 1 - MAX_TAIL_STAMPS;
        self.stamps.keys().copied().filter(|s| *s != stamp).take(surplus).collect()
    }

    /// Forgets the tail of `stamp`: its sample was rewritten whole, replaced or removed.
    pub(crate) fn clear(&mut self, stamp: u64) -> bool {
        self.stamps.remove(&stamp).is_some()
    }

    /// Forgets every tail whose stamp `live` does not name: the series no longer holds the sample.
    pub(crate) fn retain_live(&mut self, live: impl Fn(u64) -> bool) -> usize {
        let before = self.stamps.len();
        self.stamps.retain(|stamp, _| live(*stamp));
        before - self.stamps.len()
    }

    /// The stamps that hold a tail, ascending.
    pub(crate) fn stamps(&self) -> impl Iterator<Item = u64> + '_ {
        self.stamps.keys().copied()
    }

    /// Applies one logged item and says whether it changed anything.
    ///
    /// A CLEAR item forgets the stamp's tail. A write item carries `at`, the number of writes the
    /// tail held before it, and is appended only when the tail holds exactly that many: a tail that
    /// holds more has already absorbed it (the image was flushed after the record, so replaying the
    /// record again must change nothing), and one that holds fewer, or none where `at` is not zero,
    /// belongs to a stretch of the log a later clear in the same replay wipes. Either way the item
    /// is left alone; replay reaches the leader's state because the items after the last clear apply
    /// to an empty tail and so land exactly. An item that does not fit the bounds is left alone for
    /// the same reason.
    pub(crate) fn apply_item(&mut self, item: &TailItem) -> Result<bool, String> {
        if item.is_clear() {
            return Ok(self.clear(item.stamp));
        }
        let held = self.stamps.get(&item.stamp).map_or(0, |tail| tail.writes.len());
        if held != item.at {
            return Ok(false);
        }
        if !self.can_hold(item.stamp) {
            return Ok(false);
        }
        let fits = match self.stamps.get(&item.stamp) {
            Some(tail) => tail.has_room_for(item.cells),
            None => item.cells <= tail_cell_room(item.base_cells),
        };
        if !fits {
            return Ok(false);
        }
        let tail = self.tail_or_start(item.stamp, item.base_cells)?;
        tail.append(TailWrite { cells: item.cells, packed: item.packed.clone() });
        // The cache cannot say which members the write created without the header: drop it.
        tail.members = None;
        Ok(true)
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for (stamp, tail) in &self.stamps {
            let mut record = Vec::new();
            encode_varint_field(&mut record, 1, *stamp);
            encode_varint_field(&mut record, 2, tail.base_cells as u64);
            for write in &tail.writes {
                let mut inner = Vec::new();
                encode_varint_field(&mut inner, 1, write.cells as u64);
                encode_bytes_field(&mut inner, 2, &write.packed);
                encode_bytes_field(&mut record, 3, &inner);
            }
            encode_bytes_field(&mut out, 1, &record);
        }
        out
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<SampleTails, String> {
        let mut tails = SampleTails::new();
        let mut cursor = 0;
        let mut previous: Option<u64> = None;
        while cursor < bytes.len() {
            expect_tag(bytes, &mut cursor, 1, 2, "sample tail")?;
            let record = read_bytes(bytes, &mut cursor)?;
            let mut at = 0;
            expect_tag(record, &mut at, 1, 0, "sample tail stamp")?;
            let stamp = read_varint(record, &mut at)?;
            if previous.is_some_and(|p| p >= stamp) {
                return Err("sample tails are not in ascending stamp order".to_string());
            }
            previous = Some(stamp);
            expect_tag(record, &mut at, 2, 0, "sample tail base cells")?;
            let base_cells = usize::try_from(read_varint(record, &mut at)?).map_err(|_| "cell count overflows")?;
            let tail = tails.tail_or_start(stamp, base_cells)?;
            while at < record.len() {
                expect_tag(record, &mut at, 3, 2, "sample tail write")?;
                let inner = read_bytes(record, &mut at)?;
                let mut i = 0;
                expect_tag(inner, &mut i, 1, 0, "sample tail write cells")?;
                let cells = usize::try_from(read_varint(inner, &mut i)?).map_err(|_| "cell count overflows")?;
                expect_tag(inner, &mut i, 2, 2, "sample tail write bytes")?;
                let packed = read_bytes(inner, &mut i)?.to_vec();
                if i != inner.len() {
                    return Err("sample tail write has bytes after its last field".to_string());
                }
                if !tail.has_room_for(cells) {
                    return Err("a stored tail is over its bounds".to_string());
                }
                tail.writes.push(TailWrite { cells, packed });
                tail.cells += cells;
            }
            if tail.writes.is_empty() {
                return Err("a stored tail holds no write".to_string());
            }
        }
        if tails.encode() != bytes {
            return Err("sample tails are not in their canonical spelling".to_string());
        }
        Ok(tails)
    }
}

/// Stored as the one byte string [`SampleTails::encode`] writes, as the retry ring is.
impl serde::Serialize for SampleTails {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.encode())
    }
}

impl<'de> serde::Deserialize<'de> for SampleTails {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = SampleTails;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("sample tails in their stored byte spelling")
            }

            fn visit_bytes<E: serde::de::Error>(self, bytes: &[u8]) -> Result<SampleTails, E> {
                SampleTails::decode(bytes).map_err(E::custom)
            }

            fn visit_byte_buf<E: serde::de::Error>(self, bytes: Vec<u8>) -> Result<SampleTails, E> {
                self.visit_bytes(&bytes)
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<SampleTails, A::Error> {
                let mut bytes = Vec::new();
                while let Some(byte) = seq.next_element::<u8>()? {
                    bytes.push(byte);
                }
                self.visit_bytes(&bytes)
            }
        }
        deserializer.deserialize_bytes(Visitor)
    }
}

fn read_varint(bytes: &[u8], cursor: &mut usize) -> Result<u64, String> {
    decode_varint(bytes, cursor).ok_or_else(|| "truncated or overlong varint".to_string())
}

fn read_bytes<'a>(bytes: &'a [u8], cursor: &mut usize) -> Result<&'a [u8], String> {
    let len = usize::try_from(read_varint(bytes, cursor)?).map_err(|_| "length overflows".to_string())?;
    let end = cursor.checked_add(len).ok_or("length overflows")?;
    let out = bytes.get(*cursor..end).ok_or("field runs past the end of the value")?;
    *cursor = end;
    Ok(out)
}

fn expect_tag(bytes: &[u8], cursor: &mut usize, field: u64, wire: u64, what: &str) -> Result<(), String> {
    let tag = read_varint(bytes, cursor)?;
    if tag != (field << 3) | wire {
        return Err(format!("{what}: expected field {field}/{wire}, found {}/{}", tag >> 3, tag & 7));
    }
    Ok(())
}

/// One tail write as a log item carries it: which sample, how big that sample was when the tail
/// started, and the request's packed cells.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TailItem {
    pub(crate) stamp: u64,
    pub(crate) base_cells: usize,
    pub(crate) cells: usize,
    pub(crate) packed: Vec<u8>,
    /// Writes the stamp's tail held before this one: what lets a replay of a record the image
    /// already holds change nothing.
    pub(crate) at: usize,
}

impl TailItem {
    /// The item that says the sample at `stamp` was rewritten whole (or replaced, or removed), so
    /// its tail is forgotten. It carries no cells.
    pub(crate) fn clear(stamp: u64) -> TailItem {
        TailItem { stamp, base_cells: 0, cells: 0, packed: Vec::new(), at: 0 }
    }

    pub(crate) fn is_clear(&self) -> bool {
        self.cells == 0 && self.packed.is_empty()
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.packed.len() + 16);
        encode_varint_field(&mut out, 1, self.stamp);
        encode_varint_field(&mut out, 2, self.base_cells as u64);
        encode_varint_field(&mut out, 3, self.cells as u64);
        // Always written, even empty: a clear item carries no cells and must still read back.
        crate::types::encode_varint(&mut out, (4 << 3) | 2);
        crate::types::encode_varint(&mut out, self.packed.len() as u64);
        out.extend_from_slice(&self.packed);
        encode_varint_field(&mut out, 5, self.at as u64);
        out
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<TailItem, String> {
        let mut at = 0;
        expect_tag(bytes, &mut at, 1, 0, "tail item stamp")?;
        let stamp = read_varint(bytes, &mut at)?;
        expect_tag(bytes, &mut at, 2, 0, "tail item base cells")?;
        let base_cells = usize::try_from(read_varint(bytes, &mut at)?).map_err(|_| "cell count overflows")?;
        expect_tag(bytes, &mut at, 3, 0, "tail item cells")?;
        let cells = usize::try_from(read_varint(bytes, &mut at)?).map_err(|_| "cell count overflows")?;
        expect_tag(bytes, &mut at, 4, 2, "tail item bytes")?;
        let packed = read_bytes(bytes, &mut at)?.to_vec();
        expect_tag(bytes, &mut at, 5, 0, "tail item position")?;
        let position = usize::try_from(read_varint(bytes, &mut at)?).map_err(|_| "position overflows")?;
        if at != bytes.len() {
            return Err("tail item has bytes after its last field".to_string());
        }
        let item = TailItem { stamp, base_cells, cells, packed, at: position };
        if item.encode() != bytes {
            return Err("tail item is not in its canonical spelling".to_string());
        }
        Ok(item)
    }
}

/// A tail write a request can ride as, with what the write's receipt needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PlannedWrite {
    /// The request's packed cells, kept as sent.
    pub(crate) packed: Vec<u8>,
    /// Cells the request carried.
    pub(crate) cells: usize,
    /// Cells of the stored sample the tail is over (the first write's base).
    pub(crate) base_cells: usize,
    /// Cells of the request whose member was not in the sample.
    pub(crate) created: usize,
    /// Cells of the request whose member was already there, or earlier in the request.
    pub(crate) merged: usize,
    /// The members the write adds, ascending.
    pub(crate) new_members: Vec<Member>,
}

impl PlannedWrite {
    /// The log item that carries this write for `stamp`, as the write after the first `at`.
    pub(crate) fn item(&self, stamp: u64, at: usize) -> TailItem {
        TailItem { stamp, base_cells: self.base_cells, cells: self.cells, packed: self.packed.clone(), at }
    }
}

/// What a request becomes at a stamp that already holds a stored sample.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TailPlan {
    /// One more tail write. `memo` is the member set built to plan it, for the caller to install
    /// when the tail had none (planning is pure and never stores it itself).
    Tail { write: PlannedWrite, memo: Option<BTreeSet<Member>> },
    /// Store the folded and merged sample whole, and clear the tail.
    Whole,
}

/// Every cell of the stored sample with the tail merged in, in the flat form.
fn folded_cells(header: &CellHeader, base_packed: &[u8], tail: Option<&Tail>) -> Result<FlatCells, String> {
    let mut cells = FlatCells::decode(header, base_packed, 0)?;
    if let Some(tail) = tail {
        for write in &tail.writes {
            let incoming = FlatCells::decode(header, &write.packed, 0)?;
            validate_cells_in_request(incoming.len())?;
            cells.merge(header, &incoming)?;
        }
    }
    Ok(cells)
}

/// The value of a sample with a tail: what a whole-sample write of the same requests, in the same
/// order, would have stored, byte for byte.
pub(crate) fn fold_value(base: &[u8], tail: &Tail) -> Result<Vec<u8>, String> {
    let (head, packed) = split_value_raw(base)?;
    let header = CellHeader::decode(head)?;
    folded_cells(&header, packed, Some(tail))?.encode_value(&header)
}

/// THE ONE DOOR EVERY READ OF A STORED CELL SAMPLE GOES THROUGH.
///
/// `stored` is the sample's bytes as the block holds them. A stamp with no tail answers them
/// untouched; a stamp with one answers the fold -- the bytes a whole-sample write of the same
/// requests would have stored -- so no reader needs to know tails exist. `None` for a tail that does
/// not fold: the stored sample cannot be read, which every reader already treats as lost data.
pub(crate) fn sample_value<R>(
    tails: Option<&SampleTails>,
    stamp: u64,
    stored: &[u8],
    with: impl FnOnce(&[u8]) -> R,
) -> Option<R> {
    match tails.and_then(|tails| tails.tail(stamp)) {
        None => Some(with(stored)),
        Some(tail) => {
            if let Some(hit) = tail.folded.get(stored) {
                return Some(with(&hit));
            }
            let folded = std::sync::Arc::new(fold_value(stored, tail).ok()?);
            #[cfg(test)]
            FOLDS_HERE.with(|n| n.set(n.get() + 1));
            tail.folded.put(stored, &folded);
            Some(with(&folded))
        }
    }
}

/// The member set of a stored sample with its tail.
fn member_set(cells: &FlatCells) -> BTreeSet<Member> {
    (0..cells.len()).map(|i| owned(cells.cell(i).member)).collect()
}

#[cfg(test)]
pub(crate) fn plan_tail_write(base: &[u8], tail: Option<&Tail>, request: &[u8]) -> Result<TailPlan, String> {
    plan_tail_write_known(base, tail, request, None)
}

/// Decides how `request` (a whole value: header, then packed cells) is written into the sample
/// stored as `base`, whose tail is `tail`.
///
/// It rides as a tail write only when the request declares exactly the stored header (the same
/// header bytes: a request that extends the header is stored whole, which upgrades the sample) and
/// the tail has room for it; otherwise [`TailPlan::Whole`]. Refuses what the whole-sample merge
/// refuses (a sample that would pass its cell limit, an invalid cell), so a request is accepted
/// by the same rule on either path.
///
/// The cost is the request's own size when the tail holds its member set, and one decode of the
/// stored sample when it does not.
pub(crate) fn plan_tail_write_known(
    base: &[u8],
    tail: Option<&Tail>,
    request: &[u8],
    newest: Option<(&[u8], &CellHeader)>,
) -> Result<TailPlan, String> {
    let (head, base_packed) = split_value_raw(base)?;
    let (request_head, request_packed) = split_value_raw(request)?;
    if request_head != head {
        return Ok(TailPlan::Whole);
    }
    // A rejected tail goes through the validating whole-sample path. Read only
    // packed field boundaries here, before allocating either sample's cells.
    let incoming_count = super::cell_set::count_cells(request_packed);
    let has_room = match tail {
        Some(tail) => tail.has_room_for(incoming_count),
        None => incoming_count <= MIN_TAIL_CELLS
            || incoming_count <= tail_cell_room(super::cell_set::count_cells(base_packed)),
    };
    if !has_room {
        return Ok(TailPlan::Whole);
    }
    let decoded;
    let header = match newest {
        Some((raw, header)) if raw == head => header,
        _ => {
            decoded = CellHeader::decode(head)?;
            &decoded
        }
    };
    let incoming = FlatCells::decode(header, request_packed, 0)?;
    validate_cells_in_request(incoming.len())?;
    if tail.is_some_and(|tail| !tail.has_room_for(incoming.len())) {
        return Ok(TailPlan::Whole);
    }

    let mut built: Option<BTreeSet<Member>> = None;
    let mut base_cells = tail.map(Tail::base_cells);
    let known: &BTreeSet<Member> = match tail.and_then(|t| t.members.as_ref()) {
        Some(set) => set,
        None => {
            let cells = folded_cells(header, base_packed, tail)?;
            // A whole-sample merge refuses a stored sample that is not strictly ascending by member.
            // With a tail, folding its writes checks that (each one is merged); with none there is
            // nothing merged, so it is checked here, and the caller then leaves the write to the
            // whole-sample path, which refuses it in its own words.
            if !cells.is_strictly_ascending() {
                return Err("stored sample is not strictly ascending by member".to_string());
            }
            if base_cells.is_none() {
                // A new tail over this base must fit before building its member memo.
                if incoming.len() > tail_cell_room(cells.len()) {
                    return Ok(TailPlan::Whole);
                }
                base_cells = Some(cells.len());
            }
            built = Some(member_set(&cells));
            built.as_ref().expect("just built")
        }
    };
    let base_cells = base_cells.expect("a tail knows its base, and a missing one was just decoded");

    let (mut created, mut merged) = (0usize, 0usize);
    let mut added: BTreeSet<Member> = BTreeSet::new();
    for i in 0..incoming.len() {
        let member = owned(incoming.cell(i).member);
        if known.contains(&member) || added.contains(&member) {
            merged += 1;
        } else {
            created += 1;
            added.insert(member);
        }
    }
    if known.len() + added.len() > MAX_CELLS_PER_SAMPLE {
        return Err(format!(
            "a sample holds at most {MAX_CELLS_PER_SAMPLE} cells; this write would make it {}",
            known.len() + added.len()
        ));
    }
    // The memo installed is the set BEFORE this write; the write's own members join it when the
    // write is pushed, so a replan of the same request over it cannot double count.
    let memo = built;
    Ok(TailPlan::Tail {
        write: PlannedWrite {
            packed: request_packed.to_vec(),
            cells: incoming.len(),
            base_cells,
            created,
            merged,
            new_members: added.into_iter().collect(),
        },
        memo,
    })
}

#[cfg(test)]
#[path = "sample_tail_tests.rs"]
mod tests;
