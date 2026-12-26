// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Counting allocator, tests only.
//!
//! Process RSS conflates three different things: memory allocated and still held, memory freed but
//! retained by the allocator, and memory that never came from the heap at all. Measured on the
//! proxy, 71% of RSS was allocator retention rather than live data -- so an RSS delta cannot say
//! whether a change reduced what a request holds, and a change that removes real allocations can
//! show up as nothing at all.
//!
//! This counts the calls and the bytes directly, which is what "this path allocates N times per
//! candidate" actually means. Counts do not move with machine load either, which matters on a box
//! that sits between load 5 and 30 for hours.
//!
//! Wired under `cfg(test)` only: a global allocator wrapper adds two atomic increments to every
//! allocation in the process, which is not something to put on a serving path.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};

pub static ALLOC_CALLS: AtomicU64 = AtomicU64::new(0);
pub static ALLOC_BYTES: AtomicU64 = AtomicU64::new(0);
/// What the allocator actually SET ASIDE for those requests, header and rounding included.
///
/// `ALLOC_BYTES` charges `layout.size()`, which is what the caller ASKED FOR. An allocator
/// serves a request out of a chunk that is at least as large and usually larger: glibc adds a
/// header word and rounds to sixteen, with a floor of thirty-two, so a 112-byte request is a
/// 128-byte chunk and a 1-byte request is a 32-byte one.
///
/// THE DIFFERENCE IS NOT A ROUNDING DETAIL WHEN THE CHANGE UNDER TEST MOVES BYTES OUT OF LINE.
/// A field held inline in a structure costs its own width and nothing else. The same field
/// behind a pointer costs the pointer, the chunk header, and the rounding -- and the request
/// column cannot see any of the three. Comparing an inline shape against an out-of-line one on
/// `ALLOC_BYTES` therefore UNDER-CHARGES the out-of-line side, systematically and in the
/// direction that flatters it.
///
/// THIS IS READ FROM THE ALLOCATOR, NOT MODELLED. On glibc it is `malloc_usable_size` on the
/// pointer that was just handed back, plus the header word. `the_chunk_counter_reads_more_than
/// _the_request_counter_for_a_planted_odd_size` plants a size whose chunk is known and recovers
/// it, and `the_chunk_counter_agrees_with_the_documented_glibc_chunk_rule` checks the reading
/// against the rule over a sweep of sizes, so a platform whose allocator rounds differently is
/// reported rather than assumed away.
pub static ALLOC_CHUNK_BYTES: AtomicU64 = AtomicU64::new(0);
pub static FREE_CALLS: AtomicU64 = AtomicU64::new(0);
pub static FREE_BYTES: AtomicU64 = AtomicU64::new(0);

/// The header word glibc puts in front of every chunk. `malloc_usable_size` reports the space
/// the CALLER may use, which is the chunk minus this.
const CHUNK_HEADER: usize = std::mem::size_of::<usize>();

extern "C" {
    /// glibc. Reports how many bytes are usable at `ptr`, which is the chunk it came from minus
    /// the header word. Declared here rather than pulled in as a dependency: this module is
    /// test-only and one symbol does not justify a crate.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn malloc_usable_size(ptr: *mut std::ffi::c_void) -> usize;
}

/// What the allocator set aside for a request that was served at `ptr`.
///
/// On glibc this is READ BACK from the allocator. Everywhere else there is no portable way to ask,
/// so the request is charged unchanged and the chunk column degrades to the request column -- which
/// under-states the out-of-line side rather than inventing a number for it. The two planted-marker
/// tests below state which of the two is running.
#[inline]
fn chunk_of(ptr: *mut u8, requested: usize) -> usize {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        if ptr.is_null() {
            return 0;
        }
        // SAFETY: `ptr` was just returned by `System.alloc`/`System.realloc`, which on this target
        // is glibc `malloc`, so it is a live pointer into a chunk this allocator owns.
        return unsafe { malloc_usable_size(ptr as *mut std::ffi::c_void) } + CHUNK_HEADER;
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    {
        let _ = ptr;
        requested
    }
}

/// The chunk glibc is documented to serve a request of `request` bytes from: a header word added,
/// rounded up to sixteen, with a floor of thirty-two.
///
/// This is the RULE, not the reading. It exists so the reading can be checked against it rather
/// than trusted, and so a target where the two disagree says so out loud.
pub fn documented_glibc_chunk(request: usize) -> usize {
    let with_header = request + CHUNK_HEADER;
    let rounded = with_header.div_ceil(16) * 16;
    rounded.max(32)
}

/// The chunk the allocator actually set aside for a boxed value, read back from the allocator.
///
/// The safe way to ask the decisive question an out-of-line shape raises: a field moved behind a
/// pointer costs the chunk, not its own width, and the two differ. Taking a live box rather than a
/// raw pointer keeps the reading safe -- the pointer is guaranteed live and to have come from this
/// allocator, which is exactly what the usable-size reading requires.
pub fn chunk_behind<T>(boxed: &Box<T>) -> usize {
    chunk_of(&**boxed as *const T as *mut u8, std::mem::size_of::<T>())
}

/// LIVE ALLOCATIONS BY EXACT REQUEST SIZE, 0..=254 B one row each and row 255 for everything larger.
///
/// A size is a fingerprint: a 64-byte value, a 24-byte string handle and a 16-byte entry each land
/// in their own row, so the difference between two corpora says WHICH structure grew without any
/// class label having to be right about who was in scope when a free happened.
pub const SIZE_ROWS: usize = 256;
pub static LIVE_BY_SIZE: [std::sync::atomic::AtomicI64; SIZE_ROWS] =
    [const { std::sync::atomic::AtomicI64::new(0) }; SIZE_ROWS];

fn size_row(size: usize) -> usize {
    size.min(SIZE_ROWS - 1)
}

/// A copy of the live-by-size table, for a before/after difference.
pub fn live_by_size_now() -> [i64; SIZE_ROWS] {
    let mut out = [0i64; SIZE_ROWS];
    for (slot, live) in out.iter_mut().zip(LIVE_BY_SIZE.iter()) {
        *slot = live.load(Ordering::Relaxed);
    }
    out
}

/// LIVE BYTES BY POWER-OF-TWO SIZE CLASS (row n holds requests of 2^(n-1) < size <= 2^n bytes).
///
/// The exact-size table above names the small blocks; this one names the BIG buffers, where a table
/// that grows with the store keeps its capacity. Compared across two corpus sizes it says which
/// size class gained the bytes, and a hash table or vector shows up as the class of its capacity.
pub const LOG2_ROWS: usize = 48;
pub static LIVE_BYTES_LOG2: [std::sync::atomic::AtomicI64; LOG2_ROWS] =
    [const { std::sync::atomic::AtomicI64::new(0) }; LOG2_ROWS];

fn log2_row(size: usize) -> usize {
    ((usize::BITS - size.saturating_sub(1).leading_zeros()) as usize).min(LOG2_ROWS - 1)
}

pub fn live_bytes_by_log2_now() -> [i64; LOG2_ROWS] {
    let mut out = [0i64; LOG2_ROWS];
    for (slot, live) in out.iter_mut().zip(LIVE_BYTES_LOG2.iter()) {
        *slot = live.load(Ordering::Relaxed);
    }
    out
}

pub struct CountingAllocator;

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
        ALLOC_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        charge_class_alloc(layout.size());
        LIVE_BY_SIZE[size_row(layout.size())].fetch_add(1, Ordering::Relaxed);
        LIVE_BYTES_LOG2[log2_row(layout.size())].fetch_add(layout.size() as i64, Ordering::Relaxed);
        let ptr = System.alloc(layout);
        ALLOC_CHUNK_BYTES.fetch_add(chunk_of(ptr, layout.size()) as u64, Ordering::Relaxed);
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        FREE_CALLS.fetch_add(1, Ordering::Relaxed);
        FREE_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        charge_class_free(layout.size());
        LIVE_BY_SIZE[size_row(layout.size())].fetch_sub(1, Ordering::Relaxed);
        LIVE_BYTES_LOG2[log2_row(layout.size())].fetch_sub(layout.size() as i64, Ordering::Relaxed);
        System.dealloc(ptr, layout)
    }

    // realloc and alloc_zeroed have default implementations in terms of alloc/dealloc, but the
    // default realloc copies; forwarding to System::realloc keeps growth cheap and still counts the
    // net change, which is what a Vec push storm actually costs.
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
        if new_size > layout.size() {
            ALLOC_BYTES.fetch_add((new_size - layout.size()) as u64, Ordering::Relaxed);
        }
        // Charged the same way the whole-process counter above is, so the class rows and the span
        // total treat a grow identically and a `Vec` push storm cannot land in one and not the
        // other.
        charge_class_alloc(new_size.saturating_sub(layout.size()));
        LIVE_BY_SIZE[size_row(layout.size())].fetch_sub(1, Ordering::Relaxed);
        LIVE_BY_SIZE[size_row(new_size)].fetch_add(1, Ordering::Relaxed);
        LIVE_BYTES_LOG2[log2_row(layout.size())].fetch_sub(layout.size() as i64, Ordering::Relaxed);
        LIVE_BYTES_LOG2[log2_row(new_size)].fetch_add(new_size as i64, Ordering::Relaxed);
        // The chunk column charges the GROWTH in set-aside bytes, the same net-change rule the
        // request column above uses, so a `Vec` push storm lands identically in both.
        let before = chunk_of(ptr, layout.size());
        let grown = System.realloc(ptr, layout, new_size);
        let after = chunk_of(grown, new_size);
        ALLOC_CHUNK_BYTES.fetch_add(after.saturating_sub(before) as u64, Ordering::Relaxed);
        grown
    }
}

// ---------------------------------------------------------------------------------------------
// WHAT THE MEMORY WAS SPENT ON
// ---------------------------------------------------------------------------------------------
//
// One undifferentiated total answers "how much" and never "on what". At four thousand records
// "6.0 allocations per record" is a summary; at a large corpus the same number describes a store
// whose index is flat per record and one whose index is outgrowing the store, and those two want
// opposite fixes. The counters below split the same allocations by the sink they land in.
//
// THE CLASSES WERE MEASURED, NOT CHOSEN. They are the nine sinks a value write was measured to
// land in on this engine, each with a primitive that owns it; the run and the full decomposition
// are in `engine::tests::alloc_class_scale`. Candidates that did not survive the measurement are
// named there too, with the reason, so the set is a finding rather than a taxonomy.
//
// WHERE THE CHARGE SITS. Inside the primitive that owns the sink, never at its call sites. Six
// counters in this crate have been declared and then seen a fraction of their call sites or none
// of them; the two most recent corrections (#1882, #1899) both moved the charge into the callee
// for exactly this reason, and the exploratory pass behind this module hit the same wall from the
// other side -- a scope placed at the single-command call site of `execute_on_shard` read ZERO on
// a batch ingest, because the batch path is a second live caller of the same function.
//
// What placing the charge in the callee does NOT cover is a NEW primitive that allocates into a
// sink without going through the existing one. `every_alloc_class_has_a_production_scope` fails on
// a class nothing enters; nothing can fail on a sink nobody has written yet. The pull request that
// introduced this says so rather than implying the cover is total.

/// What a span of allocation was spent on, in this engine's own terms.
///
/// A BLOCK is what a write stores, a SLAB is the file it lands in, a BUCKET is the set of keys a
/// routing bucket owns, and an OUTCOME is what a write puts aside for its log record -- the words
/// this tree already uses for its own parts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum AllocClass {
    /// The stored value's own bytes: the block-record payload encode, and the copy the in-memory
    /// block holds on the asynchronous arm. The largest class by bytes after the log record.
    BlockBytes,
    /// The copy of those same bytes that the write-ahead record CARRIES, so an ack promises the
    /// block and not only the command that produced it. Separate from `BlockBytes` because a
    /// durability decision put it there and reclaim is what takes it away again.
    CarriedBlock,
    /// Appending that block to a slab, minus the payload itself: the record header, the framing,
    /// the address, and what the block store keeps about where it went.
    SlabAppend,
    /// The per-routing-bucket block index: the bucket node, its block entries, the object-id set,
    /// and the object/element name lookup that resolves a key to its blocks. This is the row a store
    /// whose index is outgrowing its data shows it in.
    BucketIndex,
    /// The dirty-object index: which keys a later storage round has to sweep, under which bucket.
    /// Index BOOKKEEPING rather than index, and it is reported apart from `BucketIndex` because a
    /// sweep that falls behind grows this one and not that one.
    DirtyObjects,
    /// The index outcome a write stages for its log record -- which object, under which kind, and
    /// where its block landed -- and the buffer those outcomes accumulate in.
    StagedOutcome,
    /// Encoding the write-ahead record itself. Few allocations and the most bytes of any class:
    /// the record is built as whole buffers, so counting calls alone reports it as nearly free.
    LogRecord,
    /// The index-log delta a write appends: the items describing the blocks it changed, and the
    /// record they are written in.
    IndexLogDelta,
    /// Invalidating the serving cache's entry for a written key. The largest class by allocation
    /// COUNT and a middling one by bytes, which is the pair of facts either column alone hides.
    CacheInvalidation,
    /// ASKING THE SERVING CACHE FOR AN ANSWER: the lookup itself, inside the three production
    /// primitives that make one. The only class on the READ side, and it was added because the
    /// other nine are all charged inside WRITE primitives, so a serving read reconciled to a
    /// classified share of exactly zero -- every allocation it made landed in the residual and
    /// nothing could say what any of them were for.
    ///
    /// Charged around the cache call and nothing else. The key is built by the caller and the
    /// answer is decoded by it, which is the same boundary `CacheInvalidation` draws around
    /// `invalidate_cache_key`, so the two cache-side classes are measured the same way and can be
    /// read against each other.
    CacheRead,
    /// STAMPING PER-BUCKET LRU RECENCY for the keys a command touched, at the two sites that
    /// do it. The second class on the READ side, and it exists because that stamp was TWO of
    /// the ten allocations #1952 measured on a warm serving read -- a `Vec<String>` built and
    /// cloned into so that a routing bucket could be derived from a key the command already
    /// owned. It now visits borrowed read keys or the owned write-key vector execution already
    /// needs, and this row is what says both paths stay at zero.
    RecencyStamp,
}

const CLASS_COUNT: usize = 11;

impl AllocClass {
    /// Every class, in slot order. `alloc_class_slots_are_dense_and_in_order` holds that.
    pub const ALL: [AllocClass; CLASS_COUNT] = [
        AllocClass::BlockBytes,
        AllocClass::CarriedBlock,
        AllocClass::SlabAppend,
        AllocClass::BucketIndex,
        AllocClass::DirtyObjects,
        AllocClass::StagedOutcome,
        AllocClass::LogRecord,
        AllocClass::IndexLogDelta,
        AllocClass::CacheInvalidation,
        AllocClass::CacheRead,
        AllocClass::RecencyStamp,
    ];

    /// Which counter row this class owns.
    ///
    /// THIS MATCH IS THE COMPILE ERROR. A class added to the enum without a row here does not
    /// build, and neither does one without a `label`. That is the half of "declared but never
    /// incremented" a compiler can catch; the other half -- declared, given a row, and then never
    /// entered by any production code -- is caught by `every_alloc_class_has_a_production_scope`,
    /// which fails by name on a class no production file enters.
    pub(crate) const fn slot(self) -> usize {
        match self {
            AllocClass::BlockBytes => 0,
            AllocClass::CarriedBlock => 1,
            AllocClass::SlabAppend => 2,
            AllocClass::BucketIndex => 3,
            AllocClass::DirtyObjects => 4,
            AllocClass::StagedOutcome => 5,
            AllocClass::LogRecord => 6,
            AllocClass::IndexLogDelta => 7,
            AllocClass::CacheInvalidation => 8,
            AllocClass::CacheRead => 9,
            AllocClass::RecencyStamp => 10,
        }
    }

    /// The name a report prints.
    pub const fn label(self) -> &'static str {
        match self {
            AllocClass::BlockBytes => "block_bytes",
            AllocClass::CarriedBlock => "carried_block",
            AllocClass::SlabAppend => "slab_append",
            AllocClass::BucketIndex => "bucket_index",
            AllocClass::DirtyObjects => "dirty_objects",
            AllocClass::StagedOutcome => "staged_outcome",
            AllocClass::LogRecord => "log_record",
            AllocClass::IndexLogDelta => "index_log_delta",
            AllocClass::CacheInvalidation => "cache_invalidation",
            AllocClass::CacheRead => "cache_read",
            AllocClass::RecencyStamp => "recency_stamp",
        }
    }
}

// A class whose slot is past the end of the table would index out of bounds on its first use.
// Held here so the mismatch is a build failure rather than a panic in whichever test ran first.
const _: () = assert!(AllocClass::ALL.len() == CLASS_COUNT);

struct ClassSlot {
    allocs: AtomicU64,
    alloc_bytes: AtomicU64,
    frees: AtomicU64,
    free_bytes: AtomicU64,
}

impl ClassSlot {
    const fn new() -> Self {
        ClassSlot {
            allocs: AtomicU64::new(0),
            alloc_bytes: AtomicU64::new(0),
            frees: AtomicU64::new(0),
            free_bytes: AtomicU64::new(0),
        }
    }
}

static CLASS_SLOTS: [ClassSlot; CLASS_COUNT] = [
    ClassSlot::new(),
    ClassSlot::new(),
    ClassSlot::new(),
    ClassSlot::new(),
    ClassSlot::new(),
    ClassSlot::new(),
    ClassSlot::new(),
    ClassSlot::new(),
    ClassSlot::new(),
    ClassSlot::new(),
    ClassSlot::new(),
];

/// No class in scope.
///
/// Deliberately NOT a variant of `AllocClass`: unclassified is a residual that the reconciliation
/// measures against an independent total, never a bucket anything can be charged to on purpose.
const UNCLASSIFIED: u8 = u8::MAX;

thread_local! {
    /// The class the running code is inside, or `UNCLASSIFIED`.
    ///
    /// `const`-initialised, and a `Cell<u8>` has no destructor: the allocator reads this on every
    /// allocation, and a thread-local that allocated to initialise itself would recurse through
    /// the allocator that is reading it.
    static CURRENT_CLASS: std::cell::Cell<u8> = const { std::cell::Cell::new(UNCLASSIFIED) };
}

#[inline]
fn charge_class_alloc(size: usize) {
    #[cfg(all(test, feature = "alloc-probe"))]
    charge_current_thread_allocation(size);
    let _ = CURRENT_CLASS.try_with(|cell| {
        let slot = cell.get() as usize;
        if slot < CLASS_COUNT {
            CLASS_SLOTS[slot].allocs.fetch_add(1, Ordering::Relaxed);
            CLASS_SLOTS[slot]
                .alloc_bytes
                .fetch_add(size as u64, Ordering::Relaxed);
        }
    });
}

#[inline]
fn charge_class_free(size: usize) {
    let _ = CURRENT_CLASS.try_with(|cell| {
        let slot = cell.get() as usize;
        if slot < CLASS_COUNT {
            CLASS_SLOTS[slot].frees.fetch_add(1, Ordering::Relaxed);
            CLASS_SLOTS[slot]
                .free_bytes
                .fetch_add(size as u64, Ordering::Relaxed);
        }
    });
}

/// Run `work` with everything it allocates charged to `class`.
///
/// The only way to attribute an allocation, and it is called INSIDE the primitive that owns the
/// sink. Nesting is allowed and the innermost scope wins, which is what lets the carried-block copy
/// be told apart from the slab append it happens inside. Entering the same class twice, nested, is
/// idempotent.
///
/// WITHOUT `alloc-probe` THIS IS `work()` AND NOTHING ELSE -- no atomic, no thread-local, no
/// branch, the closure inlined through. The scopes therefore sit in production code at no cost to
/// a production build, which is the only reason it is acceptable to put them there at all.
#[inline]
pub fn in_class<T>(class: AllocClass, work: impl FnOnce() -> T) -> T {
    #[cfg(feature = "alloc-probe")]
    {
        let _scope = ClassScope::enter(class);
        work()
    }
    #[cfg(not(feature = "alloc-probe"))]
    {
        let _ = class;
        work()
    }
}

#[cfg(feature = "alloc-probe")]
struct ClassScope {
    previous: u8,
}

#[cfg(feature = "alloc-probe")]
impl ClassScope {
    fn enter(class: AllocClass) -> Self {
        let previous = CURRENT_CLASS
            .try_with(|cell| cell.replace(class.slot() as u8))
            .unwrap_or(UNCLASSIFIED);
        ClassScope { previous }
    }
}

#[cfg(feature = "alloc-probe")]
impl Drop for ClassScope {
    /// Restored on unwind as well as on return. A panic inside a scoped primitive that left the
    /// class set would charge the whole rest of that thread's life to it.
    fn drop(&mut self) {
        let _ = CURRENT_CLASS.try_with(|cell| cell.set(self.previous));
    }
}

/// One class's share of what a span allocated.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ClassCounts {
    pub allocs: u64,
    pub alloc_bytes: u64,
    pub frees: u64,
    pub free_bytes: u64,
}

impl ClassCounts {
    /// Allocations made inside this class and not given back inside it.
    ///
    /// READ THIS CAREFULLY. A free is charged to the class in scope WHEN THE FREE HAPPENS, which
    /// is not necessarily the class that allocated the block: the allocator sees a pointer and a
    /// layout, not a history. Inside a narrow synchronous primitive almost everything freed was
    /// allocated there too, so this separates a class that CHURNS memory from one that KEEPS it --
    /// but a block allocated in one class and released in another is charged to the releasing one,
    /// and no assertion in this crate is built on this number alone.
    pub fn outstanding(&self) -> i64 {
        self.allocs as i64 - self.frees as i64
    }

    fn since(&self, earlier: &ClassCounts) -> ClassCounts {
        ClassCounts {
            allocs: self.allocs.saturating_sub(earlier.allocs),
            alloc_bytes: self.alloc_bytes.saturating_sub(earlier.alloc_bytes),
            frees: self.frees.saturating_sub(earlier.frees),
            free_bytes: self.free_bytes.saturating_sub(earlier.free_bytes),
        }
    }

    fn plus(&self, other: &ClassCounts) -> ClassCounts {
        ClassCounts {
            allocs: self.allocs + other.allocs,
            alloc_bytes: self.alloc_bytes + other.alloc_bytes,
            frees: self.frees + other.frees,
            free_bytes: self.free_bytes + other.free_bytes,
        }
    }
}

/// Every class's counters as of one moment.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ClassLedger {
    rows: [ClassCounts; CLASS_COUNT],
}

impl ClassLedger {
    pub fn row(&self, class: AllocClass) -> ClassCounts {
        self.rows[class.slot()]
    }

    /// The rows added up.
    ///
    /// NOT the total for an operation, and never to be used as one: see `ClassifiedCounts`, whose
    /// residual is the difference between this and a counter the rows do not feed.
    pub fn summed(&self) -> ClassCounts {
        self.rows
            .iter()
            .fold(ClassCounts::default(), |acc, row| acc.plus(row))
    }

    /// Two spans' rows added together.
    ///
    /// So a harness can open a span per batch and build the next batch BETWEEN spans: a probe that
    /// assembles its fixture inside the measured window charges the store for it.
    pub fn plus(&self, other: &ClassLedger) -> ClassLedger {
        let mut rows = [ClassCounts::default(); CLASS_COUNT];
        for slot in 0..CLASS_COUNT {
            rows[slot] = self.rows[slot].plus(&other.rows[slot]);
        }
        ClassLedger { rows }
    }

    fn since(&self, earlier: &ClassLedger) -> ClassLedger {
        let mut rows = [ClassCounts::default(); CLASS_COUNT];
        for slot in 0..CLASS_COUNT {
            rows[slot] = self.rows[slot].since(&earlier.rows[slot]);
        }
        ClassLedger { rows }
    }

    /// `class=allocs/bytes` pairs, biggest first, for a one-line report.
    pub fn report_line(&self) -> String {
        let mut rows: Vec<(AllocClass, ClassCounts)> = AllocClass::ALL
            .iter()
            .map(|class| (*class, self.row(*class)))
            .collect();
        rows.sort_by(|left, right| right.1.alloc_bytes.cmp(&left.1.alloc_bytes));
        rows.iter()
            .map(|(class, counts)| {
                format!("{}={}/{}", class.label(), counts.allocs, counts.alloc_bytes)
            })
            .collect::<Vec<_>>()
            .join(" ")
    }
}

/// Every class's counters right now, or `None` when the counting allocator is not installed.
///
/// The `Option` is the whole point. Without `alloc-probe` every row reads zero, and a zero row is
/// indistinguishable from a class that was counted and cost nothing -- which is how an
/// uninstrumented build masquerades as a clean measurement. Handling the `None` is not optional at
/// the call site, because the type will not let it be.
///
/// There is deliberately no metrics emitter over this. A production build does not install the
/// counting allocator, so a periodic reap would publish nine rows of zeros on every scrape -- the
/// exact failure this `Option` exists to prevent, wearing a gauge.
pub fn classified_now() -> Option<ClassLedger> {
    #[cfg(feature = "alloc-probe")]
    {
        let mut rows = [ClassCounts::default(); CLASS_COUNT];
        for slot in 0..CLASS_COUNT {
            rows[slot] = ClassCounts {
                allocs: CLASS_SLOTS[slot].allocs.load(Ordering::Relaxed),
                alloc_bytes: CLASS_SLOTS[slot].alloc_bytes.load(Ordering::Relaxed),
                frees: CLASS_SLOTS[slot].frees.load(Ordering::Relaxed),
                free_bytes: CLASS_SLOTS[slot].free_bytes.load(Ordering::Relaxed),
            };
        }
        Some(ClassLedger { rows })
    }
    #[cfg(not(feature = "alloc-probe"))]
    {
        None
    }
}

/// A span measured BOTH ways at once: the whole-span counter, and the per-class ledger inside it.
///
/// THE RESIDUAL IS A MEASUREMENT, NOT AN IDENTITY. The span total comes from `Probe`, which the
/// class rows do not feed, so the residual can be wrong and can be seen to be wrong. This crate
/// shipped a residual computed from the rows it audited -- in `restore_scale`, where it read zero
/// "by construction" -- and had to correct it. A residual that cannot fail is not a check.
pub struct ClassSpan {
    probe: Probe,
    opened: ClassLedger,
}

impl ClassSpan {
    pub fn open() -> Self {
        ClassSpan {
            probe: Probe::start(),
            opened: classified_now().unwrap_or_default(),
        }
    }

    /// What the span cost, split by class, or `None` when nothing was counting.
    pub fn close(self) -> Option<ClassifiedCounts> {
        let closed = classified_now()?;
        Some(ClassifiedCounts {
            total: self.probe.stop(),
            classes: closed.since(&self.opened),
        })
    }
}

/// What a span cost, with the classes and the independent total side by side.
#[derive(Debug, Clone, Copy)]
pub struct ClassifiedCounts {
    /// The whole span, from the process-wide counter. Nothing below feeds this.
    pub total: AllocCounts,
    /// The same span, split by what the allocations were spent on.
    pub classes: ClassLedger,
}

impl ClassifiedCounts {
    /// Allocations the span made that no class claimed.
    ///
    /// Signed: a negative residual means the rows claim more than the span made, which is what
    /// double counting looks like and is worth failing on rather than clamping away.
    pub fn residual_allocs(&self) -> i64 {
        self.total.allocs as i64 - self.classes.summed().allocs as i64
    }

    pub fn residual_bytes(&self) -> i64 {
        self.total.alloc_bytes as i64 - self.classes.summed().alloc_bytes as i64
    }

    /// The share of the span's allocated bytes that landed in a named class.
    pub fn classified_byte_share(&self) -> f64 {
        if self.total.alloc_bytes == 0 {
            return 0.0;
        }
        self.classes.summed().alloc_bytes as f64 / self.total.alloc_bytes as f64
    }

    /// The share of the span's allocation CALLS that landed in a named class.
    pub fn classified_call_share(&self) -> f64 {
        if self.total.allocs == 0 {
            return 0.0;
        }
        self.classes.summed().allocs as f64 / self.total.allocs as f64
    }

    /// Two spans added together, rows and independent total alike.
    ///
    /// The total is summed from the same `Probe` readings it always was, so a sum of spans keeps
    /// the property the residual depends on: the total still does not come from the rows.
    pub fn plus(&self, other: &ClassifiedCounts) -> ClassifiedCounts {
        ClassifiedCounts {
            total: AllocCounts {
                allocs: self.total.allocs + other.total.allocs,
                alloc_bytes: self.total.alloc_bytes + other.total.alloc_bytes,
                chunk_bytes: self.total.chunk_bytes + other.total.chunk_bytes,
                frees: self.total.frees + other.total.frees,
                free_bytes: self.total.free_bytes + other.total.free_bytes,
            },
            classes: self.classes.plus(&other.classes),
        }
    }
}


/// What happened between `Probe::start()` and `Probe::stop()`.
#[derive(Debug, Clone, Copy, Default)]
pub struct AllocCounts {
    pub allocs: u64,
    pub alloc_bytes: u64,
    /// What the allocator set aside for `alloc_bytes` of request. Never smaller, and the
    /// difference is what an out-of-line shape pays that an inline one does not.
    pub chunk_bytes: u64,
    pub frees: u64,
    pub free_bytes: u64,
}

impl AllocCounts {
    /// Allocations that were still outstanding when the probe stopped.
    ///
    /// This is a difference of counts, not a live-heap measurement: a path that frees everything it
    /// takes reports zero here while still having done the work, which is why `allocs` is reported
    /// alongside and is usually the number that matters for latency.
    pub fn outstanding(&self) -> i64 {
        self.allocs as i64 - self.frees as i64
    }

    pub fn per(&self, n: usize) -> f64 {
        if n == 0 {
            0.0
        } else {
            self.allocs as f64 / n as f64
        }
    }
}

/// The allocation counters, or `None` when the counting allocator is not installed.
///
/// `Probe` and the statics behind it are for a `#[test]` that is itself gated on `alloc-probe`,
/// and `every_counting_allocator_probe_is_gated_on_the_feature_that_installs_it` enforces exactly
/// that -- because a test reading them without the feature measures a process where they never
/// move and reports a table of zeros.
///
/// A probe that lives at a PRODUCTION call site and is read by tests on both sides of the feature
/// cannot take that shape: it has no enclosing `#[test]` to gate. What it needs instead is to be
/// able to tell "this span allocated nothing" from "nothing was counting", and reading the
/// statics directly cannot -- both answer zero. This says which, so the caller can record it
/// alongside its numbers and a reader is never shown a zero that means the opposite.
/// A feature-enabled binary still has no library test allocator and returns `None`.
///
/// `restore_phase_probe` in `engine/engine_lifecycle.rs` is the caller this exists for.
pub fn counted_now() -> Option<(u64, u64)> {
    #[cfg(all(test, feature = "alloc-probe"))]
    {
        Some((
            ALLOC_CALLS.load(Ordering::Relaxed),
            ALLOC_BYTES.load(Ordering::Relaxed),
        ))
    }
    #[cfg(not(all(test, feature = "alloc-probe")))]
    {
        None
    }
}

#[cfg(all(test, feature = "alloc-probe"))]
mod counted_presence_tests {
    #[test]
    fn installed_test_allocator_reports_real_requested_allocations() {
        let before = super::counted_now().expect("the library test allocator is installed");
        let mut bytes = vec![7u8; 8193];
        std::hint::black_box(&mut bytes);
        let after = super::counted_now().unwrap();
        assert!(after.0 > before.0);
        assert!(after.1 >= before.1 + 8193);
    }
}

/// Span counter. Single-threaded use only: the counters are process-global, so a probe running
/// while another thread allocates attributes that thread's work to this span.
pub struct Probe {
    allocs: u64,
    alloc_bytes: u64,
    chunk_bytes: u64,
    frees: u64,
    free_bytes: u64,
}

#[cfg(all(test, feature = "alloc-probe"))]
thread_local! {
    static THREAD_ALLOCATIONS: std::cell::Cell<(u64, u64)> = const { std::cell::Cell::new((0, 0)) };
}

#[cfg(all(test, feature = "alloc-probe"))]
#[inline]
fn charge_current_thread_allocation(size: usize) {
    let _ = THREAD_ALLOCATIONS.try_with(|counts| {
        let (calls, bytes) = counts.get();
        counts.set((calls.wrapping_add(1), bytes.wrapping_add(size as u64)));
    });
}

/// Allocation calls and requested bytes on this thread, for synchronous test operations.
/// Global counters remain unchanged and still include other threads' work.
#[cfg(all(test, feature = "alloc-probe"))]
pub(crate) struct ThreadAllocationProbe {
    before: (u64, u64),
    _thread_affine: std::marker::PhantomData<std::rc::Rc<()>>,
}

#[cfg(all(test, feature = "alloc-probe"))]
impl ThreadAllocationProbe {
    pub(crate) fn start() -> Self {
        Self {
            before: THREAD_ALLOCATIONS.with(std::cell::Cell::get),
            _thread_affine: std::marker::PhantomData,
        }
    }

    pub(crate) fn stop(&self) -> u64 {
        self.stop_with_bytes().0
    }

    pub(crate) fn stop_with_bytes(&self) -> (u64, u64) {
        let (calls, bytes) = THREAD_ALLOCATIONS.with(std::cell::Cell::get);
        (calls.wrapping_sub(self.before.0), bytes.wrapping_sub(self.before.1))
    }
}

#[cfg(all(test, feature = "alloc-probe"))]
mod thread_allocation_tests {
    use super::ThreadAllocationProbe;

    #[test]
    fn a_thread_probe_counts_real_allocations_and_nested_scopes() {
        const PLANTED: u64 = 64;
        let outer = ThreadAllocationProbe::start();
        let inner = ThreadAllocationProbe::start();
        for _ in 0..PLANTED {
            drop(std::hint::black_box(vec![0x5au8; 128]));
        }
        let (inner_calls, inner_bytes) = inner.stop_with_bytes();
        let outer_calls = outer.stop();
        assert_eq!(inner_calls, PLANTED);
        assert_eq!(inner_bytes, PLANTED * 128);
        assert_eq!(outer_calls, PLANTED);
        let empty = ThreadAllocationProbe::start();
        assert_eq!(empty.stop(), 0);
    }

    #[test]
    fn a_thread_probe_counts_alloc_alloc_zeroed_and_realloc() {
        use std::alloc::{alloc, alloc_zeroed, dealloc, handle_alloc_error, realloc, Layout};

        let small = Layout::from_size_align(64, 8).unwrap();
        let large = Layout::from_size_align(128, 8).unwrap();
        let probe = ThreadAllocationProbe::start();
        // All pointers below originate from the global allocator and keep the
        // original alignment on growth. The old pointer is not used after realloc.
        let (zeroed, grown) = unsafe {
            let first = std::hint::black_box(alloc(small));
            if first.is_null() {
                handle_alloc_error(small);
            }
            first.write_bytes(0x5a, small.size());
            let zeroed = std::hint::black_box(alloc_zeroed(small));
            if zeroed.is_null() {
                dealloc(first, small);
                handle_alloc_error(small);
            }
            let grown = std::hint::black_box(realloc(first, small, large.size()));
            if grown.is_null() {
                dealloc(first, small);
                dealloc(zeroed, small);
                handle_alloc_error(large);
            }
            (zeroed, grown)
        };
        let calls = probe.stop();
        let (was_zeroed, preserved) = unsafe {
            let was_zeroed = std::slice::from_raw_parts(zeroed, small.size()).iter().all(|b| *b == 0);
            let preserved = std::slice::from_raw_parts(grown, small.size()).iter().all(|b| *b == 0x5a);
            dealloc(zeroed, small);
            dealloc(grown, large);
            (was_zeroed, preserved)
        };
        assert_eq!(calls, 3, "alloc, alloc_zeroed and realloc must each be charged once");
        assert!(was_zeroed);
        assert!(preserved);
    }
}

impl Probe {
    pub fn start() -> Self {
        Probe {
            allocs: ALLOC_CALLS.load(Ordering::Relaxed),
            alloc_bytes: ALLOC_BYTES.load(Ordering::Relaxed),
            chunk_bytes: ALLOC_CHUNK_BYTES.load(Ordering::Relaxed),
            frees: FREE_CALLS.load(Ordering::Relaxed),
            free_bytes: FREE_BYTES.load(Ordering::Relaxed),
        }
    }

    pub fn stop(&self) -> AllocCounts {
        AllocCounts {
            allocs: ALLOC_CALLS.load(Ordering::Relaxed).saturating_sub(self.allocs),
            alloc_bytes: ALLOC_BYTES
                .load(Ordering::Relaxed)
                .saturating_sub(self.alloc_bytes),
            chunk_bytes: ALLOC_CHUNK_BYTES
                .load(Ordering::Relaxed)
                .saturating_sub(self.chunk_bytes),
            frees: FREE_CALLS.load(Ordering::Relaxed).saturating_sub(self.frees),
            free_bytes: FREE_BYTES
                .load(Ordering::Relaxed)
                .saturating_sub(self.free_bytes),
        }
    }
}

/// A fixed two-buffer-per-item control, independent of storage reader optimizations.
#[cfg(all(test, feature = "alloc-probe"))]
pub(crate) fn owned_buffer_control_allocations(operations: usize, items: usize) -> f64 {
    assert!(operations > 0);
    let probe = Probe::start();
    for _ in 0..operations {
        for _ in 0..items {
            let decoded = std::hint::black_box(vec![0u8; 8]);
            let copied = std::hint::black_box(decoded.clone());
            std::hint::black_box((&decoded, &copied));
        }
    }
    probe.stop().allocs as f64 / operations as f64
}

// These assert the counters MOVE, which they only do when this module is actually installed as the
// global allocator -- and it is installed only under the `alloc-probe` feature. Without that gate
// they fail in every ordinary `cargo test`, asserting a property the build deliberately does not
// have.
#[cfg(all(test, feature = "alloc-probe"))]
mod tests {
    use super::*;

    /// THE CHUNK COUNTER READS MORE THAN THE REQUEST COUNTER, BY THE AMOUNT THE ALLOCATOR ROUNDS.
    ///
    /// A counter that reported the request back would be indistinguishable from `ALLOC_BYTES` and
    /// would silently flatter every out-of-line shape it was ever pointed at. So a size is planted
    /// whose chunk is KNOWN and different from its request -- 100 bytes, which glibc serves from a
    /// 112-byte chunk -- and the difference is recovered exactly.
    ///
    /// THIS IS ALSO THE NEGATIVE CONTROL ON THE PLATFORM FALLBACK. Where `chunk_of` cannot ask the
    /// allocator it charges the request unchanged, and this test FAILS in that case rather than
    /// passing quietly with a chunk column that is a copy of the request column.
    #[test]
    fn the_chunk_counter_reads_more_than_the_request_counter_for_a_planted_odd_size() {
        const REQUEST: usize = 100;
        const PLANTED: usize = 64;
        let expected_chunk = documented_glibc_chunk(REQUEST);
        assert_ne!(
            REQUEST, expected_chunk,
            "the planted size must be one the allocator rounds, or this control cannot tell a \
             chunk reading from a request reading"
        );

        let probe = Probe::start();
        let mut held: Vec<Vec<u8>> = Vec::with_capacity(PLANTED);
        for _ in 0..PLANTED {
            held.push(vec![0xA5u8; REQUEST]);
        }
        let counts = probe.stop();
        std::hint::black_box(&held);

        // `Vec::with_capacity` above is itself one allocation inside the span, so the planted
        // requests are recovered as a FLOOR and the DIFFERENCE is what is asserted exactly.
        let over = counts.chunk_bytes as i64 - counts.alloc_bytes as i64;
        println!(
            "planted {PLANTED} x {REQUEST} B: request {} B, chunk {} B, over {over} B",
            counts.alloc_bytes, counts.chunk_bytes
        );
        assert!(
            counts.chunk_bytes > counts.alloc_bytes,
            "the chunk counter read {} B against the request counter's {} B; on a platform where \
             the chunk cannot be read back this column degrades to the request column, and a \
             comparison of an inline shape against an out-of-line one would then under-charge the \
             out-of-line side by exactly the rounding this test exists to see",
            counts.chunk_bytes,
            counts.alloc_bytes
        );
        assert!(
            over >= (PLANTED * (expected_chunk - REQUEST)) as i64,
            "{PLANTED} planted {REQUEST}-byte requests are rounded to {expected_chunk} bytes each, \
             so the chunk column owes at least {} B more than the request column and reported \
             {over} B",
            PLANTED * (expected_chunk - REQUEST)
        );
    }

    /// A GROWING VECTOR IS CHARGED WHAT ITS REGROWS ACTUALLY SET ASIDE.
    ///
    /// `realloc` is the arm of this counter that is easiest to leave uncharged and hardest to
    /// notice: a path that grows one buffer repeatedly takes almost no `alloc` calls, so a chunk
    /// column that only charged `alloc` would look right on every test that does not push in a
    /// loop. Dropping the realloc charge was planted as a mutant and SURVIVED, which is why this
    /// exists.
    ///
    /// THE SPAN IS DELIBERATELY LARGE. These counters are process-global, so a parallel run's
    /// other tests land in the reading; growing to roughly a megabyte means an uncharged realloc
    /// arm cannot be masked without tens of thousands of foreign allocations inside the same
    /// span, which no test in this binary does.
    #[test]
    fn the_chunk_counter_charges_a_growing_vector_and_not_only_its_first_allocation() {
        const PUSHES: u64 = 1 << 17; // ~1 MiB of u64

        let probe = Probe::start();
        let mut growing: Vec<u64> = Vec::new();
        for i in 0..PUSHES {
            growing.push(i);
        }
        let counts = probe.stop();
        std::hint::black_box(&growing);

        println!(
            "grew a vector to {} B: request {} B, chunk {} B over {} alloc call(s)",
            PUSHES * 8,
            counts.alloc_bytes,
            counts.chunk_bytes,
            counts.allocs
        );
        assert!(
            counts.alloc_bytes >= PUSHES * 8,
            "the request column charged {} B for {} B of pushes; the span did not capture the \
             growth at all",
            counts.alloc_bytes,
            PUSHES * 8
        );
        assert!(
            counts.chunk_bytes >= counts.alloc_bytes,
            "the chunk column charged {} B against the request column's {} B. A chunk is never \
             smaller than its request, so a chunk column that falls BEHIND the request column has \
             an arm it is not charging -- and `realloc` is the arm a push storm goes through",
            counts.chunk_bytes,
            counts.alloc_bytes
        );
    }

    /// THE READING AGREES WITH THE DOCUMENTED RULE AS A FLOOR, NOT AS AN EQUALITY.
    ///
    /// `chunk_of` asks the allocator and `documented_glibc_chunk` states the rule. Neither is
    /// evidence for the other on its own, so they are compared here over sizes that land either
    /// side of the floor and either side of a rounding step. A target whose allocator sizes
    /// differently fails this rather than quietly reporting numbers from a different rule.
    ///
    /// THIS USED TO ASSERT EQUALITY, AND EQUALITY IS NOT A PROPERTY OF THE ALLOCATOR. glibc serves
    /// a request from a free chunk that is BIG ENOUGH, not from one that is exactly the rule's
    /// size: when a larger chunk is on the relevant bin it is handed over whole, and
    /// `malloc_usable_size` then reports that larger chunk. So the reading for one request size
    /// depends on the allocation history of the whole process, and the equality held here only
    /// because of what this binary happened to have allocated first. It stopped holding when an
    /// unrelated change shifted that history: a 104-byte request read back 128 where the rule says
    /// 112, deterministically, in a run of this module alone -- and the same size read 112 when the
    /// test ran by itself.
    ///
    /// SO WHAT IS ASSERTED IS WHAT IS INVARIANT. The rule is a FLOOR (a chunk is never smaller
    /// than header-plus-rounding), the reading is a multiple of sixteen, and -- the discriminating
    /// property, and the one the equality was really standing in for -- a request above the floor
    /// reads back STRICTLY MORE than it asked for. That last one is what fails on a target where
    /// `chunk_of` degrades to handing the request straight back, which is the case this test
    /// exists to catch; an equality against a formula caught it only by accident.
    #[test]
    fn the_chunk_counter_agrees_with_the_documented_glibc_chunk_rule() {
        // 1 and 24 are under the 32-byte floor; 25 is the first size above it; 104/112 straddle a
        // rounding step; 112 is the width the tagged bucket payload would ask for.
        // READ FROM THE POINTER, NOT FROM THE SPAN. The span counters are process-global, so a
        // test asserting an exact figure over them fails whenever any other test in the binary
        // allocates at the same moment -- a flake that says nothing about the property. The rule
        // check does not need a span: it needs one pointer and the chunk behind it, which is
        // exactly what `chunk_of` reads.
        for request in [1usize, 24, 25, 40, 104, 112, 120, 1000] {
            let held = vec![0u8; request];
            let read = chunk_of(held.as_ptr() as *mut u8, request);
            let rule = documented_glibc_chunk(request);
            println!("  request {request:>5} B  ->  read {read:>5} B chunk, rule says {rule:>5} B");
            assert!(
                read >= rule,
                "a {request}-byte request read back a {read} B chunk, BELOW the documented rule's \
                 {rule} B. A chunk owes its request a header word and a rounding, so a reading \
                 under the rule is not a chunk reading at all"
            );
            assert_eq!(
                read % 16,
                0,
                "a {request}-byte request read back a {read} B chunk, which is not a multiple of \
                 sixteen; glibc sizes every chunk in sixteens"
            );
            assert!(
                read > request,
                "a {request}-byte request read back a chunk of exactly {read} B. A chunk is \
                 strictly wider than its request -- it carries a header word -- so this is the \
                 degraded path handing the request straight back, and every chunk figure this \
                 module reports would be a request figure wearing its name"
            );
            std::hint::black_box(&held);
        }
    }

    #[test]
    fn the_probe_counts_an_allocation_it_can_see() {
        // A probe that reports zero for a known allocation is worse than no probe: it reads as
        // "this path does not allocate". Prove it moves on something unmistakable before trusting
        // it on something subtle.
        let probe = Probe::start();
        let v: Vec<u8> = Vec::with_capacity(4096);
        let counts = probe.stop();
        assert!(
            counts.allocs >= 1,
            "a 4 KB Vec must register at least one allocation, saw {}",
            counts.allocs
        );
        assert!(
            counts.alloc_bytes >= 4096,
            "expected at least the 4096 bytes asked for, saw {}",
            counts.alloc_bytes
        );
        drop(v);
    }

    #[test]
    fn a_span_that_frees_what_it_takes_still_reports_the_work() {
        let probe = Probe::start();
        for _ in 0..64 {
            let v: Vec<u8> = Vec::with_capacity(1024);
            drop(v);
        }
        let counts = probe.stop();
        assert!(
            counts.allocs >= 64,
            "64 allocate/free pairs must count as 64 allocations, saw {}",
            counts.allocs
        );
        // Outstanding nets out; the work does not. This is the distinction the whole probe exists
        // for, so it is asserted rather than left as a comment.
        assert!(
            counts.outstanding().abs() <= 8,
            "everything taken was given back, so outstanding should be near zero, saw {}",
            counts.outstanding()
        );
    }
}
// The counting allocator is installed only under `alloc-probe`, so a test that reads these counters
// without that feature measures a process where they never move. Twenty-eight such tests carried
// `#[cfg(feature = "alloc-probe")]` and thirty-one did not: the thirty-one compiled into every
// build, appeared in `--ignored --list`, and twenty-nine of them aborted on their first line with
// "the counting allocator is not installed". The other two printed a table of zeros instead, which
// is the same defect with the alarm taken out. Running the ignored set on a default build therefore
// produced failures that meant nothing, which teaches everyone to discount that run.
//
// Same class of probe, so: same gate. This asserts it stays that way.
#[cfg(test)]
mod counting_allocator_gate {
    use std::path::Path;

    const GATE: &str = "#[cfg(feature = \"alloc-probe\")]";
    // Every spelling of a probe read. The first seven are path-qualified; the last two are how
    // the same read looks in a file that imported the type (`use crate::alloc_probe::Probe;`),
    // which is the common form -- `Probe::start` appears about 440 times in `src/` and only
    // about 270 of those are qualified. A list of the qualified spellings alone left roughly
    // 190 reads unexamined while the guard's own floor of 60 passed comfortably, which is the
    // shape of a check that reports success over a fraction of its subject.
    const MARKERS: [&str; 9] = [
        "alloc_probe::Probe::start",
        "alloc_probe::ALLOC_CALLS",
        "alloc_probe::ALLOC_BYTES",
        "alloc_probe::ALLOC_CHUNK_BYTES",
        "alloc_probe::FREE_CALLS",
        "alloc_probe::FREE_BYTES",
        "alloc_probe::AllocCounts",
        "ThreadAllocationProbe::start",
        "Probe::start()",
    ];

    /// Every test that reads the counting allocator carries the feature gate that installs it.
    #[test]
    fn every_counting_allocator_probe_is_gated_on_the_feature_that_installs_it() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");

        // A whole file can be gated where it is DECLARED, and for a measurement harness that is
        // the natural place: `#[cfg(feature = "alloc-probe")] #[path = "tests/x.rs"] mod x;`
        // gates every function in `x.rs` at once, and nothing inside that file carries an
        // attribute of its own. The in-file checks below cannot see it -- the gate is in a
        // DIFFERENT file -- so collect those declarations up front.
        //
        // Without this the guard demands a second, redundant gate on every probe-reading function
        // of an already-gated file, and the transitive closure of THAT runs through every helper
        // the file has: nine attributes on one measurement file, to protect one `#[ignore]`d test
        // that the module gate already covered. Worse, it reports those files as violations, so
        // the output argues for work that is already done. Four such files exist in this crate and
        // one of them was gated at its declaration before this guard was written.
        let mut gated_declarations: Vec<String> = Vec::new();
        {
            let mut pending = vec![root.clone()];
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
                    if !text.contains("#[path = \"") {
                        continue;
                    }
                    let lines: Vec<&str> = text.lines().collect();
                    for (index, line) in lines.iter().enumerate() {
                        let trimmed = line.trim();
                        if !trimmed.starts_with("#[path = \"") {
                            continue;
                        }
                        // The gate and the path attribute sit in one contiguous attribute block,
                        // in either order, so read the whole run rather than only the line above.
                        let attribute_region = |line: &str| {
                            let line = line.trim();
                            !line.is_empty()
                                && !line.starts_with("//")
                                && !line.ends_with('{')
                                && !line.ends_with('}')
                                && !line.ends_with(';')
                        };
                        let mut top = index;
                        while top > 0 && attribute_region(lines[top - 1]) {
                            top -= 1;
                        }
                        let mut bottom = index;
                        while bottom + 1 < lines.len() && attribute_region(lines[bottom + 1]) {
                            bottom += 1;
                        }
                        if !lines[top..=bottom].iter().any(|line| line.trim() == GATE) {
                            continue;
                        }
                        if let Some(declared) = trimmed
                            .strip_prefix("#[path = \"")
                            .and_then(|rest| rest.split('"').next())
                        {
                            gated_declarations.push(declared.to_string());
                        }
                    }
                }
            }
        }
        let mut pending = vec![root];
        let mut files_read = 0_usize;
        let mut excised = 0_usize;
        let mut probe_tests = 0_usize;
        let mut reads_examined = 0_usize;
        let mut reads_gated_at_the_read = 0_usize;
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
                // This file holds the marker strings themselves, so it is taken out of its own
                // haystack -- and the removal is asserted below. If this module is ever moved,
                // the scan reads its own literals, finds them under an ungated `#[test]`, and
                // FAILS. A guard that stops excluding itself should get louder, not quieter.
                if entry_path.file_name().and_then(|n| n.to_str()) == Some("alloc_probe.rs") {
                    excised += 1;
                    continue;
                }
                let Ok(text) = std::fs::read_to_string(&entry_path) else {
                    continue;
                };
                files_read += 1;
                // Matched as a SUFFIX of this file's path, not by file name alone: two
                // `tests/` directories can hold the same name, and keeping the directory in the
                // comparison is what makes the match mean this file and not another.
                let declared_gate = {
                    let as_posix = entry_path.to_string_lossy().replace('\\', "/");
                    gated_declarations
                        .iter()
                        .any(|declared| as_posix.ends_with(declared.as_str()))
                };
                let lines: Vec<&str> = text.lines().collect();
                // A whole file can be gated by an INNER attribute at its top:
                // `#![cfg(feature = "alloc-probe")]` applies to the item that CONTAINS it, which
                // for a file-module is every line in the file. One file in this crate is gated
                // that way, and the guard reported a helper inside it as ungated. Inner attributes
                // must precede every item, so the leading run of blank, comment and `#![` lines is
                // the whole of where one can be.
                let file_gate = lines
                    .iter()
                    .take_while(|line| {
                        let line = line.trim();
                        line.is_empty() || line.starts_with("//") || line.starts_with("#![")
                    })
                    .any(|line| {
                        let line = line.trim();
                        line == "#![cfg(feature = \"alloc-probe\")]"
                            || line == "#![cfg(all(test, feature = \"alloc-probe\"))]"
                    });
                let mut anchors_seen: Vec<usize> = Vec::new();
                for (index, line) in lines.iter().enumerate() {
                    if !MARKERS.iter().any(|marker| line.contains(marker)) {
                        continue;
                    }
                    reads_examined += 1;
                    // THE READ ITSELF may carry the gate, on its own statement or on a block
                    // that encloses it, and then the enclosing function needs none. Both forms are
                    // in this crate and both were reported as violations:
                    //
                    //   #[cfg(feature = "alloc-probe")]        #[cfg(feature = "alloc-probe")]
                    //   let probe = Probe::start();            {
                    //                                              let probe = Probe::start();
                    //                                              ..
                    //                                          }
                    //
                    // Four `#[ignore]`d profiling tests use the first and one REAL correctness test
                    // uses the second -- `a_single_carrier_binding_matches_the_full_address_inventory`
                    // asserts binding behaviour over 25 probe-free lines and confines its one probe
                    // read to a gated block. Gating that function, as this guard asked, would have
                    // taken a live correctness test out of every ordinary build to no purpose.
                    //
                    // Skipped per READ rather than folded into the per-function verdict below: a
                    // function may hold a gated read and an ungated one, and the deduplication by
                    // owning function would otherwise let the first hide the second.
                    let depth_of = |line: &str| line.len() - line.trim_start().len();
                    let read_depth = depth_of(lines[index]);
                    let statement_gate = {
                        let mut above = index;
                        while above > 0 && {
                            let line = lines[above - 1].trim();
                            !line.is_empty()
                                && !line.starts_with("//")
                                && !line.ends_with('{')
                                && !line.ends_with('}')
                                && !line.ends_with(';')
                        } {
                            above -= 1;
                        }
                        lines[above..index].iter().any(|line| line.trim() == GATE)
                    };
                    // An enclosing gated block: a gate indented LESS than the read, with the block
                    // it opens still unclosed where the read sits. The close is recognised as a
                    // line that is exactly `}` at the gate's own indentation -- no brace counting,
                    // so a `{` inside a string literal cannot drift it.
                    let block_gate = {
                        let mut found = false;
                        let mut cursor = index as isize - 1;
                        while cursor >= 0 {
                            let line = lines[cursor as usize];
                            let trimmed = line.trim();
                            let line_depth = depth_of(line);
                            if trimmed.starts_with("fn ") && line_depth < read_depth {
                                break;
                            }
                            if trimmed == GATE && line_depth < read_depth {
                                let closed = lines[cursor as usize..index].iter().any(|candidate| {
                                    candidate.trim() == "}" && depth_of(candidate) == line_depth
                                });
                                if !closed {
                                    found = true;
                                }
                                break;
                            }
                            cursor -= 1;
                        }
                        found
                    };
                    if file_gate || statement_gate || block_gate {
                        reads_gated_at_the_read += 1;
                        continue;
                    }
                    // Walk BACK to the function that CONTAINS this read. Deliberately not brace
                    // counting: a `{` inside a string literal drifts a depth counter, and this
                    // crate writes plenty of them. A first pass at this guard did count braces,
                    // saw 23 of the 82 probe tests, and named two functions that do not touch the
                    // probe at all.
                    //
                    // This used to walk to the nearest `#[test]` instead, which is a DIFFERENT
                    // line. A read inside a measurement helper has no `#[test]` of its own, so
                    // that walk ran past the helper and stopped at whichever test happened to
                    // precede it -- reporting an unrelated, innocent test and sending anyone who
                    // acted on the output to the wrong function. It also called a helper that
                    // carries the gate itself a read "outside any test". Both were observed.
                    // Indentation decides which `fn` OWNS the read, because this crate defines
                    // test doubles INSIDE the test that uses them: a nested `fn write_vectored`
                    // sits deeper than the probe read in the test body, so "nearest `fn` above"
                    // picks the double and not the test. Two `http.rs` doubles were reported that
                    // way, and gating them would have compiled cleanly while silently replacing
                    // the double's counting override with the trait's default -- breaking two
                    // ungated tests that assert on its counter. A `fn` that owns this line is
                    // indented LESS than the line; nothing here counts braces.
                    let depth = |line: &str| line.len() - line.trim_start().len();
                    let own_depth = depth(lines[index]);
                    let mut anchor = index as isize;
                    while anchor >= 0 {
                        let candidate = lines[anchor as usize];
                        let trimmed = candidate.trim_start();
                        let is_fn = trimmed.starts_with("fn ")
                            || trimmed.starts_with("pub fn ")
                            || trimmed.starts_with("async fn ")
                            || (trimmed.starts_with("pub(") && trimmed.contains(" fn "));
                        if is_fn && depth(candidate) < own_depth {
                            break;
                        }
                        anchor -= 1;
                    }
                    if anchor < 0 {
                        violations.push(format!(
                            "{}:{}: the counting allocator is read outside any function",
                            entry_path.display(),
                            index + 1
                        ));
                        continue;
                    }
                    let anchor = anchor as usize;
                    if anchors_seen.contains(&anchor) {
                        continue;
                    }
                    anchors_seen.push(anchor);
                    probe_tests += 1;
                    // The attribute block above the function, found by what ENDS it rather than
                    // by what each line starts with. An attribute may span lines -- this crate
                    // writes `#[ignore = "..a long reason.. \\` with the reason continuing on the
                    // next line -- and a continuation line does not start with `#[`. A walk that
                    // advanced only on `#[` stopped at the continuation and never saw the gate
                    // above it, so every test whose `#[ignore]` reason wraps was reported ungated.
                    // Fifteen were, and fifteen second, identical `#[cfg]` attributes were added on
                    // the strength of it; duplicate `cfg`s are legal and simply AND together, so
                    // both configurations compiled green and nothing objected.
                    //
                    // What cannot be part of an attribute block: a blank line, a comment or doc
                    // comment, and the end of the previous item (`{`, `}` or `;`). Everything
                    // between those and the function is this function's attributes.
                    let attribute_region = |line: &str| {
                        let line = line.trim();
                        !line.is_empty()
                            && !line.starts_with("//")
                            && !line.ends_with('{')
                            && !line.ends_with('}')
                            && !line.ends_with(';')
                    };
                    let mut top = anchor;
                    while top > 0 && attribute_region(lines[top - 1]) {
                        top -= 1;
                    }
                    let bottom = anchor;
                    // A gate on an ENCLOSING function covers this one. This crate defines its
                    // measurement helpers inside the test that uses them -- `fn run`, `fn measure`,
                    // `fn arm`, `fn per_op` -- and `#[cfg]` on the outer `#[test] fn` removes the
                    // whole body, nested definitions included. Reporting the inner helper asks for
                    // a second gate that changes nothing, and fourteen of twenty-two reports were
                    // exactly that.
                    //
                    // Bounded at depth 0 and at the nearest `mod` header: an unbounded outward walk
                    // crossed a module boundary and attributed a helper to an unrelated function
                    // 400 lines above it, which is the same mis-attribution this guard has now made
                    // four different ways.
                    let gated_by_enclosing_fn = {
                        let mut covered = false;
                        let mut inner = depth(lines[anchor]);
                        let mut cursor = anchor as isize - 1;
                        while cursor >= 0 && inner > 0 {
                            let candidate = lines[cursor as usize];
                            let trimmed = candidate.trim_start();
                            let candidate_depth = depth(candidate);
                            if (trimmed.starts_with("mod ") || trimmed.starts_with("pub mod "))
                                && candidate_depth < inner
                            {
                                break;
                            }
                            let is_fn = trimmed.starts_with("fn ")
                                || trimmed.starts_with("pub fn ")
                                || trimmed.starts_with("async fn ")
                                || (trimmed.starts_with("pub(") && trimmed.contains(" fn "));
                            if is_fn && candidate_depth < inner {
                                let mut above = cursor as usize;
                                while above > 0 && attribute_region(lines[above - 1]) {
                                    above -= 1;
                                }
                                if lines[above..cursor as usize]
                                    .iter()
                                    .any(|line| line.trim() == GATE)
                                {
                                    covered = true;
                                    break;
                                }
                                inner = candidate_depth;
                            }
                            cursor -= 1;
                        }
                        covered
                    };
                    // The gate counts whether it sits on the function or on a module that
                    // encloses it: `#[cfg(feature = "alloc-probe")] mod probe { .. }` gates every
                    // test inside it, and those tests carry no attribute of their own.
                    let gated_by_module = {
                        let mut header = anchor as isize - 1;
                        while header >= 0 {
                            let line = lines[header as usize].trim_start();
                            if line.starts_with("mod ") || line.starts_with("pub mod ") {
                                break;
                            }
                            header -= 1;
                        }
                        header >= 0 && {
                            let header = header as usize;
                            let mut above = header;
                            while above > 0 && attribute_region(lines[above - 1]) {
                                above -= 1;
                            }
                            lines[above..=header].iter().any(|line| {
                                let line = line.trim();
                                line == GATE
                                    || line == "#[cfg(all(test, feature = \"alloc-probe\"))]"
                            })
                        }
                    };
                    if !declared_gate
                        && !gated_by_module
                        && !gated_by_enclosing_fn
                        && !lines[top..=bottom].iter().any(|line| line.trim() == GATE)
                    {
                        violations.push(format!(
                            "{}:{}: reads the counting allocator and is not gated on \
                             `alloc-probe`, so it compiles into every build and measures a \
                             process where the counters never move",
                            entry_path.display(),
                            anchor + 1
                        ));
                    }
                }
            }
        }

        // Denominators first. Every assertion below is about a set, and a set that came back empty
        // satisfies all of them.
        assert!(
            files_read > 100,
            "the source walk found {files_read} files; this guard would pass over nothing"
        );
        assert_eq!(
            1, excised,
            "expected to take exactly one file out of the scan (this one); took {excised}"
        );
        assert!(
            reads_examined >= 200,
            "found only {reads_examined} counting-allocator reads across {files_read} files; there \
             were 277 when the marker list was completed, so the scan has broken rather than the \
             reads having gone away. `probe_tests` is NOT the figure to floor here: it counts only \
             the reads that reached the per-function check, so every new way of recognising an \
             already-gated read lowers it without anything having gone missing."
        );
        // Printed so a PASS states its own denominator. Three times tonight a check here reported
        // success over a fraction of its subject, and in each case the number that would have given
        // it away was computed and then thrown away. `--nocapture` shows it.
        println!(
            "  {reads_examined} counting-allocator reads across {files_read} files: \
             {reads_gated_at_the_read} gated on the read itself (statement, block or file), \
             {probe_tests} resolved to an owning function, \
             {} files gated at their declaration",
            gated_declarations.len()
        );
        assert!(
            violations.is_empty(),
            "{} of {probe_tests} counting-allocator tests are not gated on the feature that \
             installs the allocator:\n{}",
            violations.len(),
            violations.join("\n")
        );
    }
}
