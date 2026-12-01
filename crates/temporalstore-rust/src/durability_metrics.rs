// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Counts durability barriers by the call site that takes them.
//!
//! A write's latency is roughly `barriers x fsync`, so a total barrier count per write says how
//! much there is to win but not where to go looking. Attributing them by reasoning about the code
//! has produced confident wrong answers here more than once -- two changes aimed at a suspected
//! site passed their tests and then moved nothing. Each site reports itself instead, so the split
//! is measured rather than argued.
//!
//! The counters are process-wide and monotonic. A record is one relaxed atomic add and a read
//! is atomic loads, so this stays on rather than hiding behind a build flag that would be off
//! exactly when someone needs the numbers, and a reader never makes a writer wait.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

/// Room for every call-site name plus the test-only names. A power of two so the probe is a mask.
const SLOTS: usize = 512;

/// What a count is reported under when the table had no free slot for its name, so a full table
/// is visible in the export instead of silently losing counts.
const OVERFLOW_NAME: &str = "durability_sites_table_full";

struct Site {
    name: &'static str,
    count: AtomicU64,
}

/// A fixed table of counters, one per site name, each claimed once by the first record of its
/// name and never freed. Reading a slot is an atomic load, and a record is a relaxed add. The only
/// wait anywhere is two threads recording a brand-new name into the same empty slot at the same
/// instant, and that wait is the length of building one `Site`. No recorder and no reader holds a
/// lock the other takes, so the metrics reap can never make a writer about to fsync wait.
struct Table {
    slots: [OnceLock<Site>; SLOTS],
    overflow: AtomicU64,
}

impl Table {
    const fn new() -> Self {
        Self {
            slots: [const { OnceLock::new() }; SLOTS],
            overflow: AtomicU64::new(0),
        }
    }

    fn slot_of(name: &str) -> usize {
        // FNV-1a over the bytes: no allocation, no lock, stable across runs.
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in name.bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        (hash as usize) & (SLOTS - 1)
    }

    fn site(&self, name: &'static str) -> Option<&Site> {
        let mut index = Self::slot_of(name);
        for _ in 0..SLOTS {
            let found = self.slots[index].get_or_init(|| Site {
                name,
                count: AtomicU64::new(0),
            });
            if found.name == name {
                return Some(found);
            }
            index = (index + 1) & (SLOTS - 1);
        }
        None
    }

    fn add(&self, name: &'static str, count: u64) {
        match self.site(name) {
            Some(site) => {
                #[cfg(test)]
                test_hooks::pause_writer_inside_the_add();
                site.count.fetch_add(count, Ordering::Relaxed);
            }
            None => {
                self.overflow.fetch_add(count, Ordering::Relaxed);
            }
        }
    }

    fn snapshot(&self) -> BTreeMap<&'static str, u64> {
        let mut counts = BTreeMap::new();
        for (position, slot) in self.slots.iter().enumerate() {
            #[cfg(test)]
            test_hooks::pause_reader_mid_walk(position);
            #[cfg(not(test))]
            let _ = position;
            if let Some(site) = slot.get() {
                let count = site.count.load(Ordering::Relaxed);
                if count > 0 {
                    *counts.entry(site.name).or_insert(0) += count;
                }
            }
        }
        let overflow = self.overflow.load(Ordering::Relaxed);
        if overflow > 0 {
            counts.insert(OVERFLOW_NAME, overflow);
        }
        counts
    }

    fn reset(&self) {
        for slot in &self.slots {
            if let Some(site) = slot.get() {
                site.count.store(0, Ordering::Relaxed);
            }
        }
        self.overflow.store(0, Ordering::Relaxed);
    }
}

static GLOBAL: Table = Table::new();

/// Record one durability barrier taken at `site`.
///
/// Call this immediately before the `sync_data`/`sync_all` itself, not after: a barrier that
/// fails still cost the wait, and a site that reports only its successes understates itself.
///
/// One relaxed atomic add. A writer about to fsync takes no lock here, so a reader of the counters
/// (the metrics reap runs every tick) can never make it wait.
pub fn record_barrier(site: &'static str) {
    GLOBAL.add(site, 1);
}

/// Add `count` to a named tally of work done.
///
/// Separate from `record_barrier` only in what it counts: barriers are events, this is a
/// quantity. Both share the table so a harness reads one place. Used where a cost must be asserted
/// exactly rather than timed -- on a shared machine a stopwatch measures the other tenants.
pub fn record_scan(name: &'static str, count: u64) {
    GLOBAL.add(name, count);
}

/// Every site's total so far, ordered by site name. Sites at zero are left out. Reads only
/// atomics: it takes no lock a recorder takes.
pub fn snapshot() -> BTreeMap<&'static str, u64> {
    GLOBAL.snapshot()
}

/// Drop every count. Used by a harness to bracket a measured span.
pub fn reset() {
    GLOBAL.reset();
}

/// Total barriers across all sites.
pub fn total() -> u64 {
    snapshot().values().sum()
}

#[cfg(test)]
mod test_hooks {
    //! Lets a test park ONE thread inside the recorder or inside the snapshot walk, to prove the
    //! other side does not wait for it. The park flags are per thread, so no concurrent test is held.
    use std::cell::Cell;
    use std::sync::atomic::{AtomicBool, Ordering};

    thread_local! {
        pub static PARK_WRITER: Cell<bool> = const { Cell::new(false) };
        pub static PARK_READER: Cell<bool> = const { Cell::new(false) };
    }
    pub static WRITER_PARKED: AtomicBool = AtomicBool::new(false);
    pub static READER_PARKED: AtomicBool = AtomicBool::new(false);
    pub static RELEASE: AtomicBool = AtomicBool::new(false);

    pub fn pause_writer_inside_the_add() {
        if PARK_WRITER.with(Cell::get) {
            WRITER_PARKED.store(true, Ordering::SeqCst);
            while !RELEASE.load(Ordering::SeqCst) {
                std::thread::yield_now();
            }
        }
    }

    pub fn pause_reader_mid_walk(position: usize) {
        if position == 64 && PARK_READER.with(Cell::get) {
            READER_PARKED.store(true, Ordering::SeqCst);
            while !RELEASE.load(Ordering::SeqCst) {
                std::thread::yield_now();
            }
        }
    }
}

/// The counts as `site=count` pairs, busiest first, for a one-line log or report.
pub fn report_line() -> String {
    let counts = snapshot();
    let mut pairs: Vec<(&'static str, u64)> = counts.into_iter().collect();
    pairs.sort_by(|left, right| right.1.cmp(&left.1).then(left.0.cmp(right.0)));
    pairs
        .iter()
        .map(|(site, count)| format!("{site}={count}"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Every count as one Prometheus counter family, one series per name.
///
/// The map was readable only in-process (tests, the barrier profile, the reap report), so a timed
/// run against a server could see how long a stage took but not what it walked: how many
/// directory listings, how many whole-slab reads. The names are `&'static str` call sites, so the
/// series count is bounded by the code, not by the data.
pub fn append_prometheus(out: &mut String) {
    out.push_str("# HELP temporalstore_durability_events_total Durability barriers and counted scans, by the call site that took them.\n");
    out.push_str("# TYPE temporalstore_durability_events_total counter\n");
    for (name, count) in snapshot() {
        out.push_str(&format!("temporalstore_durability_events_total{{name=\"{name}\"}} {count}\n"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A counted scan reaches the export under its own name with its exact total. The name is
    /// used by no other test, so a concurrent test cannot move it.
    #[test]
    fn every_counted_scan_is_exported_under_its_name() {
        record_scan("export_probe_scan_only_this_test_uses", 3);
        record_scan("export_probe_scan_only_this_test_uses", 4);
        let mut out = String::new();
        append_prometheus(&mut out);
        assert!(
            out.lines().any(|line| line == "temporalstore_durability_events_total{name=\"export_probe_scan_only_this_test_uses\"} 7"),
            "the counted scan is missing from the export:\n{out}"
        );
        assert_eq!(out.matches("# TYPE temporalstore_durability_events_total counter").count(), 1);
    }

    #[test]
    fn counts_are_attributed_per_site_and_reset_clears_them() {
        reset();
        record_barrier("alpha");
        record_barrier("alpha");
        record_barrier("beta");
        let counts = snapshot();
        assert_eq!(counts.get("alpha"), Some(&2));
        assert_eq!(counts.get("beta"), Some(&1));
        assert_eq!(total(), 3);
        // Busiest site leads the report so the dominant cost is the first thing read.
        assert!(report_line().starts_with("alpha=2"));
        reset();
        assert_eq!(total(), 0);
    }

    // The recorder and the reader share no lock. Each test parks one thread INSIDE one side and
    // requires the other side to finish anyway. Planted fault: a shared Mutex taken around the
    // add and around the snapshot walk turns both red.
    static PARK_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn finishes_within(
        timeout: std::time::Duration,
        work: impl FnOnce() + Send + 'static,
    ) -> bool {
        let (done, finished) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            work();
            let _ = done.send(());
        });
        finished.recv_timeout(timeout).is_ok()
    }

    fn wait_until(flag: &std::sync::atomic::AtomicBool) {
        let started = std::time::Instant::now();
        while !flag.load(std::sync::atomic::Ordering::SeqCst) {
            assert!(
                started.elapsed() < std::time::Duration::from_secs(10),
                "the parked thread never reached its hook"
            );
            std::thread::yield_now();
        }
    }

    #[test]
    fn a_reader_does_not_wait_for_a_writer_held_inside_record_barrier() {
        use std::sync::atomic::Ordering::SeqCst;
        let _serial = PARK_SERIAL.lock().unwrap_or_else(|held| held.into_inner());
        test_hooks::RELEASE.store(false, SeqCst);
        test_hooks::WRITER_PARKED.store(false, SeqCst);
        let writer = std::thread::spawn(|| {
            test_hooks::PARK_WRITER.with(|flag| flag.set(true));
            record_barrier("park_probe_writer_held");
        });
        wait_until(&test_hooks::WRITER_PARKED);
        let reader_finished = finishes_within(std::time::Duration::from_secs(5), || {
            let _ = snapshot();
        });
        test_hooks::RELEASE.store(true, SeqCst);
        writer.join().expect("the parked writer panicked");
        assert!(
            reader_finished,
            "a snapshot waited for a writer parked inside record_barrier"
        );
        assert_eq!(snapshot().get("park_probe_writer_held"), Some(&1));
    }

    #[test]
    fn a_writer_does_not_wait_for_a_reader_paused_mid_walk() {
        use std::sync::atomic::Ordering::SeqCst;
        let _serial = PARK_SERIAL.lock().unwrap_or_else(|held| held.into_inner());
        test_hooks::RELEASE.store(false, SeqCst);
        test_hooks::READER_PARKED.store(false, SeqCst);
        let reader = std::thread::spawn(|| {
            test_hooks::PARK_READER.with(|flag| flag.set(true));
            let _ = snapshot();
        });
        wait_until(&test_hooks::READER_PARKED);
        let writer_finished = finishes_within(std::time::Duration::from_secs(5), || {
            record_barrier("park_probe_writer_free");
        });
        test_hooks::RELEASE.store(true, SeqCst);
        reader.join().expect("the parked reader panicked");
        assert!(
            writer_finished,
            "record_barrier waited for a snapshot paused mid-walk"
        );
        assert_eq!(snapshot().get("park_probe_writer_free"), Some(&1));
    }

    /// A table with no free slot counts under its own name instead of dropping the count. Uses a
    /// private table, so the process-wide one keeps room for every other test.
    #[test]
    fn a_full_table_counts_into_its_own_name() {
        let table = Box::new(Table::new());
        for index in 0..SLOTS {
            let name: &'static str = Box::leak(format!("fill_probe_{index}").into_boxed_str());
            table.add(name, 1);
        }
        let seen = table.snapshot();
        assert_eq!(seen.len(), SLOTS, "every distinct name should hold a slot");
        assert!(!seen.contains_key(OVERFLOW_NAME));
        table.add("one_name_too_many", 7);
        assert_eq!(table.snapshot().get(OVERFLOW_NAME), Some(&7));
        assert!(!table.snapshot().contains_key("one_name_too_many"));
        table.reset();
        assert!(table.snapshot().is_empty());
    }

    /// Two call sites that spell one name are one counter, as they were in the map.
    #[test]
    fn two_sites_with_one_name_share_one_count() {
        let table = Table::new();
        table.add("shared_name_probe", 2);
        table.add("shared_name_probe", 3);
        assert_eq!(table.snapshot().get("shared_name_probe"), Some(&5));
    }
}
