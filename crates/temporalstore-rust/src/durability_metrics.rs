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
//! The counters are process-wide and monotonic between explicit resets. Warm records probe
//! published sites then perform a relaxed add; snapshots read those atomics without a mutex.
//! This stays on rather than hiding behind a build flag that would be off
//! exactly when someone needs the numbers, and a reader never makes a writer wait.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::OnceLock;

/// Room for every call-site name plus the test-only names. A power of two so the probe is a mask.
const SLOTS: usize = 512;

/// What a count is reported under when the table had no free slot for its name, so a full table
/// is visible in the export instead of silently losing counts.
const OVERFLOW_NAME: &str = "durability_sites_table_full";

struct Site {
    name: &'static str,
    count: AtomicU64,
    observed: AtomicBool,
}

/// A fixed table of counters, one per site name, each claimed once by the first record of its
/// name and never freed, including across reset. Reading a slot is an atomic load. The only
/// wait anywhere is two threads recording a brand-new name into the same empty slot at the same
/// instant, and that wait is the length of building one `Site`. No recorder and no reader holds a
/// lock the other takes, so the metrics reap can never make a writer about to fsync wait.
struct Table {
    slots: [OnceLock<Site>; SLOTS],
    overflow: AtomicU64,
    overflow_observed: AtomicBool,
}

impl Table {
    const fn new() -> Self {
        Self {
            slots: [const { OnceLock::new() }; SLOTS],
            overflow: AtomicU64::new(0),
            overflow_observed: AtomicBool::new(false),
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
                observed: AtomicBool::new(false),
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
                site.observed.store(true, Ordering::Release);
            }
            None => {
                self.overflow.fetch_add(count, Ordering::Relaxed);
                self.overflow_observed.store(true, Ordering::Release);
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
                if site.observed.load(Ordering::Acquire) {
                    let count = site.count.load(Ordering::Relaxed);
                    *counts.entry(site.name).or_insert(0) += count;
                }
            }
        }
        if self.overflow_observed.load(Ordering::Acquire) {
            let overflow = self.overflow.load(Ordering::Relaxed);
            *counts.entry(OVERFLOW_NAME).or_insert(0) += overflow;
        }
        counts
    }

    fn reset(&self) {
        for slot in &self.slots {
            if let Some(site) = slot.get() {
                site.count.store(0, Ordering::Relaxed);
                site.observed.store(false, Ordering::Relaxed);
            }
        }
        self.overflow.store(0, Ordering::Relaxed);
        self.overflow_observed.store(false, Ordering::Relaxed);
    }
}

static GLOBAL: Table = Table::new();

/// Record one durability barrier taken at `site`.
///
/// Call this immediately before the `sync_data`/`sync_all` itself, not after: a barrier that
/// fails still cost the wait, and a site that reports only its successes understates itself.
///
/// Published site probes followed by a relaxed add and an observation flag. A writer about to fsync takes no
/// shared map lock here, so a reader of the counters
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

/// Every site observed since reset, ordered by site name, including explicit zero counts. Reads only
/// atomics: it takes no lock a recorder takes.
pub fn snapshot() -> BTreeMap<&'static str, u64> {
    GLOBAL.snapshot()
}

/// Zero every count while retaining site registration. A harness must quiesce
/// recorders to bracket an exact span; concurrent per-site resets are not one transaction.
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
    format_counts(snapshot())
}

fn format_counts(counts: BTreeMap<&'static str, u64>) -> String {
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

    struct OwnedCounterChild(Option<std::process::Child>);

    impl Drop for OwnedCounterChild {
        fn drop(&mut self) {
            if let Some(mut child) = self.0.take() {
                if !matches!(child.try_wait(), Ok(Some(_))) {
                    if let Err(error) = child.kill() { eprintln!("counter child kill failed: {error}"); }
                }
                if let Err(error) = child.wait() { eprintln!("counter child reap failed: {error}"); }
            }
        }
    }

    // Other suites legitimately reset the process-wide counters. Exercise these
    // public APIs in a fresh test process, not a private substitute for GLOBAL.
    fn isolated_public_control(selector: &str) -> bool {
        const FLAG: &str = "TS_DURABILITY_COUNTER_TEST_CHILD";
        if std::env::var(FLAG).ok().as_deref() == Some(selector) { return false; }
        let mut child = OwnedCounterChild(Some(std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", selector, "--test-threads=1", "--color", "never"])
            .env(FLAG, selector).env_remove("RUST_TEST_NOCAPTURE")
            .stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::piped())
            .spawn().unwrap()));
        let started = std::time::Instant::now();
        loop {
            if child.0.as_mut().unwrap().try_wait().unwrap().is_some() { break; }
            if started.elapsed() >= std::time::Duration::from_secs(30) {
                panic!("isolated counter control timed out: {selector}");
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        // try_wait has established a terminal child before ownership is disarmed.
        let result = child.0.take().unwrap().wait_with_output().unwrap();
        let stdout = String::from_utf8(result.stdout).unwrap();
        assert!(result.status.success(), "{selector}\n{stdout}\n{}", String::from_utf8_lossy(&result.stderr));
        assert_eq!(stdout.lines().filter(|line| *line == "running 1 test").count(), 1);
        assert_eq!(stdout.lines().filter(|line| *line == format!("test {selector} ... ok")).count(), 1);
        assert_eq!(stdout.lines().filter(|line| line.starts_with("test result:")).count(), 1);
        assert!(stdout.lines().any(|line| line.starts_with("test result: ok. 1 passed; 0 failed; 0 ignored;")));
        true
    }

    /// A counted scan reaches the export under its own name with its exact total. The name is
    /// used by no other test, so a concurrent test cannot move it.
    #[test]
    fn every_counted_scan_is_exported_under_its_name() {
        if isolated_public_control("durability_metrics::tests::every_counted_scan_is_exported_under_its_name") { return; }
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
        let table = Table::new();
        table.add("alpha", 1);
        table.add("alpha", 1);
        table.add("beta", 1);
        let counts = table.snapshot();
        assert_eq!(counts.get("alpha"), Some(&2));
        assert_eq!(counts.get("beta"), Some(&1));
        assert_eq!(counts.values().sum::<u64>(), 3);
        // Busiest site leads the report so the dominant cost is the first thing read.
        assert!(format_counts(table.snapshot()).starts_with("alpha=2"));
        table.reset();
        assert!(table.snapshot().is_empty());
    }

    // The recorder and the reader share no lock. Each test parks one thread INSIDE one side and
    // requires the other side to finish anyway. Planted fault: a shared Mutex taken around the
    // add and around the snapshot walk turns both red.
    static PARK_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn finishes_within(
        timeout: std::time::Duration,
        work: impl FnOnce() + Send + 'static,
    ) -> (bool, std::thread::JoinHandle<()>) {
        let (done, finished) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            work();
            let _ = done.send(());
        });
        (finished.recv_timeout(timeout).is_ok(), worker)
    }

    struct ParkedThread(Option<std::thread::JoinHandle<()>>);

    impl ParkedThread {
        fn release_and_join(mut self) {
            test_hooks::RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
            self.0.take().unwrap().join().expect("the parked thread panicked");
        }
    }

    impl Drop for ParkedThread {
        fn drop(&mut self) {
            test_hooks::RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
            if let Some(worker) = self.0.take() { let _ = worker.join(); }
        }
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
        if isolated_public_control("durability_metrics::tests::a_reader_does_not_wait_for_a_writer_held_inside_record_barrier") { return; }
        use std::sync::atomic::Ordering::SeqCst;
        let _serial = PARK_SERIAL.lock().unwrap_or_else(|held| held.into_inner());
        test_hooks::RELEASE.store(false, SeqCst);
        test_hooks::WRITER_PARKED.store(false, SeqCst);
        let writer = ParkedThread(Some(std::thread::spawn(|| {
            test_hooks::PARK_WRITER.with(|flag| flag.set(true));
            record_barrier("park_probe_writer_held");
        })));
        wait_until(&test_hooks::WRITER_PARKED);
        let (reader_finished, reader) = finishes_within(std::time::Duration::from_secs(5), || {
            let _ = snapshot();
        });
        writer.release_and_join();
        reader.join().expect("the reader panicked");
        assert!(
            reader_finished,
            "a snapshot waited for a writer parked inside record_barrier"
        );
        assert_eq!(snapshot().get("park_probe_writer_held"), Some(&1));
    }

    #[test]
    fn a_writer_does_not_wait_for_a_reader_paused_mid_walk() {
        if isolated_public_control("durability_metrics::tests::a_writer_does_not_wait_for_a_reader_paused_mid_walk") { return; }
        use std::sync::atomic::Ordering::SeqCst;
        let _serial = PARK_SERIAL.lock().unwrap_or_else(|held| held.into_inner());
        test_hooks::RELEASE.store(false, SeqCst);
        test_hooks::READER_PARKED.store(false, SeqCst);
        let reader = ParkedThread(Some(std::thread::spawn(|| {
            test_hooks::PARK_READER.with(|flag| flag.set(true));
            let _ = snapshot();
        })));
        wait_until(&test_hooks::READER_PARKED);
        let (writer_finished, writer) = finishes_within(std::time::Duration::from_secs(5), || {
            record_barrier("park_probe_writer_free");
        });
        reader.release_and_join();
        writer.join().expect("the writer panicked");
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

    #[test]
    fn a_named_overflow_site_and_table_overflow_keep_both_counts() {
        let table = Table::new();
        table.add(OVERFLOW_NAME, 3);
        for index in 0..SLOTS - 1 {
            let name = Box::leak(format!("overflow_collision_{index}").into_boxed_str());
            table.add(name, 1);
        }
        table.add("capacity_overflow_after_named_site", 7);
        let counts = table.snapshot();
        assert_eq!(counts.get(OVERFLOW_NAME), Some(&10));
        assert_eq!(counts.values().sum::<u64>(), SLOTS as u64 + 9);
        table.reset();
        assert!(table.snapshot().is_empty());
        table.add("new_name_after_registration_capacity", 2);
        assert_eq!(table.snapshot().get(OVERFLOW_NAME), Some(&2));
    }

    #[test]
    fn concurrent_first_records_publish_one_site_without_losing_adds() {
        let table = std::sync::Arc::new(Table::new());
        let start = std::sync::Arc::new(std::sync::Barrier::new(9));
        let workers: Vec<_> = (0..8).map(|_| {
            let table = std::sync::Arc::clone(&table);
            let start = std::sync::Arc::clone(&start);
            std::thread::spawn(move || {
                start.wait();
                for _ in 0..1_000 { table.add("concurrent_first_site", 1); }
            })
        }).collect();
        start.wait();
        for worker in workers { worker.join().unwrap(); }
        assert_eq!(table.snapshot().get("concurrent_first_site"), Some(&8_000));
        assert_eq!(table.slots.iter().filter(|slot| slot.get().is_some()).count(), 1);
    }

    #[test]
    fn colliding_names_keep_independent_counters() {
        let mut first_by_slot = BTreeMap::new();
        let pair = (0..=SLOTS).find_map(|index| {
            let name: &'static str = Box::leak(format!("collision_probe_{index}").into_boxed_str());
            first_by_slot.insert(Table::slot_of(name), name).map(|first| (first, name))
        }).expect("SLOTS + 1 names must share a slot");
        let table = Table::new();
        table.add(pair.0, 2);
        table.add(pair.1, 3);
        let counts = table.snapshot();
        assert_eq!(counts.len(), 2);
        assert_eq!(counts.get(pair.0), Some(&2));
        assert_eq!(counts.get(pair.1), Some(&3));
    }

    #[test]
    fn explicit_zero_work_is_observed_but_reset_hides_old_registration() {
        let table = Table::new();
        assert!(table.snapshot().is_empty());
        table.add("observed_zero_work", 0);
        assert_eq!(table.snapshot().get("observed_zero_work"), Some(&0));
        table.reset();
        assert!(table.snapshot().is_empty());
        table.add("observed_zero_work", 0);
        assert_eq!(table.snapshot().get("observed_zero_work"), Some(&0));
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
