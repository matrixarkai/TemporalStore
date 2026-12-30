// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE COLLECTION'S TRIGGER: how much of the index log is still live.
//!
//! The log's length is known exactly (its pieces' on-disk lengths). What is live in it is not read
//! from the log at all: it is the number of index items the shard currently holds, weighed at the
//! average size an item has taken in the log. Two running totals kept at append -- bytes and items
//! of every record that carries items -- give that average, and the shard keeps the live count as
//! items are added, superseded and deleted. So the trigger reads three counters and a length, and
//! never opens a piece.
//!
//! WHY ITEMS, NOT "BYTES BELOW A FLOOR". A share counted as the bytes below the dump frontier
//! measures how much of the log a dump has made redundant, which is a different question. A dump
//! writes its own records above the frontier, and when they are large the log reads as mostly live
//! for as long as nothing supersedes them -- a log that is half superseded items was never
//! collected. Counting live items asks the question the collection answers: how much of the log
//! does the current index still need.
//!
//! The trigger decides WHEN a round collects, not what it may remove: what is removed is still
//! bounded by the retain floor, so a round this triggers removes nothing a round triggered the
//! old way could not.

/// Running totals over every appended record that carries items. Records that carry none (a meta
/// record, an anchor) are not counted: they would pull the average towards their own size and say
/// nothing about what an item costs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct AppendedItemTotals {
    pub(crate) bytes: u64,
    pub(crate) items: u64,
}

impl AppendedItemTotals {
    /// Count one appended record: its framed length, and how many items and key states it carries.
    pub(crate) fn note(&mut self, framed_bytes: u64, items: u64) {
        if items == 0 {
            return;
        }
        self.bytes = self.bytes.saturating_add(framed_bytes);
        self.items = self.items.saturating_add(items);
    }

    /// The log bytes `live_items` occupy at the average size an item has taken. With nothing
    /// appended yet there is no average, and the whole log is treated as live: a log with no
    /// measured item size gives no reason to collect.
    fn live_byte_parts(&self, live_items: u64, log_bytes: u64) -> (u64, u128) {
        if self.items == 0 {
            return (log_bytes, 0);
        }
        let numerator = u128::from(live_items) * u128::from(self.bytes);
        let denominator = u128::from(self.items);
        let whole = numerator / denominator;
        if whole >= u128::from(log_bytes) {
            return (log_bytes, 0);
        }
        (whole as u64, numerator % denominator)
    }
}

/// What the trigger decided, with the numbers it decided from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LiveShare {
    pub(crate) log_bytes: u64,
    pub(crate) live_bytes: u64,
    /// `log_bytes - live_bytes`.
    pub(crate) garbage_bytes: u64,
    /// Live share of the log in basis points; 10,000 for an empty log.
    pub(crate) live_basis_points: u64,
    /// The share is at or under the trigger.
    pub(crate) share_triggered: bool,
    /// The garbage reaches the byte threshold (a threshold of 0 always does).
    pub(crate) bytes_triggered: bool,
}

impl LiveShare {
    pub(crate) fn triggered(&self) -> bool {
        self.share_triggered && self.bytes_triggered
    }
}

/// Decide the round: collect only when the live share is at most `trigger_basis_points` AND the
/// garbage is at least `bytes_threshold`. A share exactly at the trigger collects.
pub(crate) fn live_share(
    totals: AppendedItemTotals,
    live_items: u64,
    log_bytes: u64,
    trigger_basis_points: u64,
    bytes_threshold: u64,
) -> LiveShare {
    let (live_bytes, remainder) = totals.live_byte_parts(live_items, log_bytes);
    // Divide first so scaling a product of two full-width counters cannot overflow.
    // The threshold is integral in scaled bytes. Round the fractional part up
    // for that comparison only, preserving whole-byte diagnostics.
    let fraction = if remainder == 0 {
        0
    } else {
        (remainder * 10_000).div_ceil(u128::from(totals.items))
    };
    let garbage_bytes = log_bytes - live_bytes;
    let live_basis_points = if log_bytes == 0 {
        10_000
    } else {
        (live_bytes as u128 * 10_000 / log_bytes as u128) as u64
    };
    let share_triggered = log_bytes != 0
        && live_bytes as u128 * 10_000 + fraction <= trigger_basis_points as u128 * log_bytes as u128;
    LiveShare {
        log_bytes,
        live_bytes,
        garbage_bytes,
        live_basis_points,
        share_triggered,
        bytes_triggered: garbage_bytes > bytes_threshold
            || (garbage_bytes == bytes_threshold && remainder == 0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1 << 20;

    #[test]
    fn fractional_live_bytes_do_not_open_either_gate_early() {
        let log = 2 * MIB;
        let exact = AppendedItemTotals { bytes: 2 * MIB, items: 2 };
        assert!(live_share(exact, 1, log, 5_000, MIB).triggered());
        let over = AppendedItemTotals { bytes: 2 * MIB + 1, items: 2 };
        let share = live_share(over, 1, log, 5_000, MIB);
        assert_eq!(share.live_basis_points, 5_000);
        assert!(!share.share_triggered && !share.bytes_triggered);
        assert!(!live_share(over, 1, log, 5_001, MIB).triggered());
        assert!(!live_share(over, 1, log, 5_000, MIB - 1).triggered());
        assert!(live_share(over, 1, log, 5_001, MIB - 1).triggered());
    }

    #[test]
    fn fractional_index_gate_preserves_full_width_counters() {
        let max = u64::MAX;
        let totals = AppendedItemTotals { bytes: max, items: max - 1 };
        let half = (max - 1) / 2;
        assert!(live_share(totals, half, max, 5_000, half).triggered());
        assert!(!live_share(totals, half, max, 5_000, half + 1).bytes_triggered);
        assert!(!live_share(totals, half + 1, max, 5_000, 0).share_triggered);
        assert!(live_share(totals, max, max, 10_000, 0).triggered());
        assert!(!live_share(totals, max, max, 10_000, 1).triggered());
    }

    #[test]
    fn records_without_items_do_not_move_the_average() {
        let mut totals = AppendedItemTotals::default();
        totals.note(100, 1);
        totals.note(10_000, 0);
        assert_eq!(totals, AppendedItemTotals { bytes: 100, items: 1 });
    }

    #[test]
    fn a_log_of_one_live_copy_per_item_is_not_collected() {
        let mut totals = AppendedItemTotals::default();
        for _ in 0..60_000 {
            totals.note(63, 1);
        }
        let share = live_share(totals, 60_000, 60_000 * 63, 5_000, MIB);
        assert_eq!(share.garbage_bytes, 0);
        assert!(!share.triggered(), "{share:?}");
    }

    /// The periodic-loop shape: every key written once and then dumped once, so the log holds
    /// two records per live key and half of it is superseded. Under the share that weighed the
    /// bytes below the dump frontier this read 82% live and never collected.
    #[test]
    fn a_log_with_every_item_written_twice_is_collected() {
        let mut totals = AppendedItemTotals::default();
        for _ in 0..60_000 {
            totals.note(40, 1); // the write's delta
            totals.note(86, 1); // the dump's record for the same key
        }
        let log = 60_000 * (40 + 86);
        let share = live_share(totals, 60_000, log, 5_000, MIB);
        assert_eq!(share.live_basis_points, 5_000, "{share:?}");
        assert!(share.triggered(), "a log half superseded is collected: {share:?}");
    }

    #[test]
    fn garbage_under_the_byte_threshold_is_not_collected() {
        let mut totals = AppendedItemTotals::default();
        for _ in 0..1_000 {
            totals.note(64, 1);
        }
        let share = live_share(totals, 100, 1_000 * 64, 5_000, MIB);
        assert!(share.share_triggered && !share.bytes_triggered, "{share:?}");
        assert!(!share.triggered());
    }

    #[test]
    fn an_empty_or_unmeasured_log_is_never_collected() {
        let empty = live_share(AppendedItemTotals::default(), 0, 0, 5_000, 0);
        assert!(!empty.triggered(), "{empty:?}");
        let unmeasured = live_share(AppendedItemTotals::default(), 0, 4 * MIB, 5_000, MIB);
        assert_eq!(unmeasured.live_bytes, 4 * MIB);
        assert!(!unmeasured.triggered(), "{unmeasured:?}");
    }

    #[test]
    fn more_live_items_than_the_log_holds_reads_as_all_live() {
        let mut totals = AppendedItemTotals::default();
        totals.note(64, 1);
        let share = live_share(totals, 1_000_000, 64, 5_000, 0);
        assert_eq!((share.live_bytes, share.garbage_bytes), (64, 0));
    }
}
