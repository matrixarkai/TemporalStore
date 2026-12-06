// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Slow foreground requests: a threshold, a counter and a sampled log line.
//!
//! A request that takes longer than the threshold is counted in `temporalstore_slow_requests_total`
//! and, one in every `sample` of them, written to stderr with its kind and elapsed time. Counting
//! every slow request and logging a sample keeps a server that is slow everywhere from writing a
//! line per request while still telling an operator how often it happens.
//!
//! Both values are read once, at the first request, from the environment:
//!
//! | variable | meaning | default |
//! |---|---|---|
//! | `TS_SLOW_REQUEST_THRESHOLD_US` | a request at or above this many microseconds is slow | 10,000 |
//! | `TS_LOG_SAMPLE_COUNT` | log one slow request in this many; 0 is read as 1 | 1,000 |
//!
//! A threshold of 0 makes every request slow. A value that is not a non-negative integer is
//! ignored and the default applies, so a typo cannot silently switch the counter off.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

/// Microseconds a request may take before it counts as slow.
pub const DEFAULT_SLOW_REQUEST_THRESHOLD_US: u64 = 10_000;

/// One slow request in this many is written to the log.
pub const DEFAULT_SLOW_REQUEST_LOG_SAMPLE_COUNT: u64 = 1_000;

pub(crate) const THRESHOLD_ENV: &str = "TS_SLOW_REQUEST_THRESHOLD_US";
pub(crate) const SAMPLE_ENV: &str = "TS_LOG_SAMPLE_COUNT";

/// The threshold for the raw value of [`THRESHOLD_ENV`], if it is set.
pub fn slow_request_threshold_us(raw: Option<&str>) -> u64 {
    raw.and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_SLOW_REQUEST_THRESHOLD_US)
}

/// The log sample for the raw value of [`SAMPLE_ENV`], if it is set. Never 0.
pub fn slow_request_log_sample_count(raw: Option<&str>) -> u64 {
    raw.and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_SLOW_REQUEST_LOG_SAMPLE_COUNT)
        .max(1)
}

/// What one request was, for the log line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequestKind {
    Execute,
    ExecuteChecked,
    BatchExecute,
}

impl RequestKind {
    fn name(self) -> &'static str {
        match self {
            RequestKind::Execute => "execute",
            RequestKind::ExecuteChecked => "execute_checked",
            RequestKind::BatchExecute => "batch_execute",
        }
    }
}

/// A threshold, a sample and a running count of the requests that reached the threshold.
pub(crate) struct SlowRequests {
    threshold_us: u64,
    sample: u64,
    slow_total: AtomicU64,
}

impl SlowRequests {
    pub(crate) fn new(threshold_us: u64, sample: u64) -> Self {
        Self {
            threshold_us,
            sample: sample.max(1),
            slow_total: AtomicU64::new(0),
        }
    }

    fn from_env() -> Self {
        Self::new(
            slow_request_threshold_us(std::env::var(THRESHOLD_ENV).ok().as_deref()),
            slow_request_log_sample_count(std::env::var(SAMPLE_ENV).ok().as_deref()),
        )
    }

    pub(crate) fn threshold_us(&self) -> u64 {
        self.threshold_us
    }

    pub(crate) fn slow_total(&self) -> u64 {
        self.slow_total.load(Ordering::Relaxed)
    }

    /// Count the request if it reached the threshold. Returns the number of the slow request
    /// when it is one the log should show (the first, then every `sample`-th), else `None`.
    pub(crate) fn observe_with(&self, threshold_us: u64, elapsed: Duration) -> Option<u64> {
        if elapsed.as_micros() < u128::from(threshold_us) {
            return None;
        }
        let number = self.slow_total.fetch_add(1, Ordering::Relaxed) + 1;
        ((number - 1) % self.sample == 0).then_some(number)
    }

    pub(crate) fn observe(&self, elapsed: Duration) -> Option<u64> {
        self.observe_with(self.threshold_us, elapsed)
    }
}

fn gate() -> &'static SlowRequests {
    static GATE: OnceLock<SlowRequests> = OnceLock::new();
    GATE.get_or_init(SlowRequests::from_env)
}

#[cfg(test)]
thread_local! {
    static THRESHOLD_OVERRIDE_US: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// Run `body` with the threshold forced to `threshold_us` on this thread only, so a test can make
/// an ordinary request slow without touching what other tests see.
#[cfg(test)]
pub(crate) fn with_threshold_us<T>(threshold_us: u64, body: impl FnOnce() -> T) -> T {
    THRESHOLD_OVERRIDE_US.with(|cell| cell.set(Some(threshold_us)));
    let result = body();
    THRESHOLD_OVERRIDE_US.with(|cell| cell.set(None));
    result
}

/// Record how long one foreground request took.
pub(crate) fn observe_request(kind: RequestKind, elapsed: Duration) {
    let gate = gate();
    #[cfg(test)]
    let threshold_us = THRESHOLD_OVERRIDE_US
        .with(|cell| cell.get())
        .unwrap_or(gate.threshold_us());
    #[cfg(not(test))]
    let threshold_us = gate.threshold_us();
    if let Some(number) = gate.observe_with(threshold_us, elapsed) {
        eprintln!(
            "temporalstore_slow_request kind={} elapsed_us={} threshold_us={} slow_total={}",
            kind.name(),
            elapsed.as_micros(),
            threshold_us,
            number
        );
    }
}

/// Requests so far that took at least the threshold.
pub fn slow_requests_total() -> u64 {
    gate().slow_total()
}

/// The threshold in force, in microseconds.
pub fn slow_request_threshold_us_in_force() -> u64 {
    gate().threshold_us()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// THE SHIPPED DEFAULTS, pinned.
    ///
    /// Planted fault: a default threshold of 0 (every request slow) or a sample of 1 (a log line
    /// per slow request) fails the matching assertion.
    #[test]
    fn the_shipped_defaults_are_ten_milliseconds_and_one_log_line_in_a_thousand() {
        assert_eq!(DEFAULT_SLOW_REQUEST_THRESHOLD_US, 10_000);
        assert_eq!(DEFAULT_SLOW_REQUEST_LOG_SAMPLE_COUNT, 1_000);
        assert_eq!(slow_request_threshold_us(None), 10_000);
        assert_eq!(slow_request_log_sample_count(None), 1_000);
    }

    #[test]
    fn a_value_that_does_not_parse_falls_back_to_the_default() {
        for raw in ["", "  ", "fast", "-1", "1.5", "10ms"] {
            assert_eq!(slow_request_threshold_us(Some(raw)), 10_000, "{raw:?}");
            assert_eq!(slow_request_log_sample_count(Some(raw)), 1_000, "{raw:?}");
        }
        assert_eq!(slow_request_threshold_us(Some(" 250 ")), 250);
        assert_eq!(slow_request_threshold_us(Some("0")), 0);
        assert_eq!(slow_request_log_sample_count(Some("0")), 1, "a sample of 0 reads as 1");
        assert_eq!(slow_request_log_sample_count(Some("7")), 7);
    }

    #[test]
    fn only_a_request_at_or_over_the_threshold_is_counted() {
        let gate = SlowRequests::new(10_000, 1_000);
        assert_eq!(gate.observe(Duration::from_micros(9_999)), None);
        assert_eq!(gate.slow_total(), 0, "CONTROL: a fast request is not counted");
        assert_eq!(gate.observe(Duration::from_micros(10_000)), Some(1));
        assert_eq!(gate.observe(Duration::from_millis(50)), None);
        assert_eq!(gate.slow_total(), 2);
    }

    #[test]
    fn the_log_shows_the_first_slow_request_and_then_one_in_every_sample() {
        let gate = SlowRequests::new(0, 3);
        let shown: Vec<u64> = (0..10)
            .filter_map(|_| gate.observe(Duration::from_micros(1)))
            .collect();
        assert_eq!(shown, vec![1, 4, 7, 10]);
        assert_eq!(gate.slow_total(), 10, "every slow request is counted, shown or not");
    }

    #[test]
    fn a_threshold_of_zero_makes_every_request_slow() {
        let gate = SlowRequests::new(0, 1_000);
        assert_eq!(gate.observe(Duration::ZERO), Some(1));
        assert_eq!(gate.slow_total(), 1);
    }

    /// The hook on the runtime's own entry points. With the threshold forced to 0 on this thread,
    /// one `execute`, one `execute_checked` and one `batch_execute` each add to the counter; the
    /// counter only ever goes up, so other tests running beside this one cannot make it fail.
    ///
    /// Planted fault: dropping the call to `observe_request` from any one entry point leaves the
    /// counter short by one.
    #[test]
    fn every_foreground_entry_point_of_the_runtime_is_timed() {
        use crate::data_node::DataNodeRuntime;
        use crate::{
            BatchExecuteRequest, CheckedExecuteRequest, Command, ExecuteRequest, TemporalEngine,
        };

        let dir = std::env::temp_dir().join(format!(
            "ts-slow-requests-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024,
            dir.join("cache"),
            dir.join("blocks"),
            dir.join("index"),
        );
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_for_test(engine, 4);
        let set = |key: &str| Command::StringSet {
            key: key.to_string(),
            value: b"v".to_vec(),
        };

        let before = slow_requests_total();
        with_threshold_us(0, || {
            assert!(
                runtime
                    .execute(ExecuteRequest {
                        shard_id: 1,
                        command: set("slow-a"),
                    })
                    .status
                    .ok
            );
            // Whether the request is accepted does not matter here, only that it was timed.
            let _ = runtime.execute_checked(CheckedExecuteRequest {
                shard_id: 1,
                load_version: 0,
                command: set("slow-b"),
            });
            let _ = runtime.batch_execute(BatchExecuteRequest {
                shard_id: 1,
                commands: vec![set("slow-c")],
            });
        });
        assert!(
            slow_requests_total() >= before + 3,
            "three requests under a zero threshold were not all counted: {} -> {}",
            before,
            slow_requests_total()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
