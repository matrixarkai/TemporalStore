// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::sync::atomic::{AtomicU64, Ordering};

static FIXED_MS: AtomicU64 = AtomicU64::new(0);

/// Process-wide input for isolated byte-comparison tests, including writer threads.
/// These fixtures must run alone or under the single-threaded test harness.
pub(crate) fn pin_now_ms(value: u64) -> ClockGuard {
    assert_ne!(value, 0, "zero means the real clock");
    ClockGuard(FIXED_MS.swap(value, Ordering::SeqCst))
}

pub(crate) struct ClockGuard(u64);

impl Drop for ClockGuard {
    fn drop(&mut self) { FIXED_MS.store(self.0, Ordering::SeqCst); }
}

pub(crate) fn now_ms() -> Option<u64> {
    match FIXED_MS.load(Ordering::SeqCst) {
        0 => None,
        value => Some(value),
    }
}
