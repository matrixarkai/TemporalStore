// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

pub(crate) fn unix_ms() -> u64 {
    #[cfg(test)]
    if let Some(now_ms) = PINNED_TIME_MS.get() {
        return now_ms;
    }

    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64)
}

#[cfg(test)]
thread_local! {
    static PINNED_TIME_MS: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// Pin the persistence clock for one test thread and restore it on unwind.
#[cfg(test)]
pub(crate) fn with_fixed_time<R>(now_ms: u64, run: impl FnOnce() -> R) -> R {
    struct Restore(Option<u64>);

    impl Drop for Restore {
        fn drop(&mut self) {
            PINNED_TIME_MS.set(self.0);
        }
    }

    let _restore = Restore(PINNED_TIME_MS.replace(Some(now_ms)));
    run()
}
