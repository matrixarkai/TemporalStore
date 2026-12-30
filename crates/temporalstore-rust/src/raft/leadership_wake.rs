// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The data server sends one metadata heartbeat for all local shards. A
//! successful campaign wakes that sender without making the Raft timer wait
//! on a metadata RPC. The wake conveys no authority or cached route.
use std::sync::{Condvar, Mutex};
use std::time::Duration;

struct Wake {
    generation: Mutex<u64>,
    changed: Condvar,
}

impl Wake {
    const fn new() -> Self {
        Self {
            generation: Mutex::new(0),
            changed: Condvar::new(),
        }
    }

    fn notify(&self) {
        let mut epoch = self.generation.lock().unwrap_or_else(|e| e.into_inner());
        *epoch = epoch.wrapping_add(1);
        self.changed.notify_all();
    }

    fn wait(&self, observed: u64, interval: Duration) -> u64 {
        let epoch = self.generation.lock().unwrap_or_else(|e| e.into_inner());
        let (epoch, _) = self
            .changed
            .wait_timeout_while(epoch, interval, |v| *v == observed)
            .unwrap_or_else(|e| e.into_inner());
        *epoch
    }
}

static LOCAL_ELECTIONS: Wake = Wake::new();

pub(super) fn notify_win() {
    LOCAL_ELECTIONS.notify();
}

/// Take a generation before sending a heartbeat so a win during the RPC
/// triggers another report even if the notification precedes the wait.
pub fn local_election_generation() -> u64 {
    *LOCAL_ELECTIONS
        .generation
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

/// Returns on an election win in this process or the regular heartbeat tick.
pub fn wait_for_local_election(observed: u64, interval: Duration) -> u64 {
    LOCAL_ELECTIONS.wait(observed, interval)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wins_during_a_report_coalesce_without_losing_the_wake() {
        let wake = Wake::new();
        wake.notify();
        wake.notify();
        assert_eq!(wake.wait(0, Duration::ZERO), 2);
        assert_eq!(wake.wait(2, Duration::from_millis(5)), 2);
    }

    #[test]
    fn election_interrupts_the_periodic_wait() {
        let wake = std::sync::Arc::new(Wake::new());
        let sender = wake.clone();
        let t = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(10));
            sender.notify();
        });
        let start = std::time::Instant::now();
        assert_eq!(wake.wait(0, Duration::from_secs(3)), 1);
        assert!(start.elapsed() < Duration::from_secs(2));
        t.join().unwrap();
    }
}
