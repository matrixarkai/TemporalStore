// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Scratch directories: minting, ownership, and reclamation.
//!
//! # The leak this closes
//!
//! Every `Default` store constructor mints a unique directory under the system temp dir, and
//! nothing ever removed one: not the store (dropping it left the directory behind), and not
//! the next boot (the name is unique per process, so no later run ever reuses it). A box
//! that builds engines often accumulates these without bound — tens of thousands were found
//! on one shared machine.
//!
//! # Ownership
//!
//! A store built by `Default` OWNS its directory: it holds an [`ScratchDirGuard`] whose drop
//! removes the tree. The stores are `Clone` with shared inner state, so the guard is held as
//! an `Arc` inside that shared state — the directory lives exactly as long as the last
//! clone. A store built on a caller-supplied directory never holds a guard, so a real data
//! directory is never deleted.
//!
//! # Reclamation
//!
//! Drop cannot run on a killed process, so minting any scratch path also arms a
//! once-per-process background sweep: the minted name embeds the owning process id, and the
//! sweep removes `temporalstore-rust-*` directories whose owner is no longer alive. A live
//! owner's directories are always kept, as is anything whose name does not parse.

use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Mint a unique path under the system temp dir. The name embeds the process id, which is
/// what lets [`sweep_dead_scratch_dirs`] tell an abandoned directory (owner exited) from one
/// a live process is still using. Minting also arms the once-per-process background sweep.
pub(crate) fn unique_temp_path(kind: &str) -> PathBuf {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    arm_background_sweep();
    let counter = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    std::env::temp_dir().join(format!(
        "temporalstore-rust-{kind}-{}-{nanos}-{counter}",
        std::process::id()
    ))
}

/// A scratch directory the minting store owns: removed from disk when the guard drops.
/// Held as an `Arc` inside the owning store's shared inner state, so the directory outlives
/// every clone and dies with the last one.
#[derive(Debug)]
pub(crate) struct ScratchDirGuard {
    path: PathBuf,
}

impl ScratchDirGuard {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for ScratchDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Mint a scratch directory together with its owning guard.
pub(crate) fn owned_scratch_dir(kind: &str) -> Arc<ScratchDirGuard> {
    Arc::new(ScratchDirGuard {
        path: unique_temp_path(kind),
    })
}

fn arm_background_sweep() {
    // Always armed. `TS_SCRATCH_SWEEP` used to be able to skip it. Nothing selected the off
    // position, and what it bought was a directory belonging to an exited process left on
    // disk -- which the sweep already reports before removing, and which only a live process
    // is ever kept for.
    static ARMED: std::sync::Once = std::sync::Once::new();
    ARMED.call_once(|| {
        std::thread::spawn(|| {
            let report = sweep_dead_scratch_dirs(&std::env::temp_dir());
            if report.removed > 0 || report.failed > 0 {
                eprintln!(
                    "temporalstore_scratch_sweep removed={} failed={} kept_live={}",
                    report.removed, report.failed, report.kept_live
                );
            }
        });
    });
}

#[derive(Debug, Default)]
struct SweepReport {
    removed: u64,
    failed: u64,
    kept_live: u64,
}

impl SweepReport {
    fn record_removal(&mut self, path: &Path, result: std::io::Result<()>) {
        match result {
            Ok(()) => self.removed += 1,
            // Another startup sweep can finish between enumeration and removal.
            // A missing child alone is insufficient: check the root itself.
            Err(err)
                if err.kind() == std::io::ErrorKind::NotFound
                    && matches!(std::fs::symlink_metadata(path),
                    Err(check) if check.kind() == std::io::ErrorKind::NotFound) => {}
            Err(_) => self.failed += 1,
        }
    }
}

/// Remove `temporalstore-rust-*` directories under `dir` whose embedded process id is no
/// longer alive. Directories of live processes are kept; so is anything whose name does not
/// parse, and everything on platforms where liveness cannot be checked.
fn sweep_dead_scratch_dirs(dir: &Path) -> SweepReport {
    let mut report = SweepReport::default();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return report;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(rest) = name.strip_prefix("temporalstore-rust-") else {
            continue;
        };
        // Layout: {kind}-{pid}-{nanos}-{counter}. The kind may itself contain dashes
        // ("index-logs"), so parse from the right.
        let mut fields = rest.rsplitn(4, '-');
        let (Some(counter), Some(nanos), Some(pid), Some(kind)) =
            (fields.next(), fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if kind.is_empty()
            || [counter, nanos, pid]
                .iter()
                .any(|s| !s.starts_with(|c: char| c.is_ascii_digit()))
            || counter.parse::<u64>().is_err()
            || nanos.parse::<u128>().is_err()
        {
            continue;
        }
        let Ok(pid) = pid.parse::<u32>() else {
            continue;
        };
        if pid == 0 {
            continue;
        }
        if pid == std::process::id() {
            report.kept_live += 1;
            continue;
        }
        match process_is_alive(pid) {
            Some(false) => {
                if entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                    let path = entry.path();
                    report.record_removal(&path, std::fs::remove_dir_all(&path));
                }
            }
            // A live owner, or a platform where liveness cannot be checked: never guess
            // about deleting.
            Some(true) | None => report.kept_live += 1,
        }
    }
    report
}

#[cfg(target_os = "linux")]
fn process_is_alive(pid: u32) -> Option<bool> {
    Path::new("/proc").join(pid.to_string()).try_exists().ok()
}

#[cfg(not(target_os = "linux"))]
fn process_is_alive(_pid: u32) -> Option<bool> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owned_scratch_dir_survives_clones_and_dies_with_the_last() {
        let guard = owned_scratch_dir("scratch-guard-test");
        let path = guard.path().to_path_buf();
        std::fs::create_dir_all(&path).expect("create scratch dir");
        std::fs::write(path.join("probe"), b"x").expect("write probe");
        let clone = Arc::clone(&guard);
        drop(guard);
        assert!(path.exists(), "a live clone must keep the directory");
        drop(clone);
        assert!(!path.exists(), "the last drop must remove the directory");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn sweep_removes_dead_owners_and_keeps_live_ones() {
        let base = tempfile::tempdir().expect("tempdir");
        // pid_max caps real pids far below u32::MAX, so this owner can never be alive.
        let dead = base.path().join("temporalstore-rust-pages-4294967295-1-2");
        let live = base.path().join(format!(
            "temporalstore-rust-index-logs-{}-3-4",
            std::process::id()
        ));
        let unrelated = base.path().join("unrelated-dir");
        for dir in [&dead, &live, &unrelated] {
            std::fs::create_dir_all(dir).expect("create test dir");
        }
        let report = sweep_dead_scratch_dirs(base.path());
        assert!(!dead.exists(), "a dead owner's directory must be reclaimed");
        assert!(live.exists(), "this live process's directory must be kept");
        assert!(unrelated.exists(), "unrelated names must never be touched");
        assert_eq!(report.removed, 1);
    }

    #[test]
    fn concurrent_removal_only_ignores_a_missing_root() {
        use std::io::ErrorKind::{NotFound, PermissionDenied};
        let base = tempfile::tempdir().unwrap();
        let path = base.path().join("abandoned");
        std::fs::create_dir(&path).unwrap();
        let mut report = SweepReport::default();
        report.record_removal(&path, Err(NotFound.into()));
        assert_eq!(report.failed, 1);
        report.record_removal(&path, std::fs::remove_dir_all(&path));
        report.record_removal(&path, std::fs::remove_dir_all(&path));
        assert_eq!((report.removed, report.failed), (1, 1));
        report.record_removal(&path, Err(PermissionDenied.into()));
        assert_eq!(report.failed, 2);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn sweep_keeps_malformed_names() {
        let base = tempfile::tempdir().unwrap();
        let names = [
            "4294967295-1-2",
            "-4294967295-1-2",
            "pages-4294967295-invalid-2",
            "pages-4294967295-1-invalid",
            "pages-4294967295-1-+2",
            "pages-0-1-2",
        ];
        for name in names {
            let dir = base.path().join(format!("temporalstore-rust-{name}"));
            std::fs::create_dir(&dir).unwrap();
            std::fs::write(dir.join("keep"), b"preserve").unwrap();
        }
        let report = sweep_dead_scratch_dirs(base.path());
        assert_eq!((report.removed, report.failed), (0, 0));
        for name in names {
            let dir = base.path().join(format!("temporalstore-rust-{name}"));
            assert_eq!(std::fs::read(dir.join("keep")).unwrap(), b"preserve");
        }
    }
}
