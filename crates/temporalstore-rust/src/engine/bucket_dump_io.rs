// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Bucket-dump manifest/install-marker file I/O helpers, split from engine.rs.
use super::*;
use crate::served_storage as storage;

/// How much of the manifest DIRECTORY one operation read off disk, counted rather than timed.
///
/// Every manifest embeds a whole-shard index image (`index_bytes`, see
/// `create_bucket_dump_manifest`), and `list_bucket_dump_manifests_at` reads each file WHOLE,
/// parses it WHOLE, and re-serialises it WHOLE to verify its checksum -- for callers that go on to
/// read one `u64` off one of them. So the cost of asking "which dump is newest" is proportional to
/// the corpus times the number of manifests on disk, and nothing in the question is.
///
/// THREAD-LOCAL, for the reason `shard_write_guard`'s tallies are: every test in this crate shares
/// a process, and a process-global counter would attribute another test's round to this one.
thread_local! {
    static MANIFEST_DIR_LISTINGS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static MANIFEST_FILE_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static MANIFEST_BYTES_READ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static MANIFEST_READS_UNDER_GUARD: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static MANIFEST_CHECKSUM_SERIALIZES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static MANIFEST_CHECKSUM_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static MANIFEST_CHECKSUM_CLONES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Listings served from the memo below, and listings that had to read and verify a file.
    static MANIFEST_PARSE_HITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static MANIFEST_PARSE_MISSES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// What the memo COSTS: owned copies handed to callers that need a value they can keep, and
    /// the bytes of index image in them. A memo that traded 115 MB of parsing for 115 MB of
    /// copying would be no fix at all, so the copies are counted beside the reads they replace.
    static MANIFEST_OWNED_COPIES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static MANIFEST_OWNED_COPY_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static MANIFEST_FILE_WRITES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static MANIFEST_BYTES_WRITTEN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static MANIFEST_WRITES_UNDER_GUARD: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Listings attributed to the source location that asked for one. 27 listings in a round is
    /// a number; 27 listings across eleven call sites is something someone can act on.
    static MANIFEST_LISTING_SITES: std::cell::RefCell<BTreeMap<String, u64>> =
        std::cell::RefCell::new(BTreeMap::new());
}

/// Every manifest-path counter at once.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct BucketDumpManifestIoCounts {
    pub dir_listings: u64,
    pub file_reads: u64,
    pub bytes_read: u64,
    pub reads_under_guard: u64,
    pub checksum_serializes: u64,
    pub checksum_bytes: u64,
    pub checksum_clones: u64,
    pub parse_hits: u64,
    pub parse_misses: u64,
    pub owned_copies: u64,
    pub owned_copy_bytes: u64,
    pub file_writes: u64,
    pub bytes_written: u64,
    pub writes_under_guard: u64,
}

/// Read the manifest-path counters for THIS thread.
pub fn bucket_dump_manifest_io_counts() -> BucketDumpManifestIoCounts {
    BucketDumpManifestIoCounts {
        dir_listings: MANIFEST_DIR_LISTINGS.with(|cell| cell.get()),
        file_reads: MANIFEST_FILE_READS.with(|cell| cell.get()),
        bytes_read: MANIFEST_BYTES_READ.with(|cell| cell.get()),
        reads_under_guard: MANIFEST_READS_UNDER_GUARD.with(|cell| cell.get()),
        checksum_serializes: MANIFEST_CHECKSUM_SERIALIZES.with(|cell| cell.get()),
        checksum_bytes: MANIFEST_CHECKSUM_BYTES.with(|cell| cell.get()),
        checksum_clones: MANIFEST_CHECKSUM_CLONES.with(|cell| cell.get()),
        parse_hits: MANIFEST_PARSE_HITS.with(|cell| cell.get()),
        parse_misses: MANIFEST_PARSE_MISSES.with(|cell| cell.get()),
        owned_copies: MANIFEST_OWNED_COPIES.with(|cell| cell.get()),
        owned_copy_bytes: MANIFEST_OWNED_COPY_BYTES.with(|cell| cell.get()),
        file_writes: MANIFEST_FILE_WRITES.with(|cell| cell.get()),
        bytes_written: MANIFEST_BYTES_WRITTEN.with(|cell| cell.get()),
        writes_under_guard: MANIFEST_WRITES_UNDER_GUARD.with(|cell| cell.get()),
    }
}

/// Which source locations asked for a manifest-directory listing, and how many each took.
pub fn bucket_dump_manifest_listing_sites() -> BTreeMap<String, u64> {
    MANIFEST_LISTING_SITES.with(|sites| sites.borrow().clone())
}

/// Zero them, so a probe measures one operation rather than a process.
pub fn reset_bucket_dump_manifest_io_counts() {
    MANIFEST_DIR_LISTINGS.with(|cell| cell.set(0));
    MANIFEST_FILE_READS.with(|cell| cell.set(0));
    MANIFEST_BYTES_READ.with(|cell| cell.set(0));
    MANIFEST_READS_UNDER_GUARD.with(|cell| cell.set(0));
    MANIFEST_CHECKSUM_SERIALIZES.with(|cell| cell.set(0));
    MANIFEST_CHECKSUM_BYTES.with(|cell| cell.set(0));
    MANIFEST_CHECKSUM_CLONES.with(|cell| cell.set(0));
    MANIFEST_PARSE_HITS.with(|cell| cell.set(0));
    MANIFEST_PARSE_MISSES.with(|cell| cell.set(0));
    MANIFEST_OWNED_COPIES.with(|cell| cell.set(0));
    MANIFEST_OWNED_COPY_BYTES.with(|cell| cell.set(0));
    // A probe measures ONE operation, so it starts with nothing remembered. Clearing only ever
    // costs a re-read, which is the direction this whole memo is built to fail in.
    clear_bucket_dump_manifest_parse_memo();
    MANIFEST_FILE_WRITES.with(|cell| cell.set(0));
    MANIFEST_BYTES_WRITTEN.with(|cell| cell.set(0));
    MANIFEST_WRITES_UNDER_GUARD.with(|cell| cell.set(0));
    MANIFEST_LISTING_SITES.with(|sites| sites.borrow_mut().clear());
}

pub(super) fn note_manifest_file_write(bytes: usize) {
    MANIFEST_FILE_WRITES.with(|cell| cell.set(cell.get().saturating_add(1)));
    MANIFEST_BYTES_WRITTEN.with(|cell| cell.set(cell.get().saturating_add(bytes as u64)));
    if crate::engine::shard_write_guard::any_shard_guard_held() {
        MANIFEST_WRITES_UNDER_GUARD.with(|cell| cell.set(cell.get().saturating_add(1)));
    }
}

/// Keep the CLONE in `bucket_dump_manifest_checksum`, as the code did before the in-place
/// version. The control arm: an assertion that the clone is gone is satisfied just as well by a
/// path that stopped computing a checksum, or did not run, so an arm in the same process on the
/// same fixture has to be able to produce a non-zero clone count.
#[cfg(test)]
thread_local! {
    static CHECKSUM_CLONES_MANIFEST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(crate) fn checksum_clones_manifest_for_test(clone: bool) {
    CHECKSUM_CLONES_MANIFEST.with(|cell| cell.set(clone));
}

#[cfg(test)]
fn checksum_should_clone() -> bool {
    CHECKSUM_CLONES_MANIFEST.with(|cell| cell.get())
}

#[cfg(not(test))]
fn checksum_should_clone() -> bool {
    false
}

pub(super) fn bucket_dump_manifest_dir(index_dir: &std::path::Path, shard_id: ShardId) -> PathBuf {
    bucket_dump_root(index_dir).join(format!("shard-{shard_id}"))
}

pub(super) fn bucket_dump_root(index_dir: &Path) -> PathBuf {
    let index_log_root = index_dir.join("indexlogs");
    if storage::is_served(&index_log_root) {
        index_log_root.join("slot-dumps")
    } else {
        index_dir.join("slot-dumps")
    }
}

pub(crate) fn import_local_bucket_dumps(index_dir: &Path) -> std::io::Result<()> {
    use std::io::ErrorKind;
    let local = index_dir.join("slot-dumps");
    let shards = match fs::read_dir(local) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let remote = bucket_dump_root(index_dir);
    let imported = remote.join(".local-import-complete");
    match storage::metadata(&imported) {
        Ok(_) => return Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => {},
        Err(error) => return Err(error),
    }

    let mut pending = Vec::new();
    for shard in shards {
        let shard = shard?;
        let name = shard.file_name();
        if !name.to_str().and_then(|name| name.strip_prefix("shard-"))
            .is_some_and(|id| id.parse::<ShardId>().is_ok()) || !shard.file_type()?.is_dir()
        {
            continue;
        }
        let remote_dir = remote.join(name);
        for entry in fs::read_dir(shard.path())? {
            let entry = entry?;
            let source = entry.path();
            let order = match source.extension().and_then(|extension| extension.to_str()) {
                Some("manifest") => 0,
                Some("marker") => 1,
                _ => continue,
            };
            if entry.file_type()?.is_file() {
                pending.push((order, source, remote_dir.join(entry.file_name())));
            }
        }
    }
    // Publish the manifests before their install markers.
    pending.sort_unstable();
    for (_, source, destination) in pending {
        match storage::metadata(&destination) {
            Ok(_) => continue,
            Err(error) if error.kind() == ErrorKind::NotFound => {},
            Err(error) => return Err(error),
        }
        atomic_write_bytes(&destination, &fs::read(source)?)?;
    }
    atomic_write_bytes(&imported, b"1")
}

pub(super) fn bucket_dump_manifest_path(
    index_dir: &std::path::Path,
    shard_id: ShardId,
    manifest_id: &str,
) -> PathBuf {
    bucket_dump_manifest_dir(index_dir, shard_id).join(format!("{manifest_id}.manifest"))
}

pub(super) fn bucket_dump_manifest_at(
    index_dir: &std::path::Path,
    shard_id: ShardId,
    manifest_id: &str,
) -> Result<Option<BucketDumpManifest>, std::io::Error> {
    let path = bucket_dump_manifest_path(index_dir, shard_id, manifest_id);
    if !storage::exists(&path) {
        return Ok(None);
    }
    decode_bucket_dump_manifest(&storage::read(path)?).map(Some)
}

pub(super) fn bucket_dump_install_marker_path(
    index_dir: &std::path::Path,
    marker: &BucketDumpInstallMarker,
) -> PathBuf {
    bucket_dump_manifest_dir(index_dir, marker.shard_id).join(format!(
        "{}.{}.{}.marker",
        marker.manifest_id, marker.phase, marker.created_unix_ms
    ))
}

pub(super) fn write_bucket_dump_install_marker(
    index_dir: &std::path::Path,
    marker: &BucketDumpInstallMarker,
) -> Result<(), std::io::Error> {
    let path = bucket_dump_install_marker_path(index_dir, marker);
    let bytes = encode_bucket_dump_install_marker(marker);
    // Install roll-forward recovery keys off these markers; write durably + atomically
    // so a crash cannot leave a torn/lost commit-phase marker (was a bare fs::write).
    atomic_write_bytes(&path, &bytes)
}

pub(super) fn bucket_dump_install_marker_files_at(
    index_dir: &std::path::Path,
    shard_id: ShardId,
) -> Result<Vec<(BucketDumpInstallMarker, PathBuf)>, std::io::Error> {
    let dir = bucket_dump_manifest_dir(index_dir, shard_id);
    let mut markers = Vec::new();
    if !storage::exists(&dir) {
        return Ok(markers);
    }
    for entry in storage::list(dir)? {
        let entry = entry?;
        if !entry
            .path()
            .extension()
            .and_then(|ext| ext.to_str())
            .map(|ext| ext == "marker")
            .unwrap_or(false)
        {
            continue;
        }
        let path = entry.path();
        let marker = decode_bucket_dump_install_marker(&storage::read(&path)?)?;
        markers.push((marker, path));
    }
    markers.sort_by_key(|(marker, _)| {
        (
            marker.index_log_sequence,
            marker.created_unix_ms,
            bucket_dump_install_phase_rank(&marker.phase),
        )
    });
    Ok(markers)
}

pub(super) fn list_bucket_dump_install_markers_at(
    index_dir: &std::path::Path,
    shard_id: ShardId,
) -> Result<Vec<BucketDumpInstallMarker>, std::io::Error> {
    Ok(bucket_dump_install_marker_files_at(index_dir, shard_id)?
        .into_iter()
        .map(|(marker, _)| marker)
        .collect())
}

pub(super) fn interrupted_bucket_dump_installs_at(
    index_dir: &std::path::Path,
    shard_id: ShardId,
) -> Result<Vec<BucketDumpInstallMarker>, std::io::Error> {
    let mut latest_by_manifest = BTreeMap::<String, BucketDumpInstallMarker>::new();
    for marker in list_bucket_dump_install_markers_at(index_dir, shard_id)? {
        let replace = latest_by_manifest
            .get(&marker.manifest_id)
            .map(|existing| {
                bucket_dump_install_phase_rank(&marker.phase)
                    > bucket_dump_install_phase_rank(&existing.phase)
                    || (bucket_dump_install_phase_rank(&marker.phase)
                        == bucket_dump_install_phase_rank(&existing.phase)
                        && marker.created_unix_ms > existing.created_unix_ms)
            })
            .unwrap_or(true);
        if replace {
            latest_by_manifest.insert(marker.manifest_id.clone(), marker);
        }
    }
    Ok(latest_by_manifest
        .into_values()
        .filter(|marker| marker.phase != "commit")
        .collect())
}

pub(super) fn remove_obsolete_bucket_dump_install_markers(
    index_dir: &std::path::Path,
    shard_id: ShardId,
    manifest_id: &str,
) -> Result<usize, std::io::Error> {
    let mut removed = 0usize;
    for (marker, path) in bucket_dump_install_marker_files_at(index_dir, shard_id)? {
        if marker.manifest_id == manifest_id
            && (marker.phase == "prepare" || marker.phase == "install")
            && storage::remove(path).is_ok()
        {
            removed = removed.saturating_add(1);
        }
    }
    Ok(removed)
}

pub(super) fn bucket_dump_install_phase_counts(
    markers: &[BucketDumpInstallMarker],
) -> (usize, usize, usize) {
    let mut prepared = 0usize;
    let mut installed = 0usize;
    let mut unknown = 0usize;
    for marker in markers {
        match marker.phase.as_str() {
            "prepare" => prepared = prepared.saturating_add(1),
            "install" => installed = installed.saturating_add(1),
            _ => unknown = unknown.saturating_add(1),
        }
    }
    (prepared, installed, unknown)
}

pub(super) fn bucket_dump_install_phase_rank(phase: &str) -> u8 {
    match phase {
        "prepare" => 1,
        "install" => 2,
        "commit" => 3,
        _ => 0,
    }
}

/// Manifests retained unconditionally: the NEWEST one, and nothing else.
///
/// Each manifest embeds a complete, self-contained index (`index_bytes`), and installing one
/// never walks the parent chain to reconstruct anything -- the chain is lineage metadata, not
/// a recovery path. So an ancestor is not needed to recover from its descendant.
///
/// This used to walk the whole parent chain. Because every manifest is created with its parent
/// set to the previous one, that retained every manifest ever written: `prunable` was always
/// empty, dump manifests grew without bound on disk, and the follower-cursor / raft-snapshot
/// guards were inert -- they can only hold back a manifest that would otherwise be pruned, so
/// their block counters were structurally stuck at zero.
///
/// Older images remain only for bucket coverage, the recovery anchor, or follower/snapshot
/// dependencies.
pub(super) fn retained_bucket_dump_manifest_ids<M>(manifests: &[M]) -> BTreeSet<String>
where
    M: std::borrow::Borrow<BucketDumpManifest>,
{
    // The newest manifest, PLUS any older one that is still the only dump covering some bucket.
    //
    // Reclaim advances its frontier only for buckets that have a manifest matching their current
    // generation. Keeping just the newest meant an ordinary cycle -- which dumps only the few
    // DIRTY buckets -- deleted the manifest covering everything else, and coverage collapsed to
    // those few. Seen on a live store: a round covering all 3,190 buckets let reclaim apply and the
    // log fall 806 -> 478 MB, then an ordinary cycle within the hour left `covered_slot_count: 0`
    // and a durable frontier of 0, so the log grew back and every cold start paid for it.
    //
    // Self-limiting: walking newest first, once a manifest covers everything, older ones add no
    // coverage and are pruned exactly as before.
    let mut ordered = manifests
        .iter()
        .map(std::borrow::Borrow::borrow)
        .collect::<Vec<_>>();
    ordered.sort_by_key(|manifest| {
        std::cmp::Reverse((manifest.index_log_sequence, manifest.created_unix_ms))
    });
    let mut retained = BTreeSet::new();
    let mut covered = BTreeSet::<u32>::new();
    for manifest in ordered {
        let adds_coverage = manifest
            .bucket_ids
            .iter()
            .any(|bucket| !covered.contains(bucket));
        // `retained.is_empty()` keeps the newest even when it covers nothing new, so the previous
        // guarantee -- there is always a most recent dump to anchor on -- is unchanged.
        if retained.is_empty() || adds_coverage {
            retained.insert(manifest.manifest_id.clone());
            covered.extend(manifest.bucket_ids.iter().copied());
        }
    }
    // Recovery chooses the highest WAL anchor, which need not be the newest index-log item.
    if let Some(manifest) = manifests.iter().map(std::borrow::Borrow::borrow).max_by_key(|m| {
        (m.wal_sequence, m.index_log_sequence, m.created_unix_ms)
    }) {
        retained.insert(manifest.manifest_id.clone());
    }
    retained
}

#[cfg(test)]
mod recovery_anchor_retention_tests {
    use super::*;
use crate::served_storage as storage;

    #[test]
    fn pruning_preserves_the_highest_wal_anchor_without_retaining_obsolete_images() {
        let image = |id: &str, wal_sequence, index_log_sequence| BucketDumpManifest {
            manifest_id: id.into(), wal_sequence, index_log_sequence,
            bucket_ids: vec![1], ..Default::default()
        };
        let mut images = vec![image("obsolete", 2, 1), image("recovery", 10, 2), image("newest", 3, 3)];
        assert_eq!(retained_bucket_dump_manifest_ids(&images),
            BTreeSet::from(["newest".into(), "recovery".into()]));
        images.push(image("advanced", 11, 4));
        assert_eq!(retained_bucket_dump_manifest_ids(&images), BTreeSet::from(["advanced".into()]));
        images.push(BucketDumpManifest { manifest_id: "empty".into(),
            index_log_sequence: 5, ..Default::default() });
        assert_eq!(retained_bucket_dump_manifest_ids(&images),
            BTreeSet::from(["advanced".into(), "empty".into()]));
    }
}

/// A cursor older than every manifest we kept: nothing retained can serve it. Named because the
/// prune plan produces it and the index-GC gate reads it, and a typo between the two would read as
/// "safe" rather than as a mistake.
pub(super) const FOLLOWER_PRECEDES_EVERY_MANIFEST: &str = "follower_cursor_precedes_every_manifest";
/// The same for a raft snapshot reference.
pub(super) const RAFT_SNAPSHOT_PRECEDES_EVERY_MANIFEST: &str =
    "raft_snapshot_precedes_every_manifest";

#[track_caller]
pub(super) fn bucket_dump_manifest_prune_plan_at(
    index_dir: &std::path::Path,
    shard_id: ShardId,
    follower_cursors: &[BucketDumpFollowerReplayCursor],
    raft_snapshot_refs: &[BucketDumpRaftSnapshotRef],
) -> Result<BucketDumpManifestPrunePlan, std::io::Error> {
    let manifests = list_bucket_dump_manifests_shared_at(index_dir, shard_id)?;
    bucket_dump_manifest_prune_plan_for_listing(shard_id, &manifests, follower_cursors, raft_snapshot_refs,
        || interrupted_bucket_dump_installs_at(index_dir, shard_id),
        || list_bucket_dump_install_markers_at(index_dir, shard_id))
}

pub(super) fn bucket_dump_manifest_prune_plan_for_listing(
    shard_id: ShardId,
    manifests: &[std::sync::Arc<BucketDumpManifest>],
    follower_cursors: &[BucketDumpFollowerReplayCursor],
    raft_snapshot_refs: &[BucketDumpRaftSnapshotRef],
    interrupted_markers: impl FnOnce() -> std::io::Result<Vec<BucketDumpInstallMarker>>,
    all_markers: impl FnOnce() -> std::io::Result<Vec<BucketDumpInstallMarker>>,
) -> Result<BucketDumpManifestPrunePlan, std::io::Error> {
    let mut retained = retained_bucket_dump_manifest_ids_memoised(manifests);
    let mut follower_blocks = Vec::new();
    let mut raft_snapshot_blocks = Vec::new();
    for cursor in follower_cursors
        .iter()
        .filter(|cursor| cursor.shard_id == shard_id)
    {
        let Some(anchor) = manifests.iter().rev().find(|manifest| {
            manifest.wal_sequence <= cursor.wal_sequence
                && manifest.index_log_sequence <= cursor.index_log_sequence
        }) else {
            // Behind every manifest: nothing kept can serve this follower. Pruning here throws
            // away its last chance of catching up from a dump and says nothing about it, so keep
            // the oldest -- the only one that could ever help -- and report it. Unconditionally:
            // the point is that the follower is unservable, not that anything extra was kept.
            if let Some(oldest) = manifests
                .iter()
                .min_by_key(|manifest| (manifest.wal_sequence, manifest.index_log_sequence))
            {
                retained.insert(oldest.manifest_id.clone());
                follower_blocks.push(BucketDumpFollowerRetentionBlock {
                    follower_id: cursor.follower_id.clone(),
                    manifest_id: oldest.manifest_id.clone(),
                    manifest_wal_sequence: oldest.wal_sequence,
                    manifest_index_log_sequence: oldest.index_log_sequence,
                    cursor_wal_sequence: cursor.wal_sequence,
                    cursor_index_log_sequence: cursor.index_log_sequence,
                    reason: FOLLOWER_PRECEDES_EVERY_MANIFEST.to_string(),
                });
            }
            continue;
        };
        // Record the dependency whether or not the manifest was already being kept. Gating this
        // push on `insert` answered "did this cursor keep something extra?" while every reader
        // takes it for "which cursors depend on a retained dump". The second cursor to anchor one
        // manifest got `false` and vanished -- and so did EVERY cursor anchored on the newest
        // manifest, which is retained unconditionally, which is the ordinary case. Worse, the two
        // loops share `retained`, so a follower and a snapshot anchoring the same manifest had
        // whichever ran first swallow the other, making the record depend on iteration order.
        //
        // `follower_cursor_retention_floor` is the MINIMUM cursor sequence across these blocks. An
        // omitted cursor reports a floor above the truth, and omitting them all reports 0. A floor
        // that forgets the follower furthest behind is worse than no floor at all.
        retained.insert(anchor.manifest_id.clone());
        follower_blocks.push(BucketDumpFollowerRetentionBlock {
            follower_id: cursor.follower_id.clone(),
            manifest_id: anchor.manifest_id.clone(),
            manifest_wal_sequence: anchor.wal_sequence,
            manifest_index_log_sequence: anchor.index_log_sequence,
            cursor_wal_sequence: cursor.wal_sequence,
            cursor_index_log_sequence: cursor.index_log_sequence,
            reason: "follower_cursor_anchor".to_string(),
        });
    }
    for snapshot in raft_snapshot_refs
        .iter()
        .filter(|snapshot| snapshot.shard_id == shard_id)
    {
        let Some(anchor) = manifests.iter().rev().find(|manifest| {
            manifest.wal_sequence <= snapshot.wal_sequence
                && manifest.index_log_sequence <= snapshot.index_log_sequence
        }) else {
            // As above: a snapshot reference older than every manifest cannot be served by any of
            // them, and the operator needs to know that rather than have it pruned in silence.
            if let Some(oldest) = manifests
                .iter()
                .min_by_key(|manifest| (manifest.wal_sequence, manifest.index_log_sequence))
            {
                retained.insert(oldest.manifest_id.clone());
                raft_snapshot_blocks.push(BucketDumpRaftSnapshotRetentionBlock {
                    snapshot_id: snapshot.snapshot_id.clone(),
                    manifest_id: oldest.manifest_id.clone(),
                    manifest_wal_sequence: oldest.wal_sequence,
                    manifest_index_log_sequence: oldest.index_log_sequence,
                    snapshot_wal_sequence: snapshot.wal_sequence,
                    snapshot_index_log_sequence: snapshot.index_log_sequence,
                    last_included_index: snapshot.last_included_index,
                    last_included_term: snapshot.last_included_term,
                    reason: RAFT_SNAPSHOT_PRECEDES_EVERY_MANIFEST.to_string(),
                });
            }
            continue;
        };
        // As above: the record is of which snapshot references depend on a retained dump, not
        // of which ones kept an extra one.
        retained.insert(anchor.manifest_id.clone());
        raft_snapshot_blocks.push(BucketDumpRaftSnapshotRetentionBlock {
            snapshot_id: snapshot.snapshot_id.clone(),
            manifest_id: anchor.manifest_id.clone(),
            manifest_wal_sequence: anchor.wal_sequence,
            manifest_index_log_sequence: anchor.index_log_sequence,
            snapshot_wal_sequence: snapshot.wal_sequence,
            snapshot_index_log_sequence: snapshot.index_log_sequence,
            last_included_index: snapshot.last_included_index,
            last_included_term: snapshot.last_included_term,
            reason: "raft_snapshot_anchor".to_string(),
        });
    }
    // EVERY RETAINED MANIFEST KEEPS THE MANIFESTS IT BUILDS ON. A delta is not installable without
    // its base, so the anchors chosen above are closed under `base_manifest_id`. A chain that cannot
    // be resolved keeps EVERY manifest: a smaller set is exactly the bug this closes.
    let links = manifests.iter().map(|manifest| ChainLink::of(manifest)).collect::<Vec<_>>();
    let anchors = retained.iter().cloned().collect::<Vec<_>>();
    for anchor in anchors {
        match chain_to_retain(&links, &anchor) {
            Ok(chain) => retained.extend(chain),
            Err(_) => {
                retained.extend(manifests.iter().map(|manifest| manifest.manifest_id.clone()));
                break;
            }
        }
    }
    let interrupted = interrupted_markers()?
        .into_iter()
        .map(|marker| marker.manifest_id)
        .collect::<BTreeSet<_>>();
    let manifest_ids = manifests
        .iter()
        .map(|manifest| manifest.manifest_id.clone())
        .collect::<BTreeSet<_>>();
    let mut prunable_manifest_ids = Vec::new();
    let mut blocked_manifest_ids = Vec::new();
    for manifest in manifests {
        if retained.contains(&manifest.manifest_id) {
            continue;
        }
        if interrupted.contains(&manifest.manifest_id) {
            blocked_manifest_ids.push(manifest.manifest_id.clone());
        } else {
            prunable_manifest_ids.push(manifest.manifest_id.clone());
        }
    }
    let prunable_marker_manifest_ids = all_markers()?
        .into_iter()
        .map(|marker| marker.manifest_id)
        .filter(|manifest_id| {
            !retained.contains(manifest_id)
                && !interrupted.contains(manifest_id)
                && (prunable_manifest_ids.iter().any(|id| id == manifest_id)
                    || !manifest_ids.contains(manifest_id))
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let mut reasons = Vec::new();
    if !prunable_manifest_ids.is_empty() {
        reasons.push("obsolete_slot_dump_manifest".to_string());
    }
    if !prunable_marker_manifest_ids.is_empty() {
        reasons.push("obsolete_slot_dump_marker".to_string());
    }
    if !blocked_manifest_ids.is_empty() {
        reasons.push("interrupted_install_blocks_prune".to_string());
    }
    if !follower_blocks.is_empty() {
        reasons.push("follower_cursor_blocks_prune".to_string());
    }
    if !raft_snapshot_blocks.is_empty() {
        reasons.push("raft_snapshot_blocks_prune".to_string());
    }
    Ok(BucketDumpManifestPrunePlan {
        shard_id,
        retained_manifest_ids: retained.into_iter().collect(),
        prunable_manifest_ids,
        prunable_marker_manifest_ids,
        blocked_manifest_ids,
        follower_blocks,
        raft_snapshot_blocks,
        reasons,
    })
}

/// WHICH BYTES A PARSED MANIFEST CAME FROM.
///
/// The memo below is keyed on this rather than on a generation number that mutation sites are
/// trusted to bump, because the set of things that change this directory is NOT closed: the prune
/// removes manifests from two sites, the detach phase from a third, and three test helpers delete
/// manifest files directly. A key the FILESYSTEM reports needs none of them to cooperate -- an
/// add, a removal and a rewrite each change what `read_dir` yields or what a `stat` says about it.
#[derive(Clone, Copy, PartialEq, Eq)]
struct ManifestFileIdentity {
    len: u64,
    mtime: std::time::SystemTime,
    ino: u64,
}

fn manifest_file_identity(metadata: &storage::StorageMetadata) -> Option<ManifestFileIdentity> {
    Some(ManifestFileIdentity {
        len: metadata.len(),
        mtime: metadata.modified().ok()?,
        ino: metadata.identity().1,
    })
}

struct MemoisedManifest {
    identity: ManifestFileIdentity,
    manifest: std::sync::Arc<BucketDumpManifest>,
}

/// MANIFESTS THIS THREAD HAS ALREADY READ WHOLE, PARSED WHOLE AND CHECKSUM-VERIFIED.
///
/// Keyed manifest directory -> file path -> the bytes it was parsed from.
///
/// PER THREAD, like the counters above and for a stronger reason than they have: nothing about
/// this memo's soundness comes from sharing it. Every listing re-reads the directory and re-stats
/// every entry, so a thread that has never seen a manifest simply reads it, and a thread that has
/// re-checks it against the filesystem before serving it. Keeping it thread-local costs a warm-up
/// per thread and buys three things -- no lock on the listing path, no poisoning case to reason
/// about, and no way for one thread's probe to clear or inflate another's while the suite runs
/// them side by side.
///
/// NOT PERSISTED, and deliberately: the first listing on a fresh thread in a fresh process reads
/// and verifies every manifest on disk, so nothing about a crash-orphaned or externally-edited
/// manifest can be inherited across a restart.
thread_local! {
    static MANIFEST_PARSE_MEMO: std::cell::RefCell<
        BTreeMap<PathBuf, BTreeMap<PathBuf, MemoisedManifest>>,
    > = std::cell::RefCell::new(BTreeMap::new());
}

/// Serve a manifest ONLY if the directory entry still describes the bytes it was parsed from.
fn memoised_manifest(
    dir: &std::path::Path,
    path: &std::path::Path,
    identity: ManifestFileIdentity,
) -> Option<std::sync::Arc<BucketDumpManifest>> {
    if !manifest_parse_memo_enabled() {
        return None;
    }
    MANIFEST_PARSE_MEMO.with(|memo| {
        let memo = memo.borrow();
        let entry = memo.get(dir)?.get(path)?;
        (entry.identity == identity).then(|| entry.manifest.clone())
    })
}

/// RAISE the claim, and only for a manifest that passed the same checksum the listing always ran.
fn remember_manifest(
    dir: &std::path::Path,
    path: &std::path::Path,
    identity: ManifestFileIdentity,
    manifest: &std::sync::Arc<BucketDumpManifest>,
) {
    if !manifest_parse_memo_enabled() {
        return;
    }
    MANIFEST_PARSE_MEMO.with(|memo| {
        memo.borrow_mut()
            .entry(dir.to_path_buf())
            .or_default()
            .insert(
                path.to_path_buf(),
                MemoisedManifest {
                    identity,
                    manifest: manifest.clone(),
                },
            );
    });
}

struct PublishedCaptureFacts {
    identity: ManifestFileIdentity,
    checksum: String,
    digests: BTreeMap<u32, super::storage_reporting::BucketFingerprintDigest>,
    wal_floor: Option<u64>,
}

thread_local! {
    static PUBLISHED_CAPTURE_FACTS: std::cell::RefCell<
        BTreeMap<PathBuf, BTreeMap<PathBuf, PublishedCaptureFacts>>,
    > = std::cell::RefCell::new(BTreeMap::new());
}

/// Retain small owner facts, not another copy of the manifest's whole-shard image.
/// The listing must still read and checksum-verify the exact published document.
#[cfg(test)]
pub(super) fn remember_published_capture(
    index_dir: &Path,
    manifest: &BucketDumpManifest,
    metadata: Option<&std::fs::Metadata>,
    mut digests: BTreeMap<u32, super::storage_reporting::BucketFingerprintDigest>,
    wal_floor: Option<u64>,
) {
    if !manifest_parse_memo_enabled() {
        return;
    }
    let Some(identity) = metadata.cloned().map(storage::StorageMetadata::of_file)
        .as_ref().and_then(manifest_file_identity) else { return; };
    let path = bucket_dump_manifest_path(index_dir, manifest.shard_id, &manifest.manifest_id);
    let Some(dir) = path.parent().map(Path::to_path_buf) else { return; };
    let coverage = manifest.bucket_ids.iter().copied().collect::<BTreeSet<_>>();
    digests.retain(|bucket, _| coverage.contains(bucket));
    PUBLISHED_CAPTURE_FACTS.with(|memo| {
        memo.borrow_mut().entry(dir).or_default().insert(path,
            PublishedCaptureFacts { identity, checksum: manifest.checksum.clone(), digests, wal_floor });
    });
}

fn adopt_published_capture(
    dir: &Path,
    path: &Path,
    identity: ManifestFileIdentity,
    manifest: &std::sync::Arc<BucketDumpManifest>,
) {
    let facts = PUBLISHED_CAPTURE_FACTS.with(|memo| {
        let mut memo = memo.borrow_mut();
        let entries = memo.get_mut(dir)?;
        let facts = entries.remove(path);
        if entries.is_empty() { memo.remove(dir); }
        facts
    });
    let Some(facts) = facts else { return; };
    // A stat-before-read can observe an old inode before reading its replacement.
    // Bind the facts to the verified document too, not just to the stat result.
    if facts.identity != identity || facts.checksum != manifest.checksum || manifest.checksum.is_empty() {
        return;
    }
    manifest_digests_memoised(manifest.shard_id, manifest, || Some(facts.digests));
    let _ = manifest_wal_floor_memoised(manifest, || Ok(facts.wal_floor));
}

/// Bound the memo by the directory it describes, so a pruned manifest cannot be remembered for
/// ever: a listing that saw the whole directory drops everything the directory no longer holds.
fn retain_memoised_manifests(dir: &std::path::Path, present: &std::collections::BTreeSet<PathBuf>) {
    MANIFEST_PARSE_MEMO.with(|memo| {
        let mut memo = memo.borrow_mut();
        if let Some(entries) = memo.get_mut(dir) {
            entries.retain(|path, _| present.contains(path));
            if entries.is_empty() {
                memo.remove(dir);
            }
        }
    });
    PUBLISHED_CAPTURE_FACTS.with(|memo| {
        let mut memo = memo.borrow_mut();
        if let Some(entries) = memo.get_mut(dir) {
            entries.retain(|path, _| present.contains(path));
            if entries.is_empty() { memo.remove(dir); }
        }
    });
}

/// How many manifests THIS THREAD's memo is holding, across every directory.
///
/// Each one keeps a whole manifest alive, index image included, so "the memo is bounded by what
/// is on disk" is a memory claim and not only a tidiness one -- without it a store that prunes a
/// manifest an hour would keep every one of them resident for the life of the process.
pub fn bucket_dump_manifest_memo_len() -> usize {
    MANIFEST_PARSE_MEMO.with(|memo| memo.borrow().values().map(BTreeMap::len).sum())
}

pub(super) fn clear_bucket_dump_manifest_parse_memo() {
    MANIFEST_PARSE_MEMO.with(|memo| memo.borrow_mut().clear());
    MANIFEST_DIGEST_MEMO.with(|memo| memo.borrow_mut().clear());
    MANIFEST_WAL_FLOOR_MEMO.with(|memo| memo.borrow_mut().clear());
    PUBLISHED_CAPTURE_FACTS.with(|memo| memo.borrow_mut().clear());
    RETAINED_IDS_MEMO.with(|memo| memo.borrow_mut().clear());
}

type ManifestWalFloor = Result<Option<u64>, ()>;

thread_local! {
    static MANIFEST_WAL_FLOOR_MEMO: std::cell::RefCell<Vec<(std::sync::Weak<BucketDumpManifest>, ManifestWalFloor)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Like the digest memo, a retained allocation identifies immutable manifest bytes.
pub(super) fn manifest_wal_floor_memoised(
    manifest: &std::sync::Arc<BucketDumpManifest>,
    compute: impl FnOnce() -> ManifestWalFloor,
) -> ManifestWalFloor {
    let enabled = manifest_parse_memo_enabled();
    let allocation = std::sync::Arc::downgrade(manifest);
    if enabled {
        let cached = MANIFEST_WAL_FLOOR_MEMO.with(|memo| {
            let mut memo = memo.borrow_mut();
            memo.retain(|(manifest, _)| manifest.strong_count() > 0);
            memo.iter()
                .find(|(held, _)| std::sync::Weak::ptr_eq(held, &allocation))
                .map(|(_, floor)| *floor)
        });
        if let Some(floor) = cached {
            return floor;
        }
    }
    let floor = compute();
    if enabled {
        MANIFEST_WAL_FLOOR_MEMO.with(|memo| memo.borrow_mut().push((allocation, floor)));
    }
    floor
}

struct ManifestDigestEntry {
    shard_id: ShardId,
    /// Held, not just compared: the address is the key, and an address can only be reused once its
    /// allocation is freed, which this reference prevents for as long as the entry exists.
    manifest: std::sync::Arc<BucketDumpManifest>,
    digests:
        Option<std::sync::Arc<BTreeMap<u32, super::storage_reporting::BucketFingerprintDigest>>>,
}

/// THE FINGERPRINT DIGESTS OF MANIFESTS THIS THREAD HAS ALREADY DECODED.
///
/// The reclaim plan needs, per bucket, a digest of what a manifest's index image says the bucket
/// held, and getting it means decoding the image whole. A manifest is never rewritten
/// (`persist_bucket_dump_manifest` writes temp + rename under an id carrying its creation time), and
/// the listing above hands out the SAME `Arc` for as long as the file's length, mtime and inode are
/// unchanged -- so the allocation is an identity for the bytes, and what was computed from it once
/// is what any later call would compute. The plan used to decode every manifest it consulted, on
/// every call, and a drained shard consults all of them.
///
/// BOUNDED BY THE LISTING MEMO. An entry survives only while something other than this memo holds
/// its manifest (the parse memo, or a caller mid-plan); the first call after the last of those lets
/// go drops it, so a pruned manifest's digests do not outlive it.
///
/// A digest is 16 bytes per bucket. The lines they stand for were a string per live block.
thread_local! {
    static MANIFEST_DIGEST_MEMO: std::cell::RefCell<Vec<ManifestDigestEntry>> =
        const { std::cell::RefCell::new(Vec::new()) };
    static MANIFEST_DIGEST_HITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static MANIFEST_DIGEST_MISSES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Digests describe only the owners in `bucket_ids`, not every owner in the embedded shard image.
/// `compute` runs only for a manifest this thread has not computed for, and its answer -- including
/// "this manifest cannot be fingerprinted" -- is kept with the manifest.
pub(super) fn manifest_digests_memoised(
    shard_id: ShardId,
    manifest: &std::sync::Arc<BucketDumpManifest>,
    compute: impl FnOnce() -> Option<BTreeMap<u32, super::storage_reporting::BucketFingerprintDigest>>,
) -> Option<std::sync::Arc<BTreeMap<u32, super::storage_reporting::BucketFingerprintDigest>>> {
    let enabled = manifest_parse_memo_enabled();
    if enabled {
        let hit = MANIFEST_DIGEST_MEMO.with(|memo| {
            let mut memo = memo.borrow_mut();
            // Only this memo holds it: nothing can ask for it again.
            memo.retain(|entry| std::sync::Arc::strong_count(&entry.manifest) > 1);
            memo.iter()
                .find(|entry| {
                    entry.shard_id == shard_id && std::sync::Arc::ptr_eq(&entry.manifest, manifest)
                })
                .map(|entry| entry.digests.clone())
        });
        if let Some(digests) = hit {
            MANIFEST_DIGEST_HITS.with(|cell| cell.set(cell.get().saturating_add(1)));
            return digests;
        }
    }
    MANIFEST_DIGEST_MISSES.with(|cell| cell.set(cell.get().saturating_add(1)));
    let digests = compute().map(std::sync::Arc::new);
    if enabled {
        MANIFEST_DIGEST_MEMO.with(|memo| {
            memo.borrow_mut().push(ManifestDigestEntry {
                shard_id,
                manifest: manifest.clone(),
                digests: digests.clone(),
            });
        });
    }
    digests
}

/// How many manifest digest lookups this thread served from memory, and how many computed.
pub fn manifest_digest_memo_counts() -> (u64, u64) {
    (
        MANIFEST_DIGEST_HITS.with(std::cell::Cell::get),
        MANIFEST_DIGEST_MISSES.with(std::cell::Cell::get),
    )
}

/// Zero the two counts, so a probe measures a round rather than a thread's history.
pub fn reset_manifest_digest_memo_counts() {
    MANIFEST_DIGEST_HITS.with(|cell| cell.set(0));
    MANIFEST_DIGEST_MISSES.with(|cell| cell.set(0));
}

struct RetainedIdsEntry {
    /// Held, not just compared, so the addresses stay this list's identity for as long as the entry
    /// exists (the digest memo above argues the same).
    manifests: Vec<std::sync::Arc<BucketDumpManifest>>,
    retained: BTreeSet<String>,
}

/// WHICH MANIFESTS THE SHARD KEEPS, FOR A LIST OF MANIFESTS THIS THREAD HAS ALREADY SEEN.
///
/// `retained_bucket_dump_manifest_ids` walks the manifests newest first and builds the set of every
/// bucket they cover, so one call costs a set insert per bucket per retained manifest. It is a pure
/// function of the manifests' content, a manifest is never rewritten, and the listing hands out the
/// same `Arc` for as long as the file is unchanged -- so the same list of allocations is the same
/// answer. The plan asked it on every round of a drained shard, where nothing moves: about half of
/// one quiet round's instructions at a thousand keys.
///
/// A NEW MANIFEST, A PRUNED ONE, OR A REWRITTEN FILE IS A DIFFERENT LIST and misses. An entry lives
/// only while something other than this memo holds every one of its manifests, the same bound the
/// digest memo has.
thread_local! {
    static RETAINED_IDS_MEMO: std::cell::RefCell<Vec<RetainedIdsEntry>> =
        const { std::cell::RefCell::new(Vec::new()) };
    static RETAINED_IDS_HITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static RETAINED_IDS_MISSES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

pub(super) fn retained_bucket_dump_manifest_ids_memoised(
    manifests: &[std::sync::Arc<BucketDumpManifest>],
) -> BTreeSet<String> {
    let enabled = manifest_parse_memo_enabled();
    if enabled {
        let hit = RETAINED_IDS_MEMO.with(|memo| {
            let mut memo = memo.borrow_mut();
            memo.retain(|entry| {
                entry
                    .manifests
                    .iter()
                    .all(|manifest| std::sync::Arc::strong_count(manifest) > 1)
            });
            memo.iter()
                .find(|entry| {
                    entry.manifests.len() == manifests.len()
                        && entry
                            .manifests
                            .iter()
                            .zip(manifests)
                            .all(|(held, asked)| std::sync::Arc::ptr_eq(held, asked))
                })
                .map(|entry| entry.retained.clone())
        });
        if let Some(retained) = hit {
            RETAINED_IDS_HITS.with(|cell| cell.set(cell.get().saturating_add(1)));
            return retained;
        }
    }
    RETAINED_IDS_MISSES.with(|cell| cell.set(cell.get().saturating_add(1)));
    let retained = retained_bucket_dump_manifest_ids(manifests);
    if enabled {
        RETAINED_IDS_MEMO.with(|memo| {
            memo.borrow_mut().push(RetainedIdsEntry {
                manifests: manifests.to_vec(),
                retained: retained.clone(),
            });
        });
    }
    retained
}

/// How many retained-set lookups this thread served from memory, and how many computed.
pub fn retained_ids_memo_counts() -> (u64, u64) {
    (
        RETAINED_IDS_HITS.with(std::cell::Cell::get),
        RETAINED_IDS_MISSES.with(std::cell::Cell::get),
    )
}

/// Zero the two counts, so a probe measures a round rather than a thread's history.
pub fn reset_retained_ids_memo_counts() {
    RETAINED_IDS_HITS.with(|cell| cell.set(0));
    RETAINED_IDS_MISSES.with(|cell| cell.set(0));
}
#[cfg(test)]
thread_local! {
    static MANIFEST_PARSE_MEMO_OFF: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn manifest_parse_memo_enabled() -> bool {
    #[cfg(test)]
    {
        !MANIFEST_PARSE_MEMO_OFF.with(|cell| cell.get())
    }
    #[cfg(not(test))]
    {
        true
    }
}

/// THE CONTROL ARM. "The round read two manifests" is satisfied just as well by a round that
/// stopped listing, or by a fixture with nothing on disk, so a test has to be able to run the
/// same round in the same process on the same fixture the way it ran before the memo existed.
#[cfg(test)]
pub struct ManifestParseMemoOff;

#[cfg(test)]
impl ManifestParseMemoOff {
    pub fn new() -> Self {
        clear_bucket_dump_manifest_parse_memo();
        MANIFEST_PARSE_MEMO_OFF.with(|cell| cell.set(true));
        Self
    }
}

#[cfg(test)]
impl Drop for ManifestParseMemoOff {
    fn drop(&mut self) {
        MANIFEST_PARSE_MEMO_OFF.with(|cell| cell.set(false));
        clear_bucket_dump_manifest_parse_memo();
    }
}

/// EVERY VALID MANIFEST IN THE SHARD'S DUMP DIRECTORY, SHARED.
///
/// The directory is still listed on every call -- that is control flow and this does not change
/// it. What it stops repeating is the part that is proportional to the STORE: reading a whole
/// manifest off disk, parsing it whole, and re-serialising it whole to verify its checksum, for a
/// file this process already read and verified and that has not changed since.
///
/// WHICH DIRECTION IT FAILS. Stale-EARLY, in every case. An entry that cannot be stat-ed, an
/// entry whose length, mtime or inode differs by so much as a nanosecond, a thread that has not
/// seen it before, a cleared memo and a fresh process all produce a full read, parse and verify
/// -- which is exactly
/// what this function did before, and costs a wasted read. It cannot fail stale-LATE unless the
/// filesystem reports the same length, mtime AND inode for different bytes at the same path, and
/// a manifest is never rewritten in place: `persist_bucket_dump_manifest` writes temp+rename
/// under an id containing its own creation time.
///
/// WHY THE CHECKSUM OBJECTION DOES NOT APPLY. Nothing here parses less of a manifest than before.
/// Every manifest this returns was read whole and had its checksum verified whole, on the listing
/// that first saw those bytes; a manifest that failed either is skipped exactly as before AND is
/// never remembered. The on-disk format is untouched.
#[track_caller]
pub(super) fn list_bucket_dump_manifests_shared_at(
    index_dir: &std::path::Path,
    shard_id: ShardId,
) -> Result<Vec<std::sync::Arc<BucketDumpManifest>>, std::io::Error> {
    #[cfg(test)]
    if FAIL_MANIFEST_LISTING_FOR_TEST.with(std::cell::Cell::get) {
        return Err(std::io::Error::other("injected dump manifest listing failure"));
    }
    list_bucket_dump_manifests_with_policy_at(index_dir, shard_id, false)
}

#[cfg(test)]
thread_local! {
    /// Fails this thread's dump manifest listings (`fail_dump_manifest_listing_for_test`).
    pub(super) static FAIL_MANIFEST_LISTING_FOR_TEST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

// Slabs belong to the store, including dumps for shards that are not loaded.
pub(super) fn list_reclaim_manifests_at(
    index_dir: &std::path::Path,
) -> Result<Vec<std::sync::Arc<BucketDumpManifest>>, std::io::Error> {
    let entries = match storage::list(bucket_dump_root(index_dir)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut manifests = Vec::new();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str().and_then(|name| name.strip_prefix("shard-")) else {
            continue;
        };
        let shard_id = name
            .parse::<ShardId>()
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
        if name != shard_id.to_string() || !entry.file_type()?.is_dir() {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData,
                "noncanonical shard directory in the stored export census"));
        }
        manifests.extend(list_bucket_dump_manifests_with_policy_at(
            index_dir, shard_id, true,
        )?);
    }
    Ok(manifests)
}

#[track_caller]
fn list_bucket_dump_manifests_with_policy_at(
    index_dir: &std::path::Path,
    shard_id: ShardId,
    strict: bool,
) -> Result<Vec<std::sync::Arc<BucketDumpManifest>>, std::io::Error> {
    MANIFEST_DIR_LISTINGS.with(|cell| cell.set(cell.get().saturating_add(1)));
    {
        let caller = std::panic::Location::caller();
        let site = format!("{}:{}", caller.file(), caller.line());
        MANIFEST_LISTING_SITES.with(|sites| {
            *sites.borrow_mut().entry(site).or_insert(0) += 1;
        });
    }
    let dir = bucket_dump_manifest_dir(index_dir, shard_id);
    let mut manifests = Vec::new();
    let entries = match storage::list(&dir) {
        Ok(entries) => entries,
        Err(error) if !strict && error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(manifests)
        }
        Err(error) => return Err(error),
    };
    let mut present = std::collections::BTreeSet::new();
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        if !path
            .extension()
            .and_then(|ext| ext.to_str())
            .map(|ext| ext == "manifest")
            .unwrap_or(false)
        {
            continue;
        }
        if strict && !entry.file_type()?.is_file() {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData,
                "a stored export must be a regular manifest file"));
        }
        present.insert(path.clone());
        // STAT BEFORE READ, and not the other way round. Stat-after would key bytes read at T
        // under an identity taken at T+1, so a file rewritten in between would be served from the
        // memo for ever after -- stale-LATE. Stat-before can only key NEW bytes under an OLD
        // identity, which the next listing sees as a miss and re-reads.
        let identity = entry
            .metadata()
            .ok()
            .as_ref()
            .and_then(manifest_file_identity);
        if let Some(identity) = identity.filter(|_| !strict) {
            if let Some(manifest) = memoised_manifest(&dir, &path, identity) {
                adopt_published_capture(&dir, &path, identity, &manifest);
                MANIFEST_PARSE_HITS.with(|cell| cell.set(cell.get().saturating_add(1)));
                manifests.push(manifest);
                continue;
            }
        }
        // Counted HERE rather than after the read, so an entry that is unreadable or unparseable
        // still registers as work this listing had to do -- `continue` below must not skip it.
        MANIFEST_PARSE_MISSES.with(|cell| cell.set(cell.get().saturating_add(1)));
        // A torn (crash-interrupted) or bit-rotted manifest must NOT fail the whole
        // listing -- previously `?` on parse turned one bad file into an empty listing,
        // which on load silently dropped all dumped state. Skip unreadable/unparseable
        // files and reject checksum mismatches, keeping every valid manifest.
        let bytes = match storage::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if strict => return Err(error),
            Err(_) => continue,
        };
        MANIFEST_FILE_READS.with(|cell| cell.set(cell.get().saturating_add(1)));
        MANIFEST_BYTES_READ.with(|cell| cell.set(cell.get().saturating_add(bytes.len() as u64)));
        if crate::engine::shard_write_guard::any_shard_guard_held() {
            MANIFEST_READS_UNDER_GUARD.with(|cell| cell.set(cell.get().saturating_add(1)));
        }
        let mut manifest = match decode_bucket_dump_manifest(&bytes) {
            Ok(manifest) => manifest,
            Err(error) if strict => {
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, error))
            }
            Err(_) => continue,
        };
        if strict && (manifest.shard_id != shard_id || manifest.manifest_id.is_empty()
            || manifest.checksum.is_empty()
            || path.file_name().and_then(|name| name.to_str()) != Some(format!("{}.manifest", manifest.manifest_id).as_str()))
        {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData,
                "stored export does not match its named shard and file identity"));
        }
        if !manifest.checksum.is_empty() {
            // IN PLACE. The value is owned here, so the checksum payload can be produced by
            // borrowing it with the field emptied and putting the field back -- byte-identical
            // to what the clone produced, without copying the whole-shard index image and every
            // bucket summary once per manifest per listing.
            match bucket_dump_manifest_checksum_in_place(&mut manifest) {
                Ok(expected) if expected == manifest.checksum => {}
                _ if strict => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "dump manifest checksum mismatch",
                    ))
                }
                _ => continue,
            }
        }
        let manifest = std::sync::Arc::new(manifest);
        if let Some(identity) = identity {
            remember_manifest(&dir, &path, identity, &manifest);
            adopt_published_capture(&dir, &path, identity, &manifest);
        }
        manifests.push(manifest);
    }
    retain_memoised_manifests(&dir, &present);
    manifests.sort_by_key(|manifest| (manifest.index_log_sequence, manifest.created_unix_ms));
    Ok(manifests)
}

/// The same listing as OWNED values, for callers that keep or mutate one.
///
/// This is what the memo costs, and it is counted: a caller that needs a value it can keep takes
/// a copy of the whole document, index image included. `try_unwrap` makes that copy only when the
/// memo really is holding the manifest -- an uncached listing hands over the one it just parsed.
#[track_caller]
pub(super) fn list_bucket_dump_manifests_at(
    index_dir: &std::path::Path,
    shard_id: ShardId,
) -> Result<Vec<BucketDumpManifest>, std::io::Error> {
    Ok(list_bucket_dump_manifests_shared_at(index_dir, shard_id)?
        .into_iter()
        .map(own_memoised_manifest)
        .collect())
}

/// Take an owned manifest out of a shared one, counting the copy when one is made.
fn own_memoised_manifest(manifest: std::sync::Arc<BucketDumpManifest>) -> BucketDumpManifest {
    match std::sync::Arc::try_unwrap(manifest) {
        Ok(manifest) => manifest,
        Err(shared) => {
            MANIFEST_OWNED_COPIES.with(|cell| cell.set(cell.get().saturating_add(1)));
            MANIFEST_OWNED_COPY_BYTES
                .with(|cell| cell.set(cell.get().saturating_add(shared.index_bytes.len() as u64)));
            (*shared).clone()
        }
    }
}

/// The NEWEST manifest, where newest means furthest along the INDEX LOG.
///
/// This answers "which dump describes the shard's most recent shape" -- which manifest the next
/// one descends from, which slabs are still named, how far behind the dump cadence has fallen.
/// It is NOT the right answer to "which durable checkpoint should a load recover from": see
/// `durable_recovery_bucket_dump_manifest_at` below, and do not substitute one for the other.
#[track_caller]
pub(super) fn latest_bucket_dump_manifest_at(
    index_dir: &std::path::Path,
    shard_id: ShardId,
) -> Option<BucketDumpManifest> {
    latest_bucket_dump_manifest_shared_at(index_dir, shard_id).map(own_memoised_manifest)
}

/// The same manifest, SHARED -- for the round's read sites, which only read fields off it.
///
/// A caller that takes this owned forces a copy of the whole document out of the memo, index
/// image and all, which is the one cost the memo adds. Measured over one round at 20,000 records,
/// the owned form cost 19 copies carrying 25,064,325 B; every site that moves to this one
/// removes its share of that.
///
/// "Latest" is the last entry of the listing, which is ordered by index-log sequence. That is the
/// newest manifest to be written, not the one with the highest WAL anchor (see
/// `durable_recovery_bucket_dump_manifest_at`), so a caller that needs the manifest to recover from must not use
/// this; one that needs only the size of the newest image, as the index stage's dump floor does,
/// can.
#[track_caller]
pub(super) fn latest_bucket_dump_manifest_shared_at(
    index_dir: &std::path::Path,
    shard_id: ShardId,
) -> Option<std::sync::Arc<BucketDumpManifest>> {
    list_bucket_dump_manifests_shared_at(index_dir, shard_id)
        .ok()?
        .into_iter()
        .last()
}

/// The manifest a LOAD must recover from: the one carrying the highest WAL anchor.
///
/// WHY THIS IS NOT `latest_bucket_dump_manifest_at`. A manifest carries two sequences and they
/// are minted from two different places (`create_bucket_dump_manifest`):
///
///   * `index_log_sequence` is the live index-log tail, which only ever grows;
///   * `wal_sequence` is the anchor INSIDE the index bytes the manifest embeds -- deliberately
///     not the live WAL tail, because under `MATRIXARK_BULK_INGEST` the mint site reads the
///     FROZEN BASE FILE (`load_served_index_bytes`) while the live index runs ahead.
///
/// Nothing couples them, and one env flag is enough to invert them. Measured on one shard in one
/// process, dumping either side of setting `MATRIXARK_BULK_INGEST=1`:
///
/// ```text
///     ils=1 wal=1      (seed, flushed)
///     ils=6 wal=9      (after the expiry cycle -- the live index, anchored at 9)
///     ils=6 wal=1      (the same shard under bulk ingest -- the base FILE, anchored at 1)
/// ```
///
/// The last one is "latest" by index-log order and it carries the LOWEST WAL anchor of the three.
///
/// WHAT THAT BREAKS. `storage_wal_reclaim_plan` takes its retain floor as a MINIMUM over these
/// same manifests' `wal_sequence`, and the safety argument is that a minimum over a set cannot
/// exceed a member of it -- so the floor cannot climb above the point a load starts replaying
/// from. That argument needs the load's pick to be a member of the set that BOUNDS the minimum
/// from above. Latest-by-index-log is a member, but not an upper bound, and in the state above
/// the floor stood at 9 while a real load replayed from 1: WAL sequences (1, 9] -- the expiry
/// tombstones among them -- were both reclaimable and required. The probe load came back with no
/// shard at all.
///
/// A MAXIMUM over the set is an upper bound over every subset of it by construction, whatever
/// order the listing is in, so taking it here makes the relation a theorem rather than a
/// coincidence. It also never recovers LESS: the embedded index is a whole-shard checkpoint at
/// exactly its own `wal_sequence` (#1642), so the highest anchor is the most-advanced durable
/// checkpoint on disk, and replaying the WAL suffix above it reconstructs the rest.
///
/// `wal_reclaim_never_frees_what_the_default_load_path_replays` (engine/tests/expiry_scale.rs)
/// drives the divergent state above and fails if this goes back to reading the index-log order.
#[cfg(test)]
#[track_caller]
pub(super) fn durable_recovery_bucket_dump_manifest_at(
    index_dir: &std::path::Path,
    shard_id: ShardId,
) -> Option<BucketDumpManifest> {
    durable_recovery_bucket_dump_manifest_shared_at(index_dir, shard_id)
        .ok()
        .flatten()
        .map(own_memoised_manifest)
}

/// AN UNREADABLE LISTING IS AN ERROR, NOT "NO DUMP". Once the log has been trimmed past a dump's
/// anchor, recovering as if there were no dump starts from an older index and silently loses the
/// writes in between; the load refuses instead.
#[track_caller]
pub(super) fn durable_recovery_bucket_dump_manifest_shared_at(
    index_dir: &std::path::Path,
    shard_id: ShardId,
) -> Result<Option<std::sync::Arc<BucketDumpManifest>>, std::io::Error> {
    Ok(list_bucket_dump_manifests_shared_at(index_dir, shard_id)?
        .into_iter()
        // Tie-broken by the index-log order this used to sort by, so a shard whose two orderings
        // agree -- every shard that never ran under bulk ingest -- picks exactly the manifest it
        // picked before.
        .max_by_key(|manifest| {
            (
                manifest.wal_sequence,
                manifest.index_log_sequence,
                manifest.created_unix_ms,
            )
        }))
}

/// `latest_bucket_dump_manifest_at` for a LOAD: an unreadable listing is an error, not "no dump".
#[track_caller]
pub(super) fn latest_bucket_dump_manifest_for_load_at(
    index_dir: &std::path::Path,
    shard_id: ShardId,
) -> Result<Option<BucketDumpManifest>, std::io::Error> {
    Ok(list_bucket_dump_manifests_shared_at(index_dir, shard_id)?
        .into_iter()
        .last()
        .map(own_memoised_manifest))
}

/// The manifest's checksum, over its own protobuf encoding with the checksum field emptied.
///
/// THE PAYLOAD IS THE SAME BYTES either way; what differs is whether producing them copies the
/// manifest first. A manifest carries the whole-shard index image and one summary per bucket, so
/// the copy is proportional to the STORE -- and this is called once per manifest per directory
/// listing, of which one maintenance round takes many. Callers holding an owned manifest should
/// use `bucket_dump_manifest_checksum_in_place`; this borrow-only entry point keeps the copy
/// because there is nothing else it can do with a shared reference.
pub(super) fn bucket_dump_manifest_checksum(
    manifest: &BucketDumpManifest,
) -> Result<String, Status> {
    let mut payload = manifest.clone();
    MANIFEST_CHECKSUM_CLONES.with(|cell| cell.set(cell.get().saturating_add(1)));
    bucket_dump_manifest_checksum_in_place(&mut payload)
}

/// The same checksum, without the copy.
///
/// Empties the checksum field, serialises by reference, and PUTS IT BACK -- including on the
/// error path, because a manifest left with its checksum cleared would be dropped by the very
/// listing filter this feeds, which reads as "the file was corrupt" rather than as "serialising
/// it failed".
pub(super) fn bucket_dump_manifest_checksum_in_place(
    manifest: &mut BucketDumpManifest,
) -> Result<String, Status> {
    if checksum_should_clone() {
        // Control arm only: reproduce the copy the in-place version removed.
        let mut payload = manifest.clone();
        MANIFEST_CHECKSUM_CLONES.with(|cell| cell.set(cell.get().saturating_add(1)));
        payload.checksum.clear();
        return finish_bucket_dump_manifest_checksum(&payload);
    }
    let saved = std::mem::take(&mut manifest.checksum);
    let result = finish_bucket_dump_manifest_checksum(manifest);
    manifest.checksum = saved;
    result
}

fn finish_bucket_dump_manifest_checksum(payload: &BucketDumpManifest) -> Result<String, Status> {
    MANIFEST_CHECKSUM_SERIALIZES.with(|cell| cell.set(cell.get().saturating_add(1)));
    let (digest, hashed) = bucket_dump_protobuf_digest(payload);
    MANIFEST_CHECKSUM_BYTES.with(|cell| cell.set(cell.get().saturating_add(hashed)));
    Ok(digest)
}

pub(super) fn bucket_dump_fault_scenario(
    scenario: impl Into<String>,
    expected_code: impl Into<String>,
    actual_code: impl Into<String>,
    blockers: Vec<String>,
    install_safe: bool,
) -> BucketDumpFaultScenarioReport {
    let expected_code = expected_code.into();
    let actual_code = actual_code.into();
    BucketDumpFaultScenarioReport {
        scenario: scenario.into(),
        passed: actual_code == expected_code,
        expected_code,
        actual_code,
        blockers,
        install_safe,
    }
}

pub(super) fn bucket_dump_generation_id(manifest: &BucketDumpManifest) -> String {
    let mut digest = Sha256::new();
    digest.update(manifest.shard_id.to_le_bytes());
    digest.update(manifest.wal_sequence.to_le_bytes());
    digest.update(manifest.index_log_sequence.to_le_bytes());
    for bucket_id in &manifest.bucket_ids {
        digest.update(bucket_id.to_le_bytes());
    }
    for block_slab_id in &manifest.block_slab_ids {
        digest.update(block_slab_id.to_le_bytes());
    }

    digest.update(manifest.index_sha256.as_bytes());
    if manifest.version >= 4 {
        digest.update(b"dump-wal-frames-v1");
        for commitment in &manifest.wal_frames {
            digest.update(commitment.log_id.to_le_bytes());
            digest.update((commitment.sha256.len() as u64).to_le_bytes());
            digest.update(commitment.sha256.as_bytes());
        }
    }
    if manifest.version >= 3 {
        digest.update(manifest.object_lifecycle.live_object_ids.to_le_bytes());
        digest.update(manifest.object_lifecycle.live_block_refs.to_le_bytes());
        digest.update(manifest.object_lifecycle.stale_object_ids.to_le_bytes());
        digest.update(
            manifest
                .object_lifecycle
                .delete_marked_object_ids
                .to_le_bytes(),
        );
        digest.update(
            manifest
                .object_lifecycle
                .reused_object_id_conflicts
                .to_le_bytes(),
        );
        digest.update(
            manifest
                .object_lifecycle
                .missing_owner_block_refs
                .to_le_bytes(),
        );
        digest.update(
            manifest
                .object_lifecycle
                .owner_mismatch_block_refs
                .to_le_bytes(),
        );
        for object_id in &manifest.object_lifecycle.reused_object_ids {
            digest.update(object_id.to_le_bytes());
        }
        for key in &manifest.object_lifecycle.delete_marked_object_keys {
            digest.update(key.as_bytes());
            digest.update([0]);
        }
    }
    digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
