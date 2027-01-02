// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Bucket-dump manifest lifecycle methods for TemporalEngine, split from engine.rs.
use super::*;

#[path = "selected_dump_record_capture.rs"]
mod selected_dump_record_capture;

#[path = "selected_dump_wal_rows.rs"]
mod selected_dump_wal_rows;

#[cfg(test)]
#[test]
fn dump_recipient_join_never_masks_a_hard_failure_with_a_fence_loss() {
    use std::io::{Error, ErrorKind};

    let lost = Error::new(
        ErrorKind::PermissionDenied, crate::served_storage::ServedRootOwnershipLost::PreviouslyObserved,
    );
    let generic = Error::new(ErrorKind::PermissionDenied, "ordinary I/O failure");
    assert!(TemporalEngine::served_root_ownership_lost(&lost));
    assert!(!TemporalEngine::served_root_ownership_lost(&generic));
    let fence = |name| Err(TemporalEngine::dump_recipient_failure(name, true, &lost));
    let fatal = |name| Err(TemporalEngine::dump_recipient_failure(name, false, &generic));
    let join = TemporalEngine::finish_dump_recipient_join;
    assert!(join(Ok(()), Ok(())).is_ok());
    for result in [join(Ok(()), fence("wal")), join(fence("page"), Ok(())),
        join(fence("page"), fence("wal"))] {
        assert!(TemporalEngine::is_dump_stream_aborted(&result.unwrap_err()));
    }
    for result in [join(fence("page"), fatal("wal")), join(fatal("page"), fence("wal"))] {
        assert_eq!(result.unwrap_err().code, "slot_dump_failed");
    }
}

/// Both capture forms join the same durable-record and conditional-clear protocol.
enum CapturedDumpWalProof {
    Image(super::dump_wal_dependencies::VerifiedDumpWal),
    Records(super::dump_wal_dependencies::VerifiedDumpRecordBindings),
}

fn require_physical_relocation_export(manifest: &BucketDumpManifest) -> std::io::Result<()> {
    if manifest.version != 3 || !manifest.wal_frames.is_empty()
        || manifest.block_slab_ids.iter().copied().any(crate::wal_record::is_wal_resident) {
        return Err(std::io::Error::new(std::io::ErrorKind::Unsupported,
            "managed relocation export requires a physical v3 image"));
    }
    Ok(())
}

fn relocation_source_range(state: &ShardState) -> Result<(u32, u32), Status> {
    state.source_owner_range.filter(|&(start, end)| start <= end).ok_or_else(||
        Status::error("relocation_export_scope_changed", "the image has no qualified source routing range"))
}

impl CapturedDumpWalProof {
    fn floor(&self) -> Option<u64> {
        match self { Self::Image(proof) => proof.floor(), Self::Records(proof) => proof.floor() }
    }

    fn prune_capture_placements(&self, capture: &mut ShardState) -> bool {
        match self {
            Self::Image(proof) => proof.prune_capture_placements(capture),
            Self::Records(proof) => proof.prune_capture_placements(capture),
        }
    }

    fn arm_adoption(&mut self) {
        match self { Self::Image(proof) => proof.arm_adoption(), Self::Records(proof) => proof.arm_adoption() }
    }

    fn image_commitments(&self) -> &[DumpWalFrameCommitment] {
        match self { Self::Image(proof) => &proof.commitments, Self::Records(_) => &[] }
    }
}

#[cfg(test)]
thread_local! {
    pub(super) static USE_SAME_SEGMENT_DUMP_FOR_TEST: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
    static SAME_SEGMENT_DUMP_HITS_FOR_TEST: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
fn preview_same_piece_dump_frontier(
    shard: &ShardState,
    manifest: &BucketDumpManifest,
    bucket_dumps: &[crate::index_log::CapturedBucketDump],
    image_wal_anchor: Option<u64>,
    captured_wal_floor: Option<u64>,
) -> Option<(u64, u64)> {
    if bucket_dumps.is_empty() || shard.bucket_index.bucket_map.is_empty() {
        return None;
    }
    // Both completing capture paths emit bucket records in routing order.
    // Decline an unexpected order before using it for membership checks.
    if !bucket_dumps.windows(2).all(|pair| pair[0].routing_bucket < pair[1].routing_bucket) {
        return None;
    }
    let mut summaries = manifest.bucket_summaries.iter().peekable();
    let mut covered = Vec::with_capacity(bucket_dumps.len());
    for dump in bucket_dumps {
        let bucket = dump.routing_bucket;
        while summaries.peek().is_some_and(|summary| summary.routing_bucket < bucket) {
            let _ = summaries.next();
        }
        let Some(summary) = summaries.peek().filter(|summary| summary.routing_bucket == bucket) else {
            continue;
        };
        let Some(node) = shard.bucket_index.bucket_map.get(&bucket) else { continue; };
        // Only dirty nodes can release claims. Their generation is the same
        // direct calculation used by dirty_generations_of during completion.
        if node.dirty() && node.dirty_generation
            .saturating_add(shard.dirty_objects.bucket_count(bucket)) == summary.dirty_generation
        {
            covered.push(bucket);
        }
    }

    if covered.is_empty() {
        return None;
    }

    let mut wal = image_wal_anchor?;
    if let Some(floor) = captured_wal_floor {
        wal = wal.min(floor.saturating_sub(1));
    }
    let mut index = manifest.index_log_sequence;
    let buckets = &shard.bucket_index.bucket_map;
    let dirty = buckets.dirty_buckets();
    let mut cap_at_claim = |id: u32, node: &super::state::BucketNode| {
        if covered.binary_search(&id).is_err() {
            let claim_wal = node.first_dirty_wal_sequence;
            if claim_wal <= 1 {
                return None;
            }
            wal = wal.min(claim_wal - 1);
            let claim_index = node.first_dirty_index_log_sequence;
            if claim_index > 0 {
                index = index.min(claim_index - 1);
            }
        }
        Some(())
    };
    // Fold the same recorded claims without building an intermediate map.
    if dirty.len() == buckets.len() {
        buckets.iter().try_for_each(|(&id, node)| cap_at_claim(id, node))?;
    } else {
        dirty.iter().filter_map(|&id| buckets.get(&id).map(|node| (id, node)))
            .try_for_each(|(id, node)| cap_at_claim(id, node))?;
    }
    Some((wal, index))
}
struct CompletingDumpCapture<'a> {
    durable_slab_cut: Option<crate::index_log::DurableSlabCut>,
    shard_id: ShardId,
    owner: &'a shard_guard::ShardHandle,
    publication: &'a checkpoint_publication::CheckpointPublication,
    captured_growth: &'a Option<crate::wal::WalDumpFence>,
    manifest: &'a BucketDumpManifest,
    captured_wal_floor: Option<u64>,
    image_wal_anchor: Option<u64>,
    empty_owners: &'a qualified_empty_owners::Prepared,
    bucket_dumps: Vec<crate::index_log::CapturedBucketDump>,
    retirements: Vec<block_in_wal::RegistrationRetirement>,
    bulk_capture: bool,
    mark_items_dumped: bool,
}

#[cfg(test)]
thread_local! {
    static CHECKPOINT_DECODES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static DUMP_WAL_INVENTORY_WORK: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
    static DUMP_FLOOR_IMAGE_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static FORCE_FULL_COMPLETING_CAPTURE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SELECTED_COMPLETING_CAPTURE_ATTEMPTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
thread_local! {
    static OVERLAP_BLOCK_SYNC_FOR_TEST: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
impl TemporalEngine {
    pub(crate) fn selected_dump_attempts_for_test() -> u64 {
        SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(std::cell::Cell::get) as u64
    }

    pub(crate) fn dump_live_pages_for_test(
        &self, shard_id: ShardId, bucket: u32,
    ) -> (bool, Vec<(u64, u64, u64)>) {
        self.shards.with_state(shard_id, |state| {
            let node = state.unwrap().bucket_index.bucket_map.get(&bucket).expect("captured owner");
            let pages = node.block_index.values().filter(|block| !block.deleted())
                .map(|block| (block.address.block_slab_id(), block.address.offset(), block.address.length()))
                .collect();
            (node.dirty(), pages)
        })
    }

    pub(crate) fn take_dump_phase_names_for_test() -> Vec<String> {
        take_last_dump_phases().into_iter().map(|(name, _)| name).collect()
    }

    pub(crate) fn with_overlapping_block_sync_for_test<T>(min_objects: u64, work: impl FnOnce() -> T) -> T {
        struct Restore(Option<u64>);
        impl Drop for Restore {
            fn drop(&mut self) {
                OVERLAP_BLOCK_SYNC_FOR_TEST.with(|setting| setting.set(self.0));
            }
        }
        let _restore = Restore(OVERLAP_BLOCK_SYNC_FOR_TEST.with(|setting| setting.replace(Some(min_objects))));
        work()
    }
}

enum DumpBlockSync {
    IndexBound,
    Serial,
    CursorOnly,
    Worker(DumpBlockBarrier),
    IndexBoundWorker(DumpBlockBarrier),
}

struct DumpBlockSyncPermit(Arc<std::sync::atomic::AtomicBool>);

impl DumpBlockSyncPermit {
    fn try_acquire(engine: &TemporalEngine) -> Option<Self> {
        use std::sync::atomic::Ordering;
        // The callback guard belongs to the calling thread. Keep reentry
        // on the serial path so the existing callback error is surfaced.
        if engine.block_store.check_legacy_writer_callback().is_err()
            || engine.dump_block_sync_in_flight.swap(true, Ordering::AcqRel)
        {
            return None;
        }
        Some(Self(Arc::clone(&engine.dump_block_sync_in_flight)))
    }
}

impl Drop for DumpBlockSyncPermit {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::Release);
    }
}

impl DumpBlockSync {
    fn for_retained_capture() -> Self {
        #[cfg(not(test))]
        let enabled = true;
        #[cfg(test)]
        let enabled = OVERLAP_BLOCK_SYNC_FOR_TEST.get().is_some();
        // No physical page preparation is detached on this route.
        // Keep the normal recipient join and overlap only data/cursor synchronization.
        if enabled { Self::CursorOnly } else { Self::Serial }
    }

    fn for_capture(
        engine: &TemporalEngine, shard_id: ShardId, live_objects: u64, index_bound: bool,
    ) -> Self {
        #[cfg(not(test))]
        let min_objects = Some(8_192);
        #[cfg(test)]
        let min_objects = OVERLAP_BLOCK_SYNC_FOR_TEST.get();
        if index_bound {
            return if min_objects.is_some_and(|minimum| live_objects >= minimum) {
                DumpBlockBarrier::start(engine, shard_id, true)
                    .map_or(Self::IndexBound, Self::IndexBoundWorker)
            } else {
                Self::IndexBound
            };
        }
        match min_objects {
            // Small captures can overlap the two syncs without starting a
            // second worker to overlap the rest of capture preparation.
            Some(minimum) if live_objects < minimum => Self::CursorOnly,
            Some(_) => DumpBlockBarrier::start(engine, shard_id, false).map_or(Self::Serial, Self::Worker),
            None => Self::Serial,
        }
    }
}

type DumpBlockResult = Result<Option<crate::index_log::DurableSlabCut>, BlockStoreError>;

struct DumpBlockBarrier(Option<std::thread::JoinHandle<DumpBlockResult>>);

impl DumpBlockBarrier {
    fn start(engine: &TemporalEngine, shard_id: ShardId, index_bound: bool) -> Option<Self> {
        let slot = DumpBlockSyncPermit::try_acquire(engine)?;
        let blocks = engine.block_store.clone();
        std::thread::Builder::new()
            .name("dump-block-sync".into())
            .spawn(move || {
                let _slot = slot;
                if index_bound {
                    blocks.sync_shard_for_index_cut(shard_id)
                } else {
                    blocks.sync_durable_shard_for_dump(shard_id).map(|()| None)
                }
            })
            .ok()
            .map(|worker| Self(Some(worker)))
    }

    fn wait(mut self) -> DumpBlockResult {
        self.0.take().expect("block sync worker").join().unwrap_or_else(|_| {
            Err(std::io::Error::other("block sync worker stopped unexpectedly").into())
        })
    }
}

impl Drop for DumpBlockBarrier {
    fn drop(&mut self) {
        if let Some(worker) = self.0.take() {
            let _ = worker.join();
        }
    }
}

fn captured_dump_wal_floor(
    image: &ShardState,
    proven_floor: Option<u64>,
) -> Option<u64> {
    // The successful proof validates every resident placement and computes the whole-image
    // floor even when only selected buckets need frame reads. Its read lease is still live.
    // Call after that same proof has removed unused placements from this capture.
    if let Some(floor) = proven_floor {
        return Some(floor);
    }
    #[cfg(test)]
    DUMP_FLOOR_IMAGE_SCANS.with(|scans| scans.set(scans.get() + 1));
    super::storage_lifecycle_methods::wal_floor_of_index_image(image)
}

#[cfg(test)]
fn measure_dump_floor_scans<T>(run: impl FnOnce() -> T) -> (T, usize) {
    struct Restore(usize);
    impl Drop for Restore {
        fn drop(&mut self) {
            DUMP_FLOOR_IMAGE_SCANS.with(|scans| scans.set(self.0));
        }
    }
    let _restore = Restore(DUMP_FLOOR_IMAGE_SCANS.with(|scans| scans.replace(0)));
    let result = run();
    (result, DUMP_FLOOR_IMAGE_SCANS.with(std::cell::Cell::get))
}

struct DumpWalInventory {
    entries: Vec<LiveBlockEntry>,
    valid: bool,
}

impl DumpWalInventory {
    fn new() -> Self {
        Self { entries: Vec::new(), valid: true }
    }

    fn observe(&mut self, entry: LiveBlockEntry) {
        if crate::wal_record::is_wal_resident(entry.address.block_slab_id()) {
            self.entries.push(entry);
        }
    }

    fn invalidate(&mut self) {
        self.valid = false;
        self.entries.clear();
    }

    fn finish(mut self, image: &ShardState) -> Vec<LiveBlockEntry> {
        if !self.valid {
            visit_live_block_entries(image, |entry| self.observe(entry));
        }
        #[cfg(test)]
        DUMP_WAL_INVENTORY_WORK.with(|work| {
            let (reused, rebuilt) = work.get();
            work.set((reused + usize::from(self.valid), rebuilt + usize::from(!self.valid)));
        });
        self.entries
    }
}

#[cfg(test)]
pub(super) fn measure_dump_wal_inventory<T>(run: impl FnOnce() -> T) -> (T, (usize, usize)) {
    struct Restore((usize, usize));
    impl Drop for Restore {
        fn drop(&mut self) {
            DUMP_WAL_INVENTORY_WORK.with(|work| work.set(self.0));
        }
    }
    let restore = Restore(DUMP_WAL_INVENTORY_WORK.with(|work| work.replace((0, 0))));
    let result = run();
    let work = DUMP_WAL_INVENTORY_WORK.with(std::cell::Cell::get);
    drop(restore);
    (result, work)
}

#[cfg(test)]
mod wal_inventory_tests {
    use super::*;

    fn source(root: &Path) -> TemporalEngine {
        let engine = TemporalEngine::with_local_dirs(
            16 << 20, root.join("cache"), root.join("blocks"), root.join("indexes"),
        );
        engine.load_shard(1);
        assert!(engine.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        assert!(engine.execute_durable(ExecuteRequest {
            shard_id: 1, command: Command::StringSet { key: "physical".into(), value: vec![3; 64] },
        }).status.ok);
        for key in ["resident-a", "resident-b"] {
            put(&engine, key);
        }
        engine.wal_store.flush(1).unwrap();
        engine
    }

    fn put(engine: &TemporalEngine, key: &str) {
        assert!(engine.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringSet { key: key.into(), value: vec![7; 64] },
        }).status.ok);
    }

    #[test]
    fn a_completing_dump_reuses_the_current_wal_inventory() {
        let root = tempfile::tempdir().unwrap();
        let engine = source(root.path());
        engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
        let baseline = engine.create_bucket_dump_manifest(1, []).unwrap();
        engine.validate_bucket_dump_manifest(&baseline).unwrap();
        assert_eq!(baseline.wal_frames.len(), 2);
        assert!(baseline.block_slab_ids.iter().copied().any(|id| !crate::wal_record::is_wal_resident(id)));
        let floor = engine.wal_store.block_retention_floor(1);
        assert!(floor.is_some());
        let writes = engine.block_store.stats().bytes_written;
        let (dump, work) = measure_dump_wal_inventory(||
            engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap());
        assert_eq!(work, (1, 0));
        assert!(dump.wal_frames.is_empty(), "a completing report carries no export commitments");
        assert_eq!(dump.block_slab_ids, baseline.block_slab_ids);
        assert_eq!(engine.wal_store.block_retention_floor(1), floor);
        assert_eq!(engine.block_store.stats().bytes_written, writes);
        drop(engine);
        let reopened = TemporalEngine::with_local_dirs(
            16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
        );
        reopened.load_shard(1);
        for (key, byte) in [("physical", 3), ("resident-a", 7), ("resident-b", 7)] {
            let read = reopened.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringGet { key: key.into() },
            });
            assert!(read.status.ok, "{:?}", read.status);
            assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![byte; 64]) });
        }
    }

    #[test]
    fn a_selected_fallback_dump_keeps_unselected_resident_wal_rows() {
        struct ResetFull(bool);
        impl Drop for ResetFull {
            fn drop(&mut self) {
                FORCE_FULL_COMPLETING_CAPTURE.with(|flag| flag.set(self.0));
            }
        }

        let root = tempfile::tempdir().unwrap();
        let engine = source(root.path());
        let unselected = engine.routing_bucket_for_key(1, "resident-a");
        let selected = engine.routing_bucket_for_key(1, "resident-b");
        assert_ne!(selected, unselected, "the fixture needs distinct buckets");

        let _reset = ResetFull(FORCE_FULL_COMPLETING_CAPTURE.with(|flag| flag.replace(true)));
        let (dump, work) = measure_dump_wal_inventory(|| {
            engine.create_bucket_dump_manifest_and_clear(1, [selected], true).unwrap()
        });
        assert_eq!(dump.bucket_ids, vec![selected]);
        assert_eq!(work, (0, 1));
        assert!(engine.wal_store.block_retention_floor(1).is_some());
        drop(engine);

        let reopened = TemporalEngine::with_local_dirs(
            16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
        );
        reopened.load_shard(1);
        for key in ["resident-a", "resident-b"] {
            let read = reopened.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringGet { key: key.into() },
            });
            assert!(read.status.ok, "{:?}", read.status);
            assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![7; 64]) });
        }
    }

    #[test]
    fn an_invalidated_inventory_rebuilds_from_the_current_capture() {
        let root = tempfile::tempdir().unwrap();
        let engine = source(root.path());
        let (before, _) = engine.capture_shard_checkpoint(1).unwrap();
        let mut inventory = DumpWalInventory::new();
        visit_live_block_entries(&before, |entry| inventory.observe(entry));
        assert_eq!(inventory.entries.len(), 2, "physical rows must not be retained");
        put(&engine, "resident-c");
        engine.wal_store.flush(1).unwrap();
        let (after, _) = engine.capture_shard_checkpoint(1).unwrap();
        inventory.invalidate();
        assert!(inventory.entries.is_empty());
        let (entries, work) = measure_dump_wal_inventory(|| inventory.finish(&after));
        assert_eq!(work, (0, 1));
        let expected = collect_live_block_entries(&after).into_iter()
            .filter(|entry| crate::wal_record::is_wal_resident(entry.address.block_slab_id()))
            .collect::<Vec<_>>();
        assert_eq!(entries.len(), 3);
        assert_eq!(format!("{entries:?}"), format!("{expected:?}"));
        let proof = engine.read_local_dump_wal_dependencies(
            1, after.applied_wal_sequence.unwrap(), &after, &entries,
            super::super::dump_wal_dependencies::DumpWalSource::RecoveryCapture,
        ).unwrap().unwrap();
        assert_eq!(proof.commitments.len(), 3);
    }

    #[test]
    fn a_completing_dump_reuses_its_verified_whole_image_floor() {
        let root = tempfile::tempdir().unwrap();
        let engine = source(root.path());
        let baseline = engine.create_bucket_dump_manifest(1, []).unwrap();
        let mut image = decode_index_bytes(installable_image(&baseline).unwrap()).unwrap();
        let entries = collect_live_block_entries(&image);
        let later_bucket = engine.routing_bucket_for_key(1, "resident-b");
        assert_ne!(later_bucket, engine.routing_bucket_for_key(1, "resident-a"));
        let proof = engine.read_local_dump_wal_dependencies_scoped(
            1, baseline.wal_sequence, &image, &entries,
            super::super::dump_wal_dependencies::DumpWalSource::RecoveryCapture,
            Some(&BTreeSet::from([later_bucket])),
        ).unwrap().unwrap();
        assert_eq!(proof.commitments.len(), 1);
        proof.prune_capture_placements(&mut image);
        let expected = super::super::storage_lifecycle_methods::wal_floor_of_index_image(&image)
            .into_iter().chain(proof.floor()).min();
        assert!(expected.is_some_and(|floor| floor > 0));
        let later_object = stable_block_object_id(1, "string", "resident-b");
        let later_key = super::super::block_in_wal::wal_resident_key(later_object, None);
        assert!(expected.unwrap() < image.wal_resident_blocks[&later_key].sequence,
            "the verified floor must still protect the earlier unselected owner");
        let (floor, scans) = measure_dump_floor_scans(|| captured_dump_wal_floor(&image, proof.floor()));
        assert_eq!(floor, expected);
        assert_eq!(scans, 0);
        let (fallback, scans) = measure_dump_floor_scans(|| captured_dump_wal_floor(&image, None));
        assert_eq!(fallback, expected);
        assert_eq!(scans, 1);
        drop(proof);
        let (dump, scans) = measure_dump_floor_scans(||
            engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap());
        assert_eq!(scans, 0, "the actual Dump must use its verified floor");
        assert!(dump.wal_frames.is_empty(), "a completing report carries no export commitments");
        assert_eq!(dump.block_slab_ids, baseline.block_slab_ids);
        drop(engine);
        let reopened = TemporalEngine::with_local_dirs(
            16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
        );
        reopened.load_shard(1);
        for (key, value) in [("physical", 3), ("resident-a", 7), ("resident-b", 7)] {
            let read = reopened.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringGet { key: key.into() },
            });
            assert!(read.status.ok);
            assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![value; 64]) });
        }
    }

    #[test]
    fn an_unproved_physical_dump_keeps_its_image_floor_scan() {
        let _placement = super::super::value_once_in_test(false);
        let root = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
        );
        engine.load_shard(1);
        assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
            command: Command::StringSet { key: "physical-only".into(), value: vec![19; 64] },
        }).status.ok);
        let (dump, scans) = measure_dump_floor_scans(||
            engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap());
        assert_eq!(dump.version, 3);
        assert!(dump.wal_frames.is_empty());
        assert_eq!(scans, 1);
        assert_eq!(engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringGet { key: "physical-only".into() },
        }).response, CommandResponse::Bytes { value: Some(vec![19; 64]) });
    }
}

/// Dump manifest listings that could not be read where the answer feeds a collection live set.
/// Each one refused that collection round; none emptied its live set.
pub(crate) static UNREADABLE_DUMP_MANIFEST_LISTINGS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// How many collection rounds were refused because the dump manifest listing could not be read.
pub fn unreadable_dump_manifest_listings() -> u64 {
    UNREADABLE_DUMP_MANIFEST_LISTINGS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Shard opens refused because the dump manifests could not be listed.
pub(crate) static LOADS_REFUSED_ON_UNREADABLE_LISTING: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// How many shard opens were refused because the dump manifests could not be listed.
pub fn loads_refused_on_unreadable_listing() -> u64 {
    LOADS_REFUSED_ON_UNREADABLE_LISTING.load(std::sync::atomic::Ordering::Relaxed)
}

/// The refusal a load returns when it cannot list the dump manifests it may have to recover from.
pub(super) fn refuse_load_on_unreadable_listing(shard_id: ShardId, err: std::io::Error) -> Status {
    LOADS_REFUSED_ON_UNREADABLE_LISTING.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    Status::error(
        "slot_dump_listing_unreadable",
        format!(
            "shard {shard_id} will not open: its dump manifests could not be listed ({err}); opening without them could recover from an older index and drop writes the log no longer holds"
        ),
    )
}

/// Makes this thread's dump manifest listings fail, as an unreadable directory would.
#[cfg(test)]
pub(crate) fn fail_dump_manifest_listing_for_test(on: bool) {
    bucket_dump_io::FAIL_MANIFEST_LISTING_FOR_TEST.with(|cell| cell.set(on));
}

#[cfg(test)]
pub(super) fn note_checkpoint_decode() {
    CHECKPOINT_DECODES.with(|count| count.set(count.get() + 1));
}

#[cfg(test)]
#[path = "dump_checkpoint_capture_tests.rs"]
mod capture_tests;

#[cfg(test)]
#[path = "dump_append_holds_tests.rs"]
mod append_holds_tests;

#[cfg(test)]
#[path = "dump_prune_failure_tests.rs"]
mod prune_failure_tests;

#[cfg(test)]
#[path = "dump_completion_identity_tests.rs"]
mod completion_identity_tests;

#[cfg(test)]
#[path = "reads_stay_whole_through_the_index_stage_tests.rs"]
mod reads_stay_whole_through_the_index_stage_tests;

#[cfg(test)]
#[path = "qualified_empty_owner_tests.rs"]
mod qualified_empty_owner_tests;

#[cfg(test)]
#[path = "qualified_reload_source_tests.rs"]
mod qualified_reload_source_tests;

#[cfg(test)]
thread_local! {
    pub(super) static BEFORE_DUMP_DIRTY_COMPLETION: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static OBSERVE_NORMALIZED_DUMP_CAPTURE: std::cell::RefCell<Option<Box<dyn FnOnce(&ShardState)>>> =
        const { std::cell::RefCell::new(None) };
    static BEFORE_DUMP_CHECKPOINT_CAPTURE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static BEFORE_DUMP_GROWTH_CREDIT: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static FAIL_EMPTY_OWNER_AFTER_METADATA: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The plant for the dumped-frontier tests: the dump completes but records no frontier.
    pub(super) static SKIP_DUMPED_FRONTIER_RECORD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The plant for the log barrier: the dump publishes without waiting for the log to be durable
    /// up to the sequence its image covers.
    pub(super) static SKIP_THE_DUMP_LOG_BARRIER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The plant for the barrier's cost: the dump syncs the whole log tail, as it once did.
    pub(super) static DUMP_SYNCS_THE_WHOLE_LOG_TAIL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The plant for the log floor: the recorded frontier ignores the oldest log record the
    /// captured state still names, so a trim may free values a bucket record points at.
    pub(super) static DROP_THE_CAPTURED_LOG_FLOOR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The plant for the container rows: a bucket record carries no element row, so a reload that
    /// folds it finds its containers empty.
    /// PLANT: the bucket records are written only when the dump also records a frontier, the shape this
    /// replaced: a dump whose claims cannot answer a frontier clears its buckets and writes no record.
    pub(crate) static DUMP_RECORDS_ONLY_WITH_A_FRONTIER_FOR_PLANT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// TEST SWITCH: the append of the dump's bucket records fails, as an I/O error would.
    pub(crate) static DUMP_RECORD_APPEND_FAILS_FOR_TEST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// PLANT: the bucket records are appended after the clear again, the order this replaced: a failed
    /// append then leaves the buckets clean with no record.
    pub(crate) static DUMP_APPENDS_AFTER_THE_CLEAR_FOR_PLANT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    pub(super) static DROP_CARRIED_CONTAINER_ELEMENTS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Fault seam: stop `apply_bucket_dump_manifest_prune_with_retention_refs` dead between its two
/// phases, as a crash there would.
///
/// The prune detaches the survivors whose parent it is about to remove, then unlinks the pruned
/// manifests. Which of those happens first is a durability decision -- the wrong order leaves
/// invented corruption on disk for the width of the window between them -- and nothing in
/// production can stop the function between the two loops on demand, so that window is
/// untestable without a seam. A guard that cannot be made to fail checks nothing, so here it is.
///
/// Thread-local, matching `fail_compaction_block_read_after_for_test`: a prune runs on its
/// caller's thread, and a test arming this must not reach a prune another test is driving.
#[cfg(test)]
thread_local! {
    static STOP_PRUNE_AFTER_FIRST_PHASE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Arm (`true`) or disarm (`false`) the seam above.
#[cfg(test)]
pub(crate) fn stop_bucket_dump_prune_after_first_phase_for_test(stop: bool) {
    STOP_PRUNE_AFTER_FIRST_PHASE.with(|cell| cell.set(stop));
}

/// ONE BUCKET'S DUMP RECORD, built from a captured state: the blocks and the per-key state of
/// `keys`, stamped with the WAL sequence the state reflects. The dump and the single-bucket re-dump
/// both build their records here, so the two cannot drift.
pub(super) fn build_bucket_dump(
    state: &ShardState,
    routing_bucket: u32,
    dumped_wal_sequence: u64,
    keys: &[impl AsRef<str>],
    _start: u32,
    _end: u32,
) -> crate::index_log::CapturedBucketDump {
    build_bucket_dump_with_key_metadata(state, routing_bucket, dumped_wal_sequence, keys, true)
}

fn build_bucket_dump_with_key_metadata(
    state: &ShardState,
    routing_bucket: u32,
    dumped_wal_sequence: u64,
    keys: &[impl AsRef<str>],
    has_key_metadata: bool,
) -> crate::index_log::CapturedBucketDump {
    // The record owns this captured filing, not a later key-to-range projection.
    let items = super::collect_bucket_dump_index_items(state, routing_bucket, keys);
    let key_states = {
        // AND EVERY ELEMENT ROW OF EACH CONTAINER KEY. The fold restores a
        // hash's fields and a set's, sorted set's or list's members from the
        // carried rows (`fold_carried_container_elements`); the blocks alone
        // do not rebuild them. A base image carried these rows, and a dump
        // writes no base, so without them a reload after the log is trimmed
        // finds the container empty.
        let key_only = |key: &str| match items.as_slice() {
            [item] if item.object_key.as_ref() == key => {
                crate::index_log::DumpKeyState::SharedKeyOnly(Arc::clone(&item.object_key))
            }
            _ => crate::index_log::DumpKeyState::KeyOnly(key.to_owned()),
        };
        let mut key_states = if has_key_metadata {
            super::capture_key_states_with(state, keys, |key| Some(key_only(key)), crate::index_log::DumpKeyState::Full)
        } else {
            keys.iter().map(|key| key_only(key.as_ref())).collect()
        };
        #[cfg(test)]
        let carry = !DROP_CARRIED_CONTAINER_ELEMENTS.with(std::cell::Cell::get);
        #[cfg(not(test))]
        let carry = true;
        if carry {
            let elements = super::every_container_element_of(state, keys);
            key_states.extend(
                super::capture_container_element_states(state, &elements)
                    .into_iter()
                    .map(|value| crate::index_log::DumpKeyState::Full(value.into())),
            );
        }
        key_states
    };
    crate::index_log::BucketDump { routing_bucket, dumped_wal_sequence, items, key_states }
}

/// Most fallback retirements a dump applies under one write hold of the shard.
pub(super) const RETIREMENTS_PER_HOLD: usize = 1024;

#[cfg(test)]
thread_local! {
    static FORCE_RETAINED_OWNER_REGISTRY_SCAN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static RETAINED_OWNER_RETIREMENT_SKIPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(not(test))]
fn retirements_per_hold() -> usize {
    RETIREMENTS_PER_HOLD
}

#[cfg(not(test))]
fn note_retirement_hold(_chunk: usize) {}

#[cfg(not(test))]
fn after_retirement_hold() {}

#[cfg(not(test))]
fn note_retirements_left(_left: usize) {}

/// What the chunked retirement did on this thread, for tests.
#[cfg(test)]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct RetirementTally {
    /// Write holds that applied a chunk.
    pub holds: usize,
    /// Proposals offered to those holds.
    pub offered: usize,
    /// The largest chunk offered to one hold.
    pub largest: usize,
    /// Proposals not offered because a chunk found the shard changed.
    pub left: usize,
}

#[cfg(test)]
thread_local! {
    static PER_HOLD_IN_TEST: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    static TALLY_IN_TEST: std::cell::Cell<RetirementTally> =
        std::cell::Cell::new(RetirementTally::default());
    static AFTER_HOLD_IN_TEST: std::cell::RefCell<Option<(usize, Box<dyn FnOnce()>)>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn retirements_per_hold() -> usize {
    PER_HOLD_IN_TEST.with(|cap| cap.get()).unwrap_or(RETIREMENTS_PER_HOLD)
}

#[cfg(test)]
fn note_retirement_hold(chunk: usize) {
    TALLY_IN_TEST.with(|cell| {
        let mut tally = cell.get();
        tally.holds += 1;
        tally.offered += chunk;
        tally.largest = tally.largest.max(chunk);
        cell.set(tally);
    });
}

#[cfg(test)]
fn after_retirement_hold() {
    let holds = TALLY_IN_TEST.with(|cell| cell.get().holds);
    let due = AFTER_HOLD_IN_TEST.with(|hook| {
        let mut hook = hook.borrow_mut();
        if hook.as_ref().is_some_and(|(after, _)| *after == holds) { hook.take() } else { None }
    });
    if let Some((_, run)) = due {
        run();
    }
}

#[cfg(test)]
fn note_retirements_left(left: usize) {
    TALLY_IN_TEST.with(|cell| {
        let mut tally = cell.get();
        tally.left += left;
        cell.set(tally);
    });
}

/// Caps this thread's retirement chunks at `per_hold` until the guard drops, zeroes the tally,
/// and runs `between` (outside any hold) once the `after`-th chunk has been applied.
#[cfg(test)]
pub(super) fn retirements_per_hold_in_test(
    per_hold: usize,
    between: Option<(usize, Box<dyn FnOnce()>)>,
) -> impl Drop {
    struct Restore;
    impl Drop for Restore {
        fn drop(&mut self) {
            PER_HOLD_IN_TEST.with(|cap| cap.set(None));
            AFTER_HOLD_IN_TEST.with(|hook| hook.borrow_mut().take());
        }
    }
    PER_HOLD_IN_TEST.with(|cap| cap.set(Some(per_hold)));
    TALLY_IN_TEST.with(|cell| cell.set(RetirementTally::default()));
    AFTER_HOLD_IN_TEST.with(|hook| *hook.borrow_mut() = between);
    Restore
}

#[cfg(test)]
pub(super) fn retirement_tally_in_test() -> RetirementTally {
    TALLY_IN_TEST.with(|cell| cell.get())
}

/// Check every possible indexed WAL address against the count from the named rows.
fn retirement_wal_coverage_matches(snapshot: &ShardState, mut remaining: usize) -> bool {
    let buckets = &snapshot.bucket_index.bucket_map;
    if buckets.is_empty() {
        return false;
    }
    let mut visited = 0;
    let no_excess = buckets.values().all(|bucket| {
        if bucket.has_no_wal_addresses() {
            return true;
        }
        let mut saw_wal = false;
        for block in bucket.block_index.values() {
            visited += 1;
            if crate::wal_record::is_wal_resident(block.address.block_slab_id()) {
                saw_wal = true;
                if remaining == 0 {
                    return false;
                }
                remaining -= 1;
            }
        }
        if !saw_wal {
            bucket.remember_no_wal_addresses();
        }
        true
    });
    storage_bucket_internals::note_bucket_block_visits(visited);
    no_excess && remaining == 0
}

type RetirementOwnerIds = std::collections::HashSet<u64, ahash::RandomState>;

/// Restrict work by the captured owner inventory, never by a newly computed key route.
fn selected_retirement_objects(
    snapshot: &ShardState,
    selected: &BTreeSet<u32>,
) -> RetirementOwnerIds {
    let mut objects = RetirementOwnerIds::default();
    for bucket in selected {
        if let Some(node) = snapshot.bucket_index.bucket_map.get(bucket) {
            objects.extend(node.object_index.iter().copied());
            objects.extend(node.deleted_object_index.iter().copied());
        }
    }
    if objects.is_empty() {
        return objects;
    }
    // Larger selections can avoid most hash-table probes while scanning other
    // buckets. A matching bit still goes through the exact owner-ID lookup.
    let filter = (objects.len() >= 512).then(|| {
        let bits = objects.len().saturating_mul(16).min(1 << 20).next_power_of_two();
        let mut words = vec![0u64; bits / 64];
        for &id in &objects {
            let bit = retirement_owner_filter_bit(id, bits);
            words[bit / 64] |= 1 << (bit % 64);
        }
        words
    });
    // A shared or reused identity outside the selection cannot qualify scoped work.
    for (bucket, node) in &snapshot.bucket_index.bucket_map {
        if !selected.contains(bucket) {
            for object in node.object_index.iter().chain(node.deleted_object_index.iter()) {
                if filter.as_ref().is_none_or(|words| {
                    let bit = retirement_owner_filter_bit(*object, words.len() * 64);
                    words[bit / 64] & (1 << (bit % 64)) != 0
                }) {
                    objects.remove(object);
                }
            }
            if objects.is_empty() {
                break;
            }
        }
    }
    objects
}

fn retirement_owner_filter_bit(id: u64, bits: usize) -> usize {
    ((id ^ (id >> 32)) as usize) & (bits - 1)
}

impl TemporalEngine {
    /// Remove only fallback placements that the captured physical image makes redundant.
    pub(super) fn prepare_checkpoint_wal_retirements(
        &self,
        shard_id: ShardId,
        snapshot: &mut ShardState,
        retained_objects: std::collections::HashSet<u64>,
        described_wal_blocks: usize,
    ) -> Vec<block_in_wal::RegistrationRetirement> {
        self.prepare_checkpoint_wal_retirements_scoped(
            shard_id, snapshot, retained_objects, described_wal_blocks, None,
        )
    }

    fn prepare_checkpoint_wal_retirements_scoped(
        &self,
        shard_id: ShardId,
        snapshot: &mut ShardState,
        mut retained_objects: std::collections::HashSet<u64>,
        described_wal_blocks: usize,
        selected_objects: Option<&RetirementOwnerIds>,
    ) -> Vec<block_in_wal::RegistrationRetirement> {
        // Every retirement must match a placement in this captured image.
        if snapshot.wal_resident_blocks.is_empty()
            || selected_objects.is_some_and(|objects| objects.is_empty())
        {
            return Vec::new();
        }
        // Logical proposals require an object absent from retained_objects. If every
        // selected object is retained and there are no physical registrations, the
        // final selected-object filter cannot leave any proposal. No registry walk
        // or model fallback is needed to derive that same empty result.
        if selected_objects.is_some_and(|objects| objects.iter().all(|id| retained_objects.contains(id)))
            && !block_in_wal::has_physical_registrations(&self.block_store, shard_id)
        {
            #[cfg(test)]
            let force_scan = FORCE_RETAINED_OWNER_REGISTRY_SCAN.with(std::cell::Cell::get);
            #[cfg(not(test))]
            let force_scan = false;
            if !force_scan {
                #[cfg(test)]
                RETAINED_OWNER_RETIREMENT_SKIPS.with(|count| count.set(count.get() + 1));
                return Vec::new();
            }
        }
        let mut retirements = if bulk_ingest_mode() {
            Vec::new()
        } else {
            block_in_wal::unreferenced_registrations(
                &self.block_store, shard_id, &self.wal_store, &retained_objects,
            )
        };
        retirements.retain(|retirement| {
            snapshot.wal_resident_blocks.get(&retirement.folded_key)
                .is_some_and(|placement| placement.log_id == retirement.log_id
                    && placement.sequence == retirement.sequence)
        });
        if !retirements.is_empty() {
            // Released bucket markers are memory-only. Their serialized model maps
            // still own frames even when the decoded bucket has no block entries.
            //
            // Only WAL addresses can protect a proposed registration. Reuse the
            // absence proof on unchanged string trees during the fallback walk.
            storage_bucket_internals::visit_wal_model_live_blocks(
                snapshot,
                |kind, object_key, _address| {
                    retained_objects.insert(stable_block_object_id(
                        shard_id,
                        kind.as_str(),
                        object_key.as_str(),
                    ));
                },
            );
            retirements = block_in_wal::unreferenced_registrations(
                &self.block_store, shard_id, &self.wal_store, &retained_objects,
            );
            retirements.retain(|retirement| {
                snapshot.wal_resident_blocks.get(&retirement.folded_key)
                    .is_some_and(|placement| placement.log_id == retirement.log_id
                        && placement.sequence == retirement.sequence)
            });
        }
        retirements.extend(block_in_wal::unreferenced_physical_registrations(
            &self.block_store, shard_id, &self.wal_store, snapshot, false,
        ));
        retirements.retain(|retirement| {
            snapshot.wal_resident_blocks.get(&retirement.folded_key)
                .is_some_and(|placement| placement.log_id == retirement.log_id
                    && placement.sequence == retirement.sequence)
        });
        if let Some(objects) = selected_objects {
            retirements.retain(|retirement| objects.contains(&retirement.object_id()));
        }
        if !retirements.is_empty() {
            // A legacy or unnameable index is not proof that a frame is unused.
            if !retirement_wal_coverage_matches(snapshot, described_wal_blocks) {
                retirements.clear();
            } else {
                for retirement in &retirements {
                    snapshot.wal_resident_blocks.remove(&retirement.folded_key);
                }
                // Retirement used to re-encode a decoded image, whose field stamp
                // had been filled from the container header.
                snapshot.index_format_version = SHARD_INDEX_FORMAT_VERSION;
            }
        }
        retirements
    }

    /// Commit proposals only after durable publication, never over a newer load or write.
    ///
    /// The proposals are applied in chunks of at most `RETIREMENTS_PER_HOLD`, each under its own
    /// write hold of the shard, so a dump that retires a whole seeded shard's fallbacks does not
    /// keep every writer out for the length of the list (one hold of ~1 s at 100k keys before).
    /// Each retirement is independent of the others -- it drops one placement that the published
    /// image already describes, and only if that placement is still the one proposed -- so a
    /// prefix of the list is as safe to apply as all or none of it. Every chunk re-checks, under
    /// its own hold, the two conditions the single hold checked once, and the first chunk that
    /// finds them false stops the rest; those are left for a later dump, as before.
    pub(super) fn finish_checkpoint_wal_retirements(
        &self,
        shard_id: ShardId,
        publication: &checkpoint_publication::CheckpointPublication,
        anchor: u64,
        mut retirements: Vec<block_in_wal::RegistrationRetirement>,
    ) {
        // Lowest sequence first: the oldest registration pins the log's retention floor, so when
        // a later chunk is skipped the chunks that did land moved the floor as far as they could.
        retirements.sort_unstable_by_key(|retirement| (retirement.sequence, retirement.log_id));
        let per_hold = retirements_per_hold();
        let mut detached = block_in_wal::CheckpointRetirements::new(
            &self.block_store, shard_id, per_hold.min(retirements.len()),
        );
        let mut remaining = retirements.into_iter().peekable();
        while remaining.peek().is_some() {
            let mut chunk: Vec<_> = remaining.by_ref().take(per_hold).collect();
            let applied = self.shards.with_state_mut_capped(shard_id, "checkpoint_wal_retire", |state, visited| {
                let Some(shard) = state else { return false };
                visited.add(chunk.len() as u64);
                // A changed shard may need a newer frame, or belong to a different load.
                // Leave its bookkeeping alone; a later dump can retry the retirement.
                if !(self.checkpoint_publications.is_current_after_publish(publication)
                    && self.wal_store.stats_without_rescan(shard_id).last_sequence == anchor)
                {
                    return false;
                }
                note_retirement_hold(chunk.len());
                chunk.retain(|retirement| {
                    shard.wal_resident_blocks.get(&retirement.folded_key)
                        .is_some_and(|placement| placement.log_id == retirement.log_id
                            && placement.sequence == retirement.sequence)
                });
                // A contended block_store cell is left for a later dump rather than blocked on,
                // same as the staleness check above: do not touch the shard's own bookkeeping
                // until the logical-cell side has actually retired, or these registrations would
                // never be retried.
                if !block_in_wal::try_detach_checkpoint_registrations(&mut detached, &chunk) {
                    return false;
                }
                for retirement in &chunk {
                    shard.wal_resident_blocks.remove(&retirement.folded_key);
                }
                true
            });
            detached.settle();
            if !applied {
                let left = chunk.len() + remaining.count();
                note_retirements_left(left);
                tracing::debug!(shard_id, left, "dump left WAL fallback retirements for a later dump");
                break;
            }
            after_retirement_hold();
        }
    }

    /// A new index root cannot infer ownership from another store's slab filenames.
    /// Give the destination a separate block root and import the actual slab bytes.
    #[cfg(test)]
    pub(crate) fn transfer_fixture_slabs_to(&self, destination: &Self) {
        let blocks = self.block_store();
        blocks.sync_durable().unwrap();
        for id in blocks.slab_ids().unwrap() {
            let (bytes, owner) = blocks.read_slab_for_transfer(id).unwrap();
            destination.block_store().install_transferred_slab(id, &bytes, owner).unwrap();
        }
    }

    /// Compatibility fixtures that exercise retained exports must explicitly store
    /// them. An ordinary dump publishes only to the index log.
    #[cfg(test)]
    pub(crate) fn create_stored_export_fixture(
        &self,
        shard_id: ShardId,
        selected_buckets: impl IntoIterator<Item = u32>,
    ) -> Result<BucketDumpManifest, Status> {
        let export = self.create_bucket_dump_manifest(shard_id, selected_buckets)?;
        self.store_bucket_dump_manifest(&export).expect("store compatibility export");
        Ok(export)
    }

    pub fn create_bucket_dump_manifest(
        &self,
        shard_id: ShardId,
        selected_buckets: impl IntoIterator<Item = u32>,
    ) -> Result<BucketDumpManifest, Status> {
        self.create_bucket_dump_manifest_with_completion(shard_id, selected_buckets, None, false)
    }

    pub(crate) fn create_bucket_dump_manifest_and_clear(
        &self,
        shard_id: ShardId,
        selected_buckets: impl IntoIterator<Item = u32>,
        mark_items_dumped: bool,
    ) -> Result<BucketDumpManifest, Status> {
        // FAULT: the dump's IO fails, as a durability barrier that returned an error would.
        #[cfg(test)]
        if std::env::var_os("TS_FAULT_DUMP_IO_FAILS").is_some() {
            return Err(Status::error("slot_dump_failed", "injected dump IO failure"));
        }
        self.create_bucket_dump_manifest_with_completion(
            shard_id, selected_buckets, Some(mark_items_dumped), false,
        )
    }

    /// Publish successor coverage for an already stored export, not for ordinary Dump.
    pub(super) fn refresh_stored_relocation_export(
        &self, shard_id: ShardId, selected_buckets: &[u32],
    ) -> Result<BucketDumpManifest, Status> {
        if selected_buckets.is_empty() || bulk_ingest_mode() {
            return Err(Status::error("relocation_export_unavailable",
                "stored export refresh requires selected buckets and a live capture"));
        }
        let slot = self.pass_slot(shard_id);
        let _lifecycle = try_pass_lock(&*slot).ok_or_else(|| Status::error(
            "relocation_export_unavailable", "the shard lifecycle pass is busy"))?;
        self.create_bucket_dump_manifest_with_completion(
            shard_id, selected_buckets.iter().copied(), None, true,
        )
    }

    /// Explicit provisioning or recovery, before this engine or its physical store is cloned.
    #[cfg(target_os = "linux")]
    pub(crate) fn initialize_local_stored_export_roots(&mut self, issue_local_binding: bool) -> std::io::Result<()> {
        let namespace = self.block_store.begin_stored_export_census(&self.index_dir, issue_local_binding)?;
        let roots = self.stage_cold_stored_export_pins(&namespace)?;
        self.block_store.install_cold_export_pin_set(&namespace, &self.index_dir, roots)
    }

    /// Before installing served storage routes, refuse to hide a local relocation binding.
    /// Either half of a pair is enough to require resolution by the local owner.
    #[doc(hidden)]
    pub fn has_local_relocation_binding(blocks: &std::path::Path, index: &std::path::Path) -> bool {
        use crate::block_store::stored_export_namespace::local_binding_may_exist;
        local_binding_may_exist(blocks) || local_binding_may_exist(index)
    }

    /// Reopen an existing local relocation binding during startup, before cloning the store or
    /// loading a shard. Unbound stores stay on their ordinary path. This never issues a binding.
    #[doc(hidden)]
    pub fn reopen_local_relocation_exports_if_present(&mut self) -> std::io::Result<()> {
        if !self.block_store.has_managed_stored_exports()
            && !crate::block_store::stored_export_namespace::local_binding_may_exist(&self.index_dir) {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        { self.initialize_local_stored_export_roots(false) }
        #[cfg(not(target_os = "linux"))]
        { Err(std::io::Error::new(std::io::ErrorKind::Unsupported,
            "managed local relocation exports require Linux file identity")) }
    }

    /// Stage every cold root before changing catalog ownership.
    #[cfg(target_os = "linux")]
    pub(super) fn stage_cold_stored_export_pins(
        &self, namespace: &crate::block_store::stored_export_namespace::LocalStoredExportNamespace,
    ) -> Result<Vec<(
        crate::block_store::StoredExportPinKey, (u32, u32), crate::block_store::BlockStoreReadSnapshot,
    )>, std::io::Error> {
        let mut roots = Vec::new();
        namespace.visit_manifests(|shard_id, id, bytes| {
            let manifest = decode_bucket_dump_manifest(bytes).map_err(|err|
                std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string()))?;
            if manifest.shard_id != shard_id || manifest.manifest_id != id || manifest.checksum.is_empty() {
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidData,
                    "stored export bytes do not match the captured file identity"));
            }
            require_physical_relocation_export(&manifest)?;
            let mut retained = crate::block_store::BlockStoreReadSnapshot::new(&self.block_store);
            self.validate_bucket_dump_manifest_with(&manifest, true, |address| {
                self.block_store.validate_cold_export_entry(address, &mut retained)
            }).map_err(|status| std::io::Error::new(std::io::ErrorKind::InvalidData, status.message))?;
            let image = installable_image(&manifest).map_err(|err|
                std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string()))?;
            let mut snapshot = decode_index_bytes(image).map_err(|err|
                std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string()))?;
            rebuild_unserialized_model_maps_from_bucket_index(&mut snapshot);
            let range = relocation_source_range(&snapshot).map_err(|status|
                std::io::Error::new(std::io::ErrorKind::InvalidData, status.message))?;
            super::portable_checkpoint::complete_cold_local_relocation_pins(
                &self.block_store, &snapshot, &mut retained,
            )?;
            roots.push((crate::block_store::StoredExportPinKey {
                shard_id: manifest.shard_id,
                manifest_id: manifest.manifest_id.clone(),
                manifest_checksum: manifest.checksum.clone(),
            }, range, retained));
            Ok(())
        })?;
        Ok(roots)
    }

    fn create_bucket_dump_manifest_with_completion(
        &self,
        shard_id: ShardId,
        selected_buckets: impl IntoIterator<Item = u32>,
        completion: Option<bool>,
        store_relocation_export: bool,
    ) -> Result<BucketDumpManifest, Status> {
        let selected_buckets = selected_buckets.into_iter().collect::<BTreeSet<_>>();
        #[cfg(target_os = "linux")]
        let export_namespace = if store_relocation_export {
            Some(self.block_store.ready_local_stored_export_namespace(&self.index_dir)
                .map_err(|err| Status::error("relocation_export_unavailable", err.to_string()))?
                .ok_or_else(|| Status::error("relocation_export_unavailable", "stored export roots have not been admitted"))?)
        } else { None };
        #[cfg(not(target_os = "linux"))]
        if store_relocation_export {
            return Err(Status::error("relocation_export_unavailable", "no supported stored export namespace"));
        }
        // Where this dump's time goes, by the same phases the stall probe names; recorded on every
        // exit, so a failed dump reports what it spent too.
        let mut dump_phases = DumpPhases::start();
        let owner = self.shards.handle(shard_id)
            .ok_or_else(|| Status::error("shard_not_loaded", "shard is not loaded"))?;
        #[cfg(test)]
        BEFORE_DUMP_CHECKPOINT_CAPTURE.with(|cell| {
            let hook = cell.borrow_mut().take();
            if let Some(hook) = hook { hook(); }
        });
        // Summaries and physical coverage must describe the same captured image, including
        // when bulk export reads an older base instead of the live owner.
        let bulk_capture = bulk_ingest_mode();
        #[cfg(test)]
        let request_wal_commit = !SKIP_THE_DUMP_LOG_BARRIER.with(std::cell::Cell::get)
            && !DUMP_SYNCS_THE_WHOLE_LOG_TAIL.with(std::cell::Cell::get);
        #[cfg(not(test))]
        let request_wal_commit = true;
        let request_before_pages = completion.is_some() && !bulk_capture;
        if request_wal_commit && request_before_pages {
            let prefix = owner.with_read(|state| state.and_then(ShardState::checkpoint_wal_sequence))
                .unwrap_or(0);
            self.wal_store.request_commit_barrier(shard_id, prefix);
            #[cfg(test)]
            crate::wal::dump_commit_request_tests::after_dump_dispatch_for_test();
        }
        // THE DUMPED BUCKETS' LOG-RESIDENT CONTAINER ELEMENTS MOVE INTO BLOCKS FIRST, so the image
        // captured below names a block address for each of them, and the log record stops being
        // their only copy once this manifest is published. Only a completing dump moves, and only
        // for the buckets it captures. See `materialize_resident_container_blocks_in_buckets`.
        //
        // A LOG-RESIDENT STRING STAYS IN THE LOG. The dump writes no block for it: the image names
        // its log address, its registration keeps the log's retention floor at its record, and the
        // log-piece relocation (`relocate_wal_piece_values_bounded`) is what moves it into a slab,
        // when a sealed piece is worth reclaiming. A string is one value overwritten whole, so a
        // block written at each dump is superseded by the next write and is only more to compact.
        if completion.is_some() && !bulk_capture {
            #[cfg(test)]
            super::writer_stall_probe::set_phase("dump: move the dumped buckets' log-resident values");
            #[cfg(test)]
            let strings_too = std::env::var_os("TS_PLANT_DUMP_MOVES_STRINGS").is_some();
            #[cfg(not(test))]
            let strings_too = false;
            let strings_moved = if strings_too {
                self.materialize_resident_blocks_in_buckets(shard_id, &selected_buckets)
            } else {
                0
            };
            // A DIRTY CONTROL-STATE KEY'S SERIES IS WRITTEN HERE, not on the write path, so the image
            // below names a block for it. See `write_control_state_series_in_buckets`.
            let moved = strings_moved
                + self.materialize_resident_container_blocks_for_owner_in_buckets(&owner, &selected_buckets)
                + self.write_control_state_series_for_owner_in_buckets(&owner, &selected_buckets);
            // The block copies are durable before anything else runs on the dropped registrations.
            // The publication barrier below would also cover them, but the order it relies on --
            // no log reclaim between the move and the publish -- is not this function's to promise.
            if moved > 0 {
                self.block_store.sync_durable_shard(shard_id).map_err(|err| {
                    Status::error("slot_dump_failed", format!("block durability barrier failed after moving log-resident values: {err}"))
                })?;
            }
        }
        dump_phases.enter("dump: capture checkpoint (clone under read guard)");
        #[cfg(test)]
        super::writer_stall_probe::set_phase("dump: capture checkpoint (clone under read guard)");
        // A completing report installs no image and confers no Index read bound.
        // Number it without draining the command queue before the recipient joins.
        // The mandatory final bucket-record append still flushes and commits it.
        let index_log_sequence = if completion.is_some() && !bulk_capture {
            self.index_log_store.last_sequence_unflushed(shard_id)
        } else {
            self.index_log_store.stats_without_rescan(shard_id).last_sequence
        };
        if let Some(mark_items_dumped) = completion.filter(|_| !bulk_capture && !selected_buckets.is_empty()) {
            #[cfg(test)]
            let force_full = FORCE_FULL_COMPLETING_CAPTURE.with(std::cell::Cell::get);
            #[cfg(not(test))]
            let force_full = false;
            if !force_full {
                // Only capture eligibility falls back. A frame or recipient refusal after
                // admission propagates, leaving the original dirty work for a retry.
                use self::selected_dump_record_capture::SelectedRecordCaptureUnavailable::Retention;
                let mut capture = self.capture_retained_string_dump_records_for_owner(&owner, &selected_buckets, &mut dump_phases);
                if matches!(&capture, Err(Retention(crate::wal::DumpRetentionUnavailable::Busy))) {
                    // Release the serving view before yielding. A fresh capture obtains its
                    // own owner snapshot, anchor, and retention pin.
                    std::thread::yield_now();
                    capture = self.capture_retained_string_dump_records_for_owner(&owner, &selected_buckets, &mut dump_phases);
                }
                if let Ok(capture) = capture {
                    #[cfg(test)]
                    SELECTED_COMPLETING_CAPTURE_ATTEMPTS.with(|count| count.set(count.get() + 1));
                    return capture.complete_retained_strings(
                        self, index_log_sequence, mark_items_dumped, request_wal_commit, &mut dump_phases,
                    );
                }
            }
        }
        let mut retained_export_slabs = None;
        let mut selected_owners = None;
        let (mut dump_index_state, mut captured_bytes, publication, captured_growth) = if store_relocation_export {
            let (snapshot, publication, retained) = self.capture_relocation_export_source(&owner)
                .map_err(|err| Status::error("relocation_export_unavailable", err.to_string()))?;
            retained_export_slabs = Some(retained);
            (snapshot, None, publication, None)
        } else if bulk_capture {
            let publication = self.shards.with_handle_state(&owner, |state| {
                state.map(|_| self.checkpoint_publications.capture(shard_id))
            }).ok_or_else(|| Status::error("shard_not_loaded", "shard is not loaded"))?;
            let bytes = self.export_index_bytes(shard_id)
                .map_err(|err| Status::error("slot_dump_failed", err.to_string()))?;
            let snapshot = crate::engine::decode_index_bytes(&bytes)
                .map_err(|err| Status::error("slot_dump_failed", err.to_string()))?;
            let growth = self.wal_store.capture_dump_fence(shard_id, snapshot.applied_wal_sequence.unwrap_or(0));
            (snapshot, Some(bytes), publication, growth)
        } else {
            let scope = (completion.is_some() && !selected_buckets.is_empty()).then_some(&selected_buckets);
            let (snapshot, publication, growth, owners) =
                self.capture_bucket_dump_checkpoint_for_owner_with_wal_growth(&owner, scope)
                .ok_or_else(|| Status::error("checkpoint_unavailable",
                    "shard is unloaded or its WAL application is incomplete"))?;
            selected_owners = owners;
            (snapshot, None, publication, growth)
        };
        #[cfg(test)]
        super::dump_growth_tests::after_capture()?;
        // The detached capture fixes the required block cut. Its remaining preparation
        // only reads the capture and can overlap the writer's durability barrier.
        let block_sync = if completion.is_some() && !bulk_capture && !store_relocation_export {
            let index_bound = self.index_log_store.supports_same_piece_dump()
                && self.enable_index_bound_dump_writes(shard_id).map_err(|error| {
                    Self::dump_recipient_failure("slab format activation", false, error)
                })?;
            // The logical-size coverage counter resets on reopen. Use the loaded rows.
            DumpBlockSync::for_capture(self, shard_id, dump_index_state.strings().len() as u64, index_bound)
        } else {
            DumpBlockSync::Serial
        };
        let relocation_range = if store_relocation_export {
            let range = relocation_source_range(&dump_index_state)?;
            if range != dump_index_state.routing_range() {
                return Err(Status::error("relocation_export_scope_changed",
                    "the current routing range differs from the qualified source image"));
            }
            #[cfg(target_os = "linux")]
            if !self.block_store.stored_export_range_matches(shard_id, range) {
                return Err(Status::error("relocation_export_scope_changed",
                    "the managed namespace retains an earlier source ownership range"));
            }
            // This working ledger is not serialized. Export only the persisted report facts;
            // retained physical tombstone entries still contribute to the v3 report below.
            dump_index_state.dirty_objects = Default::default();
            Some(range)
        } else { None };
        let capture_bucket = |key: &str| match relocation_range {
            Some((start, end)) => super::hashing::block_routing_bucket(key, start, end),
            None => self.routing_bucket_for_key(shard_id, key),
        };
        let image_wal_anchor = dump_index_state.applied_wal_sequence;
        // Exports use their captured image's prefix. Completing Dumps already requested
        // progress before page preparation; the final barrier still joins this image's cut.
        if request_wal_commit && !request_before_pages {
            self.wal_store.request_commit_barrier(shard_id, image_wal_anchor.unwrap_or(0));
            #[cfg(test)]
            crate::wal::dump_commit_request_tests::after_dump_dispatch_for_test();
        }
        if bulk_capture && completion.is_some() {
            let covered = owner.with_read(|state| {
                let Some(shard) = state else { return false; };
                let Some(anchor) = image_wal_anchor else { return false; };
                shard.checkpoint_wal_sequence() == Some(anchor)
                    && self.wal_store.stats_without_rescan(shard_id).last_sequence == anchor
            });
            if !covered {
                return Err(Status::error("bulk_dump_uncovered_image",
                    "bulk dump image does not cover the current owner and WAL tail"));
            }
        }
        dump_phases.enter("dump: select retirement owners");
        #[cfg(test)]
        super::writer_stall_probe::set_phase("dump: select retirement owners");
        let retirement_objects = (completion.is_some() && !bulk_capture
            && !selected_buckets.is_empty() && !dump_index_state.wal_resident_blocks.is_empty())
            .then(|| selected_retirement_objects(&dump_index_state, &selected_buckets));
        let (empty_owners, mut retired_keys) = if completion.is_some() && !bulk_capture {
            qualified_empty_owners::normalize_selected(&mut dump_index_state, &selected_buckets)
        } else {
            Default::default()
        };
        #[cfg(test)]
        if let Some(observe) = OBSERVE_NORMALIZED_DUMP_CAPTURE.with(|slot| slot.borrow_mut().take()) {
            observe(&dump_index_state);
        }
        if !empty_owners.ids.is_empty() {
            captured_bytes = None;
        }
        dump_phases.enter("dump: summaries walk of the captured copy");
        #[cfg(test)]
        super::writer_stall_probe::set_phase("dump: summaries walk of the captured copy");
        let mut retained_objects = std::collections::HashSet::new();
        let mut block_slab_ids = BTreeSet::new();
        let mut described_wal_blocks = 0usize;
        let mut lifecycle = ObjectLifecycleAccumulator::default();
        let mut legacy_deleted = ObjectLifecycleAccumulator::default();
        let mut wal_inventory = DumpWalInventory::new();
        // A transient completion proves only its selected buckets. An installable
        // manifest inventories every slab and WAL frame in its whole-shard image.
        let completion_scope = (completion.is_some() && !bulk_capture && !selected_buckets.is_empty())
            .then_some(&selected_buckets);
        // Retain only WAL rows for the later proof, not physical rows in the shard.
        let mut observe_entry = |entry: &LiveBlockEntry| {
            let slab = entry.address.block_slab_id();
            block_slab_ids.insert(slab);
            if crate::wal_record::is_wal_resident(slab) {
                retained_objects.insert(expected_live_block_object_id(shard_id, entry));
                if !dump_index_state.bucket_index.released_buckets.contains(&entry.filed_routing_bucket) {
                    described_wal_blocks += 1;
                }
            }
            let bucket = entry.filed_bucket().unwrap_or_else(|| capture_bucket(&entry.object_key));
            if selected_buckets.is_empty() || selected_buckets.contains(&bucket) {
                if entry.deleted {
                    legacy_deleted.observe(shard_id, entry);
                } else {
                    lifecycle.observe(shard_id, entry);
                }
            }
        };
        let (start, end) = relocation_range.unwrap_or_else(|| self
            .infos
            .read()
            .expect("info lock poisoned")
            .get(&shard_id)
            .map(|info| (info.start_routing_bucket, info.end_routing_bucket))
            .unwrap_or((0, u32::MAX)));
        let summaries = super::storage_reporting::selected_bucket_storage_summaries_from_visit(
            &dump_index_state, start, end, &selected_buckets, |consume| {
                let observe = |entry: LiveBlockEntry| {
                    consume(&entry);
                    observe_entry(&entry);
                    if completion_scope.is_none() {
                        wal_inventory.observe(entry);
                    }
                };
                if let Some(scope) = completion_scope {
                    visit_live_block_entries_for_selected_buckets(&dump_index_state, scope, selected_owners.as_ref(), observe);
                } else {
                    visit_live_block_entries(&dump_index_state, observe);
                }
        });
        // The remaining dump phases no longer consult captured owner lists.
        drop(selected_owners);
        let mut bucket_summaries = summaries
            .into_iter()
            .filter(|summary| {
                selected_buckets.is_empty() || selected_buckets.contains(&summary.routing_bucket)
            })
            .collect::<Vec<_>>();
        empty_owners.append_empty_coverage(&mut bucket_summaries);
        if store_relocation_export {
            // The completed full-image traversal also proves absence from a selected bucket.
            // Record that coverage even when no live bucket node survived the deletion.
            if !selected_buckets.iter().all(|bucket| (start..=end).contains(bucket)) {
                return Err(Status::error("relocation_export_scope_changed",
                    "selected buckets are outside the current export owner range"));
            }
            let described: BTreeSet<_> = bucket_summaries.iter()
                .map(|summary| summary.routing_bucket).collect();
            bucket_summaries.extend(selected_buckets.difference(&described).map(|&routing_bucket| {
                crate::engine::reports::BucketStorageSummary { routing_bucket, ..Default::default() }
            }));
        }
        bucket_summaries.sort_by_key(|summary| summary.routing_bucket);
        dump_phases.enter("dump: WAL-resident retirements");
        #[cfg(test)]
        super::writer_stall_probe::set_phase("dump: WAL-resident retirements");
        let retirements = if store_relocation_export {
            Vec::new()
        } else {
            self.prepare_checkpoint_wal_retirements_scoped(
                shard_id, &mut dump_index_state, retained_objects, described_wal_blocks,
                retirement_objects.as_ref(),
            )
        };
        if !retirements.is_empty() {
            // Retirement removes placement metadata, not the live block rows inventoried above.
            captured_bytes = None;
        }
        // THE PER-BUCKET DUMP RECORDS, taken from the same captured state as the image: for each
        // dumped bucket, the blocks and per-key state of the keys it held dirty, and the WAL
        // sequence the capture reflects. Written to the index log after the image is durable and
        // before the meta record (below). A completing, non-bulk dump only, like the move.
        let bucket_dumps: Vec<crate::index_log::CapturedBucketDump> = if completion.is_some() && !bulk_capture {
            let dumped_wal_sequence = image_wal_anchor.unwrap_or(0);
            bucket_summaries
                .iter()
                .map(|summary| summary.routing_bucket)
                .filter_map(|routing_bucket| {
                    let keys = retired_keys.remove(&routing_bucket).unwrap_or_else(|| {
                        dump_index_state.dirty_objects.keys_in_bucket(routing_bucket)
                    });
                    if keys.is_empty() {
                        return None;
                    }
                    Some(build_bucket_dump(
                        &dump_index_state, routing_bucket, dumped_wal_sequence, &keys, start, end,
                    ))
                })
                .collect()
        } else {
            Vec::new()
        };
        // Dirty-object bookkeeping is process-local and was absent from the decoded
        // checkpoint previously used for this durable report.
        dump_index_state.dirty_objects.clear();
        let completed_released_rows =
            captured_bytes.is_none() && !dump_index_state.bucket_index.released_buckets.is_empty();
        if completed_released_rows {
            super::storage_bucket_internals::restore_released_buckets_in_checkpoint(
                &mut dump_index_state, shard_id,
            );
            wal_inventory.invalidate();
        }
        // Capture first, then sync, then publish. A writer can advance the served index
        // while the barrier runs; capturing afterwards could publish data it did not cover.
        // Preparation can advance the capture beyond the early request. Queue that exact
        // final cut before waiting on pages; the durable join below remains mandatory.
        let durable_slab_cut = self.join_captured_dump_recipients(
            shard_id, image_wal_anchor, request_wal_commit, request_before_pages, block_sync, &mut dump_phases,
        )?;
        // THE BARRIER ABOVE ENDS THE "wal flush" PHASE. What follows -- the manifest id, the slab set
        // of the whole image and, when any entry lives in the log, the proof that re-reads and hashes
        // every resident entry's log frame -- used to be charged to it, so a round dominated by the
        // proof read as a log flush. It is timed under its own name.
        dump_phases.enter("dump: wal dependency proof");
        #[cfg(test)]
        super::writer_stall_probe::set_phase("dump: wal dependency proof");
        // The manifest's replay watermark MUST equal the WAL sequence the EMBEDDED index
        // actually reflects -- NOT the live WAL tail. Under MATRIXARK_BULK_INGEST the on-disk
        // index (what export_index_bytes returns) stays frozen at the last flush_shard_index
        // anchor while the WAL tail races ahead (per-command index persist is a no-op in bulk
        // mode). Taking the live tail here made install set replay_watermark PAST records the
        // embedded index never captured, so on reload WAL replay skipped them and reclaim
        // truncated them -> silent data loss. couples the two by construction: Load replays
        // from the dumped-log id stored INSIDE the dumped index, so the
        // replay cursor always equals the state the index captured. Derive the watermark from the
        // embedded index's own anchor so reload replays exactly the WAL suffix it lacks.
        // An unanchored frozen image claims no records, never the live tail after capture.
        let wal_sequence = image_wal_anchor.unwrap_or(0);
        let parent = latest_bucket_dump_manifest_at(&self.index_dir, shard_id);
        // Distinct captures must not replace one another within the clock's resolution.
        let created_unix_ms = publication.allocate_dump_time_ms(
            now_ms(), parent.as_ref().map_or(0, |manifest| manifest.created_unix_ms),
        ).map_err(|error| Status::error("slot_dump_failed", error.to_string()))?;
        let manifest_id = format!("{shard_id}-{index_log_sequence}-{created_unix_ms}");
        // Managed relocation successors carry whole independent images, not parent deltas.
        let parent_manifest_id = if store_relocation_export { None } else {
            parent.map(|manifest| manifest.manifest_id)
        };
        // EVERY SLAB THE EMBEDDED INDEX WILL INSTALL, not only the dumped buckets'.
        //
        // `index_bytes` above is the WHOLE-SHARD index, and #1642 proved it has to stay whole:
        // install writes the decoded index as THE durable index for the shard, retention keeps the
        // newest manifest and nothing else, and a manifest carrying only its own buckets installs
        // a shard missing every bucket it did not name. `block_slab_ids` is the whole of what the
        // collector holds back -- `run_gc_inner` extends its live set with it,
        // `storage_block_gc_dependency_plan` blocks on it, and the block-GC retain floor steps over
        // it -- so deriving it from the DUMPED buckets alone left the slabs behind the unnamed
        // buckets' blocks pinned by nothing. Compaction relocates those blocks, the slab goes stale,
        // the sweep destroys it, and this manifest still points at it; neither
        // `validate_bucket_dump_manifest` nor the install preflight notices, because both filter
        // what they probe down to `bucket_ids`. Measured on that shape: install returns Ok, the
        // named bucket restores 5/5 and the unnamed buckets restore 0/8.
        //
        // The two scopes have to agree, and #1642 closed the other direction. So they agree by
        // WIDENING the slab set to everything the index can install.
        //
        // Derived from the EMBEDDED index rather than from the bucket summaries, because the
        // embedded index is what install decodes and what `validate_bucket_dump_manifest` checks
        // this against -- under bulk ingest the exported index and the volatile summaries are not
        // the same state. The index walk above is shared with the object-lifecycle report.
        // Retirement additionally checks the model maps when unused registrations need proof.
        if completed_released_rows {
            block_slab_ids.clear();
            visit_live_block_entries(&dump_index_state, |entry| {
                block_slab_ids.insert(entry.address.block_slab_id());
            });
        }
        // Scope limits frame verification, but the inventory and its retention
        // floor still describe the complete captured image.
        let scoped_image_has_wal = completion_scope.is_some()
            && !dump_index_state.bucket_index.bucket_map.is_empty()
            && !retirement_wal_coverage_matches(&dump_index_state, 0);
        if scoped_image_has_wal {
            block_slab_ids.insert(crate::engine::HOT_BLOCK_SLAB_ID);
            wal_inventory.invalidate();
        }
        let block_slab_ids = block_slab_ids.into_iter().collect::<Vec<_>>();
        let mut wal_proof = if block_slab_ids.iter().copied().any(crate::wal_record::is_wal_resident) {
            // A reused bulk image was decoded before capture. A new image
            // was encoded from this completed owned state.
            let entries = wal_inventory.finish(&dump_index_state);
            // A COMPLETING DUMP PROVES THE LOG FRAMES OF THE BUCKETS IT DUMPS. It publishes no manifest,
            // so there is no commitment for an installer to compare; what it owes the log is the floor,
            // which stays the lowest placement of the whole image, and a proof that what it rewrites is
            // bound to its frames. A bucket it does not select was proven by the dump that wrote it.
            // Re-reading every resident frame of the shard on each dump was the cost of a dump round.
            // Empty at the Dump API means every bucket, whereas an empty proof scope means none.
            let prepared = self.prepare_local_dump_wal_dependencies_scoped(
                shard_id, wal_sequence, &dump_index_state, &entries,
                super::dump_wal_dependencies::DumpWalSource::RecoveryCapture, completion_scope,
            )?;
            let proof = if completion.is_some() && !bulk_capture {
                prepared.verify_record_bindings()?.map(CapturedDumpWalProof::Records)
            } else {
                prepared.verify()?.map(CapturedDumpWalProof::Image)
            }.ok_or_else(|| Status::error("slot_dump_invalid_wal_binding",
                "captured resident dump has no verified WAL dependencies"))?;
            Some(proof)
        } else {
            None
        };
        if let Some(proof) = &wal_proof {
            if proof.prune_capture_placements(&mut dump_index_state) {
                captured_bytes = None;
            }
        }
        dump_phases.enter("dump: serialize_index");
        #[cfg(test)]
        super::writer_stall_probe::set_phase("dump: serialize_index");
        // A COMPLETING DUMP SERIALIZES NO IMAGE: it writes no base and no manifest file, so the
        // whole-shard encode would be read by nothing. A dump that is exported or merged still
        // carries its image.
        let index_bytes = if completion.is_some() && !bulk_capture {
            Vec::new()
        } else {
            captured_bytes.unwrap_or_else(|| serialize_index(&dump_index_state))
        };
        dump_phases.enter("dump: sha256 of the image");
        #[cfg(test)]
        super::writer_stall_probe::set_phase("dump: sha256 of the image");
        let index_sha256 = sha256_hex_bytes(&index_bytes);
        dump_phases.enter("dump: wal floor of the image");
        #[cfg(test)]
        super::writer_stall_probe::set_phase("dump: wal floor of the image");
        let captured_wal_floor = captured_dump_wal_floor(&dump_index_state, wal_proof.as_ref().and_then(CapturedDumpWalProof::floor));
        dump_phases.enter("dump: object lifecycle finish");
        #[cfg(test)]
        super::writer_stall_probe::set_phase("dump: object lifecycle finish");
        // The v4 report describes live objects. Keep the legacy v3 report
        // shape for physical images and existing readers.
        if wal_proof.is_none() {
            lifecycle.merge(legacy_deleted);
        }
        let object_lifecycle = lifecycle.finish(
            &dump_index_state,
            &selected_buckets,
            capture_bucket,
        );

        let mut manifest = BucketDumpManifest {
            version: if wal_proof.is_some() { 4 } else { 3 },
            wal_frames: wal_proof.as_ref().map(|proof| proof.image_commitments().to_vec()).unwrap_or_default(),
            shard_id,
            manifest_id,
            manifest_kind: "slot_dump".to_string(),
            dump_generation_id: String::new(),
            source_manifest_ids: Vec::new(),
            source_manifest_coverage: Vec::new(),
            parent_manifest_id,
            base_manifest_id: None,
            load_version_handoff: None,
            created_unix_ms,
            bucket_ids: bucket_summaries
                .iter()
                .map(|summary| summary.routing_bucket)
                .collect(),
            block_slab_ids,
            wal_sequence,
            index_log_sequence,
            live_block_refs: bucket_summaries
                .iter()
                .map(|summary| summary.block_ref_count)
                .sum(),
            logical_bytes: bucket_summaries
                .iter()
                .map(|summary| summary.logical_bytes)
                .sum(),
            physical_bytes: bucket_summaries
                .iter()
                .map(|summary| summary.physical_bytes)
                .sum(),
            bucket_summaries,
            object_lifecycle,
            index_bytes,
            index_sha256,
            checksum: String::new(),
        };
        manifest.dump_generation_id = bucket_dump_generation_id(&manifest);
        let manifest_checksum = bucket_dump_manifest_checksum_in_place(&mut manifest)?;
        manifest.checksum = manifest_checksum;
        dump_phases.enter("dump: persist manifest + mark_dumped");
        #[cfg(test)]
        super::writer_stall_probe::set_phase("dump: persist manifest + mark_dumped");
        // A successful physical manifest can carry forward validated scan progress.
        // Its own periodic planner must still authorize a cut before adoption.
        if let Some(retained) = &retained_export_slabs {
            if manifest.block_slab_ids.iter().any(|&id|
                !crate::wal_record::is_wal_resident(id) && !retained.covers(id)) {
                return Err(Status::error("relocation_export_unavailable",
                    "the captured export contains an unprotected physical slab"));
            }
        }
        if store_relocation_export {
            require_physical_relocation_export(&manifest)
                .map_err(|err| Status::error("relocation_export_unavailable", err.to_string()))?;
            self.validate_bucket_dump_manifest_in(&manifest, true)?;
        }
        let publish_capture = || {
            if let Some(proof) = &mut wal_proof {
                proof.arm_adoption();
            }
            #[cfg(target_os = "linux")]
            if let Some(namespace) = &export_namespace {
                let key = crate::block_store::StoredExportPinKey {
                    shard_id, manifest_id: manifest.manifest_id.clone(), manifest_checksum: manifest.checksum.clone(),
                };
                let retained = retained_export_slabs.take().ok_or_else(||
                    std::io::Error::other("stored export has no captured slab pins"))?;
                let range = relocation_range.ok_or_else(|| std::io::Error::other("missing captured export range"))?;
                if !retained.transfer_to_stored_export(namespace, key, range) {
                    return Err(std::io::Error::other("stored export pins were not admitted"));
                }
                // Keep the root on any failure: a rename may have reached disk before
                // its final barrier failed. The next admitted census classifies it.
                namespace.publish_new_manifest(shard_id, &manifest.manifest_id, &encode_bucket_dump_manifest(&manifest))?;
                self.block_store.ready_local_stored_export_namespace(&self.index_dir)?
                    .ok_or_else(|| std::io::Error::other("stored export namespace lost admission"))?;
                return Ok(());
            }
            // Ordinary Dump only publishes bucket records and an Index frontier.
            #[cfg(test)]
            if !empty_owners.ids.is_empty()
                && FAIL_EMPTY_OWNER_AFTER_METADATA.with(|fail| fail.replace(false))
            {
                return Err(std::io::Error::other("injected empty-owner publication failure after metadata"));
            }
            if completion.is_none() || bulk_capture {
                if let Some(growth) = &captured_growth {
                    self.wal_store.mark_dumped_through(growth);
                }
            }
            Ok(())
        };
        let published = if completion.is_some() {
            self.checkpoint_publications.publish_dump_capture(&publication, publish_capture)
        } else {
            self.checkpoint_publications.publish(&publication, publish_capture)
        }.map_err(|err| Status::error("slot_dump_failed", err.to_string()))?;
        if published.is_none() {
            return Err(Status::error("checkpoint_superseded", "a newer checkpoint was published during capture"));
        }
        drop(retained_export_slabs);
        let retirements = if completion.is_some() {
            retirements
        } else {
            dump_phases.enter("dump: retirement under the shard write lock");
            #[cfg(test)]
            super::writer_stall_probe::set_phase("dump: retirement under the shard write lock");
            self.finish_checkpoint_wal_retirements(
                shard_id, &publication, wal_sequence, retirements,
            );
            Vec::new()
        };
        // The manifest is durable from here, so this shard's log is dumped up to its current
        // durable length. Marked AFTER the write and behind its `?`, never before: a watermark
        // that ran ahead of the manifest would let a restart mid-dump skip records the failed
        // dump never captured. Only this path marks it -- a MERGED manifest consolidates
        // existing dumps and its coverage is bounded by its sources, so it makes nothing newer
        // dumped and must not reset the growth counter.
        // The index-log is bounded by the storage-manager's consumer-aware index GC (see
        // `storage_wal_reclaim_plan` / `run_storage_manager_cycle`), which retains from the
        // durable dump frontier -- the min anchor across durable manifests, held back by any
        // lagging follower replay cursor or raft snapshot. That is the correct layer for GC
        // (this manifest-create path has no visibility into those consumers). A load installs no
        // manifest: it starts from the base image this dump makes durable below.
        dump_phases.enter("after the dump (rest of the round)");
        #[cfg(test)]
        super::writer_stall_probe::set_phase("after the dump (rest of the round)");
        if let Some(mark_items_dumped) = completion {
            self.finish_completing_dump_records(CompletingDumpCapture {
                shard_id, owner: &owner, publication: &publication,
                captured_growth: &captured_growth, manifest: &manifest,
                captured_wal_floor, image_wal_anchor, empty_owners: &empty_owners,
                bucket_dumps, retirements, bulk_capture, mark_items_dumped, durable_slab_cut,
            }, &mut dump_phases)?;

        }
        Ok(manifest)
    }

    fn join_captured_dump_recipients(
        &self,
        shard_id: ShardId,
        image_wal_anchor: Option<u64>,
        request_wal_commit: bool,
        request_before_pages: bool,
        block_sync: DumpBlockSync,
        dump_phases: &mut DumpPhases,
    ) -> Result<Option<crate::index_log::DurableSlabCut>, Status> {
        if request_wal_commit && request_before_pages {
            self.wal_store.request_commit_barrier(shard_id, image_wal_anchor.unwrap_or(0));
        }
        let cursor_permit = if matches!(block_sync, DumpBlockSync::CursorOnly) {
            DumpBlockSyncPermit::try_acquire(self)
        } else {
            None
        };
        dump_phases.enter(match &block_sync {
            DumpBlockSync::IndexBound => "dump: slab data sync for index cut",
            DumpBlockSync::IndexBoundWorker(_) => "dump: join slab data sync for index cut",
            DumpBlockSync::Worker(_) => "dump: join overlapping block sync",
            _ if cursor_permit.is_some() => "dump: cursor only overlapping sync",
            _ => "dump: block store sync_durable",
        });
        #[cfg(test)]
        super::writer_stall_probe::set_phase("dump: block store sync_durable");
        // THIS SHARD'S WRITER ONLY: the image names blocks this shard's writer appended.
        let mut durable_slab_cut = None;
        let pages = match block_sync {
            DumpBlockSync::IndexBound => self.block_store.sync_shard_for_index_cut(shard_id)
                .map(|cut| durable_slab_cut = cut),
            DumpBlockSync::Worker(barrier) | DumpBlockSync::IndexBoundWorker(barrier) =>
                barrier.wait().map(|cut| durable_slab_cut = cut),
            _ if cursor_permit.is_some() => self.block_store.sync_durable_shard_for_dump(shard_id),
            _ => self.block_store.sync_durable_shard(shard_id),
        }.map_err(|err| {
            let ownership_lost = matches!(&err, crate::block_store::BlockStoreError::Io(error)
                if Self::served_root_ownership_lost(error));
            Self::dump_recipient_failure("block durability", ownership_lost, err)
        });
        drop(cursor_permit);
        dump_phases.enter("dump: wal flush");
        #[cfg(test)]
        super::writer_stall_probe::set_phase("dump: wal flush");
        // THE LOG IS DURABLE UP TO WHAT THE IMAGE COVERS, NOT UP TO ITS TAIL. The record published
        // below claims the log records at or below the image's anchor, and only those; a record
        // after the anchor is replayed from the log, so its durability is its writer's business.
        //
        // This used to flush the whole tail: it waited for any group write in flight, then synced
        // the active piece while holding the group-commit lock every writer on the shard needs.
        // Under load that wait and that sync were most of a dump's time (85% of the capture in a
        // 100k run), and the writers stalled behind it.
        //
        // The barrier joins the ordinary group commit. A synchronous write is durable before it
        // is acknowledged, but it is applied before that -- under the shard lock, with its barrier
        // after the lock is released -- so the anchor can be a record whose group write is still
        // in flight. The barrier then waits for that write and syncs nothing of its own. When
        // everything up to the anchor is already durable it returns at once.
        #[cfg(test)]
        let (skip_barrier, sync_the_tail) = (
            SKIP_THE_DUMP_LOG_BARRIER.with(std::cell::Cell::get),
            DUMP_SYNCS_THE_WHOLE_LOG_TAIL.with(std::cell::Cell::get),
        );
        #[cfg(not(test))]
        let (skip_barrier, sync_the_tail) = (false, false);
        let wal = if sync_the_tail {
            self.wal_store.flush(shard_id).map(|_| ())
        } else if skip_barrier {
            Ok(())
        } else {
            self.wal_store.commit_barrier(shard_id, image_wal_anchor.unwrap_or(0))
        }
        .map_err(|err| {
            let ownership_lost = matches!(&err, crate::wal::WriteAheadLogError::Io(error)
                if Self::served_root_ownership_lost(error));
            Self::dump_recipient_failure("wal", ownership_lost, err)
        });
        // An error from either recipient refuses publication, but does not skip the join.
        Self::finish_dump_recipient_join(pages, wal)?;
        #[cfg(test)]
        crate::wal::dump_commit_request_tests::after_dump_join_for_test();
        Ok(durable_slab_cut)
    }

    fn served_root_ownership_lost(error: &std::io::Error) -> bool {
        error.get_ref().is_some_and(|source| {
            source.is::<crate::served_storage::ServedRootOwnershipLost>()
        })
    }

    fn dump_recipient_failure(recipient: &str, ownership_lost: bool, error: impl std::fmt::Display) -> Status {
        let code = if ownership_lost { "slot_dump_stream_aborted" } else { "slot_dump_failed" };
        Status::error(code, format!("{recipient} barrier failed before dump publication: {error}"))
    }

    pub(crate) fn is_dump_stream_aborted(status: &Status) -> bool {
        status.code == "slot_dump_stream_aborted"
    }

    fn finish_dump_recipient_join(pages: Result<(), Status>, wal: Result<(), Status>) -> Result<(), Status> {
        // Losing ownership on one recipient must not hide the other recipient's
        // uncertain write. Those failures still take the fatal path.
        if matches!((&pages, &wal), (Err(page), Err(log))
            if Self::is_dump_stream_aborted(page) && !Self::is_dump_stream_aborted(log))
        {
            return wal;
        }
        pages.and(wal)
    }

    #[cfg(test)]
    pub(crate) fn set_same_segment_dump_for_sample(enabled: bool) {
        USE_SAME_SEGMENT_DUMP_FOR_TEST.set(Some(enabled));
    }

    #[cfg(test)]
    pub(crate) fn same_segment_dump_hits_for_sample() -> usize {
        SAME_SEGMENT_DUMP_HITS_FOR_TEST.get()
    }

    fn credit_durable_dump_growth(&self, growth: &Option<crate::wal::WalDumpFence>) {
        let Some(growth) = growth else { return; };
        #[cfg(test)]
        BEFORE_DUMP_GROWTH_CREDIT.with(|cell| {
            let hook = cell.borrow_mut().take();
            if let Some(hook) = hook { hook(); }
        });
        self.wal_store.mark_dumped_through(growth);
    }

    fn retire_published_dump_registrations(
        &self,
        shard_id: ShardId,
        completed: &checkpoint_publication::CheckpointPublication,
        wal_anchor: u64,
        retirements: Vec<block_in_wal::RegistrationRetirement>,
        dump_phases: &mut DumpPhases,
    ) {
        if retirements.is_empty() {
            return;
        }
        dump_phases.enter("dump: retirement under the shard write lock");
        #[cfg(test)]
        super::writer_stall_probe::set_phase("dump: retirement under the shard write lock");
        self.finish_checkpoint_wal_retirements(shard_id, completed, wal_anchor, retirements);
        dump_phases.enter("after the dump (rest of the round)");
        #[cfg(test)]
        super::writer_stall_probe::set_phase("after the dump (rest of the round)");
    }

    fn try_finish_same_segment_dump_records(
        &self, capture: &CompletingDumpCapture<'_>,
    ) -> Result<Option<checkpoint_publication::CheckpointPublication>, Status> {
        #[cfg(test)]
        if !USE_SAME_SEGMENT_DUMP_FOR_TEST.get().unwrap_or(true)
            || SKIP_DUMPED_FRONTIER_RECORD.get()
            || DUMP_RECORDS_ONLY_WITH_A_FRONTIER_FOR_PLANT.get()
            || DUMP_APPENDS_AFTER_THE_CLEAR_FOR_PLANT.get()
            || DUMP_RECORD_APPEND_FAILS_FOR_TEST.get()
            || DROP_THE_CAPTURED_LOG_FLOOR.get()
            || super::storage_lifecycle_methods::INDEX_CLAIM_ZERO_IS_UNKNOWN_FOR_PLANT.get()
        {
            return Ok(None);
        }
        if capture.bulk_capture || capture.bucket_dumps.is_empty()
            || !capture.empty_owners.ids.is_empty() || !self.index_log_store.supports_same_piece_dump()
        {
            return Ok(None);
        }
        // The captured records cover the selected buckets through the capture's
        // replay cut. Keep earlier claims from every other dirty bucket. A write
        // applied after the capture has a later WAL position and a new generation:
        // neither the capped frontier nor the subsequent clear can discard it.
        let preview = self.shards.with_handle_state(capture.owner, |state| {
            state.and_then(|shard| preview_same_piece_dump_frontier(
                shard, capture.manifest, &capture.bucket_dumps,
                capture.image_wal_anchor, capture.captured_wal_floor,
            ))
        });
        let Some((wal, index)) = preview else { return Ok(None); };

        let published = self.checkpoint_publications.publish_dump_frontier_if_prepared(
            capture.publication,
            |begin| {
                let appended = self.index_log_store.try_append_captured_dump_with_frontier(
                    capture.shard_id, &capture.bucket_dumps, wal, index, capture.durable_slab_cut, begin,
                ).map_err(std::io::Error::other)?;
                if appended.is_some() {
                    self.credit_durable_dump_growth(capture.captured_growth);
                }
                Ok(appended)
            },
        ).map_err(|error| Status::error("slot_dump_failed", format!(
            "same-segment frontier could not be recorded in the index log: {error}"
        )))?;
        let Some((_, completed)) = published else { return Ok(None); };
        tracing::debug!(
            shard_id = capture.shard_id,
            recorded_wal_sequence = wal,
            recorded_index_sequence = index,
            "dump: bucket records and frontier committed together"
        );
        #[cfg(test)]
        SAME_SEGMENT_DUMP_HITS_FOR_TEST.set(SAME_SEGMENT_DUMP_HITS_FOR_TEST.get() + 1);

        #[cfg(test)]
        BEFORE_DUMP_DIRTY_COMPLETION.with(|cell| {
            let hook = cell.borrow_mut().take();
            if let Some(hook) = hook { hook(); }
        });
        self.shards.with_handle_state_mut(capture.owner, |state| {
            let Some(shard) = state else { return; };
            if !completed.is_completed_for_captured_owner() { return; }
            self.clear_dumped_bucket_dirty_state_for_owner_except(
                shard, capture.manifest, &capture.empty_owners.ids,
            );
            if capture.mark_items_dumped && capture.image_wal_anchor.is_some_and(|anchor| {
                self.wal_store.stats_without_rescan(capture.shard_id).last_sequence == anchor
            }) {
                shard.mark_items_dumped();
            }
        });
        Ok(Some(completed))
    }

    fn finish_completing_dump_records(
        &self, capture: CompletingDumpCapture<'_>, dump_phases: &mut DumpPhases,
    ) -> Result<(), Status> {
        #[cfg(test)]
        super::writer_stall_probe::set_phase("after dump: same-segment publish");
        if let Some(completed) = self.try_finish_same_segment_dump_records(&capture)? {
            self.retire_published_dump_registrations(
                capture.shard_id, &completed, capture.image_wal_anchor.unwrap_or(0),
                capture.retirements, dump_phases,
            );
            return Ok(());
        }
        let CompletingDumpCapture { shard_id, owner, publication, captured_growth, manifest,
            captured_wal_floor, image_wal_anchor, empty_owners, bucket_dumps,
            retirements, bulk_capture, mark_items_dumped, durable_slab_cut } = capture;
        if durable_slab_cut.is_some() {
            self.block_store.checkpoint_index_slab_cut(shard_id).map_err(|error| {
                Self::dump_recipient_failure("slab cursor fallback", false, error)
            })?;
        }
        #[cfg(test)]
        super::writer_stall_probe::set_phase("after dump: append bucket records");
        let wal_sequence = image_wal_anchor.unwrap_or(0);
        // THE BUCKET RECORDS FIRST, THEN THE CLEAR. They are built from the captured copy and do not
        // depend on the clear. A failed append now leaves the buckets dirty, so the dump fails and
        // is retried; after the clear it would leave them clean with no record, and the next dump's
        // frontier would let the log behind them go. A record for a bucket the clear then skips
        // (its generation moved) is harmless: a record is authoritative as of its stamp and the
        // bucket is recorded again later. An owner already superseded appends nothing: its stamp is old
        // and would fold after the newer owner's records. The check is made outside the hold, so an
        // owner superseded between the check and the append can still append one such record.
        #[cfg(test)]
        let defer_records = SKIP_DUMPED_FRONTIER_RECORD.with(std::cell::Cell::get)
            || DUMP_RECORDS_ONLY_WITH_A_FRONTIER_FOR_PLANT.with(std::cell::Cell::get);
        #[cfg(not(test))]
        let defer_records = false;
        #[cfg(test)]
        let append_fails = DUMP_RECORD_APPEND_FAILS_FOR_TEST.with(std::cell::Cell::get);
        #[cfg(test)]
        let append_after_the_clear = DUMP_APPENDS_AFTER_THE_CLEAR_FOR_PLANT.with(std::cell::Cell::get);
        #[cfg(not(test))]
        let append_after_the_clear = false;
        let mut bucket_records_durable = false;
        let deferred_records = if defer_records || append_after_the_clear {
            Some(bucket_dumps)
        } else {
            if !bucket_dumps.is_empty() && publication.is_completed_for_captured_owner() {
                #[cfg(test)]
                if append_fails {
                    return Err(Status::error("slot_dump_failed", "bucket dump records could not be written: injected"));
                }
                let records_appended = bucket_dumps.len();
                let sequences = self.index_log_store.append_captured_bucket_dumps(shard_id, bucket_dumps).map_err(|err| {
                    Status::error("slot_dump_failed", format!("bucket dump records could not be written: {err}"))
                })?;
                bucket_records_durable = sequences.len() == records_appended
                    && sequences.iter().all(|sequence| *sequence > 0);
                tracing::debug!(shard_id, records_appended, "dump: records appended before the clear");
            }
            None
        };
        #[cfg(test)]
        BEFORE_DUMP_DIRTY_COMPLETION.with(|cell| {
            let hook = cell.borrow_mut().take();
            if let Some(hook) = hook { hook(); }
        });
        #[cfg(test)]
        super::writer_stall_probe::set_phase("after dump: clear dirty under write lock");
        // Through the shard lock's writer, so the gauges publish the buckets this clears.
        let (retired_owners, recorded_frontier) = self.shards.with_handle_state_mut(&owner, |state| {
            let Some(shard) = state else { return (Vec::new(), None); };
            if !publication.is_completed_for_captured_owner() {
                return (Vec::new(), None);
            }
            // The exported bulk image can trail the owner's current pending work.
            // Its generation match cannot authorize clearing work outside that image.
            let bulk_tail = if bulk_capture {
                let Some(anchor) = image_wal_anchor else { return (Vec::new(), None); };
                if shard.checkpoint_wal_sequence() != Some(anchor) {
                    return (Vec::new(), None);
                }
                let tail = self.wal_store.stats_without_rescan(shard_id).last_sequence;
                if tail != anchor { return (Vec::new(), None); }
                Some(tail)
            } else { None };
            let retired = empty_owners.retire_matching(shard);
            // A refused empty-owner proposal retains all its claims and deletion IDs.
            self.clear_dumped_bucket_dirty_state_for_owner_except(shard, &manifest, &empty_owners.ids);
            // Do not stat the log directory for an item-accounting hint while writes wait.
            // An unobserved tail cannot prove that this capture reached it.
            if mark_items_dumped
                && bulk_tail.or_else(|| self.wal_store.known_last_sequence(shard_id)) == Some(wal_sequence)
            {
                shard.mark_items_dumped();
            }
            // The frontier the clear above just recorded: the ONE computation, handed out so
            // it can be made durable after this hold is released.
            (retired, shard.dumped_log_frontier)
        });
        drop(retired_owners);
        // THE DUMPED LOG ID, MADE DURABLE: one meta record in the shard's index log, appended
        // after the dump's blocks and manifest are durable and outside the shard's write hold.
        // A frontier the claims could not answer is not recorded; the last one recorded stays,
        // and it is below every record a bucket still dirty now has written.
        #[cfg(test)]
        super::writer_stall_probe::set_phase("after dump: record frontier");
        if let Some(frontier) = recorded_frontier {
            #[cfg(test)]
            if SKIP_DUMPED_FRONTIER_RECORD.with(std::cell::Cell::get) {
                return Ok(());
            }
            // THE BASE IMAGE IS THE DURABLE STATE A LOAD STARTS FROM, so it is made durable here,
            // and the recorded frontier is capped by exactly the bytes that were: no higher than
            // their replay anchor, and below the oldest log record they still name. Truncation
            // is bounded by this frontier, so a crash that brings back these bytes finds every
            // record they need to replay or to read.
            // A DUMP WRITES NO BASE. What it dumped is in its bucket records, which the load folds
            // and the index collector keeps; the recorded frontier is the dumped log id, capped by
            // the oldest log record the captured state still names (below), which covers every
            // value the records leave in the log.
            // THE LOG FLOOR. A bucket record can name a value that is still log-resident (a
            // value-once string or hash the dump did not move), and the base no longer bounds
            // the frontier, so this term is what keeps a trim off those records: the captured
            // state is the whole shard, and every placement a folded record names that no newer
            // record supersedes is still named by it.
            #[cfg(test)]
            let captured_wal_floor =
                if DROP_THE_CAPTURED_LOG_FLOOR.with(std::cell::Cell::get) { None } else { captured_wal_floor };
            // AND NEVER PAST WHAT THE DUMP CAPTURED. The frontier comes from the claims at the
            // clear, which runs after the capture: a write landing between the two is in no
            // record, so a frontier above the capture's own position would let the log be trimmed
            // past it. The dumped log id is where the dump started.
            // An unknown capture position blocks the trim, as the records it wrote say 0.
            let capture_cap = image_wal_anchor.unwrap_or(0);
            let wal_sequence = frontier.wal_sequence
                .min(capture_cap)
                .min(captured_wal_floor.map_or(u64::MAX, |floor| floor.saturating_sub(1)));
            // The dumped buckets' own records, then the meta: the order the storage manager
            // keeps, each slot's index record before the dumped log id.
            if let Some(bucket_dumps) = deferred_records {
                #[cfg(test)]
                if append_fails {
                    return Err(Status::error("slot_dump_failed", "bucket dump records could not be written: injected"));
                }
                self.index_log_store.append_captured_bucket_dumps(shard_id, bucket_dumps).map_err(|err| {
                    Status::error("slot_dump_failed", format!("bucket dump records could not be written: {err}"))
                })?;
            }
            tracing::debug!(
                shard_id,
                frontier = "recorded",
                recorded_wal_sequence = wal_sequence,
                claims_frontier_wal_sequence = frontier.wal_sequence,
                "dump: records appended"
            );
            let published = self.checkpoint_publications.publish_dump_frontier(&publication, || {
                let (sequence, root) = self.index_log_store.set_dumped_frontier_for_gc(
                    shard_id, wal_sequence, frontier.index_log_sequence,
                ).map_err(|err| std::io::Error::other(err.to_string()))?;
                // Both bucket records and the frontier are durable. This callback already
                // fences the captured owner, and runs outside the shard state guard.
                if !bulk_capture && bucket_records_durable {
                    self.credit_durable_dump_growth(captured_growth);
                }
                Ok((sequence, root))
            }).map_err(|err| Status::error("slot_dump_failed", format!(
                "dumped frontier could not be recorded in the index log: {err}"
            )))?;
            if let Some((sequence, completed)) = published {
                // Capture alone does not install a recovery image. Only this publication's
                // durable bucket records and frontier can release their source registrations.
                if sequence > 0 && bucket_records_durable {
                    self.retire_published_dump_registrations(
                        shard_id, &completed, image_wal_anchor.unwrap_or(0), retirements, dump_phases,
                    );
                }
            } else {
                // Preserve the old conservative record path after an unrelated publication;
                // it must not confer a new owner/root authority from the old capture.
                self.index_log_store.set_dumped_wal_sequence(shard_id, wal_sequence, frontier.index_log_sequence)
                    .map_err(|err| Status::error("slot_dump_failed", format!(
                        "dumped frontier could not be recorded in the index log: {err}"
                    )))?;
            }
        } else {
            // NO FRONTIER ANSWERED: the records were appended before the clear (above), so they
            // are written whatever the claims could say. The frontier stays unrecorded; the last
            // one recorded stands. Only the planted old order defers them to here, and only the
            // plant that appends after the clear writes them now.
            #[cfg(test)]
            if let Some(bucket_dumps) = deferred_records {
                if append_after_the_clear && !bucket_dumps.is_empty() {
                    if append_fails {
                        return Err(Status::error("slot_dump_failed", "bucket dump records could not be written: injected"));
                    }
                    self.index_log_store.append_captured_bucket_dumps(shard_id, bucket_dumps).map_err(|err| {
                        Status::error("slot_dump_failed", format!("bucket dump records could not be written: {err}"))
                    })?;
                }
            }
            #[cfg(not(test))]
            let _ = deferred_records;
            tracing::debug!(shard_id, frontier = "not answered by the claims", "dump: frontier not recorded");
        }
        Ok(())
    }

    /// Derive a transfer image from a committed local dump. The sender must keep
    /// the source dump and its storage dependencies available during the transfer.
    /// Live WAL-backed blocks still require their original frames. Only deleted
    /// element rows can be transferred without their WAL payloads.
    pub fn portable_bucket_dump_manifest(
        &self,
        mut manifest: BucketDumpManifest,
    ) -> Result<BucketDumpManifest, Status> {
        if manifest.manifest_kind != "slot_dump" {
            return Err(Status::error(
                "slot_dump_invalid",
                "portable export requires a full slot dump",
            ));
        }
        self.validate_bucket_dump_manifest(&manifest)?;
        if manifest.wal_frames.is_empty() {
            return Ok(manifest);
        }

        let image = installable_image(&manifest)
            .map_err(|err| Status::error("slot_dump_delta_unreadable", err.to_string()))?;
        let mut snapshot = decode_index_bytes(image)
            .map_err(|err| Status::error("slot_dump_invalid_index", err.to_string()))?;
        rebuild_unserialized_model_maps_from_bucket_index(&mut snapshot);
        let entries = collect_live_block_entries(&snapshot);
        let proof = self.read_local_dump_wal_dependencies(
            manifest.shard_id,
            manifest.wal_sequence,
            &snapshot,
            &entries,
            super::dump_wal_dependencies::DumpWalSource::PortableCapture,
        )?.ok_or_else(|| Status::error(
            "slot_dump_invalid_wal_binding",
            "portable export has no verified WAL dependencies",
        ))?;
        if proof.prune_capture_placements(&mut snapshot) {
            manifest.manifest_id.push_str("-portable");
            bucket_dump_codec::replace_bucket_dump_index(&mut manifest, serialize_index(&snapshot));
            manifest.wal_frames = proof.commitments.clone();
            manifest.dump_generation_id = bucket_dump_generation_id(&manifest);
            manifest.checksum = bucket_dump_manifest_checksum_in_place(&mut manifest)?;
        }
        Ok(manifest)
    }

    pub fn create_merged_bucket_dump_manifest(
        &self,
        shard_id: ShardId,
        selected_buckets: impl IntoIterator<Item = u32>,
        source_manifest_ids: impl IntoIterator<Item = String>,
        next_load_version: Option<u64>,
    ) -> Result<BucketDumpManifest, Status> {
        let selected_buckets = selected_buckets.into_iter().collect::<BTreeSet<_>>();
        let mut source_manifest_ids = source_manifest_ids.into_iter().collect::<Vec<_>>();
        source_manifest_ids.sort();
        source_manifest_ids.dedup();
        if source_manifest_ids.is_empty() {
            return Err(Status::error(
                "merged_slot_dump_missing_sources",
                "merged slot dump requires at least one source manifest",
            ));
        }
        let (source_manifest_count, missing_source_manifest_ids, source_manifest_bucket_ids) =
            self.bucket_dump_source_manifest_coverage(shard_id, &source_manifest_ids);
        if !missing_source_manifest_ids.is_empty() {
            return Err(Status::error(
                "merged_slot_dump_missing_sources",
                format!(
                    "merged slot dump source manifests are missing or invalid: {:?}",
                    missing_source_manifest_ids
                ),
            ));
        }
        let source_bucket_set = source_manifest_bucket_ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        let target_buckets = self
            .bucket_storage_summaries(shard_id)
            .into_iter()
            .filter(|summary| {
                selected_buckets.is_empty() || selected_buckets.contains(&summary.routing_bucket)
            })
            .map(|summary| summary.routing_bucket)
            .collect::<Vec<_>>();
        let missing_coverage = target_buckets
            .iter()
            .copied()
            .filter(|bucket| !source_bucket_set.contains(bucket))
            .collect::<Vec<_>>();
        if !missing_coverage.is_empty() {
            return Err(Status::error(
                "merged_slot_dump_source_coverage",
                format!(
                    "merged slot dump sources do not cover target slots: {:?}",
                    missing_coverage
                ),
            ));
        }
        let mut manifest = self.create_bucket_dump_manifest(shard_id, target_buckets)?;
        manifest.manifest_kind = "merged_slot_dump".to_string();
        // Capture each validated source's bucket coverage into the manifest so a
        // target engine that does not hold the source files can preflight coverage.
        manifest.source_manifest_coverage = source_manifest_ids
            .iter()
            .filter_map(|manifest_id| {
                bucket_dump_manifest_at(&self.index_dir, shard_id, manifest_id)
                    .ok()
                    .flatten()
                    .map(|source| BucketDumpSourceCoverage {
                        manifest_id: manifest_id.clone(),
                        bucket_ids: source.bucket_ids,
                    })
            })
            .collect();
        manifest.source_manifest_ids = source_manifest_ids;
        if let Some(next_load_version) = next_load_version {
            let previous_load_version = self
                .infos
                .read()
                .expect("info lock poisoned")
                .get(&shard_id)
                .map(|info| info.load_version)
                .unwrap_or_default();
            manifest.load_version_handoff = Some(BucketDumpLoadVersionHandoff {
                previous_load_version,
                next_load_version,
                applied: false,
            });
        }
        manifest.checksum = bucket_dump_manifest_checksum(&manifest)?;
        let (_, missing_source_manifest_ids, _, missing_bucket_ids) =
            self.bucket_dump_merged_source_preflight(&manifest);
        if !missing_source_manifest_ids.is_empty() || !missing_bucket_ids.is_empty() {
            return Err(Status::error(
                "merged_slot_dump_source_preflight",
                format!(
                    "merged source preflight failed sources={:?} missing_slots={:?}",
                    missing_source_manifest_ids, missing_bucket_ids
                ),
            ));
        }
        debug_assert!(source_manifest_count >= 1);
        self.store_bucket_dump_manifest(&manifest)
            .map_err(|err| Status::error("slot_dump_failed", err.to_string()))?;
        Ok(manifest)
    }

    /// Length in bytes of the index image embedded in the newest dump manifest of this shard,
    /// 0 when none exists. A dump writes about this many bytes, whatever number of buckets it names.
    pub fn latest_bucket_dump_image_bytes(&self, shard_id: ShardId) -> u64 {
        latest_bucket_dump_manifest_shared_at(&self.index_dir, shard_id)
            .map(|manifest| manifest.index_bytes.len() as u64)
            .unwrap_or(0)
    }

    #[track_caller]
    pub fn list_bucket_dump_manifests(&self, shard_id: ShardId) -> Vec<BucketDumpManifest> {
        list_bucket_dump_manifests_at(&self.index_dir, shard_id).unwrap_or_default()
    }

    /// Every block slab a retained dump manifest of this shard names.
    ///
    /// The buckets whose NEWEST covering dump manifest names one of `stale_block_slab_ids`.
    ///
    /// A manifest embeds the whole index image, so one written before a relocation names the
    /// slab the relocation emptied, and coverage retention keeps it while it is the newest cover
    /// of any bucket. On a shard with no new writes nothing dumps those buckets again, so the
    /// manifest -- and the emptied slab it names -- is kept for ever. Dumping exactly these
    /// buckets makes a newer image their cover; the old manifest then covers nothing and is
    /// pruned, and the slab becomes collectable.
    ///
    /// Newest cover, not any cover: once the dump has run, the newest cover of each of these
    /// buckets names only live slabs, so the set is empty and the dump is not repeated, even
    /// while an older manifest is still retained for a reader's cursor.
    #[track_caller]
    pub(crate) fn buckets_whose_newest_dump_names(
        &self,
        shard_id: ShardId,
        stale_block_slab_ids: &std::collections::BTreeSet<u64>,
    ) -> Result<Vec<u32>, std::io::Error> {
        let mut manifests = bucket_dump_io::list_bucket_dump_manifests_shared_at(&self.index_dir, shard_id)?;
        // The same newest-first order coverage retention walks.
        manifests.sort_by_key(|manifest| {
            std::cmp::Reverse((manifest.index_log_sequence, manifest.created_unix_ms))
        });
        let mut covered = std::collections::BTreeSet::<u32>::new();
        let mut selected = std::collections::BTreeSet::<u32>::new();
        for manifest in &manifests {
            let names_stale = manifest
                .block_slab_ids
                .iter()
                .any(|slab_id| stale_block_slab_ids.contains(slab_id));
            for bucket in &manifest.bucket_ids {
                if covered.insert(*bucket) && names_stale {
                    selected.insert(*bucket);
                }
            }
        }
        Ok(selected.into_iter().collect())
    }

    /// How many dump manifests this shard retains, without copying any of them.
    #[track_caller]
    pub(crate) fn bucket_dump_manifest_count(&self, shard_id: ShardId) -> usize {
        bucket_dump_io::list_bucket_dump_manifests_shared_at(&self.index_dir, shard_id)
            .map(|manifests| manifests.len())
            .unwrap_or_default()
    }

    /// Land a manifest in this node's index dir durably, without installing it.
    ///
    /// This is deliberately NOT [`install_bucket_dump_manifest`](Self::install_bucket_dump_manifest):
    /// installing rewrites shard state from the manifest, which is what a restore-onto-this-shard
    /// wants. This one only records that the dump EXISTS, for a node inheriting a shard whose
    /// data is already in shared storage -- the lineage arrives with the data, and whether to
    /// install any of it stays a separate decision.
    pub fn store_bucket_dump_manifest(
        &self,
        manifest: &BucketDumpManifest,
    ) -> Result<(), std::io::Error> {
        let mut wal_proof = None;
        if manifest.version >= 4 || !manifest.wal_frames.is_empty() {
            let invalid = || std::io::Error::new(std::io::ErrorKind::InvalidData,
                "cannot verify local WAL dependencies for stored manifest");
            self.validate_bucket_dump_manifest(manifest).map_err(|_| invalid())?;
            let state = decode_index_bytes(installable_image(manifest).map_err(|_| invalid())?)
                .map_err(|_| invalid())?;
            let mut proof = self.verify_committed_dump_wal(
                manifest, &state, &collect_live_block_entries(&state),
            ).map_err(|_| invalid())?.ok_or_else(invalid)?;
            proof.arm_adoption();
            wal_proof = Some(proof);
        }
        let result = self.persist_bucket_dump_manifest(manifest);
        drop(wal_proof);
        result
    }

    pub fn interrupted_bucket_dump_installs(&self, shard_id: ShardId) -> Vec<BucketDumpInstallMarker> {
        interrupted_bucket_dump_installs_at(&self.index_dir, shard_id).unwrap_or_default()
    }

    pub fn bucket_dump_manifest_prune_plan(&self, shard_id: ShardId) -> BucketDumpManifestPrunePlan {
        self.bucket_dump_manifest_prune_plan_with_follower_cursors(shard_id, Vec::new())
    }

    pub fn bucket_dump_manifest_prune_plan_with_follower_cursors(
        &self,
        shard_id: ShardId,
        follower_cursors: impl IntoIterator<Item = BucketDumpFollowerReplayCursor>,
    ) -> BucketDumpManifestPrunePlan {
        self.bucket_dump_manifest_prune_plan_with_retention_refs(
            shard_id,
            follower_cursors,
            Vec::new(),
        )
    }

    pub fn bucket_dump_manifest_prune_plan_with_retention_refs(
        &self,
        shard_id: ShardId,
        follower_cursors: impl IntoIterator<Item = BucketDumpFollowerReplayCursor>,
        raft_snapshot_refs: impl IntoIterator<Item = BucketDumpRaftSnapshotRef>,
    ) -> BucketDumpManifestPrunePlan {
        let follower_cursors = follower_cursors.into_iter().collect::<Vec<_>>();
        let raft_snapshot_refs = raft_snapshot_refs.into_iter().collect::<Vec<_>>();
        bucket_dump_manifest_prune_plan_at(
            &self.index_dir,
            shard_id,
            &follower_cursors,
            &raft_snapshot_refs,
        )
        .unwrap_or_else(|err| BucketDumpManifestPrunePlan {
            shard_id,
            reasons: vec![format!("slot_dump_prune_plan_failed:{err}")],
            ..BucketDumpManifestPrunePlan::default()
        })
    }

    pub fn bucket_dump_install_roll_forward_reports(
        &self,
        shard_id: ShardId,
    ) -> Vec<BucketDumpInstallRollForwardReport> {
        self.interrupted_bucket_dump_installs(shard_id)
            .into_iter()
            .map(|marker| self.bucket_dump_install_roll_forward_report(&marker))
            .collect()
    }

    pub fn roll_forward_bucket_dump_installs(
        &self,
        shard_id: ShardId,
    ) -> Vec<BucketDumpInstallRollForwardReport> {
        let slot = self.pass_slot(shard_id);
        let _lifecycle = slot.lock().expect("compaction pass lock poisoned");
        self.roll_forward_bucket_dump_installs_locked(shard_id)
    }

    /// `roll_forward_bucket_dump_installs`, or `None` without waiting when the shard's compaction
    /// pass lock is held: the maintenance loop's caller skips the round rather than queue behind a
    /// compaction slice or an install. An interrupted install left one round longer is still found
    /// by the next round.
    pub(crate) fn try_roll_forward_bucket_dump_installs(
        &self,
        shard_id: ShardId,
    ) -> Option<Vec<BucketDumpInstallRollForwardReport>> {
        let slot = self.pass_slot(shard_id);
        let _lifecycle = try_pass_lock(&*slot)?;
        Some(self.roll_forward_bucket_dump_installs_locked(shard_id))
    }

    /// Runs `body` while ANOTHER thread holds the shard's compaction pass lock, as a compaction
    /// slice or an install would. The holder lets go when `body` returns, or after `release_after`
    /// whatever happens: a path in `body` that waits for the lock then proceeds late instead of
    /// hanging the test, and finds the lock free, so its test fails rather than stalls.
    #[cfg(test)]
    pub(crate) fn with_compaction_pass_lock_held_for_test<R>(
        &self,
        shard_id: ShardId,
        release_after: std::time::Duration,
        body: impl FnOnce() -> R,
    ) -> R {
        let slot = self.pass_slot(shard_id);
        let (held_tx, held_rx) = std::sync::mpsc::channel::<()>();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        std::thread::scope(|scope| {
            let slot = &slot;
            scope.spawn(move || {
                let _held = slot.lock().expect("compaction pass lock poisoned");
                held_tx.send(()).expect("test body gone");
                let _ = done_rx.recv_timeout(release_after);
            });
            held_rx.recv().expect("the holder never took the lock");
            let result = body();
            let _ = done_tx.send(());
            result
        })
    }

    /// The roll-forward itself; the caller holds the shard's compaction pass lock.
    fn roll_forward_bucket_dump_installs_locked(
        &self,
        shard_id: ShardId,
    ) -> Vec<BucketDumpInstallRollForwardReport> {
        self.interrupted_bucket_dump_installs(shard_id)
            .into_iter()
            .map(|marker| {
                let mut report = self.bucket_dump_install_roll_forward_report(&marker);
                if report.can_retry_install {
                    match bucket_dump_manifest_at(
                        &self.index_dir,
                        marker.shard_id,
                        &marker.manifest_id,
                    )
                    .ok()
                    .flatten()
                    .map(|manifest| {
                        if manifest.manifest_kind == "merged_slot_dump" {
                            let merged_report = self.install_merged_bucket_dump_manifest_reserved(&manifest);
                            if merged_report.installed {
                                Ok(())
                            } else {
                                Err(Status::error(
                                    merged_report.status_code,
                                    "merged slot dump roll-forward failed",
                                ))
                            }
                        } else {
                            self.install_bucket_dump_manifest_reserved(&manifest)
                        }
                    }) {
                        Some(Ok(())) => {
                            report.completed_install = true;
                            report.completed_commit = true;
                            report.obsolete_marker_files_removed =
                                remove_obsolete_bucket_dump_install_markers(
                                    &self.index_dir,
                                    marker.shard_id,
                                    &marker.manifest_id,
                                )
                                .unwrap_or_default();
                            report.reason = "install_retried".to_string();
                        }
                        Some(Err(status)) => {
                            report.can_retry_install = false;
                            report.reason = format!("install_retry_failed:{}", status.code);
                        }
                        None => {
                            report.can_retry_install = false;
                            report.reason = "missing_manifest".to_string();
                        }
                    }
                } else if report.can_roll_forward {
                    match self.persist_bucket_dump_install_marker_by_fields(
                        marker.shard_id,
                        &marker.manifest_id,
                        "commit",
                        marker.wal_sequence,
                        marker.index_log_sequence,
                    ) {
                        Ok(()) => {
                            report.completed_commit = true;
                            report.obsolete_marker_files_removed =
                                remove_obsolete_bucket_dump_install_markers(
                                    &self.index_dir,
                                    marker.shard_id,
                                    &marker.manifest_id,
                                )
                                .unwrap_or_default();
                            report.reason = "commit_marker_written".to_string();
                        }
                        Err(err) => {
                            report.can_roll_forward = false;
                            report.reason = format!("commit_marker_failed:{err}");
                        }
                    }
                }
                report
            })
            .collect()
    }

    pub fn apply_bucket_dump_manifest_prune(&self, shard_id: ShardId) -> BucketDumpManifestPruneReport {
        self.apply_bucket_dump_manifest_prune_with_follower_cursors(shard_id, Vec::new())
    }

    pub fn apply_bucket_dump_manifest_prune_with_follower_cursors(
        &self,
        shard_id: ShardId,
        follower_cursors: impl IntoIterator<Item = BucketDumpFollowerReplayCursor>,
    ) -> BucketDumpManifestPruneReport {
        self.apply_bucket_dump_manifest_prune_with_retention_refs(
            shard_id,
            follower_cursors,
            Vec::new(),
        )
    }

    pub fn apply_bucket_dump_manifest_prune_with_retention_refs(
        &self,
        shard_id: ShardId,
        follower_cursors: impl IntoIterator<Item = BucketDumpFollowerReplayCursor>,
        raft_snapshot_refs: impl IntoIterator<Item = BucketDumpRaftSnapshotRef>,
    ) -> BucketDumpManifestPruneReport {
        // Serialize manifest namespace changes with Index prefix adoption and install.
        let slot = self.pass_slot(shard_id);
        let _lifecycle = slot.lock().expect("compaction pass lock poisoned");
        self.apply_bucket_dump_manifest_prune_locked(
            shard_id,
            &follower_cursors.into_iter().collect::<Vec<_>>(),
            &raft_snapshot_refs.into_iter().collect::<Vec<_>>(),
        )
    }

    /// `apply_bucket_dump_manifest_prune_with_retention_refs`, or `None` without waiting when the
    /// shard's compaction pass lock is held. A manifest left one round longer only holds its
    /// disk; the next round's prune finds it again.
    pub(crate) fn try_apply_bucket_dump_manifest_prune_with_retention_refs(
        &self,
        shard_id: ShardId,
        follower_cursors: &[BucketDumpFollowerReplayCursor],
        raft_snapshot_refs: &[BucketDumpRaftSnapshotRef],
    ) -> Option<BucketDumpManifestPruneReport> {
        let slot = self.pass_slot(shard_id);
        let _lifecycle = try_pass_lock(&*slot)?;
        Some(self.apply_bucket_dump_manifest_prune_locked(shard_id, follower_cursors, raft_snapshot_refs))
    }

    #[cfg(target_os = "linux")]
    fn prune_managed_local_exports(
        &self,
        namespace: &Arc<crate::block_store::stored_export_namespace::LocalStoredExportNamespace>,
        shard_id: ShardId,
        follower_cursors: &[BucketDumpFollowerReplayCursor],
        raft_snapshot_refs: &[BucketDumpRaftSnapshotRef],
    ) -> BucketDumpManifestPruneReport {
        let mut report = BucketDumpManifestPruneReport { shard_id, ..Default::default() };
        let outcome = (|| -> std::io::Result<()> {
            let settle = || namespace.settle_removed_manifest(shard_id, |id, checksum| {
                let key = crate::block_store::StoredExportPinKey {
                    shard_id, manifest_id: id.to_owned(), manifest_checksum: checksum.to_owned(),
                };
                if !self.block_store.release_removed_stored_export(namespace, &key) {
                    return Err(std::io::Error::other("removed export's physical root no longer matches"));
                }
                Ok(())
            });
            // A failed post-unlink barrier left one exact predecessor pinned. It may no longer
            // appear in a fresh listing, so finish its own barrier before planning another unlink.
            report.removed_manifest_ids.extend(settle()?);
            let mut entries = BTreeMap::new();
            namespace.visit_prunable_manifests(shard_id, |owner, id, bytes| {
                let mut manifest = decode_bucket_dump_manifest(bytes).map_err(|error|
                    std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string()))?;
                if manifest.shard_id != owner || manifest.manifest_id != id || manifest.checksum.is_empty()
                    || bucket_dump_manifest_checksum_in_place(&mut manifest).ok().as_ref() != Some(&manifest.checksum) {
                    return Err(std::io::Error::new(std::io::ErrorKind::InvalidData,
                        "stored manifest changed before prune"));
                }
                require_physical_relocation_export(&manifest)?;
                let key = crate::block_store::StoredExportPinKey {
                    shard_id, manifest_id: id.to_owned(), manifest_checksum: manifest.checksum.clone(),
                };
                if entries.insert(id.to_owned(), (Arc::new(manifest), bytes.to_vec(), key)).is_some() {
                    return Err(std::io::Error::new(std::io::ErrorKind::InvalidData,
                        "duplicate stored manifest identity"));
                }
                Ok(())
            })?;
            // A successor must also own a qualified pin before its coverage can retire an older
            // root. The pin census admits only one authenticated source range per shard.
            if !self.block_store.holds_all_stored_exports(namespace, entries.values().map(|(_, _, key)| key)) {
                return Err(std::io::Error::other("managed prune census includes an unqualified export root"));
            }
            let mut manifests: Vec<_> = entries.values().map(|(manifest, _, _)| Arc::clone(manifest)).collect();
            manifests.sort_by_key(|manifest| (manifest.index_log_sequence, manifest.created_unix_ms));
            report.plan = bucket_dump_io::bucket_dump_manifest_prune_plan_for_listing(
                shard_id, &manifests, follower_cursors, raft_snapshot_refs,
                || Ok(Vec::new()), || Ok(Vec::new()),
            )?;
            let planned: BTreeSet<_> = report.plan.prunable_manifest_ids.iter().map(String::as_str).collect();
            // Managed exports are independent. A rescued legacy child needing its parent
            // detached does not grant a destructive decision through this narrower route.
            if manifests.iter().any(|manifest| manifest.parent_manifest_id.as_ref()
                .is_some_and(|parent| planned.contains(parent.as_str()))) {
                return Err(std::io::Error::new(std::io::ErrorKind::WouldBlock,
                    "managed prune cannot detach legacy manifest ancestry"));
            }
            let removals = report.plan.prunable_manifest_ids.iter().map(|id| {
                let (_, bytes, key) = entries.get(id).ok_or_else(||
                    std::io::Error::other("planned export has no captured file"))?;
                Ok((id, bytes, key))
            }).collect::<std::io::Result<Vec<_>>>()?;
            for (id, bytes, key) in removals {
                namespace.unlink_confirmed_manifest(shard_id, id, &key.manifest_checksum, bytes)?;
                report.removed_manifest_ids.push(settle()?.ok_or_else(||
                    std::io::Error::other("unlinked export has no retained directory barrier"))?);
            }
            Ok(())
        })();
        if let Err(error) = outcome {
            report.error = Some(Status::error("slot_dump_prune_failed", error.to_string()));
        }
        report
    }

    /// The prune itself; the caller holds the shard's compaction pass lock.
    fn apply_bucket_dump_manifest_prune_locked(
        &self,
        shard_id: ShardId,
        follower_cursors: &[BucketDumpFollowerReplayCursor],
        raft_snapshot_refs: &[BucketDumpRaftSnapshotRef],
    ) -> BucketDumpManifestPruneReport {
        #[cfg(target_os = "linux")]
        match self.block_store.ready_local_stored_export_namespace(&self.index_dir) {
            Ok(Some(namespace)) => return self.prune_managed_local_exports(
                &namespace, shard_id, follower_cursors, raft_snapshot_refs,
            ),
            Ok(None) => {},
            Err(error) => return BucketDumpManifestPruneReport {
                shard_id, error: Some(Status::error("slot_dump_prune_plan_failed", error.to_string())),
                ..BucketDumpManifestPruneReport::default()
            },
        }
        if let Err(error) = self.block_store.check_standalone_export_mutation() {
            return BucketDumpManifestPruneReport {
                shard_id, error: Some(Status::error("slot_dump_prune_plan_failed", error.to_string())),
                ..BucketDumpManifestPruneReport::default()
            };
        }
        let mut plan = match bucket_dump_manifest_prune_plan_at(
            &self.index_dir,
            shard_id,
            follower_cursors,
            raft_snapshot_refs,
        ) {
            Ok(plan) => plan,
            Err(err) => return BucketDumpManifestPruneReport {
                shard_id,
                plan: BucketDumpManifestPrunePlan {
                    shard_id,
                    reasons: vec![format!("slot_dump_prune_plan_failed:{err}")],
                    ..BucketDumpManifestPrunePlan::default()
                },
                error: Some(Status::error("slot_dump_prune_plan_failed", err.to_string())),
                ..BucketDumpManifestPruneReport::default()
            },
        };
        // DETACH FIRST, THEN UNLINK. Pruning an ancestor leaves whatever survives pointing at a
        // manifest that is no longer there, which `bucket_dump_manifest_chain_issues` reports as
        // `missing_parent_manifest` -- indistinguishable from real corruption, and a
        // `broken_slot_dump_manifest_chain` blocker on the production-readiness report. Detach
        // the survivors whose parent is about to go, so a dangling link keeps meaning exactly one
        // thing. Nothing reconstructs through the chain (each manifest embeds a complete
        // index), so dropping the link loses no recovery capability.
        //
        // The ORDER is the point, not just the detaching. These two phases were once the other
        // way round, and a crash in the window between them left on disk exactly the invented
        // corruption the paragraph above exists to prevent: manifests already unlinked, survivors
        // not yet detached. Detach-then-unlink has no such window. A crash between the phases now
        // leaves a survivor whose parent link is gone while its parent file is still present --
        // which is indistinguishable from a prune that ran to completion, and consistent either
        // way. A crash PART WAY THROUGH the unlink loop is equally safe for the same reason.
        //
        // Keyed on the PLAN rather than on what was actually unlinked, because the unlink has not
        // happened yet. That makes the set a superset: a survivor whose parent removal then fails
        // gets detached anyway. Over-detaching costs lineage metadata and nothing else;
        // under-detaching is the defect this ordering exists to prevent, so the asymmetry is
        // deliberate. Manifests that are themselves prunable are detached too -- if their own
        // unlink fails while their parent's succeeds, they are survivors, and they are already
        // consistent.
        let pruned_manifest_ids = plan
            .prunable_manifest_ids
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>();
        if !pruned_manifest_ids.is_empty() {
            let detached = (|| -> Result<(), std::io::Error> {
                #[cfg(test)]
                prune_failure_tests::before_scan();
                let surviving = list_bucket_dump_manifests_at(&self.index_dir, shard_id)?;
                for mut manifest in surviving {
                    let parent_pruned = manifest
                        .parent_manifest_id
                        .as_ref()
                        .is_some_and(|parent| pruned_manifest_ids.contains(parent));
                    if !parent_pruned {
                        continue;
                    }
                    manifest.parent_manifest_id = None;
                    // Detached from its pruned parent, so the checksum is re-derived.
                    manifest.dump_generation_id = bucket_dump_generation_id(&manifest);
                    manifest.checksum = bucket_dump_manifest_checksum_in_place(&mut manifest)
                        .map_err(|status| std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("manifest checksum failed: {status:?}"),
                        ))?;
                    #[cfg(test)]
                    prune_failure_tests::before_write(&manifest);
                    self.store_bucket_dump_manifest(&manifest)?;
                }
                Ok(())
            })();
            if let Err(err) = detached {
                // A partial detach is safe to retry; deleting any parents is not.
                plan.reasons.push(format!("slot_dump_prune_detach_failed:{err}"));
                return BucketDumpManifestPruneReport {
                    shard_id,
                    plan,
                    removed_manifest_ids: Vec::new(),
                    removed_marker_files: 0,
                    error: Some(Status::error("slot_dump_prune_detach_failed", err.to_string())),
                };
            }
        }
        // The crash window itself. See `stop_bucket_dump_prune_after_first_phase_for_test`.
        #[cfg(test)]
        {
            if STOP_PRUNE_AFTER_FIRST_PHASE.with(|cell| cell.get()) {
                return BucketDumpManifestPruneReport {
                    shard_id,
                    plan,
                    removed_manifest_ids: Vec::new(),
                    removed_marker_files: 0,
                    error: None,
                };
            }
        }
        let mut removed_manifest_ids = Vec::new();
        for manifest_id in &plan.prunable_manifest_ids {
            let path = bucket_dump_manifest_path(&self.index_dir, shard_id, manifest_id);
            if crate::served_storage::remove(path).is_ok() {
                removed_manifest_ids.push(manifest_id.clone());
            }
        }
        let mut removed_marker_files = 0usize;
        if let Ok(marker_files) = bucket_dump_install_marker_files_at(&self.index_dir, shard_id) {
            let prunable_marker_manifest_ids = plan
                .prunable_marker_manifest_ids
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>();
            for (marker, path) in marker_files {
                if prunable_marker_manifest_ids.contains(&marker.manifest_id)
                    && crate::served_storage::remove(path).is_ok()
                {
                    removed_marker_files = removed_marker_files.saturating_add(1);
                }
            }
        }
        BucketDumpManifestPruneReport {
            shard_id,
            plan,
            removed_manifest_ids,
            removed_marker_files,
            error: None,
        }
    }

    pub(super) fn bucket_dump_install_roll_forward_report(
        &self,
        marker: &BucketDumpInstallMarker,
    ) -> BucketDumpInstallRollForwardReport {
        if marker.phase != "install" && marker.phase != "prepare" {
            return BucketDumpInstallRollForwardReport {
                shard_id: marker.shard_id,
                manifest_id: marker.manifest_id.clone(),
                interrupted_phase: marker.phase.clone(),
                can_roll_forward: false,
                completed_commit: false,
                completed_install: false,
                can_retry_install: false,
                obsolete_marker_files_removed: 0,
                reason: "unknown_interrupted_phase".to_string(),
            };
        }
        let Some(manifest) =
            bucket_dump_manifest_at(&self.index_dir, marker.shard_id, &marker.manifest_id)
                .ok()
                .flatten()
        else {
            return BucketDumpInstallRollForwardReport {
                shard_id: marker.shard_id,
                manifest_id: marker.manifest_id.clone(),
                interrupted_phase: marker.phase.clone(),
                can_roll_forward: false,
                completed_commit: false,
                completed_install: false,
                can_retry_install: false,
                obsolete_marker_files_removed: 0,
                reason: "missing_manifest".to_string(),
            };
        };
        let reason = match self.validate_bucket_dump_manifest(&manifest) {
            Ok(()) if marker.phase == "install" => "commit_ready".to_string(),
            Ok(()) => "install_retry_ready".to_string(),
            Err(status) => format!("manifest_invalid:{}", status.code),
        };
        BucketDumpInstallRollForwardReport {
            shard_id: marker.shard_id,
            manifest_id: marker.manifest_id.clone(),
            interrupted_phase: marker.phase.clone(),
            can_roll_forward: reason == "commit_ready",
            can_retry_install: reason == "install_retry_ready",
            completed_commit: false,
            completed_install: false,
            obsolete_marker_files_removed: 0,
            reason,
        }
    }

    pub fn validate_bucket_dump_manifest(&self, manifest: &BucketDumpManifest) -> Result<(), Status> {
        self.validate_bucket_dump_manifest_in(manifest, false)
    }

    fn validate_bucket_dump_manifest_in(&self, manifest: &BucketDumpManifest, relocation: bool) -> Result<(), Status> {
        self.validate_bucket_dump_manifest_with(manifest, relocation, |address| {
            self.block_store.read(address).map(|_| ())
        })
    }

    fn validate_bucket_dump_manifest_with(
        &self, manifest: &BucketDumpManifest, relocation: bool,
        mut read_entry: impl FnMut(&ElementEntry) -> Result<(), crate::block_store::BlockStoreError>,
    ) -> Result<(), Status> {
        let expected = bucket_dump_manifest_checksum(manifest)
            .map_err(|_| Status::error("slot_dump_corrupt", "slot dump manifest is corrupt"))?;
        if manifest.checksum != expected {
            return Err(Status::error(
                "slot_dump_checksum_mismatch",
                "slot dump manifest checksum mismatch",
            ));
        }
        if manifest.version >= 2 && manifest.dump_generation_id.is_empty() {
            return Err(Status::error(
                "slot_dump_missing_generation",
                "slot dump manifest is missing dump generation id",
            ));
        }
        let image = installable_image(manifest)
            .map_err(|err| Status::error("slot_dump_delta_unreadable", err.to_string()))?;
        if image.is_empty() {
            return Err(Status::error(
                "slot_dump_partial_manifest",
                "slot dump manifest is missing index bytes",
            ));
        }
        let actual_index_sha256 = sha256_hex_bytes(image);
        if manifest.index_sha256 != actual_index_sha256 {
            return Err(Status::error(
                "slot_dump_index_checksum_mismatch",
                "slot dump manifest index checksum mismatch",
            ));
        }
        let mut restored = crate::engine::decode_index_bytes(image)
            .map_err(|err| Status::error("slot_dump_invalid_index", err.to_string()))?;
        // THE STAMP, ON THIS DOOR TOO, AND IT IS THE DECODE'S. Every install calls this function
        // first (`install_bucket_dump_manifest` line 1 of its body), and `decode_index_bytes` refuses
        // an image whose header names another struct version before it reads the payload, so the
        // refusal here is what gates the install -- BEFORE
        // `rebuild_unserialized_model_maps_from_bucket_index` below, because that call starts
        // reinterpreting the image.
        //
        // WHY A REFUSAL AND NOT A MIGRATION. The base-index door answers `Ok(None)` and the
        // caller replays the write-ahead log instead: slower, and correct. This door takes the
        // same trade. A migration here would be a SECOND place that has to know what every stamp
        // bump means, and the two would drift.
        //
        // THIS REFUSES RESTORES THAT PREVIOUSLY SUCCEEDED, deliberately. What they did instead
        // was trust an image whose fields may have changed meaning; the measured instance is a
        // pre-fold index's `sequences` map, whose rows an install destroyed silently with every
        // load counter at zero. A loud refusal that falls back to replay is the better failure.
        // The status names both versions -- the image's and this binary's -- because an operator
        // reading it has to know which dump they are holding.
        // `hashes` IS carried by a freshly deserialized index now, so this call no longer supplies
        // a map that was absent -- it MERGES the bucket-index derivation into the decoded one. That
        // is still needed, and for the original reason read the other way round: an index can hold a
        // hash field whose block entry names no field, and the derivation can hold a field written
        // after the decoded map was. Taking either side wholesale loses the other's elements. The
        // other serialized maps are still left exactly as decoded, or the cross-check would repair
        // the very tampering it exists to catch. The function NAME is historical: `hashes` is no
        // longer unserialized.
        rebuild_unserialized_model_maps_from_bucket_index(&mut restored);
        let restored = restored;
        let relocation_range = relocation.then(|| relocation_source_range(&restored)).transpose()?;
        let routing_bucket_for_key = |key: &str| match relocation_range {
            Some((start, end)) => super::hashing::block_routing_bucket(key, start, end),
            None => self.routing_bucket_for_key(manifest.shard_id, key),
        };
        let manifest_buckets = manifest.bucket_ids.iter().copied().collect::<BTreeSet<_>>();
        if relocation_range.is_some_and(|(start, end)|
            manifest_buckets.iter().any(|bucket| !(start..=end).contains(bucket))) {
            return Err(Status::error("relocation_export_scope_changed",
                "selected buckets are outside the qualified source image range"));
        }
        if manifest_buckets.len() != manifest.bucket_ids.len()
            || manifest.bucket_ids != manifest_buckets.iter().copied().collect::<Vec<_>>()
        {
            return Err(Status::error(
                "slot_dump_slot_ids_not_canonical",
                "slot dump manifest slot ids must be sorted and unique",
            ));
        }
        let canonical_block_slab_ids = manifest
            .block_slab_ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        if manifest.block_slab_ids != canonical_block_slab_ids {
            return Err(Status::error(
                "slot_dump_block_segment_ids_not_canonical",
                "slot dump manifest block segment ids must be sorted and unique",
            ));
        }
        let all_live_block_entries = collect_live_block_entries(&restored);
        let wal_proof = self.verify_committed_dump_wal(manifest, &restored, &all_live_block_entries)?;
        let existing_slabs = self
            .block_store
            .slab_ids()
            .map_err(|err| Status::error("slot_dump_invalid", err.to_string()))?
            .into_iter()
            .collect::<BTreeSet<_>>();
        let missing = manifest
            .block_slab_ids
            .iter()
            .copied()
            .filter(|id| !existing_slabs.contains(id) && !(wal_proof.is_some() && crate::wal_record::is_wal_resident(*id)))
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            return Err(Status::error(
                "slot_dump_missing_block_segments",
                format!("slot dump references missing block segments: {missing:?}"),
            ));
        }

        // The slabs the WHOLE embedded index needs, which is what `block_slab_ids` now carries and
        // what the collector holds back. Taken off the same walk the per-bucket entries below come
        // from, so this costs no extra pass over the index.
        let index_block_slab_ids = all_live_block_entries
            .iter()
            .map(|entry| entry.address.block_slab_id())
            .collect::<BTreeSet<_>>();
        // THE RESTORED IMAGE'S OWN FILING, NOT THIS SHARD'S RANGE, and the difference is the whole
        // reason a manifest install is not a reconciliation.
        //
        // `manifest.bucket_ids` are the SOURCE shard's buckets, written under the SOURCE's routing
        // range; the embedded index is that shard's own `bucket_map`, so the bucket a block sits in is
        // the map key the walk just returned. Deriving the bucket from the key over THIS shard's
        // range names a bucket the manifest never mentions whenever the two ranges differ -- which
        // matched nothing, refused every cross-range install with `slot_dump_live_ref_mismatch`, and
        // is exactly the truncation mx#1945 refused to allow. The fallback is kept for an entry from
        // the model-map arm of the walk, where there is no filing to read.
        let live_block_entries = all_live_block_entries
            .into_iter()
            .filter(|entry| {
                let routing_bucket = entry.filed_bucket().unwrap_or_else(|| {
                    routing_bucket_for_key(&entry.object_key)
                });
                manifest_buckets.is_empty() || manifest_buckets.contains(&routing_bucket)
            })
            .collect::<Vec<_>>();
        if live_block_entries.len() as u64 != manifest.live_block_refs {
            return Err(Status::error(
                "slot_dump_live_ref_mismatch",
                format!(
                    "slot dump expected {} live block refs but index has {}",
                    manifest.live_block_refs,
                    live_block_entries.len()
                ),
            ));
        }
        let expected_bucket_summaries =
            bucket_dump_manifest_comparable_summaries(&restored, &manifest_buckets);
        let actual_bucket_summaries = comparable_bucket_dump_summaries(manifest.bucket_summaries.clone());
        if actual_bucket_summaries != expected_bucket_summaries {
            return Err(Status::error(
                "slot_dump_slot_summary_mismatch",
                format!(
                    "slot dump slot summaries do not match restored index block ownership: manifest={actual_bucket_summaries:?} restored={expected_bucket_summaries:?}"
                ),
            ));
        }
        let expected_logical_bytes = expected_bucket_summaries
            .iter()
            .map(|summary| summary.logical_bytes)
            .sum::<u64>();
        let expected_physical_bytes = expected_bucket_summaries
            .iter()
            .map(|summary| summary.physical_bytes)
            .sum::<u64>();
        if manifest.logical_bytes != expected_logical_bytes
            || manifest.physical_bytes != expected_physical_bytes
        {
            return Err(Status::error(
                "slot_dump_byte_accounting_mismatch",
                format!(
                    "slot dump byte totals logical={} physical={} do not match restored index logical={} physical={}",
                    manifest.logical_bytes,
                    manifest.physical_bytes,
                    expected_logical_bytes,
                    expected_physical_bytes
                ),
            ));
        }
        if manifest.version >= 3 {
            let expected_object_lifecycle = {
                let mut lifecycle = ObjectLifecycleAccumulator::default();
                for entry in live_block_entries.iter().filter(|entry| !entry.deleted) {
                    lifecycle.observe(manifest.shard_id, entry);
                }
                lifecycle.finish(&restored, &manifest_buckets,
                    routing_bucket_for_key)
            };
            // Also derive the lifecycle from the serialized model maps. For a
            // consistent index the two agree; a manifest whose model maps disagree
            // with its bucket index (e.g. a tampered object_id that the bucket-index
            // derivation alone would miss) is rejected.
            let model_object_lifecycle = storage_object_lifecycle_report_for_buckets_from_model_maps(
                manifest.shard_id,
                &restored,
                &manifest_buckets,
                routing_bucket_for_key,
            );
            let matches_legacy_lifecycle = manifest.version == 3
                && expected_object_lifecycle == model_object_lifecycle
                && manifest.object_lifecycle != expected_object_lifecycle
                && live_block_entries.iter().any(|entry| entry.deleted)
                && {
                    // Older manifests included retained tombstone blocks in the live totals.
                    // Their exact report is accepted only when the live index and model maps agree.
                    let mut legacy = ObjectLifecycleAccumulator::default();
                    for entry in &live_block_entries {
                        legacy.observe_including_tombstones(manifest.shard_id, entry);
                    }
                    legacy.finish(&restored, &manifest_buckets,
                        routing_bucket_for_key)
                        == manifest.object_lifecycle
                };
            if expected_object_lifecycle != model_object_lifecycle
                || (manifest.object_lifecycle != expected_object_lifecycle && !matches_legacy_lifecycle)
            {
                // Say WHICH of the two derivations disagrees, and how. There are two comparisons
                // here and the message named neither, so a refusal said only that a dump would
                // not install -- and the two have different causes: the index-derived report
                // disagreeing means the manifest metadata is stale or wrong, while the model-map
                // one disagreeing means a map the manifest does not carry was compared against a
                // populated index.
                let which = if manifest.object_lifecycle != expected_object_lifecycle {
                    "bucket-index derivation"
                } else {
                    "model-map derivation"
                };
                let other = if manifest.object_lifecycle != expected_object_lifecycle {
                    &expected_object_lifecycle
                } else {
                    &model_object_lifecycle
                };
                return Err(Status::error(
                    "slot_dump_object_lifecycle_mismatch",
                    format!(
                        "slot dump object lifecycle metadata does not match restored index; the {which} disagrees. manifest={:?} derived={:?}",
                        manifest.object_lifecycle, other
                    ),
                ));
            }
        }
        // AGAINST THE WHOLE INDEX, not the dumped buckets' share of it. The manifest must name
        // every slab the index it installs can reach, or the collector -- which holds back exactly
        // what this field lists -- destroys a slab that index still points at, and the blocks of a
        // bucket the dump did not name are gone. Scoping this comparison to `bucket_ids` is what
        // let the narrow field through; the block-by-block readability probe below deliberately
        // stays scoped, because a slab that is gone or corrupt is already caught by the two checks
        // over this set and reading every live block of the shard is the whole-store pass the
        // preflight was bounded to avoid.
        let manifest_block_slab_ids = manifest
            .block_slab_ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        if index_block_slab_ids != manifest_block_slab_ids {
            return Err(Status::error(
                "slot_dump_block_segment_mismatch",
                format!(
                    "slot dump block segment ids {manifest_block_slab_ids:?} do not match the live refs of the index it installs {index_block_slab_ids:?}"
                ),
            ));
        }
        if !manifest.dump_generation_id.is_empty()
            && manifest.dump_generation_id != bucket_dump_generation_id(manifest)
        {
            return Err(Status::error(
                "slot_dump_generation_mismatch",
                "slot dump manifest generation id does not match its sequence, slots, blocks, and index checksum",
            ));
        }
        let mut unreadable_block_refs = 0usize;
        let mut unreadable_block_bytes = 0u64;
        for entry in live_block_entries {
            if wal_proof.is_some() && crate::wal_record::is_wal_resident(entry.address.block_slab_id()) {
                continue;
            }
            if let Err(_error) = read_entry(&entry.address) {
                #[cfg(test)]
                if relocation && unreadable_block_refs == 0 {
                    eprintln!(
                        "managed export validation read failed: manifest={} slab={} offset={} length={}: {_error:?}",
                        manifest.manifest_id, entry.address.block_slab_id(),
                        entry.address.offset(), entry.address.length(),
                    );
                }
                unreadable_block_refs = unreadable_block_refs.saturating_add(1);
                unreadable_block_bytes = unreadable_block_bytes.saturating_add(entry.address.length());
            }
        }
        if unreadable_block_refs > 0 {
            return Err(Status::error(
                "slot_dump_unreadable_block_refs",
                format!(
                    "slot dump has {unreadable_block_refs} unreadable block refs covering {unreadable_block_bytes} bytes"
                ),
            ));
        }
        Ok(())
    }

    /// The install preflight, checking EVERY block the manifest names.
    ///
    /// This is what an actual install must use: a dump whose blocks cannot be read must not be
    /// installed, and a sample cannot establish that.
    pub fn bucket_dump_install_preflight_report(
        &self,
        manifest: &BucketDumpManifest,
    ) -> BucketDumpInstallPreflightReport {
        self.bucket_dump_install_preflight_report_sampled(manifest, 0)
    }

    /// The same preflight, reading at most `readable_probe_limit` of the manifest's blocks.
    ///
    /// 0 means no bound. The maintenance cycle computes a preflight every round for an install it
    /// is not performing (`install_dump_manifest: false`) -- the result feeds a reported readiness
    /// flag and nothing destructive -- and the unbounded version read every live block to do it:
    /// measured 8,000 reads for 8,000 live blocks, the last whole-store pass left in a round.
    pub fn bucket_dump_install_preflight_report_sampled(
        &self,
        manifest: &BucketDumpManifest,
        readable_probe_limit: usize,
    ) -> BucketDumpInstallPreflightReport {
        let wal_proof = if manifest.version >= 4 || !manifest.wal_frames.is_empty() {
            (|| {
                let image = installable_image(manifest).ok()?;
                let restored = crate::engine::decode_index_bytes(image).ok()?;
                let entries = collect_live_block_entries(&restored);
                self.verify_committed_dump_wal(manifest, &restored, &entries).ok().flatten()
            })()
        } else {
            None
        };
        let current_wal_sequence = self.wal_store.stats(manifest.shard_id).last_sequence;
        let current_index_log_sequence =
            self.index_log_store.stats(manifest.shard_id).last_sequence;
        let existing_slabs = self
            .block_store
            .slab_ids()
            .unwrap_or_default()
            .into_iter()
            .collect::<BTreeSet<_>>();
        let missing_block_slab_ids = manifest
            .block_slab_ids
            .iter()
            .copied()
            .filter(|id| !existing_slabs.contains(id) && !(wal_proof.is_some() && crate::wal_record::is_wal_resident(*id)))
            .collect::<Vec<_>>();
        let corrupt_block_slab_ids = self
            .block_store
            .corrupt_slab_ids()
            .unwrap_or_default()
            .into_iter()
            .filter(|id| manifest.block_slab_ids.contains(id))
            .collect::<Vec<_>>();
        let stale_manifest = current_index_log_sequence > manifest.index_log_sequence;
        let mut blockers = Vec::new();
        if (manifest.version >= 4 || !manifest.wal_frames.is_empty()) && wal_proof.is_none() {
            blockers.push("invalid_wal_binding".to_string());
        }
        if stale_manifest {
            blockers.push("stale_manifest_sequence".to_string());
        }
        if !missing_block_slab_ids.is_empty() {
            blockers.push("missing_block_segments".to_string());
        }
        if !corrupt_block_slab_ids.is_empty() {
            blockers.push("corrupt_block_segments".to_string());
        }

        let mut unreadable_block_ref_count = 0usize;
        let mut unreadable_block_bytes = 0u64;
        let mut restored_index = None;
        let preflight_image: &[u8] = match installable_image(manifest) {
            Ok(image) => image,
            Err(err) => {
                blockers.push(format!("delta_manifest_unreadable:{err}"));
                &[]
            }
        };
        if !preflight_image.is_empty() && missing_block_slab_ids.is_empty() {
            if let Ok(restored) = crate::engine::decode_index_bytes(preflight_image) {
                let manifest_buckets = manifest.bucket_ids.iter().copied().collect::<BTreeSet<_>>();
                let mut probed_block_refs = 0usize;
                for entry in collect_live_block_entries(&restored) {
                    // The restored image's own filing -- see the note in the install path.
                    let routing_bucket = entry.filed_bucket().unwrap_or_else(|| {
                        self.routing_bucket_for_key(manifest.shard_id, &entry.object_key)
                    });
                    if manifest_buckets.is_empty() || manifest_buckets.contains(&routing_bucket) {
                        if readable_probe_limit > 0 && probed_block_refs >= readable_probe_limit {
                            continue;
                        }
                        probed_block_refs += 1;
                        if wal_proof.is_some() && crate::wal_record::is_wal_resident(entry.address.block_slab_id()) {
                            continue;
                        }
                        if self.block_store.read(&entry.address).is_err() {
                            unreadable_block_ref_count = unreadable_block_ref_count.saturating_add(1);
                            unreadable_block_bytes =
                                unreadable_block_bytes.saturating_add(entry.address.length());
                        }
                    }
                }
                restored_index = Some(restored);
            } else {
                blockers.push("invalid_manifest_index".to_string());
            }
        }
        let (stale_object_conflicts, mut stale_block_conflicts) = restored_index
            .as_ref()
            .map(|restored| self.bucket_dump_stale_conflict_report(manifest, restored))
            .unwrap_or_default();
        let (
            source_manifest_count,
            missing_source_manifest_ids,
            source_manifest_bucket_ids,
            source_bucket_coverage_missing_bucket_ids,
        ) = self.bucket_dump_merged_source_preflight(manifest);
        if !missing_source_manifest_ids.is_empty() {
            blockers.push("missing_source_manifests".to_string());
        }
        if !source_bucket_coverage_missing_bucket_ids.is_empty() {
            blockers.push("source_manifest_slot_coverage".to_string());
        }
        if stale_manifest && stale_block_conflicts.is_empty() {
            stale_block_conflicts.push(format!(
                "index_log_sequence:{}->{}",
                manifest.index_log_sequence, current_index_log_sequence
            ));
        }
        if unreadable_block_ref_count > 0 {
            blockers.push("unreadable_page_refs".to_string());
        }
        if let Some(handoff) = &manifest.load_version_handoff {
            let current_load_version = self
                .infos
                .read()
                .expect("info lock poisoned")
                .get(&manifest.shard_id)
                .map(|info| info.load_version)
                .unwrap_or_default();
            if current_load_version != handoff.previous_load_version {
                blockers.push("load_version_handoff_mismatch".to_string());
            }
        }
        if !stale_object_conflicts.is_empty() {
            blockers.push("stale_object_conflicts".to_string());
        }
        if !stale_block_conflicts.is_empty() {
            blockers.push("stale_block_conflicts".to_string());
        }
        blockers.sort();
        blockers.dedup();

        BucketDumpInstallPreflightReport {
            shard_id: manifest.shard_id,
            manifest_id: manifest.manifest_id.clone(),
            install_safe: blockers.is_empty(),
            blockers,
            current_wal_sequence,
            current_index_log_sequence,
            manifest_wal_sequence: manifest.wal_sequence,
            manifest_index_log_sequence: manifest.index_log_sequence,
            missing_block_slab_ids,
            corrupt_block_slab_ids,
            unreadable_block_ref_count,
            unreadable_block_bytes,
            stale_manifest,
            stale_object_conflict_count: stale_object_conflicts.len(),
            stale_block_conflict_count: stale_block_conflicts.len(),
            stale_object_conflicts,
            stale_block_conflicts,
            source_manifest_count,
            missing_source_manifest_ids,
            source_manifest_bucket_ids,
            source_bucket_coverage_missing_bucket_ids,
        }
    }

    pub(super) fn bucket_dump_merged_source_preflight(
        &self,
        manifest: &BucketDumpManifest,
    ) -> (usize, Vec<String>, Vec<u32>, Vec<u32>) {
        if manifest.manifest_kind != "merged_slot_dump" && manifest.source_manifest_ids.is_empty() {
            return (0, Vec::new(), Vec::new(), Vec::new());
        }
        let (source_manifest_count, missing_source_manifest_ids, source_manifest_bucket_ids) =
            if !manifest.source_manifest_coverage.is_empty() {
                // Self-describing manifest: use the embedded per-source coverage so a
                // target engine without the source files on disk can still validate.
                let present = manifest
                    .source_manifest_coverage
                    .iter()
                    .map(|coverage| coverage.manifest_id.clone())
                    .collect::<BTreeSet<_>>();
                let missing = manifest
                    .source_manifest_ids
                    .iter()
                    .filter(|manifest_id| !present.contains(*manifest_id))
                    .cloned()
                    .collect::<Vec<_>>();
                let bucket_ids = manifest
                    .source_manifest_coverage
                    .iter()
                    .flat_map(|coverage| coverage.bucket_ids.iter().copied())
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect::<Vec<_>>();
                (manifest.source_manifest_coverage.len(), missing, bucket_ids)
            } else {
                self.bucket_dump_source_manifest_coverage(
                    manifest.shard_id,
                    &manifest.source_manifest_ids,
                )
            };
        let source_buckets = source_manifest_bucket_ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        let missing_bucket_ids = manifest
            .bucket_ids
            .iter()
            .copied()
            .filter(|bucket| !source_buckets.contains(bucket))
            .collect::<Vec<_>>();
        (
            source_manifest_count,
            missing_source_manifest_ids,
            source_manifest_bucket_ids,
            missing_bucket_ids,
        )
    }

    pub(super) fn bucket_dump_source_manifest_coverage(
        &self,
        shard_id: ShardId,
        source_manifest_ids: &[String],
    ) -> (usize, Vec<String>, Vec<u32>) {
        let mut source_manifest_count = 0usize;
        let mut missing_source_manifest_ids = Vec::new();
        let mut source_manifest_bucket_ids = BTreeSet::new();
        for manifest_id in source_manifest_ids {
            match bucket_dump_manifest_at(&self.index_dir, shard_id, manifest_id) {
                Ok(Some(source))
                    if source.shard_id == shard_id
                        && bucket_dump_manifest_checksum(&source)
                            .map(|checksum| checksum == source.checksum)
                            .unwrap_or(false) =>
                {
                    source_manifest_count = source_manifest_count.saturating_add(1);
                    source_manifest_bucket_ids.extend(source.bucket_ids);
                }
                _ => missing_source_manifest_ids.push(manifest_id.clone()),
            }
        }
        (
            source_manifest_count,
            missing_source_manifest_ids,
            source_manifest_bucket_ids.into_iter().collect(),
        )
    }

    pub(super) fn bucket_dump_stale_conflict_report(
        &self,
        manifest: &BucketDumpManifest,
        restored: &ShardState,
    ) -> (Vec<String>, Vec<String>) {
        let manifest_buckets = manifest.bucket_ids.iter().copied().collect::<BTreeSet<_>>();
        let manifest_entries =
            bucket_dump_entries_by_key(manifest.shard_id, restored, &manifest_buckets, |key| {
                self.routing_bucket_for_key(manifest.shard_id, key)
            });
        let Some(current_entries) = self.shards.with_state(manifest.shard_id, |state| {
            let current = state?;
            Some(bucket_dump_entries_by_key(manifest.shard_id, current, &manifest_buckets, |key| {
                self.routing_bucket_for_key(manifest.shard_id, key)
            }))
        }) else { return (Vec::new(), Vec::new()); };
        // bucket_dump_entries_by_key keys blocks by "kind:object_key:element name:page_id",
        // so a value update (which allocates a new page_id) shows up as a removed block
        // plus a new block for the same object. Classify at the object level (strip the
        // trailing :page_id): a block whose object still exists on the other side is a
        // block conflict; only an object present on exactly one side is an object
        // conflict.
        let object_level = |key: &str| -> String {
            key.rsplit_once(':')
                .map(|(prefix, _)| prefix.to_string())
                .unwrap_or_else(|| key.to_string())
        };
        let manifest_object_keys = manifest_entries
            .keys()
            .map(|key| object_level(key))
            .collect::<BTreeSet<_>>();
        let current_object_keys = current_entries
            .keys()
            .map(|key| object_level(key))
            .collect::<BTreeSet<_>>();
        let mut stale_object_conflicts = Vec::new();
        let mut stale_block_conflicts = Vec::new();
        for key in manifest_entries.keys().chain(current_entries.keys()) {
            let object_key = object_level(key);
            match (manifest_entries.get(key), current_entries.get(key)) {
                (Some(manifest_address), Some(current_address)) => {
                    if manifest_address != current_address {
                        stale_block_conflicts.push(object_key);
                    }
                }
                (Some(_), None) => {
                    if current_object_keys.contains(&object_key) {
                        stale_block_conflicts.push(object_key);
                    }
                }
                (None, Some(_)) => {
                    if manifest_object_keys.contains(&object_key) {
                        stale_block_conflicts.push(object_key);
                    } else {
                        stale_object_conflicts.push(object_key);
                    }
                }
                (None, None) => {}
            }
        }
        stale_object_conflicts.sort();
        stale_object_conflicts.dedup();
        stale_block_conflicts.sort();
        stale_block_conflicts.dedup();
        (stale_object_conflicts, stale_block_conflicts)
    }

    pub fn bucket_dump_fault_matrix_report(&self, shard_id: ShardId) -> BucketDumpFaultMatrixReport {
        let manifest = match self.create_bucket_dump_manifest(shard_id, Vec::new()) {
            Ok(manifest) => manifest,
            Err(status) => {
                let scenario = BucketDumpFaultScenarioReport {
                    scenario: "create_manifest".to_string(),
                    passed: false,
                    expected_code: "ok".to_string(),
                    actual_code: status.code,
                    blockers: Vec::new(),
                    install_safe: false,
                };
                return BucketDumpFaultMatrixReport {
                    shard_id,
                    manifest_id: String::new(),
                    production_ready_slice: false,
                    scenario_count: 1,
                    passed_count: 0,
                    failed_scenarios: vec![scenario.clone()],
                    scenarios: vec![scenario],
                };
            }
        };

        let mut scenarios = Vec::new();

        let mut checksum_mismatch = manifest.clone();
        checksum_mismatch.logical_bytes = checksum_mismatch.logical_bytes.saturating_add(1);
        let checksum_code = self
            .validate_bucket_dump_manifest(&checksum_mismatch)
            .err()
            .map(|status| status.code)
            .unwrap_or_else(|| "ok".to_string());
        scenarios.push(bucket_dump_fault_scenario(
            "checksum_mismatch",
            "slot_dump_checksum_mismatch",
            checksum_code,
            Vec::new(),
            false,
        ));

        let mut partial = manifest.clone();
        partial.index_bytes.clear();
        partial.checksum =
            bucket_dump_manifest_checksum(&partial).unwrap_or_else(|err| err.code.clone());
        let partial_code = self
            .install_bucket_dump_manifest(&partial)
            .err()
            .map(|status| status.code)
            .unwrap_or_else(|| "ok".to_string());
        scenarios.push(bucket_dump_fault_scenario(
            "partial_manifest",
            "slot_dump_partial_manifest",
            partial_code,
            Vec::new(),
            false,
        ));

        let mut missing = manifest.clone();
        let missing_slab_id = missing
            .block_slab_ids
            .iter()
            .copied()
            .max()
            .unwrap_or_default()
            .saturating_add(1_000_000);
        missing.block_slab_ids.push(missing_slab_id);
        missing.block_slab_ids.sort_unstable();
        missing.checksum =
            bucket_dump_manifest_checksum(&missing).unwrap_or_else(|err| err.code.clone());
        let missing_preflight = self.bucket_dump_install_preflight_report(&missing);
        let missing_code = self
            .validate_bucket_dump_manifest(&missing)
            .err()
            .map(|status| status.code)
            .unwrap_or_else(|| "ok".to_string());
        scenarios.push(bucket_dump_fault_scenario(
            "missing_block_segment",
            "slot_dump_missing_block_segments",
            missing_code,
            missing_preflight.blockers,
            missing_preflight.install_safe,
        ));

        let mut stale_code = "not_run".to_string();
        let mut stale_blockers = Vec::new();
        let mut stale_install_safe = false;
        let stale_write = self.execute(ExecuteRequest {
            shard_id,
            command: Command::StringSet {
                key: "__slot_dump_fault_matrix_stale__".to_string(),
                value: b"newer".to_vec(),
            },
        });
        if stale_write.status.ok {
            let stale_preflight = self.bucket_dump_install_preflight_report(&manifest);
            stale_install_safe = stale_preflight.install_safe;
            stale_blockers = stale_preflight.blockers;
            stale_code = self
                .install_bucket_dump_manifest(&manifest)
                .err()
                .map(|status| status.code)
                .unwrap_or_else(|| "ok".to_string());
        }
        scenarios.push(bucket_dump_fault_scenario(
            "stale_manifest",
            "slot_dump_stale_manifest",
            stale_code,
            stale_blockers,
            stale_install_safe,
        ));

        let restart_code;
        let mut restart_blockers = Vec::new();
        let mut restart_install_safe = false;
        match self.create_bucket_dump_manifest(shard_id, Vec::new()) {
            Ok(restart_manifest) => {
                match self.persist_bucket_dump_install_marker_by_fields(
                    restart_manifest.shard_id,
                    &restart_manifest.manifest_id,
                    "prepare",
                    restart_manifest.wal_sequence,
                    restart_manifest.index_log_sequence,
                ) {
                    Ok(()) => {
                        let before = self.bucket_dump_install_roll_forward_reports(shard_id);
                        let applied = self.roll_forward_bucket_dump_installs(shard_id);
                        let interrupted_after = self.interrupted_bucket_dump_installs(shard_id);
                        restart_install_safe = before.iter().any(|report| report.can_retry_install);
                        if !restart_install_safe {
                            restart_blockers.push("roll_forward_not_retryable".to_string());
                        }
                        if !applied
                            .iter()
                            .any(|report| report.completed_install && report.completed_commit)
                        {
                            restart_blockers.push("roll_forward_not_completed".to_string());
                        }
                        if !interrupted_after.is_empty() {
                            restart_blockers.push("interrupted_markers_remaining".to_string());
                        }
                        restart_code = if restart_blockers.is_empty() {
                            "slot_dump_restart_roll_forward".to_string()
                        } else {
                            "slot_dump_restart_roll_forward_failed".to_string()
                        };
                    }
                    Err(err) => restart_code = format!("slot_dump_marker_write_failed:{err}"),
                }
            }
            Err(status) => restart_code = status.code,
        }
        scenarios.push(bucket_dump_fault_scenario(
            "restart_during_install_roll_forward",
            "slot_dump_restart_roll_forward",
            restart_code,
            restart_blockers,
            restart_install_safe,
        ));

        let mut corrupt_code = "not_run".to_string();
        let mut corrupt_blockers = Vec::new();
        let mut corrupt_install_safe = false;
        if let Some(slab_id) = manifest.block_slab_ids.first().copied() {
            match self.block_store.read_slab(slab_id) {
                Ok(mut slab) if !slab.is_empty() => {
                    if let Some(last) = slab.last_mut() {
                        *last ^= 0xff;
                    }
                    match self.block_store.install_slab(slab_id, &slab) {
                        Ok(()) => {
                            let corrupt_preflight =
                                self.bucket_dump_install_preflight_report(&manifest);
                            corrupt_install_safe = corrupt_preflight.install_safe;
                            corrupt_blockers = corrupt_preflight.blockers;
                            corrupt_code = if corrupt_blockers
                                .iter()
                                .any(|blocker| blocker == "corrupt_block_segments")
                            {
                                "corrupt_block_segments".to_string()
                            } else {
                                self.validate_bucket_dump_manifest(&manifest)
                                    .err()
                                    .map(|status| status.code)
                                    .unwrap_or_else(|| "ok".to_string())
                            };
                        }
                        Err(err) => corrupt_code = format!("install_segment_failed:{err}"),
                    }
                }
                Ok(_) => corrupt_code = "empty_segment".to_string(),
                Err(err) => corrupt_code = format!("read_segment_failed:{err}"),
            }
        }
        scenarios.push(bucket_dump_fault_scenario(
            "corrupt_block_segment",
            "corrupt_block_segments",
            corrupt_code,
            corrupt_blockers,
            corrupt_install_safe,
        ));

        let passed_count = scenarios.iter().filter(|scenario| scenario.passed).count();
        let failed_scenarios = scenarios
            .iter()
            .filter(|scenario| !scenario.passed)
            .cloned()
            .collect::<Vec<_>>();
        BucketDumpFaultMatrixReport {
            shard_id,
            manifest_id: manifest.manifest_id,
            production_ready_slice: failed_scenarios.is_empty(),
            scenario_count: scenarios.len(),
            passed_count,
            failed_scenarios,
            scenarios,
        }
    }

    pub fn install_bucket_dump_manifest(&self, manifest: &BucketDumpManifest) -> Result<(), Status> {
        let slot = self.pass_slot(manifest.shard_id);
        let _lifecycle = slot.lock().expect("compaction pass lock poisoned");
        self.install_bucket_dump_manifest_reserved(manifest)
    }

    pub(super) fn install_bucket_dump_manifest_reserved(
        &self,
        manifest: &BucketDumpManifest,
    ) -> Result<(), Status> {
        self.block_store.check_standalone_export_mutation()
            .map_err(|error| Status::error("slot_dump_install_unavailable", error.to_string()))?;
        self.validate_bucket_dump_manifest(manifest)?;
        let preflight = self.bucket_dump_install_preflight_report(manifest);
        if !preflight.install_safe {
            if preflight.stale_manifest {
                return Err(Status::error(
                    "slot_dump_stale_manifest",
                    format!(
                        "manifest index sequence {} is older than current {}",
                        manifest.index_log_sequence, preflight.current_index_log_sequence
                    ),
                ));
            }
            if preflight.unreadable_block_ref_count > 0 {
                return Err(Status::error(
                    "slot_dump_unreadable_block_refs",
                    format!(
                        "slot dump has {} unreadable block refs covering {} bytes",
                        preflight.unreadable_block_ref_count, preflight.unreadable_block_bytes
                    ),
                ));
            }
            return Err(Status::error(
                "slot_dump_install_preflight_failed",
                format!(
                    "slot dump install preflight blockers: {:?}",
                    preflight.blockers
                ),
            ));
        }
        self.validate_bucket_dump_generation_for_install(manifest)?;
        let current_index_sequence = self.index_log_store.stats(manifest.shard_id).last_sequence;
        if current_index_sequence > manifest.index_log_sequence {
            return Err(Status::error(
                "slot_dump_stale_manifest",
                format!(
                    "manifest index sequence {} is older than current {}",
                    manifest.index_log_sequence, current_index_sequence
                ),
            ));
        }
        let mut restored = crate::engine::decode_index_bytes(
            installable_image(manifest)
                .map_err(|err| Status::error("slot_dump_delta_unreadable", err.to_string()))?,
        )
        .map_err(|err| Status::error("slot_dump_invalid_index", err.to_string()))?;
        persistence::clear_durable_image_dirty_flags(&mut restored);
        // Rebuild the unserialized model maps from the durable bucket index BEFORE rebuilding
        // ownership. `rebuild_bucket_block_ownership` clears the bucket map and repopulates it
        // from the model maps, so running it against a state whose `hashes` map never survived
        // serialization would drop every hash block from the restored index -- and that index is
        // what gets persisted durably below.
        rebuild_unserialized_model_maps_from_bucket_index(&mut restored);
        // THE WHOLE RANGE HERE IS LOAD-BEARING, and it is the one place in this change where
        // that is true. `restored` is a DECODED MANIFEST INDEX -- a whole-shard image, written by
        // whatever routing range the SOURCE shard ran on, whose blocks already carry explicit
        // routing buckets from that range. `rebuild_bucket_block_ownership` does not merely place
        // unrouted blocks by the range it is given, it also FILTERS on it
        // (`routing_bucket < start || routing_bucket > end` -> `continue`), so handing it the
        // INSTALLING shard's range silently deletes every block whose source bucket falls outside
        // it.
        //
        // Not hypothetical: a cross-range restore is what
        // `storage_merged_dump_load_policy_coordinates_dump_load_replay_and_index_gc` drives --
        // source on `load_shard` (0..u32::MAX), restore target on `0..16_383` -- and passing the
        // target's range here made it read `merged-a` back as None. A whole-shard image must be
        // installed whole; narrowing it is data loss, not reconciliation.
        //
        // The unrouted blocks this leaves filed outside the target's range are the known residual,
        // and they are recoverable: the addresses stay unrouted, so a later rebuild over the live
        // model maps re-derives their placement from the shard's own range.
        qualified_empty_owners::reconcile_covered_image(&mut restored);
        rebuild_bucket_block_ownership(manifest.shard_id, &mut restored, 0, u32::MAX);
        let mut wal_proof = if manifest.version == 4 {
            let source = crate::engine::decode_index_bytes(installable_image(manifest)
                .map_err(|_| Status::error("slot_dump_invalid_index", "cannot decode resident manifest"))?)
                .map_err(|_| Status::error("slot_dump_invalid_index", "cannot decode resident manifest"))?;
            self.verify_committed_dump_wal(manifest, &source, &collect_live_block_entries(&source))?
        } else { None };
        if restored.source_owner_range != Some((0, u32::MAX)) {
            // This existing reconstruction uses the whole range. Do not certify mixed filing.
            restored.source_owner_range = None;
        }
        let restored_index_bytes = serialize_index(&restored);
        if let Some(proof) = &mut wal_proof {
            proof.arm_adoption();
            self.persist_bucket_dump_manifest(manifest).map_err(|err| Status::error("slot_dump_install_failed", err.to_string()))?;
        }
        self.persist_bucket_dump_install_marker(manifest, "prepare")
            .map_err(|err| Status::error("slot_dump_install_failed", err.to_string()))?;
        // THE INSTALL IS WHAT PUTS THE STATE ON DISK, SO THE INSTALL IS WHAT RECORDS ITS
        // RANGE. The write below materializes the base index UNCONDITIONALLY -- before the
        // `shard_was_loaded` check -- and `store_has_on_disk_state` counts exactly that file.
        // Without this, the install-then-load restore (the production order, reached over
        // `POST /server/storage/dumps/install`) leaves state that no stamp describes, and the
        // load then has to infer the range from the stamp's absence.
        //
        // THE RANGE IS THE ONE THIS INSTALL FILES UNDER, not the one anybody requested:
        // `shard_routing_range` is the same accessor `routing_bucket_for_key` uses above, and
        // its missing-info default is the whole range precisely for "a dump manifest installed
        // before its shard is loaded" -- so an unloaded install records the range it actually
        // filed under and a loaded one records the range it was loaded with. Behaviour is
        // unchanged either way; what changes is that it is now WRITTEN DOWN instead of being
        // recoverable only by a later load guessing the same default.
        //
        // BEFORE THE INDEX BYTES, the order `install_index_bytes` already takes: a crash
        // between the two leaves a stamp with no index, which a load treats as a new store,
        // rather than an index with no stamp, which is the state this closes.
        let (start_routing_bucket, end_routing_bucket) =
            self.shard_routing_range(manifest.shard_id);
        crate::engine::routing_range_stamp::write_routing_range_stamp(
            &self.index_dir,
            manifest.shard_id,
            crate::engine::routing_range_stamp::RoutingRangeStamp {
                start_routing_bucket,
                end_routing_bucket,
            },
        )
        .map_err(|err| Status::error("slot_dump_install_failed", err.to_string()))?;
        // Durable (bulk-gate-bypassing) write: under bulk-ingest mode the ordinary
        // persist_index_bytes is a no-op, which would leave the stale pre-manifest index on
        // disk while the advanced replay watermark suppresses replay of the records this
        // manifest embeds -- silently losing them. Recovery install must always materialize.
        let closing = self.shards.with_state_mut_capped(manifest.shard_id, "dump_manifest_close", |state, _visited| {
            state.map(|_| self.checkpoint_publications.begin_close(manifest.shard_id))
        }).map(|closing| closing.drain());
        let install = if let Some(drained) = closing.as_ref() {
            self.persist_index_bytes_during_close(&restored_index_bytes, drained)
        } else {
            self.persist_index_bytes_durable(manifest.shard_id, &restored_index_bytes)
        }.and_then(|_| self.persist_bucket_dump_install_marker(manifest, "install"));
        if let Err(err) = install {
            if let Some(drained) = closing {
                assert!(self.checkpoint_publications.finish_close(drained));
            }
            return Err(Status::error("slot_dump_install_failed", err.to_string()));
        }
        let shard_was_loaded = closing.is_some();
        if shard_was_loaded {
            // Gate serving off BEFORE the swap, the way load_shard_with does. Between the swap
            // and the replay below the shard describes itself as it was AT THE DUMP, which is
            // not what it holds; a read served from that window answers with the post-dump
            // records missing, and a write interleaved with the replay regresses the anchor.
            // Set on the info row first so a concurrent execute() that observes the swapped
            // shard is guaranteed (happens-before via the shards lock) to observe this too.
            if let Some(info) = self
                .infos
                .write()
                .expect("info lock poisoned")
                .get_mut(&manifest.shard_id)
            {
                info.recovering = true;
            }
            // Stamped with the TARGET's own range, not the image's. The whole-range rebuild above
            // is what keeps this image whole and must stay; what the stamp decides is where the
            // NEXT write files a block, and the comment above already records that the unrouted
            // residual is meant to come back into range under the shard's own range. Nothing that
            // is already filed moves: this places, it does not filter.
            self.install_shard_state(manifest.shard_id, restored);
            let drained = closing.expect("loaded manifest install did not reserve close");
            assert!(self.checkpoint_publications.finish_close(drained));
        }
        // Persist the manifest BEFORE the replay. If the replay below fails, the durable state
        // is the embedded index anchored at the dump plus this manifest -- behind the log, never
        // ahead of it -- so a later load finds the manifest, installs it, and re-derives the
        // suffix from the WAL. Persisting it after the replay would leave a failed install with
        // no lineage to recover from.
        if wal_proof.is_none() {
            self.persist_bucket_dump_manifest(manifest)
                .map_err(|err| Status::error("slot_dump_install_failed", err.to_string()))?;
        }
        if shard_was_loaded {
            // A RESTORE IS THE INSTALL PLUS THE REPLAY. The manifest's watermark is the anchor
            // carried INSIDE its embedded index, so every record written after the dump lives
            // only in the WAL. Installing the index and stopping reconstructs the shard as it
            // was at the dump and reports success -- which is indistinguishable from a correct
            // restore unless you count the post-dump records separately.
            //
            // Only reached when the shard is already loaded. When it is not, the durable index
            // written above carries the dump's anchor and the next load_shard_with replays the
            // same suffix from it; replaying here as well would be the same work done twice.
            //
            // A log holding nothing past the anchor replays nothing and costs a scan.
            self.rehydrate_wal_resident_blocks(manifest.shard_id)?;
            if let Err(status) =
                self.replay_wal_into_shard(manifest.shard_id, manifest.wal_sequence)
            {
                // Leave the shard gated. Replay refuses on a WAL hole / an outcome it cannot
                // install, and serving a shard that is missing its tail is the failure this
                // whole path exists to prevent. The durable anchor is still the dump's, so a
                // reload re-derives what the snapshot describes.
                return Err(status);
            }
            if let Some(info) = self
                .infos
                .write()
                .expect("info lock poisoned")
                .get_mut(&manifest.shard_id)
            {
                info.recovering = false;
            }
        }
        self.persist_bucket_dump_install_marker(manifest, "commit")
            .map_err(|err| Status::error("slot_dump_install_failed", err.to_string()))?;
        Ok(())
    }

    pub fn install_merged_bucket_dump_manifest(
        &self,
        manifest: &BucketDumpManifest,
    ) -> BucketDumpMergedInstallReport {
        let slot = self.pass_slot(manifest.shard_id);
        let _lifecycle = slot.lock().expect("compaction pass lock poisoned");
        self.install_merged_bucket_dump_manifest_reserved(manifest)
    }

    fn install_merged_bucket_dump_manifest_reserved(
        &self,
        manifest: &BucketDumpManifest,
    ) -> BucketDumpMergedInstallReport {
        let preflight = self.bucket_dump_install_preflight_report(manifest);
        let rollback_marker_written = self
            .persist_bucket_dump_install_marker(manifest, "rollback")
            .is_ok();
        if !preflight.install_safe {
            return BucketDumpMergedInstallReport {
                shard_id: manifest.shard_id,
                manifest_id: manifest.manifest_id.clone(),
                source_manifest_ids: manifest.source_manifest_ids.clone(),
                bucket_ids: manifest.bucket_ids.clone(),
                source_manifest_count: preflight.source_manifest_count,
                missing_source_manifest_ids: preflight.missing_source_manifest_ids.clone(),
                source_bucket_coverage_missing_bucket_ids: preflight
                    .source_bucket_coverage_missing_bucket_ids
                    .clone(),
                stale_object_conflict_count: preflight.stale_object_conflict_count,
                stale_block_conflict_count: preflight.stale_block_conflict_count,
                preflight,
                rollback_marker_written,
                prepare_marker_written: false,
                install_marker_written: false,
                commit_marker_written: false,
                load_version_handoff: manifest.load_version_handoff.clone(),
                installed: false,
                status_code: "slot_dump_install_preflight_failed".to_string(),
            };
        }
        match self.install_bucket_dump_manifest_reserved(manifest) {
            Ok(()) => {
                let mut load_version_handoff = manifest.load_version_handoff.clone();
                if let Some(handoff) = load_version_handoff.as_mut() {
                    if let Some(info) = self
                        .infos
                        .write()
                        .expect("info lock poisoned")
                        .get_mut(&manifest.shard_id)
                    {
                        info.load_version = handoff.next_load_version;
                        handoff.applied = true;
                    }
                }
                BucketDumpMergedInstallReport {
                    shard_id: manifest.shard_id,
                    manifest_id: manifest.manifest_id.clone(),
                    source_manifest_ids: manifest.source_manifest_ids.clone(),
                    bucket_ids: manifest.bucket_ids.clone(),
                    source_manifest_count: preflight.source_manifest_count,
                    missing_source_manifest_ids: preflight.missing_source_manifest_ids.clone(),
                    source_bucket_coverage_missing_bucket_ids: preflight
                        .source_bucket_coverage_missing_bucket_ids
                        .clone(),
                    stale_object_conflict_count: preflight.stale_object_conflict_count,
                    stale_block_conflict_count: preflight.stale_block_conflict_count,
                    preflight,
                    rollback_marker_written,
                    prepare_marker_written: true,
                    install_marker_written: true,
                    commit_marker_written: true,
                    load_version_handoff,
                    installed: true,
                    status_code: "ok".to_string(),
                }
            }
            Err(status) => BucketDumpMergedInstallReport {
                shard_id: manifest.shard_id,
                manifest_id: manifest.manifest_id.clone(),
                source_manifest_ids: manifest.source_manifest_ids.clone(),
                bucket_ids: manifest.bucket_ids.clone(),
                source_manifest_count: preflight.source_manifest_count,
                missing_source_manifest_ids: preflight.missing_source_manifest_ids.clone(),
                source_bucket_coverage_missing_bucket_ids: preflight
                    .source_bucket_coverage_missing_bucket_ids
                    .clone(),
                stale_object_conflict_count: preflight.stale_object_conflict_count,
                stale_block_conflict_count: preflight.stale_block_conflict_count,
                preflight,
                rollback_marker_written,
                prepare_marker_written: false,
                install_marker_written: false,
                commit_marker_written: false,
                load_version_handoff: manifest.load_version_handoff.clone(),
                installed: false,
                status_code: status.code,
            },
        }
    }
}

/// The compaction pass lock if it is free now, `None` if another holder has it. A poisoned lock
/// panics, as the blocking `lock().expect(..)` beside each caller does.
fn try_pass_lock<T>(slot: &std::sync::Mutex<T>) -> Option<std::sync::MutexGuard<'_, T>> {
    match slot.try_lock() {
        Ok(guard) => Some(guard),
        Err(std::sync::TryLockError::WouldBlock) => None,
        Err(std::sync::TryLockError::Poisoned(_)) => panic!("compaction pass lock poisoned"),
    }
}

/// The time one dump spent in each phase, handed to the caller that reports it.
pub(super) struct DumpPhases {
    current: &'static str,
    since: std::time::Instant,
    spent: Vec<(String, u64)>,
}

impl DumpPhases {
    pub(super) fn start() -> Self {
        Self { current: "start", since: std::time::Instant::now(), spent: Vec::new() }
    }

    pub(super) fn enter(&mut self, next: &'static str) {
        let now = std::time::Instant::now();
        self.spent.push((phase_key(self.current), now.duration_since(self.since).as_micros() as u64));
        self.current = next;
        self.since = now;
    }
}

impl Drop for DumpPhases {
    fn drop(&mut self) {
        let last = (phase_key(self.current), self.since.elapsed().as_micros() as u64);
        let mut spent = std::mem::take(&mut self.spent);
        spent.push(last);
        LAST_DUMP_PHASES.with(|cell| *cell.borrow_mut() = spent);
    }
}

/// `dump: serialize_index` -> `serialize_index`: lower case, one underscore per run of anything
/// that is not a letter or digit.
fn phase_key(phase: &str) -> String {
    let phase = phase.strip_prefix("dump: ").unwrap_or(phase);
    let mut key = String::new();
    for ch in phase.chars() {
        if ch.is_ascii_alphanumeric() {
            key.push(ch.to_ascii_lowercase());
        } else if !key.ends_with('_') {
            key.push('_');
        }
    }
    key.trim_matches('_').to_string()
}

thread_local! {
    static LAST_DUMP_PHASES: std::cell::RefCell<Vec<(String, u64)>> = const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(test)]
mod selected_retirement_tests {
    use super::*;

    fn engine(root: &Path) -> TemporalEngine {
        let engine = TemporalEngine::with_local_dirs(
            16 << 20, root.join("cache"), root.join("blocks"), root.join("indexes"),
        );
        assert!(engine.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1, table_name: "selected-retirement".into(), shard_uri: "local://selected-retirement/1".into(),
            start_routing_bucket: 0, end_routing_bucket: 63, readonly: false,
            load_version: 1, local_node_id: Some(1),
        }).status.ok);
        engine
    }

    fn key_at(bucket: u32) -> String {
        (0..10_000).map(|i| format!("selected-retirement-{i}"))
            .find(|key| super::super::hashing::block_routing_bucket(key, 0, 63) == bucket).unwrap()
    }

    fn put(engine: &TemporalEngine, key: &str, value: u8) {
        assert!(engine.execute_durable(ExecuteRequest {
            shard_id: 1, command: Command::StringSet { key: key.into(), value: vec![value; 64] },
        }).status.ok);
    }

    #[test]
    fn a_dump_falls_back_to_serial_sync_when_its_worker_slot_is_occupied() {
        use std::sync::atomic::Ordering;

        let root = tempfile::tempdir().unwrap();
        let source = engine(root.path());
        let clone = source.clone();
        source.dump_block_sync_in_flight.store(true, Ordering::Release);
        TemporalEngine::with_overlapping_block_sync_for_test(0, || {
            assert!(DumpBlockBarrier::start(&clone, 1, false).is_none());
        });
        assert!(source.dump_block_sync_in_flight.load(Ordering::Acquire));
    }

    #[test]
    fn a_dump_in_a_lazy_provider_keeps_the_calling_threads_sync_guard() {
        #[derive(Debug)]
        struct Reenter(std::sync::Mutex<Option<TemporalEngine>>);

        impl crate::block_store::SharedSlabSource for Reenter {
            fn fetch_slab(&self, _: u64) -> Result<Option<Vec<u8>>, BlockStoreError> {
                let source = self.0.lock().unwrap().take().unwrap();
                TemporalEngine::with_overlapping_block_sync_for_test(0, || {
                    assert!(DumpBlockBarrier::start(&source, 1, false).is_none());
                    let error = source.block_store.sync_durable_shard(1).unwrap_err();
                    assert!(error.to_string().contains("legacy cursor access from a lazy provider callback"));
                });
                Ok(None)
            }
        }

        let root = tempfile::tempdir().unwrap();
        let source = engine(root.path());
        source.block_store.attach_shared_slab_source(Arc::new(Reenter(
            std::sync::Mutex::new(Some(source.clone())),
        )));
        source.block_store.ensure_slab_present(20_000).unwrap();
    }

    #[test]
    fn dropping_an_unpublished_dump_joins_its_worker_and_releases_the_slot() {
        use std::sync::atomic::Ordering;

        let root = tempfile::tempdir().unwrap();
        let source = engine(root.path());
        TemporalEngine::with_overlapping_block_sync_for_test(0, || {
            drop(DumpBlockBarrier::start(&source, 1, false).unwrap());
            assert!(!source.dump_block_sync_in_flight.load(Ordering::Acquire));
            DumpBlockBarrier::start(&source, 1, false).unwrap().wait().unwrap();
        });
    }

    #[test]
    fn a_reopened_corpus_can_overlap_its_block_sync() {
        let root = tempfile::tempdir().unwrap();
        let source = engine(root.path());
        let keys = [key_at(7), key_at(11), key_at(19), key_at(23)];
        for key in &keys {
            put(&source, key, 11);
        }
        source.flush_shard_index(1);
        drop(source);

        let reopened = engine(root.path());
        put(&reopened, &keys[0], 12);
        reopened.shards.with_state(1, |state| {
            let state = state.unwrap();
            assert_eq!(state.strings().len(), keys.len());
            assert!(state.live_objects_with_logical_size < keys.len() as u64);
        });
        let dump = FORCE_FULL_COMPLETING_CAPTURE.with(|setting| {
            let previous = setting.replace(true);
            let result = TemporalEngine::with_overlapping_block_sync_for_test(keys.len() as u64, || {
                reopened.create_bucket_dump_manifest_and_clear(1, [7], true)
            });
            setting.set(previous);
            result
        }).unwrap();
        assert_eq!(dump.bucket_ids, vec![7]);
        assert!(take_last_dump_phases().iter().any(|(phase, _)| phase == "join_overlapping_block_sync"));
    }

    #[test]
    fn a_completing_dump_joins_its_block_sync_before_publication() {
        for (min_objects, busy, expected_phase) in [
            (0, false, "join_overlapping_block_sync"),
            (8_192, false, "cursor_only_overlapping_sync"),
            (8_192, true, "block_store_sync_durable"),
        ] {
            let root = tempfile::tempdir().unwrap();
            let source = engine(root.path());
            let existing = busy.then(|| DumpBlockSyncPermit::try_acquire(&source).unwrap());
            let key = key_at(7);
            put(&source, &key, 11);
            let dump = FORCE_FULL_COMPLETING_CAPTURE.with(|setting| {
                let previous = setting.replace(true);
                let result = TemporalEngine::with_overlapping_block_sync_for_test(min_objects, || {
                    source.create_bucket_dump_manifest_and_clear(1, [7], true)
                });
                setting.set(previous);
                result
            }).unwrap();
            assert_eq!(dump.bucket_ids, vec![7]);
            assert!(take_last_dump_phases().iter().any(|(phase, _)| phase == expected_phase));
            assert!(source.index_log_store.latest_noted_bucket_record(1, 7).is_some());

            drop(existing);
            drop(source);
            let reopened = engine(root.path());
            reopened.cache().invalidate_shard(1).unwrap();
            let read = reopened.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key },
            });
            assert!(read.status.ok);
            assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![11; 64]) });
        }
    }

    #[test]
    fn completing_one_bucket_keeps_the_other_buckets_fallback_and_floor() {
        let _placement = super::super::value_once_in_test(false);
        let dir = tempfile::tempdir().unwrap();
        let source = engine(dir.path());
        let keys = [key_at(7), key_at(19)];
        put(&source, &keys[0], 31);
        put(&source, &keys[1], 32);
        let folded = keys.each_ref().map(|key| super::super::block_in_wal::wal_resident_key(
            stable_block_object_id(1, "string", key), None,
        ));
        let placements = source.shards.with_state(1, |state| {
            let state = state.unwrap();
            folded.map(|key| *state.wal_resident_blocks.get(&key).expect("physical write must have a fallback"))
        });
        assert_eq!(source.registration_count_for_test(1), 2);
        assert!(source.index_log_store.latest_noted_bucket_record(1, 7).is_none());
        assert!(source.index_log_store.latest_noted_bucket_record(1, 19).is_none());
        let store = source.write_ahead_log_store();
        assert_eq!(store.registered_block_floor(source.block_store.store_id(), 1), Some(placements[0].sequence));
        source.create_bucket_dump_manifest_and_clear(1, [7], true).unwrap();
        assert!(source.index_log_store.latest_noted_bucket_record(1, 7).is_some());
        assert!(source.index_log_store.latest_noted_bucket_record(1, 19).is_none());
        source.shards.with_state(1, |state| {
            let state = state.unwrap();
            assert!(!state.wal_resident_blocks.contains_key(&folded[0]));
            assert_eq!(state.wal_resident_blocks.get(&folded[1]), Some(&placements[1]));
            assert!(state.bucket_index.bucket_map.get(&19).unwrap().dirty());
        });
        assert_eq!(source.registration_count_for_test(1), 1);
        assert_eq!(store.registered_block_floor(source.block_store.store_id(), 1), Some(placements[1].sequence));
        source.create_bucket_dump_manifest_and_clear(1, [19], true).unwrap();
        assert!(source.index_log_store.latest_noted_bucket_record(1, 19).is_some());
        assert_eq!(source.registration_count_for_test(1), 0);
        assert_eq!(store.registered_block_floor(source.block_store.store_id(), 1), None);
        drop(store);
        drop(source);
        let reopened = engine(dir.path());
        for (key, value) in keys.iter().zip([31, 32]) {
            let read = reopened.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringGet { key: key.clone() },
            });
            assert!(read.status.ok);
            assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![value; 64]) });
        }
    }

    #[test]
    fn captured_owner_lists_keep_the_summary_walk_in_selected_buckets() {
        let dir = tempfile::tempdir().unwrap();
        let source = engine(dir.path());
        for bucket in [7, 19, 31, 37, 43, 53] {
            put(&source, &key_at(bucket), bucket as u8);
        }
        let scope = BTreeSet::from([7, 19]);
        let owner = source.shards.handle(1).unwrap();
        let (snapshot, _, _, owners) = source
            .capture_bucket_dump_checkpoint_for_owner_with_wal_growth(&owner, Some(&scope))
            .unwrap();
        let owners = owners.expect("fixture must have a ready owner directory");
        let read = |directory: Option<&super::super::bucket_owners::BucketOwners>| {
            super::super::state::measure_block_identity_visits_for_test(|| {
                let mut rows = Vec::new();
                visit_live_block_entries_for_selected_buckets(&snapshot, &scope, directory, |entry| {
                    rows.push((entry.object_key, entry.filed_routing_bucket, live_block_key(&entry.address)));
                });
                rows
            })
        };
        let (scoped, scoped_visits) = read(Some(&owners));
        let (unscoped, unscoped_visits) = read(None);
        assert_eq!(scoped, unscoped);
        assert_eq!(scoped.len(), 2);
        assert_eq!(scoped_visits, 2);
        assert!(unscoped_visits > scoped_visits, "control must visit unrelated owners");
        let mut incomplete = owners.copy_selected(&scope);
        incomplete.forget_key(7, &key_at(7));
        let (fallback, fallback_visits) = read(Some(&incomplete));
        assert_eq!(fallback, unscoped, "a missing owner must keep its row through the fallback");
        assert!(fallback_visits > scoped_visits, "a missing owner must trigger the full lookup");
    }

    #[test]
    fn a_live_writer_can_add_an_owner_while_a_dump_snapshot_is_held() {
        let dir = tempfile::tempdir().unwrap();
        let source = engine(dir.path());
        let first = key_at(7);
        let added = (0..10_000).map(|i| format!("later-owner-{i}"))
            .find(|key| super::super::hashing::block_routing_bucket(key, 0, 63) == 7)
            .unwrap();
        put(&source, &first, 11);
        let owner = source.shards.handle(1).unwrap();
        let scope = BTreeSet::from([7]);
        let (before, _, _, captured) = source
            .capture_bucket_dump_checkpoint_for_owner_with_wal_growth(&owner, Some(&scope))
            .unwrap();
        let captured = captured.expect("fixture must have a ready owner directory");
        let writer = source.clone();
        std::thread::spawn(move || put(&writer, &added, 12)).join().unwrap();

        let read = |snapshot: &ShardState, owners| {
            let mut keys = BTreeSet::new();
            visit_live_block_entries_for_selected_buckets(snapshot, &scope, owners, |entry| {
                keys.insert(entry.object_key.to_string());
            });
            keys
        };
        let (after, _, _, current) = source
            .capture_bucket_dump_checkpoint_for_owner_with_wal_growth(&owner, Some(&scope))
            .unwrap();
        assert_eq!(read(&before, Some(&captured)), BTreeSet::from([first.clone()]));
        let current_keys = read(&after, current.as_ref());
        assert_eq!(current_keys.len(), 2);
        assert!(current_keys.contains(&first));
    }

    #[test]
    fn a_reused_owner_identity_outside_the_selection_is_not_retired() {
        let dir = tempfile::tempdir().unwrap();
        let source = engine(dir.path());
        put(&source, &key_at(7), 11);
        put(&source, &key_at(19), 12);
        let mut snapshot = source.shards.with_state(1, |state| state.unwrap().clone_for_bucket_dump());
        let object = *snapshot.bucket_index.bucket_map.get(&7).unwrap().object_index.iter().next().unwrap();
        assert!(selected_retirement_objects(&snapshot, &BTreeSet::from([7])).contains(&object));
        snapshot.bucket_index.bucket_map.get_mut(&19).unwrap().object_index.insert(object);
        assert!(!selected_retirement_objects(&snapshot, &BTreeSet::from([7])).contains(&object));
        assert!(selected_retirement_objects(&snapshot, &BTreeSet::from([7, 19])).contains(&object));
        assert!(selected_retirement_objects(&snapshot, &BTreeSet::from([63])).is_empty());

        let filtered_owner = 511;
        let fingerprint_collision = filtered_owner ^ 1 ^ (1 << 32);
        {
            let mut selected = snapshot.bucket_index.bucket_map.get_mut(&7).unwrap();
            for id in 0..512 {
                selected.object_index.insert(id);
            }
        }
        {
            let mut outside = snapshot.bucket_index.bucket_map.get_mut(&19).unwrap();
            outside.object_index.insert(fingerprint_collision);
            outside.deleted_object_index.insert(510);
        }
        let owners = selected_retirement_objects(&snapshot, &BTreeSet::from([7]));
        assert!(owners.contains(&filtered_owner), "a fingerprint collision is not a matching owner");
        assert!(!owners.contains(&510), "a reused deleted owner must be excluded");
        assert!(!owners.contains(&object));
    }

    fn retained_ids(snapshot: &ShardState) -> (std::collections::HashSet<u64>, usize) {
        let mut objects = std::collections::HashSet::new();
        let mut blocks = 0;
        visit_live_block_entries(snapshot, |entry| {
            if crate::wal_record::is_wal_resident(entry.address.block_slab_id()) {
                objects.insert(expected_live_block_object_id(1, &entry));
                if !snapshot.bucket_index.released_buckets.contains(&entry.filed_routing_bucket) {
                    blocks += 1;
                }
            }
        });
        (objects, blocks)
    }

    #[test]
    fn retained_wal_owners_skip_registry_enumeration_and_reopen_exactly() {
        let _placement = super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let source = engine(root.path());
        let selected_key = key_at(7);
        let mut keys = vec![selected_key.clone()];
        keys.extend((0..100_000).map(|index| format!("retained-owner-peer-{index}"))
            .filter(|key| super::super::hashing::block_routing_bucket(key, 0, 63) == 19).take(128));
        assert_eq!(keys.len(), 129);
        for (index, key) in keys.iter().enumerate() { put(&source, key, index as u8); }
        assert!(!block_in_wal::has_physical_registrations(&source.block_store, 1));
        assert!(source.registration_count_for_test(1) >= keys.len());
        let mut snapshot = source.shards.with_state(1, |state| state.unwrap().clone_for_bucket_dump());
        let (retained, described) = retained_ids(&snapshot);
        assert_eq!(described, keys.len(), "workload must contain real resident rows");
        let selected = selected_retirement_objects(&snapshot, &BTreeSet::from([7]));
        assert!(!selected.is_empty() && selected.iter().all(|id| retained.contains(id)));
        let original = snapshot.wal_resident_blocks.clone();
        let before = block_in_wal::registration_query_visits_for_test();
        let proposals = source.prepare_checkpoint_wal_retirements_scoped(
            1, &mut snapshot, retained.clone(), described, Some(&selected));
        assert!(proposals.is_empty());
        assert_eq!(block_in_wal::registration_query_visits_for_test() - before, 0,
            "retained WAL owners must not enumerate registrations");
        assert_eq!(snapshot.wal_resident_blocks, original);
        // Removing the scope forces the unchanged full pass as an independent empty oracle.
        let before = block_in_wal::registration_query_visits_for_test();
        let legacy = source.prepare_checkpoint_wal_retirements_scoped(
            1, &mut snapshot, retained, described, None);
        assert!(legacy.is_empty());
        assert!(block_in_wal::registration_query_visits_for_test() - before >= keys.len());
        assert_eq!(snapshot.wal_resident_blocks, original);
        let before_skips = RETAINED_OWNER_RETIREMENT_SKIPS.with(std::cell::Cell::get);
        let completed = source.create_bucket_dump_manifest_and_clear(1, [7], true).unwrap();
        assert!(completed.index_bytes.is_empty());
        assert_eq!(RETAINED_OWNER_RETIREMENT_SKIPS.with(std::cell::Cell::get), before_skips + 1,
            "the real completing caller must use the same shortcut");
        assert!(source.index_log_store.latest_noted_bucket_record(1, 7).is_some());
        assert!(source.index_log_store.latest_noted_bucket_record(1, 19).is_none());
        assert!(source.shards.with_state(1, |state| state.unwrap()
            .bucket_index.bucket_map.get(&19).unwrap().dirty()));
        assert_eq!(source.registration_count_for_test(1), keys.len());
        drop(source);
        let reopened = engine(root.path());
        reopened.cache().invalidate_shard(1).unwrap();
        for (index, key) in keys.iter().enumerate() {
            let response = reopened.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringGet { key: key.clone() } });
            assert!(response.status.ok);
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![index as u8; 64]) });
        }
    }

    #[test]
    fn retirement_coverage_reuses_clean_nodes_and_detects_restored_wal_addresses() {
        let _placement = super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let source = engine(root.path());
        put(&source, &key_at(7), 42);
        let mut snapshot = source.shards.with_state(1, |state| state.unwrap().clone_for_bucket_dump());
        let bucket = snapshot.bucket_index.bucket_map.get(&7).expect("sample bucket");
        let wal_count = bucket.block_index.values()
            .filter(|block| crate::wal_record::is_wal_resident(block.address.block_slab_id()))
            .count();
        assert!(wal_count > 0);
        assert!(retirement_wal_coverage_matches(&snapshot, wal_count));
        assert!(!retirement_wal_coverage_matches(&snapshot, wal_count - 1));
        assert!(!retirement_wal_coverage_matches(&snapshot, wal_count + 1));

        let blocks = std::mem::take(&mut snapshot.bucket_index.bucket_map.get_mut(&7).unwrap().block_index);
        assert!(retirement_wal_coverage_matches(&snapshot, 0));
        assert!(snapshot.bucket_index.bucket_map.get(&7).unwrap().has_no_wal_addresses());
        let cached = snapshot.clone_for_bucket_dump();
        snapshot.bucket_index.bucket_map.get_mut(&7).unwrap().block_index = blocks;
        assert!(!retirement_wal_coverage_matches(&snapshot, 0));
        assert!(retirement_wal_coverage_matches(&cached, 0));
    }

    #[test]
    fn an_image_without_wal_placements_does_not_walk_live_registrations() {
        let _placement = super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let source = engine(root.path());
        put(&source, &key_at(7), 42);
        let mut snapshot = source.shards.with_state(1, |state| state.unwrap().clone_for_bucket_dump());
        assert!(!snapshot.wal_resident_blocks.is_empty());
        assert!(block_in_wal::has_registrations(&source.block_store, 1));

        // The capture has no matching placements, even though the live registry has entries.
        snapshot.wal_resident_blocks.clear();
        let before = block_in_wal::registration_query_visits_for_test();
        assert!(source.prepare_checkpoint_wal_retirements_scoped(
            1, &mut snapshot, Default::default(), 0, None,
        ).is_empty());
        assert_eq!(before, block_in_wal::registration_query_visits_for_test());
    }

    #[test]
    fn a_physical_registration_keeps_the_full_retirement_pass() {
        let _placement = super::super::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let source = engine(root.path());
        let feature_key = key_at(7);
        put(&source, &key_at(19), 42);
        let response = source.execute_durable(ExecuteRequest { shard_id: 1,
            command: Command::FeatureAppend { key: feature_key.clone(), points: vec![crate::types::FeaturePoint {
                timestamp_ms: 1, value: vec![7; 64],
            }] } });
        assert!(response.status.ok);
        assert!(block_in_wal::has_physical_registrations(&source.block_store, 1),
            "the veto must exercise an actual accepted physical frame registration");
        let mut snapshot = source.shards.with_state(1, |state| state.unwrap().clone_for_bucket_dump());
        let mut full = snapshot.clone_for_bucket_dump();
        let (mut retained, described) = retained_ids(&snapshot);
        let selected = selected_retirement_objects(&snapshot, &BTreeSet::from([7]));
        assert!(!selected.is_empty());
        // Logical retention cannot decide whether an independently keyed physical frame is unused.
        retained.extend(selected.iter().copied());
        let before_skips = RETAINED_OWNER_RETIREMENT_SKIPS.with(std::cell::Cell::get);
        let scoped = source.prepare_checkpoint_wal_retirements_scoped(
            1, &mut snapshot, retained.clone(), described, Some(&selected));
        assert_eq!(RETAINED_OWNER_RETIREMENT_SKIPS.with(std::cell::Cell::get), before_skips);
        assert!(!scoped.is_empty(), "physical retirement must not be silently deferred");
        assert!(scoped.iter().all(|row| selected.contains(&row.object_id())));
        let legacy = source.prepare_checkpoint_wal_retirements_scoped(
            1, &mut full, retained, described, None);
        let identity = |rows: &[block_in_wal::RegistrationRetirement]| {
            let mut result = rows.iter().map(|row| (row.object_id(), row.folded_key, row.log_id, row.sequence))
                .collect::<Vec<_>>();
            result.sort_unstable();
            result
        };
        assert_eq!(identity(&scoped), identity(&legacy));
        assert_eq!(snapshot.wal_resident_blocks, full.wal_resident_blocks);
    }

    #[test]
    #[should_panic(expected = "retained WAL owners must not enumerate registrations")]
    fn retained_owner_work_control_rejects_the_old_global_scan() {
        struct Restore(bool);
        impl Drop for Restore {
            fn drop(&mut self) { FORCE_RETAINED_OWNER_REGISTRY_SCAN.with(|flag| flag.set(self.0)); }
        }
        let _restore = Restore(FORCE_RETAINED_OWNER_REGISTRY_SCAN.with(|flag| flag.replace(true)));
        retained_wal_owners_skip_registry_enumeration_and_reopen_exactly();
    }
}

#[cfg(test)]
mod filed_record_tests {
    use super::*;

    fn encoded(dump: &crate::index_log::CapturedBucketDump) -> Vec<u8> {
        crate::index_log_wire::encode_bucket_dump_fields(
            1, 1, dump.routing_bucket, dump.dumped_wal_sequence,
            &dump.items, &dump.key_states, None,
        ).unwrap()
    }

    fn key_at(bucket: u32, label: &str) -> String {
        (0..10_000).map(|index| format!("dump-filed-{label}-{index}"))
            .find(|key| super::super::hashing::block_routing_bucket(key, 0, 63) == bucket).unwrap()
    }

    fn source(root: &Path) -> (TemporalEngine, [String; 3]) {
        let engine = TemporalEngine::with_local_dirs(
            16 << 20, root.join("cache"), root.join("blocks"), root.join("indexes"),
        );
        assert!(engine.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1, table_name: "dump-filed".into(), shard_uri: "local://dump-filed/1".into(),
            start_routing_bucket: 0, end_routing_bucket: 63, readonly: false,
            load_version: 1, local_node_id: Some(1),
        }).status.ok);
        let keys = [key_at(7, "string"), key_at(7, "hash"), key_at(19, "peer")];
        for (key, value) in [(&keys[0], 11), (&keys[2], 12)] {
            assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: key.clone(), value: vec![value; 64] },
            }).status.ok);
        }
        assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
            command: Command::HashSet { key: keys[1].clone(), field: "field".into(), value: vec![13; 64] },
        }).status.ok);
        (engine, keys)
    }

    #[test]
    fn inline_and_spilled_dump_rows_match_the_existing_record_encoding() {
        let dir = tempfile::tempdir().unwrap();
        let (engine, _) = source(dir.path());
        engine.shards.with_state(1, |state| {
            let state = state.unwrap();
            let keys = state.dirty_objects.keys_in_bucket(7);
            let anchor = state.checkpoint_wal_sequence().unwrap();
            let captured = build_bucket_dump(state, 7, anchor, &keys, 0, 63);
            assert!(captured.items.len() >= 2);
            for count in 0..=2 {
                let items = captured.items.iter().take(count).cloned().collect::<smallvec::SmallVec<[_; 1]>>();
                assert_eq!(items.spilled(), count > 1);
                let dump = crate::index_log::BucketDump {
                    routing_bucket: captured.routing_bucket,
                    dumped_wal_sequence: anchor,
                    key_states: captured.key_states.clone(),
                    items,
                };
                let compact = crate::index_log_wire::encode_bucket_dump_fields(
                    1, 1, dump.routing_bucket, anchor, &dump.items, &dump.key_states, None,
                ).unwrap();
                let owned: Vec<_> = dump.items.iter().cloned().map(|item| crate::index_log::IndexItem {
                    kind: item.kind,
                    routing_bucket: item.routing_bucket,
                    block_ref_key: item.block_ref_key.to_string(),
                    object_key: item.object_key,
                    model_id: item.model_id.to_owned(),
                    object_id: item.object_id,
                    entry: item.entry,
                    deleted: item.deleted,
                }).collect();
                let normal = crate::index_log_wire::encode_bucket_dump_fields(
                    1, 1, dump.routing_bucket, anchor, &owned, &dump.key_states, None,
                ).unwrap();
                assert_eq!(compact, normal);
                let decoded = crate::index_log_wire::decode_bucket_dump(&compact).unwrap();
                assert_eq!(decoded.items, owned);
            }
        });
    }

    #[test]
    fn a_dump_record_uses_captured_filing_when_a_later_range_routes_elsewhere() {
        let dir = tempfile::tempdir().unwrap();
        let (engine, keys) = source(dir.path());
        engine.shards.with_state(1, |state| {
            let state = state.unwrap();
            let selected = state.dirty_objects.keys_in_bucket(7);
            assert!(selected.contains(&keys[0]) && selected.contains(&keys[1]));
            assert!(!selected.contains(&keys[2]));
            let anchor = state.checkpoint_wal_sequence().unwrap();
            let original = build_bucket_dump(state, 7, anchor, &selected, 0, 63);
            assert!(original.items.iter().any(|item| item.object_key.as_ref() == keys[0]
                && item.model_id == "string" && item.entry.is_some()));
            assert!(original.items.iter().any(|item| item.object_key.as_ref() == keys[1]
                && item.model_id == "hash" && item.entry.is_some()));
            let later_range = build_bucket_dump(state, 7, anchor, &selected, 64, 127);
            assert_eq!(encoded(&later_range), encoded(&original));
            assert!(later_range.items.iter().all(|item| item.routing_bucket == 7));
            assert!(super::super::collect_command_index_items(state, &selected, 64, 127).is_empty(),
                "ordinary command deltas must retain their requested-range selection");
        });
        let read = engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::HashGet { key: keys[1].clone(), field: "field".into() },
        });
        assert!(read.status.ok);
        assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![13; 64]) });
    }

    #[test]
    fn dump_items_do_not_include_a_peer_bucket_named_in_the_key_filter() {
        let dir = tempfile::tempdir().unwrap();
        let (engine, keys) = source(dir.path());
        engine.shards.with_state(1, |state| {
            let state = state.unwrap();
            let command = super::super::collect_command_index_items(state, &keys, 0, 63);
            assert!(command.iter().any(|item| item.routing_bucket == 7));
            assert!(command.iter().any(|item| item.routing_bucket == 19));
            let selected = super::super::collect_bucket_dump_index_items(state, 7, &keys);
            assert!(!selected.is_empty());
            assert!(selected.iter().all(|item| item.routing_bucket == 7 && item.object_key.as_ref() != keys[2]));
            assert!(selected.iter().any(|item| item.object_key.as_ref() == keys[0]));
            assert!(selected.iter().any(|item| item.object_key.as_ref() == keys[1]));
        });
    }

    #[test]
    fn an_absent_dump_bucket_cannot_borrow_a_keys_other_filing() {
        let dir = tempfile::tempdir().unwrap();
        let (engine, keys) = source(dir.path());
        engine.shards.with_state(1, |state| {
            let state = state.unwrap();
            assert!(!state.bucket_index.bucket_map.contains_key(&63));
            assert!(!super::super::collect_command_index_items(state, &keys, 0, 63).is_empty());
            assert!(super::super::collect_bucket_dump_index_items(state, 63, &keys).is_empty());
        });
    }
}

/// The phases of the last dump this thread ran, in order, and clears them.
pub(super) fn take_last_dump_phases() -> Vec<(String, u64)> {
    LAST_DUMP_PHASES.with(|cell| std::mem::take(&mut *cell.borrow_mut()))
}

#[cfg(test)]
mod dump_completion_tail_tests {
    use super::*;
    use crate::types::{Command, ExecuteRequest};

    struct ResetHooks;
    impl Drop for ResetHooks {
        fn drop(&mut self) {
            BEFORE_DUMP_DIRTY_COMPLETION.with(|hook| drop(hook.borrow_mut().take()));
            BEFORE_DUMP_GROWTH_CREDIT.with(|hook| drop(hook.borrow_mut().take()));
        }
    }

    fn write(engine: &TemporalEngine, value: u8) {
        assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
            command: Command::StringSet { key: "warm-dump-tail".into(), value: vec![value; 32] },
        }).status.ok);
    }

    #[test]
    fn a_warm_nonbulk_dump_finishes_the_owner_without_reading_wal_stats() {
        use crate::wal::stats_without_rescan_calls_for_test;
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(16 << 20, dir.path().join("cache"),
            dir.path().join("blocks"), dir.path().join("indexes"));
        let _physical = crate::engine::value_once_in_test(false);
        engine.load_shard(1);
        for value in 0..3u8 {
            write(&engine, value);
        }
        let anchor = engine.write_ahead_log_store().known_last_sequence(1).unwrap();
        assert!(anchor > 0);
        let item_counts = || engine.shards.with_state(1, |state| {
            let state = state.expect("loaded owner");
            (state.durable_items(), state.live_item_count())
        });
        let (durable_before, live_before) = item_counts();
        assert_eq!(live_before, 1);
        assert!(durable_before > live_before, "overwrites must make the reset observable");
        let bucket = engine.routing_bucket_for_key(1, "warm-dump-tail");
        let _hooks = ResetHooks;
        let before = std::rc::Rc::new(std::cell::Cell::new(None));
        let after = std::rc::Rc::new(std::cell::Cell::new(None));
        let start = before.clone();
        BEFORE_DUMP_DIRTY_COMPLETION.with(|hook| {
            hook.replace(Some(Box::new(move || start.set(Some(stats_without_rescan_calls_for_test())))));
        });
        let end = after.clone();
        BEFORE_DUMP_GROWTH_CREDIT.with(|hook| {
            hook.replace(Some(Box::new(move || end.set(Some(stats_without_rescan_calls_for_test())))));
        });
        let completed = engine.create_bucket_dump_manifest_and_clear(1, [bucket], true).unwrap();
        assert_eq!(completed.wal_sequence, anchor);
        assert_eq!(completed.bucket_ids, vec![bucket]);
        assert_eq!(after.get().expect("actual durable frontier"), before.get().expect("owner completion"));
        assert_eq!(item_counts(), (live_before, live_before), "known tail still credits item accounting");
    }

    #[test]
    fn a_late_wal_append_does_not_reset_dump_item_accounting() {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(16 << 20, dir.path().join("cache"),
            dir.path().join("blocks"), dir.path().join("indexes"));
        let _physical = crate::engine::value_once_in_test(false);
        engine.load_shard(1);
        write(&engine, 0);
        write(&engine, 1);
        let anchor = engine.write_ahead_log_store().known_last_sequence(1).unwrap();
        let bucket = engine.routing_bucket_for_key(1, "warm-dump-tail");
        let _hooks = ResetHooks;
        let accrued = std::rc::Rc::new(std::cell::Cell::new(None));
        let observed = accrued.clone();
        let appender = engine.clone();
        BEFORE_DUMP_DIRTY_COMPLETION.with(|hook| {
            hook.replace(Some(Box::new(move || {
                write(&appender, 2);
                assert!(appender.write_ahead_log_store().known_last_sequence(1).unwrap() > anchor);
                observed.set(Some(appender.shards.with_state(1, |state| {
                    let state = state.expect("loaded owner");
                    assert!(state.durable_items() > state.live_item_count());
                    state.durable_items()
                })));
            })));
        });
        let completed = engine.create_bucket_dump_manifest_and_clear(1, [bucket], true).unwrap();
        assert_eq!(completed.wal_sequence, anchor);
        assert_eq!(completed.bucket_ids, vec![bucket]);
        let after = engine.shards.with_state(1, |state| state.expect("loaded owner").durable_items());
        assert_eq!(after, accrued.get().expect("actual late WAL append"));
    }
}
