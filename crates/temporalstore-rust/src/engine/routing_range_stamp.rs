// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE ROUTING RANGE A STORE WAS BUILT UNDER, RECORDED BESIDE ITS INDEX.
//!
//! # WHY THIS FILE EXISTS
//!
//! Routing decides WHERE A KEY'S BLOCK IS FILED. A block's bucket is
//! `start + FNV-1a-64(object_key) % (end - start + 1)`, so the range width is the MODULUS and a
//! store written under one range holds its blocks under buckets a different range would never
//! compute. Until this file, nothing recorded which range a store was built under: the field on
//! `ShardState` is `#[serde(skip)]` and `Engine::shard_routing_range` falls back to the whole
//! keyspace, so the range lived only in the environment of whichever process happened to load the
//! shard.
//!
//! WHAT THAT COST IS MEASURED, NOT SUPPOSED. A store of 2,000 routed keys written on the whole
//! keyspace and reopened on `0..1023` comes back with **2,000 of 2,000 blocks filed in buckets
//! above the shard's own end**. Every record still reads -- which is exactly what makes it quiet --
//! and every one of those blocks is outside every per-bucket sweep the shard runs: the dump's bucket
//! selection, eviction's victim sampling, the reclaim floor and the release pass all enumerate
//! against the shard's own range. `docs/runtime_tuning.md` said "Set this before the first ingest"
//! and that sentence was the only thing standing between an operator and that state.
//!
//! Nothing is re-filed on reload, and that is the mechanism: the live write path stamps an explicit
//! bucket onto the address at `append_value`, and `rebuild_bucket_first_index` files a block under
//! its address's own bucket and filters nothing. So a reopened range is consulted only for an
//! address carrying no bucket of its own, and on a populated store there are none.
//!
//! # THE THREE CASES: ONE STAMP, CURRENT OR REFUSE
//!
//! 1. A STAMP THAT AGREES with the requested range: load, change nothing.
//! 2. A STAMP THAT DISAGREES: **REFUSE, before the decode**, naming both ranges and the file. A
//!    refusal is the only honest answer -- the engine cannot re-file the blocks and must not
//!    pretend the range is a filter.
//! 3. NO STAMP AT ALL, over a store that already has on-disk state: **REFUSE**, naming the absent
//!    file. This engine cannot establish the range, and GUESSING it is refused: a store built on
//!    the whole keyspace whose keys all happen to fall below 1024 is indistinguishable from one
//!    built on `0..1023` by the SPREAD of its buckets, at a probability of about 2.4e-7 for a
//!    single key. An inference that is usually right is a smaller version of the defect this file
//!    exists to remove: it can be wrong SILENTLY, and a store on the wrong range reads perfectly
//!    while sitting outside every per-bucket sweep the shard runs.
//!
//!    THE WIDTH IS NOT NECESSARILY LOST, THOUGH, AND THIS ARM USED TO SAY IT WAS -- "NOT
//!    RECOVERABLE", because "nothing recorded it". Something did: a pre-stamp address CARRIED the
//!    bucket it was filed under, in the `rs` field retired from `BlockAddressWire` later, beside
//!    the object key the bucket was derived from. That makes the width a SOLVE rather than a
//!    guess, and one that carries its own check:
//!
//!    ```text
//!      bucket = start + FNV-1a-64(object_key) % width
//!      => width divides (FNV-1a-64(object_key) - bucket) for EVERY stored address
//!      => take the gcd of those differences, keep its divisors above the largest bucket seen,
//!         and accept a candidate only if it reproduces EVERY recorded bucket.
//!    ```
//!
//!    A wrong candidate fails that last step on very nearly every address, so unlike the spread
//!    inference above this cannot be quietly wrong: it either reproduces the buckets or it does
//!    not. Carried out on a 13 GB pre-stamp store: the gcd over 12,125 addresses is 4,294,967,295,
//!    exactly one of its divisors exceeds the largest recorded bucket (4,294,914,071), and that
//!    width reproduces 12,125 of 12,125. `width = (end - start).saturating_add(1)`, so a width of
//!    `u32::MAX` means `0..u32::MAX` -- the pre-stamp fallback -- while `0..u32::MAX - 1` computes
//!    the same buckets: the solve fixes the WIDTH, and those two ends are the same modulus.
//!
//!    THE ENGINE DOES NOT DO THIS, deliberately. Those addresses are in the SERVED INDEX, and an
//!    index old enough to carry no stamp is old enough that `decode_index_bytes` refuses its
//!    format version before a byte of it is read. Solving the width belongs to a tool that reads
//!    the old index. What belongs here is not telling an operator the answer is unrecoverable
//!    while it is sitting in their store.
//!
//!    THIS ARM USED TO ADOPT THE WHOLE KEYSPACE rather than refuse, reasoning that it "was the
//!    ONLY default a store could have been built on". That is true of the DEFAULT and false of the
//!    CONFIGURATION: `TS_SHARD_END_ROUTING_BUCKET` is documented, and `docs/runtime_tuning.md`
//!    told operators to set it before the first ingest. So a store built narrow before this file
//!    existed was adopted onto the whole keyspace and quietly mis-ranged -- measured at 600 of 600
//!    blocks in `a_pre_stamp_store_built_narrow_is_adopted_onto_a_range_that_cannot_compute_its_buckets`.
//!    The adoption existed to keep existing deployments starting; before the first milestone there
//!    are none to keep, so the honest answer replaces the convenient one.
//!
//! A store with NO stamp and NO on-disk state is new: it is stamped with the requested range, which
//! is what lets the shipped default move for new stores without touching existing ones.
//!
//! # THE STAMP IS NOT PART OF THE INDEX
//!
//! It is its own small file beside `shard-{id}.index.json`, for two reasons. The serialized index
//! shape does not move, so an older build reads a newer store's index unchanged; and the check runs
//! BEFORE the decode, which is where a mismatch has to be caught -- after the decode the blocks are
//! already in the wrong buckets in memory.

use super::*;
// Spelled out rather than taken from `super::*`: the engine's glob does not re-export the derive
// macros, and `#[derive(Serialize)]` fails with "cannot find derive macro" rather than with
// anything that points at the glob.
use serde::{Deserialize, Serialize};

/// A load refused because the stamp names a range the request does not: the range is KNOWN and
/// the configuration disagrees with it.
pub(super) const ROUTING_RANGE_MISMATCH: &str = "routing_range_mismatch";

/// A load refused because the store has state and no stamp: the range is NOT RECOVERABLE.
///
/// A DIFFERENT CODE FROM THE MISMATCH, deliberately. The remedy differs -- there is no range to
/// correct the configuration to -- and the arm this replaces was not a refusal at all, so a caller
/// that used to see a successful load needs to be able to recognise exactly what changed.
pub(super) const ROUTING_RANGE_UNSTAMPED: &str = "routing_range_unstamped";

/// The range a store was built under.
/// `pub(crate)`, not `pub(super)`, because a REPLICATION PAYLOAD carries one. A snapshot image and
/// a shared-store checkpoint both name the range the index they carry was built on, and those live
/// outside `engine`, so the type they name has to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RoutingRangeStamp {
    pub(crate) start_routing_bucket: u32,
    pub(crate) end_routing_bucket: u32,
}

/// Where the stamp lives: beside the base index, named for the shard, so a store copied as a
/// directory carries it.
pub(crate) fn routing_range_stamp_path(index_dir: &std::path::Path, shard_id: ShardId) -> PathBuf {
    checkpoint_dir(index_dir).join(format!("shard-{shard_id}.routing-range.json"))
}

pub(super) fn base_checkpoint_path(index_dir: &std::path::Path, shard_id: ShardId) -> PathBuf {
    checkpoint_dir(index_dir).join(format!("shard-{shard_id}.index.json"))
}

fn checkpoint_dir(index_dir: &std::path::Path) -> PathBuf {
    let index_log_root = index_dir.join("indexlogs");
    if crate::served_storage::is_served(&index_log_root) {
        index_log_root.join("checkpoints")
    } else {
        index_dir.to_path_buf()
    }
}

/// Seed a newly served checkpoint namespace from a node upgraded in place.
pub(crate) fn import_local_checkpoints(index_dir: &std::path::Path) -> std::io::Result<()> {
    let entries = match fs::read_dir(index_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let destination_dir = checkpoint_dir(index_dir);
    let imported = destination_dir.join(".local-import-complete");
    match crate::served_storage::metadata(&imported) {
        Ok(_) => return Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
        Err(error) => return Err(error),
    }
    let mut checkpoints = Vec::new();
    for entry in entries {
        let entry = entry?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str().and_then(|name| name.strip_prefix("shard-")) else {
            continue;
        };
        let kind = match name.split_once('.') {
            Some((shard, kind)) if shard.parse::<ShardId>().is_ok() => kind,
            _ => continue,
        };
        let order = match kind {
            "routing-range.json" => 0,
            "index.json" => 1,
            _ => continue,
        };
        if entry.file_type()?.is_file() {
            checkpoints.push((order, entry.path(), destination_dir.join(file_name)));
        }
    }
    // Publish the stamp before the image. A retry after a partial import leaves
    // any existing remote file authoritative.
    if checkpoints.is_empty() {
        return Ok(());
    }
    checkpoints.sort_unstable();
    for (_, local, remote) in checkpoints {
        match crate::served_storage::metadata(&remote) {
            Ok(_) => continue,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
            Err(error) => return Err(error),
        }
        super::atomic_write_bytes(&remote, &fs::read(local)?)?;
    }
    super::atomic_write_bytes(&imported, b"1")
}

#[cfg(test)]
pub(crate) fn read_routing_range_stamp(
    index_dir: &std::path::Path,
    shard_id: ShardId,
) -> Option<RoutingRangeStamp> {
    read_routing_range_stamp_at(&routing_range_stamp_path(index_dir, shard_id)).ok().map(|(stamp, _)| stamp)
}

fn read_routing_range_stamp_at(path: &std::path::Path) -> std::io::Result<(RoutingRangeStamp, bool)> {
    let bytes = crate::served_storage::read(path)?;
    // BOTH SHAPES, same as the published object, and the JSON arm is PERMANENT. The writer below
    // is binary, so JSON is now only what an older build left behind -- which is exactly why this
    // arm cannot go: a reader that understood only the new shape would answer None for every
    // existing store, and None on this path means "unstamped", which is REFUSED by name.
    Ok((decode_local_routing_range_stamp(&bytes)?, bytes.starts_with(INDEX_BOUND_DUMP_STAMP)))
}

const INDEX_BOUND_DUMP_STAMP: &[u8] = b"TS-INDEX-BOUND-DUMP-1\n";

fn decode_local_routing_range_stamp(bytes: &[u8]) -> std::io::Result<RoutingRangeStamp> {
    let payload = bytes.strip_prefix(INDEX_BOUND_DUMP_STAMP).unwrap_or(bytes);
    crate::shared_store::decode_routing_range_stamp(payload)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string()))
}

pub(super) fn index_bound_dump_stamp_is_active(
    index_dir: &std::path::Path, shard_id: ShardId,
) -> std::io::Result<bool> {
    let path = routing_range_stamp_path(index_dir, shard_id);
    match crate::served_storage::read(&path) {
        Ok(bytes) => Ok(bytes.starts_with(INDEX_BOUND_DUMP_STAMP)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

pub(super) fn activate_index_bound_dump_stamp(
    index_dir: &std::path::Path, shard_id: ShardId,
) -> std::io::Result<()> {
    let path = routing_range_stamp_path(index_dir, shard_id);
    let bytes = crate::served_storage::read(&path)?;
    decode_local_routing_range_stamp(&bytes)?;
    // Older readers classify a shard without a base or a dump-directory entry
    // as new and can replace a stamp they cannot decode. Make the shard visible
    // to that check before the stamp starts refusing older readers.
    let dump_dir = super::bucket_dump_io::bucket_dump_manifest_dir(index_dir, shard_id);
    let marker = dump_dir.join(".index-bound-dump");
    super::atomic_write_bytes(&marker, INDEX_BOUND_DUMP_STAMP)?;
    crate::served_storage::sync_dir(super::bucket_dump_io::bucket_dump_root(index_dir))?;
    crate::served_storage::sync_dir(index_dir)?;
    if bytes.starts_with(INDEX_BOUND_DUMP_STAMP) {
        // A previous activation may have renamed the stamp before its parent sync failed.
        return super::atomic_write_bytes(&path, &bytes);
    }
    let mut encoded = Vec::with_capacity(INDEX_BOUND_DUMP_STAMP.len() + bytes.len());
    encoded.extend_from_slice(INDEX_BOUND_DUMP_STAMP);
    encoded.extend_from_slice(&bytes);
    super::atomic_write_bytes(&path, &encoded)
}

impl TemporalEngine {
    pub(super) fn remember_index_bound_dump_stamp(&self, shard_id: ShardId, index_bound: bool) {
        let mut shards = self.index_bound_dump_shards.write().expect("dump format lock poisoned");
        if index_bound {
            shards.insert(shard_id);
        } else {
            shards.remove(&shard_id);
        }
    }

    pub(super) fn requires_bound_dump_recovery(&self, shard_id: ShardId) -> bool {
        self.index_bound_dump_shards.read().expect("dump format lock poisoned").contains(&shard_id)
    }

    pub(super) fn enable_index_bound_dump_writes(&self, shard_id: ShardId) -> std::io::Result<bool> {
        #[cfg(test)]
        let forced = self.force_bound_dump_writes.load(std::sync::atomic::Ordering::Acquire);
        #[cfg(not(test))]
        let forced = false;
        static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        let requested = forced || crate::env_flag::startup_value(&ENABLED, || {
            crate::env_flag::env_bool("TEMPORALSTORE_INDEX_BOUND_DUMP", false)
        });
        self.activate_index_bound_dump_writes(shard_id, requested)
    }

    fn activate_index_bound_dump_writes(&self, shard_id: ShardId, requested: bool) -> std::io::Result<bool> {
        if !requested || !self.block_store.supports_index_bound_dumps() {
            return Ok(false);
        }
        if self.requires_bound_dump_recovery(shard_id) {
            return Ok(true);
        }
        activate_index_bound_dump_stamp(&self.index_dir, shard_id)?;
        self.index_bound_dump_shards.write().expect("dump format lock poisoned").insert(shard_id);
        Ok(true)
    }

    #[cfg(test)]
    pub(crate) fn enable_bound_dumps_for_test(&self, shard_id: ShardId) {
        assert!(self.activate_index_bound_dump_writes(shard_id, true).unwrap());
        self.force_bound_dump_writes.store(true, std::sync::atomic::Ordering::Release);
    }
}

pub(crate) fn write_routing_range_stamp(
    index_dir: &std::path::Path,
    shard_id: ShardId,
    stamp: RoutingRangeStamp,
) -> Result<(), std::io::Error> {

    // BINARY, through the encoder the published copy uses, so the two cannot disagree about the
    // shape. There is NO JSON encode path left: `read_routing_range_stamp` above keeps its JSON arm
    // permanently, because every store written before this change carries a JSON stamp and a reader
    // that answered None for one would turn "unstamped" into a REFUSED load. An encoder nobody
    // calls is how a retired format comes back; a decoder is held by what is on disk.
    //
    // The file keeps the name `shard-<id>.routing-range.json`. It is opened by exact path, and the
    // shape is decided from the first byte, so the name is not what makes it readable.
    let bytes = crate::shared_store::encode_routing_range_stamp(&stamp)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string()))?;
    let path = routing_range_stamp_path(index_dir, shard_id);
    if index_bound_dump_stamp_is_active(index_dir, shard_id)? {
        let mut encoded = Vec::with_capacity(INDEX_BOUND_DUMP_STAMP.len() + bytes.len());
        encoded.extend_from_slice(INDEX_BOUND_DUMP_STAMP);
        encoded.extend_from_slice(&bytes);
        super::atomic_write_bytes(&path, &encoded)
    } else if crate::served_storage::is_served(&path) {
        super::atomic_write_bytes(&path, &bytes)
    } else {
        fs::create_dir_all(index_dir)?;
        fs::write(path, bytes)
    }
}

/// Whether this shard already has state on disk -- the question that separates a NEW store from one
/// built before the stamp existed.
///
/// TWO PLACES, NOT ONE. The base index file is the obvious one, but a shard whose base has never
/// been materialized can still have durable bucket dump manifests, and a load recovers from those.
/// Asking only about the base index would call such a store new and stamp it with the requested
/// range, which is exactly the silent re-ranging this whole file exists to prevent.
pub(super) fn store_has_on_disk_state(index_dir: &std::path::Path, shard_id: ShardId) -> bool {
    if crate::served_storage::exists(base_checkpoint_path(index_dir, shard_id)) {
        return true;
    }
    let manifest_dir = crate::engine::bucket_dump_io::bucket_dump_manifest_dir(index_dir, shard_id);
    crate::served_storage::list(manifest_dir)
        .map(|mut entries| entries.any(|entry| entry.is_ok()))
        .unwrap_or(false)
}

/// What a load should do about the range it was asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RoutingRangeDecision {
    /// Load on this range. `write_stamp` says whether the stamp still has to be written.
    ///
    /// There is no "adopted" arm any more. A load either runs on the range it asked for or is
    /// refused, so the requested range is never overridden and there is nothing for the caller to
    /// report about a range it did not choose.
    Load {
        start_routing_bucket: u32,
        end_routing_bucket: u32,
        write_stamp: bool,
        index_bound: bool,
    },
    /// Refuse the load. The message names the file that decides and what to do about it.
    ///
    /// TWO CODES, because the two refusals have DIFFERENT REMEDIES and a caller scripting against
    /// this has to tell them apart. A disagreeing stamp means the range is known and the
    /// configuration is wrong -- set it and load again. An absent stamp means the range is not
    /// recoverable at all -- record it if it is known elsewhere, or ingest into a new store. One
    /// code for both would make the second look like a configuration slip.
    Refuse { code: &'static str, message: String },
}

/// THE DECISION, taken before any decode.
pub(super) fn decide_routing_range(
    index_dir: &std::path::Path,
    shard_id: ShardId,
    requested_start_routing_bucket: u32,
    requested_end_routing_bucket: u32,
) -> RoutingRangeDecision {
    let path = routing_range_stamp_path(index_dir, shard_id);
    let stamp = match read_routing_range_stamp_at(&path) {
        Ok(stamp) => Some(stamp),
        Err(error)
            if error.kind() != std::io::ErrorKind::NotFound
                && crate::served_storage::is_served(&path) =>
        {
            return RoutingRangeDecision::Refuse {
                code: "shared_routing_stamp_unreadable",
                message: format!("cannot read the routing stamp for shard {shard_id}: {error}"),
            };
        }
        Err(_) => None,
    };
    match stamp {
        Some((stamp, index_bound))
            if stamp.start_routing_bucket == requested_start_routing_bucket
                && stamp.end_routing_bucket == requested_end_routing_bucket =>
        {
            RoutingRangeDecision::Load {
                start_routing_bucket: requested_start_routing_bucket,
                end_routing_bucket: requested_end_routing_bucket,
                write_stamp: false,
                index_bound,
            }
        }
        Some((stamp, _)) => RoutingRangeDecision::Refuse {
            code: ROUTING_RANGE_MISMATCH,
            message: format!(
                "shard {shard_id} was built on routing buckets {}..{} and is being loaded on \
                 {requested_start_routing_bucket}..{requested_end_routing_bucket}. A block's \
                 bucket is the key's hash modulo the RANGE WIDTH, so the store's blocks are filed \
                 under buckets this range does not contain: every record would still read while \
                 sitting outside the dump's bucket selection, eviction's victim sampling, the \
                 reclaim floor and the release pass. Load this store on {}..{} -- set \
                 TS_SHARD_START_ROUTING_BUCKET and TS_SHARD_END_ROUTING_BUCKET -- or ingest into \
                 a new store. The range this store was built on is recorded in {}",
                stamp.start_routing_bucket,
                stamp.end_routing_bucket,
                stamp.start_routing_bucket,
                stamp.end_routing_bucket,
                routing_range_stamp_path(index_dir, shard_id).display(),
            ),
        },
        None if store_has_on_disk_state(index_dir, shard_id) => RoutingRangeDecision::Refuse {
            code: ROUTING_RANGE_UNSTAMPED,
            message: format!(
                "shard {shard_id} has stored state but carries no routing-range stamp, so the \
                 routing buckets its blocks are filed under cannot be established. A block's \
                 bucket is the key's hash modulo the RANGE WIDTH, and the width is not recorded \
                 anywhere else in the store, so loading on any range risks filing every later \
                 write in buckets the existing blocks are not in -- readable, and outside the \
                 dump's bucket selection, eviction's victim sampling, the reclaim floor and the \
                 release pass. This is refused rather than guessed at. If the range this store \
                 was built on is KNOWN, record it by writing {} containing \
                 {{\"start_routing_bucket\":<start>,\"end_routing_bucket\":<end>}} and load \
                 again; a store built on the shipped default used \
                 0..{}. If it is not known, it may still be RECOVERABLE from the store \
                 itself: a pre-stamp address carried the bucket it was filed under beside \
                 its object key, so the width is the one divisor of gcd(hash(key) - bucket) \
                 that reproduces every recorded bucket -- see \
                 engine/routing_range_stamp.rs. Otherwise ingest into a new store.",
                routing_range_stamp_path(index_dir, shard_id).display(),
                crate::DEFAULT_END_ROUTING_BUCKET,
            ),
        },
        None => RoutingRangeDecision::Load {
            start_routing_bucket: requested_start_routing_bucket,
            end_routing_bucket: requested_end_routing_bucket,
            write_stamp: true,
            index_bound: false,
        },
    }
}


#[cfg(test)]
#[test]
fn index_bound_dump_activation_keeps_recovery_enabled_after_write_opt_out() {
    let root = tempfile::tempdir().unwrap();
    let index = root.path().join("indexes");
    let shard = 1;
    let stamp = RoutingRangeStamp { start_routing_bucket: 0, end_routing_bucket: 1023 };
    write_routing_range_stamp(&index, shard, stamp).unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 << 20, root.path().join("cache"), root.path().join("blocks"), &index,
    );
    assert!(!engine.activate_index_bound_dump_writes(shard, false).unwrap());
    assert!(!index_bound_dump_stamp_is_active(&index, shard).unwrap());
    assert!(engine.activate_index_bound_dump_writes(shard, true).unwrap());
    assert!(engine.requires_bound_dump_recovery(shard));
    let dump_dir = super::bucket_dump_io::bucket_dump_manifest_dir(&index, shard);
    assert_eq!(std::fs::read(dump_dir.join(".index-bound-dump")).unwrap(), INDEX_BOUND_DUMP_STAMP);
    drop(engine);

    write_routing_range_stamp(&index, shard, stamp).unwrap();
    assert_eq!(read_routing_range_stamp(&index, shard), Some(stamp));
    assert_eq!(decide_routing_range(&index, shard, 0, 1023), RoutingRangeDecision::Load {
        start_routing_bucket: 0, end_routing_bucket: 1023, write_stamp: false, index_bound: true,
    });
}
