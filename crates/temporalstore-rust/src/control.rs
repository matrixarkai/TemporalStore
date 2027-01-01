// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::block_store::{BlockStoreSlabSummary, BlockStoreStats};
use crate::types::{BatchExecuteResponse, Command, ExecuteResponse};
use crate::types::{ShardId, Status};
use crate::wal::WriteAheadLogStats;
use matrixcache::CacheStats;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Config {
    pub version: u64,
    pub maxmemory_bytes: Option<u64>,
    #[serde(default)]
    pub tenant_name: Option<String>,
    pub read_qps: Option<u64>,
    pub write_qps: Option<u64>,
    #[serde(default)]
    pub table_read_qps: Option<u64>,
    #[serde(default)]
    pub table_write_qps: Option<u64>,
    #[serde(default)]
    pub tenant_read_qps: Option<u64>,
    #[serde(default)]
    pub tenant_write_qps: Option<u64>,
    #[serde(default)]
    pub extend_config: BTreeMap<String, String>,
    pub feature_max_size: usize,
    pub async_storage: bool,
}

#[test]
fn cache_storage_defaults_require_a_qualified_table() {
    assert!(Config::for_table("kvcache/model").async_storage);
    for table in ["", "kv_model", "kvcache/", "kvcache", "kvcache/a/b", "orders/kvcache"] {
        assert!(!Config::for_table(table).async_storage);
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            version: 1,
            maxmemory_bytes: None,
            tenant_name: None,
            read_qps: None,
            write_qps: None,
            table_read_qps: None,
            table_write_qps: None,
            tenant_read_qps: None,
            tenant_write_qps: None,
            extend_config: BTreeMap::new(),
            // Default retained points (and default read bound) per feature/sequence timeline.
            // Doubled from the historical 5000 to better serve long-sequence feature use cases
            // out of the box; still overridable per shard via set_config.
            feature_max_size: 10000,
            async_storage: false,
        }
    }
}

impl Config {
    /// Use the fully qualified namespace only. A bare table name may belong
    /// to a durable workload. An explicit shard config takes precedence on replay.
    pub(crate) fn for_table(table: &str) -> Self {
        let cache = Self::is_cache_table(table);
        Self { async_storage: cache, ..Self::default() }
    }

    pub fn is_cache_table(table: &str) -> bool {
        table.strip_prefix("kvcache/").is_some_and(|name| {
            !name.trim().is_empty() && !name.contains('/')
        })
    }

    /// Truthy check for an `extend_config` gate flag.
    pub fn flag(&self, name: &str) -> bool {
        self.flag_or(name, false)
    }

    /// `flag`, for a gate whose default is ON. An absent key takes `default`; a key that is
    /// present is read exactly as `flag` reads it, so an explicit false value opts out.
    pub fn flag_or(&self, name: &str, default: bool) -> bool {
        match self.extend_config.get(name) {
            None => default,
            Some(v) => matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "on" | "yes" | "enabled"
            ),
        }
    }

    /// How old, in milliseconds before the newest point a feature series holds, a point may be
    /// before a write that touches the series drops it. Absent, zero or unparseable means no age
    /// cut, and the series is bounded by `feature_max_size` alone, as it always was.
    ///
    /// The cut is measured from the newest point IN THE SERIES, not from a wall clock, so a replayed
    /// write reaches the same series without the clock of the first run. Like `feature_max_size`
    /// it acts when a write touches the series: nothing is dropped on load or on a read.
    pub fn feature_max_age_ms(&self) -> u64 {
        self.extend_config
            .get("feature_max_age_ms")
            .and_then(|value| value.trim().parse::<u64>().ok())
            .unwrap_or(0)
    }

    /// Gate for the Control State rollup ladder (O(levels) sum-family window aggregates).
    /// Off by default so the live scan path is unchanged.
    pub fn control_rollup_enabled(&self) -> bool {
        self.flag("control_rollup")
    }

    /// Gate for coalesced Control State counter persistence: skip the per-write whole-series
    /// block rewrite and rely on the index snapshot + WAL replay (same durability model as
    /// control_state_changes/fol). Effective only with async_storage (WAL) on.
    ///
    /// DEFAULT ON. The rewrite it skips costs the length of the series on every increment --
    /// measured at 313,309 bytes per increment on a 3,200-point series against 2,459 coalesced,
    /// a 127x difference that grows without bound. What it relies on instead is covered by
    /// `control_state_coalesced_write_survives_restart_via_wal_replay`, which writes counters,
    /// reopens the engine and requires the counts to come back.
    ///
    /// Set the key to a false value to opt out; the async_storage gate still applies, so a
    /// deployment without a WAL keeps the per-write block rewrite either way.
    pub fn control_coalesce_persist_enabled(&self) -> bool {
        self.flag_or("control_coalesce_persist", true)
    }

    /// Gate for a trim that records its BOUNDARY instead of one record per point it dropped.
    ///
    /// OFF by default, and it has to stay off for one release: the record is readable only by a
    /// build carrying the apply path below, and an older one declines the item and lets the
    /// trimmed points reappear until the next trim drops them again. Reader first, writer after.
    pub fn trim_boundary_record_enabled(&self) -> bool {
        self.flag("trim_boundary_record")
    }

    /// Retained points per Control State counter series.
    ///
    /// WHY THIS EXISTS. `persist_control_state_block` serialises the WHOLE series on every
    /// Counter write, and nothing trimmed it: a counter holding n points rewrote all n on the
    /// n+1th, measured at 313,309 bytes per increment on a 3,200-point series. Unbounded series
    /// made that unbounded. This caps the length the rewrite can reach.
    ///
    /// It is a WRITE bound, not a resident invariant. A series already longer than the cap --
    /// written before the cap existed, or by a node configured higher -- is NOT trimmed when it
    /// loads; it is trimmed by the next write that touches it. That is deliberate and it is what
    /// `feature_max_size` does: trimming on load would silently delete durable points, and
    /// nothing distinguishes an operator lowering the cap from a node whose config was lost and
    /// defaulted. The load paths therefore reinstate what is on disk unchanged.
    ///
    /// Defaults to `feature_max_size`, the retention norm already in force for the
    /// feature/sequence timelines, so one knob governs both unless a deployment splits them with
    /// the `control_state_max` key. A value of 0 means unbounded, i.e. the pre-cap behaviour.
    pub fn control_state_max_size(&self) -> usize {
        match self.extend_config.get("control_state_max") {
            None => self.feature_max_size,
            Some(v) => v.trim().parse::<usize>().unwrap_or(self.feature_max_size),
        }
    }

    /// Gate for bounded distinct: convert oversized exact CHANGE sets to fixed-size HLL sketches
    /// (approximate distinct counts past the threshold).
    ///
    /// DEFAULT ON, AND WHAT THAT CHANGES IS THE BOUND RATHER THAN THE MECHANISM. The sketch, its
    /// 4,096-register width and the `DistinctBucket::{Exact,Sketch}` stored form all already
    /// existed and are already paid for by the index format stamp; only this flag was off. With it
    /// off, a distinct count keeps every member it has ever been shown, so the resident cost of
    /// ONE key is O(its cardinality) with no ceiling -- and a high-cardinality feature is exactly
    /// the case where that member set is the largest thing in the shard. A store cannot be shipped
    /// with an unbounded per-key footprint on a model whose whole purpose is high cardinality.
    ///
    /// WHAT IT COSTS, SAID PLAINLY: past [`crate::engine::hll::DISTINCT_SKETCH_THRESHOLD`] the
    /// answer becomes an estimate. Buckets below the threshold stay exact, and
    /// `count_changes` still answers exactly whenever no bucket in the window is sketched -- one
    /// sketched bucket anywhere in the range makes the whole answer an estimate, because a sketch
    /// cannot be unmerged back into members. That is a deliberate trade of exactness past 4,096
    /// for a ceiling, not an accuracy regression below it.
    ///
    /// `flag_or(.., true)` rather than `flag(..)`, so an operator who needs exact distinct counts
    /// at any cardinality opts out explicitly and nothing silently re-bounds them.
    pub fn control_distinct_sketch_enabled(&self) -> bool {
        self.flag_or("control_distinct_sketch", true)
    }

    /// Gate for answering `SMEMBERS` from the durable member map instead of folding every
    /// block of the object.
    ///
    /// DEFAULT ON, AND THE COST IT REMOVES IS NOT SMALL. The fold reads one block per block
    /// the object has, tombstones included, so a listing of 64 live members performs 1,033
    /// block reads once 1,024 members have been removed -- measured, 71.4 ms against 614 us
    /// for the identical answer on an unchurned set. The durable map is keyed BY MEMBER
    /// BYTES, so it already holds the identity the bucket index cannot, and answering from
    /// its keys costs no block reads at all and is O(live) whatever the churn.
    ///
    /// WHY IT IS A GATE AND NOT A STRAIGHT SWITCH. Asking the payload is the direction that
    /// resurrected a removed member once, so the two mechanisms must stay comparable rather
    /// than one of them becoming unreachable: with this off the fold answers exactly as
    /// before, which is what lets one test drive both on the same store and assert they
    /// agree, and what lets the cost harness keep measuring the fold it was written for. It
    /// is also the escape hatch if the map is ever found wrong on a shape no test covers.
    ///
    /// THE FOLD IS STILL REACHED WITH THIS ON, for a key the map holds no entry for -- see
    /// `Command::SetMembers`. So `derive_membership` does not become a zero-caller function,
    /// and a listing can never answer EMPTY for a key whose blocks say otherwise.
    pub fn set_listing_from_map_enabled(&self) -> bool {
        self.flag_or("set_listing_from_map", true)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LoadShardRequest {
    pub shard_id: ShardId,
    pub load_version: u64,
    #[serde(default)]
    pub local_node_id: Option<u64>,
    pub shard_uri: String,
    pub start_routing_bucket: u32,
    pub end_routing_bucket: u32,
    pub readonly: bool,
    pub table_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LoadShardResponse {
    pub status: Status,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UnloadShardRequest {
    pub shard_id: ShardId,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UnloadShardResponse {
    pub status: Status,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SetConfigRequest {
    pub shard_id: ShardId,
    pub config: Config,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GetConfigResponse {
    pub status: Status,
    pub config: Config,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MembershipUpdateRequest {
    pub shard_id: ShardId,
    #[serde(default)]
    pub membership_version: u64,
    #[serde(default)]
    pub replica_membership_version: u64,
    pub replica_node_ids: Vec<u64>,
    pub leader_node_id: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardInfo {
    pub shard_id: ShardId,
    pub loaded: bool,
    pub table_name: String,
    pub shard_uri: String,
    pub start_routing_bucket: u32,
    pub end_routing_bucket: u32,
    pub readonly: bool,
    pub load_version: u64,
    #[serde(default)]
    pub local_node_id: Option<u64>,
    #[serde(default)]
    pub membership_version: u64,
    #[serde(default)]
    pub replica_membership_version: u64,
    #[serde(default = "default_membership_valid")]
    pub membership_valid: bool,
    pub replica_node_ids: Vec<u64>,
    pub leader_node_id: Option<u64>,
    // True only while the shard's WAL is being replayed on load. keeps a partition in
    // PartitionLoadStage::LOADING (not serving) until the shard load and WAL replay
    // finishes; Rust must likewise refuse client commands during replay so a concurrent
    // write cannot interleave with replay and regress the WAL anchor (double-apply on the
    // next restart) or expose a stale mid-replay read. The replay thread itself bypasses
    // this gate via replaying_wal().
    #[serde(default)]
    pub recovering: bool,
}

fn default_membership_valid() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GetInfoResponse {
    pub status: Status,
    pub info: Option<ShardInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ObjectManagerStats {
    pub object_count: usize,
    pub block_ref_count: usize,
    pub dirty_object_count: usize,
    pub dirty_bucket_count: usize,
    pub routing_bucket_count: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardStatInfo {
    pub shard_id: ShardId,
    pub loaded: bool,
    pub readonly: bool,
    pub load_version: u64,
    pub table_name: String,
    pub shard_uri: String,
    pub start_routing_bucket: u32,
    pub end_routing_bucket: u32,
    pub total_records: usize,
    pub storage_bytes: u64,
    pub object_manager: ObjectManagerStats,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardCanonicalStorageStats {
    /// The live block-ref count. It is NOT a write counter; `block_writes` is.
    ///
    /// THE PAGE-SPELLED TWIN IS RETIRED. It was a second FIELD carrying this same quantity, not a
    /// second spelling of this one: both were assigned from `object_manager.block_ref_count` five
    /// lines apart in `engine/engine_persistence.rs`, so dropping it loses no number.
    pub block_index_entries: u64,
    pub object_index_entries: u64,
    /// The routing RANGE this shard covers -- the hash modulus, `end - start` -- and NOT a count
    /// of buckets that exist. A default shard covers the whole space, so this reads 4,294,967,295
    /// on an empty one. Read `bucket_index_resident_bytes_floor` below if you want a number that
    /// tracks what is actually resident.
    pub bucket_entries: u64,
    /// A FLOOR on what the bucket index costs in memory: one `BucketNode` per RESIDENT bucket,
    /// and nothing else.
    ///
    /// Published because every other memory number this engine emitted read the CACHE only -- the
    /// maintenance cycle's pressure gate and the `ShardLoad.memory_bytes` the metaserver balances
    /// on were both `cache.memory_bytes`. The bucket index was in neither, and it grows one entry
    /// per stored object, so "zero" was the one answer that is certainly wrong. Both of those now
    /// carry `bucket_index_resident_bytes` below as well; this floor stays node-only.
    ///
    /// A FLOOR, not the total: it counts the node structs and not the heap they point at (the
    /// shared object key, the map nodes). Measured over 96-byte values the true resident cost was
    /// roughly 3.5x this; `what_a_bucket_costs` prints both. Do not gate on it as though it were
    /// the whole figure -- it is published to make a growing index visible, not to size it.
    ///
    /// It also cannot move when a bucket is RELEASED, which is now a state a bucket can be in: a
    /// release frees the per-block entries and keeps the node, and this counts only nodes. The
    /// eviction gate uses `TemporalEngine::bucket_index_resident_bytes` instead, which counts both
    /// -- a gate reading this one would see a release free nothing and fire for ever.
    ///
    /// O(1): a count the stats path already holds, times a compile-time size.
    #[serde(default)]
    pub bucket_index_resident_bytes_floor: u64,
    /// What the resident bucket index costs RIGHT NOW: the nodes the floor above counts, PLUS one
    /// entry per block each bucket holds.
    ///
    /// Two numbers, deliberately, because they answer two different questions and one number
    /// cannot do both:
    ///
    ///  - `bucket_index_resident_bytes_floor` is STABLE under a release. It counts nodes, and a
    ///    release keeps every node, so it is the right thing to watch when you want "how big did
    ///    this index get" to be unaffected by whether maintenance has been through.
    ///  - this one MOVES under a release, because the per-block entries are exactly what a release
    ///    frees. That is what makes it usable as a pressure reading: acting on the pressure
    ///    reduces it, so the gate closes and the loop converges. A gate keyed on the floor would
    ///    see a release free nothing and ask again for ever.
    ///
    /// This is the same quantity `TemporalEngine::bucket_index_resident_bytes` returns and the
    /// same one `apply_storage_eviction` gates on; it is published here so the heartbeat and the
    /// metrics path can read it without taking the shard lock a second time.
    ///
    /// O(resident buckets): `block_index.len()` is O(1) per bucket, so this is one walk of the
    /// bucket map and no walk of the blocks.
    #[serde(default)]
    pub bucket_index_resident_bytes: u64,
    /// How many buckets are actually resident -- `bucket_map.len()`.
    ///
    /// Distinct from `bucket_entries` above, which is the routing RANGE. The metric
    /// `slot_index_entry_count` was published from that range and therefore read
    /// 4,294,967,295 per shard no matter how large the index really was.
    #[serde(default)]
    pub bucket_index_resident_entries: u64,
    pub storage_slab_count: u64,
    pub active_storage_slabs: u64,
    pub sealed_storage_slabs: u64,
    pub stream_slab_count: u64,
    pub storage_slab_total_bytes: u64,
    /// Physical bytes written per LOGICAL byte written, in PARTS PER MILLION (1.0x = 1_000_000).
    ///
    /// THE NAME ON THIS FIELD IS WRONG AND THE VALUE IS KEPT ANYWAY. `bytes_written /
    /// logical_bytes_written` is physical over logical, which is the STORAGE-write ratio. The
    /// logical-write ratio is logical bytes written over LIVE bytes -- a different numerator and a
    /// different denominator, so this is not an approximation of it. Read
    /// `storage_write_amplification_ppm` below, which carries the same value under the name that
    /// describes it, and prefer it in anything new.
    ///
    /// WHY THE WRONG NAME SURVIVES. This struct is `pub`, re-exported from `lib.rs`, and travels
    /// from a data node to the meta server inside `ShardStatInfo`. The field name is a serde key
    /// on that wire, so re-pointing it at a different quantity would leave an older peer's images
    /// decoding into the right shape with the wrong contents -- silently, which is the one failure
    /// mode worth spending a duplicated field to avoid. A `serde(alias)` cannot help here either:
    /// the old spelling and the correct quantity cannot both answer to this key.
    ///
    /// So the value here never changes. A reader that wants the ratio this name PROMISES wants
    /// `lifetime_write_amplification_ppm`, and the note on that field says why it is not spelled
    /// `logical_` anything.
    ///
    /// Zero when nothing logical has been written yet -- the convention the slab descriptor's own
    /// ratio already uses ("or 0 when the slab has no logical bytes"), so a fresh store reports 0
    /// rather than a division or a misleading 1.0.
    ///
    /// WHY IT IS PUBLISHED AT ALL. Amplification was measured in probes and described in prose and
    /// appeared in no report, so nothing watched it between measurements. A figure that is only
    /// ever produced by a probe is a figure nobody sees move.
    #[serde(default)]
    pub logical_write_amplification_ppm: u64,
    /// Physical bytes written per logical byte written, in PARTS PER MILLION -- THE CORRECT NAME
    /// for the quantity `logical_write_amplification_ppm` above has always carried.
    ///
    /// Byte-for-byte the same value as that field, deliberately: this is a renaming with the old
    /// spelling retained, not a second measurement. Below 1_000_000 means the store writes FEWER
    /// physical bytes than the workload handed it, which is what compression does -- a measured
    /// 136_718 ppm (0.137x) on a 2,000-key corpus of 256 B values.
    ///
    /// SO THIS RATIO HAS NO 1.0x FLOOR, and a gate that assumes one will fire on a healthy store.
    /// Its two halves are in different units on purpose: logical bytes are what a caller wrote and
    /// physical bytes are what landed, and the whole point of the ratio is the factor between
    /// them.
    #[serde(default)]
    pub storage_write_amplification_ppm: u64,
    /// Physical bytes written OVER THIS STORE'S LIFETIME per physical byte that is live NOW, in
    /// PARTS PER MILLION -- how many times over the store has written the data it is holding.
    ///
    /// `bytes_written` over the index's own live tally -- NOT over the slab summary's
    /// `live_physical_bytes`, which is slab-granular and cannot fall under rewrite. See the
    /// denominator note below; it is the whole reason this field is computable at all. Zero when
    /// the tally is not ready. Costs O(slabs), not O(objects), and no write-path accounting.
    ///
    /// WHAT IT IS FOR: rewrite pressure. A corpus written once reads 1_000_000 ppm however well it
    /// compresses; writing every key a second time reads 2_000_000. That is the question
    /// "amplification" is asked to answer, and neither write field above answers it --
    /// `storage_write_amplification_ppm` divides out by the compression factor, and
    /// `space_amplification_ppm` below has a numerator that is bytes RESIDENT rather than bytes
    /// written, so it cannot see a rewrite that reclaimed as it went.
    ///
    /// # THE DENOMINATOR IS BLOCK-GRANULAR, AND THE OBVIOUS ONE DOES NOT WORK
    ///
    /// `summarize_slabs` adds a slab's WHOLE `physical_bytes` to `live_physical_bytes` for every
    /// Active or Sealed slab, so "live" there means "in a slab not awaiting destruction". A slab
    /// counts fully live however many of its blocks are dead. That makes it track `bytes_written`
    /// to the byte under rewrite, and any ratio over it is PINNED AT 1.0x: measured at 2,000 keys
    /// overwritten five times, `bytes_written` and `live_physical_bytes` both read 2,680,000 B at
    /// every round while four fifths of those bytes were dead.
    ///
    /// `bucket_index.block_slab_live` sums `BlockAddress::length` over the blocks the INDEX still
    /// points at, and a block leaves the tally when its index entry does, so an overwrite retires
    /// the block it displaced. On that same corpus it holds at 536,000 B -- the live set's true
    /// size -- across all five rounds, and this ratio moves 1.000x -> 5.000x as it should.
    ///
    /// `the_live_denominator_must_fall_when_a_key_is_overwritten` holds both denominators side by
    /// side and fails if this field is ever re-pointed at the slab-granular one.
    ///
    /// # THIS RATIO HAS NO CEILING AND MUST NOT CARRY A FIXED ALERT THRESHOLD
    ///
    /// THE NUMERATOR IS A LIFETIME ACCUMULATOR AND THE DENOMINATOR IS A CURRENT READING. Nothing
    /// resets `bytes_written`: the only assignments to zero in the crate are local accumulators in
    /// `block_store/block_store_append.rs`, and no compaction, reclamation or dump path touches the counter. So
    /// on a store whose live set is roughly flat, this figure RISES WITHOUT LIMIT as a function of
    /// uptime, and a gate set at any multiple of 1.0x will eventually fire on a healthy store that
    /// has simply been up a long time. `lifetime_` is in the name for that reason.
    ///
    /// To make it gateable the numerator would have to be WINDOWED -- reset where the live set is
    /// rewritten wholesale, so the ratio means "written since the last compaction per byte live".
    /// That is a change to the write path's accounting, not a change to this arithmetic, and it is
    /// not made here. Read this field as a cumulative history, and compare it against ITSELF over
    /// time rather than against a constant.
    ///
    /// WHY IT IS NOT CALLED `logical_write_amplification_ppm`, which is the spelling the ratio
    /// logical-bytes-written over live-bytes would carry. That ratio needs both halves in the same
    /// unit to mean anything, and the live half we can produce today is COMPRESSED: an object
    /// record carries `address.length()`, the stored length, and no uncompressed size. Dividing
    /// uncompressed bytes written by compressed bytes live multiplies the real figure by the
    /// compression factor -- it reads 7.314x on a write-once corpus that has no write amplification
    /// at all, where this field reads 1.000x. Matching the units the other way, by adding an
    /// uncompressed size to the record, costs 4-8 B per object against a record the footprint
    /// campaign cut to 16, so it is a decision with a price rather than an oversight. Both halves
    /// here are stored bytes, so the compression factor cancels instead of dividing in.
    #[serde(default)]
    pub lifetime_write_amplification_ppm: u64,
    /// Physical bytes written SINCE THE LAST COMPACTION per physical byte that is live now, in
    /// PARTS PER MILLION -- the same ratio as `lifetime_write_amplification_ppm` over a window
    /// that closes whenever the live set is consolidated.
    ///
    /// `bytes_written_since_compaction / live_block_bytes`, both published beside it so the ratio
    /// is re-derivable. Zero when nothing is live.
    ///
    /// # THIS IS THE ONE OF THE TWO THAT CAN CARRY A THRESHOLD
    ///
    /// `lifetime_write_amplification_ppm` has a lifetime numerator and a current denominator, so on
    /// a store whose live set is flat it rises without limit as a function of uptime. A gate on it
    /// fires on a healthy store that has merely been up a long time, and its own note says so. This
    /// field is the same arithmetic with the history dropped at each consolidation, which is what
    /// makes a fixed trigger meaningful: it answers "how much has been written since the store last
    /// tidied itself, per byte it is holding", and a compaction brings it back down.
    ///
    /// # AND IT IS WHY COMPACTION AND WRITE AMPLIFICATION STOP FIGHTING
    ///
    /// Compaction is itself a writer. Measured on a three-slab store, one round wrote 3,697,200 B
    /// to make 1,232,400 B reclaimable. Charged against a lifetime numerator those bytes are pure
    /// amplification, so the operation that LOWERS space amplification RAISES the write figure and
    /// the two readings pull in opposite directions. Opening a window at the consolidation is what
    /// resolves that: the rewrite's cost is the last thing in the old window rather than the first
    /// thing in the new one.
    ///
    /// # WHAT IT DOES NOT PROMISE
    ///
    /// A BUDGETED OR DRAINED COMPACTION OPENS A WINDOW HAVING CONSOLIDATED ONLY PART OF THE STORE,
    /// so this reads optimistically after one. The compaction report carries
    /// `blocks_left_by_budget` and `blocks_left_off_drain_set` for exactly that question. And
    /// before the first compaction the window is the whole lifetime, so this equals
    /// `lifetime_write_amplification_ppm` -- which is correct rather than a special case.
    #[serde(default)]
    pub write_amplification_since_compaction_ppm: u64,
    /// Physical bytes written since the last compaction consolidated the live set.
    ///
    /// The numerator of `write_amplification_since_compaction_ppm`, published so that ratio is
    /// re-derivable from terms rather than trusted. Equal to `bytes_written` until the first
    /// compaction.
    #[serde(default)]
    pub bytes_written_since_compaction: u64,
    /// UNCOMPRESSED bytes written per uncompressed byte that is live, in PARTS PER MILLION -- how
    /// many times over the workload has written the data it is keeping, in the units the caller
    /// handed us rather than the units the codec produced.
    ///
    /// `logical_bytes_written / live_user_bytes`, both published beside it. Zero when nothing
    /// covered is live.
    ///
    /// # WHY THIS IS NOT A SPELLING OF `storage_write_amplification_ppm`
    ///
    /// That one is physical-over-logical and measures the CODEC: it reads 0.137x because values
    /// compress. This is user-over-user and measures REWRITE, so compression cancels out of it
    /// entirely. They move independently, and a store can have an excellent codec figure while
    /// rewriting its live set many times over.
    ///
    /// # ITS DENOMINATOR IS APPROXIMATE, AND BY A STATED AMOUNT
    ///
    /// No record holds an exact uncompressed size -- `page_size` is assigned from
    /// `address.length()` and is the STORED length. Each object instead carries a ONE-BYTE SIZE
    /// CLASS, which fits in the tail slack `ObjectRecord` had already pinned and therefore costs no
    /// width at all. The class is a four-bit exponent and four-bit mantissa, so it is within about
    /// 3% per object and measured at 1.5% over a corpus of lengths chosen to fall between classes.
    /// An exact `u32` would have taken the record from 16 bytes to 24.
    ///
    /// The alternative that needs no field -- dividing the stored tally by the store-wide
    /// compression ratio -- was measured at **67.6% out**, because it assumes the live set
    /// compresses like the history. It reported 1.013x for a live set written 1.698x over. See
    /// `what_a_live_user_bytes_denominator_would_cost`.
    ///
    /// # AND IT IS ONLY AS COMPLETE AS `live_objects_with_logical_size`
    ///
    /// Classes are installed by the string write path. An object written by another path, or
    /// decoded from an image predating the field, carries none and contributes nothing to either
    /// term. READ THE COVERAGE COUNT BEFORE THIS RATIO: a partial denominator makes this figure
    /// too HIGH, and nothing in the ppm value says so. The totals are also `serde(skip)`, so after
    /// a reload they are 0 until writes repopulate them -- the classes survive on the records, but
    /// nothing re-sums them on the load path.
    #[serde(default)]
    pub user_write_amplification_ppm: u64,
    /// Uncompressed bytes of the live objects that carry a size class.
    ///
    /// The denominator of `user_write_amplification_ppm`, published so the ratio is re-derivable
    /// rather than trusted.
    #[serde(default)]
    pub live_user_bytes: u64,
    /// How many live objects contributed to `live_user_bytes`.
    ///
    /// Coverage. Compare it against the live object count: equal means the figure above describes
    /// the whole live set, and anything less means it describes a subset and reads high.
    #[serde(default)]
    pub live_objects_with_logical_size: u64,

    /// PARTS PER MILLION -- amplification counted in ITEMS: durable item records over live
    /// objects.
    ///
    /// WHY A SECOND SPACE FIGURE, AND WHY IT IS COUNTED RATHER THAN WEIGHED.
    /// `space_amplification_ppm` below divides bytes by bytes and CANNOT LEAVE 1.000x: its
    /// denominator is slab-granular and blind at both ends, so a store at a true 5.0x
    /// publishes as 1.000x. Repairing that denominator is a separate change. This asks the
    /// same question of quantities that cannot be blind -- a count does not round to a slab --
    /// so it answers with a figure that moves.
    ///
    /// THE NUMERATOR RISES ON EVERY WRITE, an overwrite included, because the superseded
    /// record stays in the durable form until a dump rewrites the live set. A dump sets the
    /// numerator to the live count, so this returns to exactly 1.0 and a fixed bound on it is
    /// a TRIGGER rather than a number that climbs with uptime.
    ///
    /// AS COMPLETE AS `live_objects_with_logical_size`, which is its denominator, so the same
    /// coverage caveat applies: a partial count makes this read HIGH, never low.
    pub item_space_amplification_ppm: u64,
    /// Physical bytes the store occupies per physical byte that is live, in PARTS PER MILLION.
    ///
    /// `total_known_physical_bytes / live_physical_bytes` from the slab summary. What pushes it
    /// above 1_000_000 is reclaimable space a compaction has not taken yet, which is the thing this
    /// ratio exists to make visible. Zero when nothing is live.
    ///
    /// NOT THE SAME QUANTITY AS THE SLAB UTILISATION ALREADY ON A DESCRIPTOR, which is per slab and
    /// expressed in basis points; this is the whole store in ppm.
    ///
    /// # ITS DENOMINATOR IS SLAB-GRANULAR, SO IT CANNOT SEE A DEAD BLOCK INSIDE A LIVE SLAB
    ///
    /// This ratio computes what its name says, and its VALUE is nonetheless pinned near 1.0x for
    /// the ordinary shape of space amplification. `live_physical_bytes` counts an Active or Sealed
    /// slab's whole `physical_bytes`, so the figure can only move once an ENTIRE slab reaches
    /// delayed-destroy. Measured at 2,000 keys overwritten five times: 1.000x at every round, with
    /// `reclaimable_physical_bytes` never leaving zero, where the block-granular figure is 5.0x.
    ///
    /// IT CAN MOVE, BUT ONLY AFTER A COMPACTION, NOT AFTER THE REWRITE THAT CAUSED THE WASTE. The
    /// one state that shifts it is a whole slab reaching `DelayedDestroy`, and only the compaction
    /// phase produces that -- so the figure lags the condition it describes by however long it
    /// takes a collector to quarantine a slab, and then by `DELAYED_DESTROY_MIN_AGE_MS` before the
    /// space is actually returned.
    ///
    /// SO DO NOT PUT AN ALERT ON THIS EXPECTING IT TO CATCH RECLAIMABLE SPACE. It reports slab
    /// states, not how much of the data is dead. The block-granular quantity is
    /// `bucket_index.block_slab_live`, which `lifetime_write_amplification_ppm` above uses; moving
    /// THIS field onto it would change a published value that consumers already read, so it is
    /// recorded here rather than done silently.
    #[serde(default)]
    pub space_amplification_ppm: u64,
    /// Bytes still on disk per stored byte the INDEX still points at, in PARTS PER MILLION.
    ///
    /// `non_purged_physical_bytes / live_block_bytes`. This is the figure
    /// [`Self::space_amplification_ppm`] above cannot produce, published beside it rather than
    /// replacing it: both of that field's halves are blind to reclamation, and re-pointing a serde
    /// key that travels to the meta server would decode into the right shape with the wrong
    /// contents on an older peer.
    ///
    /// # BOTH HALVES MOVE IN THE DIRECTION THE RATIO CLAIMS TO MEASURE
    ///
    /// The numerator drops when a purge deletes a slab's files, because it excludes purged slabs.
    /// The denominator drops when an overwrite retires the block its index entry pointed at,
    /// because it is the index's own per-slab tally rather than a slab-file size. Measured over
    /// four rewrites of every key: **1.000x -> 5.000x**, where the pinned field held 1.000x at
    /// every round. See `a_space_ratio_whose_numerator_falls`.
    ///
    /// # ITS FLOOR IS EXACTLY 1.0x, AND BOTH TERMS ARE STORED BYTES
    ///
    /// AN EARLIER VERSION OF THIS NOTE SAID THE FLOOR WAS ABOVE 1.0x, on the reasoning that the
    /// numerator is file bytes and the denominator block payload bytes, so framing would sit in one
    /// half only. **The arms that measure it say otherwise**, and they said so in output that was
    /// already in front of the claim: `a_space_ratio_whose_numerator_falls` reports `after 1
    /// write(s) 268000 268000 1.000x`, and `the_live_and_stale_shares_are_a_partition` reports a
    /// stale share of exactly 0.00% on the same store.
    ///
    /// The terms agree because [`Self::live_block_bytes`] sums `BlockAddress::length` -- what was
    /// STORED, after compression and including the block envelope -- and
    /// `total_known_physical_bytes` is the file size of those same bytes. Both sides are stored
    /// bytes, so this ratio is unit-matched and reads exactly 1.000x on a store with nothing dead
    /// in it.
    ///
    /// FRAMING IS REAL BUT BELONGS TO A DIFFERENT DENOMINATOR: 536,000 B on disk for 512,000 B of
    /// USER bytes, 1.047x, which appears when stored bytes are divided by PRE-COMPRESSION bytes.
    /// That is the mixed-unit division these fields exist to avoid, and it does not arise between
    /// two stored-byte terms.
    ///
    /// Zero when the live tally has not been derived yet, which is the same condition under which
    /// [`Self::lifetime_write_amplification_ppm`] reports 0 ppm, so the two agree about when they
    /// are unavailable instead of one of them reading as a real figure.
    #[serde(default)]
    pub block_space_amplification_ppm: u64,
    /// # THE RECORDED-STALENESS GROUP, AND WHY IT IS NOT THE FIELD ABOVE
    ///
    /// Everything from here to `recorded_space_amplification_ppm` comes from a record the write
    /// path keeps: when an overwrite, a delete or an expiry sweep displaces a block's index entry,
    /// the byte range it retired is appended to a per-slab list in the same call that discharges
    /// the live tally. So these figures move at the moment the waste is created, where
    /// `space_amplification_ppm` above cannot move until a whole slab reaches delayed-destroy and
    /// `storage_slab_stale_bytes` below cannot move until a storage-manager cycle has published the
    /// union tally.
    ///
    /// # TWO FIGURES CAN SEE A DEAD BLOCK INSIDE A LIVE SLAB, AND THEY ARE NOT THE SAME FIGURE
    ///
    /// `space_amplification_ppm` is deliberately left where it is: re-pointing its denominator
    /// would change a serde key consumers already read. What sits beside it is TWO alternatives,
    /// and which one to reach for depends on what the reader can tolerate:
    ///
    /// | | numerator / denominator | moves on | survives a reload |
    /// |---|---|---|---|
    /// | [`Self::block_space_amplification_ppm`] | non-purged file bytes / live tally | a purge, and an overwrite | **yes** |
    /// | [`Self::recorded_space_amplification_ppm`] | (live + pending discard) / live | the **overwrite itself** | **no** |
    ///
    /// They agree in the steady state and diverge after a restart, so each is the other's
    /// cross-check. Reach for the first when the figure must be trustworthy across a restart;
    /// reach for this group when the question is what was retired and BY WHAT -- an overwrite
    /// against a delete or a sweep -- which the first cannot answer at all.
    ///
    /// # THEY COVER A WINDOW, AND THE WINDOW OPENS WHERE THE INDEX WAS LAST BUILT
    ///
    /// The record is DERIVED STATE, held beside the live tally and not persisted. The live tally is
    /// rederivable because a walk of the index defines it; the retired set is not, because the
    /// index knows only what it still points at and a displaced extent is exactly what it stopped
    /// holding. So after a restart, a manifest install or a compaction round these read ZERO
    /// however much garbage the store is carrying, and climb again as it is created.
    ///
    /// WHAT THAT COSTS A READER: these UNDERSTATE and never overstate. Do not read a zero as "no
    /// garbage" -- read it as "none recorded since the index was built", and fall back to
    /// `slab_live_fractions()`, whose `logical_bytes - live_bytes` per slab is reload-independent
    /// and is what GC candidate selection already reads. Nothing the collector does depends on
    /// these fields; what depends on them is being able to report the figure without waiting for a
    /// cycle.
    ///
    /// WHAT PERSISTING WOULD COST, priced rather than left open: the retired set would have to ride
    /// the stored index, which is a `SHARD_INDEX_FORMAT_VERSION` bump and a sweep of every module
    /// naming it -- including two tripwires that pin the literal. That buys a figure that survives
    /// a restart, against a per-shard structure bounded at 512 slabs x 64 ranges. It is a decision
    /// with a price and a format cost, so it is recorded here rather than taken on the way past.
    ///
    /// Every byte figure below sums `ElementEntry::length` -- the same stored-byte unit the live
    /// tally is in. None of them is a file size, and none is derived from
    /// `storage_slab_total_bytes`, which accumulates before the slab-state match and therefore does
    /// not fall when a purge frees space.
    ///
    /// Total bytes recorded as retired over the window: still pending, plus already discarded.
    #[serde(default)]
    pub stale_bytes_recorded: u64,
    /// Of those, the bytes still waiting on the collector. The term added to live bytes to get the
    /// space figure below, and the quantity `storage_slab_stale_bytes` reports as zero until a
    /// cycle publishes.
    #[serde(default)]
    pub pending_discard_bytes: u64,
    /// How much of what was retired is still pending, in parts per million. Falls as the collector
    /// catches up; 1_000_000 means nothing retired has been collected yet.
    #[serde(default)]
    pub discard_backlog_ppm: u64,
    /// Pending bytes on slabs the index points at NO live block of -- wholly dead slabs, which the
    /// collector can drop whole without relocating anything.
    #[serde(default)]
    pub discard_candidate_bytes: u64,
    #[serde(default)]
    pub discard_candidate_slabs: u64,
    /// Retired ranges held, after adjacent ranges of the same cause were merged. Merging happens
    /// where the range is recorded, so this is also the pending range count.
    #[serde(default)]
    pub merged_discard_range_count: u64,
    /// Held ranges shorter than the smallest discard that can return space to the filesystem. A
    /// hole that small is recoverable only by relocating what is around it.
    #[serde(default)]
    pub fragmented_range_count: u64,
    /// The fragmented bytes on slabs that are still partly live: the slab cannot be dropped whole
    /// and the holes cannot be punched, so only a compaction recovers them.
    #[serde(default)]
    pub compaction_candidate_bytes: u64,
    #[serde(default)]
    pub compaction_candidate_slabs: u64,
    /// `compaction_candidate_slabs > 0`.
    ///
    /// NOT AN ALERT AND NOT A GATE, for the same reason `space_amplification_ppm` is not: it
    /// reports a CONDITION rather than a threshold being crossed, and on a store that overwrites
    /// anything it goes true early and stays true. What it is for is deciding whether a compaction
    /// round has anything to do -- it is false exactly when every pending byte sits on a slab the
    /// collector could drop whole, and then a compaction is wasted work.
    #[serde(default)]
    pub compaction_recommended: bool,
    /// Of the retired bytes, the ones an OVERWRITE retired rather than a delete or an expiry sweep.
    ///
    /// The split is the point: the same pending total means opposite things depending on which it
    /// is. Overwrite bytes are rewrite pressure against a live set that did not shrink, and say a
    /// compaction would pay for itself; delete and sweep bytes are a live set that got smaller, and
    /// say the space will come back on its own as slabs die.
    #[serde(default)]
    pub stale_bytes_by_overwrite: u64,
    /// SPACE AMPLIFICATION THAT CAN SEE A DEAD BLOCK INSIDE A LIVE SLAB, in parts per million.
    ///
    /// `(live bytes + pending discard bytes) / live bytes`, both halves block-granular and both in
    /// stored bytes, so the compression factor cancels instead of dividing in. It moves on the
    /// overwrite rather than on the collector: 1_000_000 on a write-once corpus, 2_000_000 once
    /// every key has been written twice and nothing has been collected.
    ///
    /// # IT IS STORED-BYTES OVER STORED-BYTES, NOT BYTES-ON-DISK OVER BYTES-LIVE
    ///
    /// SAID OUTRIGHT BECAUSE THE NAME PROMISES THE OTHER ONE. "Space amplification" is ordinarily
    /// physical over live -- bytes occupying the device per byte of live data -- and this is not
    /// that. Both halves here sum `ElementEntry::length`: what the store is LOGICALLY holding per
    /// byte that is live. So it EXCLUDES block envelopes, record framing, a slab's own header, and
    /// any whole-file overhead, and a reader who assumes the physical quantity will under-read it
    /// by exactly those. The physical-numerator fields are `space_amplification_ppm` and
    /// [`Self::block_space_amplification_ppm`] -- measured equal to the stored-byte sum on a store
    /// with nothing dead in it, so the distinction costs nothing there and grows with framing.
    ///
    /// WHY THE LOGICAL RATIO IS THE ONE WORTH PUBLISHING HERE, rather than an approximation of the
    /// physical one. A slab's `physical_bytes` is a file size, and dividing it by a sum of block
    /// lengths puts a different unit on each side; the ratio would then report the framing and
    /// compression factors multiplied by whatever it claimed to measure, which is the defect that
    /// made two payload figures in this area read 7.314x and 15.229x on a corpus with no
    /// amplification at all. And `storage_slab_total_bytes` is accumulated for every slab the store
    /// knows, BEFORE the slab-state match -- including purged ones whose files are deleted -- so a
    /// numerator built on it does not fall when space is genuinely reclaimed. Measured: a purge
    /// freed 1,232,400 B, `storage_slab_stale_bytes` fell to 0, and that figure did not move.
    ///
    /// A NUMERATOR THAT FALLS IS NOW PUBLISHED, as
    /// [`Self::block_space_amplification_ppm`] -- it excludes purged slabs, so a purge moves it.
    /// What is still absent is the other half: a per-slab live PHYSICAL figure, which would make a
    /// genuinely physical-over-physical ratio possible. That is a change to what the slab manifest
    /// RECORDS rather than to any arithmetic here, and it is still unpaid.
    ///
    /// Zero when the live tally has not been derived, which is the same convention
    /// `lifetime_write_amplification_ppm` uses: a provisional zero denominator must not be divided
    /// by, and reporting 0 ppm is how this group says "not established" rather than "1.0x".
    #[serde(default)]
    pub recorded_space_amplification_ppm: u64,
    /// Of the retired bytes, the ones already gone from the record: their slab was discarded or
    /// their detail pruned.
    ///
    /// THE OTHER HALF OF A PARTITION, and the reason it is published. With
    /// [`Self::pending_discard_bytes`] it accounts for every recorded byte:
    ///
    /// ```text
    /// pending_discard_bytes + stale_bytes_discarded == stale_bytes_recorded
    /// ```
    ///
    /// That identity holds inside the engine and could not be checked from this status, because
    /// this term was missing from it. A consumer who cannot re-derive a figure cannot tell a real
    /// change from an accounting change.
    #[serde(default)]
    pub stale_bytes_discarded: u64,
    /// Index entries behind [`Self::pending_discard_bytes`] -- the count beside the bytes.
    ///
    /// Bytes alone cannot say whether a pending total is a few large blocks or many small ones, and
    /// that is the difference between a discard returning space and a compaction being required.
    #[serde(default)]
    pub pending_discard_block_refs: u64,
    /// Retired ranges on slabs that are still partly live: the count beside
    /// [`Self::compaction_candidate_bytes`].
    ///
    /// Computed by the record all along and simply not carried here until now. The bytes say how
    /// much a compaction would recover; this says across how many holes, which is what decides
    /// whether recovering them is one relocation or many.
    #[serde(default)]
    pub compaction_candidate_range_count: u64,
    /// The single BEST compaction candidate: recoverable bytes, and that as a share of its slab.
    ///
    /// # WHY AN AGGREGATE BACKLOG IS NOT ENOUGH TO DECIDE A COMPACTION
    ///
    /// [`Self::compaction_candidate_bytes`] says how much is recoverable and
    /// [`Self::compaction_candidate_slabs`] over how many slabs, but neither says whether
    /// compacting is WORTH it -- that depends on concentration. 600 KB spread over thirty slabs at
    /// 2% each returns almost nothing per relocation; the same 600 KB on one slab at 60% returns
    /// most of it. **Both report identical totals.** This is the figure a minimum-ratio gate reads.
    ///
    /// The ratio is `recoverable / (live bytes + pending dead bytes)` on the best slab, so it reads
    /// as "how much of that slab comes back if it is compacted". Dividing by the dead bytes alone
    /// would report 1.0x for every candidate and rank nothing.
    ///
    /// # A MAXIMUM, SO IT IS AT LEAST THE AVERAGE
    ///
    /// Being a max over the same population the aggregates cover, this ratio can never be below the
    /// aggregate's own share, and these bytes can never exceed
    /// [`Self::compaction_candidate_bytes`]. `the_best_candidate_is_at_least_the_average` holds both,
    /// which is what catches a maximum taken over the wrong set.
    ///
    /// Zero when there is no compaction candidate, the same convention the rest of this group uses
    /// for "not established".
    #[serde(default)]
    pub best_compaction_candidate_bytes: u64,
    #[serde(default)]
    pub best_compaction_candidate_ratio_ppm: u64,
    /// Ranges the per-slab cap refused. **Non-zero means the WHERE is incomplete; the bytes are
    /// not.**
    ///
    /// PUBLISHED BECAUSE IT IS A CORRECTNESS CAVEAT ON THE FIELDS AROUND IT, not a detail. The
    /// record holds a bounded number of ranges per slab; past that it keeps counting bytes but
    /// stops recording where they are. So every byte total here stays exact while
    /// [`Self::compaction_candidate_bytes`], [`Self::fragmented_range_count`] and
    /// [`Self::compaction_candidate_range_count`] -- all of which are statements about WHERE --
    /// become lower bounds.
    ///
    /// A reader who sees zero here can trust the placement figures completely. A reader who sees
    /// non-zero knows the placement is partial, and a reader who cannot see the field at all has no
    /// way to tell those apart, which is why leaving it unpublished was the wrong default.
    #[serde(default)]
    pub dropped_discard_range_count: u64,
    /// Slabs this record is holding retired ranges for, and slabs whose detail it has pruned.
    ///
    /// The record's own extent. `pruned` is why [`Self::stale_bytes_discarded`] can rise without a
    /// collector running: pruning moves a slab's bytes out of the pending half and into the
    /// discarded one, which keeps the partition exact while losing the placement detail.
    #[serde(default)]
    pub stale_slabs_tracked: u64,
    #[serde(default)]
    pub stale_slabs_pruned: u64,
    /// The other two causes, completing a three-way partition with
    /// [`Self::stale_bytes_by_overwrite`]:
    ///
    /// ```text
    /// by_overwrite + by_removal + by_sweep == stale_bytes_recorded
    /// ```
    ///
    /// WHY ALL THREE RATHER THAN ONE AND A REMAINDER. The note on `stale_bytes_by_overwrite` says
    /// the split is the point -- overwrite bytes are rewrite pressure against a live set that did
    /// not shrink and say a compaction would pay for itself, while the other two are a live set
    /// that got smaller and say the space returns on its own as slabs die. With only the overwrite
    /// term published a consumer can subtract to get "the other two" but cannot separate a DELETE
    /// from an EXPIRY SWEEP, and those have different operational meanings: one is a client
    /// removing data, the other is a policy doing it on a schedule.
    ///
    /// `by_removal` is a delete or a block ref removed by name; `by_sweep` is a predicate pass --
    /// an expiry, a tombstone sweep, a retain.
    #[serde(default)]
    pub stale_bytes_by_removal: u64,
    #[serde(default)]
    pub stale_bytes_by_sweep: u64,
    pub storage_slab_used_bytes: u64,
    pub storage_slab_stale_bytes: u64,
    /// How many times the block store was CALLED to read, summed over the shard's lifetime.
    ///
    /// One per call, not one per byte and not one per block: a four-megabyte object read cold
    /// counts one, the same as a five-hundred-byte one, and a read served from the memory or
    /// disk cache counts none because it never reaches the store. Incremented at three sites
    /// in `block_store/block_store_read.rs` -- `read`, `read_range`, `read_logical_range`.
    ///
    /// THE PAGE-SPELLED TWIN IS RETIRED, AND WHAT MADE THAT SAFE IS WORTH KEEPING. It published
    /// this same number under the other word: both fields were assigned from `block_store.reads`
    /// four lines apart. A committed fixture once recorded `page_reads: 4` beside
    /// `block_reads: 2`, which reads as two measurements and would make a rename halve a real
    /// number -- no code path could produce it, and the ratio was asserted to be one over nine
    /// shaped workloads before the twin was dropped. That measurement is why dropping it is a
    /// rename and not the loss of a number.
    pub block_reads: u64,
    /// How many times the block store was CALLED to append, summed over the shard's lifetime.
    /// Two increment sites, both in `block_store/block_store_append.rs`. Its page-spelled twin is
    /// retired on the same terms as `block_reads` above.
    pub block_writes: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    /// User bytes offered to the store, cumulative: the DENOMINATOR of
    /// [`Self::storage_write_amplification_ppm`].
    ///
    /// PUBLISHED SO THE RATIO CAN BE CHECKED. That ratio is `bytes_written /
    /// logical_bytes_written`, and until now only the numerator was a field -- this quantity
    /// appeared in this file exactly once, inside a doc comment. A consumer reading 136718 ppm
    /// could neither re-derive it nor tell a compression change from an accounting change.
    ///
    /// It is counted before compression, which is what makes it the right denominator for that
    /// ratio and the WRONG one for anything measuring bytes on disk. A block's length is what was
    /// stored, after compression; dividing one by the other yields the compression factor
    /// multiplied by whatever the ratio claimed to measure, which is how a payload write figure
    /// came to read 7.314x where the rewrite pressure was 1.0x.
    #[serde(default)]
    pub logical_bytes_written: u64,
    /// Stored bytes the index still points at: the DENOMINATOR of
    /// [`Self::lifetime_write_amplification_ppm`].
    ///
    /// From the maintained per-slab tally, which retires a block when its index entry is replaced,
    /// so an overwrite decrements it. Zero when that tally has not been derived yet -- the same
    /// condition under which the ratio over it reports 0 ppm, so the two agree about when they are
    /// unavailable rather than one of them reading as a real figure.
    ///
    /// NOT THE SAME AS [`Self::storage_slab_used_bytes`], which is slab-granular: that counts a
    /// live slab's whole file however many of its blocks are dead, and therefore tracks bytes
    /// written rather than bytes live. Both are published because they answer different questions
    /// and neither derives the other.
    #[serde(default)]
    pub live_block_bytes: u64,
    /// Slab-file bytes that have NOT been purged: the NUMERATOR of
    /// [`Self::block_space_amplification_ppm`].
    ///
    /// `total_known_physical_bytes - purged_physical_bytes`. Published for the same reason the two
    /// denominators above it are: a consumer reading a ppm figure it cannot re-derive from
    /// published counters cannot tell a real change from an accounting change.
    ///
    /// NOT THE SAME AS [`Self::storage_slab_total_bytes`], which is `total_known_physical_bytes`
    /// and keeps counting a purged slab whose files are gone. The difference between the two is
    /// exactly the space a purge has already returned.
    #[serde(default)]
    pub non_purged_physical_bytes: u64,
    /// The LIVE share of the stored image, in PARTS PER MILLION.
    ///
    /// `live_block_bytes / non_purged_physical_bytes`. This and
    /// [`Self::stale_bytes_ppm`] are a PARTITION of the bytes on disk, not two independent ratios:
    /// they are computed over the same whole and **sum to 1,000,000** within integer floor
    /// rounding.
    ///
    /// # WHY A PARTITION AND NOT A FIFTH AMPLIFICATION RATIO
    ///
    /// An amplification ratio divides one quantity by another and nothing constrains the answer, so
    /// a term that measures the wrong thing is invisible in the published figure. A partition
    /// constrains itself. Every one of this struct's four amplification ratios could carry a wrong
    /// numerator without any identity over the set failing -- one of them did, for as long as it
    /// did -- and these two cannot.
    ///
    /// Zero when the live tally has not been derived yet, on the same terms as
    /// [`Self::live_block_bytes`].
    #[serde(default)]
    pub live_bytes_ppm: u64,
    /// The STALE share of the stored image, in PARTS PER MILLION.
    ///
    /// `(non_purged_physical_bytes - live_block_bytes) / non_purged_physical_bytes`. Bytes still on
    /// disk that the index no longer points at: the space a compaction could return.
    ///
    /// DERIVED FROM THE TWO PUBLISHED TERMS RATHER THAN COUNTED SEPARATELY, deliberately. A byte on
    /// disk the index does not point at is dead, and deriving it this way means the partition cannot
    /// disagree with the terms it is built from. The separately counted figure already exists as
    /// [`Self::storage_slab_stale_bytes`] and reads zero for the ordinary shape of waste, because it
    /// only moves once an ENTIRE slab is quarantined -- so the two answer different questions and
    /// neither derives the other.
    ///
    /// # THE FLOOR IS EXACTLY ZERO, BECAUSE BOTH TERMS ARE STORED BYTES
    ///
    /// On a store with nothing dead in it this reads **0 ppm** and the live share reads 1,000,000:
    /// [`Self::live_block_bytes`] sums `BlockAddress::length`, which is what was stored, and the
    /// whole is the file size of those same bytes. Measured at exactly 0.00% stale on a freshly
    /// written corpus by `the_live_and_stale_shares_are_a_partition`, which pins the equality.
    ///
    /// So a non-zero reading here is dead data and nothing else -- no framing term to subtract
    /// first, which is what makes this the best-conditioned figure in the set.
    #[serde(default)]
    pub stale_bytes_ppm: u64,
    pub append_watermark: u64,
    pub compaction_watermark: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardStats {
    pub shard_id: ShardId,
    pub loaded: bool,
    pub readonly: bool,
    pub load_version: u64,
    pub total_records: usize,
    pub string_records: usize,
    pub hash_records: usize,
    pub set_records: usize,
    pub feature_records: usize,
    pub sequence_records: usize,
    pub control_state_records: usize,
    pub storage_bytes: u64,
    pub object_manager: ObjectManagerStats,
    pub shard_stat_info: ShardStatInfo,
    #[serde(default)]
    pub storage: ShardCanonicalStorageStats,
    pub cache: CacheStats,
    #[serde(default)]
    pub block_store_compat: BlockStoreStats,
    #[serde(default)]
    pub block_store_slabs_compat: BlockStoreSlabSummary,
    pub block_store: BlockStoreStats,
    #[serde(default)]
    pub block_store_slabs: BlockStoreSlabSummary,
    pub write_ahead_log: WriteAheadLogStats,
}

impl ShardStats {
    /// What this shard costs in memory, as reported to the metaserver in `ShardLoad.memory_bytes`.
    ///
    /// Cache bytes PLUS resident bucket-index bytes. It was cache bytes alone, and the metaserver
    /// balances placement on the sum of this across a datanode's shards -- so a shard whose index
    /// is large and whose cache is small read as holding almost no memory. That is not an exotic
    /// shape: it is every cold shard with a big corpus, and it is exactly the shard that most
    /// wants to be moved or asked to evict. The balancer instead read it as unloaded.
    ///
    /// The index term is `bucket_index_resident_bytes`, the MOVING figure, and not
    /// `bucket_index_resident_bytes_floor`, the node-only one. A release frees the per-block
    /// entries and keeps the nodes, so the moving figure falls when maintenance relieves the
    /// shard and the next heartbeat reports the relief; the floor would be a load report that can
    /// only ever rise.
    ///
    /// A method rather than an expression at the heartbeat, so the guard on this arithmetic
    /// covers the code the server runs instead of a copy of it.
    pub fn load_memory_bytes(&self) -> u64 {
        (self.cache.memory_bytes as u64).saturating_add(self.storage.bucket_index_resident_bytes)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GetStatsResponse {
    pub status: Status,
    pub stats: Option<ShardStats>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CheckedExecuteRequest {
    pub shard_id: ShardId,
    pub load_version: u64,
    pub command: Command,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CheckedExecuteResponse {
    pub status: Status,
    pub response: ExecuteResponse,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CheckedBatchExecuteRequest {
    pub shard_id: ShardId,
    pub load_version: u64,
    pub commands: Vec<Command>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CheckedBatchExecuteResponse {
    pub status: Status,
    pub response: BatchExecuteResponse,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StreamKind {
    Index,
    IndexLog,
    Wal,
    Block,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StreamReadRequest {
    pub shard_id: ShardId,
    pub stream_kind: StreamKind,
    #[serde(rename = "block_segment_id")]
    pub block_slab_id: u64,
    pub offset: u64,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StreamReadResponse {
    pub status: Status,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScanStreamRequest {
    pub shard_id: ShardId,
    pub stream_kind: StreamKind,
    #[serde(rename = "block_segment_id")]
    pub block_slab_id: u64,
    pub start_offset: u64,
    pub end_offset: u64,
    pub max_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StreamRecord {
    pub offset: u64,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScanStreamResponse {
    pub status: Status,
    pub records: Vec<StreamRecord>,
    pub end_of_stream: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The two stream requests write, and read, their durable field name.
    ///
    /// These are the two structs on the wire, parsed straight out of a request body by
    /// `/read_stream` and `/scan_stream`, where losing the rename means a client's body quietly
    /// stops binding the field it names and the read starts at slab zero.
    ///
    /// The two are asserted SEPARATELY. They are separate structs carrying separate attributes,
    /// and one round trip over both passes while one of them is wrong.
    #[test]
    fn the_stream_requests_keep_their_durable_field_name() {
        // NON-VACUITY: the bodies below are the only place the durable name appears, so a decode
        // that ignored it would leave the slab id at its default rather than at this value.
        const SLAB: u64 = 7;
        assert_ne!(SLAB, 0, "the durable name must carry a value a default cannot produce");

        // --- StreamReadRequest, on its own.
        let read = StreamReadRequest {
            shard_id: 1,
            stream_kind: StreamKind::Wal,
            block_slab_id: SLAB,
            offset: 64,
            size: 128,
        };
        let read_json = serde_json::to_value(&read).expect("a request serializes");
        assert_eq!(
            read_json["block_segment_id"], SLAB,
            "StreamReadRequest no longer writes its canonical durable field name: {read_json}"
        );
        assert!(
            read_json.get("block_slab_id").is_none(),
            "StreamReadRequest wrote the in-memory spelling, which no client sends: {read_json}"
        );
        let read_body = serde_json::json!({
            "shard_id": 1,
            "stream_kind": "wal",
            "block_segment_id": SLAB,
            "offset": 64,
            "size": 128,
        });
        assert!(
            read_body.get("block_slab_id").is_none(),
            "the body under test must name the field only the durable way"
        );
        let read_back: StreamReadRequest =
            serde_json::from_value(read_body).expect("a client body parses");
        assert_eq!(
            read_back, read,
            "a /read_stream body naming block_segment_id no longer binds the slab id"
        );

        // --- ScanStreamRequest, asserted on its own.
        let scan = ScanStreamRequest {
            shard_id: 1,
            stream_kind: StreamKind::Wal,
            block_slab_id: SLAB,
            start_offset: 0,
            end_offset: 4096,
            max_bytes: 1024,
        };
        let scan_json = serde_json::to_value(&scan).expect("a request serializes");
        assert_eq!(
            scan_json["block_segment_id"], SLAB,
            "ScanStreamRequest no longer writes its durable field name: {scan_json}"
        );
        assert!(
            scan_json.get("block_slab_id").is_none(),
            "ScanStreamRequest wrote the in-memory spelling, which no client sends: {scan_json}"
        );
        let scan_body = serde_json::json!({
            "shard_id": 1,
            "stream_kind": "wal",
            "block_segment_id": SLAB,
            "start_offset": 0,
            "end_offset": 4096,
            "max_bytes": 1024,
        });
        assert!(
            scan_body.get("block_slab_id").is_none(),
            "the body under test must name the field only the durable way"
        );
        let scan_back: ScanStreamRequest =
            serde_json::from_value(scan_body).expect("a client body parses");
        assert_eq!(
            scan_back, scan,
            "a /scan_stream body naming block_segment_id no longer binds the slab id"
        );
    }
}
