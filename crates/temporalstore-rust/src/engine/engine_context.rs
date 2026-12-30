// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::collections::HashMap;

use crate::engine::constants::*;
use crate::block_store::BlockStore;
use crate::block_store::ElementEntry;
use crate::types::{
    ContextAuditRef, ContextChildRef, ContextCompressionEvent, ContextEntity,
    ContextEvent, ContextExtractedEventIndexes, ContextIndexLookup, ContextIndexRef, ContextNode,
    ContextNodeVectorProjection, ContextPackAudit, ContextSummary, ContextTraversedNode, ContextWire,
    InternalContextIndex, ShardId, Status,
};
use matrixcache::MultiLayerCache;

use super::packed_blocks::{
    read_feature_point, read_feature_point_cached, read_feature_point_cold, CachedFeatureBlock,
};
use super::hashing::BlockIdentity;
use super::timestamped_series::TimestampedSeries;
use super::{read_blocks_shared, stable_object_hash, SharedBlockRead, ShardState};
/// `prefix` then two decimal parts, joined by colons, in one allocation.
///
/// `format!` would take two: the String it returns, plus one inside the formatting machinery.
/// `write!` into a String that already has capacity takes none, so building the key directly halves
/// its cost. These run on the hot path -- `context_node_key` once per retrieval candidate -- and the
/// bytes are identical to the format strings they replace, which matters because these keys are
/// stored in the shard's maps and the bucket index and compared against keys already written.
fn context_key_2(prefix: &str, first: u64, second: u64) -> String {
    use std::fmt::Write as _;
    // Prefix, two u64 at 20 digits each, and the colon between them.
    let mut key = String::with_capacity(prefix.len() + 41);
    key.push_str(prefix);
    let _ = write!(key, "{first}:{second}");
    key
}

/// As [`context_key_2`], with a third part.
fn context_key_3(prefix: &str, first: u64, second: u64, third: u64) -> String {
    use std::fmt::Write as _;
    let mut key = String::with_capacity(prefix.len() + 62);
    key.push_str(prefix);
    let _ = write!(key, "{first}:{second}:{third}");
    key
}

pub(super) fn context_node_key(tenant_hash: u64, node_hash: u64) -> String {
    context_key_2("ctx:node:", tenant_hash, node_hash)
}

pub(super) fn context_event_key(tenant_hash: u64, node_hash: u64) -> String {
    context_key_2("ctx:event:", tenant_hash, node_hash)
}

pub(super) fn normalize_context_event_storage_keys(node_hash: u64, event: &mut ContextEvent) {
    if event.event_time_ms == 0 {
        event.event_time_ms = super::resolve_now_ms().max(1);
    }
    if event.ingestion_time_ms == 0 {
        event.ingestion_time_ms = event.event_time_ms;
    }
    if event.event_id_hash == 0 {
        event.event_id_hash = stable_object_hash(&format!(
            "context_event:{}:{}:{}",
            node_hash, event.event_time_ms, event.text
        ));
    }
}

pub(super) fn context_index_key(
    tenant_hash: u64,
    index_name: &str,
    index_value_hash: u64,
    scope_hash: u64,
) -> String {
    format!("ctxidx:{tenant_hash}:{index_name}:{index_value_hash}:{scope_hash}")
}

/// The compact, time-bucketed index key: one series per bucket instead of one series for the
/// whole index. `time_bucket_ms == 0` is the untagged series above, byte-for-byte what every
/// record written before this existed used -- so an old key is never renamed by this field
/// existing.
pub(super) fn context_index_bucketed_key(
    tenant_hash: u64,
    index_name: &str,
    index_value_hash: u64,
    scope_hash: u64,
    time_bucket_ms: u64,
) -> String {
    if time_bucket_ms == 0 {
        context_index_key(tenant_hash, index_name, index_value_hash, scope_hash)
    } else {
        format!(
            "ctxidx2:{tenant_hash}:{index_name}:{index_value_hash}:{scope_hash}:{time_bucket_ms}"
        )
    }
}

pub(super) fn context_index_disabled(
    indexes: &ContextExtractedEventIndexes,
    index: InternalContextIndex,
) -> bool {
    indexes.disabled_indexes.contains(&index)
}

pub(super) fn context_event_kind_hash(event: &ContextEvent) -> u64 {
    u64::from(event.event_type_code())
}

pub(super) fn context_audit_key(tenant_hash: u64, session_hash: u64) -> String {
    context_key_2("ctx:audit:", tenant_hash, session_hash)
}

pub(super) fn context_dirty_key(tenant_hash: u64, node_hash: u64) -> String {
    context_key_2("ctx:dirty:", tenant_hash, node_hash)
}

pub(super) fn context_embedding_dirty_key(tenant_hash: u64, node_hash: u64) -> String {
    context_key_2(EMBEDDING_DIRTY_PREFIX, tenant_hash, node_hash)
}

/// The prefix the key above carries, named once so the predicate below cannot drift from it.
pub(super) const EMBEDDING_DIRTY_PREFIX: &str = "ctx:embdirty:";

// `is_embedding_dirty_key` WAS HERE, and the typed dirty key retired it.
//
// It recovered a mark's flavour from its key's prefix, and its own doc called that
// load-bearing: `ContextDirtyEntry::tenant_hash` was left ZERO on summary marks, so an
// all-tenant embedding drain would have collected them without the prefix test. `DirtyMark`
// carries the tenant for BOTH flavours and the flavour as a field, so there is no asymmetry
// left to guard and no prefix left to parse.
//
// The PREFIX itself stays, below, because the command surface still builds these key strings:
// `client/client_commands.rs` and `command_validation.rs` advertise the object key a command touches,
// which is a different job from keying a resident map.

pub(super) fn context_entity_key(tenant_hash: u64, node_hash: u64, entity_hash: u64) -> String {
    context_key_3("ctx:entity:", tenant_hash, node_hash, entity_hash)
}

/// Split a persisted per-entity key back into (collection key, entity hash).
///
/// The index stores entities grouped by node, but the PERSISTED block entry still carries the
/// per-entity key `ctx:entity:{tenant}:{node}:{entity_hash}` -- that is what keeps the on-disk
/// shape identical across this fold in both directions. Load calls this to rebuild the grouping.
/// Returns None for a key that does not carry a numeric entity hash, so a malformed or
/// foreign-shaped entry is skipped rather than folded under a wrong node.
pub(super) fn split_context_entity_key(object_key: &str) -> Option<(String, u64)> {
    let (collection_key, entity_hash) = object_key.rsplit_once(':')?;
    if !collection_key.starts_with("ctx:entity:") {
        return None;
    }
    // The collection key itself ends in the node hash, so it must still hold four segments
    // (ctx, entity, tenant, node) once the entity hash is removed -- otherwise this key WAS a
    // collection key and splitting it would silently reinterpret the node hash as an entity.
    if collection_key.split(':').count() != 4 {
        return None;
    }
    Some((collection_key.to_string(), entity_hash.parse::<u64>().ok()?))
}

pub(super) fn context_entity_collection_key(tenant_hash: u64, node_hash: u64) -> String {
    context_key_2("ctx:entity:", tenant_hash, node_hash)
}

pub(super) fn context_child_key(tenant_hash: u64, parent_hash: u64) -> String {
    context_key_2("ctx:child:", tenant_hash, parent_hash)
}

pub(super) fn context_summary_key(tenant_hash: u64, node_hash: u64, level: u32) -> String {
    context_key_3("ctx:summary:", tenant_hash, node_hash, u64::from(level))
}

pub(super) fn context_compression_key(tenant_hash: u64, node_hash: u64) -> String {
    context_key_2("ctx:compress:", tenant_hash, node_hash)
}

/// Configurable temporal-compression policy for a context node.
///
/// Hierarchical session archival: keep a recent
/// window of raw memory and progressively compress/fade older windows into summary
/// records once a threshold is crossed. Here the trigger is per-node and evidence-
/// oriented (count- or age-based) rather than per-session token budget, but the shape
/// is the same. Disabled by default; every field is overridable via environment.
#[derive(Debug, Clone)]
pub(super) struct ContextCompressionPolicy {
    pub(super) enabled: bool,
    pub(super) max_raw_events_per_node: usize,
    pub(super) keep_recent_events: usize,
    pub(super) window_size: usize,
    pub(super) max_event_age_ms: u64,
}

impl Default for ContextCompressionPolicy {
    fn default() -> Self {
        Self {
            // OFF, AND NOW FOR A MEASURED REASON RATHER THAN AN UNEXAMINED ONE.
            //
            // The trigger behind this flag was DEAD until the fix in `maybe_auto_compress_-
            // context_node`: it read event times from the series keyed by `event_id_hash`
            // instead of the timeline map, so every time came out 0 and the planner's pending
            // slice was always empty. Nothing noticed, because this default kept anything from
            // reaching it. So turning the flag on was, until now, a no-op.
            //
            // IT WORKS NOW, AND THE COST IS WHY IT STAYS OFF.
            // `the_auto_compression_trigger_folds_a_window_and_keeps_the_raw_events` measures
            // the record count at two sizes: 120 events produce 88 compression records and 200
            // produce 168 -- exactly `events - keep_recent_events`, one stored record per write
            // once a node is past the threshold. A node with ten thousand events would hold
            // about ten thousand compression records beside its raw ones. The fold is
            // non-destructive by design, so that state is ADDED rather than exchanged.
            //
            // That is a retention policy a deployment may well want -- a summary per window is
            // cheaper to read than the window -- but it is not a footprint reduction and must
            // not be defaulted on as if it were one. A deployment that wants it sets
            // `MATRIXARK_CONTEXT_COMPRESSION_ENABLED`, and now gets a trigger that fires.
            enabled: false,
            max_raw_events_per_node: 64,
            keep_recent_events: 32,
            window_size: 32,
            max_event_age_ms: 30 * 24 * 60 * 60 * 1000, // 30 days
        }
    }
}

/// How many nodes each traversal depth keeps, when the request does not say.
///
/// Retrieval breadth is a deployment decision, not a build-time one: a corpus of short playbook
/// steps wants a wider frontier than one of long prose, and the right value is found by measuring
/// recall on the operator's own documents. The request-level `top_k_per_depth` still wins where a
/// caller sets it; this only supplies the default it falls back to.
///
/// Widening costs latency roughly linearly -- traversal work is bounded by depth x top_k x
/// children -- which is why it is capped at CONTEXT_MAX_LIMIT rather than left open.
pub(super) fn default_traversal_top_k() -> usize {
    std::env::var("MATRIXARK_RETRIEVAL_TRAVERSAL_TOP_K")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(CONTEXT_DEFAULT_TRAVERSAL_TOP_K)
}

/// Ceiling on nodes collected across the whole traversal, when the request does not say.
pub(super) fn default_traversal_candidates() -> usize {
    std::env::var("MATRIXARK_RETRIEVAL_MAX_CANDIDATES")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(CONTEXT_DEFAULT_TRAVERSAL_CANDIDATES)
}

pub(super) fn context_compression_policy_from_env() -> ContextCompressionPolicy {
    fn env_usize(name: &str, default: usize) -> usize {
        crate::env_flag::env_number(name, default)
    }
    fn env_u64(name: &str, default: u64) -> u64 {
        crate::env_flag::env_number(name, default)
    }
    // A local name for the crate vocabulary, not a second one. Spelled out here it accepted
    // `1` and `true` only, and -- worse than the missing words -- it answered `false` for
    // anything it did not recognise instead of falling back to the default it was handed.
    fn env_bool(name: &str, default: bool) -> bool {
        crate::env_flag::env_bool(name, default)
    }
    let d = ContextCompressionPolicy::default();
    ContextCompressionPolicy {
        enabled: env_bool("MATRIXARK_CONTEXT_COMPRESSION_ENABLED", d.enabled),
        max_raw_events_per_node: env_usize(
            "MATRIXARK_CONTEXT_COMPRESSION_MAX_RAW_EVENTS",
            d.max_raw_events_per_node,
        )
        .max(1),
        keep_recent_events: env_usize(
            "MATRIXARK_CONTEXT_COMPRESSION_KEEP_RECENT",
            d.keep_recent_events,
        ),
        window_size: env_usize("MATRIXARK_CONTEXT_COMPRESSION_WINDOW", d.window_size).max(1),
        max_event_age_ms: env_u64("MATRIXARK_CONTEXT_COMPRESSION_MAX_AGE_MS", d.max_event_age_ms),
    }
}

/// One planned compression window: a contiguous run of old event times to fold
/// into a single `ContextCompressionEvent`.
pub(super) struct ContextCompressionWindow {
    pub(super) start_ms: u64,
    pub(super) end_ms: u64,
    pub(super) count: usize,
}

/// Decide the next window (if any) to compress for a node, given its event times
/// sorted ascending, the per-node high-water mark (latest already-compressed event
/// time), and the current time. Keeps the newest `keep_recent_events` raw; only
/// compresses events past the watermark; bounds a pass to `window_size` events.
/// Pure and deterministic so it can be unit/example tested.
pub(super) fn plan_next_compression_window(
    policy: &ContextCompressionPolicy,
    event_times_sorted: &[u64],
    watermark: u64,
    now_ms: u64,
) -> Option<ContextCompressionWindow> {
    if !policy.enabled {
        return None;
    }
    let len = event_times_sorted.len();
    if len == 0 {
        return None;
    }
    let keep = policy.keep_recent_events.min(len);
    let compressible = &event_times_sorted[..len - keep];
    let oldest = match compressible.first() {
        Some(t) => *t,
        None => return None,
    };
    let count_trigger = len > policy.max_raw_events_per_node;
    let age_cutoff = now_ms.saturating_sub(policy.max_event_age_ms);
    let age_trigger = oldest < age_cutoff;
    if !count_trigger && !age_trigger {
        return None;
    }
    // Only events strictly newer than the watermark are still pending.
    let start_idx = compressible.partition_point(|&t| t <= watermark);
    let pending = &compressible[start_idx..];
    if pending.is_empty() {
        return None;
    }
    // Under a count trigger take the oldest pending window; under an age-only
    // trigger restrict to events older than the cutoff.
    let eligible: &[u64] = if count_trigger {
        pending
    } else {
        let end = pending.partition_point(|&t| t < age_cutoff);
        &pending[..end]
    };
    if eligible.is_empty() {
        return None;
    }
    let window = &eligible[..eligible.len().min(policy.window_size)];
    Some(ContextCompressionWindow {
        start_ms: *window.first().unwrap(),
        end_ms: *window.last().unwrap(),
        count: window.len(),
    })
}

pub(super) fn context_timeline_key(timestamp_ms: u64, disambiguator: u64) -> u64 {
    timestamp_ms
        .saturating_mul(CONTEXT_TIMELINE_FANOUT)
        .saturating_add(disambiguator % CONTEXT_TIMELINE_FANOUT)
}

/// Events of one node within a time window, oldest first, as (timeline_key, address).
///
/// The primary event map is keyed by event id hash so update and delete can address a single
/// event in log n. Hash order is effectively random, so a time window is not a contiguous range
/// there; it is a contiguous range in `context_event_timeline`, which maps timeline_key ->
/// event id. This ranges over that index and dereferences each hit into the primary map, so a
/// time-windowed read stays log n + k instead of scanning the node's entire series.
///
/// Returns a DoubleEndedIterator because every caller reads newest-first (`.rev()`): retrieval
/// wants recent, serving-relevant context before cold history.
pub(super) fn context_event_time_range<'a>(
    shard: &'a super::state::ShardState,
    object_key: &str,
    start_time_ms: u64,
    end_time_ms: u64,
) -> impl DoubleEndedIterator<Item = (u64, &'a ElementEntry)> + 'a {
    let series = shard.context_events().get(object_key);
    let start = context_timeline_start(start_time_ms);
    let end = context_timeline_end(end_time_ms);
    shard
        .context_event_timeline
        .get(object_key)
        .into_iter()
        .flat_map(move |timeline| timeline.range(start..end))
        .filter_map(move |(timeline_key, event_id_hash)| {
            series
                .and_then(|series| series.get(*event_id_hash))
                .map(|address| (*timeline_key, address))
        })
}

pub(super) fn context_timeline_start(timestamp_ms: u64) -> u64 {
    timestamp_ms.saturating_mul(CONTEXT_TIMELINE_FANOUT)
}

pub(super) fn context_timeline_end(timestamp_ms: u64) -> u64 {
    timestamp_ms
        .saturating_mul(CONTEXT_TIMELINE_FANOUT)
        .saturating_add(CONTEXT_TIMELINE_FANOUT)
}

pub(super) fn context_limit(limit: Option<usize>) -> usize {
    // A limit of zero asks for nothing in particular, which is the default, not one row.
    limit
        .filter(|limit| *limit != 0)
        .unwrap_or(CONTEXT_DEFAULT_LIMIT)
        .min(CONTEXT_MAX_LIMIT)
}

pub(super) fn context_bytes<T: ContextWire>(value: &T) -> Vec<u8> {
    value.encode_context_value()
}

pub(super) fn context_from_bytes<T: ContextWire>(bytes: &[u8]) -> Option<T> {
    T::decode_context_value(bytes)
}

/// The bucket a block's own key routes to, on the range this shard is stamped with.
///
/// THE ONE SPELLING, so that a reader and the write path that produced the page cannot disagree
/// about which bucket the block cache is keyed by. Every context loader here reaches it through this
/// rather than composing `routing_range()` and `block_routing_bucket` for itself.
pub(super) fn shard_block_routing_bucket(shard: &ShardState, object_key: &str) -> Option<u32> {
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    Some(crate::engine::hashing::block_routing_bucket(
        object_key,
        start_routing_bucket,
        end_routing_bucket,
    ))
}

pub(super) fn read_context_value<T: ContextWire>(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    timeline_key: u64,
    address: &ElementEntry,
    // Which block, stated by the caller: the timeline series this record sits in. The kind differs
    // per caller -- a child ref, a summary and a compression event are three kinds over three maps
    // -- and neither the address nor the timeline key names it.
    identity: BlockIdentity<'_>,
    routing_bucket: Option<u32>,
) -> Option<T> {
    let point = read_feature_point(
        cache,
        block_store,
        shard_id,
        timeline_key,
        address,
        identity,
        routing_bucket,
    )?;
    context_from_bytes(&point.value)
}

pub(super) fn read_context_value_cold<T: ContextWire>(
    block_store: &BlockStore,
    timeline_key: u64,
    address: &ElementEntry,
) -> Option<T> {
    let point = read_feature_point_cold(block_store, timeline_key, address)?;
    context_from_bytes(&point.value)
}

pub(super) fn read_context_value_cached<T: ContextWire>(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    timeline_key: u64,
    address: &ElementEntry,
    // As `read_context_value` above.
    identity: BlockIdentity<'_>,
    packed_block_cache: &mut HashMap<ElementEntry, Option<CachedFeatureBlock>>,
    routing_bucket: Option<u32>,
) -> Option<T> {
    let point = read_feature_point_cached(
        cache,
        block_store,
        shard_id,
        timeline_key,
        address,
        identity,
        packed_block_cache,
        routing_bucket,
    )?;
    context_from_bytes(&point.value)
}

pub(super) fn context_event_matches_filter(
    event: &ContextEvent,
    current_valid_only: bool,
    as_of_ms: u64,
    end_time_ms: u64,
    kinds: &[u32],
    statuses: &[u32],
    min_confidence: f32,
    min_importance: f32,
) -> bool {
    if !kinds.is_empty() && !kinds.contains(&event.event_type_code()) {
        return false;
    }
    #[allow(deprecated)]
    if !statuses.is_empty() && !statuses.contains(&event.status) {
        return false;
    }
    if event.confidence < min_confidence || event.importance < min_importance {
        return false;
    }
    if current_valid_only {
        let as_of = if as_of_ms == 0 { end_time_ms } else { as_of_ms };
        if event.primary_time_ms() > as_of {
            return false;
        }
        #[allow(deprecated)]
        if event.valid_until_ms != 0 && event.valid_until_ms <= as_of {
            return false;
        }
    }
    true
}

pub(super) fn validate_context_required(ok: bool, message: &'static str) -> Result<(), Status> {
    if ok {
        Ok(())
    } else {
        Err(Status::error("invalid_argument", message))
    }
}

pub(super) fn validate_context_byte_len(
    name: &'static str,
    value_len: usize,
    max_len: usize,
) -> Result<(), Status> {
    if value_len <= max_len {
        Ok(())
    } else {
        Err(Status::error(
            "invalid_argument",
            format!("{name} is too large"),
        ))
    }
}

pub(super) fn validate_context_score(name: &'static str, value: f32) -> Result<(), Status> {
    if value.is_finite() && (0.0..=1.0).contains(&value) {
        Ok(())
    } else {
        Err(Status::error(
            "invalid_argument",
            format!("{name} must be in [0, 1]"),
        ))
    }
}

pub(super) fn validate_context_limit(limit: Option<usize>) -> Result<(), Status> {
    if limit.unwrap_or_default() <= CONTEXT_MAX_LIMIT {
        Ok(())
    } else {
        Err(Status::error("invalid_argument", "limit exceeds maximum"))
    }
}

/// How many ids one batch command may name: the same bound a `limit` has. A command is one
/// shard-lock hold, so the number of lookups it makes is the length of its list; the contexts that
/// chunk their own batches already stay at this size, and a larger list is refused whole rather
/// than truncated, because an answer for a prefix of what was asked is a wrong answer.
pub(super) fn validate_context_id_count(name: &'static str, count: usize) -> Result<(), Status> {
    if count <= CONTEXT_MAX_LIMIT {
        Ok(())
    } else {
        Err(Status::error(
            "invalid_argument",
            format!("{name} exceeds maximum"),
        ))
    }
}

pub(super) fn validate_context_range(start_time_ms: u64, end_time_ms: u64) -> Result<(), Status> {
    if end_time_ms > start_time_ms {
        validate_context_timestamp(start_time_ms)?;
        validate_context_timestamp(end_time_ms)
    } else {
        Err(Status::error(
            "invalid_argument",
            "end_time_ms must be greater than start_time_ms",
        ))
    }
}

pub(super) fn validate_context_timestamp(timestamp_ms: u64) -> Result<(), Status> {
    if timestamp_ms <= u64::MAX / CONTEXT_TIMELINE_FANOUT {
        Ok(())
    } else {
        Err(Status::error(
            "invalid_argument",
            "timestamp_ms is too large",
        ))
    }
}

pub(super) fn validate_context_index_name(index_name: &str) -> Result<(), Status> {
    validate_context_required(!index_name.is_empty(), "index_name is required")?;
    validate_context_byte_len("index_name", index_name.len(), CONTEXT_MAX_INDEX_NAME_BYTES)?;
    if index_name
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        Ok(())
    } else {
        Err(Status::error(
            "invalid_argument",
            "index_name contains invalid characters",
        ))
    }
}

pub(super) fn validate_context_node(node: &ContextNode) -> Result<(), Status> {
    validate_context_required(node.node_hash != 0, "node_hash must be non-zero")?;
    validate_context_required(
        !node.canonical_name.is_empty(),
        "canonical_name is required",
    )?;
    validate_context_byte_len(
        "canonical_name",
        node.canonical_name.len(),
        CONTEXT_MAX_CANONICAL_NAME_BYTES,
    )?;
    validate_context_byte_len("l0", node.l0.len(), CONTEXT_MAX_L0_BYTES)?;
    validate_context_optional_vector("vector", &node.vector)?;
    validate_context_optional_vector("summary_vector", &node.summary_vector)?;
    validate_context_byte_len("l1_ref", node.l1_ref.len(), CONTEXT_MAX_REF_BYTES)?;
    validate_context_byte_len(
        "raw_metadata_ref",
        node.raw_metadata_ref.len(),
        CONTEXT_MAX_REF_BYTES,
    )?;
    if node.last_event_time_ms != 0 {
        validate_context_timestamp(node.last_event_time_ms)?;
    }
    Ok(())
}

pub(super) fn validate_context_event(event: &ContextEvent) -> Result<(), Status> {
    validate_context_required(
        event.primary_time_ms() != 0 && event.event_id_hash != 0,
        "ingestion_time_ms and event_id_hash must be non-zero",
    )?;
    #[allow(deprecated)]
    if event.valid_until_ms != 0 && event.valid_until_ms <= event.event_time_ms {
        return Err(Status::error(
            "invalid_argument",
            "valid_until_ms must be greater than event_time_ms",
        ));
    }
    validate_context_timestamp(event.primary_time_ms())?;
    if event.event_time_ms != 0 {
        validate_context_timestamp(event.event_time_ms)?;
    }
    #[allow(deprecated)]
    if event.valid_until_ms != 0 {
        validate_context_timestamp(event.valid_until_ms)?;
    }
    validate_context_score("confidence", event.confidence)?;
    validate_context_score("importance", event.importance)?;
    validate_context_byte_len("text", event.text.len(), CONTEXT_MAX_EVENT_TEXT_BYTES)?;
    validate_context_optional_vector("vector", &event.vector)?;
    #[allow(deprecated)]
    validate_context_byte_len("source_ref", event.source_ref.len(), CONTEXT_MAX_REF_BYTES)?;
    #[allow(deprecated)]
    if event.related_node_hashes.len() > CONTEXT_MAX_RELATED_NODE_HASHES {
        return Err(Status::error(
            "invalid_argument",
            "related_node_hashes exceeds maximum",
        ));
    }
    #[allow(deprecated)]
    validate_context_byte_len(
        "compact_attrs",
        event.compact_attrs.len(),
        CONTEXT_MAX_COMPACT_ATTRS_BYTES,
    )
}

pub(super) fn validate_context_filters(
    kinds: &[u32],
    statuses: &[u32],
    min_confidence: f32,
    min_importance: f32,
) -> Result<(), Status> {
    if kinds.len() > CONTEXT_MAX_FILTER_VALUES || statuses.len() > CONTEXT_MAX_FILTER_VALUES {
        return Err(Status::error("invalid_argument", "too many filter values"));
    }
    validate_context_score("min_confidence", min_confidence)?;
    validate_context_score("min_importance", min_importance)
}

pub(super) fn validate_context_index_ref(index_ref: &ContextIndexRef) -> Result<(), Status> {
    validate_context_required(
        index_ref.primary_node_hash != 0
            && index_ref.primary_event_time_ms != 0
            && index_ref.event_id_hash != 0,
        "invalid context index ref",
    )?;
    validate_context_timestamp(index_ref.primary_event_time_ms)
}

pub(super) fn context_index_ref_identity(index_ref: &ContextIndexRef) -> (u64, u64, u64) {
    (
        index_ref.primary_node_hash,
        index_ref.primary_event_time_ms,
        index_ref.event_id_hash,
    )
}

pub(super) fn validate_context_index_lookup(lookup: &ContextIndexLookup) -> Result<(), Status> {
    validate_context_index_name(&lookup.index_name)?;
    validate_context_required(lookup.index_value_hash != 0, "index_value_hash is required")?;
    validate_context_timestamp(lookup.start_time_ms)?;
    validate_context_timestamp(lookup.end_time_ms)?;
    validate_context_required(
        lookup.start_time_ms <= lookup.end_time_ms,
        "start_time_ms must be <= end_time_ms",
    )
}

pub(super) fn validate_context_extracted_indexes(
    event: &ContextEvent,
    indexes: &ContextExtractedEventIndexes,
) -> Result<(), Status> {
    if !context_index_disabled(indexes, InternalContextIndex::EventKind) {
        validate_context_required(
            context_event_kind_hash(event) != 0,
            "event kind is required",
        )?;
    }
    if !context_index_disabled(indexes, InternalContextIndex::Status) {
        validate_context_required(indexes.status_hash != 0, "status_hash is required")?;
    }
    if !context_index_disabled(indexes, InternalContextIndex::Source) {
        validate_context_required(indexes.source_hash != 0, "source_hash is required")?;
    }
    if !context_index_disabled(indexes, InternalContextIndex::EventTimeBucket) {
        validate_context_required(
            indexes.event_time_bucket_ms != 0,
            "event_time_bucket_ms is required",
        )?;
        validate_context_timestamp(indexes.event_time_bucket_ms)?;
    }
    if !context_index_disabled(indexes, InternalContextIndex::Entity) {
        if indexes.entity_hashes.len() > CONTEXT_MAX_FILTER_VALUES {
            return Err(Status::error("invalid_argument", "too many entity_hashes"));
        }
        for entity_hash in &indexes.entity_hashes {
            validate_context_required(*entity_hash != 0, "entity_hashes cannot contain zero")?;
        }
    }
    Ok(())
}

pub(super) fn validate_context_audit_ref(audit_ref: &ContextAuditRef) -> Result<(), Status> {
    validate_context_required(
        audit_ref.node_hash != 0 && audit_ref.event_time_ms != 0,
        "audit ref node_hash and event_time_ms are required",
    )?;
    validate_context_timestamp(audit_ref.event_time_ms)?;
    validate_context_byte_len(
        "audit ref reason",
        audit_ref.reason.len(),
        CONTEXT_MAX_REF_BYTES,
    )
}

pub(super) fn validate_context_pack_audit(audit: &ContextPackAudit) -> Result<(), Status> {
    validate_context_required(
        audit.session_hash != 0 && audit.request_time_ms != 0 && !audit.query_id.is_empty(),
        "session_hash, request_time_ms, and query_id are required",
    )?;
    validate_context_byte_len("query_id", audit.query_id.len(), CONTEXT_MAX_REF_BYTES)?;
    validate_context_timestamp(audit.request_time_ms)?;
    if audit.selected_refs.len() > CONTEXT_MAX_AUDIT_REFS
        || audit.blocked_refs.len() > CONTEXT_MAX_AUDIT_REFS
    {
        return Err(Status::error(
            "invalid_argument",
            "audit refs exceed maximum",
        ));
    }
    for audit_ref in &audit.selected_refs {
        validate_context_audit_ref(audit_ref)?;
    }
    for audit_ref in &audit.blocked_refs {
        validate_context_audit_ref(audit_ref)?;
    }
    Ok(())
}

pub(super) fn validate_context_dirty_node(
    node_hash: u64,
    event_time_ms: u64,
    _reason: u32,
    propagate_depth: u32,
) -> Result<(), Status> {
    validate_context_required(
        node_hash != 0 && event_time_ms != 0,
        "node_hash and event_time_ms are required",
    )?;
    if propagate_depth > CONTEXT_MAX_PROPAGATE_DEPTH {
        return Err(Status::error(
            "invalid_argument",
            "propagate_depth exceeds maximum",
        ));
    }
    validate_context_timestamp(event_time_ms)
}

pub(super) fn validate_context_entity(entity: &ContextEntity) -> Result<(), Status> {
    validate_context_required(
        entity.entity_hash != 0 && entity.node_hash != 0 && entity.updated_at_ms != 0,
        "entity_hash, node_hash, and updated_at_ms are required",
    )?;
    validate_context_timestamp(entity.updated_at_ms)?;
    if entity.valid_from_ms != 0 {
        validate_context_timestamp(entity.valid_from_ms)?;
    }
    validate_context_score("confidence", entity.confidence)?;
    validate_context_byte_len(
        "entity name",
        entity.name.len(),
        CONTEXT_MAX_ENTITY_NAME_BYTES,
    )?;
    validate_context_byte_len(
        "entity value",
        entity.value.len(),
        CONTEXT_MAX_ENTITY_VALUE_BYTES,
    )?;
    if entity.source_event_hashes.len() > CONTEXT_MAX_AUDIT_REFS {
        return Err(Status::error(
            "invalid_argument",
            "source_event_hashes exceeds maximum",
        ));
    }
    validate_context_optional_vector("vector", &entity.vector)?;
    Ok(())
}

pub(super) fn validate_context_child_ref(child_ref: &ContextChildRef) -> Result<(), Status> {
    validate_context_required(
        child_ref.parent_hash != 0 && child_ref.child_hash != 0 && child_ref.updated_at_ms != 0,
        "parent_hash, child_hash, and updated_at_ms are required",
    )?;
    validate_context_timestamp(child_ref.updated_at_ms)
}

pub(super) fn validate_context_embedding_vector(
    name: &'static str,
    vector: &[f32],
) -> Result<(), Status> {
    validate_context_required(!vector.is_empty(), "embedding vector is required")?;
    if vector.len() > CONTEXT_MAX_EMBEDDING_DIM {
        return Err(Status::error(
            "invalid_argument",
            format!("{name} dimension exceeds maximum"),
        ));
    }
    if vector.iter().all(|value| value.is_finite()) {
        Ok(())
    } else {
        Err(Status::error(
            "invalid_argument",
            format!("{name} contains non-finite value"),
        ))
    }
}

/// A vector a record MAY carry: absent is fine, present must be a real embedding. The same
/// bound `validate_context_embedding_vector` puts on a query vector (1..=4096 finite values), so
/// a vector the store accepts is always one the scorer can read.
pub(super) fn validate_context_optional_vector(
    name: &'static str,
    vector: &[f32],
) -> Result<(), Status> {
    if vector.is_empty() {
        Ok(())
    } else {
        validate_context_embedding_vector(name, vector)
    }
}

pub(super) fn validate_context_summary(summary: &ContextSummary) -> Result<(), Status> {
    validate_context_required(
        summary.node_hash != 0 && summary.level != 0 && summary.valid_from_ms != 0,
        "node_hash, level, and valid_from_ms are required",
    )?;
    validate_context_timestamp(summary.valid_from_ms)?;
    validate_context_byte_len(
        "summary text",
        summary.text.len(),
        CONTEXT_MAX_SUMMARY_BYTES,
    )?;
    validate_context_optional_vector("vector", &summary.vector)
}

pub(super) fn validate_context_compression_event(
    event: &ContextCompressionEvent,
) -> Result<(), Status> {
    validate_context_required(
        event.compression_id_hash != 0
            && event.node_hash != 0
            && event.source_start_ms != 0
            && event.source_end_ms != 0
            && event.compressed_time_ms != 0,
        "compression_id_hash, node_hash, source range, and compressed_time_ms are required",
    )?;
    validate_context_range(event.source_start_ms, event.source_end_ms)?;
    validate_context_timestamp(event.compressed_time_ms)?;
    validate_context_byte_len(
        "compression summary",
        event.summary.len(),
        CONTEXT_MAX_SUMMARY_BYTES,
    )
}

/// Child records decoded by the loaders below, for a test that asks how many a read decoded.
#[cfg(test)]
pub(crate) static CONTEXT_CHILD_DECODES: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// The NEWEST `limit` children of a parent in time order (oldest of them first), and how many the
/// parent holds in all. Walks the series from its newest end and stops after `limit` decodes, so a
/// parent with a hundred thousand children costs `limit` record reads for a question that wants
/// ten, where `load_context_children` decoded every one of them to keep the last ten.
pub(super) fn load_newest_context_children(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &ShardState,
    object_key: &str,
    limit: usize,
) -> (Vec<ContextChildRef>, usize) {
    let routing_bucket = shard_block_routing_bucket(shard, object_key);
    let Some(series) = shard.context_children().get(object_key) else {
        return (Vec::new(), 0);
    };
    let total = series.len();
    let mut newest: Vec<ContextChildRef> = series
        .range(0..u64::MAX)
        .rev()
        .filter_map(|(timeline_key, address)| {
            #[cfg(test)]
            CONTEXT_CHILD_DECODES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            read_context_value::<ContextChildRef>(
                cache,
                block_store,
                shard_id,
                timeline_key,
                address,
                BlockIdentity::of(shard_id, "context_child", object_key, None),
                routing_bucket,
            )
        })
        .take(limit)
        .collect();
    newest.reverse();
    (newest, total)
}

pub(super) fn load_context_children(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &ShardState,
    object_key: &str,
) -> Vec<ContextChildRef> {
    let routing_bucket = shard_block_routing_bucket(shard, object_key);
    shard
        .context_children()
        .get(object_key)
        .map(|series| {
            series
                .points()
                .filter_map(|(timeline_key, address)| {
                    read_context_value::<ContextChildRef>(
                        cache,
                        block_store,
                        shard_id,
                        timeline_key,
                        address,
                        BlockIdentity::of(shard_id, "context_child", object_key, None),
                        routing_bucket,
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The same lookup as `load_context_node`, decoding only the vector.
///
/// Used where a candidate is scored and discarded, which is most of them.
/// Children dropped by the per-parent cut BEFORE any scoring.
///
/// The cut is by recency, which correlates with nothing a query asked for, so anything it drops is
/// unreachable however well it matches. Retrieval still answers from what survived, so the limit
/// reads as ordinary imperfect recall unless something counts it. Non-zero here means a parent is
/// wide enough that retrieval cannot see all of it.
pub static CONTEXT_CHILDREN_DROPPED_BEFORE_SCORING: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Children dropped before scoring since the last reset.
pub fn context_children_dropped_before_scoring() -> u64 {
    CONTEXT_CHILDREN_DROPPED_BEFORE_SCORING.load(std::sync::atomic::Ordering::Relaxed)
}

/// Reset the drop counter. For tests measuring one traversal.
pub fn reset_context_children_dropped_before_scoring() {
    CONTEXT_CHILDREN_DROPPED_BEFORE_SCORING.store(0, std::sync::atomic::Ordering::Relaxed);
}

pub(super) fn load_context_node_vector(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &ShardState,
    tenant_hash: u64,
    node_hash: u64,
) -> Option<Vec<f32>> {
    let object_key = context_node_key(tenant_hash, node_hash);
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    let routing_bucket = Some(crate::engine::hashing::block_routing_bucket(
        &object_key,
        start_routing_bucket,
        end_routing_bucket,
    ));
    // EACH ARM NAMES ITS OWN OBJECT. The comment that stood at this read said both arms resolve
    // `hashes[key][CONTEXT_NODE_FIELD]`, and the second one does not: it resolves a whole
    // `context_node` page, which `model_map_block_address` spells `("context_node", None)`. The
    // identity cannot be built without a kind, so the two arms had to separate -- see
    // `execute_on_shard::load_context_node` for what the single spelling cost on the in-log path.
    shard
        .bucket_index.hashes
        .get(&object_key)
        .and_then(|fields| fields.get(CONTEXT_NODE_FIELD))
        .map(|address| {
            (
                address,
                BlockIdentity::of(shard_id, "hash", &object_key, Some(super::constants::CONTEXT_NODE_FIELD)),
            )
        })
        .or_else(|| {
            shard
                .context_nodes()
                .get(object_key.as_str())
                .map(|address| (address, BlockIdentity::of(shard_id, "context_node", &object_key, None)))
        })
        .and_then(|(address, identity)| {
            super::read_block_shared(
                cache,
                block_store,
                shard_id,
                address,
                identity,
                routing_bucket,
            )
                .and_then(|bytes| crate::types::decode_context_node_vector(&bytes))
        })
}

pub(super) fn load_context_node_vector_projections(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &ShardState,
    tenant_hash: u64,
    node_hashes: &[u64],
) -> Vec<ContextNodeVectorProjection> {
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    let mut resolved_hashes = Vec::with_capacity(node_hashes.len());
    let mut reads = Vec::with_capacity(node_hashes.len());

    for node_hash in node_hashes.iter().copied() {
        let object_key = context_node_key(tenant_hash, node_hash);
        let routing_bucket = Some(crate::engine::hashing::block_routing_bucket(
            &object_key,
            start_routing_bucket,
            end_routing_bucket,
        ));
        let resolved = shard
            .bucket_index
            .hashes
            .get(&object_key)
            .and_then(|fields| fields.get(CONTEXT_NODE_FIELD))
            .map(|address| {
                (
                    address,
                    BlockIdentity::of(
                        shard_id,
                        "hash",
                        &object_key,
                        Some(super::constants::CONTEXT_NODE_FIELD),
                    ),
                )
            })
            .or_else(|| {
                shard.context_nodes().get(object_key.as_str()).map(|address| {
                    (
                        address,
                        BlockIdentity::of(shard_id, "context_node", &object_key, None),
                    )
                })
            });
        let Some((address, identity)) = resolved else {
            continue;
        };
        resolved_hashes.push(node_hash);
        reads.push(SharedBlockRead {
            address,
            identity,
            routing_bucket,
        });
    }

    resolved_hashes
        .into_iter()
        .zip(read_blocks_shared(
            cache,
            block_store,
            shard_id,
            &reads,
            crate::types::decode_context_node_vector_projection,
        ))
        .filter_map(|(node_hash, projection)| {
            let mut projection = projection?;
            projection.node_hash = node_hash;
            Some(projection)
        })
        .collect()
}

pub(super) fn load_context_node(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &ShardState,
    tenant_hash: u64,
    node_hash: u64,
) -> Option<ContextNode> {
    // Same two-step lookup as the ContextGetNode command: current nodes live in the hashes map
    // under the CONTEXT_NODE_FIELD slot; context_nodes is the pre-hashes location still read for
    // blocks written before that move.
    let object_key = context_node_key(tenant_hash, node_hash);
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    let routing_bucket = Some(crate::engine::hashing::block_routing_bucket(
        &object_key,
        start_routing_bucket,
        end_routing_bucket,
    ));
    // Each arm names its own object, as in `load_context_node_vector` above.
    shard
        .bucket_index.hashes
        .get(&object_key)
        .and_then(|fields| fields.get(CONTEXT_NODE_FIELD))
        .map(|address| {
            (
                address,
                BlockIdentity::of(shard_id, "hash", &object_key, Some(super::constants::CONTEXT_NODE_FIELD)),
            )
        })
        .or_else(|| {
            shard
                .context_nodes()
                .get(object_key.as_str())
                .map(|address| (address, BlockIdentity::of(shard_id, "context_node", &object_key, None)))
        })
        .and_then(|(address, identity)| {
            // Shared, not copied: the bytes are parsed here and dropped, so owning them costs a
            // block-sized memcpy and an allocation for nothing.
            super::read_block_shared(
                cache,
                block_store,
                shard_id,
                address,
                identity,
                routing_bucket,
            )
                .and_then(|bytes| context_from_bytes::<ContextNode>(&bytes))
        })
}

pub(super) fn load_context_summaries(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &ShardState,
    object_key: &str,
    as_of_ms: u64,
    limit: Option<usize>,
) -> Vec<ContextSummary> {
    let routing_bucket = shard_block_routing_bucket(shard, object_key);
    shard
        .context_summaries()
        .get(object_key)
        .map(|series| {
            series
                .range(0..context_timeline_end(as_of_ms))
                .take(context_limit(limit))
                .filter_map(|(timeline_key, address)| {
                    read_context_value::<ContextSummary>(
                        cache,
                        block_store,
                        shard_id,
                        timeline_key,
                        address,
                        BlockIdentity::of(shard_id, "context_summary", object_key, None),
                        routing_bucket,
                    )
                })
                .filter(|summary| summary.valid_from_ms <= as_of_ms)
                .collect()
        })
        .unwrap_or_default()
}

/// The NEWEST summary at or before `as_of_ms`, decoding one record in the ordinary case.
///
/// `load_context_summaries` with `Some(1)` returns the OLDEST match, not the newest: the series is
/// keyed by `context_timeline_key`, which is `timestamp_ms * FANOUT + disambiguator` and therefore
/// ascends with time, so `range(0..end).take(1)` takes the earliest entry in the window. Callers
/// that want the current summary and reach for `take(1)` get the node's first-ever version, and
/// because a stale vector is still the right width it still produces a plausible cosine -- there is
/// nothing to notice.
///
/// `load_latest_context_summary` gets the answer right but decodes the node's whole window to do
/// it. This walks the range backwards instead, so the common case decodes exactly one record; it
/// keeps walking only if a decode fails or an entry does not satisfy `valid_from_ms <= as_of_ms`.
pub(super) fn load_newest_context_summary(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &ShardState,
    object_key: &str,
    as_of_ms: u64,
) -> Option<ContextSummary> {
    let routing_bucket = shard_block_routing_bucket(shard, object_key);
    shard
        .context_summaries()
        .get(object_key)
        .and_then(|series| {
            series
                .range(0..context_timeline_end(as_of_ms))
                .rev()
                .filter_map(|(timeline_key, address)| {
                    read_context_value::<ContextSummary>(
                        cache,
                        block_store,
                        shard_id,
                        timeline_key,
                        address,
                        BlockIdentity::of(shard_id, "context_summary", object_key, None),
                        routing_bucket,
                    )
                })
                .find(|summary| summary.valid_from_ms <= as_of_ms)
        })
}

pub(super) fn load_latest_context_summary(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &ShardState,
    object_key: &str,
    as_of_ms: u64,
) -> Option<ContextSummary> {
    // THE NEWEST ENTRY, NOT THE LARGEST OF THE FIRST HUNDRED. The load this used to call is
    // bounded to the first `context_limit` entries in time order, so once a node held more
    // versions than that the "latest" it picked was the last one inside the bound.
    load_newest_context_summary(cache, block_store, shard_id, shard, object_key, as_of_ms)
}

pub(super) fn load_context_compression_events(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &ShardState,
    tenant_hash: u64,
    node_hashes: &[u64],
    start_time_ms: u64,
    end_time_ms: u64,
    limit: Option<usize>,
) -> Vec<ContextCompressionEvent> {
    let mut events = Vec::new();
    for node_hash in node_hashes
        .iter()
        .copied()
        .filter(|node_hash| *node_hash != 0)
    {
        let object_key = context_compression_key(tenant_hash, node_hash);
        let routing_bucket = shard_block_routing_bucket(shard, &object_key);
        if let Some(series) = shard.context_compressions().get(&object_key[..]) {
            events.extend(series.points().filter_map(|(timeline_key, address)| {
                read_context_value::<ContextCompressionEvent>(
                    cache,
                    block_store,
                    shard_id,
                    timeline_key,
                    address,
                    BlockIdentity::of(shard_id, "context_compression", &object_key, None),
                    routing_bucket,
                )
                .filter(|event| {
                    event.source_end_ms >= start_time_ms && event.source_start_ms <= end_time_ms
                })
            }));
        }
        if events.len() >= context_limit(limit) {
            break;
        }
    }
    events.sort_by(|left, right| {
        right
            .source_end_ms
            .cmp(&left.source_end_ms)
            .then_with(|| right.compressed_time_ms.cmp(&left.compressed_time_ms))
            .then_with(|| left.compression_id_hash.cmp(&right.compression_id_hash))
    });
    events.truncate(context_limit(limit));
    events
}

pub(super) fn cosine_similarity(left: &[f32], right: &[f32]) -> f32 {
    if left.is_empty() || left.len() != right.len() {
        return 0.0;
    }
    let mut dot = 0.0_f32;
    let mut left_norm = 0.0_f32;
    let mut right_norm = 0.0_f32;
    for (l, r) in left.iter().zip(right.iter()) {
        dot += l * r;
        left_norm += l * l;
        right_norm += r * r;
    }
    if left_norm <= 0.0 || right_norm <= 0.0 {
        return 0.0;
    }
    dot / (left_norm.sqrt() * right_norm.sqrt())
}

/// What a traversal found, and what it never looked at.
///
/// The second number is the point: a caller that only sees nodes cannot tell a
/// short result caused by a thin tree from one caused by the per-parent cap, and
/// the two call for opposite responses.
pub(super) struct ContextTraversalOutcome {
    pub nodes: Vec<ContextTraversedNode>,
    /// Children the per-parent cap skipped before any scoring. Non-zero means the
    /// result is bounded by the cap rather than by relevance, so a query cannot
    /// reach what was dropped however well it matches.
    pub children_dropped_before_scoring: usize,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn traverse_context_tree(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &ShardState,
    tenant_hash: u64,
    start_node_hash: u64,
    query_vector: &[f32],
    max_depth: Option<u32>,
    top_k_per_depth: Option<usize>,
    max_children_scored_per_parent: Option<usize>,
    max_candidate_nodes: Option<usize>,
    leaf_only: bool,
) -> ContextTraversalOutcome {
    let max_depth = max_depth.unwrap_or(6).min(CONTEXT_MAX_TRAVERSAL_DEPTH);
    let top_k = top_k_per_depth
        .unwrap_or_else(default_traversal_top_k)
        .max(1)
        .min(CONTEXT_MAX_LIMIT);
    let child_limit = max_children_scored_per_parent
        .unwrap_or(CONTEXT_MAX_LIMIT)
        .max(1)
        .min(CONTEXT_MAX_LIMIT);
    let candidate_limit = max_candidate_nodes
        .unwrap_or_else(default_traversal_candidates)
        .max(1)
        .min(CONTEXT_MAX_LIMIT);
    let mut frontier = vec![ContextTraversedNode {
        node_hash: start_node_hash,
        depth: 0,
        score: 1.0,
    }];
    let mut results = Vec::new();
    // Per call, unlike the process-wide counter below: a caller needs to know
    // whether ITS result was cut, which a global total cannot tell it.
    let mut children_dropped_before_scoring = 0usize;
    for depth in 1..=max_depth {
        let mut scored_layer = Vec::new();
        for parent in &frontier {
            let child_key = context_child_key(tenant_hash, parent.node_hash);
            // ONLY THE NEWEST `child_limit` ARE READ: the cut below keeps exactly those, so the
            // rest need not be decoded to be counted -- the series already knows how many it holds.
            let (mut children, held) = load_newest_context_children(
                cache,
                block_store,
                shard_id,
                shard,
                &child_key,
                child_limit,
            );
            // NEWEST first, not oldest. This cut happens BEFORE any scoring, so whatever it
            // drops is unreachable by any query however well it matches -- and it used to sort
            // ascending, which kept the oldest children and made the most recently ingested the
            // first to disappear. That is the opposite of what a store keyed on time should do.
            //
            // This does NOT make the selection relevance-based, and it is worth being plain
            // about that: scoring a child costs a block read (`load_context_node_vector` reads
            // the node's block and decodes its vector), so scoring every child of a very wide
            // parent is not affordable, and a cap has to stay. Recency is a better proxy than
            // age, not a substitute for relevance. A parent wide enough for this cut to bind
            // still hides children, which is what the node hierarchy in the issue addresses.
            children.sort_by_key(|child_ref| {
                (
                    std::cmp::Reverse(child_ref.updated_at_ms),
                    child_ref.child_hash,
                )
            });
            let considered = held.max(children.len());
            children.truncate(child_limit);
            if considered > child_limit {
                children_dropped_before_scoring += considered - child_limit;
                // Say it, because the failure is otherwise invisible: retrieval still returns
                // plausible results from whatever survived, so a structural limit reads as
                // ordinary imperfect recall.
                CONTEXT_CHILDREN_DROPPED_BEFORE_SCORING
                    .fetch_add((considered - child_limit) as u64, std::sync::atomic::Ordering::Relaxed);
            }
            for child in children {
                // Score from the vector the node itself carries. The node is addressable by
                // the child hash already in hand; the retired separate records were not -- they
                // were keyed by a one-way hash of (tenant, owner, level) that no reader could
                // reconstruct without already holding the owner.
                let vector = load_context_node_vector(
                    cache,
                    block_store,
                    shard_id,
                    shard,
                    tenant_hash,
                    child.child_hash,
                )
                .filter(|vector| !vector.is_empty());
                let Some(vector) = vector else {
                    continue;
                };
                let score = cosine_similarity(query_vector, &vector);
                if score > 0.0 {
                    scored_layer.push(ContextTraversedNode {
                        node_hash: child.child_hash,
                        depth,
                        score,
                    });
                }
            }
        }
        scored_layer.sort_by(|left, right| {
            right
                .score
                .partial_cmp(&left.score)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| left.node_hash.cmp(&right.node_hash))
        });
        scored_layer.truncate(top_k);
        let mut next_frontier = Vec::new();
        for node in scored_layer {
            let child_key = context_child_key(tenant_hash, node.node_hash);
            let is_leaf =
                load_context_children(cache, block_store, shard_id, shard, &child_key).is_empty();
            next_frontier.push(node.clone());
            if !leaf_only || is_leaf {
                results.push(node);
                if results.len() >= candidate_limit {
                    return ContextTraversalOutcome {
                        nodes: results,
                        children_dropped_before_scoring,
                    };
                }
            }
        }
        if next_frontier.is_empty() {
            break;
        }
        frontier = next_frontier;
    }
    ContextTraversalOutcome {
        nodes: results,
        children_dropped_before_scoring,
    }
}

pub(super) fn build_context_compression_event(
    tenant_hash: u64,
    node_hash: u64,
    source_start_ms: u64,
    source_end_ms: u64,
    compressed_time_ms: u64,
    selected: &[ContextEvent],
    truncated: bool,
) -> ContextCompressionEvent {
    let mut summary = format!("Temporal compression window {source_start_ms}-{source_end_ms}:");
    for event in selected {
        let mut text = event.text.clone();
        if text.len() > CONTEXT_MAX_COMPRESSION_SNIPPET_BYTES {
            text.truncate(CONTEXT_MAX_COMPRESSION_SNIPPET_BYTES);
        }
        summary.push(' ');
        summary.push_str(&text);
    }
    if truncated {
        summary.push_str(" additional source events truncated.");
    }
    if summary.len() > CONTEXT_MAX_SUMMARY_BYTES {
        summary.truncate(CONTEXT_MAX_SUMMARY_BYTES);
    }
    ContextCompressionEvent {
        compression_id_hash: stable_object_hash(&format!(
            "{tenant_hash}:{node_hash}:{source_start_ms}:{source_end_ms}:{}",
            selected
                .iter()
                .map(|event| event.event_id_hash.to_string())
                .collect::<Vec<_>>()
                .join(",")
        )),
        node_hash,
        source_start_ms,
        source_end_ms,
        compressed_time_ms: if compressed_time_ms == 0 {
            source_end_ms
        } else {
            compressed_time_ms
        },
        summary,
    }
}

#[cfg(test)]
mod one_map_two_flavours_of_dirtiness {
    use super::{context_dirty_key, context_embedding_dirty_key, EMBEDDING_DIRTY_PREFIX};

    /// THE TWO KEY SPACES ARE MUTUALLY NON-PREFIXING, and this test outlived the predicate it
    /// was written for.
    ///
    /// It used to be the reason `is_embedding_dirty_key` was exact rather than a heuristic. That
    /// predicate is gone -- the flavour is a field on `DirtyMark` now -- but the two key BUILDERS
    /// are not: the command surface still emits both key spaces as the object key a command
    /// touches. So the property still matters, for a different reason: a reader handed one of
    /// these strings must not be able to take it for the other.
    #[test]
    fn neither_prefix_is_a_prefix_of_the_other() {
        let embedding = context_embedding_dirty_key(1, 2);
        let summary = context_dirty_key(1, 2);
        assert!(embedding.starts_with(EMBEDDING_DIRTY_PREFIX));
        assert!(!summary.starts_with(EMBEDDING_DIRTY_PREFIX));
        assert!(
            !EMBEDDING_DIRTY_PREFIX.starts_with("ctx:dirty:")
                && !"ctx:dirty:".starts_with(EMBEDDING_DIRTY_PREFIX),
            "the two prefixes must not nest, or one map cannot tell its flavours apart"
        );
    }
}
