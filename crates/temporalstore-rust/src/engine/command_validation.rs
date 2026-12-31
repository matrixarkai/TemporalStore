// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Command inspection, admission control, and precondition validation helpers, split from engine.rs.
use super::*;
// FOR THE SLOT'S SERIES SURFACE: `ObjectSlot` implements these, and the names it keeps
// (`len`, `get`, `is_empty`) already matched the call sites -- only the trait was out of
// scope here. Anonymous, because only the methods are wanted.
use crate::engine::timestamped_series::TimestampedSeries as _;

/// The key a command READS (does not write), for LRU recency tracking. Covers the
/// key-addressed read commands; the hash-addressed context queries are omitted (their
/// buckets refresh recency on the next write -- acceptable, eviction is memory-only).
///
/// ONE KEY, NOT A LIST OF THEM. Every arm of this match yielded exactly one key or none, so
/// the `Vec<String>` this used to return carried at most one element and cloned it to do so.
/// A read command's key is owned by the command for as long as the recency stamp needs it,
/// which is why the borrow is sound and the clone was not buying anything.
pub(super) fn command_read_key(command: &Command) -> Option<&str> {
    match command {
        Command::CommonTtl { key, .. }
        | Command::CommonExists { key, .. }
        | Command::StringGet { key, .. }
        | Command::StringLen { key }
        | Command::StringGetRange { key, .. }
        | Command::HashGet { key, .. }
        | Command::HashMultiGet { key, .. }
        | Command::HashGetAll { key, .. }
        | Command::HashLen { key, .. }
        | Command::HashFieldExists { key, .. }
        | Command::SetMembers { key, .. }
        | Command::SetCard { key }
        | Command::SetIsMember { key, .. }
        | Command::SetScan { key, .. }
        | Command::ZSetScan { key, .. }
        | Command::FeatureQuery { key, .. }
        | Command::FeatureAggQuery { key, .. }
        | Command::FeatureProtoAggQuery { key, .. }
        | Command::SequenceQuery { key, .. }
        | Command::WindowReduceRank { key, .. } => Some(key.as_str()),
        _ => None,
    }
}

/// Hand each key a command touched, read or write, to `visit` for the per-bucket LRU stamp.
///
/// VISITED RATHER THAN COLLECTED. Execution already derives owned write keys for durability and
/// index maintenance, while a read can borrow its key from the command. Recency retains neither,
/// so deriving another vector solely for this walk creates a second vector and a second copy of
/// each ordinary feature key.
pub(super) fn for_each_precomputed_touched_key(
    command: &Command,
    object_keys: &[String],
    mut visit: impl FnMut(&str),
) {
    if object_keys.is_empty() {
        if let Some(key) = command_read_key(command) {
            visit(key);
        }
    } else {
        for key in object_keys {
            visit(key);
        }
    }
}

#[derive(Clone)]
pub(crate) enum CommandObjectKeys {
    One(String),
    Many(Vec<String>),
}

impl CommandObjectKeys {
    fn one(key: String) -> Self {
        Self::One(key)
    }

    fn many(keys: Vec<String>) -> Self {
        Self::Many(keys)
    }

    fn as_slice(&self) -> &[String] {
        match self {
            Self::One(key) => std::slice::from_ref(key),
            Self::Many(keys) => keys,
        }
    }
}

impl std::ops::Deref for CommandObjectKeys {
    type Target = [String];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

pub(crate) enum CommandObjectKeysIntoIter {
    One(std::iter::Once<String>),
    Many(std::vec::IntoIter<String>),
}

impl Iterator for CommandObjectKeysIntoIter {
    type Item = String;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::One(key) => key.next(),
            Self::Many(keys) => keys.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::One(key) => key.size_hint(),
            Self::Many(keys) => keys.size_hint(),
        }
    }
}

impl ExactSizeIterator for CommandObjectKeysIntoIter {}

impl IntoIterator for CommandObjectKeys {
    type Item = String;
    type IntoIter = CommandObjectKeysIntoIter;

    fn into_iter(self) -> Self::IntoIter {
        match self {
            Self::One(key) => CommandObjectKeysIntoIter::One(std::iter::once(key)),
            Self::Many(keys) => CommandObjectKeysIntoIter::Many(keys.into_iter()),
        }
    }
}

impl<'a> IntoIterator for &'a CommandObjectKeys {
    type Item = &'a String;
    type IntoIter = std::slice::Iter<'a, String>;

    fn into_iter(self) -> Self::IntoIter {
        self.as_slice().iter()
    }
}

pub(crate) fn command_object_keys(command: &Command) -> CommandObjectKeys {
    match command {
        // Touches no object, so it holds no object keys.
        Command::LeaderEstablish | Command::RaftVoterChange { .. } => CommandObjectKeys::many(Vec::new()),
        Command::CommonDelete { key } => CommandObjectKeys::many(associated_record_keys(key)),
        Command::CommonPersist { key } => CommandObjectKeys::many(associated_record_keys(key)),
        // Every item's key, not just the first -- each is an independent object this batch
        // writes, and every one of them needs the same dirty-marking/cache-invalidation a
        // standalone `StringSetConditional` on that key would get.
        Command::StringSetConditionalBatch { items } => {
            CommandObjectKeys::many(items.iter().map(|item| item.key.clone()).collect())
        }
        Command::CommonExpire { key, .. }
        | Command::StringSet { key, .. }
        | Command::StringSetEx { key, .. }
        | Command::StringSetConditional { key, .. }
        | Command::StringIncrBy { key, .. }
        | Command::StringAppend { key, .. }
        | Command::StringDelete { key }
        | Command::HashSet { key, .. }
        | Command::HashMultiSet { key, .. }
        | Command::HashMultiSetWithTtl { key, .. }
        | Command::HashMultiSetIfTimestampOlder { key, .. }
        | Command::HashIncrBy { key, .. }
        | Command::HashDelete { key, .. }
        | Command::SetAdd { key, .. }
        | Command::SetRemove { key, .. }
        | Command::SetAddMany { key, .. }
        | Command::SetRemoveMany { key, .. }
        | Command::ListPush { key, .. }
        | Command::ListPop { key, .. }
        | Command::ListPushMany { key, .. }
        | Command::ListPopMany { key, .. }
        | Command::ListRange { key, .. }
        | Command::ListLen { key }
        | Command::ListSet { key, .. }
        | Command::ListRemove { key, .. }
        | Command::ListTrim { key, .. }
        | Command::ZSetAdd { key, .. }
        | Command::ZSetAddMany { key, .. }
        | Command::ZSetRemoveMany { key, .. }
        | Command::ZSetScore { key, .. }
        | Command::ZSetRemove { key, .. }
        | Command::ZSetCard { key }
        | Command::ZSetRange { key, .. }
        | Command::ZSetRangeByScore { key, .. }
        | Command::ZSetIncrBy { key, .. }
        | Command::ZSetCountAdjust { key, .. }
        | Command::ZSetPop { key, .. }
        | Command::ZSetRank { key, .. }
        | Command::BucketTake { key, .. }
        | Command::BucketPeek { key, .. }
        | Command::SeenCheck { key, .. }
        | Command::SeenCard { key }
        | Command::FeatureAppend { key, .. }
        | Command::FeatureAppendWithTtl { key, .. }
        | Command::FeatureAppendWithPolicy { key, .. }
        | Command::FeatureReplace { key, .. }
        | Command::WindowReduceRollup { key, .. }
        | Command::WindowReduceRemove { key, .. }
        | Command::FeatureDelete { key }
        | Command::SequenceAdd { key, .. }
        | Command::ControlStateIncrement { key, .. }
        | Command::ControlStateIncrementWithOptions { key, .. }
        | Command::ControlStateChangeAdd { key, .. }
        | Command::ControlStateManagerWrite { key, .. }
        | Command::ControlStateExtremumWrite { key, .. }
        | Command::ControlStateChangeCountWrite { key, .. }
        | Command::ControlStateSelectionSet { key, .. } => CommandObjectKeys::one(key.clone()),
        Command::TemporalAggregateIncr {
            key,
            metric,
            dimensions,
            bucket_width_ms,
            ..
        } => CommandObjectKeys::one(temporal_aggregate_series_key(key, metric, dimensions, *bucket_width_ms)),
        Command::TemporalAggregateQuery {
            key,
            metric,
            dimensions,
            bucket_width_ms,
            ..
        } => CommandObjectKeys::one(temporal_aggregate_series_key(key, metric, dimensions, *bucket_width_ms)),
        Command::ControlStateSet { family, key, .. }
        | Command::ControlStateSetAndGet { family, key, .. }
        | Command::ControlStateSetAndGetWithOptions { family, key, .. } => {
            CommandObjectKeys::one(control_state_family_key(*family, key))
        }
        Command::ContextUpsertNode { tenant_hash, node } => {
            CommandObjectKeys::one(context_node_key(*tenant_hash, node.node_hash))
        }
        Command::ContextWriteEvent {
            tenant_hash,
            node_hash,
            ..
        } => {
            let event = context_event_key(*tenant_hash, *node_hash);
            // Auto-compression can publish a second series in a different bucket.
            // Capture both owners before the event mutation so the WAL outcomes
            // and the bucket index describe the same set of resident frames.
            if context_compression_policy_from_env().enabled && !bulk_ingest_mode() {
                CommandObjectKeys::many(vec![event, context_compression_key(*tenant_hash, *node_hash)])
            } else {
                CommandObjectKeys::one(event)
            }
        }
        Command::ContextWriteExtractedEvent {
            tenant_hash,
            node_hash,
            event,
            indexes,
            ..
        } => {
            let mut keys = vec![context_event_key(*tenant_hash, *node_hash)];
            if !context_index_disabled(indexes, InternalContextIndex::EventKind) {
                keys.push(context_index_key(
                    *tenant_hash,
                    "event_kind",
                    context_event_kind_hash(event),
                    indexes.scope_hash,
                ));
            }
            if !context_index_disabled(indexes, InternalContextIndex::Status)
                && indexes.status_hash != 0
            {
                keys.push(context_index_key(
                    *tenant_hash,
                    "status",
                    indexes.status_hash,
                    indexes.scope_hash,
                ));
            }
            if !context_index_disabled(indexes, InternalContextIndex::Source)
                && indexes.source_hash != 0
            {
                keys.push(context_index_key(
                    *tenant_hash,
                    "source",
                    indexes.source_hash,
                    indexes.scope_hash,
                ));
            }
            if !context_index_disabled(indexes, InternalContextIndex::EventTimeBucket)
                && indexes.event_time_bucket_ms != 0
            {
                keys.push(context_index_key(
                    *tenant_hash,
                    "event_time_bucket",
                    indexes.event_time_bucket_ms,
                    indexes.scope_hash,
                ));
            }
            if !context_index_disabled(indexes, InternalContextIndex::Entity) {
                keys.extend(
                    indexes
                        .entity_hashes
                        .iter()
                        .copied()
                        .filter(|hash| *hash != 0)
                        .map(|entity_hash| {
                            context_index_key(
                                *tenant_hash,
                                "entity",
                                entity_hash,
                                indexes.scope_hash,
                            )
                        }),
                );
            }
            CommandObjectKeys::many(keys)
        }
        Command::ContextWriteIndexRef {
            tenant_hash,
            index_name,
            index_value_hash,
            time_bucket_ms,
            scope_hash,
            ..
        } => CommandObjectKeys::one(context_index_bucketed_key(
            *tenant_hash,
            index_name,
            *index_value_hash,
            *scope_hash,
            *time_bucket_ms,
        )),
        Command::ContextWritePackAudit { tenant_hash, audit } => {
            CommandObjectKeys::one(context_audit_key(*tenant_hash, audit.session_hash))
        }
        Command::ContextMarkSummaryDirty {
            tenant_hash,
            node_hash,
            ..
        } => CommandObjectKeys::one(context_dirty_key(*tenant_hash, *node_hash)),
        Command::ContextMarkEmbeddingDirty {
            tenant_hash,
            node_hash,
            ..
        } => CommandObjectKeys::one(context_embedding_dirty_key(*tenant_hash, *node_hash)),
        Command::ContextUpsertEntity {
            tenant_hash,
            entity,
        } => CommandObjectKeys::one(context_entity_key(
            *tenant_hash,
            entity.node_hash,
            entity.entity_hash,
        )),
        Command::ContextUpsertChildRef {
            tenant_hash,
            child_ref,
        } => CommandObjectKeys::one(context_child_key(*tenant_hash, child_ref.parent_hash)),
        Command::ContextSetNodeEmbedding {
            tenant_hash,
            node_hash,
            ..
        } => CommandObjectKeys::one(context_node_key(*tenant_hash, *node_hash)),
        Command::ContextQueryNodeEmbeddings {
            tenant_hash,
            node_hashes,
        } => CommandObjectKeys::many(
            node_hashes
                .iter()
                .map(|node_hash| context_node_key(*tenant_hash, *node_hash))
                .collect(),
        ),
        Command::ContextQueryNodeVectorProjections {
            tenant_hash,
            node_hashes,
        } => CommandObjectKeys::many(
            node_hashes
                .iter()
                .map(|node_hash| context_node_key(*tenant_hash, *node_hash))
                .collect(),
        ),
        Command::ContextUpsertSummary {
            tenant_hash,
            summary,
        } => CommandObjectKeys::one(context_summary_key(
            *tenant_hash,
            summary.node_hash,
            summary.level,
        )),
        Command::ContextWriteCompressionEvent { tenant_hash, event } => {
            CommandObjectKeys::one(context_compression_key(*tenant_hash, event.node_hash))
        }
        Command::ContextCompressEvents {
            tenant_hash,
            node_hash,
            ..
        } => CommandObjectKeys::one(context_compression_key(*tenant_hash, *node_hash)),
        Command::SequenceBatchQuery { .. }
        | Command::WindowReduceFanInRank { .. }
        | Command::WindowReduceRankBatch { .. }
        | Command::CommonTtl { .. }
        | Command::CommonExists { .. }
        | Command::StringGet { .. }
        | Command::StringLen { .. }
        | Command::StringGetRange { .. }
        | Command::HashGet { .. }
        | Command::HashMultiGet { .. }
        | Command::HashGetAll { .. }
        | Command::HashLen { .. }
        | Command::HashFieldExists { .. }
        | Command::SetMembers { .. }
        | Command::SetCard { .. }
        | Command::SetIsMember { .. }
        | Command::SetScan { .. }
        | Command::ZSetScan { .. }
        | Command::FeatureQuery { .. }
        | Command::FeatureQueryFiltered { .. }
        | Command::FeatureAggQuery { .. }
        | Command::FeatureProtoAggQuery { .. }
        | Command::FeatureReduceQuery { .. }
        | Command::SequenceQuery { .. }
        | Command::WindowReduceRank { .. }
        | Command::ControlStateCount { .. }
        | Command::ControlStateQuery { .. }
        | Command::ControlStateDetail { .. }
        | Command::ControlStateFamilyQuery { .. }
        | Command::ControlStateSelectionQuery { .. }
        | Command::ControlStateManager { .. }
        | Command::ControlStateDebug { .. }
        | Command::ContextGetNode { .. }
        | Command::ContextGetNodes { .. }
        | Command::ContextQueryEvents { .. }
        | Command::ContextQueryEventsByIds { .. }
        | Command::ContextQueryIndex { .. }
        | Command::ContextQueryIndexIntersection { .. }
        | Command::ContextQueryPackAudit { .. }
        | Command::ContextQuerySummaryDirty { .. }
        | Command::ContextQueryEmbeddingDirty { .. }
        | Command::ContextGetEntity { .. }
        | Command::ContextQueryEntities { .. }
        | Command::ContextQueryChildren { .. }
        | Command::ContextTraverseTree { .. }
        | Command::ContextQuerySummaries { .. }
        | Command::ContextQuerySummaryVectors { .. }
        | Command::ContextQueryCompressionEvents { .. }
        | Command::ContextResourceBlobBegin { .. }
        | Command::ContextResourceBlobAppend { .. }
        | Command::ContextResourceBlobCommit { .. }
        | Command::ContextResourceBlobPut { .. }
        | Command::ContextResourceBlobFetch { .. }
        | Command::ContextResourceBlobSweep { .. }
        | Command::ContextQueryNodeContext { .. } => CommandObjectKeys::many(Vec::new()),
    }
}

pub(super) fn command_updates_bucket_index_directly(command: &Command) -> bool {
    matches!(
        command,
        Command::CommonDelete { .. }
            // TTL edits leave blocks in place; lazy expiry uses the same filed deletion path.
            | Command::CommonExpire { .. }
            | Command::CommonPersist { .. }
            | Command::StringDelete { .. }
            | Command::StringSet { .. }
            | Command::StringSetEx { .. }
            | Command::StringSetConditional { .. }
            | Command::StringSetConditionalBatch { .. }
            | Command::StringIncrBy { .. }
            | Command::StringAppend { .. }
            | Command::HashSet { .. }
            | Command::HashMultiSet { .. }
            | Command::HashMultiSetWithTtl { .. }
            | Command::HashMultiSetIfTimestampOlder { .. }
            | Command::HashIncrBy { .. }
            | Command::HashDelete { .. }
            | Command::SetAdd { .. }
            | Command::SetRemove { .. }
            | Command::SetAddMany { .. }
            | Command::SetRemoveMany { .. }
            | Command::ListPush { .. }
            | Command::ListPop { .. }
            | Command::ListPushMany { .. }
            | Command::ListPopMany { .. }
            | Command::ListSet { .. }
            | Command::ListRemove { .. }
            | Command::ListTrim { .. }
            | Command::ZSetAdd { .. }
            | Command::ZSetAddMany { .. }
            | Command::ZSetRemoveMany { .. }
            | Command::ZSetRemove { .. }
            | Command::ZSetIncrBy { .. }
            | Command::ZSetCountAdjust { .. }
            | Command::ZSetPop { .. }
            | Command::ControlStateIncrement { .. }
            | Command::ControlStateIncrementWithOptions { .. }
            | Command::TemporalAggregateIncr { .. }
            | Command::ControlStateSet { .. }
            | Command::ControlStateSetAndGet { .. }
            | Command::ControlStateSetAndGetWithOptions { .. }
            // These file their blocks through `sync_bucket_index_object_blocks`, which maintains
            // exactly what a rebuild would recompute. Without them here the post-command path took
            // the rebuild branch on EVERY call: measured at twice the shard's block count per call,
            // so a one-point feature append into a 1,024-key store cost 12,717 allocations, none of
            // it about the point being appended.
            | Command::FeatureAppend { .. }
            | Command::FeatureAppendWithTtl { .. }
            | Command::FeatureAppendWithPolicy { .. }
            | Command::FeatureReplace { .. }
            | Command::WindowReduceRollup { .. }
            | Command::WindowReduceRemove { .. }
            | Command::FeatureDelete { .. }
            | Command::SequenceAdd { .. }
    )
}

/// True when a command mutates only state that no block backs.
///
/// The seen sets, the control-state change and selection maps, and the token buckets live outside the
/// block-backed models, and their durability rides the index-log `key_states` blobs rather than a block
/// entry. So a rebuild of the block index after one of these can only recompute what it already held.
///
/// This is deliberately NOT folded into `command_updates_bucket_index_directly`: these commands do
/// not update that index, and saying they do to skip the rebuild would make the predicate assert
/// something false. They need their own reason.
pub(super) fn command_writes_no_block(command: &Command) -> bool {
    matches!(
        command,
        Command::SeenCheck { .. }
            | Command::ControlStateChangeAdd { .. }
            | Command::ControlStateManagerWrite { .. }
            | Command::ControlStateExtremumWrite { .. }
            | Command::ControlStateChangeCountWrite { .. }
            | Command::ControlStateSelectionSet { .. }
            | Command::BucketTake { .. }
    )
}

pub(crate) fn is_write_command(command: &Command) -> bool {
    match command {
        // WRITES -- these mutate shard state.
        Command::TemporalAggregateIncr { .. } => true,
        Command::CommonDelete { .. } => true,
        Command::CommonExpire { .. } => true,
        Command::CommonPersist { .. } => true,
        Command::StringSet { .. } => true,
        Command::StringSetEx { .. } => true,
        Command::StringSetConditional { .. } => true,
        Command::StringSetConditionalBatch { .. } => true,
        Command::StringIncrBy { .. } => true,
        Command::StringAppend { .. } => true,
        Command::StringDelete { .. } => true,
        Command::HashSet { .. } => true,
        Command::HashMultiSet { .. } => true,
        Command::HashMultiSetWithTtl { .. } => true,
        Command::HashMultiSetIfTimestampOlder { .. } => true,
        Command::HashIncrBy { .. } => true,
        Command::HashDelete { .. } => true,
        Command::SetAdd { .. } => true,
        Command::SetAddMany { .. } => true,
        Command::ZSetAdd { .. } => true,
        Command::ZSetAddMany { .. } => true,
        Command::ZSetRemove { .. } => true,
        Command::ZSetRemoveMany { .. } => true,
        Command::SeenCheck { .. } => true,
        Command::BucketTake { .. } => true,
        Command::ZSetIncrBy { .. } => true,
        Command::ZSetCountAdjust { .. } => true,
        Command::ZSetPop { .. } => true,
        Command::ListPush { .. } => true,
        Command::ListPop { .. } => true,
        Command::ListPushMany { .. } => true,
        Command::ListPopMany { .. } => true,
        Command::ListSet { .. } => true,
        Command::ListRemove { .. } => true,
        Command::ListTrim { .. } => true,
        Command::SetRemove { .. } => true,
        Command::SetRemoveMany { .. } => true,
        Command::FeatureAppend { .. } => true,
        Command::FeatureAppendWithTtl { .. } => true,
        Command::FeatureAppendWithPolicy { .. } => true,
        Command::FeatureReplace { .. } => true,
        Command::FeatureDelete { .. } => true,
        Command::SequenceAdd { .. } => true,
        Command::WindowReduceRollup { .. } => true,
        Command::WindowReduceRemove { .. } => true,
        Command::ControlStateIncrement { .. } => true,
        Command::ControlStateIncrementWithOptions { .. } => true,
        Command::ControlStateChangeCountWrite { .. } => true,
        Command::ControlStateExtremumWrite { .. } => true,
        Command::ControlStateChangeAdd { .. } => true,
        Command::ControlStateSet { .. } => true,
        Command::ControlStateSetAndGet { .. } => true,
        Command::ControlStateSetAndGetWithOptions { .. } => true,
        Command::ControlStateSelectionSet { .. } => true,
        Command::ControlStateManagerWrite { .. } => true,
        Command::ContextResourceBlobBegin { .. } => true,
        Command::ContextResourceBlobAppend { .. } => true,
        Command::ContextResourceBlobCommit { .. } => true,
        Command::ContextResourceBlobPut { .. } => true,
        Command::ContextResourceBlobSweep { .. } => true,
        Command::ContextSetNodeEmbedding { .. } => true,
        Command::ContextUpsertNode { .. } => true,
        Command::ContextWriteEvent { .. } => true,
        Command::ContextWriteExtractedEvent { .. } => true,
        Command::ContextWriteIndexRef { .. } => true,
        Command::ContextWritePackAudit { .. } => true,
        Command::ContextMarkSummaryDirty { .. } => true,
        Command::ContextMarkEmbeddingDirty { .. } => true,
        Command::ContextUpsertEntity { .. } => true,
        Command::ContextUpsertChildRef { .. } => true,
        Command::ContextUpsertSummary { .. } => true,
        Command::ContextWriteCompressionEvent { .. } => true,
        Command::ContextCompressEvents { .. } => true,

        // READS -- these do not.
        Command::TemporalAggregateQuery { .. } => false,
        Command::LeaderEstablish { .. } => false,
        Command::RaftVoterChange { .. } => false,
        Command::CommonTtl { .. } => false,
        Command::CommonExists { .. } => false,
        Command::StringGet { .. } => false,
        Command::StringLen { .. } => false,
        Command::StringGetRange { .. } => false,
        Command::HashFieldExists { .. } => false,
        Command::HashGet { .. } => false,
        Command::HashMultiGet { .. } => false,
        Command::HashGetAll { .. } => false,
        Command::HashLen { .. } => false,
        Command::ZSetScore { .. } => false,
        Command::ZSetCard { .. } => false,
        Command::ZSetRange { .. } => false,
        Command::ZSetRangeByScore { .. } => false,
        Command::ZSetScan { .. } => false,
        Command::SeenCard { .. } => false,
        Command::BucketPeek { .. } => false,
        Command::ZSetRank { .. } => false,
        Command::ListRange { .. } => false,
        Command::ListLen { .. } => false,
        Command::SetMembers { .. } => false,
        Command::SetCard { .. } => false,
        Command::SetIsMember { .. } => false,
        Command::SetScan { .. } => false,
        Command::FeatureQuery { .. } => false,
        Command::FeatureQueryFiltered { .. } => false,
        Command::FeatureAggQuery { .. } => false,
        Command::FeatureProtoAggQuery { .. } => false,
        Command::FeatureReduceQuery { .. } => false,
        Command::SequenceQuery { .. } => false,
        Command::SequenceBatchQuery { .. } => false,
        Command::WindowReduceRank { .. } => false,
        Command::WindowReduceFanInRank { .. } => false,
        Command::WindowReduceRankBatch { .. } => false,
        Command::ControlStateCount { .. } => false,
        Command::ControlStateQuery { .. } => false,
        Command::ControlStateDetail { .. } => false,
        Command::ControlStateFamilyQuery { .. } => false,
        Command::ControlStateSelectionQuery { .. } => false,
        Command::ControlStateManager { .. } => false,
        Command::ControlStateDebug { .. } => false,
        Command::ContextQueryNodeEmbeddings { .. } => false,
        Command::ContextQueryNodeVectorProjections { .. } => false,
        Command::ContextResourceBlobFetch { .. } => false,
        Command::ContextGetNode { .. } => false,
        Command::ContextGetNodes { .. } => false,
        Command::ContextQueryEvents { .. } => false,
        Command::ContextQueryEventsByIds { .. } => false,
        Command::ContextQueryIndex { .. } => false,
        Command::ContextQueryIndexIntersection { .. } => false,
        Command::ContextQueryPackAudit { .. } => false,
        Command::ContextQuerySummaryDirty { .. } => false,
        Command::ContextQueryEmbeddingDirty { .. } => false,
        Command::ContextGetEntity { .. } => false,
        Command::ContextQueryEntities { .. } => false,
        Command::ContextQueryChildren { .. } => false,
        Command::ContextTraverseTree { .. } => false,
        Command::ContextQuerySummaries { .. } => false,
        Command::ContextQuerySummaryVectors { .. } => false,
        Command::ContextQueryCompressionEvents { .. } => false,
        Command::ContextQueryNodeContext { .. } => false,
    }
}

pub(super) fn admission_limits(
    shard_id: ShardId,
    write_command: bool,
    config: &Config,
    table_name: Option<&str>,
) -> Vec<AdmissionLimit> {
    let mut limits = Vec::new();
    // A configured qps of 0 means UNLIMITED on EVERY scope below, not deny-all. Zero is what
    // an unset knob reads as, so treating it as "refuse everything" turns an intended "no limit
    // here" into a total outage; denying traffic outright has its own controls.
    //
    // The filter has to stay uniform across the three scopes. It once guarded the shard knob
    // alone, so `write_qps: 0` meant no limit while `table_write_qps: 0` a few lines below denied
    // every write to that table -- two knobs of identical shape with opposite meanings.
    if let Some(limit) = (if write_command {
        config.write_qps
    } else {
        config.read_qps
    })
    .filter(|&limit| limit > 0)
    {
        limits.push(AdmissionLimit {
            scope: AdmissionScope::Shard(shard_id),
            limit,
            label: if write_command {
                "write_qps"
            } else {
                "read_qps"
            },
        });
    }
    if let Some(table_name) = table_name
        .map(str::trim)
        .filter(|table_name| !table_name.is_empty())
    {
        if let Some(limit) = (if write_command {
            config.table_write_qps
        } else {
            config.table_read_qps
        })
        .filter(|&limit| limit > 0)
        {
            limits.push(AdmissionLimit {
                scope: AdmissionScope::Table(table_name.to_string()),
                limit,
                label: if write_command {
                    "table_write_qps"
                } else {
                    "table_read_qps"
                },
            });
        }
    }
    if let Some(tenant_name) = config
        .tenant_name
        .as_deref()
        .map(str::trim)
        .filter(|tenant_name| !tenant_name.is_empty())
    {
        if let Some(limit) = (if write_command {
            config.tenant_write_qps
        } else {
            config.tenant_read_qps
        })
        .filter(|&limit| limit > 0)
        {
            limits.push(AdmissionLimit {
                scope: AdmissionScope::Tenant(tenant_name.to_string()),
                limit,
                label: if write_command {
                    "tenant_write_qps"
                } else {
                    "tenant_read_qps"
                },
            });
        }
    }
    limits
}

pub(super) fn reset_admission_window(admission: &mut AdmissionState, now_sec: u64) {
    if admission.window_epoch_sec != now_sec {
        admission.window_epoch_sec = now_sec;
        admission.read_count = 0;
        admission.write_count = 0;
    }
}

pub(super) fn admission_count(admission: &mut AdmissionState, write_command: bool) -> &mut u64 {
    if write_command {
        &mut admission.write_count
    } else {
        &mut admission.read_count
    }
}

pub(super) fn now_epoch_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or_default()
}

/// The page bound of a set or sorted-set scan: between 1 and 10,000 members.
///
/// ONE HOME, ASKED FROM TWO PLACES. [`validate_command_preconditions`] asks it on the ordinary path,
/// and the read fast path asks it before answering a scan from the resident map. The fast path
/// answers these scans itself, so before it asked, a page of any size was served under the shared
/// lock and a page of 0 came back empty instead of refused.
pub(super) fn scan_limit_error(command: &Command) -> Option<Status> {
    match command {
        Command::SetScan { limit, .. } if *limit == 0 || *limit > 10_000 => Some(Status::error(
            "invalid_argument",
            "set scan limit must be between 1 and 10000",
        )),
        Command::ZSetScan { limit, .. } if *limit == 0 || *limit > 10_000 => Some(Status::error(
            "invalid_argument",
            "zset scan limit must be between 1 and 10000",
        )),
        _ => None,
    }
}

pub(super) fn validate_command_preconditions(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &ShardState,
    command: &Command,
) -> Result<(), Status> {
    match command {
        Command::TemporalAggregateIncr {
            key,
            metric,
            bucket_width_ms,
            dimensions,
            ..
        } => {
            if key.is_empty() || metric.is_empty() {
                return Err(Status::error(
                    "invalid_argument",
                    "key and metric must be non-empty",
                ));
            }
            if *bucket_width_ms == 0 {
                return Err(Status::error(
                    "invalid_argument",
                    "bucket_width_ms must be non-zero",
                ));
            }
            if dimensions.len() > crate::types::MAX_SET_MEMBERS_PER_COMMAND {
                return Err(Status::error("invalid_argument", "too many dimensions"));
            }
        }
        Command::TemporalAggregateQuery {
            key,
            metric,
            bucket_width_ms,
            start_ms,
            end_ms,
            dimensions,
            ..
        } => {
            if key.is_empty() || metric.is_empty() {
                return Err(Status::error(
                    "invalid_argument",
                    "key and metric must be non-empty",
                ));
            }
            if *bucket_width_ms == 0 {
                return Err(Status::error(
                    "invalid_argument",
                    "bucket_width_ms must be non-zero",
                ));
            }
            if *end_ms <= *start_ms {
                return Err(Status::error(
                    "invalid_argument",
                    "end_ms must be greater than start_ms",
                ));
            }
            if dimensions.len() > crate::types::MAX_SET_MEMBERS_PER_COMMAND {
                return Err(Status::error("invalid_argument", "too many dimensions"));
            }
        }

        Command::ListPushMany { members, .. }
            if members.is_empty() || members.len() > crate::types::MAX_LIST_ELEMENTS_PER_COMMAND =>
        {
            return Err(Status::error(
                "invalid_argument",
                format!(
                    "a list push names between 1 and {} elements, not {}",
                    crate::types::MAX_LIST_ELEMENTS_PER_COMMAND,
                    members.len()
                ),
            ));
        }
        Command::ListPopMany { count, .. }
            if *count == 0 || *count > crate::types::MAX_LIST_ELEMENTS_PER_COMMAND =>
        {
            return Err(Status::error(
                "invalid_argument",
                format!(
                    "a list pop takes between 1 and {} elements, not {}",
                    crate::types::MAX_LIST_ELEMENTS_PER_COMMAND,
                    count
                ),
            ));
        }
        Command::ZSetAddMany { members, .. }
            if members.is_empty() || members.len() > crate::types::MAX_ZSET_MEMBERS_PER_COMMAND =>
        {
            return Err(Status::error(
                "invalid_argument",
                format!(
                    "a sorted set command names between 1 and {} members, not {}",
                    crate::types::MAX_ZSET_MEMBERS_PER_COMMAND,
                    members.len()
                ),
            ));
        }
        Command::ZSetRemoveMany { members, .. }
            if members.is_empty() || members.len() > crate::types::MAX_ZSET_MEMBERS_PER_COMMAND =>
        {
            return Err(Status::error(
                "invalid_argument",
                format!(
                    "a sorted set command names between 1 and {} members, not {}",
                    crate::types::MAX_ZSET_MEMBERS_PER_COMMAND,
                    members.len()
                ),
            ));
        }
        Command::SetAddMany { members, .. } | Command::SetRemoveMany { members, .. }
            if members.is_empty() || members.len() > crate::types::MAX_SET_MEMBERS_PER_COMMAND =>
        {
            return Err(Status::error(
                "invalid_argument",
                format!(
                    "a set command names between 1 and {} members, not {}",
                    crate::types::MAX_SET_MEMBERS_PER_COMMAND,
                    members.len()
                ),
            ));
        }
        Command::ControlStateChangeAdd { values, .. }
            if values.len() > crate::types::MAX_SET_MEMBERS_PER_COMMAND =>
        {
            return Err(Status::error(
                "invalid_argument",
                format!(
                    "a distinct write names at most {} members, not {}",
                    crate::types::MAX_SET_MEMBERS_PER_COMMAND,
                    values.len()
                ),
            ));
        }
        Command::ControlStateChangeCountWrite { value, .. } => {
            if value.len() > crate::types::CONTROL_STATE_CHANGE_VALUE_MAX_BYTES {
                return Err(Status::error(
                    "invalid_argument",
                    format!(
                        "a change-counting write's value is {} bytes; the limit is {}",
                        value.len(),
                        crate::types::CONTROL_STATE_CHANGE_VALUE_MAX_BYTES
                    ),
                ));
            }
        }
        Command::ControlStateManagerWrite { op_type, field_list, .. } => {
            if op_type != "DEL" {
                return Err(Status::error(
                    "invalid_argument",
                    format!("control-state manager write op {op_type:?} is not known; only DEL is implemented"),
                ));
            }
            if field_list.is_empty() {
                return Err(Status::error("invalid_argument", "field list is empty"));
            }
        }
        Command::SetScan { .. } | Command::ZSetScan { .. } => {
            if let Some(status) = scan_limit_error(command) {
                return Err(status);
            }
        }
        Command::HashMultiSetIfTimestampOlder {
            timestamp_nanos, ..
        } if !(0..1_000_000_000).contains(timestamp_nanos) => {
            return Err(Status::error(
                "invalid_argument",
                "timestamp_nanos must be between 0 and 999999999",
            ));
        }
        // A ranked cell read is refused at admission for everything that needs no sample: the
        // bounds, the window, the score parameters. Names are checked against the key's header when
        // the read runs.
        Command::WindowReduceRank { spec, .. } => {
            if let Err(why) = super::window_reduce_rank::validate_spec(spec) {
                return Err(Status::error("invalid_argument", why));
            }
        }
        // A batch is refused at admission for how many reads it carries and for any one read a
        // single-key read would be refused for (its member set, anchor and quota included): the
        // whole request, before any key is read.
        Command::WindowReduceRankBatch { queries } => {
            if let Err(why) = super::window_reduce_fan_in::validate_batch(queries) {
                return Err(Status::error("invalid_argument", why));
            }
        }
        // A fan-in read is refused at admission for what needs no sample too: how many keys,
        // a key named twice (it would count twice), and everything a one-key read is refused for.
        Command::WindowReduceFanInRank { keys, spec } => {
            if let Err(why) = super::window_reduce_fan_in::validate_keys(keys) {
                return Err(Status::error("invalid_argument", why));
            }
            if let Err(why) = super::window_reduce_rank::validate_spec(spec) {
                return Err(Status::error("invalid_argument", why));
            }
        }
        // Expiry checks here use the SAME replay-aware clock as the executor's
        // `remove_if_expired`. Validation runs only on the leader today, where the two
        // clocks coincide, so this changes no production behaviour. It removes a split
        // that would matter the moment anything validates during replay: deciding
        // "is this key expired" against the restart clock is what makes a replayed
        // command fail its precondition and abort a shard load.
        Command::CommonExpire { key, .. } => {
            if shard
                .expires_at_ms()
                .get(key.as_str())
                .map(|expires_at| *expires_at <= resolve_now_ms())
                .unwrap_or(false)
                || !record_exists(shard, key)
            {
                return Err(Status::error("not_found", "key not found"));
            }
        }
        Command::FeatureReduceQuery { reducer, scale, .. } => {
            if let Err(error) = super::window_aggregate::check_typed(reducer, *scale) {
                return Err(Status::error("invalid_argument", error.0));
            }
        }
        Command::FeatureAppend { key, points }
        | Command::FeatureAppendWithTtl { key, points, .. } => {
            let current = shard
                .features()
                .get(&key[..])
                .map(|series| series.len())
                .unwrap_or(0);
            if current.saturating_add(points.len()) > FEATURE_ADD_HARD_MAX_SIZE {
                return Err(Status::error(
                    "invalid_argument",
                    format!("{key} size bigger than {FEATURE_ADD_HARD_MAX_SIZE}"),
                ));
            }
        }
        Command::FeatureAppendWithPolicy {
            key,
            points,
            policy,
            retry_token,
        } => {
            if *policy == FeatureWritePolicy::Block {
                return Err(Status::error("invalid_argument", "Invalid write policy"));
            }
            // A token means something to the merge only: under any other policy it would be
            // silently ignored, and a client that believed its retry was protected would not be.
            if retry_token.is_some() && *policy != FeatureWritePolicy::MergeReduce {
                return Err(Status::error(
                    "invalid_argument",
                    "a retry token needs the merge-reduce policy",
                ));
            }
            // A key past its deadline reads as absent, as it does everywhere else.
            let expired = shard
                .expires_at_ms()
                .get(key.as_str())
                .map(|expires_at| *expires_at <= resolve_now_ms())
                .unwrap_or(false);
            // A REPLAY IS ADMITTED BEFORE ANYTHING ELSE IS CHECKED. It will write nothing and answer
            // the receipt the first application landed, so the ceiling and the merge, which a
            // request that is applied again must pass, have nothing to say about it: a retry of a
            // request that was accepted is never refused for what the key has grown into since.
            let replay = !expired
                && retry_token.is_some_and(|token| {
                    shard.features().get(&key[..]).is_some_and(|series| series.len() > 0)
                        && matches!(
                            shard
                                .retry_ring(key)
                                .map(|ring| ring.admit(token)),
                            Some(crate::engine::cell_retry_ring::Admission::Replay(_))
                        )
                });
            let current = shard
                .features()
                .get(&key[..])
                .map(|series| series.len())
                .unwrap_or(0);
            if !replay && current.saturating_add(points.len()) > FEATURE_ADD_HARD_MAX_SIZE {
                return Err(Status::error(
                    "invalid_argument",
                    format!("{key} size bigger than {FEATURE_ADD_HARD_MAX_SIZE}"),
                ));
            }
            // Merge-reduce is refused HERE, like `Block`, so a bad request writes nothing and
            // reaches no log. The merged cells are left for the plan execution makes next, which
            // takes them only if nothing they were made from has changed (see the module note).
            if *policy == FeatureWritePolicy::MergeReduce && !replay {
                let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                crate::engine::cell_merge_append::plan_cell_merge(
                    cache,
                    block_store,
                    shard_id,
                    shard.features().get(&key[..]).filter(|_| !expired),
                    shard.sample_tails(key),
                    key,
                    crate::engine::hashing::block_routing_bucket(
                        key,
                        start_routing_bucket,
                        end_routing_bucket,
                    ),
                    points,
                    crate::engine::cell_merge_append::PlanOutput::CountOnly,
                )?;
            }
        }
        // A rollup is refused HERE, before the log, like a merge-reduce append: the plan reads the
        // samples below the cutoff and runs the pure rollup, so a name the key does not declare,
        // a bucket over the sample limit and a sample that is not a cell sample all write
        // nothing. The plan is thrown away; execution plans again (see `window_reduce_rollup_apply`).
        Command::WindowReduceRollup { key, spec } => {
            let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
            // A key past its deadline reads as absent, as it does everywhere else.
            let expired = shard
                .expires_at_ms()
                .get(key.as_str())
                .map(|expires_at| *expires_at <= resolve_now_ms())
                .unwrap_or(false);
            crate::engine::window_reduce_rollup_apply::plan_window_reduce_rollup(
                cache,
                block_store,
                shard_id,
                shard.features().get(&key[..]).filter(|_| !expired),
                shard.sample_tails(key),
                key,
                crate::engine::hashing::block_routing_bucket(key, start_routing_bucket, end_routing_bucket),
                spec,
            )?;
        }
        // A removal is refused HERE, before the log, as a rollup is: the plan counts the samples
        // inside the window, reads them and selects the cells, so a name the key does not declare,
        // a window over the sample limit and a sample that is not a cell sample all write
        // nothing. The plan is thrown away; execution plans again (see `window_reduce_remove_apply`).
        Command::WindowReduceRemove { key, spec } => {
            let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
            let expired = shard
                .expires_at_ms()
                .get(key.as_str())
                .map(|expires_at| *expires_at <= resolve_now_ms())
                .unwrap_or(false);
            crate::engine::window_reduce_remove_apply::plan_window_reduce_remove(
                cache,
                block_store,
                shard_id,
                shard.features().get(&key[..]).filter(|_| !expired),
                shard.sample_tails(key),
                key,
                crate::engine::hashing::block_routing_bucket(key, start_routing_bucket, end_routing_bucket),
                spec,
            )?;
        }
        Command::FeatureReplace { key, points, .. } => {
            let current = shard
                .features()
                .get(&key[..])
                .map(|series| series.len())
                .unwrap_or(0);
            if current.saturating_add(points.len()) > FEATURE_ADD_HARD_MAX_SIZE {
                return Err(Status::error(
                    "invalid_argument",
                    format!("{key} size bigger than {FEATURE_ADD_HARD_MAX_SIZE}"),
                ));
            }
        }
        // THE SAME SERIES, SO THE SAME CEILING. `SequenceAdd` appends into `features` exactly as
        // the three arms above do -- `execute_on_shard` reaches for `features_mut()` under both
        // names -- but it was not in this block, so the ceiling the other three enforce was
        // reachable around: a key the feature commands refuse to grow could be grown past it by
        // sending rows instead of points.
        //
        // The cost of the omission is not only the ceiling. Validation runs BEFORE execution, so a
        // refused command writes nothing; an accepted one serialises every row to JSON and appends
        // a block per row before `trim_timestamped_series` discards everything past
        // `feature_max_size`. An unbounded batch therefore bought an unbounded amount of durable
        // work for data that does not survive the same command.
        Command::SequenceAdd { key, rows } => {
            let current = shard
                .features()
                .get(&key[..])
                .map(|series| series.len())
                .unwrap_or(0);
            if current.saturating_add(rows.len()) > FEATURE_ADD_HARD_MAX_SIZE {
                return Err(Status::error(
                    "invalid_argument",
                    format!("{key} size bigger than {FEATURE_ADD_HARD_MAX_SIZE}"),
                ));
            }
        }
        Command::ContextUpsertNode { tenant_hash, node } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_node(node)?;
        }
        Command::ContextSetNodeEmbedding {
            tenant_hash,
            node_hash,
            vector,
            ..
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(*node_hash != 0, "node_hash is required")?;
            validate_context_embedding_vector("vector", vector)?;
        }
        Command::ContextGetNode {
            tenant_hash,
            node_hash,
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(*node_hash != 0, "node_hash is required")?;
        }
        Command::ContextGetNodes {
            tenant_hash,
            node_hashes,
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(!node_hashes.is_empty(), "node_hashes are required")?;
            validate_context_id_count("node_hashes", node_hashes.len())?;
            for node_hash in node_hashes {
                validate_context_required(*node_hash != 0, "node_hash is required")?;
            }
        }
        Command::ContextQueryNodeEmbeddings {
            tenant_hash,
            node_hashes,
        }
        | Command::ContextQueryNodeVectorProjections {
            tenant_hash,
            node_hashes,
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_id_count("node_hashes", node_hashes.len())?;
        }
        Command::ContextQuerySummaryVectors {
            tenant_hash,
            node_hashes,
            level,
            as_of_ms,
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(!node_hashes.is_empty(), "node_hashes are required")?;
            validate_context_required(*level != 0, "level is required")?;
            validate_context_required(*as_of_ms != 0, "as_of_ms is required")?;
            validate_context_id_count("node_hashes", node_hashes.len())?;
            for node_hash in node_hashes {
                validate_context_required(*node_hash != 0, "node_hash is required")?;
            }
        }
        Command::ContextWriteEvent {
            tenant_hash,
            node_hash,
            event,
            ..
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(*node_hash != 0, "node_hash is required")?;
            validate_context_event(event)?;
        }
        Command::ContextWriteExtractedEvent {
            tenant_hash,
            node_hash,
            event,
            indexes,
            ..
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(*node_hash != 0, "node_hash is required")?;
            validate_context_event(event)?;
            validate_context_extracted_indexes(event, indexes)?;
        }
        Command::ContextQueryEvents {
            tenant_hash,
            node_hash,
            start_time_ms,
            end_time_ms,
            limit,
            max_scan,
            kinds,
            statuses,
            min_confidence,
            min_importance,
            ..
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(*node_hash != 0, "node_hash is required")?;
            validate_context_limit(*limit)?;
            validate_context_limit(*max_scan)?;
            validate_context_range(*start_time_ms, *end_time_ms)?;
            validate_context_filters(kinds, statuses, *min_confidence, *min_importance)?;
        }
        Command::ContextQueryEventsByIds {
            tenant_hash,
            node_hash,
            event_id_hashes,
            limit,
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(*node_hash != 0, "node_hash is required")?;
            validate_context_required(!event_id_hashes.is_empty(), "event ids are required")?;
            validate_context_id_count("event_id_hashes", event_id_hashes.len())?;
            validate_context_limit(*limit)?;
            for event_id_hash in event_id_hashes {
                validate_context_required(*event_id_hash != 0, "event id is required")?;
            }
        }
        Command::ContextWriteIndexRef {
            tenant_hash,
            index_name,
            index_value_hash,
            event_time_ms,
            index_ref,
            ..
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_index_name(index_name)?;
            validate_context_required(*index_value_hash != 0, "index_value_hash is required")?;
            validate_context_required(*event_time_ms != 0, "event_time_ms is required")?;
            validate_context_timestamp(*event_time_ms)?;
            validate_context_index_ref(index_ref)?;
        }
        Command::ContextQueryIndex {
            tenant_hash,
            index_name,
            index_value_hash,
            time_bucket_ms,
            start_time_ms,
            end_time_ms,
            limit,
            ..
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_index_name(index_name)?;
            validate_context_required(*index_value_hash != 0, "index_value_hash is required")?;
            validate_context_limit(*limit)?;
            validate_context_range(*start_time_ms, *end_time_ms)?;
        }
        Command::ContextQueryIndexIntersection {
            tenant_hash,
            predicates,
            limit,
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(!predicates.is_empty(), "predicates are required")?;
            if predicates.len() > CONTEXT_MAX_FILTER_VALUES {
                return Err(Status::error("invalid_argument", "too many predicates"));
            }
            validate_context_limit(*limit)?;
            for predicate in predicates {
                validate_context_index_lookup(predicate)?;
            }
        }
        Command::ContextWritePackAudit { tenant_hash, audit } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_pack_audit(audit)?;
        }
        Command::ContextQueryPackAudit {
            tenant_hash,
            session_hash,
            start_time_ms,
            end_time_ms,
            limit,
            ..
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(*session_hash != 0, "session_hash is required")?;
            validate_context_limit(*limit)?;
            validate_context_range(*start_time_ms, *end_time_ms)?;
        }
        Command::ContextMarkSummaryDirty {
            tenant_hash,
            node_hash,
            event_time_ms,
            reason,
            propagate_depth,
            ..
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_dirty_node(*node_hash, *event_time_ms, *reason, *propagate_depth)?;
        }
        Command::ContextQuerySummaryDirty {
            tenant_hash,
            node_hash,
            start_time_ms,
            end_time_ms,
            limit,
            ..
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(*node_hash != 0, "node_hash is required")?;
            validate_context_limit(*limit)?;
            validate_context_range(*start_time_ms, *end_time_ms)?;
        }
        Command::ContextMarkEmbeddingDirty {
            tenant_hash,
            node_hash,
            event_time_ms,
            reason,
            propagate_depth,
            ..
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_dirty_node(*node_hash, *event_time_ms, *reason, *propagate_depth)?;
        }
        Command::ContextQueryEmbeddingDirty {
            start_time_ms,
            end_time_ms,
            limit,
            ..
        } => {
            // Both node_hash == 0 (all pending nodes) and tenant_hash == 0 (all
            // tenants on the shard) are permitted: together they are the drainer's
            // O(pending) all-pending scan.
            validate_context_limit(*limit)?;
            validate_context_range(*start_time_ms, *end_time_ms)?;
        }
        Command::ContextUpsertEntity {
            tenant_hash,
            entity,
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_entity(entity)?;
        }
        Command::ContextGetEntity {
            tenant_hash,
            node_hash,
            entity_hash,
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(*node_hash != 0, "node_hash is required")?;
            validate_context_required(*entity_hash != 0, "entity_hash is required")?;
        }
        Command::ContextQueryEntities {
            tenant_hash,
            node_hash,
            entity_hashes,
            limit,
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(*node_hash != 0, "node_hash is required")?;
            validate_context_limit(*limit)?;
            if entity_hashes.len() > CONTEXT_MAX_LIMIT {
                return Err(Status::error(
                    "invalid_argument",
                    "entity_hashes exceeds maximum",
                ));
            }
            if entity_hashes.iter().any(|hash| *hash == 0) {
                return Err(Status::error(
                    "invalid_argument",
                    "entity_hashes must be non-zero",
                ));
            }
        }
        Command::ContextUpsertChildRef {
            tenant_hash,
            child_ref,
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_child_ref(child_ref)?;
        }
        Command::ContextQueryChildren {
            tenant_hash,
            parent_hash,
            limit,
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(*parent_hash != 0, "parent_hash is required")?;
            validate_context_limit(*limit)?;
        }
        Command::ContextTraverseTree {
            tenant_hash,
            start_node_hash,
            query_vector,
            max_depth,
            top_k_per_depth,
            max_children_scored_per_parent,
            max_candidate_nodes,
            ..
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(*start_node_hash != 0, "start_node_hash is required")?;
            validate_context_required(!query_vector.is_empty(), "query_vector is required")?;
            validate_context_embedding_vector("query_vector", query_vector)?;
            if max_depth.unwrap_or_default() > CONTEXT_MAX_TRAVERSAL_DEPTH {
                return Err(Status::error(
                    "invalid_argument",
                    "max_depth exceeds maximum",
                ));
            }
            for limit in [
                *top_k_per_depth,
                *max_children_scored_per_parent,
                *max_candidate_nodes,
            ] {
                validate_context_limit(limit)?;
            }
        }
        Command::ContextUpsertSummary {
            tenant_hash,
            summary,
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_summary(summary)?;
        }
        Command::ContextQuerySummaries {
            tenant_hash,
            node_hash,
            level,
            as_of_ms,
            limit,
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(*node_hash != 0, "node_hash is required")?;
            validate_context_required(*level != 0, "level is required")?;
            validate_context_required(*as_of_ms != 0, "as_of_ms is required")?;
            validate_context_timestamp(*as_of_ms)?;
            validate_context_limit(*limit)?;
        }
        Command::ContextWriteCompressionEvent { tenant_hash, event } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_compression_event(event)?;
        }
        Command::ContextQueryCompressionEvents {
            tenant_hash,
            node_hashes,
            start_time_ms,
            end_time_ms,
            limit,
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_limit(*limit)?;
            validate_context_range(*start_time_ms, *end_time_ms)?;
            if node_hashes.len() > CONTEXT_MAX_FILTER_VALUES {
                return Err(Status::error("invalid_argument", "too many node_hashes"));
            }
        }
        Command::ContextCompressEvents {
            tenant_hash,
            node_hash,
            source_start_ms,
            source_end_ms,
            compressed_time_ms,
            max_source_events,
            min_confidence,
            min_importance,
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(*node_hash != 0, "node_hash is required")?;
            validate_context_range(*source_start_ms, *source_end_ms)?;
            validate_context_limit(*max_source_events)?;
            validate_context_score("min_confidence", *min_confidence)?;
            validate_context_score("min_importance", *min_importance)?;
            if *compressed_time_ms != 0 {
                validate_context_timestamp(*compressed_time_ms)?;
            }
        }
        Command::ContextQueryNodeContext {
            tenant_hash,
            node_hash,
            summary_level,
            as_of_ms,
            cold_start_time_ms,
            cold_end_time_ms,
            compression_limit,
        } => {
            validate_context_required(*tenant_hash != 0, "tenant_hash is required")?;
            validate_context_required(*node_hash != 0, "node_hash is required")?;
            validate_context_required(*as_of_ms != 0, "as_of_ms is required")?;
            validate_context_timestamp(*as_of_ms)?;
            if summary_level.unwrap_or(1) == 0 {
                return Err(Status::error(
                    "invalid_argument",
                    "summary_level is required",
                ));
            }
            validate_context_limit(*compression_limit)?;
            if *cold_start_time_ms != 0 || *cold_end_time_ms != 0 {
                validate_context_range(*cold_start_time_ms, *cold_end_time_ms)?;
            }
        }
        _ => {}
    }

    if let Command::HashIncrBy {
        key,
        field,
        increment,
    } = command
    {
        if shard
            .expires_at_ms()
            .get(key.as_str())
            .map(|expires_at| *expires_at <= resolve_now_ms())
            .unwrap_or(false)
        {
            return Ok(());
        }
        let Some(bytes) = shard
            .bucket_index.hashes
            .get(key)
            .and_then(|entries| entries.get(field))
            .and_then(|address| {
                let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
                read_block_bytes(
                    cache,
                    block_store,
                    shard_id,
                    address,
                    BlockIdentity::of(shard_id, "hash", key, Some(field.as_str())),
                    Some(crate::engine::hashing::block_routing_bucket(
                        key,
                        start_routing_bucket,
                        end_routing_bucket,
                    )),
                )
            })
        else {
            return 0_i64
                .checked_add(*increment)
                .map(|_| ())
                .ok_or_else(|| Status::error("out_of_range", "hash increment overflows i64"));
        };
        let current = parse_i64(&bytes)
            .ok_or_else(|| Status::error("unmatched", "hash value is not an integer"))?;
        current
            .checked_add(*increment)
            .map(|_| ())
            .ok_or_else(|| Status::error("out_of_range", "hash increment overflows i64"))?;
    }
    if let Command::StringIncrBy { key, increment } = command {
        // A lapsed key is about to be collected, so the stored bytes are not the caller's to be
        // refused over: the increment starts from nothing, as the hash one does above.
        if shard
            .expires_at_ms()
            .get(key.as_str())
            .map(|expires_at| *expires_at <= resolve_now_ms())
            .unwrap_or(false)
        {
            return Ok(());
        }
        // The reader `StringGet` uses, so the value refused here is the value a read returns.
        let current = match read_bucket_index_value(cache, block_store, shard_id, shard, "string", key, None) {
            None => 0_i64,
            Some(bytes) => parse_i64(&bytes)
                .ok_or_else(|| Status::error("unmatched", "value is not an integer"))?,
        };
        current.checked_add(*increment).ok_or_else(|| {
            Status::error("out_of_range", "increment or decrement would overflow")
        })?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/series_cache.rs"]
mod series_cache_tests;

#[cfg(test)]
#[path = "tests/hash_invalidation_keys.rs"]
mod hash_invalidation_key_tests;
