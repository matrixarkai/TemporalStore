// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

#[path = "bucket_summary_entries.rs"]
mod captured_entries;
use captured_entries::CapturedEntries;
use super::storage_reporting::{BucketSummaryMetadata, BucketDumpSequenceAnnotation};

/// An owned, short-lived capture. It holds neither a shard guard nor mutable engine data.
pub(super) struct BucketSummarySnapshot {
    shard_id: ShardId,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    metadata: BucketSummaryMetadata,
    entries: CapturedEntries,
    with_digests: bool,
    dump_sequence: Option<BucketDumpSequenceAnnotation>,
}

impl BucketSummarySnapshot {
    pub(super) fn finish(
        self,
    ) -> (
        Vec<BucketStorageSummary>,
        BTreeMap<u32, BucketFingerprintDigest>,
    ) {
        let Self {
            shard_id,
            start_routing_bucket,
            end_routing_bucket,
            metadata,
            entries,
            with_digests,
            dump_sequence,
        } = self;
        // Identity resolution, folding and hashing use only immutable captured values.
        // No engine lock or full dump index image is available here.
        let (summaries, digests) = if with_digests {
            let entries = entries.finish();
            let summaries = metadata.summaries_from_entries(
                start_routing_bucket, end_routing_bucket, &entries);
            let digests = bucket_generation_digests_from_entries(shard_id, &entries);
            (summaries, digests)
        } else {
            let summaries = metadata.summaries_from_visit(
                start_routing_bucket, end_routing_bucket,
                |consume| entries.visit(|entry| consume(&entry)),
            );
            (summaries, BTreeMap::new())
        };
        let summaries = match dump_sequence {
            Some(annotation) => annotation.apply(summaries),
            None => summaries,
        };
        (summaries, digests)
    }
}

#[cfg(test)]
thread_local! {
    /// How many whole-shard summary listings this thread took. A listing holds the shard's read for
    /// every ref holder it has, so a path that must not list the shard asserts this did not move.
    pub(super) static SUMMARY_LISTINGS_FOR_TEST: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl TemporalEngine {
    pub(super) fn capture_bucket_storage_summaries(
        &self,
        shard_id: ShardId,
        with_digests: bool,
    ) -> Option<BucketSummarySnapshot> {
        #[cfg(test)]
        SUMMARY_LISTINGS_FOR_TEST.with(|count| count.set(count.get() + 1));
        let (start, end, entries, metadata) = self.shards.with_state(shard_id, |state| {
        let shard = state?;
        let info = self
            .infos
            .read()
            .expect("info lock poisoned")
            .get(&shard_id)
            .cloned();
        let start = info
            .as_ref()
            .map(|info| info.start_routing_bucket)
            .unwrap_or_default();
        let end = info
            .as_ref()
            .map(|info| info.end_routing_bucket)
            .unwrap_or(u32::MAX);
        let slot_refs = shard.bucket_index.objects.values().flat_map(|table| {
            table
                .iter()
                .filter_map(|(key, slot)| slot.refs().map(|refs| (Arc::clone(key), refs.clone())))
        });
        let lookup_refs = shard
            .bucket_index
            .object_block_lookup
            .iter()
            .map(|(_, key, refs)| (Arc::clone(key), refs.clone()));
        let row_refs = shard.bucket_index.hashes.rows_holding_refs()
            .chain(shard.bucket_index.sets.rows_holding_refs())
            .chain(shard.bucket_index.zsets.rows_holding_refs())
            .chain(shard.bucket_index.lists.rows_holding_refs())
            .map(|(key, refs)| (Arc::clone(key), refs.clone()));
        let entries = CapturedEntries::capture(shard, slot_refs.chain(lookup_refs).chain(row_refs));
        let metadata = BucketSummaryMetadata::capture(shard);
        Some((start, end, entries, metadata))
        })?;
        // Manifest I/O stays outside the owner guard, as on the current reporting path.
        // Keep only its scalar annotation, not the full image, while finishing the capture.
        let dump_sequence = latest_bucket_dump_manifest_shared_at(&self.index_dir, shard_id)
            .map(|manifest| BucketDumpSequenceAnnotation::capture(&manifest));
        Some(BucketSummarySnapshot {
            shard_id,
            start_routing_bucket: start,
            end_routing_bucket: end,
            metadata,
            entries,
            with_digests,
            dump_sequence,
        })
    }
}

#[cfg(test)]
#[path = "bucket_summary_snapshot_tests.rs"]
mod tests;
