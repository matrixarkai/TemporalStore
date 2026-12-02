// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

pub(super) const MAX_DELETION_ITEMS: usize = 256;
const TARGET_DELETION_BYTES: usize = 256 << 10;

#[cfg(test)]
#[path = "maintenance_log_tests.rs"]
mod tests;

#[cfg(test)]
thread_local! {
    static FAIL_APPEND_AFTER: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    pub(crate) static MAINTENANCE_DELETION_LEAVES_ITS_BUCKETS_UNCLAIMED_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

pub(super) struct MaintenanceDeletion {
    records: Vec<String>,
}

/// Owned names for one exclusive deletion-only run. Existing handles cannot be renamed or added
/// during the run, so each bucket's names remain valid across its separately logged frames.
#[derive(Default)]
pub(super) struct DeletionIdentityBatch {
    names: BTreeMap<u32, HashMap<u64, Arc<str>>>,
    reused_buckets: BTreeSet<u32>,
}

impl DeletionIdentityBatch {
    fn for_deletions(shard: &ShardState, deletions: &[MaintenanceDeletion]) -> Self {
        // Without a retained lookup, target selection falls back to all buckets. Do not repeat
        // that fallback during planning, and do not cache names with no proven reuse.
        if shard.bucket_index.names_no_object_blocks() {
            return Self::default();
        }
        let mut counts = BTreeMap::<u32, usize>::new();
        let mut seen = std::collections::HashSet::new();
        for key in deletions.iter().flat_map(|deletion| &deletion.records) {
            if !seen.insert(key.as_str()) {
                continue;
            }
            for bucket in bucket_index_target_buckets_for_object_key(shard, key) {
                *counts.entry(bucket).or_default() += 1;
            }
        }
        Self {
            names: BTreeMap::new(),
            reused_buckets: counts
                .into_iter()
                .filter_map(|(bucket, count)| (count > 1).then_some(bucket))
                .collect(),
        }
    }

    pub(super) fn reuses_bucket(&self, routing_bucket: u32) -> bool {
        self.reused_buckets.contains(&routing_bucket)
    }

    pub(super) fn capture_bucket(&mut self, shard: &ShardState, routing_bucket: u32) {
        if !self.reuses_bucket(routing_bucket) || self.names.contains_key(&routing_bucket) {
            return;
        }
        let Some(bucket) = shard.bucket_index.bucket_map.get(&routing_bucket) else {
            return;
        };
        let keys = state::BlockKeysByPosition::from_homes_for_owned_buckets(
            &shard.bucket_index.objects,
            &shard.bucket_index.object_block_lookup,
            &shard.bucket_index.hashes,
            &shard.bucket_index.sets,
            &shard.bucket_index.zsets,
            &shard.bucket_index.lists,
            shard.bucket_index.bucket_owners.get(),
            &[routing_bucket],
        );
        self.names
            .insert(routing_bucket, state::block_identities_in(bucket, &keys));
    }

    pub(super) fn bucket(&self, routing_bucket: u32) -> Option<&HashMap<u64, Arc<str>>> {
        self.names.get(&routing_bucket)
    }
}

pub(super) struct MaintenanceLogResult {
    pub(super) removed_keys: usize,
    pub(super) apply_ns: u64,
    pub(super) error: Option<Status>,
}

impl MaintenanceDeletion {
    pub(super) fn records(&self) -> &[String] {
        &self.records
    }

    pub(super) fn capture_exact(shard: &ShardState, key: &str) -> Option<Self> {
        (shard.expires_at_ms().contains_key(key) || record_exists_exact(shard, key))
            .then(|| Self { records: vec![key.to_owned()] })
    }

    pub(super) fn capture(shard: &ShardState, key: &str) -> Option<Self> {
        let records = associated_record_keys(key)
            .into_iter()
            .filter(|record_key| {
                record_exists_exact(shard, record_key)
                    || shard.expires_at_ms().contains_key(record_key.as_str())
            })
            .collect::<Vec<_>>();
        (!records.is_empty()).then_some(Self { records })
    }
}

impl TemporalEngine {
    pub(super) fn append_maintenance_deletions(
        &self,
        shard_id: ShardId,
        shard: &mut ShardState,
        deletions: Vec<MaintenanceDeletion>,
        mut note_append: impl FnMut(),
    ) -> MaintenanceLogResult {
        let mirror = self.maintenance_mirror_sink();
        let (start, end) = shard.routing_range();
        let mut outcomes = Vec::new();
        let mut keys = 0usize;
        let mut bytes = 0usize;
        let mut removed_keys = 0usize;
        let mut apply_ns = 0u64;
        let mut pending = BTreeSet::new();
        let mut identities = DeletionIdentityBatch::for_deletions(shard, &deletions);
        let mut flush = |shard: &mut ShardState,
                         outcomes: &mut Vec<crate::wal::WalOutcomeItem>,
                         keys: &mut usize| {
            if outcomes.is_empty() {
                return Ok((0usize, 0u64));
            }
            #[cfg(test)]
            if FAIL_APPEND_AFTER.with(|remaining| match remaining.get() {
                Some(0) => {
                    remaining.set(None);
                    true
                }
                Some(count) => {
                    remaining.set(Some(count - 1));
                    false
                }
                None => false,
            }) {
                note_append();
                return Err(Status::error(
                    "maintenance_log_append_failed",
                    "injected append failure",
                ));
            }
            let appended = self.wal_store.append_batch_as_one_record(
                shard_id,
                std::mem::take(outcomes),
                Vec::new(),
                false,
            );
            note_append();
            let record = match appended {
                Ok(record) => record,
                Err(err) => {
                    return Err(Status::error(
                        "maintenance_log_append_failed",
                        err.to_string(),
                    ));
                }
            };
            let apply_started = std::time::Instant::now();
            // Capture before any deletion dirties the bucket. This record covers its own
            // outcomes, not an older unknown debt already held by the same owner.
            let prior_claims: BTreeMap<_, _> = record.outcomes.iter().map(|item| {
                let id = item.routing_bucket;
                let logical = shard.dirty_objects.has_bucket(id);
                let (unknown, sequence) = shard.bucket_index.bucket_map.get(&id)
                    .map(|bucket| {
                        ((bucket.dirty() || logical) && bucket.first_dirty_wal_sequence == 0,
                         bucket.first_dirty_wal_sequence)
                    })
                    .unwrap_or((logical, 0));
                (id, (unknown, sequence))
            }).collect();
            for item in &record.outcomes {
                delete_record_exact_with_identity_batch(
                    shard, &item.object_key, Some(&mut identities),
                );
            }
            #[cfg(test)]
            let claim_buckets = !MAINTENANCE_DELETION_LEAVES_ITS_BUCKETS_UNCLAIMED_FOR_PLANT
                .with(std::cell::Cell::get);
            #[cfg(not(test))]
            let claim_buckets = true;
            if claim_buckets {
                for item in &record.outcomes {
                    let id = item.routing_bucket;
                    storage_bucket_internals::mark_object_dirty_at_bucket(shard, &item.object_key, id);
                    if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&id) {
                        let (unknown, prior) = prior_claims[&id];
                        bucket.first_dirty_wal_sequence = if unknown {
                            0
                        } else {
                            [prior, bucket.first_dirty_wal_sequence, record.sequence]
                                .into_iter().filter(|sequence| *sequence != 0).min().unwrap_or(0)
                        };
                    }
                }
            }
            // An accepted WAL position is not an IndexLog durability receipt.
            shard.note_wal_application(record.sequence, record.sequence);
            let applied_ns = apply_started.elapsed().as_nanos() as u64;
            let applied_keys = std::mem::take(keys);
            if let Some(sink) = mirror.as_ref() {
                sink.record_outcomes(shard_id, &record.outcomes);
            }
            Ok((applied_keys, applied_ns))
        };
        for deletion in deletions {
            let group_bytes = deletion.records.iter().fold(0usize, |sum, key| {
                sum.saturating_add(key.len()).saturating_add(64)
            });
            // A logical deletion and its related records stay in one frame, so a
            // successful frame can be mirrored without exposing a partial family.
            // One oversized group is allowed; the byte target is not a key-size limit.
            if !outcomes.is_empty()
                && (outcomes.len() + deletion.records.len() > MAX_DELETION_ITEMS
                    || bytes.saturating_add(group_bytes) > TARGET_DELETION_BYTES)
            {
                match flush(shard, &mut outcomes, &mut keys) {
                    Ok((count, nanos)) => {
                        removed_keys += count;
                        apply_ns += nanos;
                    }
                    Err(error) => {
                        return MaintenanceLogResult {
                            removed_keys,
                            apply_ns,
                            error: Some(error),
                        }
                    }
                }
                bytes = 0;
                pending.clear();
            }
            bytes = bytes.saturating_add(group_bytes);
            let before = outcomes.len();
            outcomes.extend(
                deletion
                    .records
                    .into_iter()
                    .filter(|key| {
                        (shard.expires_at_ms().contains_key(key.as_str())
                            || record_exists_exact(shard, key))
                            && pending.insert(key.clone())
                    })
                    .map(|key| crate::wal::WalOutcomeItem {
                        object_id: stable_block_object_id(shard_id, "record", &key),
                        routing_bucket: block_routing_bucket(&key, start, end),
                        kind: "record".into(),
                        object_key: key,
                        element_name: None,
                        address: None,
                        value: None,
                        ttl: None,
                        deleted: true,
                        meta: true,
                    }),
            );
            if outcomes.len() > before {
                keys += 1;
            }
        }
        let error = match flush(shard, &mut outcomes, &mut keys) {
            Ok((count, nanos)) => {
                removed_keys += count;
                apply_ns += nanos;
                None
            }
            Err(error) => Some(error),
        };
        MaintenanceLogResult {
            removed_keys,
            apply_ns,
            error,
        }
    }
}
