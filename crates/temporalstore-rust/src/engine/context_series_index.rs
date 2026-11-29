// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::timestamped_series::TimestampedSeries;
use super::*;

const KINDS: [&str; 6] = [
    "context_event",
    "context_index",
    "context_audit",
    "context_child",
    "context_summary",
    "context_compression",
];
type Counts = [usize; 6];

struct ContextOutcome {
    kind: usize,
    point: Option<u64>,
    address: Option<ElementEntry>,
    deleted: bool,
    meta: bool,
}

fn point_name(kind: usize, name: Option<&str>) -> Option<u64> {
    let name = name?;
    if kind == 0 {
        if name.len() != 32 || !name.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)) {
            return None;
        }
        u64::from_str_radix(&name[..16], 16).ok()?;
        u64::from_str_radix(&name[16..], 16).ok()
    } else {
        if name.is_empty() || (name.len() > 1 && name.starts_with('0'))
            || !name.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        name.parse().ok()
    }
}

fn address_at<'a>(shard: &'a ShardState, kind: usize, key: &str, point: u64) -> Option<&'a ElementEntry> {
    match kind {
        0 => shard.context_events().get(key)?.get(point),
        1 => shard.context_indexes().get(key)?.get(point),
        2 => shard.context_audits().get(key)?.get(point),
        3 => shard.context_children().get(key)?.get(point),
        4 => shard.context_summaries().get(key)?.get(point),
        5 => shard.context_compressions().get(key)?.get(point),
        _ => None,
    }
}

#[cfg(test)]
thread_local! {
    static WORK: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

#[cfg(test)]
pub(super) fn take_work() -> (usize, usize) {
    WORK.with(|work| work.replace((0, 0)))
}

fn lengths(shard: &ShardState, key: &str) -> Counts {
    if !key.starts_with("ctx:") && !key.starts_with("ctxidx:") {
        return [0; 6];
    }
    [
        shard.context_events().get(key).map_or(0, |s| s.len()),
        shard.context_indexes().get(key).map_or(0, |s| s.len()),
        shard.context_audits().get(key).map_or(0, |s| s.len()),
        shard.context_children().get(key).map_or(0, |s| s.len()),
        shard.context_summaries().get(key).map_or(0, |s| s.len()),
        shard.context_compressions().get(key).map_or(0, |s| s.len()),
    ]
}

fn addresses(shard: &ShardState, kind: &str, key: &str) -> Vec<ElementEntry> {
    fn collect<S: TimestampedSeries>(series: Option<&S>) -> Vec<ElementEntry> {
        series
            .into_iter()
            .flat_map(|s| s.addresses())
            .map(|address| {
                #[cfg(test)]
                WORK.with(|work| {
                    let (published, visited) = work.get();
                    work.set((published, visited + 1));
                });
                address.clone()
            })
            .collect()
    }
    match kind {
        "context_event" => collect(shard.context_events().get(key)),
        "context_index" => collect(shard.context_indexes().get(key)),
        "context_audit" => collect(shard.context_audits().get(key)),
        "context_child" => collect(shard.context_children().get(key)),
        "context_summary" => collect(shard.context_summaries().get(key)),
        "context_compression" => collect(shard.context_compressions().get(key)),
        _ => Vec::new(),
    }
}

pub(super) enum ContextSeriesBefore {
    None,
    One(Counts),
    Many(Vec<Counts>),
}

impl ContextSeriesBefore {
    pub(super) fn outcome_start(&self) -> usize {
        match self {
            Self::None => 0,
            _ => block_in_wal::staged_outcome_count(),
        }
    }

    pub(super) fn capture(shard: &ShardState, keys: &[String]) -> Self {
        if !keys
            .iter()
            .any(|key| key.starts_with("ctx:") || key.starts_with("ctxidx:"))
        {
            return Self::None;
        }
        match keys {
            [key] => Self::One(lengths(shard, key)),
            keys => Self::Many(keys.iter().map(|key| lengths(shard, key)).collect()),
        }
    }

    pub(super) fn sync(
        &self,
        shard: &mut ShardState,
        shard_id: ShardId,
        key: &str,
        index: usize,
        outcome_start: usize,
    ) -> bool {
        let before = match self {
            Self::None => {
                return storage_bucket_internals::sync_context_blocks_for_object(
                    shard, shard_id, key,
                )
            }
            Self::One(counts) => counts,
            Self::Many(counts) => &counts[index],
        };
        let after = lengths(shard, key);
        let mut outcomes = Vec::new();
        block_in_wal::visit_outcomes_for_key_since(outcome_start, key, |item| {
            if let Some(kind) = KINDS.iter().position(|kind| item.kind == *kind) {
                outcomes.push(ContextOutcome {
                    kind,
                    point: point_name(kind, item.element_name.as_deref()),
                    address: item.resolved_address(),
                    deleted: item.deleted,
                    meta: item.meta,
                });
            }
        });
        let mut handled = false;
        for (slot, kind) in KINDS.iter().enumerate() {
            if before[slot] == 0 && after[slot] == 0 {
                continue;
            }
            handled = true;
            let items: Vec<_> = outcomes
                .iter()
                .filter(|item| item.kind == slot && !item.meta)
                .collect();
            let mut points = Vec::with_capacity(items.len());
            let mut additive = !items.is_empty()
                && !outcomes.iter().any(|item| item.kind == slot && item.meta);
            for item in &items {
                if item.deleted || item.address.is_none() {
                    additive = false;
                    continue;
                }
                if let (Some(point), Some(address)) = (item.point, item.address.as_ref()) {
                    additive &= address_at(shard, slot, key, point) == Some(address);
                    points.push((point, address));
                } else {
                    additive = false;
                }
            }
            points.sort_unstable_by_key(|(point, _)| *point);
            additive &= !points.windows(2).any(|pair| pair[0].0 == pair[1].0 && pair[0].1 != pair[1].1);
            points.dedup_by_key(|(point, _)| *point);
            // Equal growth proves every distinct outcome added a point: replacements or
            // removals cannot take this path. Packed frames may serve several new points.
            additive &= before[slot].checked_add(points.len()) == Some(after[slot]);
            let live = if additive {
                points
                    .into_iter()
                    .map(|(_, address)| address.clone())
                    .collect()
            } else {
                addresses(shard, kind, key)
            };
            #[cfg(test)]
            WORK.with(|work| {
                let (published, visited) = work.get();
                work.set((published + live.len(), visited));
            });
            storage_bucket_internals::sync_bucket_index_object_blocks_with_mode(
                shard, shard_id, kind, key, live, true, !additive,
            );
        }
        if handled {
            true
        } else {
            storage_bucket_internals::sync_context_blocks_for_object(shard, shard_id, key)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::timestamped_series::TimestampedSeriesWrite;

    fn outcome(key: &str, id: u64, address: Option<ElementEntry>) {
        block_in_wal::stage_outcome(crate::wal::WalOutcomeItem {
            kind: "context_event".into(),
            object_key: key.into(),
            element_name: Some(format!("{:016x}{id:016x}", id * 1024)),
            object_id: stable_block_object_id(1, "context_event", key),
            routing_bucket: 0,
            deleted: address.is_none(),
            address,
            value: None,
            ttl: None,
            meta: false,
        });
    }

    fn held(shard: &ShardState) -> std::collections::HashSet<LiveBlockKey> {
        storage_bucket_internals::collect_bucket_index_live_block_entries(shard)
            .iter()
            .filter(|entry| !entry.deleted)
            .map(|entry| live_block_key(&entry.address))
            .collect()
    }

    #[test]
    fn context_series_index_keeps_packed_aliases_until_their_last_point_leaves() {
        let key = "ctx:event:7:42";
        let keys = vec![key.to_string()];
        let mut shard = ShardState::default();
        shard.set_routing_range(0, 1023);
        shard.set_shard_id(1);
        let old = ElementEntry::from_parts(1, 0, 10, Some(0), Some(0));
        let appended = ElementEntry::from_parts(1, 10, 10, Some(1), Some(1));
        let replacement = ElementEntry::from_parts(2, 0, 10, Some(2), Some(2));
        let mut series = crate::engine::object_record::ObjectSlot::default();
        series.set(1, old.clone());
        series.set(2, old.clone());
        shard.context_events_mut().insert(key.into(), series);
        storage_bucket_internals::sync_bucket_index_object_blocks(
            &mut shard,
            1,
            "context_event",
            key,
            vec![old.clone()],
            true,
        );
        let before = ContextSeriesBefore::capture(&shard, &keys);
        block_in_wal::begin_write();
        shard
            .context_events_mut()
            .get_mut(key)
            .unwrap()
            .set(3, appended.clone());
        outcome(key, 3, Some(appended.clone()));
        take_work();
        assert!(before.sync(&mut shard, 1, key, 0, 0));
        assert_eq!(take_work(), (1, 0));
        assert_eq!(held(&shard).len(), 2);

        let before = ContextSeriesBefore::capture(&shard, &keys);
        block_in_wal::begin_write();
        shard
            .context_events_mut()
            .get_mut(key)
            .unwrap()
            .set(1, replacement.clone());
        outcome(key, 1, Some(replacement.clone()));
        assert!(before.sync(&mut shard, 1, key, 0, 0));
        assert_eq!(
            held(&shard),
            [
                live_block_key(&old),
                live_block_key(&appended),
                live_block_key(&replacement)
            ]
            .into()
        );

        let before = ContextSeriesBefore::capture(&shard, &keys);
        block_in_wal::begin_write();
        shard.context_events_mut().get_mut(key).unwrap().clear(2);
        outcome(key, 2, None);
        assert!(before.sync(&mut shard, 1, key, 0, 0));
        assert_eq!(
            held(&shard),
            [live_block_key(&appended), live_block_key(&replacement)].into()
        );

        let before = ContextSeriesBefore::capture(&shard, &keys);
        block_in_wal::begin_write();
        shard.context_events_mut().get_mut(key).unwrap().clear(1);
        shard.context_events_mut().get_mut(key).unwrap().clear(3);
        outcome(key, 1, None);
        outcome(key, 3, None);
        assert!(before.sync(&mut shard, 1, key, 0, 0));
        assert!(held(&shard).is_empty());
        block_in_wal::begin_write();
    }

    #[test]
    fn conflicting_stale_and_missing_effects_use_exact_membership_reconciliation() {
        let key = "ctx:event:7:42";
        for case in ["conflict", "stale", "missing", "invalid_name", "same_address"] {
            let mut shard = ShardState::default();
            shard.set_routing_range(0, 1023);
            shard.set_shard_id(1);
            let before = ContextSeriesBefore::capture(&shard, &[key.to_string()]);
            let current = ElementEntry::from_parts(1, 64, 16, Some(1), None);
            let stale = ElementEntry::from_parts(1, 128, 16, Some(2), None);
            let mut series = crate::engine::object_record::ObjectSlot::default();
            series.set(1, current.clone());
            shard.context_events_mut().insert(key.into(), series);
            block_in_wal::begin_write();
            match case {
                "conflict" => { outcome(key, 1, Some(stale)); outcome(key, 1, Some(current.clone())); }
                "stale" => outcome(key, 1, Some(stale)),
                "same_address" => { outcome(key, 1, Some(current.clone())); outcome(key, 1, Some(current.clone())); }
                "invalid_name" => block_in_wal::stage_outcome(crate::wal::WalOutcomeItem {
                    kind: "context_event".into(), object_key: key.into(), element_name: Some("1".into()),
                    object_id: stable_block_object_id(1, "context_event", key), routing_bucket: 0,
                    deleted: false, address: Some(current.clone()), value: None, ttl: None, meta: false,
                }),
                "missing" => (),
                _ => unreachable!(),
            }
            take_work();
            assert!(before.sync(&mut shard, 1, key, 0, 0));
            assert_eq!(held(&shard), [live_block_key(&current)].into(), "{case}");
            assert_eq!(take_work(), (1, usize::from(case != "same_address")), "{case}");
            block_in_wal::begin_write();
        }
    }
}
