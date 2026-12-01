// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::index_log::{IndexDeltaApplyMode, IndexItem};

type ElementName = (&'static str, String, Option<String>);

#[derive(Default)]
pub(super) struct BatchIndexDeltaPlan {
    upserts: Vec<ElementName>,
    snapshot_keys: BTreeSet<String>,
    changed_state_keys: BTreeSet<String>,
    force_legacy_snapshot: bool,
}

fn remember_keys(target: &mut BTreeSet<String>, keys: &[String]) {
    for key in keys {
        if !target.contains(key) {
            target.insert(key.clone());
        }
    }
}

impl BatchIndexDeltaPlan {
    pub(super) fn record_command(
        &mut self,
        keys: &[String],
        elements: Option<Vec<ElementName>>,
        state_changed: bool,
    ) {
        if state_changed {
            remember_keys(&mut self.changed_state_keys, keys);
        }
        match elements {
            Some(elements) => self.upserts.extend(elements),
            None if keys.is_empty() => self.force_legacy_snapshot = true,
            None => remember_keys(&mut self.snapshot_keys, keys),
        }
    }

    pub(super) fn collect(
        mut self,
        shard: &ShardState,
        all_keys: &[String],
        start: u32,
        end: u32,
    ) -> (Vec<IndexItem>, IndexDeltaApplyMode) {
        if self.force_legacy_snapshot {
            return (
                collect_command_index_items(shard, all_keys, start, end),
                false.into(),
            );
        }
        if self.snapshot_keys.is_empty() {
            return (
                collect_upsert_index_items(
                    shard,
                    shard.shard_id().expect("loaded shard"),
                    &self.upserts,
                    start,
                    end,
                ),
                true.into(),
            );
        }
        // The legacy protobuf schema cannot name replacement keys. Preserve its existing
        // whole-batch semantics rather than fail a write or discard replacement information.
        if crate::index_log::index_log_protobuf_enabled() {
            return (
                collect_command_index_items(shard, all_keys, start, end),
                false.into(),
            );
        }
        // A mixed record retains snapshot treatment for trims and deadline changes.
        self.snapshot_keys.extend(self.changed_state_keys);
        self.upserts
            .retain(|(_, key, _)| !self.snapshot_keys.contains(key));
        if self.upserts.is_empty() {
            return (
                collect_command_index_items(shard, all_keys, start, end),
                false.into(),
            );
        }
        let keys = self.snapshot_keys.into_iter().collect::<Vec<_>>();
        let mut items = collect_command_index_items(shard, &keys, start, end);
        items.extend(collect_upsert_index_items(
            shard,
            shard.shard_id().expect("loaded shard"),
            &self.upserts,
            start,
            end,
        ));
        (
            items,
            IndexDeltaApplyMode::keyed_snapshots(keys).expect("mixed record has snapshot keys"),
        )
    }
}

pub(super) fn fold_planned_index_delta(
    index: &mut CoreIndex,
    covered: &BTreeSet<String>,
    items: &[IndexItem],
    mode: &IndexDeltaApplyMode,
) {
    if let Some(upsert) = mode.legacy_upsert() {
        fold_delta_block_items(index, covered, items, upsert);
    } else {
        let replacements = mode
            .replacement_keys()
            .expect("keyed apply mode")
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>();
        // Both phases operate on the unpublished load draft, under one record anchor.
        fold_delta_block_items(index, &replacements, &[], false);
        fold_delta_block_items(index, &BTreeSet::new(), items, true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::timestamped_series::TimestampedSeries as _;

    // These fixtures use the crate's documented single-threaded test execution.
    struct ProtobufWriter(Option<std::ffi::OsString>);

    impl ProtobufWriter {
        fn set(enabled: bool) -> Self {
            let previous = std::env::var_os("TS_INDEX_LOG_PROTOBUF_ENABLED");
            std::env::set_var(
                "TS_INDEX_LOG_PROTOBUF_ENABLED",
                if enabled { "true" } else { "false" },
            );
            Self(previous)
        }
    }

    impl Drop for ProtobufWriter {
        fn drop(&mut self) {
            match self.0.take() {
                Some(value) => std::env::set_var("TS_INDEX_LOG_PROTOBUF_ENABLED", value),
                None => std::env::remove_var("TS_INDEX_LOG_PROTOBUF_ENABLED"),
            }
        }
    }

    struct FoldProbe;

    impl FoldProbe {
        fn arm() -> Self {
            crate::index_log::probe::arm_decisions();
            Self
        }
    }

    impl Drop for FoldProbe {
        fn drop(&mut self) {
            crate::index_log::probe::disarm_decisions();
        }
    }

    fn run(engine: &TemporalEngine, command: Command) -> CommandResponse {
        let out = engine.execute(ExecuteRequest {
            shard_id: 1,
            command,
        });
        assert!(out.status.ok, "{:?}", out.status);
        out.response
    }

    fn feature_times(engine: &TemporalEngine) -> Vec<u64> {
        match run(
            engine,
            Command::FeatureQuery {
                key: "series".into(),
                start_ms: 0,
                end_ms: u64::MAX,
                count: Some(10),
            },
        ) {
            CommandResponse::FeaturePoints { points } => {
                let mut times = points
                    .into_iter()
                    .map(|point| point.timestamp_ms)
                    .collect::<Vec<_>>();
                times.sort_unstable();
                times
            }
            other => panic!("expected feature points, got {other:?}"),
        }
    }

}
