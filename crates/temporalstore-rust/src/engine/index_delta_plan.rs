// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::index_log::{IndexDeltaApplyMode, IndexItem};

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
