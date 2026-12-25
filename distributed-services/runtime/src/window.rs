// SPDX-License-Identifier: Apache-2.0
//! Click ranking over the engine's WindowReduce cells.
use super::{Failure, Runtime};
use serde::Deserialize;
use serde_json::{json, Value};
use temporalstore_rust::engine::sum_cells;
use temporalstore_rust::types::{
    CellMemberId, FeaturePoint, FeatureWritePolicy, WindowReduceRankSpec, WindowReduceScore,
    WindowReduceWindow,
};
use temporalstore_rust::{Command, CommandResponse};

/// Whom the ranking belongs to. One entity is one logical key.
#[derive(Deserialize)]
pub struct Entity {
    service: String,
    tenant: String,
    user: u64,
    channel: u16,
    kind: u16,
}

impl Entity {
    fn name(&self) -> String {
        json!([self.service, self.tenant, self.user, self.channel, self.kind]).to_string()
    }
}

#[derive(Deserialize)]
pub struct Append {
    #[serde(flatten)]
    entity: Entity,
    timestamp_ms: u64,
    item: u64,
    impressions: i64,
    clicks: i64,
    /// Non-zero token that makes a retried append a no-op while the engine remembers it.
    #[serde(default)]
    retry_token: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Score {
    Wilson,
    Ratio,
}

#[derive(Deserialize)]
pub struct Rank {
    #[serde(flatten)]
    entity: Entity,
    seconds: u32,
    top_k: usize,
    score: Score,
}

impl Runtime {
    pub(super) fn append(&mut self, request: Append) -> Result<Value, Failure> {
        let (impressions, clicks) = (request.impressions, request.clicks);
        if clicks < 0 || clicks > impressions || impressions <= 0 {
            return Err(Failure::invalid(
                "expected 0 <= clicks <= impressions and positive impressions",
            ));
        }
        let key = sum_cells::key(request.entity.name()).map_err(Failure::invalid)?;
        let value = sum_cells::value(
            request.item,
            [("impressions", impressions), ("clicks", clicks)],
        )
        .map_err(Failure::invalid)?;
        let command = Command::FeatureAppendWithPolicy {
            key,
            points: vec![FeaturePoint { timestamp_ms: request.timestamp_ms, value }],
            policy: FeatureWritePolicy::MergeReduce,
            retry_token: request.retry_token.filter(|token| *token != 0),
        };
        match self.execute(command)? {
            CommandResponse::CellMergeReceipt { cells_created, cells_merged, replayed, .. } => {
                Ok(json!({"created": cells_created, "merged": cells_merged, "duplicate": replayed}))
            }
            _ => Err(Failure::internal("unexpected append response")),
        }
    }

    pub(super) fn rank(&mut self, request: Rank) -> Result<Value, Failure> {
        if request.seconds == 0 || !(1..=100).contains(&request.top_k) {
            return Err(Failure::invalid("expected positive seconds and top_k from 1 to 100"));
        }
        let score = match request.score {
            Score::Wilson => WindowReduceScore::Wilson {
                successes: "clicks".into(),
                trials: "impressions".into(),
                z: 1.96,
            },
            Score::Ratio => WindowReduceScore::Ratio {
                numerator: "clicks".into(),
                denominator: "impressions".into(),
            },
        };
        let window = WindowReduceWindow::Last { duration_ms: u64::from(request.seconds) * 1000 };
        let command = Command::WindowReduceRank {
            key: sum_cells::key(request.entity.name()).map_err(Failure::invalid)?,
            spec: WindowReduceRankSpec::new(window, score, request.top_k),
        };
        match self.execute(command)? {
            CommandResponse::WindowReduceRanking { ranked } => {
                if !ranked.refused.is_empty() {
                    return Err(Failure::invalid(ranked.refused.to_string()));
                }
                let mut rows = Vec::new();
                for row in ranked.rows {
                    let CellMemberId::U64(item) = row.member else {
                        return Err(Failure::internal("unexpected member type"));
                    };
                    let [impressions, clicks] = row.lanes.as_slice() else {
                        return Err(Failure::internal("unexpected lane schema"));
                    };
                    rows.push(json!({"item": item, "impressions": impressions,
                        "clicks": clicks, "score": row.score}));
                }
                Ok(json!({"samples": ranked.samples, "rows": rows}))
            }
            _ => Err(Failure::internal("unexpected window reducer response")),
        }
    }
}
