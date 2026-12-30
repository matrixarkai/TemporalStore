// SPDX-License-Identifier: Apache-2.0
use super::*;
use temporalstore_rust::engine::sum_cells;
use temporalstore_rust::types::{
    CellMemberId, FeaturePoint, FeatureWritePolicy, WindowReduceRankSpec, WindowReduceScore,
    WindowReduceWindow,
};

#[derive(Deserialize)]
pub(super) struct Query {
    tenant: String,
    user: u64,
    channel: u16,
    kind: u16,
    action: Action,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Action {
    Append {
        timestamp_ms: u64,
        item: u64,
        impressions: i64,
        clicks: i64,
    },
    Rank {
        seconds: u32,
        top_k: usize,
        score: Score,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Score {
    Wilson,
    Ratio,
}

impl Runtime {
    pub(super) fn window(&mut self, req: Query) -> Result<Value, String> {
        if !self.config.tenants.contains(&req.tenant) {
            return Err("unknown tenant".into());
        }
        let entity = json!([
            self.config.service,
            req.tenant,
            req.user,
            req.channel,
            req.kind
        ]);
        let key = sum_cells::key(entity.to_string())?;
        let command = match req.action {
            Action::Append {
                timestamp_ms,
                item,
                impressions,
                clicks,
            } => {
                if clicks < 0 || clicks > impressions || impressions <= 0 {
                    return Err(
                        "expected 0 <= clicks <= impressions and positive impressions".into(),
                    );
                }
                let value =
                    sum_cells::value(item, [("impressions", impressions), ("clicks", clicks)])?;
                Command::FeatureAppendWithPolicy {
                    key,
                    points: vec![FeaturePoint {
                        timestamp_ms,
                        value,
                    }],
                    policy: FeatureWritePolicy::MergeReduce,
                    retry_token: None,
                }
            }
            Action::Rank {
                seconds,
                top_k,
                score,
            } => {
                if seconds == 0 || !(1..=100).contains(&top_k) {
                    return Err("expected positive seconds and top_k from 1 to 100".into());
                }
                let score = match score {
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
                let window = WindowReduceWindow::Last {
                    duration_ms: u64::from(seconds) * 1000,
                };
                Command::WindowReduceRank {
                    key,
                    spec: WindowReduceRankSpec::new(window, score, top_k),
                }
            }
        };
        match self.execute(command)? {
            CommandResponse::CellMergeReceipt {
                cells_created,
                cells_merged,
                ..
            } => Ok(json!({"created":cells_created,"merged":cells_merged})),
            CommandResponse::WindowReduceRanking { ranked } => {
                if !ranked.refused.is_empty() {
                    return Err(ranked.refused.to_string());
                }
                let mut rows = Vec::new();
                for row in ranked.rows {
                    let CellMemberId::U64(item) = row.member else {
                        return Err("unexpected member type".into());
                    };
                    let [impressions, clicks] = row.lanes.as_slice() else {
                        return Err("unexpected lane schema".into());
                    };
                    rows.push(json!({"item":item,"impressions":impressions,
                        "clicks":clicks,"score":row.score}));
                }
                Ok(json!({"samples":ranked.samples,"rows":rows}))
            }
            _ => Err("unexpected window reducer response".into()),
        }
    }
}
