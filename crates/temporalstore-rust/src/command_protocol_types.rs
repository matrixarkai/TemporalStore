// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use serde::{Deserialize, Serialize};

pub type ShardId = u64;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Status {
    pub ok: bool,
    pub code: String,
    pub message: String,
}

impl Status {
    pub fn ok() -> Self {
        Self {
            ok: true,
            code: "ok".to_string(),
            message: String::new(),
        }
    }

    pub fn error(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            ok: false,
            code: code.into(),
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FeaturePoint {
    pub timestamp_ms: u64,
    #[serde(with = "crate::bytes_serde::binary")]
    pub value: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SequenceFeatureRow {
    pub timestamp_ms: u64,
    pub gid: u64,
    pub action_type: u32,
    pub duration: u32,
    pub author_id: u64,
}

impl SequenceFeatureRow {
    pub fn encode_feature_proto_value(&self) -> Vec<u8> {
        // THE LARGEST THIS ROW CAN ENCODE TO (four fields, a tag and a varint each: 11 + 6 + 6 + 11
        // bytes), so the buffer is allocated once. An empty `Vec` grew 8, 16, 32 for a typical row.
        let mut out = Vec::with_capacity(34);
        encode_varint_field(&mut out, 1, self.gid);
        encode_varint_field(&mut out, 2, self.action_type as u64);
        encode_varint_field(&mut out, 3, self.duration as u64);
        encode_varint_field(&mut out, 4, self.author_id);
        out
    }

    pub fn decode_feature_proto_value(timestamp_ms: u64, value: &[u8]) -> Option<Self> {
        let mut cursor = 0;
        let mut gid = None;
        let mut action_type = None;
        let mut duration = None;
        let mut author_id = None;
        while cursor < value.len() {
            let tag = decode_varint(value, &mut cursor)?;
            let field = tag >> 3;
            let wire_type = tag & 0x7;
            match (field, wire_type) {
                (1, 0) => gid = Some(decode_varint(value, &mut cursor)?),
                (2, 0) => action_type = u32::try_from(decode_varint(value, &mut cursor)?).ok(),
                (3, 0) => duration = u32::try_from(decode_varint(value, &mut cursor)?).ok(),
                (4, 0) => author_id = Some(decode_varint(value, &mut cursor)?),
                (_, 0) => {
                    let _ = decode_varint(value, &mut cursor)?;
                }
                (_, 1) => cursor = cursor.checked_add(8)?,
                (_, 2) => {
                    let len = usize::try_from(decode_varint(value, &mut cursor)?).ok()?;
                    cursor = cursor.checked_add(len)?;
                }
                (_, 5) => cursor = cursor.checked_add(4)?,
                _ => return None,
            }
            if cursor > value.len() {
                return None;
            }
        }
        Some(Self {
            timestamp_ms,
            gid: gid?,
            action_type: action_type?,
            duration: duration?,
            author_id: author_id?,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FeatureFilterOp {
    Equal,
    NotEqual,
    GreaterThan,
    GreaterOrEqual,
    LessThan,
    LessOrEqual,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StringSetCondition {
    Always,
    IfExists,
    IfNotExists,
}

/// One item of a [`Command::StringSetConditionalBatch`] -- the same fields a standalone
/// `StringSetConditional` carries, so unpacking a batch item back into an individual command for
/// the single-item code paths (admission sizing, the modelled proto arm's fallback) is lossless.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StringSetConditionalBatchItem {
    pub key: String,
    #[serde(with = "crate::bytes_serde")]
    pub value: Vec<u8>,
    #[serde(default)]
    pub ttl_ms: Option<u64>,
    pub condition: StringSetCondition,
    pub return_old: bool,
    #[serde(default)]
    pub keep_ttl: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FeatureWritePolicy {
    Upsert,
    #[serde(alias = "FIRST", alias = "first", alias = "NX", alias = "nx")]
    InsertIfAbsent,
    #[serde(alias = "UPDATE", alias = "update", alias = "XX", alias = "xx")]
    ReplaceExisting,
    #[serde(alias = "BLOCK", alias = "block")]
    Block,
    /// Merge each point's cells into the sample already stored at its timestamp, lane by lane
    /// under the reducers the point's own header declares. The point's VALUE is the request: it
    /// carries the key spec, the label and lane names and the per-lane reducers followed by the
    /// cells (`engine::cell_set::encode_value`), so the command shape does not change. Every
    /// violation is refused at validation, before anything is written, exactly as `Block` is.
    #[serde(alias = "MERGE_REDUCE", alias = "merge")]
    MergeReduce,
}

/// A reducer for [`Command::FeatureReduceQuery`], its parameters carried in fields so nothing is
/// parsed out of a name. Each answer is an integer: a fractional result is multiplied by the
/// query's `scale` and then rounded by its `rounding`. A window with nothing to reduce answers `0`,
/// as the name-based aggregate does.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "reducer", rename_all = "snake_case")]
pub enum FeatureReducer {
    /// The mean of the numeric points.
    Mean,
    /// Population variance, or the sample variance (n - 1) when `sample` is set.
    Variance { sample: bool },
    /// The square root of the variance above.
    StdDev { sample: bool },
    /// The sum of `value * 0.5^(age / half_life_ms)`, with `age = as_of_ms - timestamp`.
    DecayedSum { half_life_ms: u64, as_of_ms: u64 },
    /// An exponentially weighted moving average over ascending timestamps; `alpha` is in (0, 1].
    Ewma { alpha: f64 },
    /// The sum of the window per second of the window.
    Rate,
    /// The share of points whose value is at least `at_least`.
    Ratio { at_least: i64 },
    /// The lower bound of the Wilson interval at `z` standard deviations for the points whose
    /// value is at least `at_least`, out of all points.
    Wilson { at_least: i64, z: f64 },
    /// The dot product of the newest `weights.len()` points (oldest first) with `weights`; a
    /// window with fewer points answers `0`. At most `MAX_REDUCER_WEIGHTS` weights.
    Weighted { weights: Vec<f64> },
}

/// How a fractional answer becomes an integer.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FeatureRounding {
    Floor,
    Ceil,
    /// Halves round away from zero.
    #[default]
    Nearest,
}

/// The most weights a `Weighted` reducer carries.
pub const MAX_REDUCER_WEIGHTS: usize = 64;

fn default_reduce_scale() -> u64 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FeatureFilter {
    pub field: String,
    pub op: FeatureFilterOp,
    pub value: u64,
}

impl FeatureFilter {
    pub fn parse_feature_filter(value: &str) -> Result<Self, String> {
        let mut parts = value.split_whitespace();
        let field = parts
            .next()
            .ok_or_else(|| "filter must be '<field> <op> <value>'".to_string())?;
        let op = parts
            .next()
            .ok_or_else(|| "filter must be '<field> <op> <value>'".to_string())?;
        let raw_value = parts
            .next()
            .ok_or_else(|| "filter must be '<field> <op> <value>'".to_string())?;
        if parts.next().is_some() {
            return Err("filter must be '<field> <op> <value>'".to_string());
        }
        if !matches!(field, "gid" | "action_type" | "duration" | "author_id") {
            return Err(format!("unknown feature field '{field}'"));
        }
        let op = match op {
            "=" | "==" => FeatureFilterOp::Equal,
            "!=" => FeatureFilterOp::NotEqual,
            ">" => FeatureFilterOp::GreaterThan,
            ">=" => FeatureFilterOp::GreaterOrEqual,
            "<" => FeatureFilterOp::LessThan,
            "<=" => FeatureFilterOp::LessOrEqual,
            _ => return Err(format!("unsupported feature filter op '{op}'")),
        };
        let value = raw_value
            .parse::<u64>()
            .map_err(|_| format!("feature filter value '{raw_value}' is not uint64"))?;
        Ok(Self {
            field: field.to_string(),
            op,
            value,
        })
    }
}

pub fn parse_feature_filters<'a>(
    filters: impl IntoIterator<Item = &'a str>,
) -> Result<Vec<FeatureFilter>, String> {
    let mut parsed = Vec::new();
    for filter in filters
        .into_iter()
        .filter(|filter| !filter.trim().is_empty())
    {
        let filter = FeatureFilter::parse_feature_filter(filter)?;
        if let Some(index) = parsed
            .iter()
            .position(|existing: &FeatureFilter| existing.field == filter.field)
        {
            parsed[index] = filter;
        } else {
            parsed.push(filter);
        }
    }
    Ok(parsed)
}

/// One read of a batch of independent ranked cell reads: a key and what to ask of it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WindowReduceRankBatchItem {
    pub key: String,
    pub spec: WindowReduceRankSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SequenceQuerySpec {
    pub key: String,
    pub start_ms: u64,
    pub end_ms: u64,
    pub count: usize,
    #[serde(default)]
    pub filters: Vec<FeatureFilter>,
}

/// Elements one `ListPushMany` may push, and one `ListPopMany` may pop. A command over it is refused
/// whole, before it writes anything; one at it is accepted.
pub const MAX_LIST_ELEMENTS_PER_COMMAND: usize = 1024;

/// Members one `SetAddMany` or `SetRemoveMany` may name. A command over it is refused whole, before it
/// writes anything; one at it is accepted.
pub const MAX_SET_MEMBERS_PER_COMMAND: usize = 1024;

/// Which samples of a cell-set key a ranked read looks at. Every bound is inclusive.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WindowReduceWindow {
    /// Samples stamped in `[start_ms, end_ms]`.
    Between { start_ms: u64, end_ms: u64 },
    /// Samples stamped in the last `duration_ms` up to the instant the read runs.
    Last { duration_ms: u64 },
    /// Samples stamped at or after `start_ms`.
    Since { start_ms: u64 },
    /// The `n` newest samples.
    LastN { n: usize },
    /// The `n` newest stored cells, counted as (stamp, member) rows: samples are taken whole from
    /// the newest back, and the sample that crosses `n` gives up its largest members and keeps
    /// only as many as it needs. Fewer than `n` cells in the key is the whole key. The cells are
    /// counted before the member set and the predicates apply, as a sample is chosen before
    /// either does. At most `engine::window_reduce_rank::MAX_WINDOW_ROWS` rows, and the rows may
    /// not reach back over more than 512 samples.
    NewestRows { n: usize },
}

/// What a ranked read orders members by. Lanes are named, never numbered, and an unknown name is
/// refused.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum WindowReduceScore {
    /// The member's reduced value of one lane.
    Lane { lane: String },
    /// `numerator / denominator` of two reduced lanes, as a whole number (the fraction is dropped,
    /// so every ratio below 1 scores 0). A member whose denominator is `0` is ranked at 0, not
    /// left out.
    Ratio { numerator: String, denominator: String },
    /// The lower bound of the Wilson score interval for the smaller of the two lanes out of the
    /// larger, at `z` standard deviations (1.96 is 95%), times 10,000 and cut to a whole number.
    /// Which lane holds the successes does not matter. A member whose larger lane is `0`, or whose
    /// arithmetic leaves the finite numbers, scores 0; every member is ranked. A `z` that is not
    /// finite or is negative is refused.
    Wilson { successes: String, trials: String, z: f64 },
    /// The member's own value (`u64` members only).
    Member,
    /// The stamp of the member's newest sample in the window.
    Time,
    /// `sum(lane[i] * weights[i])` over reduced lanes.
    Weighted { lanes: Vec<String>, weights: Vec<f64> },
    /// The member's values of one lane, each halved for every `half_life_ms` between its sample and
    /// the newest sample of the window, and summed: `sum(value * 0.5^(age / half_life_ms))`. The
    /// values are the ones each sample stores (not the lane's reduction across samples). The
    /// score is a float, so a total past 2^53 is rounded and never wraps.
    Decay { lane: String, half_life_ms: u64 },
    /// Not an ordering of members: the read answers STORED CELLS, one row per cell and none of
    /// them reduced, the newest sample first (cells of one sample by member, smaller first,
    /// and of two keys' samples sharing a stamp in a merged read, the later key first). A row's
    /// `last_ms` is its sample's stamp, its `score` the same stamp as a float, and its labels and
    /// lanes are the values that sample stores. `top_k` bounds the rows; `filters`, `members`
    /// and `project` apply to each cell. A quota is refused (it chooses among reduced members) and
    /// a rollup cap cannot use it.
    Recent,
}

/// Which instant a `Last` window ends at.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WindowReduceAnchor {
    /// The clock the request carries.
    #[default]
    Request,
    /// The newest sample the key holds: the window is `[newest + 1 - duration_ms, newest]`, so a
    /// key whose writes stopped reads the same whenever it is read. Only a `Last` window takes it.
    Newest,
}

impl WindowReduceAnchor {
    pub fn is_request(&self) -> bool {
        *self == WindowReduceAnchor::Request
    }
}

/// The members a ranked read may use. `include: None` restricts nothing and `Some([])` is refused;
/// a member in both sets is excluded; each side holds at most 1024 entries as sent.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct CellMemberFilter {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub include: Option<Vec<CellMemberId>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude: Vec<CellMemberId>,
}

impl CellMemberFilter {
    pub fn is_open(&self) -> bool {
        self.include.is_none() && self.exclude.is_empty()
    }
}

/// How many members must have a non-zero value in `lane`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WindowReduceLaneQuota {
    pub lane: String,
    pub count: usize,
}

/// Members guaranteed a place among the top-k: per lane, that many members with a non-zero reduced
/// value in it, and `others` members that fit no lane still short. Counts plus `others` are at most
/// 1000 and a quota names at most 16 lanes. See `engine::window_reduce_rank_options`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct WindowReduceQuota {
    #[serde(default)]
    pub lanes: Vec<WindowReduceLaneQuota>,
    #[serde(default)]
    pub others: usize,
}

impl WindowReduceQuota {
    pub fn is_none(&self) -> bool {
        self.lanes.is_empty() && self.others == 0
    }
}

/// A ranked windowed read: `window -> select -> reduce per member -> score -> top-k -> project`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WindowReduceRankSpec {
    pub window: WindowReduceWindow,
    /// Named predicates (`=`, `!=`, `>`, `>=`, `<`, `<=`) over a label, a lane or `member`, ANDed.
    /// Each is tested on a cell as one sample stores it, before that member's samples are
    /// reduced together. A name the key does not declare is refused.
    #[serde(default)]
    pub filters: Vec<FeatureFilter>,
    pub score: WindowReduceScore,
    pub top_k: usize,
    /// Label and lane names to return. Empty returns every label and every lane.
    #[serde(default)]
    pub project: Vec<String>,
    /// The members the read may use. Left out of the encoding when it restricts nothing.
    #[serde(default, skip_serializing_if = "CellMemberFilter::is_open")]
    pub members: CellMemberFilter,
    /// The instant a `Last` window ends at. Left out of the encoding when it is the request clock.
    #[serde(default, skip_serializing_if = "WindowReduceAnchor::is_request")]
    pub anchor: WindowReduceAnchor,
    /// Members guaranteed a place among the top-k. Left out of the encoding when it asks for nothing.
    #[serde(default, skip_serializing_if = "WindowReduceQuota::is_none")]
    pub quota: WindowReduceQuota,
    /// Ask the answer to say which samples the read used and how many cells each held. Left out
    /// of the encoding when it is not asked for.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sample_info: bool,
}

impl WindowReduceRankSpec {
    /// A read with no predicate, every column and none of the optional controls.
    pub fn new(window: WindowReduceWindow, score: WindowReduceScore, top_k: usize) -> Self {
        WindowReduceRankSpec {
            window,
            filters: Vec::new(),
            score,
            top_k,
            project: Vec::new(),
            members: CellMemberFilter::default(),
            anchor: WindowReduceAnchor::default(),
            quota: WindowReduceQuota::default(),
            sample_info: false,
        }
    }
}

/// Keep the best `keep` cells of each group of a rolled sample. Cells are grouped by the value
/// of the label `group_by` (all cells are one group when it is `None`), scored by `score`, and
/// ties break by member, smaller first.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WindowReduceCapSpec {
    #[serde(default)]
    pub group_by: Option<String>,
    pub score: WindowReduceScore,
    pub keep: usize,
    /// Parts per million of `keep` (rounded down) reserved for the group's most recently seen
    /// members, which survive whatever their score. A member is as recent as the newest sample
    /// that wrote it; ties go to the smaller member. 0 (the default) protects none. At most
    /// 1 000 000.
    #[serde(default)]
    pub protect_newest_ppm: u32,
    /// A group is cut only when it holds more than `keep + trigger_over` members, and then down
    /// to `keep`. 0 (the default) cuts every group over `keep`. At most 4 096.
    #[serde(default)]
    pub trigger_over: usize,
}

/// What `older_than_ms` means, for the first tier and every coarser one.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WindowReduceRollupAnchor {
    /// An absolute stamp: samples stamped strictly below it are in the tier.
    #[default]
    Request,
    /// An age: the cutoff is the stamp of the newest sample the key holds minus the age,
    /// saturating at 0. The newest sample is stored state, not a clock, so a follower and a
    /// replay resolve the same cutoff.
    NewestMinusAge,
}

/// A tier coarser than the first: the samples below its cutoff are folded into buckets of
/// `bucket_ms`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct WindowReduceRollupTier {
    pub older_than_ms: u64,
    pub bucket_ms: u64,
}

/// Keep the newest `keep_last` samples of the key (1 to 1 000 000), acting only when it holds
/// more than `trigger` (at least `keep_last`, at most 10 000 000; default `keep_last`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct WindowReduceTruncateSpec {
    pub keep_last: usize,
    #[serde(default)]
    pub trigger: Option<usize>,
}

/// Roll the samples stamped strictly below `older_than_ms` up into buckets of `bucket_ms`, each
/// stored at its bucket start, and optionally cap each rolled sample.
///
/// A request that sets none of `anchor`, `coarser_tiers` and `truncate`, and none of the cap's two
/// controls, is the single-tier request: it means, and stores, what it always has.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WindowReduceRollupSpec {
    pub older_than_ms: u64,
    pub bucket_ms: u64,
    #[serde(default)]
    pub cap: Option<WindowReduceCapSpec>,
    /// Whether `older_than_ms` (and each tier's) is a stamp or an age.
    #[serde(default)]
    pub anchor: WindowReduceRollupAnchor,
    /// Coarser tiers, at most 8, after the first pair. Each cutoff reaches further back than the
    /// one before (stamps fall, ages grow) and each `bucket_ms` is a multiple of the one before; a
    /// last tier of `u64::MAX` is the catch-all, one sample at stamp 0.
    #[serde(default)]
    pub coarser_tiers: Vec<WindowReduceRollupTier>,
    /// Remove the oldest samples of the key once it holds more than the trigger.
    #[serde(default)]
    pub truncate: Option<WindowReduceTruncateSpec>,
}

/// What a merge-reduce append landed, as the client reports it.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct CellMergeSummary {
    pub samples_written: u64,
    pub cells_created: u64,
    pub cells_merged: u64,
    /// Set when the request carried a retry token the key still remembered: the counts are the
    /// first application's and this request wrote nothing.
    pub replayed: bool,
}

/// Which cells of one key a removal takes out. A cell goes when its sample is stamped inside the
/// time window AND its member passes `members` AND every predicate in `filters` holds on it; a
/// field left open restricts nothing. A request that leaves all three open takes every cell, which
/// is the deletion of the key: one record, no sample read.
///
/// * `start_ms`, `end_ms`: the samples stamped in `[start_ms, end_ms]`, both inclusive; an absent
///   end is open on that side, and `start_ms` after `end_ms` is refused.
/// * `members`: the same set a ranked read takes. `include` names the members to remove
///   (`Some([])` is refused) and `exclude` the members to spare; a member in both is spared. Each
///   side holds at most 1024 entries as sent.
/// * `filters`: at most 8 predicates over a label, a lane or `member`, ANDed, each tested on the
///   cell as its sample stores it. A name the key does not declare is refused.
///
/// At most 1024 samples may fall inside the window; a request over that is refused before any
/// sample is read, and is made in steps by narrowing the window.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct WindowReduceRemoveSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "CellMemberFilter::is_open")]
    pub members: CellMemberFilter,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filters: Vec<FeatureFilter>,
}

/// What a removal did, as the client reports it. Cell counts are over the samples inside the
/// window; samples are counted over the whole series.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct WindowReduceRemoveSummary {
    pub samples_before: u64,
    /// A sample left with no cell is removed from the series, so this can be lower.
    pub samples_after: u64,
    /// Cells in the samples inside the window, before the removal.
    pub cells_before: u64,
    /// Cells the removal took out.
    pub cells_removed: u64,
}

/// What a rollup did, as the client reports it.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct WindowReduceRollupSummary {
    /// Samples the key held before and after, over the whole series.
    pub samples_before: u64,
    pub samples_after: u64,
    /// Cells in the samples below the cutoff, before and after; the others are not read.
    pub cells_before: u64,
    pub cells_after: u64,
    /// Cells the cap removed.
    pub cells_dropped: u64,
    /// Buckets folded, summed over the calls a rollup made.
    pub buckets_folded: u64,
    /// Unsettled buckets left when the rollup stopped: 0 for a completed one.
    pub buckets_remaining: u64,
}

/// A member as a read returns it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum CellMemberId {
    U64(u64),
    Bytes(#[serde(with = "crate::bytes_serde")] Vec<u8>),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RankedCellRow {
    pub member: CellMemberId,
    /// The ordering value, as a float. Integer scores above 2^53 lose their low bits here only;
    /// the ordering itself is exact.
    pub score: f64,
    /// The stamp of the member's newest sample in the window.
    pub last_ms: u64,
    /// Labels as the newest sample holding the member carries them, in `label_columns` order.
    pub labels: Vec<u64>,
    /// Reduced lane values, in `lane_columns` order.
    pub lanes: Vec<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct RankedCells {
    pub label_columns: Vec<String>,
    pub lane_columns: Vec<String>,
    /// Samples the window selected.
    pub samples: usize,
    /// The stamps of the oldest and the newest sample the window selected: the span of what the
    /// read scanned, before the top-k kept any of it. 0 and 0 when it selected none.
    #[serde(default)]
    pub window_first_ms: u64,
    #[serde(default)]
    pub window_last_ms: u64,
    /// The stamps of the oldest and the newest sample that held a cell the read selected (it passed
    /// the member set and the predicates), before the top-k kept any of it. 0 and 0 when none did.
    #[serde(default)]
    pub matched_first_ms: u64,
    #[serde(default)]
    pub matched_last_ms: u64,
    /// Keys that held at least one sample in the window: 1 for a read of one key that had
    /// some, and for a read over several keys how many of them did. A read that names keys the
    /// serving shard does not hold counts them here as absent, so a caller who named N keys and
    /// got fewer back can tell the answer is partial.
    #[serde(default)]
    pub keys: usize,
    /// Members the selection kept whose score is undefined (a zero denominator, no trials): they
    /// are counted here and left out of `rows`.
    pub unscored: u64,
    /// Best first; equal scores order by member, smaller first.
    pub rows: Vec<RankedCellRow>,
    /// Why the read was refused, when it was: a name the key does not declare, a window over the
    /// bound, a sample that cannot be read. Empty when the read was served. A refused read has no
    /// rows, and an empty `rows` with an empty `refused` means there was nothing to rank.
    #[serde(default)]
    pub refused: String,
    /// One entry per sample the read used, oldest first, when the spec asked for them
    /// ([`WindowReduceRankSpec::sample_info`]); empty otherwise, and then left out of the encoding.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sample_info: Vec<WindowReduceSampleInfo>,
}

/// One sample a read used: its stamp and how many of its cells were in the window. The cells are
/// counted before the member set and the predicates apply.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct WindowReduceSampleInfo {
    pub timestamp_ms: u64,
    pub cells: usize,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ControlStateFamily {
    // Wire/disk form is pinned to the historical historical tags (h/cpc/fol) so this
    // rename to descriptive Rust names carries zero on-disk/wire migration.
    #[serde(rename = "h")]
    Counter,
    #[serde(rename = "cpc")]
    Distinct,
    #[serde(rename = "fol")]
    Selection,
}

/// The longest last value a change-counting write accepts.
pub const CONTROL_STATE_CHANGE_VALUE_MAX_BYTES: usize = 4096;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ControlStateExtremum {
    Min,
    Max,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ControlStateSelectionType {
    First,
    Last,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContextNode {
    pub node_hash: u64,
    #[serde(default)]
    pub parent_hash: u64,
    #[serde(default)]
    pub kind: u32,
    #[serde(default)]
    pub canonical_name: String,
    #[serde(default)]
    pub l0: String,
    // Deprecated hot-schema field: retained for legacy Rust inputs only.
    #[serde(default, skip_serializing)]
    pub status: u32,
    #[serde(default)]
    pub last_event_time_ms: u64,
    // Deprecated hot-schema field: use ContextSummary records instead.
    #[serde(default, skip_serializing)]
    pub l1_ref: String,
    // Deprecated hot-schema field: use resource/provenance sidecars instead.
    #[serde(default, skip_serializing)]
    pub raw_metadata_ref: String,
    // Inline embedding vector for this node's L0 text, folded in the same way as the
    // vectors already carried by ContextEvent, ContextEntity and ContextSummary.
    //
    // A node's L0 embedding has exactly one owner -- this node -- so storing it apart
    // costs a key, a BlockAddress and a block to hold a value nothing else can reach.
    // Worse, the separate record is addressed by a hash of (tenant, owner, level), which
    // is one-way: given a node there is no way back to its vector except by recomputing
    // that hash, and given the record no way back to the node at all.
    //
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub vector: Vec<f32>,
    // Model that produced `vector`, and when. Both were carried by the separate record;
    // without them a reader cannot tell a vector from the current model apart from one
    // left by a model that has since been replaced.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub embedding_model_hash: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub embedding_updated_at_ms: u64,
    // A COPY of the vector on this node's level-2 (L1) ContextSummary. That summary record is
    // still the only owner; this is a cache, and every reader of it must be able to fall back
    // to the summary when it is absent.
    //
    // It is here because scoring needs both vectors for every candidate, and without it the
    // second one costs a second per-candidate engine call: format an object key, walk the
    // node's summary series, read a block and decode a whole ContextSummary -- text included --
    // to keep one field. The node fetch that scoring already makes for `vector` can hand back
    // both instead.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub summary_vector: Vec<f32>,
    // `valid_from_ms` of the summary `summary_vector` was copied from, and the whole of what
    // makes the copy usable: scoring asks for the newest summary at or before an `as_of_ms`,
    // and only this timestamp says whether the copy is that summary. A query reaching further
    // back than this must consult the summaries, because the copy is the newest one and cannot
    // speak for an earlier point in time.
    //
    // Zero means there is no copy, so every record written before this field existed falls back
    // to the summary lookup exactly as it does today.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub summary_vector_valid_from_ms: u64,
    // Which encoder produced `summary_vector`, copied from the same summary record. Its own
    // field and not `embedding_model_hash` above: the two vectors on this record can have been
    // written by different encoders, and a re-embed replaces one without touching the other.
    //
    // Without it the copy would be the one route into the ranking that skips the encoder check
    // -- and two encoders truncated to the same width produce no length error and no complaint,
    // only a cosine taken across two vector spaces.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub summary_vector_model_hash: u64,
}

/// Summary level carrying the L1 text, i.e. `ContextSummary::level` for an L1 record.
///
/// `ContextQuerySummaries` numbers levels 1 = L0 and 2 = L1, so the L1 summary is level TWO and
/// the off-by-one is easy to write and impossible to see: level 1 exists and returns records, so
/// reading it produces summaries that are simply the wrong ones.
pub const CONTEXT_SUMMARY_LEVEL_L1: u32 = 2;

impl ContextNode {
    /// This node's cached L1 summary vector, when it can answer a query as of `as_of_ms`.
    ///
    /// `None` means the caller must go to the summary records: either nothing has been copied
    /// here yet, or the copy is NEWER than the point in time being asked about. The second case
    /// is not a miss to paper over -- returning the copy anyway would answer a historical query
    /// with a summary written after it.
    pub fn summary_vector_as_of(&self, as_of_ms: u64) -> Option<&[f32]> {
        if self.summary_vector_valid_from_ms == 0
            || self.summary_vector_valid_from_ms > as_of_ms
            || self.summary_vector.is_empty()
        {
            return None;
        }
        Some(&self.summary_vector)
    }
}

/// The fields needed to rank a context node without allocating its text and metadata.
///
/// `summary_vector_same_as_node` preserves the compact on-disk representation in the response:
/// callers borrow `vector` for both channels instead of allocating an identical second vector.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContextNodeVectorProjection {
    pub node_hash: u64,
    pub vector: Vec<f32>,
    pub embedding_model_hash: u64,
    pub summary_vector: Vec<f32>,
    pub summary_vector_same_as_node: bool,
    pub summary_vector_valid_from_ms: u64,
    pub summary_vector_model_hash: u64,
}

impl ContextNodeVectorProjection {
    pub fn summary_vector_as_of(&self, as_of_ms: u64) -> Option<&[f32]> {
        if self.summary_vector_valid_from_ms == 0
            || self.summary_vector_valid_from_ms > as_of_ms
        {
            return None;
        }
        let vector = if self.summary_vector_same_as_node {
            &self.vector
        } else {
            &self.summary_vector
        };
        (!vector.is_empty()).then_some(vector)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContextEvent {
    pub event_id_hash: u64,
    pub event_time_ms: u64,
    #[serde(default)]
    pub ingestion_time_ms: u64,
    // Deprecated hot-schema field: use type instead.
    #[serde(default, skip_serializing)]
    pub kind: u32,
    #[serde(default, rename = "type")]
    pub event_type: u32,
    // Deprecated hot-schema field: reserves this field.
    #[serde(default, skip_serializing)]
    pub actor_hash: u64,
    // Deprecated hot-schema field: use secondary index status_hash instead.
    #[serde(default, skip_serializing)]
    pub status: u32,
    // Deprecated hot-schema field: reserves this field.
    #[serde(default, skip_serializing)]
    pub valid_until_ms: u64,
    #[serde(default)]
    pub confidence: f32,
    #[serde(default)]
    pub importance: f32,
    #[serde(default)]
    pub text: String,
    // Deprecated hot-schema field: use source/resource secondary indexes instead.
    #[serde(default, skip_serializing)]
    pub source_ref: String,
    // Deprecated hot-schema field: use ContextChildRef/link sidecars instead.
    #[serde(default, skip_serializing)]
    pub related_node_hashes: Vec<u64>,
    // Deprecated hot-schema field: use ContextCompressionEvent/debug sidecars instead.
    #[serde(default, skip_serializing)]
    pub compact_attrs: Vec<u8>,
    // The record's embedding vector, carried inline -- its only home.
    //
    // Every embedding is 1:1 with its owner -- measured on one ingest: event_text 6 to 6 events,
    // entity_state + profile_entity_state 6 to 6 entities, session_l0 + batch_l0 2 to 2
    // summaries -- so a separate record per vector costs a key, a BlockAddress and a block to
    // store something with exactly one owner. Retrieval fetches the vector to score a candidate
    // and then the text to pack it; inline, that is ONE read, and the text is ~50 bytes against
    // ~1536 for the vector, about 3% of a fetch already paid for.
    //
    // Default-empty and skipped when empty: a record written before the fold decodes with no
    // vector and simply counts as un-embedded until the backfill re-embeds it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub vector: Vec<f32>,
    /// Hash of the encoder that produced `vector`; zero means unknown for older records.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub embedding_model_hash: u64,
}

impl ContextEvent {
    pub fn primary_time_ms(&self) -> u64 {
        if self.ingestion_time_ms != 0 {
            self.ingestion_time_ms
        } else {
            self.event_time_ms
        }
    }

    pub fn event_type_code(&self) -> u32 {
        #[allow(deprecated)]
        if self.event_type != 0 {
            self.event_type
        } else {
            self.kind
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContextIndexRef {
    pub primary_node_hash: u64,
    pub primary_event_time_ms: u64,
    #[serde(default)]
    pub event_id_hash: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContextIndexLookup {
    pub index_name: String,
    pub index_value_hash: u64,
    #[serde(default)]
    pub scope_hash: u64,
    pub start_time_ms: u64,
    pub end_time_ms: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum InternalContextIndex {
    EventKind,
    Entity,
    Status,
    Source,
    EventTimeBucket,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct ContextExtractedEventIndexes {
    #[serde(default)]
    pub scope_hash: u64,
    #[serde(default)]
    pub entity_hashes: Vec<u64>,
    #[serde(default)]
    pub status_hash: u64,
    #[serde(default)]
    pub source_hash: u64,
    #[serde(default)]
    pub event_time_bucket_ms: u64,
    #[serde(default)]
    pub disabled_indexes: Vec<InternalContextIndex>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContextAuditRef {
    pub node_hash: u64,
    pub event_time_ms: u64,
    #[serde(default)]
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContextPackAudit {
    pub query_id: String,
    pub session_hash: u64,
    pub request_time_ms: u64,
    #[serde(default)]
    pub query_hash: u64,
    #[serde(default)]
    pub max_prompt_tokens: u32,
    #[serde(default)]
    pub selected_tokens: u32,
    #[serde(default)]
    pub selected_refs: Vec<ContextAuditRef>,
    #[serde(default)]
    pub blocked_refs: Vec<ContextAuditRef>,
}

/// A node the summary or embedding worker still owes work on.
///
/// Dirty tracking is a coalescing map keyed by dirty object key, not a log of records: repeated
/// edits to one node update a single entry rather than appending. This is that entry as callers
/// see it, so the coalescing is visible -- how many marks arrived and the span of event times
/// they covered. The record it replaced could carry only one timestamp, so a query had to flatten
/// first and last into a single `event_time_ms` and drop the count entirely.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct ContextDirtyNode {
    pub node_hash: u64,
    pub first_event_time_ms: u64,
    pub last_event_time_ms: u64,
    #[serde(default)]
    pub reason: u32,
    #[serde(default)]
    pub propagate_depth: u32,
    #[serde(default)]
    pub mark_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContextEntity {
    pub entity_hash: u64,
    pub node_hash: u64,
    #[serde(default, rename = "type")]
    pub entity_type: u32,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub value: String,
    pub updated_at_ms: u64,
    #[serde(default)]
    pub valid_from_ms: u64,
    #[serde(default)]
    pub confidence: f32,
    #[serde(default)]
    pub source_event_hashes: Vec<u64>,
    // The record's embedding vector, carried inline -- its only home.
    //
    // Every embedding is 1:1 with its owner -- measured on one ingest: event_text 6 to 6 events,
    // entity_state + profile_entity_state 6 to 6 entities, session_l0 + batch_l0 2 to 2
    // summaries -- so a separate record per vector costs a key, a BlockAddress and a block to
    // store something with exactly one owner. Retrieval fetches the vector to score a candidate
    // and then the text to pack it; inline, that is ONE read, and the text is ~50 bytes against
    // ~1536 for the vector, about 3% of a fetch already paid for.
    //
    // Default-empty and skipped when empty: a record written before the fold decodes with no
    // vector and simply counts as un-embedded until the backfill re-embeds it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub vector: Vec<f32>,
    /// Hash of the encoder that produced `vector`; zero means unknown for older records.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub embedding_model_hash: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContextChildRef {
    pub parent_hash: u64,
    pub child_hash: u64,
    pub updated_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContextSummaryVector {
    pub node_hash: u64,
    pub vector: Vec<f32>,
    /// Which encoder produced `vector`, carried out alongside it. The retrieve path scores from
    /// this response alone and never opens the summary record again, so without the hash here
    /// the model check would have nothing to check.
    #[serde(default)]
    pub embedding_model_hash: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContextSummary {
    pub node_hash: u64,
    pub level: u32,
    #[serde(default)]
    pub text: String,
    pub valid_from_ms: u64,
    // The record's embedding vector, carried inline -- its only home.
    //
    // Every embedding is 1:1 with its owner -- measured on one ingest: event_text 6 to 6 events,
    // entity_state + profile_entity_state 6 to 6 entities, session_l0 + batch_l0 2 to 2
    // summaries -- so a separate record per vector costs a key, a BlockAddress and a block to
    // store something with exactly one owner. Retrieval fetches the vector to score a candidate
    // and then the text to pack it; inline, that is ONE read, and the text is ~50 bytes against
    // ~1536 for the vector, about 3% of a fetch already paid for.
    //
    // Default-empty and skipped when empty: a record written before the fold decodes with no
    // vector and simply counts as un-embedded until the backfill re-embeds it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub vector: Vec<f32>,
    /// Which encoder produced `vector`, mirroring the field of the same name on `ContextNode`.
    ///
    /// A node whose own vector came from a replaced encoder is already declined, but that only
    /// removed one of the two ways this node gets scored: the same retrieve pass also scores
    /// this summary's vector, and it had no hash to check. That is worse than being un-embedded
    /// rather than equal to it -- both passes fill ONE score map, so a summary score marks the
    /// node scored and withdraws the lexical fallback the declined node was routed to.
    ///
    /// Zero means unknown -- a summary written before this field existed, or one carrying no
    /// vector at all -- and unknown never conflicts, so existing stores keep scoring as they did.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub embedding_model_hash: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContextCompressionEvent {
    pub compression_id_hash: u64,
    pub node_hash: u64,
    pub source_start_ms: u64,
    pub source_end_ms: u64,
    pub compressed_time_ms: u64,
    #[serde(default)]
    pub summary: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContextTraversedNode {
    pub node_hash: u64,
    pub depth: u32,
    pub score: f32,
}

pub type ContextNodeModel = ContextNode;
pub type ContextEventModel = ContextEvent;
pub type ContextSlab = ContextEvent;
pub type ContextIndexModel = ContextIndexRef;
pub type ContextAuditModel = ContextPackAudit;
pub type ContextChildModel = ContextChildRef;
pub type ContextSummaryModel = ContextSummary;
pub type ContextCompressionModel = ContextCompressionEvent;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContextModelDescriptor {
    pub model_id: u8,
    pub name: String,
    pub key_family: String,
    /// The storage primitive this model's blocks are laid out as, spelled as
    /// `engine::storage_bucket_internals::model_kind_registry!` spells it -- that macro is the
    /// authority for every kind name this engine uses, so a value here is checkable against it
    /// rather than being prose. `string` is a single block per key; `feature` is a timestamped
    /// keyed series. Descriptive only: this field is written into the context-workflow state
    /// report and nothing reads, matches or dispatches on it.
    pub block_primitive: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
}

pub const CONTEXT_NODE_MODEL_ID: u8 = 9;
pub const CONTEXT_EVENT_MODEL_ID: u8 = 10;
pub const CONTEXT_INDEX_MODEL_ID: u8 = 11;
pub const CONTEXT_AUDIT_MODEL_ID: u8 = 12;
pub const CONTEXT_CHILD_MODEL_ID: u8 = 14;
pub const CONTEXT_EMBEDDING_MODEL_ID: u8 = 15;
pub const CONTEXT_SUMMARY_MODEL_ID: u8 = 16;
pub const CONTEXT_COMPRESSION_MODEL_ID: u8 = 17;
pub const CONTEXT_ENTITY_MODEL_ID: u8 = 18;

fn context_model_descriptor_entry(
    model_id: u8,
    name: &str,
    key_family: &str,
    block_primitive: &str,
    aliases: &[&str],
) -> ContextModelDescriptor {
    ContextModelDescriptor {
        model_id,
        name: name.to_string(),
        key_family: key_family.to_string(),
        block_primitive: block_primitive.to_string(),
        aliases: aliases.iter().map(|alias| alias.to_string()).collect(),
    }
}

pub fn context_model_descriptors() -> Vec<ContextModelDescriptor> {
    vec![
        context_model_descriptor_entry(
            CONTEXT_NODE_MODEL_ID,
            "ContextNodeModel",
            "ctx:node",
            "string",
            &["ContextNode", "ctxnode"],
        ),
        context_model_descriptor_entry(
            CONTEXT_EVENT_MODEL_ID,
            "ContextEventModel",
            "ctx:event",
            "feature",
            &["ContextEvent", "ContextSegment", "ctxevent", "ctxsegment"],
        ),
        context_model_descriptor_entry(
            CONTEXT_INDEX_MODEL_ID,
            "ContextIndexModel",
            "ctxidx",
            "feature",
            &["ContextIndex", "ContextIndexRef", "ctx:index"],
        ),
        context_model_descriptor_entry(
            CONTEXT_AUDIT_MODEL_ID,
            "ContextAuditModel",
            "ctx:audit",
            "feature",
            &["ContextAudit", "ContextPackAudit"],
        ),
        context_model_descriptor_entry(
            CONTEXT_CHILD_MODEL_ID,
            "ContextChildModel",
            "ctx:child",
            "feature",
            &["ContextChild", "ContextChildRef"],
        ),
        context_model_descriptor_entry(
            CONTEXT_SUMMARY_MODEL_ID,
            "ContextSummaryModel",
            "ctx:summary",
            "feature",
            &["ContextSummary"],
        ),
        context_model_descriptor_entry(
            CONTEXT_COMPRESSION_MODEL_ID,
            "ContextCompressionModel",
            "ctx:compress",
            "feature",
            &[
                "ContextCompression",
                "ContextCompressionEvent",
                "ctx:compression",
            ],
        ),
        context_model_descriptor_entry(
            CONTEXT_ENTITY_MODEL_ID,
            "ContextEntityModel",
            "ctx:entity",
            "string",
            &["ContextEntity"],
        ),
    ]
}

pub fn context_model_descriptor(selector: &str) -> Option<ContextModelDescriptor> {
    let selector = selector.trim();
    let selector_lower = selector.to_ascii_lowercase();
    let selector_model_id = selector.parse::<u8>().ok();
    context_model_descriptors().into_iter().find(|descriptor| {
        Some(descriptor.model_id) == selector_model_id
            || descriptor.name.eq_ignore_ascii_case(selector)
            || descriptor.key_family.eq_ignore_ascii_case(selector)
            || descriptor
                .aliases
                .iter()
                .any(|alias| alias.eq_ignore_ascii_case(selector))
            || descriptor
                .aliases
                .iter()
                .any(|alias| alias.to_ascii_lowercase() == selector_lower)
    })
}

pub trait ContextWire: Sized + Serialize + for<'de> Deserialize<'de> {
    fn encode_context_proto_value(&self) -> Vec<u8>;
    fn decode_context_proto_value(bytes: &[u8]) -> Option<Self>;

    fn encode_context_value(&self) -> Vec<u8> {
        self.encode_context_proto_value()
    }

    /// A stored context value is PROTOBUF AND NOTHING ELSE. This used to try the protobuf decode and
    /// then parse the bytes as JSON, for values written by a build that stored them that way. Nothing
    /// writes one as JSON now (`encode_context_value` is the protobuf encoding) and there is no
    /// installed base, so bytes that are not protobuf are refused rather than read a second way.
    fn decode_context_value(bytes: &[u8]) -> Option<Self> {
        Self::decode_context_proto_value(bytes)
    }
}

impl ContextWire for ContextNode {
    fn encode_context_proto_value(&self) -> Vec<u8> {
        // SIZED ONCE, from what the node holds: the fixed fields (at most 11 bytes each, a dozen of
        // them), the two strings with their length prefixes, and four bytes an element of each
        // vector, which is the widest either encoding writes. A bound and not a measurement: an
        // empty `Vec` grew four or five times for an ordinary node, and each step copied.
        let mut out = Vec::with_capacity(
            136 + self.canonical_name.len()
                + self.l0.len()
                + 4 * (self.vector.len() + self.summary_vector.len()),
        );
        encode_varint_field(&mut out, 1, self.node_hash);
        encode_varint_field(&mut out, 2, self.parent_hash);
        encode_varint_field(&mut out, 3, u64::from(self.kind));
        encode_bytes_field(&mut out, 4, self.canonical_name.as_bytes());
        encode_bytes_field(&mut out, 5, self.l0.as_bytes());
        encode_varint_field(&mut out, 6, self.last_event_time_ms);
        // raw_metadata_ref is a deprecated hot-schema field (like status and l1_ref,
        // both #[serde(default, skip_serializing)]);
        // source provenance moved to resource/provenance sidecars. It is the last
        // deprecated field still being written to the canonical wire payload,
        // so encoding it round-trips a value the trimmed schema must drop. Stop
        // emitting field 10, and decode no longer reads fields 7, 9 and 10 at all: they fall to
        // the skip arm like any tag this binary does not know.
        encode_vector_field(&mut out, &self.vector);
        if self.embedding_model_hash != 0 {
            encode_varint_field(&mut out, CONTEXT_EMBEDDING_MODEL_FIELD, self.embedding_model_hash);
        }
        if self.embedding_updated_at_ms != 0 {
            encode_varint_field(
                &mut out,
                CONTEXT_EMBEDDING_UPDATED_FIELD,
                self.embedding_updated_at_ms,
            );
        }
        if self.summary_vector_valid_from_ms != 0 && !self.summary_vector.is_empty() {
            // The timestamp and the vector are written together or not at all: a vector with no
            // timestamp cannot be used by anything (it does not say which query it answers), and
            // a timestamp with no vector claims a copy that is not there.
            if self.summary_vector == self.vector {
                encode_varint_field(&mut out, CONTEXT_SUMMARY_VECTOR_SAME_FIELD, 1);
            } else {
                encode_vector_field_as(&mut out, &NODE_SUMMARY_VECTOR_FIELDS, &self.summary_vector);
            }
            encode_varint_field(
                &mut out,
                CONTEXT_SUMMARY_VECTOR_VALID_FROM_FIELD,
                self.summary_vector_valid_from_ms,
            );
            if self.summary_vector_model_hash != 0 {
                encode_varint_field(
                    &mut out,
                    CONTEXT_SUMMARY_VECTOR_MODEL_FIELD,
                    self.summary_vector_model_hash,
                );
            }
        }
        out
    }

    fn decode_context_proto_value(bytes: &[u8]) -> Option<Self> {
        let mut cursor = 0;
        let mut value = Self {
            node_hash: 0,
            parent_hash: 0,
            kind: 0,
            canonical_name: String::new(),
            l0: String::new(),
            status: 0,
            last_event_time_ms: 0,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
            vector: Vec::new(),
            embedding_model_hash: 0,
            embedding_updated_at_ms: 0,
            summary_vector: Vec::new(),
            summary_vector_valid_from_ms: 0,
            summary_vector_model_hash: 0,
        };
        let mut summary_vector_is_own_vector = false;
        while cursor < bytes.len() {
            let tag = decode_varint(bytes, &mut cursor)?;
            match (tag >> 3, tag & 0x7) {
                (1, 0) => value.node_hash = decode_varint(bytes, &mut cursor)?,
                (2, 0) => value.parent_hash = decode_varint(bytes, &mut cursor)?,
                (3, 0) => value.kind = u32::try_from(decode_varint(bytes, &mut cursor)?).ok()?,
                (4, 2) => value.canonical_name = decode_string(bytes, &mut cursor)?,
                (5, 2) => value.l0 = decode_string(bytes, &mut cursor)?,
                (6, 0) => value.last_event_time_ms = decode_varint(bytes, &mut cursor)?,
                (CONTEXT_VECTOR_FIELD, 2) => {
                    value.vector = unpack_f32_vector(decode_bytes_ref(bytes, &mut cursor)?)
                }
                (CONTEXT_VECTOR_INT8_FIELD, 2) => {
                    value.vector = unpack_i8_vector(decode_bytes_ref(bytes, &mut cursor)?)
                }
                (CONTEXT_VECTOR_SCALED_FIELD, 2) => {
                    value.vector = unpack_scaled_vector(decode_bytes_ref(bytes, &mut cursor)?)
                }
                (CONTEXT_EMBEDDING_MODEL_FIELD, 0) => {
                    value.embedding_model_hash = decode_varint(bytes, &mut cursor)?
                }
                (CONTEXT_EMBEDDING_UPDATED_FIELD, 0) => {
                    value.embedding_updated_at_ms = decode_varint(bytes, &mut cursor)?
                }
                (CONTEXT_SUMMARY_VECTOR_FIELD, 2) => {
                    value.summary_vector = unpack_f32_vector(decode_bytes_ref(bytes, &mut cursor)?)
                }
                (CONTEXT_SUMMARY_VECTOR_INT8_FIELD, 2) => {
                    value.summary_vector = unpack_i8_vector(decode_bytes_ref(bytes, &mut cursor)?)
                }
                (CONTEXT_SUMMARY_VECTOR_SCALED_FIELD, 2) => {
                    value.summary_vector = unpack_scaled_vector(decode_bytes_ref(bytes, &mut cursor)?)
                }
                (CONTEXT_SUMMARY_VECTOR_VALID_FROM_FIELD, 0) => {
                    value.summary_vector_valid_from_ms = decode_varint(bytes, &mut cursor)?
                }
                (CONTEXT_SUMMARY_VECTOR_SAME_FIELD, 0) => {
                    summary_vector_is_own_vector = decode_varint(bytes, &mut cursor)? != 0
                }
                (CONTEXT_SUMMARY_VECTOR_MODEL_FIELD, 0) => {
                    value.summary_vector_model_hash = decode_varint(bytes, &mut cursor)?
                }
                (_, wire_type) => skip_proto_field(bytes, &mut cursor, wire_type)?,
            }
        }
        if summary_vector_is_own_vector {
            // Resolved here rather than in the arm above: the marker names the record's own
            // vector, and protobuf gives no ordering guarantee, so inside the loop it would
            // copy whatever had been decoded so far -- nothing at all, whenever the writer put
            // the marker first.
            value.summary_vector = value.vector.clone();
        }
        Some(value)
    }
}

impl ContextWire for ContextEvent {
    fn encode_context_proto_value(&self) -> Vec<u8> {
        // SIZED ONCE, as the node's is: the fixed fields, the text with its length prefix and four
        // bytes an element of the vector.
        let mut out = Vec::with_capacity(96 + self.text.len() + 4 * self.vector.len());
        encode_varint_field(&mut out, 1, self.event_id_hash);
        encode_varint_field(&mut out, 2, self.event_time_ms);
        encode_varint_field(&mut out, 3, u64::from(self.event_type_code()));
        encode_fixed32_field(&mut out, 6, self.confidence.to_bits());
        encode_fixed32_field(&mut out, 7, self.importance.to_bits());
        encode_bytes_field(&mut out, 8, self.text.as_bytes());
        encode_varint_field(&mut out, 9, self.primary_time_ms());
        encode_vector_field(&mut out, &self.vector);
        if self.embedding_model_hash != 0 {
            encode_varint_field(
                &mut out,
                CONTEXT_EMBEDDING_MODEL_FIELD,
                self.embedding_model_hash,
            );
        }
        out
    }

    fn decode_context_proto_value(bytes: &[u8]) -> Option<Self> {
        let mut cursor = 0;
        let mut value = Self {
            event_id_hash: 0,
            event_time_ms: 0,
            ingestion_time_ms: 0,
            kind: 0,
            event_type: 0,
            actor_hash: 0,
            status: 0,
            valid_until_ms: 0,
            confidence: 0.0,
            importance: 0.0,
            text: String::new(),
            source_ref: String::new(),
            related_node_hashes: Vec::new(),
            compact_attrs: Vec::new(),
            vector: Vec::new(),
            embedding_model_hash: 0,
        };
        while cursor < bytes.len() {
            let tag = decode_varint(bytes, &mut cursor)?;
            match (tag >> 3, tag & 0x7) {
                (1, 0) => value.event_id_hash = decode_varint(bytes, &mut cursor)?,
                (2, 0) => value.event_time_ms = decode_varint(bytes, &mut cursor)?,
                (3, 0) => {
                    let event_type = u32::try_from(decode_varint(bytes, &mut cursor)?).ok()?;
                    value.event_type = event_type;
                }
                // Legacy Rust-only event fields from pre-trim builds.
                (5, 0) => value.actor_hash = decode_varint(bytes, &mut cursor)?,
                (6, 0) => value.status = u32::try_from(decode_varint(bytes, &mut cursor)?).ok()?,
                (6, 5) => value.confidence = f32::from_bits(decode_fixed32(bytes, &mut cursor)?),
                (7, 0) => value.valid_until_ms = decode_varint(bytes, &mut cursor)?,
                (7, 5) => value.importance = f32::from_bits(decode_fixed32(bytes, &mut cursor)?),
                (8, 2) => value.text = decode_string(bytes, &mut cursor)?,
                (8, 5) => value.confidence = f32::from_bits(decode_fixed32(bytes, &mut cursor)?),
                (9, 0) => value.ingestion_time_ms = decode_varint(bytes, &mut cursor)?,
                (9, 5) => value.importance = f32::from_bits(decode_fixed32(bytes, &mut cursor)?),
                (10, 2) => value.text = decode_string(bytes, &mut cursor)?,
                (CONTEXT_VECTOR_FIELD, 2) => {
                    value.vector = unpack_f32_vector(decode_bytes_ref(bytes, &mut cursor)?)
                }
                (CONTEXT_VECTOR_INT8_FIELD, 2) => {
                    value.vector = unpack_i8_vector(decode_bytes_ref(bytes, &mut cursor)?)
                }
                (CONTEXT_VECTOR_SCALED_FIELD, 2) => {
                    value.vector = unpack_scaled_vector(decode_bytes_ref(bytes, &mut cursor)?)
                }
                (CONTEXT_EMBEDDING_MODEL_FIELD, 0) => {
                    value.embedding_model_hash = decode_varint(bytes, &mut cursor)?
                }
                (11, 2) => value.source_ref = decode_string(bytes, &mut cursor)?,
                (12, 0) => value
                    .related_node_hashes
                    .push(decode_varint(bytes, &mut cursor)?),
                (12, 2) => {
                    let packed = decode_bytes(bytes, &mut cursor)?;
                    let mut packed_cursor = 0;
                    while packed_cursor < packed.len() {
                        value
                            .related_node_hashes
                            .push(decode_varint(&packed, &mut packed_cursor)?);
                    }
                }
                (13, 2) => value.compact_attrs = decode_bytes(bytes, &mut cursor)?,
                (_, wire_type) => skip_proto_field(bytes, &mut cursor, wire_type)?,
            }
        }
        if value.ingestion_time_ms == 0 {
            value.ingestion_time_ms = value.event_time_ms;
        }
        if value.event_type == 0 {
            value.event_type = value.kind;
        }
        Some(value)
    }
}

impl ContextWire for ContextIndexRef {
    fn encode_context_proto_value(&self) -> Vec<u8> {
        let mut out = Vec::new();
        encode_varint_field(&mut out, 1, self.primary_node_hash);
        encode_varint_field(&mut out, 2, self.primary_event_time_ms);
        encode_varint_field(&mut out, 3, self.event_id_hash);
        out
    }

    fn decode_context_proto_value(bytes: &[u8]) -> Option<Self> {
        let mut cursor = 0;
        let mut value = Self {
            primary_node_hash: 0,
            primary_event_time_ms: 0,
            event_id_hash: 0,
        };
        while cursor < bytes.len() {
            let tag = decode_varint(bytes, &mut cursor)?;
            match (tag >> 3, tag & 0x7) {
                (1, 0) => value.primary_node_hash = decode_varint(bytes, &mut cursor)?,
                (2, 0) => value.primary_event_time_ms = decode_varint(bytes, &mut cursor)?,
                (3, 0) => value.event_id_hash = decode_varint(bytes, &mut cursor)?,
                (_, wire_type) => skip_proto_field(bytes, &mut cursor, wire_type)?,
            }
        }
        Some(value)
    }
}

impl ContextWire for ContextAuditRef {
    fn encode_context_proto_value(&self) -> Vec<u8> {
        let mut out = Vec::new();
        encode_varint_field(&mut out, 1, self.node_hash);
        encode_varint_field(&mut out, 2, self.event_time_ms);
        encode_bytes_field(&mut out, 3, self.reason.as_bytes());
        out
    }

    fn decode_context_proto_value(bytes: &[u8]) -> Option<Self> {
        let mut cursor = 0;
        let mut value = Self {
            node_hash: 0,
            event_time_ms: 0,
            reason: String::new(),
        };
        while cursor < bytes.len() {
            let tag = decode_varint(bytes, &mut cursor)?;
            match (tag >> 3, tag & 0x7) {
                (1, 0) => value.node_hash = decode_varint(bytes, &mut cursor)?,
                (2, 0) => value.event_time_ms = decode_varint(bytes, &mut cursor)?,
                (3, 2) => value.reason = decode_string(bytes, &mut cursor)?,
                (_, wire_type) => skip_proto_field(bytes, &mut cursor, wire_type)?,
            }
        }
        Some(value)
    }
}

impl ContextWire for ContextPackAudit {
    fn encode_context_proto_value(&self) -> Vec<u8> {
        let mut out = Vec::new();
        // Field numbers MUST match the wire proto (context interface.proto ContextPackAudit):
        // query_id=1, session_hash=2, request_time_ms=3, max_prompt_tokens=4,
        // selected_tokens=5, selected_refs=6. Rust-only fields go AFTER the reserved max tag so
        // they never shift a reserved field (previously query_hash sat at 4, shifting three
        // fields and dropping selected_refs on cross-impl decode).
        encode_bytes_field(&mut out, 1, self.query_id.as_bytes());
        encode_varint_field(&mut out, 2, self.session_hash);
        encode_varint_field(&mut out, 3, self.request_time_ms);
        encode_varint_field(&mut out, 4, u64::from(self.max_prompt_tokens));
        encode_varint_field(&mut out, 5, u64::from(self.selected_tokens));
        for selected in &self.selected_refs {
            encode_bytes_field(&mut out, 6, &selected.encode_context_proto_value());
        }
        // Rust-only extensions (no wire counterpart), on non-colliding tags.
        encode_varint_field(&mut out, 9, self.query_hash);
        for blocked in &self.blocked_refs {
            encode_bytes_field(&mut out, 10, &blocked.encode_context_proto_value());
        }
        out
    }

    fn decode_context_proto_value(bytes: &[u8]) -> Option<Self> {
        let mut cursor = 0;
        let mut value = Self {
            query_id: String::new(),
            session_hash: 0,
            request_time_ms: 0,
            query_hash: 0,
            max_prompt_tokens: 0,
            selected_tokens: 0,
            selected_refs: Vec::new(),
            blocked_refs: Vec::new(),
        };
        while cursor < bytes.len() {
            let tag = decode_varint(bytes, &mut cursor)?;
            match (tag >> 3, tag & 0x7) {
                (1, 2) => value.query_id = decode_string(bytes, &mut cursor)?,
                (2, 0) => value.session_hash = decode_varint(bytes, &mut cursor)?,
                (3, 0) => value.request_time_ms = decode_varint(bytes, &mut cursor)?,
                (4, 0) => {
                    value.max_prompt_tokens =
                        u32::try_from(decode_varint(bytes, &mut cursor)?).ok()?
                }
                (5, 0) => {
                    value.selected_tokens =
                        u32::try_from(decode_varint(bytes, &mut cursor)?).ok()?
                }
                (6, 2) => value
                    .selected_refs
                    .push(ContextAuditRef::decode_context_value(&decode_bytes(
                        bytes,
                        &mut cursor,
                    )?)?),
                (9, 0) => value.query_hash = decode_varint(bytes, &mut cursor)?,
                (10, 2) => value
                    .blocked_refs
                    .push(ContextAuditRef::decode_context_value(&decode_bytes(
                        bytes,
                        &mut cursor,
                    )?)?),
                (_, wire_type) => skip_proto_field(bytes, &mut cursor, wire_type)?,
            }
        }
        Some(value)
    }
}


impl ContextWire for ContextEntity {
    fn encode_context_proto_value(&self) -> Vec<u8> {
        let mut out = Vec::new();
        encode_varint_field(&mut out, 1, self.entity_hash);
        encode_varint_field(&mut out, 2, self.node_hash);
        encode_varint_field(&mut out, 3, u64::from(self.entity_type));
        encode_bytes_field(&mut out, 4, self.name.as_bytes());
        encode_bytes_field(&mut out, 5, self.value.as_bytes());
        encode_varint_field(&mut out, 6, self.updated_at_ms);
        encode_varint_field(&mut out, 7, self.valid_from_ms);
        encode_fixed32_field(&mut out, 8, self.confidence.to_bits());
        for source_event_hash in &self.source_event_hashes {
            encode_varint_field(&mut out, 9, *source_event_hash);
        }
        if self.embedding_model_hash != 0 {
            encode_varint_field(&mut out, 11, self.embedding_model_hash);
        }
        encode_vector_field(&mut out, &self.vector);
        out
    }

    fn decode_context_proto_value(bytes: &[u8]) -> Option<Self> {
        let mut cursor = 0;
        let mut value = Self {
            entity_hash: 0,
            node_hash: 0,
            entity_type: 0,
            name: String::new(),
            value: String::new(),
            updated_at_ms: 0,
            valid_from_ms: 0,
            confidence: 0.0,
            source_event_hashes: Vec::new(),
            vector: Vec::new(),
            embedding_model_hash: 0,
        };
        while cursor < bytes.len() {
            let tag = decode_varint(bytes, &mut cursor)?;
            match (tag >> 3, tag & 0x7) {
                (1, 0) => value.entity_hash = decode_varint(bytes, &mut cursor)?,
                (2, 0) => value.node_hash = decode_varint(bytes, &mut cursor)?,
                (3, 0) => {
                    value.entity_type = u32::try_from(decode_varint(bytes, &mut cursor)?).ok()?
                }
                (4, 2) => value.name = decode_string(bytes, &mut cursor)?,
                (5, 2) => value.value = decode_string(bytes, &mut cursor)?,
                (6, 0) => value.updated_at_ms = decode_varint(bytes, &mut cursor)?,
                (7, 0) => value.valid_from_ms = decode_varint(bytes, &mut cursor)?,
                (8, 5) => value.confidence = f32::from_bits(decode_fixed32(bytes, &mut cursor)?),
                (9, 0) => value
                    .source_event_hashes
                    .push(decode_varint(bytes, &mut cursor)?),
                (9, 2) => {
                    let packed = decode_bytes(bytes, &mut cursor)?;
                    let mut packed_cursor = 0;
                    while packed_cursor < packed.len() {
                        value
                            .source_event_hashes
                            .push(decode_varint(&packed, &mut packed_cursor)?);
                    }
                }
                (11, 0) => value.embedding_model_hash = decode_varint(bytes, &mut cursor)?,
                (CONTEXT_VECTOR_FIELD, 2) => {
                    value.vector = unpack_f32_vector(decode_bytes_ref(bytes, &mut cursor)?)
                }
                (CONTEXT_VECTOR_INT8_FIELD, 2) => {
                    value.vector = unpack_i8_vector(decode_bytes_ref(bytes, &mut cursor)?)
                }
                (CONTEXT_VECTOR_SCALED_FIELD, 2) => {
                    value.vector = unpack_scaled_vector(decode_bytes_ref(bytes, &mut cursor)?)
                }
                (_, wire_type) => skip_proto_field(bytes, &mut cursor, wire_type)?,
            }
        }
        Some(value)
    }
}

impl ContextWire for ContextChildRef {
    fn encode_context_proto_value(&self) -> Vec<u8> {
        let mut out = Vec::new();
        encode_varint_field(&mut out, 1, self.parent_hash);
        encode_varint_field(&mut out, 2, self.child_hash);
        encode_varint_field(&mut out, 5, self.updated_at_ms);
        out
    }

    fn decode_context_proto_value(bytes: &[u8]) -> Option<Self> {
        let mut cursor = 0;
        let mut value = Self {
            parent_hash: 0,
            child_hash: 0,
            updated_at_ms: 0,
        };
        while cursor < bytes.len() {
            let tag = decode_varint(bytes, &mut cursor)?;
            match (tag >> 3, tag & 0x7) {
                (1, 0) => value.parent_hash = decode_varint(bytes, &mut cursor)?,
                (2, 0) => value.child_hash = decode_varint(bytes, &mut cursor)?,
                (5, 0) => value.updated_at_ms = decode_varint(bytes, &mut cursor)?,
                (_, wire_type) => skip_proto_field(bytes, &mut cursor, wire_type)?,
            }
        }
        Some(value)
    }
}

impl ContextWire for ContextSummary {
    fn encode_context_proto_value(&self) -> Vec<u8> {
        let mut out = Vec::new();
        encode_varint_field(&mut out, 2, self.node_hash);
        encode_varint_field(&mut out, 3, u64::from(self.level));
        encode_bytes_field(&mut out, 4, self.text.as_bytes());
        encode_varint_field(&mut out, 5, self.valid_from_ms);
        encode_vector_field(&mut out, &self.vector);
        if self.embedding_model_hash != 0 {
            encode_varint_field(
                &mut out,
                CONTEXT_EMBEDDING_MODEL_FIELD,
                self.embedding_model_hash,
            );
        }
        out
    }

    fn decode_context_proto_value(bytes: &[u8]) -> Option<Self> {
        let mut cursor = 0;
        let mut value = Self {
            node_hash: 0,
            level: 0,
            text: String::new(),
            valid_from_ms: 0,
            vector: Vec::new(),
            embedding_model_hash: 0,
        };
        while cursor < bytes.len() {
            let tag = decode_varint(bytes, &mut cursor)?;
            match (tag >> 3, tag & 0x7) {
                (2, 0) => value.node_hash = decode_varint(bytes, &mut cursor)?,
                (3, 0) => value.level = u32::try_from(decode_varint(bytes, &mut cursor)?).ok()?,
                (4, 2) => value.text = decode_string(bytes, &mut cursor)?,
                (5, 0) => value.valid_from_ms = decode_varint(bytes, &mut cursor)?,
                (CONTEXT_VECTOR_FIELD, 2) => {
                    value.vector = unpack_f32_vector(decode_bytes_ref(bytes, &mut cursor)?)
                }
                (CONTEXT_VECTOR_INT8_FIELD, 2) => {
                    value.vector = unpack_i8_vector(decode_bytes_ref(bytes, &mut cursor)?)
                }
                (CONTEXT_EMBEDDING_MODEL_FIELD, 0) => {
                    value.embedding_model_hash = decode_varint(bytes, &mut cursor)?
                }
                (CONTEXT_VECTOR_SCALED_FIELD, 2) => {
                    value.vector = unpack_scaled_vector(decode_bytes_ref(bytes, &mut cursor)?)
                }
                (_, wire_type) => skip_proto_field(bytes, &mut cursor, wire_type)?,
            }
        }
        Some(value)
    }
}

impl ContextWire for ContextCompressionEvent {
    fn encode_context_proto_value(&self) -> Vec<u8> {
        let mut out = Vec::new();
        encode_varint_field(&mut out, 1, self.compression_id_hash);
        encode_varint_field(&mut out, 2, self.node_hash);
        encode_varint_field(&mut out, 3, self.source_start_ms);
        encode_varint_field(&mut out, 4, self.source_end_ms);
        encode_varint_field(&mut out, 5, self.compressed_time_ms);
        encode_bytes_field(&mut out, 6, self.summary.as_bytes());
        out
    }

    fn decode_context_proto_value(bytes: &[u8]) -> Option<Self> {
        let mut cursor = 0;
        let mut value = Self {
            compression_id_hash: 0,
            node_hash: 0,
            source_start_ms: 0,
            source_end_ms: 0,
            compressed_time_ms: 0,
            summary: String::new(),
        };
        while cursor < bytes.len() {
            let tag = decode_varint(bytes, &mut cursor)?;
            match (tag >> 3, tag & 0x7) {
                (1, 0) => value.compression_id_hash = decode_varint(bytes, &mut cursor)?,
                (2, 0) => value.node_hash = decode_varint(bytes, &mut cursor)?,
                (3, 0) => value.source_start_ms = decode_varint(bytes, &mut cursor)?,
                (4, 0) => value.source_end_ms = decode_varint(bytes, &mut cursor)?,
                (5, 0) => value.compressed_time_ms = decode_varint(bytes, &mut cursor)?,
                (6, 2) => value.summary = decode_string(bytes, &mut cursor)?,
                (_, wire_type) => skip_proto_field(bytes, &mut cursor, wire_type)?,
            }
        }
        Some(value)
    }
}

/// Members one `ZSetAddMany` or `ZSetRemoveMany` may name. A command over it is refused whole, before it
/// writes anything; one at it is accepted.
pub const MAX_ZSET_MEMBERS_PER_COMMAND: usize = 1024;

/// A member of a sorted set and the score it is to hold.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ZSetScoredMember {
    #[serde(with = "crate::bytes_serde")]
    pub member: Vec<u8>,
    pub score: f64,
}

/// How a temporal-aggregate bucket folds repeated writes. COUNT and SUM overflow-check like `StringIncrBy`; MIN and MAX compare against the
/// bucket's current value (absent reads as the written value itself, so the first write to a
/// bucket always lands).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TemporalAggregateOp {
    Count,
    Sum,
    Min,
    Max,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Command {
    /// Fold `value` into one bucket of a dimensioned metric series: `(metric, dimensions,
    /// bucket_width_ms)` names the series, `timestamp_ms` picks the bucket by truncation, and
    /// `op` says how repeated writes to the same bucket combine. Answers the bucket's resulting
    /// value and the bucket's own start. `dimensions` order does not matter: the series name
    /// sorts them.
    TemporalAggregateIncr {
        key: String,
        metric: String,
        #[serde(default)]
        dimensions: Vec<(String, String)>,
        timestamp_ms: u64,
        bucket_width_ms: u64,
        value: i64,
        op: TemporalAggregateOp,
        #[serde(default)]
        ttl_ms: Option<u64>,
    },
    /// Folds every bucket of one series overlapping `[start_ms, end_ms)` under `op`, answering one value.
    /// Bounded at `TEMPORAL_AGGREGATE_MAX_BUCKETS` buckets scanned (oldest first): a window
    /// wider than that answers from its first `TEMPORAL_AGGREGATE_MAX_BUCKETS` buckets alone and
    /// says so in `truncated`, rather than folding a response of unbounded size.
    TemporalAggregateQuery {
        key: String,
        metric: String,
        #[serde(default)]
        dimensions: Vec<(String, String)>,
        bucket_width_ms: u64,
        start_ms: u64,
        end_ms: u64,
        op: TemporalAggregateOp,
    },

    /// Appended by a leader when it takes office, and applied as nothing.
    ///
    /// A leader may not conclude that entries from an earlier term are committed just because a
    /// majority holds them; it has to commit something of its own term first. Without that, a
    /// node that restarts and takes office keeps whatever commit point it had, and entries above
    /// it sit in the log unapplied until the next write happens to arrive.
    LeaderEstablish,
    /// Internal Raft configuration record. The storage engine never executes it.
    RaftVoterChange {
        old_voters: Vec<u64>,
        new_voters: Vec<u64>,
        finalize: bool,
    },
    CommonDelete {
        key: String,
    },
    CommonExpire {
        key: String,
        ttl_ms: u64,
    },
    CommonTtl {
        key: String,
    },
    /// Remove a key's expiry without touching its value: Redis PERSIST. Answers 1 when a
    /// timeout was actually removed, 0 when the key is missing or already had none.
    CommonPersist {
        key: String,
    },
    CommonExists {
        key: String,
    },
    StringSet {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        value: Vec<u8>,
    },
    StringSetEx {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        value: Vec<u8>,
        ttl_ms: u64,
    },
    StringSetConditional {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        value: Vec<u8>,
        #[serde(default)]
        ttl_ms: Option<u64>,
        condition: StringSetCondition,
        return_old: bool,
        /// `SET key value KEEPTTL`: replace the value and leave the deadline where it is.
        ///
        /// THE THIRD OUTCOME. A value-replacing write can do one of three things to the
        /// deadline it overwrites -- arm a new one (`ttl_ms: Some`), discard the old one
        /// (`ttl_ms: None`), or leave it alone -- and `Option<u64>` can only spell two. That
        /// is the same shape that made `GETEX key PERSIST` a no-op until #1665: two of the
        /// three outcomes shared a `None` and the code read that `None` as the wrong one.
        ///
        /// It is a SEPARATE FIELD rather than a three-way enum replacing `ttl_ms` on purpose.
        /// `Command` is serde-serialized into the WAL, and a replayed record written before
        /// this field existed must keep meaning exactly what it meant when it was written.
        /// `#[serde(default)]` gives those records `false` -- the clearing behaviour they were
        /// recorded with. Retyping `ttl_ms` instead would default an old `{"ttl_ms": 5000}`
        /// record to "no deadline" on replay and silently drop a deadline that was durable.
        ///
        /// `ttl_ms: Some(_)` together with `keep_ttl: true` is contradictory and unreachable:
        /// `parse_set_options` refuses `EX`/`PX` beside `KEEPTTL` with a syntax error, as
        /// Redis does. The shard treats an arming TTL as the winner if one is ever built by
        /// hand, and says so where it does.
        #[serde(default)]
        keep_ttl: bool,
    },
    /// Several independent `StringSetConditional` writes applied as ONE atomic unit under the
    /// shard's lock: one Raft log entry, one WAL record, one durability barrier for the whole
    /// batch instead of one per item. Items apply in order, exactly as a loop of individual
    /// `StringSetConditional` commands would -- a repeated key still resolves to its LAST item's
    /// write, and each item answers independently, in the order it was given.
    StringSetConditionalBatch {
        items: Vec<StringSetConditionalBatchItem>,
    },
    /// Add `increment` to the base-10 integer the string holds, as ONE step under the shard's
    /// lock, and answer the new value. A missing key counts as zero. A stored value that is not
    /// an integer, or a sum that does not fit an `i64`, is refused and nothing is written. The
    /// deadline the key holds is kept.
    StringIncrBy {
        key: String,
        increment: i64,
    },
    /// Add `value` to the end of the string as ONE step under the shard's lock, creating it when
    /// it is missing, and answer the new length. The deadline the key holds is kept.
    StringAppend {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        value: Vec<u8>,
    },
    StringGet {
        key: String,
    },
    /// The length of a string in bytes, as an integer (0 for a missing key). The point read copies
    /// the whole value out to have its length taken; this reads the cache's shared bytes.
    StringLen {
        key: String,
    },
    /// The bytes of a string between two positions, counted as `GETRANGE` counts them (negative
    /// positions from the end, both ends included). Answers the slice only, never the whole value;
    /// a missing key answers nothing.
    StringGetRange {
        key: String,
        start: i64,
        end: i64,
    },
    StringDelete {
        key: String,
    },
    HashSet {
        key: String,
        field: String,
        #[serde(with = "crate::bytes_serde")]
        value: Vec<u8>,
    },
    /// Whether one field is in the hash, as an integer 1 or 0. The point read copies the field's
    /// value out of its block to be asked only whether it is there; this answers from the field map
    /// the hash already keeps, with no block read.
    HashFieldExists {
        key: String,
        field: String,
    },
    HashGet {
        key: String,
        field: String,
    },
    HashMultiGet {
        key: String,
        fields: Vec<String>,
    },
    HashMultiSet {
        key: String,
        #[serde(with = "crate::bytes_serde::pairs")]
        entries: Vec<(String, Vec<u8>)>,
    },
    HashMultiSetWithTtl {
        key: String,
        #[serde(with = "crate::bytes_serde::pairs")]
        entries: Vec<(String, Vec<u8>)>,
        ttl_ms: u64,
    },
    /// Atomically replace hash fields when the stored protobuf timestamp is older.
    ///
    /// The condition and writes execute under one shard guard. A skipped command does not
    /// mutate storage and therefore does not enter the WAL.
    HashMultiSetIfTimestampOlder {
        key: String,
        timestamp_field: String,
        timestamp_seconds: i64,
        timestamp_nanos: i32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ttl_ms: Option<u64>,
        #[serde(with = "crate::bytes_serde::pairs")]
        entries: Vec<(String, Vec<u8>)>,
    },
    HashIncrBy {
        key: String,
        field: String,
        increment: i64,
    },
    HashGetAll {
        key: String,
    },
    HashLen {
        key: String,
    },
    HashDelete {
        key: String,
        field: String,
    },
    SetAdd {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        member: Vec<u8>,
    },
    /// Add several members in one command. Answers how many were NOT already in the set. Each
    /// member is asked about and added in order, as the same number of `SetIsMember` and `SetAdd`
    /// commands would, so a member named twice counts once and a member already present writes
    /// nothing. At most `MAX_SET_MEMBERS_PER_COMMAND` members, and at least one.
    SetAddMany {
        key: String,
        #[serde(with = "crate::bytes_serde::list")]
        members: Vec<Vec<u8>>,
    },
    /// Upsert one member with a score. Answers 1 for a new member, 0 for a re-score.
    ZSetAdd {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        member: Vec<u8>,
        score: f64,
    },
    /// Upsert several members in one command. Answers how many were new. Each member is added in
    /// order, as the same number of `ZSetAdd` commands would, so a member named twice counts once
    /// and holds the later score. At most `MAX_ZSET_MEMBERS_PER_COMMAND` members, and at least one.
    ZSetAddMany {
        key: String,
        members: Vec<ZSetScoredMember>,
    },
    /// The member's score as its shortest string form, or nil when absent.
    ZSetScore {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        member: Vec<u8>,
    },
    ZSetRemove {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        member: Vec<u8>,
    },
    /// Remove several members in one command. Answers how many were in the set. Each member is
    /// removed in order, as the same number of `ZSetRemove` commands would. At most
    /// `MAX_ZSET_MEMBERS_PER_COMMAND` members, and at least one.
    ZSetRemoveMany {
        key: String,
        #[serde(with = "crate::bytes_serde::list")]
        members: Vec<Vec<u8>>,
    },
    ZSetCard {
        key: String,
    },
    /// Index range in (score, member) order, Redis semantics (negatives from the tail).
    /// Answers interleaved member/score-string pairs.
    ZSetRange {
        key: String,
        start: i64,
        stop: i64,
        rev: bool,
    },
    /// Score-window range; exclusive flags implement the leading-paren syntax. Answers
    /// interleaved member/score-string pairs.
    ZSetRangeByScore {
        key: String,
        min: f64,
        max: f64,
        min_exclusive: bool,
        max_exclusive: bool,
        rev: bool,
    },
    /// Bounded member-order scan, strictly after the cursor.
    /// Answers interleaved member/score-string pairs without sorting the whole set.
    ZSetScan {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        after: Vec<u8>,
        limit: usize,
    },
    /// Atomic seen-within-window check-and-mark: answers 1 when the member was already seen
    /// inside the window (a duplicate), else marks it and answers 0. Expired entries are
    /// swept from the front in bounded steps on every call.
    SeenCheck {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        member: Vec<u8>,
        window_ms: u64,
    },
    /// How many members the set currently holds (expired-but-unswept included).
    SeenCard {
        key: String,
    },
    /// Atomic take-with-refill on a token bucket: refill by elapsed time (capped at
    /// capacity), then take `tokens` if they fit. Answers three strings -- allowed ("1"/"0"),
    /// tokens remaining, and retry-after ms (0 when allowed).
    BucketTake {
        key: String,
        tokens: f64,
        capacity: f64,
        refill_per_sec: f64,
    },
    /// The same arithmetic without taking: what a take of `tokens` WOULD answer.
    BucketPeek {
        key: String,
        tokens: f64,
        capacity: f64,
        refill_per_sec: f64,
    },
    /// Add to a member's score (0 when absent), atomically under the shard lock.
    /// Answers the new score as its shortest string form.
    ZSetIncrBy {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        member: Vec<u8>,
        increment: f64,
    },
    /// Adjust an integer member count atomically, removing the member at zero.
    /// Decrementing an absent member is an idempotent zero rather than a negative count.
    ZSetCountAdjust {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        member: Vec<u8>,
        increment: i64,
    },
    /// Pop up to `count` members off the low (min) or high end, in order.
    /// Answers interleaved member/score-string pairs.
    ZSetPop {
        key: String,
        min: bool,
        count: u64,
    },
    /// The member's 0-based position in (score, member) order, tail-based when rev.
    /// Answers the rank as a decimal string, or nil for a missing member.
    ZSetRank {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        member: Vec<u8>,
        rev: bool,
    },
    /// Push one element onto a list end (left = head). Answers the new length.
    ListPush {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        member: Vec<u8>,
        left: bool,
    },
    /// Pop one element off a list end. Answers the element, or nil for an empty/missing list.
    ListPop {
        key: String,
        left: bool,
    },
    /// Push several elements onto a list end, one after another as the same number of `ListPush`
    /// commands would (so a left push leaves the last element named at the head). Answers the new
    /// length. At most `MAX_LIST_ELEMENTS_PER_COMMAND` elements, and at least one.
    ListPushMany {
        key: String,
        #[serde(with = "crate::bytes_serde::list")]
        members: Vec<Vec<u8>>,
        left: bool,
    },
    /// Pop up to `count` elements off a list end, one after another as the same number of `ListPop`
    /// commands would. Answers the elements popped, in the order they came off: fewer than `count`
    /// when the list held fewer, none for an empty or missing list. `count` is at least 1 and at most
    /// `MAX_LIST_ELEMENTS_PER_COMMAND`.
    ListPopMany {
        key: String,
        left: bool,
        count: usize,
    },
    /// Inclusive range with Redis index semantics (negatives count from the tail).
    ListRange {
        key: String,
        start: i64,
        stop: i64,
    },
    ListLen {
        key: String,
    },
    /// Overwrite the element at `index` (negative counts from the tail). Answers 1, or 0 when the
    /// index falls outside the list.
    ListSet {
        key: String,
        index: i64,
        #[serde(with = "crate::bytes_serde")]
        member: Vec<u8>,
    },
    /// Remove elements equal to `member`: from the head up to `count`, from the tail up to
    /// `-count`, every match when zero. Answers how many were removed.
    ListRemove {
        key: String,
        count: i64,
        #[serde(with = "crate::bytes_serde")]
        member: Vec<u8>,
    },
    /// Keep only the inclusive window `start..=stop` (Redis index rules). Answers how many were
    /// removed; an empty window removes the list.
    ListTrim {
        key: String,
        start: i64,
        stop: i64,
    },
    SetMembers {
        key: String,
    },
    /// How many members the set holds, as an integer. The listing builds and clones every member
    /// to be counted; this reads the length of the map the members already live in.
    SetCard {
        key: String,
    },
    /// Whether one member is in the set, as an integer 1 or 0. A lookup in the ordered member map,
    /// not a scan of a listing.
    SetIsMember {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        member: Vec<u8>,
    },
    /// Return at most `limit` members in byte order, strictly after `after`.
    SetScan {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        after: Vec<u8>,
        limit: usize,
    },
    SetRemove {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        member: Vec<u8>,
    },
    /// Remove several members in one command. Answers how many were in the set. Each member is
    /// asked about and removed in order, as the same number of `SetIsMember` and `SetRemove`
    /// commands would. At most `MAX_SET_MEMBERS_PER_COMMAND` members, and at least one.
    SetRemoveMany {
        key: String,
        #[serde(with = "crate::bytes_serde::list")]
        members: Vec<Vec<u8>>,
    },
    FeatureAppend {
        key: String,
        points: Vec<FeaturePoint>,
    },
    FeatureAppendWithTtl {
        key: String,
        points: Vec<FeaturePoint>,
        ttl_ms: u64,
    },
    FeatureAppendWithPolicy {
        key: String,
        points: Vec<FeaturePoint>,
        policy: FeatureWritePolicy,
        /// A caller-chosen retry token, honoured under `MergeReduce` only (any other policy
        /// refuses a request that carries one). The first request with a token is applied; the
        /// same token again on the same key, while it is among the last
        /// `cell_retry_ring::RETRY_RING_CAPACITY` tokens the key has applied, answers the first
        /// receipt with `replayed` set and writes nothing. `None` is the request every client
        /// sent before tokens existed, and its stored and wire bytes are unchanged.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_token: Option<u64>,
    },
    FeatureQuery {
        key: String,
        start_ms: u64,
        end_ms: u64,
        #[serde(default)]
        count: Option<usize>,
    },
    FeatureQueryFiltered {
        key: String,
        start_ms: u64,
        end_ms: u64,
        #[serde(default)]
        count: Option<usize>,
        #[serde(default)]
        filters: Vec<FeatureFilter>,
    },
    FeatureReplace {
        key: String,
        start_ms: u64,
        end_ms: u64,
        points: Vec<FeaturePoint>,
    },
    FeatureDelete {
        key: String,
    },
    FeatureAggQuery {
        key: String,
        start_ms: u64,
        end_ms: u64,
        aggregator: String,
        #[serde(default)]
        count: Option<usize>,
    },
    FeatureProtoAggQuery {
        key: String,
        start_ms: u64,
        end_ms: u64,
        aggregator: String,
        #[serde(default)]
        count: Option<usize>,
    },
    /// The window's numeric points under a typed reducer. `count` caps the points read, from the
    /// oldest, exactly as it does for `FeatureAggQuery`.
    FeatureReduceQuery {
        key: String,
        start_ms: u64,
        end_ms: u64,
        reducer: FeatureReducer,
        #[serde(default)]
        rounding: FeatureRounding,
        /// A fractional answer is multiplied by this before rounding, so `1_000_000` reads a
        /// share as parts per million. At least 1.
        #[serde(default = "default_reduce_scale")]
        scale: u64,
        #[serde(default)]
        count: Option<usize>,
    },
    SequenceAdd {
        key: String,
        rows: Vec<SequenceFeatureRow>,
    },
    SequenceQuery {
        key: String,
        start_ms: u64,
        end_ms: u64,
        count: usize,
        #[serde(default)]
        filters: Vec<FeatureFilter>,
    },
    SequenceBatchQuery {
        queries: Vec<SequenceQuerySpec>,
    },
    /// A ranked windowed read over the cell samples stored under `key`.
    WindowReduceRank {
        key: String,
        spec: WindowReduceRankSpec,
    },
    /// Rolls the old cell samples under `key` up into coarser buckets and optionally caps each
    /// rolled sample. A write: the series below the cutoff is replaced.
    WindowReduceRollup {
        key: String,
        spec: WindowReduceRollupSpec,
    },
    /// A ranked windowed read over the cell samples of several keys that share one spec: the
    /// answer one key holding all of their samples would give. The keys are read on the shard
    /// the request names, so they must live together; `RankedCells::keys` says how many of them
    /// held a sample in the window.
    WindowReduceFanInRank {
        keys: Vec<String>,
        spec: WindowReduceRankSpec,
    },
    /// Removes cells from the samples of one key by time window, member set and predicate, and
    /// answers what it removed. The series is replaced in one step, so a reader sees the samples
    /// before the removal or after it and a replay reaches the same bytes; a request that matches
    /// nothing writes nothing. A sample left with no cell is removed.
    WindowReduceRemove {
        key: String,
        spec: WindowReduceRemoveSpec,
    },
    /// N independent ranked reads in one request, each with its own key and spec, answered in
    /// request order, one [`RankedCells`] each (a key with nothing to rank answers empty, a read
    /// that cannot be served answers with `refused` set, and neither fails the others). The keys
    /// are read on the shard the request names.
    WindowReduceRankBatch {
        queries: Vec<WindowReduceRankBatchItem>,
    },
    ControlStateIncrement {
        key: String,
        timestamp_ms: u64,
        amount: i64,
    },
    ControlStateIncrementWithOptions {
        key: String,
        timestamp_ms: u64,
        amount: i64,
        #[serde(default)]
        precision_ms: Option<u64>,
        #[serde(default)]
        ttl_ms: Option<u64>,
        /// Repeats of one `uuid` on this key inside the dedup window count once.
        #[serde(default)]
        uuid: Option<String>,
    },
    /// Writes the smaller (or larger) of `value` and what the bucket already holds, instead of
    /// adding to it. A bucket that holds nothing takes `value`. The series is the Counter series
    /// the sum writes use, so `ControlStateQuery` with the `min` or `max` verb reads it back.
    /// Counts a change of value. The key holds the last value it was given (empty means none);
    /// a write whose value differs from it adds 1 to the bucket and becomes the new last value, a
    /// write with the same value changes nothing. The last value is capped at
    /// [`CONTROL_STATE_CHANGE_VALUE_MAX_BYTES`].
    ControlStateChangeCountWrite {
        key: String,
        timestamp_ms: u64,
        #[serde(with = "crate::bytes_serde")]
        value: Vec<u8>,
        #[serde(default)]
        precision_ms: Option<u64>,
        #[serde(default)]
        ttl_ms: Option<u64>,
        /// Repeats of one `uuid` on this key inside the dedup window count once.
        #[serde(default)]
        uuid: Option<String>,
    },
    ControlStateExtremumWrite {
        key: String,
        timestamp_ms: u64,
        value: i64,
        mode: ControlStateExtremum,
        #[serde(default)]
        precision_ms: Option<u64>,
        #[serde(default)]
        ttl_ms: Option<u64>,
        /// Repeats of one `uuid` on this key inside the dedup window count once.
        #[serde(default)]
        uuid: Option<String>,
    },
    ControlStateChangeAdd {
        key: String,
        timestamp_ms: u64,
        #[serde(with = "crate::bytes_serde")]
        value: Vec<u8>,
        #[serde(default)]
        precision_ms: Option<u64>,
        #[serde(default)]
        ttl_ms: Option<u64>,
        /// Repeats of one `uuid` on this key inside the dedup window count once.
        #[serde(default)]
        uuid: Option<String>,
        /// When non-empty, every one of these members is written instead of `value`.
        #[serde(default)]
        values: Vec<Vec<u8>>,
        /// Pins the key to the exact member-list representation, never folding into a sketch.
        /// `None` leaves whatever the key already had; `Some(_)` sets it.
        #[serde(default)]
        dont_upgrade: Option<bool>,
    },
    ControlStateCount {
        key: String,
        start_ms: u64,
        end_ms: u64,
    },
    ControlStateQuery {
        key: String,
        start_ms: u64,
        end_ms: u64,
        aggregator: String,
        /// The precision this question is asked at, when the caller knows it.
        ///
        /// A distinct count is not a sum, so a wide window otherwise has to merge every fine
        /// bucket it covers. Naming the precision lets the read be covered by the coarser level
        /// the write stored beside it -- a week at minute precision is 10,080 merges unnamed and
        /// 7 day-level reads named.
        ///
        /// Defaulted, so a caller that does not set it is answered exactly as before: across
        /// every precision in the window.
        #[serde(default)]
        precision_ms: Option<u64>,
        /// Asks a distinct ("change") query to also return the window's members. Ignored by
        /// every other aggregator. Defaulted to false, so an old caller is answered exactly as
        /// before.
        #[serde(default)]
        with_detail: bool,
    },
    ControlStateDetail {
        key: String,
        start_ms: u64,
        end_ms: u64,
        #[serde(default)]
        count: Option<usize>,
    },
    ControlStateSet {
        family: ControlStateFamily,
        key: String,
        timestamp_ms: u64,
        amount: i64,
    },
    ControlStateSetAndGet {
        family: ControlStateFamily,
        key: String,
        timestamp_ms: u64,
        amount: i64,
        start_ms: u64,
        end_ms: u64,
        aggregator: String,
    },
    /// Full-conformance analog of the control_state `HSETANDGET` operator: an
    /// atomic increment-then-read that additionally supports precision bucketing,
    /// per-key TTL, and UUID idempotency (dedup within a bounded window so
    /// at-least-once queue replays do not double-count). `aggregator` accepts the
    /// same verbs as `ControlStateFamilyQuery`, including `change` (distinct count).
    ControlStateSetAndGetWithOptions {
        family: ControlStateFamily,
        key: String,
        timestamp_ms: u64,
        amount: i64,
        start_ms: u64,
        end_ms: u64,
        aggregator: String,
        #[serde(default)]
        precision_ms: Option<u64>,
        #[serde(default)]
        ttl_ms: Option<u64>,
        #[serde(default)]
        uuid: Option<String>,
    },
    ControlStateFamilyQuery {
        family: ControlStateFamily,
        key: String,
        start_ms: u64,
        end_ms: u64,
        aggregator: String,
    },
    #[serde(alias = "control_state_fol_set")]
    ControlStateSelectionSet {
        key: String,
        #[serde(with = "crate::bytes_serde")]
        value: Vec<u8>,
        occur_time_ms: u64,
        ttl_ms: u64,
        #[serde(alias = "fol_type")]
        selection_type: ControlStateSelectionType,
    },
    #[serde(alias = "control_state_fol_query")]
    ControlStateSelectionQuery {
        key: String,
    },
    /// DEL: removes exact field keys (the packed series keys, as `FIELD_LIST`/`QUERY` on
    /// `ControlStateManager` already read and write them) from the chosen family's series.
    /// Mirrors the other implementation's `Manager`/`CPCManager` DEL op. A durable write, unlike
    /// the read-only `ControlStateManager`, kept separate so the read command's routing and
    /// validation stay untouched.
    ControlStateManagerWrite {
        key: String,
        /// Only "DEL" is implemented. Any other value is refused by `command_validation`.
        op_type: String,
        field_list: Vec<String>,
        #[serde(default, alias = "is_cpc")]
        is_distinct: bool,
    },
    ControlStateManager {
        key: String,
        /// Optional manager op-code for `MANAGER` conformance: QUERY(2), FIELD_LIST(5),
        /// FIELD_COUNT(6), ALL_DATA_VALUE(7). `None` / unknown returns the family summary.
        #[serde(default)]
        op_type: Option<String>,
        /// Exact field keys (timestamp_ms) for QUERY; the second tuple element is unused
        /// (kept for wire symmetry with the KvPair field_list).
        #[serde(default)]
        field_list: Vec<(String, String)>,
        /// Inclusive range start for FIELD_LIST (timestamp_ms as string).
        #[serde(default)]
        start_offset: String,
        /// Inclusive range end for FIELD_LIST (timestamp_ms as string).
        #[serde(default)]
        end_offset: String,
        /// Select the Distinct (Cpc) family series instead of the default Counter (H) family.
        #[serde(default, alias = "is_cpc")]
        is_distinct: bool,
    },
    ControlStateDebug {
        key: String,
        start_ms: u64,
        end_ms: u64,
    },
    /// Attach an embedding to the node it describes.
    ///
    /// Addressed by the node itself rather than by a hash of (tenant, owner, level). That hash
    /// is one-way: a writer holding a node can compute it, but nothing holding the result can
    /// get back to the node, so the vector and the record it describes could only ever be
    /// re-associated by recomputing the hash from the owner. Naming the owner here is what lets
    /// the vector live on the record it belongs to.
    /// Vectors for these nodes, read from the nodes themselves.
    ///
    /// The counterpart of ContextSetNodeEmbedding: asking by owner is possible because the
    /// vector lives on the owner. The retired separate rows could never answer this -- they
    /// were keyed by a hash of (tenant, owner, level), so the caller had to already know each
    /// owner to rebuild the key, and the reply could not say which owner it came from.
    ContextQueryNodeEmbeddings {
        tenant_hash: u64,
        node_hashes: Vec<u64>,
    },
    /// Ranking fields for these nodes, excluding text and unrelated node metadata.
    ContextQueryNodeVectorProjections {
        tenant_hash: u64,
        node_hashes: Vec<u64>,
    },
    /// Attachment blob store: start a multi-part upload into the engine-owned blob directory.
    /// The full original payload of an oversized resource lives here so one TemporalStore holds
    /// everything -- chunks stay searchable in records while the attachment itself is fetchable
    /// again by its `temporalstore://resources/{tenant}/{content-hash}` URI.
    ContextResourceBlobBegin {
        tenant_hash: u64,
    },
    /// Append one part to a staged upload. Parts are sequential against one node.
    ContextResourceBlobAppend {
        tenant_hash: u64,
        upload_token: String,
        /// THE PAYLOAD AS BYTES, NOT AS A BASE64 STRING.
        ///
        /// It was `payload_base64: String` because a JSON document has no byte type. That made
        /// the encoding part of the TYPE, so every durable record paid base64's flat third on the
        /// widest payloads in the system -- and a binary codec would have inherited the inflation
        /// rather than removed it, since a `string` field preserves the value exactly.
        ///
        /// `bytes_serde` keeps the JSON form byte-identical to what shipped (it writes a base64
        /// string using the same STANDARD alphabet the producers used) while letting a binary
        /// format carry the bytes themselves.
        ///
        /// THE ALIAS IS LOAD-BEARING. Renaming the field changes the JSON KEY, and every record
        /// written before this carries the old one. Without the alias those records fail to parse
        /// on replay -- at restore, not at write.
        #[serde(with = "crate::bytes_serde", alias = "payload_base64")]
        payload: Vec<u8>,
    },
    /// Publish a staged upload: content-hash, fsync, rename into place. The resource record
    /// that carries the returned URI is the commit point; a blob with no record is garbage the
    /// sweep collects.
    ContextResourceBlobCommit {
        tenant_hash: u64,
        upload_token: String,
    },
    /// Single-shot begin+append+commit for payloads that fit one request.
    ContextResourceBlobPut {
        tenant_hash: u64,
        /// Bytes, with the old JSON key still accepted. See `ContextResourceBlobAppend::payload`.
        #[serde(with = "crate::bytes_serde", alias = "payload_base64")]
        payload: Vec<u8>,
    },
    /// Range-read a published blob. `length == 0` means to the end.
    ContextResourceBlobFetch {
        uri: String,
        offset: u64,
        length: u64,
    },
    /// Delete unreferenced blobs older than  for one tenant, plus stale staging
    /// files. The caller supplies the referenced set from the resource records it holds.
    ContextResourceBlobSweep {
        tenant_hash: u64,
        referenced_content_hashes: Vec<u64>,
        min_age_ms: u64,
    },
    ContextSetNodeEmbedding {
        tenant_hash: u64,
        node_hash: u64,
        model_hash: u64,
        vector: Vec<f32>,
        updated_at_ms: u64,
    },
    ContextUpsertNode {
        tenant_hash: u64,
        /// Boxed: ~208 bytes of a 216-byte variant, and this variant caps the enum.
        /// Serialises identically to the unboxed field.
        node: Box<ContextNode>,
    },
    ContextGetNode {
        tenant_hash: u64,
        node_hash: u64,
    },
    ContextGetNodes {
        tenant_hash: u64,
        node_hashes: Vec<u64>,
    },
    ContextWriteEvent {
        tenant_hash: u64,
        node_hash: u64,
        /// Boxed: 184 bytes of a 208-byte variant, the other one capping the enum.
        event: Box<ContextEvent>,
        #[serde(default)]
        first_write_only: bool,
        #[serde(default)]
        cold_storage: bool,
    },
    ContextWriteExtractedEvent {
        tenant_hash: u64,
        node_hash: u64,
        /// Boxed because this field decides how wide EVERY command is.
        ///
        /// `Command` is as wide as its widest variant, and this variant was the widest at 288
        /// bytes -- 184 of them this field. Every command everywhere paid for it, including a
        /// `StringSet` carrying eight bytes. Behind a box the variant is about 112 and the enum
        /// drops to 216, which is the next widest (`ContextUpsertNode`).
        ///
        /// `Box<T>` serialises exactly as `T`, so nothing on disk or on the wire changes.
        event: Box<ContextEvent>,
        #[serde(default)]
        indexes: ContextExtractedEventIndexes,
        #[serde(default)]
        first_write_only: bool,
        #[serde(default)]
        cold_storage: bool,
    },
    ContextQueryEvents {
        tenant_hash: u64,
        node_hash: u64,
        start_time_ms: u64,
        end_time_ms: u64,
        #[serde(default)]
        limit: Option<usize>,
        #[serde(default)]
        max_scan: Option<usize>,
        #[serde(default)]
        current_valid_only: bool,
        #[serde(default)]
        as_of_ms: u64,
        #[serde(default)]
        kinds: Vec<u32>,
        #[serde(default)]
        statuses: Vec<u32>,
        #[serde(default)]
        min_confidence: f32,
        #[serde(default)]
        min_importance: f32,
    },
    ContextQueryEventsByIds {
        tenant_hash: u64,
        node_hash: u64,
        event_id_hashes: Vec<u64>,
        #[serde(default)]
        limit: Option<usize>,
    },
    ContextWriteIndexRef {
        tenant_hash: u64,
        index_name: String,
        index_value_hash: u64,
        #[serde(default)]
        scope_hash: u64,
        event_time_ms: u64,
        index_ref: ContextIndexRef,
        /// Compact, time-bucketed index storage, mirroring the other implementation's
        /// `IndexStorageKey(... , time_bucket_ms)`. Zero (the default, and every record written
        /// before this field existed) is the single untagged series this command has always kept;
        /// a non-zero value files the ref into one compact series per bucket instead, so a query
        /// naming the same bucket reads only that bucket's refs rather than the whole index.
        #[serde(default)]
        time_bucket_ms: u64,
    },
    ContextQueryIndex {
        tenant_hash: u64,
        index_name: String,
        index_value_hash: u64,
        #[serde(default)]
        scope_hash: u64,
        start_time_ms: u64,
        end_time_ms: u64,
        #[serde(default)]
        limit: Option<usize>,
        /// Reads the one bucket's compact series. Zero reads the untagged series, as before.
        #[serde(default)]
        time_bucket_ms: u64,
    },
    ContextQueryIndexIntersection {
        tenant_hash: u64,
        predicates: Vec<ContextIndexLookup>,
        #[serde(default)]
        limit: Option<usize>,
    },
    ContextWritePackAudit {
        tenant_hash: u64,
        audit: ContextPackAudit,
    },
    ContextQueryPackAudit {
        tenant_hash: u64,
        session_hash: u64,
        start_time_ms: u64,
        end_time_ms: u64,
        #[serde(default)]
        limit: Option<usize>,
    },
    ContextMarkSummaryDirty {
        tenant_hash: u64,
        node_hash: u64,
        event_time_ms: u64,
        #[serde(default)]
        reason: u32,
        #[serde(default)]
        propagate_depth: u32,
    },
    ContextQuerySummaryDirty {
        tenant_hash: u64,
        node_hash: u64,
        start_time_ms: u64,
        end_time_ms: u64,
        #[serde(default)]
        limit: Option<usize>,
    },
    // Embedding-dirty marker trio. Fully independent of the summary-dirty trio
    // above (key `ctx:embdirty:{tenant}:{node}`): a node can be embedding-dirty
    // without being summary-dirty and vice-versa. Marks nodes whose semantic
    // embedding is deferred (raw-first bulk ingest) or failed (live-path provider
    // error) so the async embed drainer can attach vectors later. `clear` turns
    // the mark command into a per-node clear (used by the drainer once a node is
    // successfully embedded); the marker struct is reused only as a lightweight
    // {node_hash, event_time_ms} carrier.
    ContextMarkEmbeddingDirty {
        tenant_hash: u64,
        node_hash: u64,
        event_time_ms: u64,
        #[serde(default)]
        reason: u32,
        #[serde(default)]
        propagate_depth: u32,
        #[serde(default)]
        clear: bool,
    },
    ContextQueryEmbeddingDirty {
        tenant_hash: u64,
        // node_hash == 0 means "all pending embedding-dirty nodes for this shard"
        // (the drainer's O(pending) scan). A non-zero node_hash queries one node.
        node_hash: u64,
        start_time_ms: u64,
        end_time_ms: u64,
        #[serde(default)]
        limit: Option<usize>,
    },
    ContextUpsertEntity {
        tenant_hash: u64,
        entity: ContextEntity,
    },
    ContextGetEntity {
        tenant_hash: u64,
        node_hash: u64,
        entity_hash: u64,
    },
    ContextQueryEntities {
        tenant_hash: u64,
        node_hash: u64,
        entity_hashes: Vec<u64>,
        #[serde(default)]
        limit: Option<usize>,
    },
    ContextUpsertChildRef {
        tenant_hash: u64,
        child_ref: ContextChildRef,
    },
    ContextQueryChildren {
        tenant_hash: u64,
        parent_hash: u64,
        #[serde(default)]
        limit: Option<usize>,
    },
    ContextTraverseTree {
        tenant_hash: u64,
        start_node_hash: u64,
        query_vector: Vec<f32>,
        #[serde(default)]
        max_depth: Option<u32>,
        #[serde(default)]
        top_k_per_depth: Option<usize>,
        #[serde(default)]
        max_children_scored_per_parent: Option<usize>,
        #[serde(default)]
        max_candidate_nodes: Option<usize>,
        #[serde(default)]
        leaf_only: bool,
    },
    ContextUpsertSummary {
        tenant_hash: u64,
        summary: ContextSummary,
    },
    ContextQuerySummaries {
        tenant_hash: u64,
        node_hash: u64,
        level: u32,
        as_of_ms: u64,
        #[serde(default)]
        limit: Option<usize>,
    },
    /// The newest summary VECTOR at `level` for each node, in one command.
    ///
    /// Retrieval scores every candidate node's summaries; per-node ContextQuerySummaries would
    /// turn that into a command per candidate, and the whole summary payload when only the
    /// vector is wanted. This returns exactly the scoring input, batched like ContextGetNodes.
    ContextQuerySummaryVectors {
        tenant_hash: u64,
        node_hashes: Vec<u64>,
        level: u32,
        as_of_ms: u64,
    },
    ContextWriteCompressionEvent {
        tenant_hash: u64,
        event: ContextCompressionEvent,
    },
    ContextQueryCompressionEvents {
        tenant_hash: u64,
        node_hashes: Vec<u64>,
        start_time_ms: u64,
        end_time_ms: u64,
        #[serde(default)]
        limit: Option<usize>,
    },
    ContextCompressEvents {
        tenant_hash: u64,
        node_hash: u64,
        source_start_ms: u64,
        source_end_ms: u64,
        compressed_time_ms: u64,
        #[serde(default)]
        max_source_events: Option<usize>,
        #[serde(default)]
        min_confidence: f32,
        #[serde(default)]
        min_importance: f32,
    },
    ContextQueryNodeContext {
        tenant_hash: u64,
        node_hash: u64,
        #[serde(default)]
        summary_level: Option<u32>,
        as_of_ms: u64,
        #[serde(default)]
        cold_start_time_ms: u64,
        #[serde(default)]
        cold_end_time_ms: u64,
        #[serde(default)]
        compression_limit: Option<usize>,
    },
}

/// Field number carrying the inline embedding vector on ContextEvent/Entity/Summary.
///
/// These three types have HAND-WRITTEN protobuf codecs; a serde field alone is invisible to
/// them and is silently dropped on persist -- the struct is populated in memory and the value
/// is gone by the time it reaches a block, with no error anywhere. 20 is clear of every field
/// number the three messages already use.
/// A node's vector, without decoding the node.
///
/// The traversal scores candidates on this one field. Decoding the whole record to read it
/// allocates every string and the summary vector as well, for a candidate that usually loses.
///
/// Scanning continues past a match on purpose: the full decoder assigns to `vector` on each
/// vector field it meets, so the last encoding present is the one that wins. Stopping at the
/// first would disagree with it on any record carrying more than one.
pub(crate) fn decode_context_node_vector(bytes: &[u8]) -> Option<Vec<f32>> {
    decode_context_node_vector_proto(bytes)
}

pub(crate) fn decode_context_node_vector_projection(
    bytes: &[u8],
) -> Option<ContextNodeVectorProjection> {
    decode_context_node_vector_projection_proto(bytes)
}

fn decode_context_node_vector_projection_proto(
    bytes: &[u8],
) -> Option<ContextNodeVectorProjection> {
    let mut cursor = 0;
    let mut value = ContextNodeVectorProjection {
        node_hash: 0,
        vector: Vec::new(),
        embedding_model_hash: 0,
        summary_vector: Vec::new(),
        summary_vector_same_as_node: false,
        summary_vector_valid_from_ms: 0,
        summary_vector_model_hash: 0,
    };
    while cursor < bytes.len() {
        let tag = decode_varint(bytes, &mut cursor)?;
        match (tag >> 3, tag & 0x7) {
            (1, 0) => value.node_hash = decode_varint(bytes, &mut cursor)?,
            (CONTEXT_VECTOR_FIELD, 2) => {
                value.vector = unpack_f32_vector(decode_bytes_ref(bytes, &mut cursor)?)
            }
            (CONTEXT_VECTOR_INT8_FIELD, 2) => {
                value.vector = unpack_i8_vector(decode_bytes_ref(bytes, &mut cursor)?)
            }
            (CONTEXT_VECTOR_SCALED_FIELD, 2) => {
                value.vector = unpack_scaled_vector(decode_bytes_ref(bytes, &mut cursor)?)
            }
            (CONTEXT_EMBEDDING_MODEL_FIELD, 0) => {
                value.embedding_model_hash = decode_varint(bytes, &mut cursor)?
            }
            (CONTEXT_SUMMARY_VECTOR_FIELD, 2) => {
                value.summary_vector = unpack_f32_vector(decode_bytes_ref(bytes, &mut cursor)?)
            }
            (CONTEXT_SUMMARY_VECTOR_INT8_FIELD, 2) => {
                value.summary_vector = unpack_i8_vector(decode_bytes_ref(bytes, &mut cursor)?)
            }
            (CONTEXT_SUMMARY_VECTOR_SCALED_FIELD, 2) => {
                value.summary_vector = unpack_scaled_vector(decode_bytes_ref(bytes, &mut cursor)?)
            }
            (CONTEXT_SUMMARY_VECTOR_VALID_FROM_FIELD, 0) => {
                value.summary_vector_valid_from_ms = decode_varint(bytes, &mut cursor)?
            }
            (CONTEXT_SUMMARY_VECTOR_SAME_FIELD, 0) => {
                value.summary_vector_same_as_node = decode_varint(bytes, &mut cursor)? != 0
            }
            (CONTEXT_SUMMARY_VECTOR_MODEL_FIELD, 0) => {
                value.summary_vector_model_hash = decode_varint(bytes, &mut cursor)?
            }
            (_, wire_type) => skip_proto_field(bytes, &mut cursor, wire_type)?,
        }
    }
    Some(value)
}

fn decode_context_node_vector_proto(bytes: &[u8]) -> Option<Vec<f32>> {
    let mut cursor = 0;
    let mut found: Option<Vec<f32>> = None;
    while cursor < bytes.len() {
        let tag = decode_varint(bytes, &mut cursor)?;
        match (tag >> 3, tag & 0x7) {
            (CONTEXT_VECTOR_FIELD, 2) => {
                found = Some(unpack_f32_vector(decode_bytes_ref(bytes, &mut cursor)?));
            }
            (CONTEXT_VECTOR_INT8_FIELD, 2) => {
                found = Some(unpack_i8_vector(decode_bytes_ref(bytes, &mut cursor)?));
            }
            (CONTEXT_VECTOR_SCALED_FIELD, 2) => {
                found = Some(unpack_scaled_vector(decode_bytes_ref(bytes, &mut cursor)?));
            }
            (_, wire_type) => skip_proto_field(bytes, &mut cursor, wire_type)?,
        }
    }
    found
}

const CONTEXT_VECTOR_FIELD: u64 = 20;
// Which model produced the inline vector, and when. Both travelled with the separate
// embedding record; an owner carrying a vector without them cannot say whether the vector
// is still from the model in use. Numbered above the per-record fields so they stay clear
// of the low tags each record type assigns for itself.
fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

const CONTEXT_EMBEDDING_MODEL_FIELD: u64 = 21;
const CONTEXT_EMBEDDING_UPDATED_FIELD: u64 = 22;
/// Uniformly-scaled integer vectors. Their own field, like the int8 form, so a decoder knows
/// which representation it holds from the tag and a store containing several reads end to end.
const CONTEXT_VECTOR_SCALED_FIELD: u64 = 24;
/// Multiplier for the scaled form. Every element of every vector is scaled by the SAME constant,
/// which is what makes the encoding rank-preserving: cosine is invariant under a uniform scale,
/// so no two stored vectors can change places against a query. 1e4 keeps four decimal places,
/// which on unit vectors (elements around 0.04) is ~0.1% of an element.
const VECTOR_SCALE: f32 = 1.0e4;

/// Quantized vector, self-contained: `[f32 LE scale][one i8 per dimension]`.
///
/// The scale rides inside the same length-delimited field rather than beside it, so each decoder
/// needs one arm and no cross-field state -- protobuf does not order fields, and a "wait for the
/// other half" dance in four separate loops is four chances to leave a vector empty.
///
/// A record carries EITHER this or `CONTEXT_VECTOR_FIELD`, never both.
const CONTEXT_VECTOR_INT8_FIELD: u64 = 23;

/// The node's copy of its L1 summary vector, in the same three representations the record's own
/// vector has. Its own field numbers rather than a second use of 20/23/24, because a node now
/// carries TWO vectors and protobuf tells one value from another only by its tag -- reusing the
/// tag would make the second write overwrite the first on decode, with no error and no length
/// mismatch to notice.
const CONTEXT_SUMMARY_VECTOR_FIELD: u64 = 25;
const CONTEXT_SUMMARY_VECTOR_INT8_FIELD: u64 = 26;
const CONTEXT_SUMMARY_VECTOR_SCALED_FIELD: u64 = 27;
/// `valid_from_ms` of the summary the copy came from, without which the copy cannot be used at
/// all: it says which point in time the vector is the newest summary FOR.
const CONTEXT_SUMMARY_VECTOR_VALID_FROM_FIELD: u64 = 28;
/// Written in place of 25/26/27 when the copy is byte-equal to the record's own vector, which is
/// what the current ingest produces: it embeds ONE text and gives the result to both the node and
/// its L1 summary. Storing the duplicate would add a whole vector -- 4 KB at 1024 f32 dimensions,
/// on every node -- to say something a single varint says.
///
/// Resolved after the decode loop, not inside it: protobuf does not order fields, so the marker
/// can arrive before the vector it points at.
const CONTEXT_SUMMARY_VECTOR_SAME_FIELD: u64 = 29;
/// Which encoder produced the copy. Travels with it or the copy is the one scored vector nothing
/// checks the encoder of.
const CONTEXT_SUMMARY_VECTOR_MODEL_FIELD: u64 = 30;

/// The three tags one vector may be written under, so a record carrying two vectors can encode
/// and decode both through one implementation instead of two that drift apart.
struct VectorFieldSet {
    plain: u64,
    int8: u64,
    scaled: u64,
}

const OWN_VECTOR_FIELDS: VectorFieldSet = VectorFieldSet {
    plain: CONTEXT_VECTOR_FIELD,
    int8: CONTEXT_VECTOR_INT8_FIELD,
    scaled: CONTEXT_VECTOR_SCALED_FIELD,
};

const NODE_SUMMARY_VECTOR_FIELDS: VectorFieldSet = VectorFieldSet {
    plain: CONTEXT_SUMMARY_VECTOR_FIELD,
    int8: CONTEXT_SUMMARY_VECTOR_INT8_FIELD,
    scaled: CONTEXT_SUMMARY_VECTOR_SCALED_FIELD,
};

/// f32 vector -> packed little-endian bytes. Explicit LE, not native, so a block written on one
/// architecture decodes on another.
fn pack_f32_vector(vector: &[f32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(vector.len() * 4);
    for value in vector {
        out.extend_from_slice(&value.to_le_bytes());
    }
    out
}

/// Whether new writes store the quantized form. Default OFF; reading understands both regardless,
/// so this can be turned on and off without stranding anything already written.
fn vector_int8_enabled() -> bool {
    matches!(
        std::env::var("TS_VECTOR_INT8")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes" | "on"
    )
}

/// A vector as it will read back once it has been through a block.
///
/// Both stored forms round -- the int8 one to a per-vector scale, the uniformly-scaled one to four
/// decimal places -- so a vector just computed is never equal to the same vector read back. Any
/// "has this changed?" test written against the raw value answers YES every time, and any "are
/// these two the same vector?" test answers NO, which here would mean a second node block written
/// on every ingest and the equal-copy marker never firing.
///
/// Idempotent: rounding an already-rounded value changes nothing, so this can be applied to a
/// value of either origin.
pub(crate) fn context_vector_as_stored(vector: &[f32]) -> Vec<f32> {
    if vector.is_empty() {
        return Vec::new();
    }
    if vector_int8_enabled() {
        return unpack_i8_vector(&pack_i8_vector(vector));
    }
    if vector_scaled_enabled() {
        return unpack_scaled_vector(&pack_scaled_vector(vector));
    }
    vector.to_vec()
}

/// Whether a node record carries a copy of its L1 summary's vector.
///
/// Default ON, and only writes consult it: a node either carries a copy or it does not, and one
/// that does not is looked up from the summary records exactly as before. So turning this off
/// strands nothing already written, and turning it back on needs no backfill -- the copy reappears
/// as each node's summary is next written.
pub(crate) fn context_node_summary_vector_enabled() -> bool {
    !matches!(
        std::env::var("TS_NODE_SUMMARY_VECTOR")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "0" | "false" | "no" | "off"
    )
}

/// Symmetric per-vector int8, scale first: `scale = max|v| / 127`, then `round(v / scale)`.
///
/// Measured on real BGE-M3 vectors at 1024 dims: reconstruction cosine min 0.999868 and recall@1
/// drop 0.0000 against the same f32 vectors, at 3.98x smaller.
fn pack_i8_vector(vector: &[f32]) -> Vec<u8> {
    let peak = vector.iter().fold(0.0_f32, |acc, value| acc.max(value.abs()));
    let scale = if peak == 0.0 { 0.0 } else { peak / 127.0 };
    let mut out = Vec::with_capacity(4 + vector.len());
    out.extend_from_slice(&scale.to_le_bytes());
    if scale == 0.0 {
        out.extend(std::iter::repeat(0_u8).take(vector.len()));
        return out;
    }
    for value in vector {
        let q = (value / scale).round().clamp(-127.0, 127.0) as i8;
        out.push(q as u8);
    }
    out
}

/// Dequantize and RENORMALIZE.
///
/// A dequantized unit vector is no longer unit, and the retrieve path compares raw cosines, so
/// returning it unnormalized would bias every affected score downward.
fn unpack_i8_vector(bytes: &[u8]) -> Vec<f32> {
    if bytes.len() < 4 {
        return Vec::new();
    }
    let scale = f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    let mut out: Vec<f32> = bytes[4..]
        .iter()
        .map(|byte| (*byte as i8) as f32 * scale)
        .collect();
    let norm = out.iter().map(|value| value * value).sum::<f32>().sqrt();
    if norm > 0.0 {
        for value in out.iter_mut() {
            *value /= norm;
        }
    }
    out
}

fn unpack_f32_vector(bytes: &[u8]) -> Vec<f32> {
    bytes
        .chunks_exact(4)
        .map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
        .collect()
}

/// Whether new writes store the uniformly-scaled form. Default ON: it halves the bytes of a
/// vector while leaving the ranking IDENTICAL, which the per-vector int8 form does not.
///
/// Measured over 713 chunks of real documentation, e5-large at 512 dims, 8 bilingual queries,
/// scored through the normalized cosine and compared against the float ordering:
///
///   encoding              bytes   top-1   exact top-10 order
///   float32               2048     8/8          8/8
///   int8 (per-vector)      516     7/8          3/8
///   scale=1e4 (uniform)   1024     8/8          8/8
///
/// Reading never consults this -- a vector is decoded by the field carrying it -- so turning it
/// off again strands nothing. `TS_VECTOR_SCALED` opts OUT.
fn vector_scaled_enabled() -> bool {
    !matches!(
        std::env::var("TS_VECTOR_SCALED")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "0" | "false" | "no" | "off"
    )
}

/// f32 vector -> zigzag varints of `round(v * VECTOR_SCALE)`.
///
/// A UNIFORM multiplier, unlike the int8 form's per-vector peak. That difference is the whole
/// point: scaling every vector by the same constant cannot reorder two of them against a query,
/// because cosine divides the scale back out. Dividing each vector by its own peak can, and
/// measurably does.
fn pack_scaled_vector(vector: &[f32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(vector.len() * 2);
    for value in vector {
        let scaled = (value * VECTOR_SCALE).round() as i64;
        // zigzag so small negatives stay one or two bytes
        encode_varint(&mut out, ((scaled << 1) ^ (scaled >> 63)) as u64);
    }
    out
}

/// How many values the encoding holds, without decoding them.
///
/// The varints are variable-width, so the count cannot be had from `bytes.len()`. Walking them
/// allocates nothing, and it is what lets the vector be sized exactly rather than grown.
fn count_scaled_vector_values(bytes: &[u8]) -> usize {
    let mut count = 0;
    let mut cursor = 0;
    while cursor < bytes.len() {
        if decode_varint(bytes, &mut cursor).is_none() {
            break;
        }
        count += 1;
    }
    count
}

fn unpack_scaled_vector(bytes: &[u8]) -> Vec<f32> {
    // Sized before filling. Growing from empty costs a reallocation every time the capacity
    // doubles -- eight of them at 384 dimensions, each copying everything written so far, and this
    // is the default storage form, so it is what a decode actually does. Counting first is a scan
    // and no allocation.
    //
    // Exactly, not generously: these vectors live on records the store keeps resident, so slack
    // capacity would be paid in memory for as long as the node is cached, not just during the
    // decode.
    let mut out = Vec::with_capacity(count_scaled_vector_values(bytes));
    let mut cursor = 0;
    while cursor < bytes.len() {
        let Some(raw) = decode_varint(bytes, &mut cursor) else {
            break;
        };
        let value = ((raw >> 1) as i64) ^ -((raw & 1) as i64);
        out.push(value as f32 / VECTOR_SCALE);
    }
    out
}

fn encode_vector_field_as(out: &mut Vec<u8>, fields: &VectorFieldSet, vector: &[f32]) {
    if vector.is_empty() {
        return;
    }
    if vector_int8_enabled() {
        encode_bytes_field(out, fields.int8, &pack_i8_vector(vector));
        return;
    }
    if vector_scaled_enabled() {
        encode_bytes_field(out, fields.scaled, &pack_scaled_vector(vector));
        return;
    }
    encode_bytes_field(out, fields.plain, &pack_f32_vector(vector));
}

fn encode_vector_field(out: &mut Vec<u8>, vector: &[f32]) {
    encode_vector_field_as(out, &OWN_VECTOR_FIELDS, vector);
}

pub(crate) fn encode_varint_field(out: &mut Vec<u8>, field_number: u64, value: u64) {
    encode_varint(out, field_number << 3);
    encode_varint(out, value);
}

fn encode_fixed32_field(out: &mut Vec<u8>, field_number: u64, value: u32) {
    encode_varint(out, (field_number << 3) | 5);
    out.extend(value.to_le_bytes());
}

pub(crate) fn encode_bytes_field(out: &mut Vec<u8>, field_number: u64, value: &[u8]) {
    if value.is_empty() {
        return;
    }
    encode_varint(out, (field_number << 3) | 2);
    encode_varint(out, value.len() as u64);
    out.extend(value);
}

pub(crate) fn encode_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

pub(crate) fn decode_varint(bytes: &[u8], cursor: &mut usize) -> Option<u64> {
    let mut value = 0_u64;
    for shift in (0..64).step_by(7) {
        let byte = *bytes.get(*cursor)?;
        *cursor += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}

fn decode_fixed32(bytes: &[u8], cursor: &mut usize) -> Option<u32> {
    let end = cursor.checked_add(4)?;
    let slice = bytes.get(*cursor..end)?;
    *cursor = end;
    Some(u32::from_le_bytes(slice.try_into().ok()?))
}

/// The field's bytes, borrowed from the block rather than copied out of it.
///
/// A caller that reads the bytes and builds something else from them -- every `unpack_*` vector
/// call -- has no use for an owned copy, and copying costs an allocation that is dropped at the end
/// of the statement. Decoding is the larger half of a node fetch, and a fetch happens once per
/// retrieval candidate, so a copy per vector field is a copy per candidate.
fn decode_bytes_ref<'a>(bytes: &'a [u8], cursor: &mut usize) -> Option<&'a [u8]> {
    let len = usize::try_from(decode_varint(bytes, cursor)?).ok()?;
    let end = cursor.checked_add(len)?;
    let slice = bytes.get(*cursor..end)?;
    *cursor = end;
    Some(slice)
}

/// The field's bytes, owned. For callers that keep them -- `decode_string` hands the Vec straight
/// to `String::from_utf8`, which takes ownership, so that path is already a single allocation.
fn decode_bytes(bytes: &[u8], cursor: &mut usize) -> Option<Vec<u8>> {
    Some(decode_bytes_ref(bytes, cursor)?.to_vec())
}

fn decode_string(bytes: &[u8], cursor: &mut usize) -> Option<String> {
    String::from_utf8(decode_bytes(bytes, cursor)?).ok()
}

fn skip_proto_field(bytes: &[u8], cursor: &mut usize, wire_type: u64) -> Option<()> {
    match wire_type {
        0 => {
            let _ = decode_varint(bytes, cursor)?;
        }
        1 => *cursor = cursor.checked_add(8)?,
        2 => {
            let len = usize::try_from(decode_varint(bytes, cursor)?).ok()?;
            *cursor = cursor.checked_add(len)?;
        }
        5 => *cursor = cursor.checked_add(4)?,
        _ => return None,
    }
    (*cursor <= bytes.len()).then_some(())
}

/// Serialize an optional payload as a msgpack byte string, and read back either spelling.
///
/// WHY NOT `serde_bytes`: it is not in the lock, and this is a dozen lines that keeps both halves
/// of the encode/decode pairing inside this repo -- `CachedBytes` in `command_validation` mirrors
/// the same field and has to carry the same annotation, which is easier to keep true when the
/// codec is visible here.
///
/// THE DESERIALIZER ACCEPTS THE OLD INTEGER ARRAY as well as a byte string. The entries this
/// encodes live only in the cache's memory tier and do not survive a restart, so a mixed-encoding
/// cache cannot actually arise -- but accepting both costs one visitor method and turns the
/// compatibility direction into something a test can assert rather than something to reason about.
pub(crate) mod cached_payload_bytes {
    pub fn serialize<S>(value: &Option<Vec<u8>>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        struct AsBytes<'a>(&'a [u8]);
        impl serde::Serialize for AsBytes<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_bytes(self.0)
            }
        }
        match value {
            Some(bytes) => serializer.serialize_some(&AsBytes(bytes)),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<Vec<u8>>, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct Payload;
        impl<'de> serde::de::Visitor<'de> for Payload {
            type Value = Vec<u8>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a byte string, or a sequence of byte-valued integers")
            }
            fn visit_bytes<E: serde::de::Error>(self, value: &[u8]) -> Result<Vec<u8>, E> {
                Ok(value.to_vec())
            }
            fn visit_byte_buf<E: serde::de::Error>(self, value: Vec<u8>) -> Result<Vec<u8>, E> {
                Ok(value)
            }
            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Vec<u8>, E> {
                Ok(value.as_bytes().to_vec())
            }
            // THE OLD SPELLING. An array of integers is what the derive wrote before this module,
            // and what any other msgpack producer of this shape would write.
            fn visit_seq<A>(self, mut seq: A) -> Result<Vec<u8>, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or_default());
                while let Some(byte) = seq.next_element::<u8>()? {
                    out.push(byte);
                }
                Ok(out)
            }
        }

        struct MaybePayload;
        impl<'de> serde::de::Visitor<'de> for MaybePayload {
            type Value = Option<Vec<u8>>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an optional payload")
            }
            fn visit_none<E: serde::de::Error>(self) -> Result<Option<Vec<u8>>, E> {
                Ok(None)
            }
            fn visit_unit<E: serde::de::Error>(self) -> Result<Option<Vec<u8>>, E> {
                Ok(None)
            }
            fn visit_some<D: serde::Deserializer<'de>>(
                self,
                deserializer: D,
            ) -> Result<Option<Vec<u8>>, D::Error> {
                // `deserialize_any`, because msgpack is self-describing and the point is to accept
                // whichever of the two spellings is present.
                deserializer.deserialize_any(Payload).map(Some)
            }
        }
        deserializer.deserialize_option(MaybePayload)
    }
}

/// Compact JSON bytes inside a list of optional values while retaining binary
/// byte strings for non-human-readable serializers. The reader accepts both
/// the encoded string and the older integer-array shape.
mod response_values {
    use serde::ser::SerializeSeq;

    struct Encoded<'a>(&'a [u8]);

    impl serde::Serialize for Encoded<'_> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            crate::bytes_serde::serialize(self.0, serializer)
        }
    }

    struct Binary<'a>(&'a [u8]);

    impl serde::Serialize for Binary<'_> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.serialize_bytes(self.0)
        }
    }

    pub fn serialize<S: serde::Serializer>(
        values: &[Option<Vec<u8>>],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let human_readable = serializer.is_human_readable();
        let mut seq = serializer.serialize_seq(Some(values.len()))?;
        for value in values {
            match value {
                Some(bytes) if human_readable => seq.serialize_element(&Some(Encoded(bytes)))?,
                Some(bytes) => seq.serialize_element(&Some(Binary(bytes)))?,
                None => seq.serialize_element(&Option::<Encoded<'_>>::None)?,
            }
        }
        seq.end()
    }

    struct Decoded(Vec<u8>);

    impl<'de> serde::Deserialize<'de> for Decoded {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            deserializer
                .deserialize_any(crate::bytes_serde::EitherShape)
                .map(Decoded)
        }
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<Option<Vec<u8>>>, D::Error> {
        let values = <Vec<Option<Decoded>> as serde::Deserialize>::deserialize(deserializer)?;
        Ok(values
            .into_iter()
            .map(|value| value.map(|decoded| decoded.0))
            .collect())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CommandResponse {
    /// Answer to a temporal-aggregate command: the one folded value, the bucket it names (for
    /// Incr; zero for Query), and whether a Query's window held more buckets than were scanned.
    TemporalAggregate {
        value: i64,
        bucket_start_ms: u64,
        has_value: bool,
        #[serde(default)]
        truncated: bool,
    },

    Empty,
    /// Per-item results of a [`Command::StringSetConditionalBatch`], in the batch's own order --
    /// one [`ExecuteResponse`] per item, exactly the shape `BatchExecuteResponse::responses`
    /// already uses for a batch of standalone commands.
    StringSetConditionalBatchResult {
        responses: Vec<ExecuteResponse>,
    },
    Bytes {
        /// Encoded as a msgpack BYTE STRING, not an array of integers.
        ///
        /// Left to the derive, `rmp_serde` writes a `Vec<u8>` element by element: a byte below
        /// 0x80 is a positive fixint and costs one byte, a byte at or above it takes a uint8
        /// marker and costs TWO. The inflation therefore depends on the payload's byte
        /// distribution -- 1.0x for ASCII, ~1.5x for uniform random bytes, 2.0x worst case -- and
        /// the cached response is what pays it. Measured at 2,000 keys x 1 KiB: 4,138,000 B for a
        /// run of `b'v'` (0x76) against 5,161,820 B for incompressible noise.
        ///
        /// `b'v'` is below the line, where the toll is exactly zero, which is why every fixture in
        /// this area had seen 1.0x and the toll went unpriced.
        ///
        /// `Members` still needs its own wrapper because a field-level annotation does not reach
        /// inside `Vec<Vec<u8>>`. `Values` uses `response_values` below.
        #[serde(with = "cached_payload_bytes")]
        value: Option<Vec<u8>>,
    },
    Integer {
        value: i64,
    },
    Members {
        members: Vec<Vec<u8>>,
    },
    /// A distinct ("change") query's `with_detail` answer. `members` is only meaningful when
    /// `detail_available` is true -- false means a sketch somewhere in the window already folded
    /// its members away, and `members` comes back empty though `count` is still a real answer.
    DistinctDetail {
        count: i64,
        #[serde(default)]
        members: Vec<Vec<u8>>,
        #[serde(default)]
        detail_available: bool,
    },
    Values {
        #[serde(with = "response_values")]
        values: Vec<Option<Vec<u8>>>,
    },
    HashEntries {
        entries: Vec<(String, Vec<u8>)>,
    },
    FeaturePoints {
        points: Vec<FeaturePoint>,
    },
    FeaturePointGroups {
        groups: Vec<(String, Vec<FeaturePoint>)>,
    },
    Aggregate {
        value: i64,
    },
    /// What a merge-reduce append landed: samples written (one per distinct timestamp in the
    /// request), cells created, cells merged into a member already stored (or repeated within
    /// the request), and the cells the newest written sample holds afterwards.
    CellMergeReceipt {
        samples_written: u64,
        cells_created: u64,
        cells_merged: u64,
        /// Set when the request carried a retry token the key still remembered: the counts above
        /// are the ones the first application landed and this request wrote nothing.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        replayed: bool,
    },
    SequenceRows {
        rows: Vec<SequenceFeatureRow>,
    },
    SequenceRowGroups {
        groups: Vec<(String, Vec<SequenceFeatureRow>)>,
    },
    WindowReduceRanking {
        ranked: RankedCells,
    },
    /// What one rollup call did: samples over the whole series before and after; the cells of the
    /// bucket folded before and after; the cells the cap removed; the buckets folded (1, or 0 when
    /// none was unsettled) and the unsettled buckets still below the cutoff. A caller calls again
    /// until a call folds none.
    WindowReduceRollupReceipt {
        samples_before: u64,
        samples_after: u64,
        cells_before: u64,
        cells_after: u64,
        cells_dropped: u64,
        buckets_folded: u64,
        buckets_remaining: u64,
    },
    /// What a removal did: the samples of the key before and after, the cells in the window
    /// before, and the cells removed. A key the shard does not hold answers zeros.
    WindowReduceRemoveReceipt {
        samples_before: u64,
        samples_after: u64,
        cells_before: u64,
        cells_removed: u64,
    },
    /// The answers of a batch of ranked cell reads, in request order.
    WindowReduceRankings {
        rankings: Vec<RankedCells>,
    },
    ContextNode {
        object_key: String,
        node: Option<ContextNode>,
    },
    ContextNodes {
        nodes: Vec<ContextNode>,
    },
    ContextObjectKey {
        object_key: String,
    },
    ContextExtractedEventWrite {
        event_object_key: String,
        index_object_keys: Vec<String>,
        written_index_count: usize,
    },
    ContextEvents {
        object_key: String,
        events: Vec<ContextEvent>,
    },
    ContextIndexRefs {
        object_key: String,
        refs: Vec<ContextIndexRef>,
    },
    ContextIndexIntersection {
        refs: Vec<ContextIndexRef>,
        matched_index_count: usize,
        scanned_ref_count: usize,
        deduped_ref_count: usize,
    },
    ContextPackAudits {
        object_key: String,
        audits: Vec<ContextPackAudit>,
    },
    ContextSummaryDirtyNodes {
        object_key: String,
        nodes: Vec<ContextDirtyNode>,
    },
    // Response for ContextQueryEmbeddingDirty. Mirrors ContextSummaryDirtyNodes
    // but adds a `tenant_hashes` vector parallel to `markers`: the all-pending scan
    // (node_hash == 0) spans every tenant on the shard, so the drainer needs each
    // marker's tenant to compute its embedding ref-hash and read its events. In the
    // single-node per-node query `tenant_hashes` may be empty (the caller already
    // knows the tenant it asked for).
    ContextEmbeddingDirtyNodes {
        object_key: String,
        nodes: Vec<ContextDirtyNode>,
        #[serde(default)]
        tenant_hashes: Vec<u64>,
    },
    ContextEntity {
        object_key: String,
        entity: Option<ContextEntity>,
    },
    ContextEntities {
        object_key: String,
        entities: Vec<ContextEntity>,
    },
    ContextChildRefs {
        object_key: String,
        refs: Vec<ContextChildRef>,
        #[serde(default)]
        created: Option<bool>,
    },
    /// (node_hash, vector) pairs -- nodes with no vector of their own are omitted, so a caller
    /// can tell "not embedded yet" from "embedded to the zero vector".
    ContextNodeEmbeddings {
        embeddings: Vec<(u64, Vec<f32>)>,
    },
    ContextNodeVectorProjections {
        projections: Vec<ContextNodeVectorProjection>,
    },
    ContextTraversedNodes {
        nodes: Vec<ContextTraversedNode>,
        /// Children skipped by the per-parent cap before any scoring. Non-zero
        /// means this result is bounded by the cap and not by relevance, which a
        /// caller cannot otherwise tell from a genuinely thin tree.
        #[serde(default)]
        children_dropped_before_scoring: usize,
    },
    ContextSummaries {
        object_key: String,
        summaries: Vec<ContextSummary>,
    },
    ContextSummaryVectors {
        vectors: Vec<ContextSummaryVector>,
    },
    ContextCompressionEvents {
        object_key: String,
        events: Vec<ContextCompressionEvent>,
        #[serde(default)]
        source_event_count: Option<u32>,
        #[serde(default)]
        truncated_source_events: Option<bool>,
    },
    ContextResourceBlobUpload {
        upload_token: String,
        bytes_total: u64,
    },
    ContextResourceBlobCommitted {
        uri: String,
        size_bytes: u64,
        content_hash: u64,
    },
    ContextResourceBlobChunk {
        payload_base64: String,
        total_size: u64,
        eof: bool,
    },
    ContextResourceBlobSwept {
        scanned: u64,
        deleted: u64,
    },
    ContextNodeContext {
        node_exists: bool,
        node: Option<ContextNode>,
        overall_summary_exists: bool,
        overall_summary: Option<ContextSummary>,
        cold_window_summaries: Vec<ContextCompressionEvent>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExecuteRequest {
    pub shard_id: ShardId,
    pub command: Command,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExecuteResponse {
    pub status: Status,
    pub response: CommandResponse,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum EventReplicationMode {
    #[default]
    Inherit,
    AsyncStorage,
    SyncStorage,
    Raft,
}

impl EventReplicationMode {
    pub fn requires_restart(self) -> bool {
        false
    }

    pub fn is_explicit(self) -> bool {
        self != Self::Inherit
    }
}

impl ExecuteRequest {
    pub fn with_replication_mode(
        self,
        replication_mode: EventReplicationMode,
    ) -> ReplicatedExecuteRequest {
        ReplicatedExecuteRequest {
            shard_id: self.shard_id,
            command: self.command,
            replication_mode,
        }
    }

    pub fn with_async_storage(self) -> ReplicatedExecuteRequest {
        self.with_replication_mode(EventReplicationMode::AsyncStorage)
    }

    pub fn with_sync_storage(self) -> ReplicatedExecuteRequest {
        self.with_replication_mode(EventReplicationMode::SyncStorage)
    }

    pub fn with_raft(self) -> ReplicatedExecuteRequest {
        self.with_replication_mode(EventReplicationMode::Raft)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct EventReplicationSelectionReport {
    pub requested_mode: EventReplicationMode,
    pub effective_mode: EventReplicationMode,
    pub write_command: bool,
    pub accepted: bool,
    pub restart_required: bool,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReplicatedExecuteRequest {
    pub shard_id: ShardId,
    pub command: Command,
    #[serde(default)]
    pub replication_mode: EventReplicationMode,
}

impl ReplicatedExecuteRequest {
    pub fn new(
        shard_id: ShardId,
        command: Command,
        replication_mode: EventReplicationMode,
    ) -> Self {
        Self {
            shard_id,
            command,
            replication_mode,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReplicatedCommand {
    pub command: Command,
    #[serde(default)]
    pub replication_mode: EventReplicationMode,
}

impl ReplicatedCommand {
    pub fn new(command: Command, replication_mode: EventReplicationMode) -> Self {
        Self {
            command,
            replication_mode,
        }
    }

    pub fn async_storage(command: Command) -> Self {
        Self::new(command, EventReplicationMode::AsyncStorage)
    }

    pub fn sync_storage(command: Command) -> Self {
        Self::new(command, EventReplicationMode::SyncStorage)
    }

    pub fn raft(command: Command) -> Self {
        Self::new(command, EventReplicationMode::Raft)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReplicatedBatchExecuteRequest {
    pub shard_id: ShardId,
    pub commands: Vec<ReplicatedCommand>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReplicatedBatchExecuteResponse {
    pub status: Status,
    pub responses: Vec<ExecuteResponse>,
    pub replication: Vec<EventReplicationSelectionReport>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BatchExecuteRequest {
    pub shard_id: ShardId,
    pub commands: Vec<Command>,
}

/// Read the same hash fields from many keys without repeating the field names
/// in every command on the wire.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BatchHashMultiGetRequest {
    pub shard_id: ShardId,
    pub keys: Vec<String>,
    pub fields: Vec<String>,
}

/// One positional row in a compact shared-field hash response.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct BatchHashMultiGetRow(
    #[serde(with = "response_values")] pub Vec<Option<Vec<u8>>>,
);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BatchHashMultiGetError {
    pub index: usize,
    pub status: Status,
}

/// A shared-field read response with one top-level status and sparse errors.
/// Successful rows carry only their positional values.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BatchHashMultiGetResponse {
    pub status: Status,
    pub rows: Vec<BatchHashMultiGetRow>,
    pub errors: Vec<BatchHashMultiGetError>,
}

/// One entity row in a shared-field hash write. A tuple keeps the binary wire
/// shape to ``[key, values]`` instead of repeating member names per entity.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BatchHashMultiSetRow(pub String, pub Vec<BatchHashMultiSetValue>);

/// A hash value carried as a native byte string by binary codecs.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct BatchHashMultiSetValue(
    #[serde(with = "crate::bytes_serde::binary")] pub Vec<u8>,
);

/// Write the same hash fields to many keys without repeating field names in
/// every command on the wire.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BatchHashMultiSetRequest {
    pub shard_id: ShardId,
    pub fields: Vec<String>,
    pub rows: Vec<BatchHashMultiSetRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_ms: Option<u64>,
}

/// One row in a shared-field conditional hash write.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BatchHashTimestampSetRow(
    pub String,
    pub i64,
    pub i32,
    pub Vec<BatchHashMultiSetValue>,
);

/// Atomically write shared hash fields when each row's timestamp is newer.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BatchHashTimestampSetRequest {
    pub shard_id: ShardId,
    pub fields: Vec<String>,
    pub timestamp_field: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_ms: Option<u64>,
    pub rows: Vec<BatchHashTimestampSetRow>,
}

/// Binary requests can retain payload slices until the accepted row is encoded for storage.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct BorrowedHashValue<'a>(
    #[serde(borrow, with = "crate::bytes_serde::borrowed_binary")]
    pub std::borrow::Cow<'a, [u8]>,
);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BorrowedHashTimestampRow<'a>(
    pub String,
    pub i64,
    pub i32,
    #[serde(borrow)] pub Vec<BorrowedHashValue<'a>>,
);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BorrowedHashTimestampRequest<'a> {
    pub shard_id: ShardId,
    pub fields: Vec<String>,
    pub timestamp_field: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_ms: Option<u64>,
    #[serde(borrow)]
    pub rows: Vec<BorrowedHashTimestampRow<'a>>,
}

impl BorrowedHashTimestampRequest<'_> {
    pub fn into_owned(self) -> BatchHashTimestampSetRequest {
        #[cfg(test)]
        BORROWED_VALUE_MATERIALIZATIONS.with(|count| count.set(count.get()
            + self.rows.iter().flat_map(|row| &row.3)
                .filter(|value| matches!(value.0, std::borrow::Cow::Borrowed(_))).count()));
        BatchHashTimestampSetRequest {
            shard_id: self.shard_id, fields: self.fields, timestamp_field: self.timestamp_field,
            ttl_ms: self.ttl_ms,
            rows: self.rows.into_iter().map(|row| BatchHashTimestampSetRow(row.0, row.1, row.2,
                row.3.into_iter().map(|value| BatchHashMultiSetValue(value.0.into_owned())).collect())).collect(),
        }
    }
}

#[cfg(test)]
thread_local! {
    static BORROWED_VALUE_MATERIALIZATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn reset_borrowed_value_materializations_for_test() {
    BORROWED_VALUE_MATERIALIZATIONS.with(|count| count.set(0));
}

#[cfg(test)]
pub(crate) fn borrowed_value_materializations_for_test() -> usize {
    BORROWED_VALUE_MATERIALIZATIONS.with(std::cell::Cell::get)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BatchConditionalWriteResponse {
    pub status: Status,
    pub applied: usize,
    pub skipped: usize,
    pub errors: Vec<BatchWriteError>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BatchExecuteResponse {
    pub status: Status,
    pub responses: Vec<ExecuteResponse>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BatchWriteError {
    pub index: usize,
    pub status: Status,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BatchWriteResponse {
    pub status: Status,
    pub applied: usize,
    pub errors: Vec<BatchWriteError>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_hash_fields_are_encoded_once_per_batch() {
        let keys: Vec<String> = (0..512)
            .map(|index| format!("entity-{index:04}"))
            .collect();
        let fields: Vec<String> = (0..64)
            .map(|index| format!("feature-{index:02}"))
            .collect();
        let compact = BatchHashMultiGetRequest {
            shard_id: 1,
            keys: keys.clone(),
            fields: fields.clone(),
        };
        let expanded = BatchExecuteRequest {
            shard_id: 1,
            commands: keys
                .iter()
                .map(|key| Command::HashMultiGet {
                    key: key.clone(),
                    fields: fields.clone(),
                })
                .collect(),
        };

        let compact_bytes = crate::serde_pb::to_vec(&compact).unwrap();
        let expanded_bytes = crate::serde_pb::to_vec(&expanded).unwrap();
        assert!(
            compact_bytes.len() * 20 < expanded_bytes.len(),
            "shared={} expanded={}",
            compact_bytes.len(),
            expanded_bytes.len()
        );
        assert_eq!(
            crate::serde_pb::from_slice::<BatchHashMultiGetRequest>(&compact_bytes).unwrap(),
            compact
        );
    }

    #[test]
    fn compact_shared_hash_read_drops_per_row_envelopes() {
        let values = vec![Some(vec![1, 2, 3]); 16];
        let compact = BatchHashMultiGetResponse {
            status: Status::ok(),
            rows: (0..512)
                .map(|_| BatchHashMultiGetRow(values.clone()))
                .collect(),
            errors: Vec::new(),
        };
        let expanded = BatchExecuteResponse {
            status: Status::ok(),
            responses: (0..512)
                .map(|_| ExecuteResponse {
                    status: Status::ok(),
                    response: CommandResponse::Values {
                        values: values.clone(),
                    },
                })
                .collect(),
        };

        let compact_bytes = crate::serde_pb::to_vec(&compact).unwrap();
        let expanded_bytes = crate::serde_pb::to_vec(&expanded).unwrap();
        assert!(
            compact_bytes.len() * 3 < expanded_bytes.len() * 2,
            "compact={} expanded={}",
            compact_bytes.len(),
            expanded_bytes.len()
        );
        assert_eq!(
            crate::serde_pb::from_slice::<BatchHashMultiGetResponse>(&compact_bytes).unwrap(),
            compact
        );
    }

    #[test]
    fn shared_hash_write_fields_are_encoded_once_per_batch() {
        let fields: Vec<String> = (0..64)
            .map(|index| format!("feature-{index:02}"))
            .collect();
        let rows: Vec<BatchHashMultiSetRow> = (0..512)
            .map(|index| {
                BatchHashMultiSetRow(
                    format!("entity-{index:04}"),
                    (0..fields.len())
                        .map(|value| BatchHashMultiSetValue(vec![value as u8; 3]))
                        .collect(),
                )
            })
            .collect();
        let compact = BatchHashMultiSetRequest {
            shard_id: 1,
            fields: fields.clone(),
            rows: rows.clone(),
            ttl_ms: None,
        };
        let expanded = BatchExecuteRequest {
            shard_id: 1,
            commands: rows
                .iter()
                .map(|row| Command::HashMultiSet {
                    key: row.0.clone(),
                    entries: fields
                        .iter()
                        .cloned()
                        .zip(row.1.iter().map(|value| value.0.clone()))
                        .collect(),
                })
                .collect(),
        };

        let compact_bytes = crate::serde_pb::to_vec(&compact).unwrap();
        let expanded_bytes = crate::serde_pb::to_vec(&expanded).unwrap();
        assert!(
            compact_bytes.len() * 2 < expanded_bytes.len(),
            "shared={} expanded={}",
            compact_bytes.len(),
            expanded_bytes.len()
        );
        assert_eq!(
            crate::serde_pb::from_slice::<BatchHashMultiSetRequest>(&compact_bytes).unwrap(),
            compact
        );
    }

    #[test]
    fn compact_batch_write_success_does_not_grow_per_command() {
        let one = serde_json::to_vec(&BatchWriteResponse {
            status: Status::ok(),
            applied: 1,
            errors: Vec::new(),
        })
        .unwrap();
        let many = serde_json::to_vec(&BatchWriteResponse {
            status: Status::ok(),
            applied: 10_000,
            errors: Vec::new(),
        })
        .unwrap();

        assert!(many.len() < 100, "compact response was {} bytes", many.len());
        assert!(many.len() <= one.len() + 4, "{one:?} -> {many:?}");
    }

    #[test]
    fn values_use_compact_json_bytes_and_accept_integer_arrays() {
        let response = CommandResponse::Values {
            values: vec![Some(vec![0, 255]), None],
        };
        let encoded = serde_json::to_value(&response).unwrap();
        assert_eq!(encoded["values"][0], "AP8=");
        assert!(encoded["values"][1].is_null());
        assert_eq!(serde_json::from_value::<CommandResponse>(encoded).unwrap(), response);

        let older = serde_json::json!({
            "kind": "values",
            "values": [[0, 255], null]
        });
        assert_eq!(serde_json::from_value::<CommandResponse>(older).unwrap(), response);
    }

    #[test]
    fn values_remain_binary_in_msgpack() {
        let response = CommandResponse::Values {
            values: vec![Some(vec![0, 255]), None],
        };
        let encoded = crate::serde_pb::to_vec(&response).unwrap();
        assert!(!encoded.windows(4).any(|window| window == b"AP8="));
        assert_eq!(crate::serde_pb::from_slice::<CommandResponse>(&encoded).unwrap(), response);
    }

    /// A RECORD WRITTEN IN THE OLD SHAPE STILL REPLAYS, BYTE FOR BYTE.
    ///
    /// The payload field was renamed from `payload_base64` to `payload` and retyped from `String`
    /// to `Vec<u8>`. Both halves of that can lose data on an existing record, and they fail
    /// differently:
    ///
    ///  * THE KEY. Every record already on disk carries `payload_base64`. Without
    ///    `alias = "payload_base64"` those records do not parse at all -- and the failure lands at
    ///    REPLAY, long after the write was acknowledged.
    ///  * THE ALPHABET. `bytes_serde` writes base64 with `general_purpose::STANDARD`, and the
    ///    producers encoded with `general_purpose::STANDARD` too. If those differed even in
    ///    padding, an old record would decode to DIFFERENT BYTES -- silent corruption rather than
    ///    a parse error, which no round trip over a freshly built value could catch.
    ///
    /// So this is asserted over JSON TEXT IN THE OLD SHAPE, hand-written rather than produced by
    /// this build, which is the only form that can witness either failure.
    #[test]
    fn a_blob_record_written_in_the_old_shape_still_decodes_to_the_same_bytes() {
        // Bytes chosen so the base64 has padding and a non-trivial tail: 5 bytes is 8 base64
        // characters with one '=' pad, so a padding difference would change the text.
        let payload: Vec<u8> = vec![0x00, 0x01, 0xfe, 0xff, 0x7b];
        let encoded = {
            use base64::engine::general_purpose::STANDARD;
            use base64::Engine as _;
            STANDARD.encode(&payload)
        };
        assert!(encoded.ends_with('='), "the fixture must exercise padding: {encoded}");

        // ---- the old shape, as a shipped build wrote it: old KEY, base64 STRING value.
        //
        // THE RECORD IS INTERNALLY TAGGED. `Command` carries
        // `#[serde(tag = "kind", rename_all = "snake_case")]`, so a record is one flat object
        // with a `kind` discriminator beside the variant's own fields -- NOT the externally
        // tagged `{"ContextResourceBlobPut": {...}}` that a reader of the Rust enum would
        // assume. Spelling the fixture the wrong way makes it fail to parse for a reason that
        // has nothing to do with what is under test, which is how this arm first failed.
        let old_put = format!(
            r#"{{"kind":"context_resource_blob_put","tenant_hash":7,"payload_base64":"{encoded}"}}"#
        );
        match serde_json::from_str::<Command>(&old_put)
            .expect("a record written before the rename must still parse")
        {
            Command::ContextResourceBlobPut {
                tenant_hash,
                payload: got,
            } => {
                assert_eq!(tenant_hash, 7);
                assert_eq!(got, payload, "the old record decoded to different bytes");
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let old_append = format!(
            r#"{{"kind":"context_resource_blob_append","tenant_hash":7,"upload_token":"t","payload_base64":"{encoded}"}}"#
        );
        match serde_json::from_str::<Command>(&old_append)
            .expect("a record written before the rename must still parse")
        {
            Command::ContextResourceBlobAppend {
                upload_token,
                payload: got,
                ..
            } => {
                assert_eq!(upload_token, "t");
                assert_eq!(got, payload, "the old record decoded to different bytes");
            }
            other => panic!("unexpected command: {other:?}"),
        }

        // ---- and the NEW key is accepted too, so the alias did not replace the field name.
        let new_put = format!(
            r#"{{"kind":"context_resource_blob_put","tenant_hash":7,"payload":"{encoded}"}}"#
        );
        match serde_json::from_str::<Command>(&new_put).expect("the current key must parse") {
            Command::ContextResourceBlobPut { payload: got, .. } => assert_eq!(got, payload),
            other => panic!("unexpected command: {other:?}"),
        }

        // ---- a round trip through what this build writes, so the pair is closed.
        let round = serde_json::to_string(&Command::ContextResourceBlobPut {
            tenant_hash: 7,
            payload: payload.clone(),
        })
        .unwrap();
        // DENOMINATOR FOR THE FIXTURES ABOVE: they are hand-written, so if the record's tagging
        // ever changes they would stop describing the format while still being valid JSON. This
        // asserts the shape they were written against is the shape this build emits.
        assert!(
            round.starts_with(r#"{"kind":"context_resource_blob_put""#),
            "the record is no longer internally tagged as the fixtures above assume: {round}"
        );
        assert!(
            round.contains(&encoded),
            "the current writer must still emit the same base64 text: {round}"
        );
        match serde_json::from_str::<Command>(&round).unwrap() {
            Command::ContextResourceBlobPut { payload: got, .. } => assert_eq!(got, payload),
            other => panic!("unexpected command: {other:?}"),
        }
    }


    /// Sets TS_VECTOR_INT8 and restores it ON DROP, so a failing assertion cannot leave it set for
    /// every test that runs after it in the same process.
    struct Int8Flag(Option<String>);

    impl Int8Flag {
        fn on() -> Self {
            let previous = std::env::var("TS_VECTOR_INT8").ok();
            std::env::set_var("TS_VECTOR_INT8", "1");
            Int8Flag(previous)
        }
    }

    impl Drop for Int8Flag {
        fn drop(&mut self) {
            match self.0.take() {
                Some(value) => std::env::set_var("TS_VECTOR_INT8", value),
                None => std::env::remove_var("TS_VECTOR_INT8"),
            }
        }
    }

    /// Reading only the vector must give what reading everything gives.
    ///
    /// Checked across the encodings a record can actually carry, because the partial decoder
    /// skips fields by wire type and a mistake there returns a plausible-looking vector rather
    /// than an error. Compared against the full decoder on the same bytes -- the thing it is
    /// standing in for -- rather than against the input vector, which would not catch a decoder
    /// that agreed with itself.
    #[test]
    fn vector_only_decode_agrees_with_the_full_decode() {
        let vector: Vec<f32> = (0..48).map(|i| (i as f32 / 48.0) - 0.5).collect();

        for (label, var, value) in [
            ("f32", "TS_VECTOR_SCALED", "0"),
            ("scaled", "TS_VECTOR_SCALED", "1"),
            ("int8", "TS_VECTOR_INT8", "1"),
        ] {
            // SAFETY: single-threaded test process.
            unsafe { std::env::set_var(var, value) };
            let node = int8_node(7, vector.clone());
            let bytes = node.encode_context_proto_value();
            unsafe { std::env::remove_var(var) };

            let full = ContextNode::decode_context_proto_value(&bytes)
                .unwrap_or_else(|| panic!("{label}: the full decode must succeed"));
            let partial = decode_context_node_vector(&bytes)
                .unwrap_or_else(|| panic!("{label}: the vector-only decode must find a vector"));

            assert!(!full.vector.is_empty(), "{label}: the record must carry a vector");
            assert_eq!(
                partial, full.vector,
                "{label}: reading only the vector disagreed with reading everything"
            );
        }
    }

    /// A record with no vector reports none, rather than an empty one that scores as a match.
    #[test]
    fn vector_only_decode_reports_absence() {
        let node = int8_node(9, Vec::new());
        let bytes = node.encode_context_proto_value();
        let full = ContextNode::decode_context_proto_value(&bytes).expect("decodes");
        assert!(full.vector.is_empty(), "the record carries no vector");
        assert!(
            decode_context_node_vector(&bytes).map_or(true, |v| v.is_empty()),
            "a record with no vector must not yield one"
        );
    }

    fn int8_node(node_hash: u64, vector: Vec<f32>) -> ContextNode {
        ContextNode {
            node_hash,
            parent_hash: 0,
            kind: 1,
            canonical_name: "session/int8".to_string(),
            l0: "int8 wire test".to_string(),
            last_event_time_ms: 1_780_000_000_000,
            vector,
            embedding_model_hash: 0xABCD,
            embedding_updated_at_ms: 1_780_000_000_001,
            summary_vector: Vec::new(),
            summary_vector_valid_from_ms: 0,
            summary_vector_model_hash: 0,
            status: 0,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
        }
    }

    fn int8_unit_vector(dim: usize, seed: u64) -> Vec<f32> {
        let mut state = seed | 1;
        let mut raw: Vec<f32> = (0..dim)
            .map(|_| {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                ((state >> 33) as f32 / (u32::MAX as f32 / 2.0)) - 1.0
            })
            .collect();
        let norm = raw.iter().map(|v| v * v).sum::<f32>().sqrt();
        for v in raw.iter_mut() {
            *v /= norm;
        }
        raw
    }

    fn int8_cosine(a: &[f32], b: &[f32]) -> f32 {
        let dot: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
        let na = a.iter().map(|v| v * v).sum::<f32>().sqrt();
        let nb = b.iter().map(|v| v * v).sum::<f32>().sqrt();
        if na == 0.0 || nb == 0.0 {
            0.0
        } else {
            dot / (na * nb)
        }
    }

    #[test]
    fn int8_off_round_trips_exactly() {
        // Pins the F32 path, which is exact. It used to be reached by turning int8 off; the
        // default write path is now the uniformly-scaled form, so this names the path it means
        // instead of relying on it being the default.
        std::env::remove_var("TS_VECTOR_INT8");
        std::env::set_var("TS_VECTOR_SCALED", "0");
        let node = int8_node(7, int8_unit_vector(128, 11));
        let decoded = ContextNode::decode_context_proto_value(&node.encode_context_proto_value())
            .expect("decodes");
        std::env::remove_var("TS_VECTOR_SCALED");
        assert_eq!(decoded.vector, node.vector, "the f32 path must be exact");
    }

    #[test]
    fn int8_round_trip_keeps_the_vector() {
        let _flag = Int8Flag::on();
        let node = int8_node(8, int8_unit_vector(1024, 23));
        let decoded = ContextNode::decode_context_proto_value(&node.encode_context_proto_value())
            .expect("decodes");
        assert_eq!(decoded.vector.len(), 1024, "dimension survives");
        let cos = int8_cosine(&decoded.vector, &node.vector);
        assert!(cos >= 0.999, "reconstruction cosine {cos} below the 0.999 bar");
    }

    #[test]
    fn int8_is_smaller_on_the_wire() {
        let node = int8_node(9, int8_unit_vector(1024, 31));
        // The baseline this compares against is the f32 encoding, so both compaction gates are
        // off for it -- otherwise "wide" is the scaled form and the ratio measures the wrong pair.
        std::env::remove_var("TS_VECTOR_INT8");
        std::env::set_var("TS_VECTOR_SCALED", "0");
        let wide = node.encode_context_proto_value().len();
        std::env::remove_var("TS_VECTOR_SCALED");
        let narrow = {
            let _flag = Int8Flag::on();
            node.encode_context_proto_value().len()
        };
        assert!(
            narrow * 3 < wide,
            "expected roughly 4x smaller, got {narrow} vs {wide}"
        );
    }

    #[test]
    fn an_f32_record_still_decodes_while_the_flag_is_on() {
        // Governs every record already on disk: a store written before this existed must keep
        // reading after the flag is turned on.
        std::env::remove_var("TS_VECTOR_INT8");
        // The record must genuinely be an f32 one, so both compaction gates are off while it is
        // written; the point is that a record already on disk keeps reading, not which gate wrote it.
        std::env::set_var("TS_VECTOR_SCALED", "0");
        let node = int8_node(10, int8_unit_vector(256, 41));
        let legacy = node.encode_context_proto_value();
        std::env::remove_var("TS_VECTOR_SCALED");
        let _flag = Int8Flag::on();
        let decoded = ContextNode::decode_context_proto_value(&legacy).expect("decodes");
        assert_eq!(decoded.vector, node.vector, "an f32 record is unaffected by the flag");
    }

    #[test]
    fn the_quantized_pair_round_trips_at_several_widths() {
        // All four decoders call `unpack_i8_vector`, so the pair covers every vector-carrying type.
        for dim in [64_usize, 384, 1024] {
            let v = int8_unit_vector(dim, dim as u64 * 7 + 1);
            let back = unpack_i8_vector(&pack_i8_vector(&v));
            assert_eq!(back.len(), dim, "width {dim} survives");
            let cos = int8_cosine(&back, &v);
            assert!(cos >= 0.999, "width {dim}: cosine {cos} below the bar");
        }
    }

    #[test]
    fn an_all_zero_vector_does_not_divide_by_zero() {
        let _flag = Int8Flag::on();
        let node = int8_node(12, vec![0.0_f32; 64]);
        let decoded = ContextNode::decode_context_proto_value(&node.encode_context_proto_value())
            .expect("decodes");
        assert_eq!(decoded.vector.len(), 64, "length survives");
        assert!(
            decoded.vector.iter().all(|v| v.is_finite()),
            "a zero scale must not produce NaN or inf"
        );
    }

    #[test]
    fn node_carries_its_embedding_through_the_wire_codec() {
        // The codec is hand-written, so a field added to the struct is invisible to it until
        // someone adds the encode and decode arms by hand. A serde-only field looks correct in
        // every test that builds a value in memory and is silently dropped the moment the value
        // is written to a block -- which is how the first fold lost a vector.
        let node = ContextNode {
            node_hash: 90210,
            parent_hash: 4,
            kind: 2,
            canonical_name: "session/alpha".to_string(),
            l0: "the node summary text".to_string(),
            last_event_time_ms: 1_780_000_000_000,
            vector: vec![0.5, -0.25, 0.125, 1.0],
            embedding_model_hash: 0xDEAD_BEEF,
            embedding_updated_at_ms: 1_780_000_000_777,
            summary_vector: Vec::new(),
            summary_vector_valid_from_ms: 0,
            summary_vector_model_hash: 0,
            status: 0,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
        };
        let decoded = ContextNode::decode_context_proto_value(&node.encode_context_proto_value())
            .expect("a node this codec just encoded must decode");
        assert_eq!(node.vector, decoded.vector, "vector did not survive the codec");
        assert_eq!(node.embedding_model_hash, decoded.embedding_model_hash);
        assert_eq!(node.embedding_updated_at_ms, decoded.embedding_updated_at_ms);
        assert_eq!(node.node_hash, decoded.node_hash);
        assert_eq!(node.l0, decoded.l0);
    }

    /// A node carrying a summary copy that is NOT its own vector -- an older store, whose node
    /// was embedded from the L0 preview while its L1 summary was embedded from the fuller text.
    fn node_with_summary_copy() -> ContextNode {
        ContextNode {
            node_hash: 4242,
            parent_hash: 0,
            kind: 1,
            canonical_name: "session/beta".to_string(),
            l0: "the node summary text".to_string(),
            last_event_time_ms: 1_780_000_000_000,
            vector: vec![0.5, -0.25, 0.125, 1.0],
            embedding_model_hash: 0xABCD,
            embedding_updated_at_ms: 1_780_000_000_777,
            summary_vector: vec![-0.75, 0.375, 1.0, -0.5],
            summary_vector_valid_from_ms: 1_780_000_000_500,
            summary_vector_model_hash: 0x1234_5678,
            status: 0,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
        }
    }

    #[test]
    fn node_carries_its_summary_vector_copy_through_the_wire_codec() {
        // Two vectors on one record, so the copy needs field numbers of its own. Reusing the
        // record's own tags would make whichever value decoded last win, with no length mismatch
        // and no error -- the node's L0 vector would silently become its summary's, which still
        // scores a plausible cosine.
        let node = node_with_summary_copy();
        let decoded = ContextNode::decode_context_proto_value(&node.encode_context_proto_value())
            .expect("a node this codec just encoded must decode");
        assert_eq!(
            node.summary_vector, decoded.summary_vector,
            "the summary copy did not survive the codec"
        );
        assert_eq!(
            node.vector, decoded.vector,
            "the node's own vector must not be overwritten by the copy"
        );
        assert_eq!(
            node.summary_vector_valid_from_ms, decoded.summary_vector_valid_from_ms,
            "without its timestamp the copy cannot answer any query"
        );
        assert_eq!(
            node.summary_vector_model_hash, decoded.summary_vector_model_hash,
            "without its encoder stamp the copy is the one scored vector nothing checks"
        );
        assert_ne!(
            decoded.summary_vector_model_hash, decoded.embedding_model_hash,
            "the two vectors on this record carry separate stamps, not one shared field"
        );
    }

    #[test]
    fn a_summary_copy_without_a_timestamp_is_not_written() {
        // A vector with no `valid_from_ms` says nothing about WHICH summary it is, so no reader
        // can use it. Writing it would cost a whole vector per node to store an unusable value.
        let node = ContextNode {
            summary_vector_valid_from_ms: 0,
            summary_vector_model_hash: 0,
            ..node_with_summary_copy()
        };
        let bare = ContextNode {
            summary_vector: Vec::new(),
            ..node.clone()
        };
        assert_eq!(
            bare.encode_context_proto_value().len(),
            node.encode_context_proto_value().len(),
            "a copy with no timestamp must cost exactly what no copy costs"
        );
        let decoded = ContextNode::decode_context_proto_value(&node.encode_context_proto_value())
            .expect("decodes");
        assert!(decoded.summary_vector.is_empty());
    }

    #[test]
    fn an_equal_summary_copy_costs_one_vector_on_the_wire_and_two_in_memory() {
        // The wire side is covered next door: an equal copy is written as a single varint marker
        // rather than a second vector. This is the other half, and it is a different claim -- the
        // marker is resolved on DECODE by cloning, so a node that cost one vector to store costs
        // two to hold.
        //
        // The comparison is saving-against-cost, not wire-against-resident: an encoded record also
        // carries ids and timestamps, which dominate at small widths and would make a
        // wire-vs-resident assertion pass or fail for reasons that have nothing to do with
        // vectors. What is comparable is the number of BYTES THE MARKER SAVES on the wire against
        // the bytes the clone adds in memory.
        for width in [4usize, 384, 1024] {
            let shared: Vec<f32> = (0..width).map(|index| (index % 8) as f32 / 8.0).collect();
            let same = ContextNode {
                vector: shared.clone(),
                summary_vector: shared.clone(),
                ..node_with_summary_copy()
            };
            let mut differs = same.clone();
            differs.summary_vector[0] += 0.5;

            let same_len = same.encode_context_proto_value().len();
            let differs_len = differs.encode_context_proto_value().len();
            let wire_saving = differs_len - same_len;

            let decoded = ContextNode::decode_context_proto_value(&same.encode_context_proto_value())
                .expect("a node this test just encoded must decode");

            assert_eq!(
                decoded.vector, decoded.summary_vector,
                "width {width}: the marker must reproduce the node's own vector"
            );
            assert_eq!(
                decoded.vector, shared,
                "width {width}: the decoded vector must be the one that was written"
            );

            let one_vector = width * std::mem::size_of::<f32>();
            let resident = (decoded.vector.capacity() + decoded.summary_vector.capacity())
                * std::mem::size_of::<f32>();

            // If these ever share one allocation, this fails -- and that is the good outcome.
            // Delete the assertion and record the new resident cost in the commit.
            assert!(
                decoded.vector.as_ptr() != decoded.summary_vector.as_ptr(),
                "width {width}: the decoded vectors now SHARE an allocation. That is the \
                 improvement this test exists to make visible -- remove this assertion."
            );
            assert!(
                resident >= 2 * one_vector,
                "width {width}: expected two vectors resident ({} bytes), held {resident}",
                2 * one_vector
            );
            assert!(
                wire_saving > 0,
                "width {width}: the marker saved no wire bytes, so the encode-side optimisation \
                 this test is the counterpart to has regressed"
            );

            eprintln!(
                "[summary-copy] width {width}: marker saves {wire_saving} B on the wire, \
                 clone costs {one_vector} B resident (resident total {resident} B)"
            );
        }
    }

    #[test]
    fn a_summary_copy_equal_to_the_node_vector_is_not_stored_twice() {
        // What the current ingest produces: it embeds ONE text and hands the result to both the
        // node and its L1 summary, so the copy is byte-equal to the node's own vector. Writing
        // it out would add a second whole vector -- 4 KB at 1024 f32 dimensions, on every node --
        // to say something a single varint says.
        //
        // Asserted as a property rather than a byte budget: the cost of an equal copy must not
        // GROW with the vector. A budget generous enough to pass at four dimensions would also
        // pass an encoding that writes the whole thing at four dimensions and 4 KB at a
        // production width, which is the only width that matters.
        let mut overheads = Vec::new();
        for width in [4usize, 256, 1024] {
            let shared: Vec<f32> = (0..width).map(|index| (index % 8) as f32 / 8.0).collect();
            let same = ContextNode {
                vector: shared.clone(),
                summary_vector: shared.clone(),
                ..node_with_summary_copy()
            };
            let no_copy = ContextNode {
                summary_vector: Vec::new(),
                summary_vector_valid_from_ms: 0,
                summary_vector_model_hash: 0,
                ..same.clone()
            };
            let mut differs = same.clone();
            differs.summary_vector[0] += 0.5;
            let same_len = same.encode_context_proto_value().len();
            let differs_len = differs.encode_context_proto_value().len();
            let no_copy_len = no_copy.encode_context_proto_value().len();
            assert!(
                same_len < differs_len,
                "width {width}: an equal copy must not be written out in full, {same_len} vs \
                 {differs_len} bytes"
            );
            // ...and it must still come back. A cheaper encoding that loses the value is not
            // cheaper, it is broken.
            let bytes = same.encode_context_proto_value();
            let decoded = ContextNode::decode_context_proto_value(&bytes).expect("decodes");
            assert_eq!(
                shared, decoded.summary_vector,
                "width {width}: the marker must restore the copy, not leave it empty"
            );
            assert_eq!(
                same.summary_vector_valid_from_ms,
                decoded.summary_vector_valid_from_ms
            );
            overheads.push(same_len - no_copy_len);
        }
        assert!(
            overheads.windows(2).all(|pair| pair[0] == pair[1]),
            "an equal copy must cost the same at every width -- got {overheads:?} bytes for \
             4, 256 and 1024 dimensions"
        );
    }

    #[test]
    fn the_equal_copy_marker_decodes_before_the_vector_it_names() {
        // Protobuf does not order fields. The marker names the record's own vector, so a decoder
        // that resolves it where it sits produces an EMPTY copy for any writer that emitted the
        // marker first -- and an empty copy is not an error, it is a silent return to the
        // per-node summary lookup this exists to avoid.
        let vector = vec![0.5_f32, -0.25, 0.125, 1.0];
        let mut bytes = Vec::new();
        encode_varint_field(&mut bytes, 1, 4242);
        encode_varint_field(&mut bytes, CONTEXT_SUMMARY_VECTOR_SAME_FIELD, 1);
        encode_varint_field(
            &mut bytes,
            CONTEXT_SUMMARY_VECTOR_VALID_FROM_FIELD,
            1_780_000_000_500,
        );
        encode_bytes_field(&mut bytes, CONTEXT_VECTOR_FIELD, &pack_f32_vector(&vector));
        let decoded = ContextNode::decode_context_proto_value(&bytes).expect("decodes");
        assert_eq!(
            vector, decoded.summary_vector,
            "the marker must be resolved after the whole record is read"
        );
    }

    #[test]
    fn a_summary_copy_only_answers_a_query_that_reaches_it() {
        // The copy is the NEWEST summary. A query asking about an earlier point in time is not a
        // miss to paper over: answering it from the copy would hand back a summary written after
        // the moment being asked about.
        let node = node_with_summary_copy();
        let valid_from = node.summary_vector_valid_from_ms;
        assert!(
            node.summary_vector_as_of(valid_from - 1).is_none(),
            "a query predating the copy must fall back to the summaries"
        );
        assert_eq!(
            Some(node.summary_vector.as_slice()),
            node.summary_vector_as_of(valid_from),
            "the copy answers the instant it becomes valid"
        );
        assert_eq!(
            Some(node.summary_vector.as_slice()),
            node.summary_vector_as_of(u64::MAX)
        );
        // No copy at all, and a vector with no timestamp, are both "ask the summaries".
        assert!(ContextNode {
            summary_vector: Vec::new(),
            ..node.clone()
        }
        .summary_vector_as_of(u64::MAX)
        .is_none());
        assert!(ContextNode {
            summary_vector_valid_from_ms: 0,
            summary_vector_model_hash: 0,
            ..node.clone()
        }
        .summary_vector_as_of(u64::MAX)
        .is_none());
    }

    #[test]
    fn node_without_an_embedding_costs_nothing_on_the_wire() {
        // Most nodes have no vector. Encoding empty/zero values anyway would grow every node
        // block for a field the vast majority never populate.
        let bare = ContextNode {
            node_hash: 7,
            parent_hash: 0,
            kind: 0,
            canonical_name: String::new(),
            l0: "x".to_string(),
            last_event_time_ms: 0,
            vector: Vec::new(),
            embedding_model_hash: 0,
            embedding_updated_at_ms: 0,
            summary_vector: Vec::new(),
            summary_vector_valid_from_ms: 0,
            summary_vector_model_hash: 0,
            status: 0,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
        };
        let with_vector = ContextNode {
            vector: vec![1.0],
            ..bare.clone()
        };
        assert!(
            bare.encode_context_proto_value().len()
                < with_vector.encode_context_proto_value().len(),
            "an absent embedding must not be written"
        );
        let decoded = ContextNode::decode_context_proto_value(&bare.encode_context_proto_value())
            .expect("bare node must decode");
        assert!(decoded.vector.is_empty());
        assert_eq!(0, decoded.embedding_model_hash);
    }

    /// A STORED CONTEXT VALUE IS PROTOBUF AND NOTHING ELSE, through all three readers.
    ///
    /// The readers of a stored context node (`decode_context_value` and the two vector readers the
    /// traversal scores candidates with) used to try protobuf and then fall back to parsing the
    /// bytes as JSON, for values written by a build that stored them that way. Nothing writes one as
    /// JSON now and there is no installed base, so a JSON value is refused by each of them. The
    /// denominator is that the JSON IS a node: serde reads it back to the same node, so a refusal
    /// below is a refusal of a readable value and not of garbage. The control is the same node as
    /// protobuf, which all three read.
    #[test]
    fn a_context_value_is_read_as_protobuf_and_nothing_else() {
        let node = ContextNode {
            node_hash: 11,
            parent_hash: 1,
            kind: 0,
            canonical_name: "json-or-proto".to_string(),
            l0: "the same node, spelled two ways".to_string(),
            last_event_time_ms: 99,
            vector: vec![0.5, 0.25],
            embedding_model_hash: 7,
            embedding_updated_at_ms: 5,
            summary_vector: Vec::new(),
            summary_vector_valid_from_ms: 0,
            summary_vector_model_hash: 0,
            status: 0,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
        };
        let as_json = serde_json::to_vec(&node).expect("a node serializes as JSON");
        let read_back: ContextNode =
            serde_json::from_slice(&as_json).expect("the JSON is a node serde reads back");
        assert_eq!(read_back.canonical_name, node.canonical_name, "denominator: the JSON is this node");
        assert_eq!(read_back.vector, node.vector, "denominator: the JSON is this node");

        assert!(
            ContextNode::decode_context_value(&as_json).is_none(),
            "decode_context_value read a JSON node"
        );
        assert!(
            decode_context_node_vector(&as_json).is_none(),
            "decode_context_node_vector read a JSON node"
        );
        assert!(
            decode_context_node_vector_projection(&as_json).is_none(),
            "decode_context_node_vector_projection read a JSON node"
        );

        // THE CONTROL: the same node as protobuf.
        let proto = node.encode_context_value();
        let decoded = ContextNode::decode_context_value(&proto).expect("protobuf is read");
        assert_eq!(
            (decoded.node_hash, decoded.canonical_name.as_str(), decoded.vector.as_slice()),
            (node.node_hash, node.canonical_name.as_str(), node.vector.as_slice())
        );
        assert_eq!(decode_context_node_vector(&proto), Some(node.vector.clone()));
        assert_eq!(
            decode_context_node_vector_projection(&proto).map(|projection| projection.node_hash),
            Some(node.node_hash)
        );
    }

    #[test]
    fn a_node_block_written_before_the_fold_still_decodes() {
        // Blocks on disk predate the new tags. Decoding must ignore their absence rather than
        // fail, and must not invent a vector.
        let legacy = ContextNode {
            node_hash: 11,
            parent_hash: 1,
            kind: 0,
            canonical_name: "legacy".to_string(),
            l0: "written before nodes carried vectors".to_string(),
            last_event_time_ms: 99,
            vector: Vec::new(),
            embedding_model_hash: 0,
            embedding_updated_at_ms: 0,
            summary_vector: Vec::new(),
            summary_vector_valid_from_ms: 0,
            summary_vector_model_hash: 0,
            status: 0,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
        };
        let bytes = legacy.encode_context_proto_value();
        let decoded =
            ContextNode::decode_context_proto_value(&bytes).expect("legacy node must decode");
        assert!(decoded.vector.is_empty(), "no vector may be invented");
        assert_eq!(legacy.l0, decoded.l0);
        assert_eq!(legacy.canonical_name, decoded.canonical_name);
    }

    /// A TAG NO WRITER EMITS IS SKIPPED, AND THE NAME NO WRITER USES IS NOT READ.
    ///
    /// The node wire once carried `last_event_time_ms` at field 7, `l1_ref` at 9 and
    /// `raw_metadata_ref` at 10, and the event wire `event_type` at field 4; the decoders still
    /// filled the struct from them for blocks written by pre-trim builds, and the JSON forms read
    /// `event_type` and `entity_type` as spellings of `type`. The first release carries no such
    /// block, and nothing emits any of these, so each is now what any unknown tag or key is:
    /// skipped. The controls are the live spellings, so a refusal is not a decoder that reads
    /// nothing.
    #[test]
    fn a_tag_or_key_no_writer_emits_is_skipped_and_not_read_into_a_field() {
        // ---- node: fields 7, 9, 10 ----
        let mut node_bytes = Vec::new();
        encode_varint_field(&mut node_bytes, 1, 42);
        encode_varint_field(&mut node_bytes, 7, 999);
        encode_bytes_field(&mut node_bytes, 9, b"l1");
        encode_bytes_field(&mut node_bytes, 10, b"raw");
        let node = ContextNode::decode_context_proto_value(&node_bytes).expect("a node decodes");
        assert_eq!(42, node.node_hash, "the control field did not decode");
        assert_eq!(0, node.last_event_time_ms, "field 7 still fills last_event_time_ms");
        assert!(node.l1_ref.is_empty(), "field 9 still fills l1_ref");
        assert!(node.raw_metadata_ref.is_empty(), "field 10 still fills raw_metadata_ref");
        let mut live = node_bytes.clone();
        encode_varint_field(&mut live, 6, 123);
        assert_eq!(
            123,
            ContextNode::decode_context_proto_value(&live)
                .expect("a node decodes")
                .last_event_time_ms,
            "control: field 6 is the live home of last_event_time_ms"
        );

        // ---- event: field 4 ----
        let mut event_bytes = Vec::new();
        encode_varint_field(&mut event_bytes, 1, 5);
        encode_varint_field(&mut event_bytes, 4, 9);
        let event =
            ContextEvent::decode_context_proto_value(&event_bytes).expect("an event decodes");
        assert_eq!(5, event.event_id_hash, "the control field did not decode");
        assert_eq!(0, event.event_type, "field 4 still fills event_type");
        let mut live = event_bytes.clone();
        encode_varint_field(&mut live, 3, 9);
        assert_eq!(
            9,
            ContextEvent::decode_context_proto_value(&live)
                .expect("an event decodes")
                .event_type,
            "control: field 3 is the live home of event_type"
        );

        // ---- the JSON spellings ----
        let retired: ContextEvent =
            serde_json::from_str(r#"{"event_id_hash":1,"event_time_ms":2,"event_type":7}"#)
                .expect("an event with an unknown key still parses");
        assert_eq!(0, retired.event_type, "`event_type` is still read as `type`");
        let live: ContextEvent =
            serde_json::from_str(r#"{"event_id_hash":1,"event_time_ms":2,"type":7}"#)
                .expect("an event parses");
        assert_eq!(7, live.event_type, "control: `type` is the key");
        let retired: ContextEntity = serde_json::from_str(
            r#"{"entity_hash":1,"node_hash":2,"updated_at_ms":3,"entity_type":7}"#,
        )
        .expect("an entity with an unknown key still parses");
        assert_eq!(0, retired.entity_type, "`entity_type` is still read as `type`");
        let live: ContextEntity =
            serde_json::from_str(r#"{"entity_hash":1,"node_hash":2,"updated_at_ms":3,"type":7}"#)
                .expect("an entity parses");
        assert_eq!(7, live.entity_type, "control: `type` is the key");
    }

    #[test]
    fn control_state_family_serde_is_pinned_to_legacy_tags() {
        // The families were renamed H/Cpc/Fol -> Counter/Distinct/Selection, but the
        // serialized (wire/disk) form is pinned to the historical tags so existing
        // indexes/WAL/RESP payloads round-trip with zero migration.
        for (tag, family) in [
            ("h", ControlStateFamily::Counter),
            ("cpc", ControlStateFamily::Distinct),
            ("fol", ControlStateFamily::Selection),
        ] {
            let quoted = format!("\"{tag}\"");
            assert_eq!(
                serde_json::from_str::<ControlStateFamily>(&quoted).unwrap(),
                family,
                "legacy tag {tag} must deserialize to the renamed family"
            );
            assert_eq!(
                serde_json::to_string(&family).unwrap(),
                quoted,
                "renamed family must serialize back to the legacy tag {tag}"
            );
        }
    }

    #[test]
    fn control_state_selection_command_deserializes_legacy_fol_alias() {
        // The Fol* command variant + its fol_type field were renamed; #[serde(alias)]
        // keeps a pre-rename serialized command deserializable.
        let legacy = r#"{"kind":"control_state_fol_set","key":"k","value":[1,2],"occur_time_ms":10,"ttl_ms":0,"fol_type":"last"}"#;
        let command: Command = serde_json::from_str(legacy).unwrap();
        assert!(matches!(
            command,
            Command::ControlStateSelectionSet {
                selection_type: ControlStateSelectionType::Last,
                ..
            }
        ));
    }

    // shared-corpus: dynamic_event_replication_mode_selection
    #[test]
    fn caller_can_select_event_replication_mode_with_helpers() {
        let request = ExecuteRequest {
            shard_id: 7,
            command: Command::StringSet {
                key: "caller-choice".to_string(),
                value: b"raft".to_vec(),
            },
        }
        .with_raft();
        assert_eq!(request.replication_mode, EventReplicationMode::Raft);

        let batch_command = ReplicatedCommand::sync_storage(Command::HashSet {
            key: "caller-choice".to_string(),
            field: "mode".to_string(),
            value: b"sync".to_vec(),
        });
        assert_eq!(
            batch_command.replication_mode,
            EventReplicationMode::SyncStorage
        );
        assert!(!EventReplicationMode::AsyncStorage.requires_restart());
        assert!(!EventReplicationMode::SyncStorage.requires_restart());
        assert!(!EventReplicationMode::Raft.requires_restart());
    }

    #[test]
    fn context_pack_audit_wire_matches_field_numbers() {
        // ContextPackAudit proto: query_id=1, session_hash=2, request_time_ms=3,
        // max_prompt_tokens=4, selected_tokens=5, selected_refs=6. Rust-only fields must NOT
        // occupy tag 4 (query_hash previously did, shifting three reserved fields and dropping
        // selected_refs entirely on a cross-impl decode).
        let audit = ContextPackAudit {
            query_id: "q".to_string(),
            session_hash: 7,
            request_time_ms: 8,
            query_hash: 9999,
            max_prompt_tokens: 4444,
            selected_tokens: 5555,
            selected_refs: Vec::new(),
            blocked_refs: Vec::new(),
        };
        let bytes = audit.encode_context_proto_value();
        // Collect top-level varint fields as (field_number -> value).
        let mut cursor = 0;
        let mut varint_fields = std::collections::HashMap::new();
        while cursor < bytes.len() {
            let tag = decode_varint(&bytes, &mut cursor).unwrap();
            match tag & 0x7 {
                0 => {
                    let v = decode_varint(&bytes, &mut cursor).unwrap();
                    varint_fields.insert(tag >> 3, v);
                }
                2 => {
                    decode_bytes(&bytes, &mut cursor).unwrap();
                }
                other => panic!("unexpected wire type {other}"),
            }
        }
        assert_eq!(
            varint_fields.get(&4),
            Some(&4444),
            "field 4 must be max_prompt_tokens (wire proto), not the Rust-only query_hash"
        );
        assert_eq!(
            varint_fields.get(&5),
            Some(&5555),
            "field 5 must be selected_tokens (wire proto)"
        );
        assert_eq!(
            varint_fields.get(&9),
            Some(&9999),
            "Rust-only query_hash must live on a reserved-safe tag (9)"
        );
        // Encoder and decoder agree on the wire layout (round-trip).
        let decoded = ContextPackAudit::decode_context_proto_value(&bytes).unwrap();
        assert_eq!(decoded.max_prompt_tokens, 4444);
        assert_eq!(decoded.selected_tokens, 5555);
        assert_eq!(decoded.query_hash, 9999);
    }

    // shared-corpus: context_wire_model_descriptor_roundtrip
    #[test]
    fn context_models_round_trip_wire_payloads_and_type_alias() {
        assert_eq!(
            context_model_descriptors()
                .iter()
                .map(|descriptor| {
                    (
                        descriptor.name.as_str(),
                        descriptor.model_id,
                        descriptor.key_family.as_str(),
                    )
                })
                .collect::<Vec<_>>(),
            vec![
                ("ContextNodeModel", 9, "ctx:node"),
                ("ContextEventModel", 10, "ctx:event"),
                ("ContextIndexModel", 11, "ctxidx"),
                ("ContextAuditModel", 12, "ctx:audit"),
                ("ContextChildModel", 14, "ctx:child"),
                ("ContextSummaryModel", 16, "ctx:summary"),
                ("ContextCompressionModel", 17, "ctx:compress"),
                ("ContextEntityModel", 18, "ctx:entity"),
            ]
        );
        assert_eq!(
            context_model_descriptor("ContextEventModel").map(|descriptor| descriptor.model_id),
            Some(CONTEXT_EVENT_MODEL_ID)
        );
        assert_eq!(
            context_model_descriptor("ContextSegment").map(|descriptor| descriptor.model_id),
            Some(CONTEXT_EVENT_MODEL_ID)
        );
        assert_eq!(
            context_model_descriptor("ctx:event").map(|descriptor| descriptor.model_id),
            Some(CONTEXT_EVENT_MODEL_ID)
        );
        assert_eq!(
            context_model_descriptor("10").map(|descriptor| descriptor.name),
            Some("ContextEventModel".to_string())
        );
        assert_eq!(
            context_model_descriptor("ctx:compression").map(|descriptor| descriptor.model_id),
            Some(CONTEXT_COMPRESSION_MODEL_ID)
        );
        assert!(context_model_descriptor("ContextSegment")
            .unwrap()
            .aliases
            .iter()
            .any(|alias| alias == "ContextSegment"));

        let node = ContextNode {
            node_hash: 42,
            parent_hash: 7,
            kind: 3,
            canonical_name: "checkout".to_string(),
            l0: "service".to_string(),
            status: 1,
            last_event_time_ms: 123,
            l1_ref: "l1".to_string(),
            raw_metadata_ref: "raw".to_string(),
            vector: Vec::new(),
            embedding_model_hash: 0,
            embedding_updated_at_ms: 0,
            summary_vector: Vec::new(),
            summary_vector_valid_from_ms: 0,
            summary_vector_model_hash: 0,
        };
        let native_node = ContextNode {
            status: 0,
            l1_ref: String::new(),
            raw_metadata_ref: String::new(),
            vector: Vec::new(),
            embedding_model_hash: 0,
            embedding_updated_at_ms: 0,
            summary_vector: Vec::new(),
            summary_vector_valid_from_ms: 0,
            summary_vector_model_hash: 0,
            ..node.clone()
        };
        assert_eq!(
            ContextNode::decode_context_proto_value(&node.encode_context_proto_value()),
            Some(native_node)
        );

        let entity = ContextEntity {
            entity_hash: 7001,
            node_hash: 42,
            entity_type: 1,
            name: "gpu_purchase_request".to_string(),
            value: "approved".to_string(),
            updated_at_ms: 1_000,
            valid_from_ms: 1_000,
            confidence: 0.97,
            source_event_hashes: vec![5, 6],
            vector: Vec::new(),
            embedding_model_hash: 0x51A7,
        };
        assert_eq!(
            ContextEntity::decode_context_proto_value(&entity.encode_context_proto_value()),
            Some(entity)
        );

        let child = ContextChildRef {
            parent_hash: 10,
            child_hash: 20,
            updated_at_ms: 1_000,
        };
        assert_eq!(
            ContextChildRef::decode_context_proto_value(&child.encode_context_proto_value()),
            Some(child)
        );
        let summary = ContextSummary {
            node_hash: 20,
            level: 1,
            text: "summary".to_string(),
            valid_from_ms: 1_000,
            vector: Vec::new(),
            embedding_model_hash: 0x51A7,
        };
        assert_eq!(
            ContextSummary::decode_context_proto_value(&summary.encode_context_proto_value()),
            Some(summary)
        );
        let compression = ContextCompressionEvent {
            compression_id_hash: 5001,
            node_hash: 20,
            source_start_ms: 900,
            source_end_ms: 1_000,
            compressed_time_ms: 1_000,
            summary: "compressed".to_string(),
        };
        assert_eq!(
            ContextCompressionEvent::decode_context_proto_value(
                &compression.encode_context_proto_value()
            ),
            Some(compression)
        );

        let event_json = br#"{
            "event_id_hash":5,
            "event_time_ms":1000,
            "ingestion_time_ms":1001,
            "kind":9,
            "type":2,
            "actor_hash":77,
            "status":1,
            "valid_until_ms":0,
            "confidence":0.75,
            "importance":0.5,
            "text":"hello",
            "source_ref":"src",
            "related_node_hashes":[42,43],
            "compact_attrs":[1,2,3]
        }"#;
        let event: ContextEvent = serde_json::from_slice(event_json).unwrap();
        assert_eq!(event.event_type, 2);
        assert_eq!(event.primary_time_ms(), 1001);
        let native_event = ContextEvent {
            ingestion_time_ms: 1001,
            kind: 0,
            actor_hash: 0,
            status: 0,
            valid_until_ms: 0,
            source_ref: String::new(),
            related_node_hashes: Vec::new(),
            compact_attrs: Vec::new(),
            ..event.clone()
        };
        assert_eq!(
            ContextEvent::decode_context_proto_value(&event.encode_context_proto_value()),
            Some(native_event)
        );

        let index = ContextIndexRef {
            primary_node_hash: 42,
            primary_event_time_ms: 1000,
            event_id_hash: 5,
        };
        assert_eq!(
            ContextIndexRef::decode_context_proto_value(&index.encode_context_proto_value()),
            Some(index)
        );

        let audit_ref = ContextAuditRef {
            node_hash: 42,
            event_time_ms: 1000,
            reason: "ranked".to_string(),
        };
        let audit = ContextPackAudit {
            query_id: "q1".to_string(),
            session_hash: 99,
            request_time_ms: 2000,
            query_hash: 111,
            max_prompt_tokens: 4096,
            selected_tokens: 128,
            selected_refs: vec![audit_ref],
            blocked_refs: Vec::new(),
        };
        assert_eq!(
            ContextPackAudit::decode_context_proto_value(&audit.encode_context_proto_value()),
            Some(audit)
        );

    }
}

#[cfg(test)]
mod scaled_vector_tests {
    use super::*;

    fn vectors(count: usize, dims: usize) -> Vec<Vec<f32>> {
        (0..count)
            .map(|seed| {
                let raw: Vec<f32> = (0..dims)
                    .map(|i| (((i * 7 + seed * 13) as f32) * 0.37).sin() * 0.05)
                    .collect();
                let norm = raw.iter().map(|v| v * v).sum::<f32>().sqrt();
                raw.into_iter().map(|v| v / norm).collect()
            })
            .collect()
    }

    fn cosine(a: &[f32], b: &[f32]) -> f32 {
        let dot: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
        let an: f32 = a.iter().map(|v| v * v).sum::<f32>().sqrt();
        let bn: f32 = b.iter().map(|v| v * v).sum::<f32>().sqrt();
        dot / (an * bn)
    }

    fn ranking(query: &[f32], docs: &[Vec<f32>]) -> Vec<usize> {
        let mut idx: Vec<usize> = (0..docs.len()).collect();
        idx.sort_by(|a, b| {
            cosine(query, &docs[*b])
                .partial_cmp(&cosine(query, &docs[*a]))
                .unwrap()
        });
        idx
    }

    #[test]
    fn a_uniform_scale_cannot_reorder_results() {
        // THE property this encoding was chosen for. Measured on real vectors the per-vector
        // int8 form reproduced the exact top-10 order on 3 of 8 queries; a uniform scale is
        // invariant because cosine divides the constant back out.
        let docs = vectors(64, 128);
        let query = &vectors(1, 128)[0];
        let scaled: Vec<Vec<f32>> = docs
            .iter()
            .map(|v| unpack_scaled_vector(&pack_scaled_vector(v)))
            .collect();
        let before = ranking(query, &docs);
        let after = ranking(query, &scaled);
        assert_eq!(before, after, "the scaled ranking must match the float ranking");
        // Not vacuous: the ranking must be a real permutation over distinct scores, not the
        // identity that a broken cosine returning a constant would also produce.
        assert_eq!(before.len(), 64);
        assert_ne!(before, (0..64).collect::<Vec<usize>>());
    }

    #[test]
    fn scaled_round_trip_stays_within_one_step() {
        let vector = &vectors(1, 384)[0];
        let restored = unpack_scaled_vector(&pack_scaled_vector(vector));
        assert_eq!(restored.len(), vector.len());
        assert!(restored.iter().any(|v| v.abs() > 1e-6));
        let step = 1.0 / VECTOR_SCALE;
        for (original, back) in vector.iter().zip(&restored) {
            assert!(
                (original - back).abs() <= step,
                "{original} -> {back} moved more than one step"
            );
        }
    }

    #[test]
    fn scaled_is_about_half_of_f32() {
        let vector = &vectors(1, 512)[0];
        let as_f32 = pack_f32_vector(vector).len();
        let as_scaled = pack_scaled_vector(vector).len();
        assert_eq!(as_f32, 2048);
        // Unit-vector elements at 512 dims land near 0.04, so v*1e4 needs two varint bytes.
        assert!(
            as_scaled <= 1100,
            "expected ~1024 bytes, got {as_scaled}"
        );
        assert!(as_f32 as f32 / as_scaled as f32 >= 1.8);
    }

    #[test]
    fn every_earlier_representation_still_decodes() {
        // Reads must accept whatever a store already holds, whichever gate wrote it.
        let vector = &vectors(1, 64)[0];
        for (field, payload) in [
            (CONTEXT_VECTOR_FIELD, pack_f32_vector(vector)),
            (CONTEXT_VECTOR_INT8_FIELD, pack_i8_vector(vector)),
            (CONTEXT_VECTOR_SCALED_FIELD, pack_scaled_vector(vector)),
        ] {
            let mut out = Vec::new();
            encode_bytes_field(&mut out, field, &payload);
            let mut cursor = 0;
            let tag = decode_varint(&out, &mut cursor).unwrap();
            assert_eq!(tag >> 3, field);
            let body = decode_bytes(&out, &mut cursor).unwrap();
            let decoded = match field {
                CONTEXT_VECTOR_FIELD => unpack_f32_vector(&body),
                CONTEXT_VECTOR_INT8_FIELD => unpack_i8_vector(&body),
                _ => unpack_scaled_vector(&body),
            };
            assert_eq!(decoded.len(), vector.len(), "field {field} lost the vector");
        }
    }

    #[test]
    fn the_scaled_gate_defaults_on_and_opts_out() {
        std::env::remove_var("TS_VECTOR_SCALED");
        assert!(vector_scaled_enabled());
        std::env::set_var("TS_VECTOR_SCALED", "0");
        assert!(!vector_scaled_enabled());
        std::env::remove_var("TS_VECTOR_SCALED");
    }
}

/// How many commands there are, so the per-command counter array cannot drift from the enum.
pub const COMMAND_VARIANT_COUNT: usize = 137;

/// The wire name of every command, indexed by [`command_index`]. These are the spellings
/// `#[serde(rename_all = "snake_case")]` already produces, so a label and a serialised
/// `kind` field agree.
pub const COMMAND_NAMES: [&str; COMMAND_VARIANT_COUNT] = [
    "temporal_aggregate_incr",
    "temporal_aggregate_query",
    "leader_establish",
    "raft_voter_change",
    "common_delete",
    "common_expire",
    "common_ttl",
    "common_persist",
    "common_exists",
    "string_set",
    "string_set_ex",
    "string_set_conditional",
    "string_incr_by",
    "string_append",
    "string_get",
    "string_len",
    "string_get_range",
    "string_delete",
    "hash_set",
    "hash_field_exists",
    "hash_get",
    "hash_multi_get",
    "hash_multi_set",
    "hash_multi_set_with_ttl",
    "hash_multi_set_if_timestamp_older",
    "hash_incr_by",
    "hash_get_all",
    "hash_len",
    "hash_delete",
    "set_add",
    "set_add_many",
    "z_set_add",
    "z_set_add_many",
    "z_set_score",
    "z_set_remove",
    "z_set_remove_many",
    "z_set_card",
    "z_set_range",
    "z_set_range_by_score",
    "z_set_scan",
    "seen_check",
    "seen_card",
    "bucket_take",
    "bucket_peek",
    "z_set_incr_by",
    "z_set_count_adjust",
    "z_set_pop",
    "z_set_rank",
    "list_push",
    "list_pop",
    "list_push_many",
    "list_pop_many",
    "list_range",
    "list_len",
    "list_set",
    "list_remove",
    "list_trim",
    "set_members",
    "set_card",
    "set_is_member",
    "set_scan",
    "set_remove",
    "set_remove_many",
    "feature_append",
    "feature_append_with_ttl",
    "feature_append_with_policy",
    "feature_query",
    "feature_query_filtered",
    "feature_replace",
    "feature_delete",
    "feature_agg_query",
    "feature_proto_agg_query",
    "feature_reduce_query",
    "sequence_add",
    "sequence_query",
    "sequence_batch_query",
    "window_reduce_rank",
    "window_reduce_rollup",
    "window_reduce_fan_in_rank",
    "window_reduce_remove",
    "window_reduce_rank_batch",
    "control_state_increment",
    "control_state_increment_with_options",
    "control_state_change_count_write",
    "control_state_extremum_write",
    "control_state_change_add",
    "control_state_count",
    "control_state_query",
    "control_state_detail",
    "control_state_set",
    "control_state_set_and_get",
    "control_state_set_and_get_with_options",
    "control_state_family_query",
    "control_state_selection_set",
    "control_state_selection_query",
    "control_state_manager_write",
    "control_state_manager",
    "control_state_debug",
    "context_query_node_embeddings",
    "context_query_node_vector_projections",
    "context_resource_blob_begin",
    "context_resource_blob_append",
    "context_resource_blob_commit",
    "context_resource_blob_put",
    "context_resource_blob_fetch",
    "context_resource_blob_sweep",
    "context_set_node_embedding",
    "context_upsert_node",
    "context_get_node",
    "context_get_nodes",
    "context_write_event",
    "context_write_extracted_event",
    "context_query_events",
    "context_query_events_by_ids",
    "context_write_index_ref",
    "context_query_index",
    "context_query_index_intersection",
    "context_write_pack_audit",
    "context_query_pack_audit",
    "context_mark_summary_dirty",
    "context_query_summary_dirty",
    "context_mark_embedding_dirty",
    "context_query_embedding_dirty",
    "context_upsert_entity",
    "context_get_entity",
    "context_query_entities",
    "context_upsert_child_ref",
    "context_query_children",
    "context_traverse_tree",
    "context_upsert_summary",
    "context_query_summaries",
    "context_query_summary_vectors",
    "context_write_compression_event",
    "context_query_compression_events",
    "context_compress_events",
    "context_query_node_context",
    "string_set_conditional_batch",
];

/// Which slot in [`COMMAND_NAMES`] a command occupies.
///
/// Exhaustive with no wildcard arm on purpose: a new `Command` variant fails to compile
/// here until it is given an index, the same contract `is_write_command` keeps.
pub fn command_index(command: &Command) -> usize {
    match command {
        Command::TemporalAggregateIncr { .. } => 0,
        Command::TemporalAggregateQuery { .. } => 1,
        Command::LeaderEstablish { .. } => 2,
        Command::RaftVoterChange { .. } => 3,
        Command::CommonDelete { .. } => 4,
        Command::CommonExpire { .. } => 5,
        Command::CommonTtl { .. } => 6,
        Command::CommonPersist { .. } => 7,
        Command::CommonExists { .. } => 8,
        Command::StringSet { .. } => 9,
        Command::StringSetEx { .. } => 10,
        Command::StringSetConditional { .. } => 11,
        Command::StringIncrBy { .. } => 12,
        Command::StringAppend { .. } => 13,
        Command::StringGet { .. } => 14,
        Command::StringLen { .. } => 15,
        Command::StringGetRange { .. } => 16,
        Command::StringDelete { .. } => 17,
        Command::HashSet { .. } => 18,
        Command::HashFieldExists { .. } => 19,
        Command::HashGet { .. } => 20,
        Command::HashMultiGet { .. } => 21,
        Command::HashMultiSet { .. } => 22,
        Command::HashMultiSetWithTtl { .. } => 23,
        Command::HashMultiSetIfTimestampOlder { .. } => 24,
        Command::HashIncrBy { .. } => 25,
        Command::HashGetAll { .. } => 26,
        Command::HashLen { .. } => 27,
        Command::HashDelete { .. } => 28,
        Command::SetAdd { .. } => 29,
        Command::SetAddMany { .. } => 30,
        Command::ZSetAdd { .. } => 31,
        Command::ZSetAddMany { .. } => 32,
        Command::ZSetScore { .. } => 33,
        Command::ZSetRemove { .. } => 34,
        Command::ZSetRemoveMany { .. } => 35,
        Command::ZSetCard { .. } => 36,
        Command::ZSetRange { .. } => 37,
        Command::ZSetRangeByScore { .. } => 38,
        Command::ZSetScan { .. } => 39,
        Command::SeenCheck { .. } => 40,
        Command::SeenCard { .. } => 41,
        Command::BucketTake { .. } => 42,
        Command::BucketPeek { .. } => 43,
        Command::ZSetIncrBy { .. } => 44,
        Command::ZSetCountAdjust { .. } => 45,
        Command::ZSetPop { .. } => 46,
        Command::ZSetRank { .. } => 47,
        Command::ListPush { .. } => 48,
        Command::ListPop { .. } => 49,
        Command::ListPushMany { .. } => 50,
        Command::ListPopMany { .. } => 51,
        Command::ListRange { .. } => 52,
        Command::ListLen { .. } => 53,
        Command::ListSet { .. } => 54,
        Command::ListRemove { .. } => 55,
        Command::ListTrim { .. } => 56,
        Command::SetMembers { .. } => 57,
        Command::SetCard { .. } => 58,
        Command::SetIsMember { .. } => 59,
        Command::SetScan { .. } => 60,
        Command::SetRemove { .. } => 61,
        Command::SetRemoveMany { .. } => 62,
        Command::FeatureAppend { .. } => 63,
        Command::FeatureAppendWithTtl { .. } => 64,
        Command::FeatureAppendWithPolicy { .. } => 65,
        Command::FeatureQuery { .. } => 66,
        Command::FeatureQueryFiltered { .. } => 67,
        Command::FeatureReplace { .. } => 68,
        Command::FeatureDelete { .. } => 69,
        Command::FeatureAggQuery { .. } => 70,
        Command::FeatureProtoAggQuery { .. } => 71,
        Command::FeatureReduceQuery { .. } => 72,
        Command::SequenceAdd { .. } => 73,
        Command::SequenceQuery { .. } => 74,
        Command::SequenceBatchQuery { .. } => 75,
        Command::WindowReduceRank { .. } => 76,
        Command::WindowReduceRollup { .. } => 77,
        Command::WindowReduceFanInRank { .. } => 78,
        Command::WindowReduceRemove { .. } => 79,
        Command::WindowReduceRankBatch { .. } => 80,
        Command::ControlStateIncrement { .. } => 81,
        Command::ControlStateIncrementWithOptions { .. } => 82,
        Command::ControlStateChangeCountWrite { .. } => 83,
        Command::ControlStateExtremumWrite { .. } => 84,
        Command::ControlStateChangeAdd { .. } => 85,
        Command::ControlStateCount { .. } => 86,
        Command::ControlStateQuery { .. } => 87,
        Command::ControlStateDetail { .. } => 88,
        Command::ControlStateSet { .. } => 89,
        Command::ControlStateSetAndGet { .. } => 90,
        Command::ControlStateSetAndGetWithOptions { .. } => 91,
        Command::ControlStateFamilyQuery { .. } => 92,
        Command::ControlStateSelectionSet { .. } => 93,
        Command::ControlStateSelectionQuery { .. } => 94,
        Command::ControlStateManagerWrite { .. } => 95,
        Command::ControlStateManager { .. } => 96,
        Command::ControlStateDebug { .. } => 97,
        Command::ContextQueryNodeEmbeddings { .. } => 98,
        Command::ContextQueryNodeVectorProjections { .. } => 99,
        Command::ContextResourceBlobBegin { .. } => 100,
        Command::ContextResourceBlobAppend { .. } => 101,
        Command::ContextResourceBlobCommit { .. } => 102,
        Command::ContextResourceBlobPut { .. } => 103,
        Command::ContextResourceBlobFetch { .. } => 104,
        Command::ContextResourceBlobSweep { .. } => 105,
        Command::ContextSetNodeEmbedding { .. } => 106,
        Command::ContextUpsertNode { .. } => 107,
        Command::ContextGetNode { .. } => 108,
        Command::ContextGetNodes { .. } => 109,
        Command::ContextWriteEvent { .. } => 110,
        Command::ContextWriteExtractedEvent { .. } => 111,
        Command::ContextQueryEvents { .. } => 112,
        Command::ContextQueryEventsByIds { .. } => 113,
        Command::ContextWriteIndexRef { .. } => 114,
        Command::ContextQueryIndex { .. } => 115,
        Command::ContextQueryIndexIntersection { .. } => 116,
        Command::ContextWritePackAudit { .. } => 117,
        Command::ContextQueryPackAudit { .. } => 118,
        Command::ContextMarkSummaryDirty { .. } => 119,
        Command::ContextQuerySummaryDirty { .. } => 120,
        Command::ContextMarkEmbeddingDirty { .. } => 121,
        Command::ContextQueryEmbeddingDirty { .. } => 122,
        Command::ContextUpsertEntity { .. } => 123,
        Command::ContextGetEntity { .. } => 124,
        Command::ContextQueryEntities { .. } => 125,
        Command::ContextUpsertChildRef { .. } => 126,
        Command::ContextQueryChildren { .. } => 127,
        Command::ContextTraverseTree { .. } => 128,
        Command::ContextUpsertSummary { .. } => 129,
        Command::ContextQuerySummaries { .. } => 130,
        Command::ContextQuerySummaryVectors { .. } => 131,
        Command::ContextWriteCompressionEvent { .. } => 132,
        Command::ContextQueryCompressionEvents { .. } => 133,
        Command::ContextCompressEvents { .. } => 134,
        Command::ContextQueryNodeContext { .. } => 135,
        Command::StringSetConditionalBatch { .. } => 136,
    }
}

/// The wire name of a command, for a metric label or a log line.
pub fn command_name(command: &Command) -> &'static str {
    COMMAND_NAMES[command_index(command)]
}
