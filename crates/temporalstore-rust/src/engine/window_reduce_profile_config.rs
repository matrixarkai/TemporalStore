// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The loader of the Window Reducer table profiles: one JSON file to [`Profiles`].
//!
//! The file is an object whose keys are wire table names and whose values each declare one
//! [`TableProfile`] (`docs/WINDOW_REDUCE_WIRE_ROUTE.md`, "Profiles"). There is ONE spelling of every
//! field: an unknown field anywhere is refused, so a misspelt name cannot silently fall back to a
//! default. Nothing is defaulted that changes what a table stores: the entity type, the lanes, the
//! shape and the accepted timestamp range must be written down. A table that names no `channel` or
//! `kind` leaves those wire fields at zero, and an absent `label_rule` is `from_request`.
//!
//! A table declared twice is refused (the JSON object is read as a list, so a repeated key is seen
//! rather than overwritten), and every error names the table it came from. A file that declares no
//! table is valid and gives an empty set, which answers every call as an unknown table.

use super::cell_set::{DimSpec, DimType, EntityType, LaneReducer, LaneSpec};
use super::window_reduce_protocol::{LabelRule, Profiles, Shape, TableProfile};
use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use std::path::Path;

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum RawEntity {
    U64,
    Text,
    Bytes,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum RawDimType {
    U16,
    U32,
    U64,
    Text,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum RawReducer {
    Sum,
    Max,
    Min,
    First,
    Last,
    Count,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum RawShape {
    Pair,
    List,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum RawLabelRule {
    FromRequest,
    FromMember { shift: u32, bits: u32 },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDimension {
    name: String,
    #[serde(rename = "type")]
    ty: RawDimType,
    #[serde(default)]
    required: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawLane {
    name: String,
    reducer: RawReducer,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTable {
    entity: RawEntity,
    #[serde(default)]
    dimensions: Vec<RawDimension>,
    channel: Option<String>,
    kind: Option<String>,
    #[serde(default)]
    labels: Vec<String>,
    label_rule: Option<RawLabelRule>,
    lanes: Vec<RawLane>,
    shape: RawShape,
    #[serde(default)]
    refuse_duplicates: bool,
    max_past_us: i64,
    max_future_us: i64,
}

/// The tables of the file in file order, a repeated name kept.
struct RawTables(Vec<(String, RawTable)>);

impl<'de> Deserialize<'de> for RawTables {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Collect;
        impl<'de> Visitor<'de> for Collect {
            type Value = RawTables;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an object of table name to table profile")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<RawTables, A::Error> {
                let mut tables = Vec::new();
                while let Some(entry) = map.next_entry::<String, RawTable>()? {
                    tables.push(entry);
                }
                Ok(RawTables(tables))
            }
        }
        deserializer.deserialize_map(Collect)
    }
}

fn dimension_at(table: &RawTable, what: &str, name: &Option<String>) -> Result<Option<usize>, String> {
    match name {
        None => Ok(None),
        Some(name) => table
            .dimensions
            .iter()
            .position(|d| &d.name == name)
            .map(Some)
            .ok_or_else(|| format!("{what} names dimension `{name}`, which is not declared")),
    }
}

fn profile_of(name: String, table: RawTable) -> Result<TableProfile, String> {
    let at = |e: String| format!("table `{name}`: {e}");
    let channel = dimension_at(&table, "channel", &table.channel).map_err(at)?;
    let kind = dimension_at(&table, "kind", &table.kind).map_err(at)?;
    let profile = TableProfile {
        entity: match table.entity {
            RawEntity::U64 => EntityType::U64,
            RawEntity::Text => EntityType::Text,
            RawEntity::Bytes => EntityType::Bytes,
        },
        dimensions: table
            .dimensions
            .into_iter()
            .map(|d| DimSpec {
                name: d.name,
                ty: match d.ty {
                    RawDimType::U16 => DimType::U16,
                    RawDimType::U32 => DimType::U32,
                    RawDimType::U64 => DimType::U64,
                    RawDimType::Text => DimType::Text,
                },
                required: d.required,
            })
            .collect(),
        channel,
        kind,
        labels: table.labels,
        label_rule: match table.label_rule {
            None | Some(RawLabelRule::FromRequest) => LabelRule::FromRequest,
            Some(RawLabelRule::FromMember { shift, bits }) => LabelRule::FromMember { shift, bits },
        },
        lanes: table
            .lanes
            .into_iter()
            .map(|l| LaneSpec {
                name: l.name,
                reducer: match l.reducer {
                    RawReducer::Sum => LaneReducer::Sum,
                    RawReducer::Max => LaneReducer::Max,
                    RawReducer::Min => LaneReducer::Min,
                    RawReducer::First => LaneReducer::First,
                    RawReducer::Last => LaneReducer::Last,
                    RawReducer::Count => LaneReducer::Count,
                },
            })
            .collect(),
        shape: match table.shape {
            RawShape::Pair => Shape::Pair,
            RawShape::List => Shape::List,
        },
        refuse_duplicates: table.refuse_duplicates,
        max_past_us: table.max_past_us,
        max_future_us: table.max_future_us,
        name,
    };
    profile.validate().map_err(|e| format!("table `{}`: {e}", profile.name))?;
    Ok(profile)
}

/// The profiles a JSON text declares. The error names the table, or says the text is not the
/// declared shape.
pub(crate) fn parse_profiles(text: &str) -> Result<Profiles, String> {
    let RawTables(tables) =
        serde_json::from_str(text).map_err(|e| format!("window reduce profiles: {e}"))?;
    let profiles = tables
        .into_iter()
        .map(|(name, table)| profile_of(name, table))
        .collect::<Result<Vec<_>, _>>()?;
    Profiles::new(profiles)
}

/// The profiles of the file at `path`.
pub(crate) fn load_profiles(path: &Path) -> Result<Profiles, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("window reduce profiles: cannot read {}: {e}", path.display()))?;
    parse_profiles(&text)
}

#[cfg(test)]
#[path = "window_reduce_profile_config_tests.rs"]
mod tests;
