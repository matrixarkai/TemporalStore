// SPDX-License-Identifier: Apache-2.0
//! Small public encoder for numeric members with two summed counters.
//! Keep the packed cell format and its header private to the engine.
use super::cell_set::{
    encode_key, encode_value, Cell, CellHeader, CellKey, EntityType, EntityValue, KeySpec,
    LaneReducer, LaneSpec, Member, HEADER_VERSION,
};

fn spec() -> KeySpec {
    KeySpec {
        namespace: "sum_pairs".into(),
        entity: EntityType::Text,
        dimensions: vec![],
    }
}

/// Use the same logical entity on append and rank.
pub fn key(entity: String) -> Result<String, String> {
    encode_key(
        &spec(),
        &CellKey {
            entity: EntityValue::Text(entity),
            dims: vec![],
        },
    )
}

/// Encode one member for FeatureAppendWithPolicy using MergeReduce.
pub fn value(member: u64, lanes: [(&str, i64); 2]) -> Result<Vec<u8>, String> {
    let header = CellHeader {
        version: HEADER_VERSION,
        key: spec(),
        labels: vec![],
        lanes: lanes
            .iter()
            .map(|(name, _)| LaneSpec {
                name: name.to_string(),
                reducer: LaneReducer::Sum,
            })
            .collect(),
    };
    let cell = Cell {
        member: Member::U64(member),
        labels: vec![],
        lanes: lanes.iter().map(|(_, n)| *n).collect(),
    };
    encode_value(&header, &[cell])
}
