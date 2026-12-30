// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Encode the Raft scale fixture with the same cell codec as production.
use super::cell_set::*;

pub fn key(id: u64) -> String {
    encode_key(
        &key_spec(),
        &CellKey {
            entity: EntityValue::U64(id),
            dims: vec![Some(DimValue::U16(3)), Some(DimValue::U16(2))],
        },
    )
    .unwrap()
}

pub fn value(id: u64, clicks: i64) -> Vec<u8> {
    encode_value(&header(), &[cell(id, 100, clicks)]).unwrap()
}

fn key_spec() -> KeySpec {
    KeySpec {
        namespace: "shown".to_string(),
        entity: EntityType::U64,
        dimensions: vec![
            DimSpec {
                name: "channel".to_string(),
                ty: DimType::U16,
                required: true,
            },
            DimSpec {
                name: "kind".to_string(),
                ty: DimType::U16,
                required: true,
            },
        ],
    }
}

/// The header every write of this key family carries: one label and two lanes, each lane summed
/// when two writes meet on a member.
fn header() -> CellHeader {
    CellHeader {
        version: HEADER_VERSION,
        key: key_spec(),
        labels: vec!["slot".to_string()],
        lanes: vec![
            LaneSpec {
                name: "impressions".to_string(),
                reducer: LaneReducer::Sum,
            },
            LaneSpec {
                name: "clicks".to_string(),
                reducer: LaneReducer::Sum,
            },
        ],
    }
}

/// A cell: the member (an item id), its label (the placement, here `member % 7`) and its lanes.
fn cell(member: u64, impressions: i64, clicks: i64) -> Cell {
    Cell {
        member: Member::U64(member),
        labels: vec![member % 7],
        lanes: vec![impressions, clicks],
    }
}
