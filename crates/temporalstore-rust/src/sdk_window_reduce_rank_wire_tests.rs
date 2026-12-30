// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The ranked window reducer reads travel as protobuf messages and come back field for field.
//!
//! `WindowReduceFanInRank`, `WindowReduceRank` and `WindowReduceRankBatch` sit in the `Command` oneof at fields
//! 138, 139 and 140, and their answer rides `CommandResponse` as `ranked` (one) or `rankings` (many). Each test
//! takes a value through the real wire (typed command -> protobuf bytes -> typed command) so a field that is
//! dropped, renumbered or defaulted shows up as an inequality, and a malformed message is refused rather than
//! read as something else.

use super::v1;
use crate::types;
use prost::Message;

fn rich_spec(window: types::WindowReduceWindow, score: types::WindowReduceScore) -> types::WindowReduceRankSpec {
    types::WindowReduceRankSpec {
        window,
        filters: vec![
            types::FeatureFilter { field: "region".into(), op: types::FeatureFilterOp::GreaterOrEqual, value: 3 },
            types::FeatureFilter { field: "clicks".into(), op: types::FeatureFilterOp::NotEqual, value: 0 },
        ],
        score,
        top_k: 25,
        project: vec!["region".into(), "clicks".into()],
        members: types::CellMemberFilter {
            include: Some(vec![types::CellMemberId::U64(7), types::CellMemberId::Bytes(b"abc".to_vec())]),
            exclude: vec![types::CellMemberId::U64(9)],
        },
        anchor: types::WindowReduceAnchor::Newest,
        quota: types::WindowReduceQuota {
            lanes: vec![types::WindowReduceLaneQuota { lane: "clicks".into(), count: 2 }],
            others: 3,
        },
        sample_info: true,
    }
}

fn every_window() -> Vec<types::WindowReduceWindow> {
    vec![
        types::WindowReduceWindow::Between { start_ms: 10, end_ms: 20 },
        types::WindowReduceWindow::Last { duration_ms: 3_600_000 },
        types::WindowReduceWindow::Since { start_ms: 99 },
        types::WindowReduceWindow::LastN { n: 5 },
        types::WindowReduceWindow::NewestRows { n: 12 },
    ]
}

fn every_score() -> Vec<types::WindowReduceScore> {
    vec![
        types::WindowReduceScore::Lane { lane: "clicks".into() },
        types::WindowReduceScore::Ratio { numerator: "clicks".into(), denominator: "views".into() },
        types::WindowReduceScore::Wilson { successes: "clicks".into(), trials: "views".into(), z: 1.96 },
        types::WindowReduceScore::Member,
        types::WindowReduceScore::Time,
        types::WindowReduceScore::Weighted { lanes: vec!["a".into(), "b".into()], weights: vec![0.5, 2.0] },
        types::WindowReduceScore::Decay { lane: "clicks".into(), half_life_ms: 60_000 },
        types::WindowReduceScore::Recent,
    ]
}

fn through_the_wire(command: &types::Command) -> types::Command {
    let proto = crate::shared_store::command_to_sdk_proto(command).expect("the command has a wire form");
    let bytes = proto.encode_to_vec();
    let decoded = v1::Command::decode(bytes.as_slice()).expect("the bytes decode");
    crate::sdk::sdk_command_to_types(decoded).expect("the message converts back")
}

fn field_of(command: &types::Command) -> u32 {
    match crate::shared_store::command_to_sdk_proto(command).unwrap().kind.unwrap() {
        v1::command::Kind::WindowReduceFanInRank(_) => 138,
        v1::command::Kind::WindowReduceRank(_) => 139,
        v1::command::Kind::WindowReduceRankBatch(_) => 140,
        other => panic!("not a rank command: {other:?}"),
    }
}

#[test]
fn a_rank_read_round_trips_for_every_window_and_every_score() {
    for window in every_window() {
        for score in every_score() {
            let command = types::Command::WindowReduceRank {
                key: "cells:k".into(),
                spec: rich_spec(window.clone(), score.clone()),
            };
            assert_eq!(through_the_wire(&command), command, "{window:?} / {score:?}");
        }
    }
}

#[test]
fn a_bare_spec_with_no_optional_controls_round_trips_without_gaining_any() {
    let command = types::Command::WindowReduceRank {
        key: "k".into(),
        spec: types::WindowReduceRankSpec::new(
            types::WindowReduceWindow::Last { duration_ms: 1 },
            types::WindowReduceScore::Member,
            1,
        ),
    };
    assert_eq!(through_the_wire(&command), command);
}

#[test]
fn a_fan_in_read_keeps_its_keys_in_request_order() {
    let command = types::Command::WindowReduceFanInRank {
        keys: vec!["z".into(), "a".into(), "m".into(), "a".into()],
        spec: rich_spec(types::WindowReduceWindow::LastN { n: 4 }, types::WindowReduceScore::Recent),
    };
    assert_eq!(through_the_wire(&command), command);
}

#[test]
fn a_batch_keeps_every_query_with_its_own_key_and_spec() {
    let windows = every_window();
    let scores = every_score();
    let queries: Vec<types::WindowReduceRankBatchItem> = (0..windows.len())
        .map(|i| types::WindowReduceRankBatchItem {
            key: format!("k{i}"),
            spec: rich_spec(windows[i].clone(), scores[i].clone()),
        })
        .collect();
    let command = types::Command::WindowReduceRankBatch { queries };
    assert_eq!(through_the_wire(&command), command);
    let empty = types::Command::WindowReduceRankBatch { queries: Vec::new() };
    assert_eq!(through_the_wire(&empty), empty);
}

#[test]
fn the_three_commands_sit_at_their_numbers() {
    let spec = types::WindowReduceRankSpec::new(types::WindowReduceWindow::LastN { n: 1 }, types::WindowReduceScore::Time, 1);
    assert_eq!(field_of(&types::Command::WindowReduceFanInRank { keys: vec!["k".into()], spec: spec.clone() }), 138);
    assert_eq!(field_of(&types::Command::WindowReduceRank { key: "k".into(), spec: spec.clone() }), 139);
    assert_eq!(field_of(&types::Command::WindowReduceRankBatch { queries: Vec::new() }), 140);
}

#[test]
fn a_rank_message_with_no_window_or_score_kind_is_refused_not_defaulted() {
    let no_window = v1::Command {
        kind: Some(v1::command::Kind::WindowReduceRank(v1::WindowReduceRank {
            key: "k".into(),
            spec: Some(v1::WindowReduceRankSpec::default()),
        })),
    };
    assert!(crate::sdk::sdk_command_to_types(no_window).is_err(), "a spec with no window must be refused");

    let no_spec =
        v1::Command { kind: Some(v1::command::Kind::WindowReduceRank(v1::WindowReduceRank { key: "k".into(), spec: None })) };
    assert!(crate::sdk::sdk_command_to_types(no_spec).is_err(), "a rank with no spec must be refused");
}

#[test]
fn the_rollup_cap_still_refuses_the_two_scores_only_a_ranked_read_has() {
    for score in [
        v1::WindowReduceRollupScore { kind: Some(v1::window_reduce_rollup_score::Kind::Recent(true)) },
        v1::WindowReduceRollupScore {
            kind: Some(v1::window_reduce_rollup_score::Kind::Decay(v1::WindowReduceRankDecay {
                lane: "l".into(),
                half_life_ms: 1,
            })),
        },
    ] {
        assert!(crate::sdk::window_reduce_rollup_score_from_proto(Some(score)).is_err());
    }
}

fn answer() -> types::RankedCells {
    types::RankedCells {
        label_columns: vec!["region".into()],
        lane_columns: vec!["clicks".into(), "views".into()],
        samples: 3,
        window_first_ms: 100,
        window_last_ms: 300,
        matched_first_ms: 150,
        matched_last_ms: 300,
        keys: 2,
        unscored: 4,
        rows: vec![
            types::RankedCellRow {
                member: types::CellMemberId::U64(7),
                score: 0.875,
                last_ms: 300,
                labels: vec![3],
                lanes: vec![-5, 40],
            },
            types::RankedCellRow {
                member: types::CellMemberId::Bytes(vec![0, 255, 1]),
                score: 0.0,
                last_ms: 150,
                labels: vec![0],
                lanes: vec![0, 0],
            },
        ],
        refused: String::new(),
        sample_info: vec![
            types::WindowReduceSampleInfo { timestamp_ms: 100, cells: 2 },
            types::WindowReduceSampleInfo { timestamp_ms: 300, cells: 9 },
        ],
    }
}

#[test]
fn a_ranked_answer_comes_back_field_for_field() {
    for ranked in [answer(), types::RankedCells::default(), types::RankedCells { refused: "unknown lane".into(), ..Default::default() }]
    {
        let bytes = crate::sdk::ranked_cells_to_proto(&ranked).encode_to_vec();
        let back = crate::sdk::ranked_cells_from_proto(v1::RankedCells::decode(bytes.as_slice()).unwrap()).unwrap();
        assert_eq!(back, ranked);
    }
}

#[test]
fn the_two_answers_ride_their_own_result_kinds() {
    let one = crate::sdk::types_command_response_to_sdk(types::CommandResponse::WindowReduceRanking { ranked: answer() });
    assert_eq!(one.result_kind, v1::CommandResultKind::WindowReduceRanking as i32);
    assert_eq!(one.ranked, Some(crate::sdk::ranked_cells_to_proto(&answer())));
    assert!(one.rankings.is_empty());

    let many = crate::sdk::types_command_response_to_sdk(types::CommandResponse::WindowReduceRankings {
        rankings: vec![answer(), types::RankedCells::default()],
    });
    assert_eq!(many.result_kind, v1::CommandResultKind::WindowReduceRankings as i32);
    assert_eq!(many.rankings.len(), 2);
    assert!(many.ranked.is_none());
}

#[test]
fn the_new_numbers_do_not_collide_with_the_numbers_already_in_the_proto() {
    // A field number declared twice in one message would not compile, so this guards the other direction: the
    // numbers must be the ones the other threads were told, not a neighbour's.
    let proto = include_str!("../../../proto/temporalstore/v1/temporalstore.proto");
    for needle in [
        "WindowReduceFanInRank window_reduce_fan_in_rank = 138;",
        "WindowReduceRank window_reduce_rank = 139;",
        "WindowReduceRankBatch window_reduce_rank_batch = 140;",
        "RankedCells ranked = 24;",
        "repeated RankedCells rankings = 25;",
    ] {
        assert_eq!(proto.matches(needle).count(), 1, "{needle}");
    }
}
