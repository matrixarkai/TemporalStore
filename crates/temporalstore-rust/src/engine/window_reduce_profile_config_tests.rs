// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::engine::window_reduce_protocol::wire::WindowReduceStatusCode;

const PAIR: &str = r#"{
  "user_actions": {
    "entity": "u64",
    "dimensions": [
      {"name": "channel", "type": "u16", "required": true},
      {"name": "kind", "type": "u32"}
    ],
    "channel": "channel",
    "kind": "kind",
    "labels": ["slot"],
    "label_rule": {"from_member": {"shift": 54, "bits": 10}},
    "lanes": [
      {"name": "shown", "reducer": "sum"},
      {"name": "clicked", "reducer": "max"}
    ],
    "shape": "pair",
    "refuse_duplicates": true,
    "max_past_us": 157680000000000,
    "max_future_us": 172800000000
  }
}"#;

fn hand_built_pair() -> TableProfile {
    TableProfile {
        name: "user_actions".to_string(),
        entity: EntityType::U64,
        dimensions: vec![
            DimSpec { name: "channel".to_string(), ty: DimType::U16, required: true },
            DimSpec { name: "kind".to_string(), ty: DimType::U32, required: false },
        ],
        channel: Some(0),
        kind: Some(1),
        labels: vec!["slot".to_string()],
        label_rule: LabelRule::FromMember { shift: 54, bits: 10 },
        lanes: vec![
            LaneSpec { name: "shown".to_string(), reducer: LaneReducer::Sum },
            LaneSpec { name: "clicked".to_string(), reducer: LaneReducer::Max },
        ],
        shape: Shape::Pair,
        refuse_duplicates: true,
        max_past_us: 157_680_000_000_000,
        max_future_us: 172_800_000_000,
    }
}

/// A one-table file with `body` as the table.
fn one(body: &str) -> String {
    format!(r#"{{"t": {body}}}"#)
}

const LIST_OK: &str = r#"{"entity":"text","lanes":[{"name":"a","reducer":"first"},{"name":"b","reducer":"last"},{"name":"c","reducer":"count"},{"name":"d","reducer":"min"}],"shape":"list","max_past_us":1000,"max_future_us":2000}"#;

fn refused(text: &str) -> String {
    parse_profiles(text).expect_err("the loader accepted what it must refuse")
}

#[test]
fn a_file_loads_to_the_profile_written_by_hand() {
    let profiles = parse_profiles(PAIR).unwrap();
    assert_eq!(profiles.lookup(b"user_actions").unwrap(), &hand_built_pair());
}

#[test]
fn a_list_table_with_every_reducer_and_a_text_entity_loads_with_the_defaults_it_names() {
    let profiles = parse_profiles(&one(LIST_OK).replace("\"t\"", "\"events\"")).unwrap();
    let p = profiles.lookup(b"events").unwrap();
    assert_eq!(p.entity, EntityType::Text);
    assert_eq!(p.shape, Shape::List);
    assert_eq!(p.label_rule, LabelRule::FromRequest);
    assert!(p.dimensions.is_empty() && p.channel.is_none() && p.kind.is_none());
    assert!(!p.refuse_duplicates);
    let reducers: Vec<_> = p.lanes.iter().map(|l| l.reducer).collect();
    assert_eq!(
        reducers,
        vec![LaneReducer::First, LaneReducer::Last, LaneReducer::Count, LaneReducer::Min]
    );
}

#[test]
fn two_tables_load_and_each_is_found_by_its_own_name() {
    let text = format!(r#"{{"a": {LIST_OK}, "b": {LIST_OK}}}"#);
    let profiles = parse_profiles(&text).unwrap();
    assert_eq!(profiles.lookup(b"a").unwrap().name, "a");
    assert_eq!(profiles.lookup(b"b").unwrap().name, "b");
}

#[test]
fn a_file_with_no_table_is_valid_and_every_name_is_unknown() {
    let profiles = parse_profiles("{}").unwrap();
    let refusal = profiles.lookup(b"anything").unwrap_err();
    assert_eq!(refusal.code, WindowReduceStatusCode::NoData);
}

#[test]
fn a_table_declared_twice_is_refused_and_named() {
    let text = format!(r#"{{"a": {LIST_OK}, "a": {LIST_OK}}}"#);
    let err = refused(&text);
    assert!(err.contains("table `a` is declared twice"), "{err}");
}

#[test]
fn an_unknown_field_is_refused_at_every_level() {
    // The table, a lane, a dimension and the label rule each refuse a name they do not declare.
    let table = one(&LIST_OK.replace("\"shape\"", "\"shapes\""));
    assert!(refused(&table).contains("shapes"), "table level");
    let lane = one(&LIST_OK.replace("\"reducer\":\"first\"", "\"reducer\":\"first\",\"weight\":2"));
    assert!(refused(&lane).contains("weight"), "lane level");
    let dim = PAIR.replace("\"required\": true", "\"required\": true, \"default\": 1");
    assert!(refused(&dim).contains("default"), "dimension level");
    let rule = PAIR.replace("\"bits\": 10", "\"bits\": 10, \"mask\": 1");
    assert!(refused(&rule).contains("mask"), "label rule level");
}

#[test]
fn a_second_spelling_of_a_field_is_not_accepted() {
    // "channel_dimension" and "lane" are not aliases of "channel" and "lanes".
    let alias = PAIR.replace("\"channel\": \"channel\"", "\"channel_dimension\": \"channel\"");
    assert!(refused(&alias).contains("channel_dimension"));
    let missing = one(&LIST_OK.replace("\"lanes\"", "\"lane\""));
    let err = refused(&missing);
    assert!(err.contains("lane"), "{err}");
}

#[test]
fn a_value_that_names_no_known_kind_is_refused() {
    let reducer = one(&LIST_OK.replace("\"first\"", "\"avg\""));
    assert!(refused(&reducer).contains("avg"));
    let entity = one(&LIST_OK.replace("\"text\"", "\"uuid\""));
    assert!(refused(&entity).contains("uuid"));
    let shape = one(&LIST_OK.replace("\"list\"", "\"triple\""));
    assert!(refused(&shape).contains("triple"));
    let dim = PAIR.replace("\"u32\"", "\"i8\"");
    assert!(refused(&dim).contains("i8"));
}

#[test]
fn the_fields_that_change_what_is_stored_cannot_be_left_out() {
    for field in ["entity", "lanes", "shape", "max_past_us", "max_future_us"] {
        let value: serde_json::Value = serde_json::from_str(LIST_OK).unwrap();
        let mut table = value.as_object().unwrap().clone();
        table.remove(field).unwrap();
        let text = serde_json::json!({ "t": table }).to_string();
        let err = refused(&text);
        assert!(err.contains(field), "{field}: {err}");
    }
}

#[test]
fn a_pair_table_must_have_exactly_two_lanes_and_the_error_names_the_table() {
    let three = PAIR.replace(
        "{\"name\": \"clicked\", \"reducer\": \"max\"}",
        "{\"name\": \"clicked\", \"reducer\": \"max\"}, {\"name\": \"x\", \"reducer\": \"sum\"}",
    );
    let err = refused(&three);
    assert!(err.starts_with("table `user_actions`:"), "{err}");
    assert!(err.contains("exactly two lanes"), "{err}");
}

#[test]
fn a_channel_or_kind_that_names_no_dimension_is_refused() {
    let err = refused(&PAIR.replace("\"kind\": \"kind\"", "\"kind\": \"nothing\""));
    assert!(err.contains("kind names dimension `nothing`"), "{err}");
    let err = refused(&PAIR.replace("\"channel\": \"channel\"", "\"channel\": \"nothing\""));
    assert!(err.contains("channel names dimension `nothing`"), "{err}");
}

#[test]
fn channel_and_kind_cannot_share_a_dimension() {
    let err = refused(&PAIR.replace("\"kind\": \"kind\"", "\"kind\": \"channel\""));
    assert!(err.contains("cannot fill the same dimension"), "{err}");
}

#[test]
fn a_required_dimension_that_nothing_on_the_wire_fills_is_refused() {
    let err = refused(&PAIR.replace("\"kind\": \"kind\",", "").replace("{\"name\": \"kind\", \"type\": \"u32\"}", "{\"name\": \"kind\", \"type\": \"u32\", \"required\": true}"));
    assert!(err.contains("`kind` is required but nothing on the wire fills it"), "{err}");
}

#[test]
fn a_text_dimension_cannot_carry_the_channel() {
    let err = refused(&PAIR.replace("{\"name\": \"channel\", \"type\": \"u16\"", "{\"name\": \"channel\", \"type\": \"text\""));
    assert!(err.contains("cannot be text"), "{err}");
}

#[test]
fn a_timestamp_range_that_is_not_positive_on_both_sides_is_refused() {
    let err = refused(&one(&LIST_OK.replace("\"max_past_us\":1000", "\"max_past_us\":0")));
    assert!(err.contains("positive on both sides"), "{err}");
    let err = refused(&one(&LIST_OK.replace("\"max_future_us\":2000", "\"max_future_us\":-5")));
    assert!(err.contains("positive on both sides"), "{err}");
}

#[test]
fn text_that_is_not_an_object_of_tables_is_refused() {
    for text in ["", "[]", "42", "{\"t\": 3}", "{\"t\": {}"] {
        let err = refused(text);
        assert!(err.starts_with("window reduce profiles:"), "{text}: {err}");
    }
}

#[test]
fn a_file_is_read_from_its_path_and_a_missing_one_names_the_path() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("profiles.json");
    std::fs::write(&path, PAIR).unwrap();
    let profiles = load_profiles(&path).unwrap();
    assert_eq!(profiles.lookup(b"user_actions").unwrap(), &hand_built_pair());
    let missing = dir.path().join("absent.json");
    let err = load_profiles(&missing).expect_err("a missing file loaded");
    assert!(err.contains("absent.json"), "{err}");
}

#[test]
fn a_loaded_profile_writes_the_key_its_fields_name() {
    // The loaded profile, not a hand-built one, drives the translator: the stored key it names for
    // entity 7, channel 3, kind 9 is the one the hand-built profile names.
    use crate::engine::window_reduce_protocol::{translate_add, wire};
    let request = wire::WindowReduceAddRequest {
        table: b"user_actions".to_vec(),
        observations: vec![wire::Observation {
            entity: 7,
            timestamp_us: 1_700_000_000_000_000,
            kind: 9,
            channel: 3,
            entries: vec![wire::CellEntry {
                member: 11,
                shape: wire::CellShape::Pair as i32,
                pair: Some(wire::PairLanes { first: 1, second: 2, timestamp_us: 0 }),
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let now = 1_700_000_000_000_000;
    let from_file = parse_profiles(PAIR).unwrap();
    let loaded = translate_add(from_file.lookup(b"user_actions").unwrap(), &request, now).unwrap();
    let by_hand = translate_add(&hand_built_pair(), &request, now).unwrap();
    assert_eq!(loaded, by_hand);
    assert_eq!(loaded.len(), 1);
}
