// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! HASHLEN, SETCARD AND LISTLEN NOW HAVE A GRPC REQUEST SHAPE.
//!
//! Each already executes over HTTP and Redis and already returns `CommandResponse::Integer`,
//! which already has a generic protobuf result-kind. The only new surface is the Command
//! oneof entry on the way in: this asserts each maps to its own proto message and decodes back
//! to the identical command, by key, distinguishing the three so a mapping that collapsed them
//! onto one shape could not pass.
#![allow(clippy::all)]
use super::*;

#[test]
fn a_cardinality_read_maps_to_its_own_proto_message_and_back() {
    let cases: Vec<(&str, Command)> = vec![
        ("HashLen", Command::HashLen { key: "h".to_string() }),
        ("SetCard", Command::SetCard { key: "s".to_string() }),
        ("ListLen", Command::ListLen { key: "l".to_string() }),
    ];
    assert_eq!(cases.len(), 3, "three commands this trial batch mapped");

    for (name, command) in cases {
        let proto = crate::shared_store::command_to_sdk_proto(&command)
            .unwrap_or_else(|| panic!("{name} must have a protobuf encoding"));
        let back = crate::sdk::sdk_command_to_types(proto)
            .unwrap_or_else(|e| panic!("{name} must decode back: {e:?}"));
        assert_eq!(back, command, "{name} round-trip");
    }

    // Each must map to a DIFFERENT proto message, or they would not be distinguishable once
    // serialized: encode all three and assert the three `Kind` discriminants differ.
    use crate::sdk::v1::command::Kind;
    let kinds: Vec<_> = [
        Command::HashLen { key: "k".to_string() },
        Command::SetCard { key: "k".to_string() },
        Command::ListLen { key: "k".to_string() },
    ]
    .iter()
    .map(|c| {
        std::mem::discriminant(
            &crate::shared_store::command_to_sdk_proto(c).unwrap().kind.unwrap(),
        )
    })
    .collect();
    assert_ne!(kinds[0], kinds[1]);
    assert_ne!(kinds[1], kinds[2]);
    assert_ne!(kinds[0], kinds[2]);
    let _ = std::any::type_name::<Kind>(); // keep the import honest if the match above changes
}
