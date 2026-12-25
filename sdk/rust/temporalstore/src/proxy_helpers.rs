// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use crate::{
    ControlStatePrecision, ControlStateWindow, ControlStateWindowUnit, Error, FeaturePoint, Result,
};

pub(crate) fn json_error(err: serde_json::Error) -> Error {
    Error {
        code: 0,
        message: err.to_string(),
    }
}

/// Lifts one member out of an owned response, leaving `Null` in its place.
///
/// `response.get(name).cloned()` copies the subtree out of a value that is dropped on the next
/// line. On this client every call lifts `response` out of the envelope that way, and the
/// decoders then lift a member out of THAT copy, so a payload is copied twice before anything
/// reads it. Taking leaves the member where it was and moves it out.
pub(crate) fn take_member(value: &mut serde_json::Value, name: &str) -> Option<serde_json::Value> {
    // No null filtering here: `.get(name).cloned()` yields `Some(Null)` for a member that is
    // present and null, and two call sites below depend on telling that apart from absent. The
    // sites that want null treated as absent keep their own filter.
    value.get_mut(name).map(serde_json::Value::take)
}

/// Decodes a JSON array of byte values into the string it stands for.
///
/// The value is owned, so the array is consumed rather than cloned out of it, and the bytes are
/// collected into a buffer sized from the array. `from_utf8` then takes that buffer as the
/// string's own storage, which is the ordinary case and copies nothing; the lossy path still
/// runs when the bytes are not valid UTF-8, and produces exactly what it produced before.
pub(crate) fn json_byte_array_to_string(value: serde_json::Value) -> String {
    let items = match value {
        serde_json::Value::Array(items) => items,
        _ => return String::new(),
    };
    let mut bytes = Vec::with_capacity(items.len());
    bytes.extend(
        items
            .into_iter()
            .map(|item| item.as_u64().unwrap_or_default() as u8),
    );
    match String::from_utf8(bytes) {
        Ok(text) => text,
        Err(error) => String::from_utf8_lossy(error.as_bytes()).into_owned(),
    }
}

/// Decodes the `entries` of a hash response into `(field, value)` pairs.
///
/// The response is owned, so `entries` is taken out of it rather than cloned, and each entry is
/// consumed in place: the field string is moved out instead of being copied with `to_string`,
/// and the value array is moved into the byte decoder instead of being cloned for it. The
/// pairs are the same pairs; `the_hash_entries_decode_to_what_they_did` holds that.
pub(crate) fn response_hash_entries_to_strings(
    mut response: serde_json::Value,
) -> Vec<(String, String)> {
    let entries = match take_member(&mut response, "entries") {
        Some(serde_json::Value::Array(entries)) => entries,
        _ => return Vec::new(),
    };
    let mut pairs = Vec::with_capacity(entries.len());
    for entry in entries {
        let entry = match entry {
            serde_json::Value::Array(entry) => entry,
            _ => continue,
        };
        let mut parts = entry.into_iter();
        let field = match parts.next() {
            Some(serde_json::Value::String(field)) => field,
            _ => continue,
        };
        let Some(value) = parts.next() else { continue };
        pairs.push((field, json_byte_array_to_string(value)));
    }
    pairs
}

pub(crate) fn response_feature_points(
    mut response: serde_json::Value,
) -> Result<Vec<FeaturePoint>> {
    serde_json::from_value(
        take_member(&mut response, "points").unwrap_or_else(|| serde_json::json!([])),
    )
    .map_err(json_error)
}

pub(crate) fn proxy_timestamp_ms(occur_time_seconds: u64) -> u64 {
    if occur_time_seconds > 0 {
        return occur_time_seconds.saturating_mul(1000);
    }
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}

pub(crate) fn control_state_precision_ms(precision: ControlStatePrecision) -> u64 {
    match precision {
        ControlStatePrecision::OneSecond => 1000,
        ControlStatePrecision::FiveSeconds => 5000,
        ControlStatePrecision::TenSeconds => 10000,
        ControlStatePrecision::OneMinute => 60_000,
        ControlStatePrecision::FiveMinutes => 5 * 60_000,
        ControlStatePrecision::TenMinutes => 10 * 60_000,
        ControlStatePrecision::OneHour => 60 * 60_000,
        ControlStatePrecision::OneDay => 24 * 60 * 60_000,
        ControlStatePrecision::OneMonth => 30 * 24 * 60 * 60_000,
    }
}

pub(crate) fn control_state_window_ms(window: ControlStateWindow) -> (u64, u64) {
    let end = if window.end > 0 {
        window.end as u64
    } else {
        proxy_timestamp_ms(0)
    };
    let start = if window.start >= 0 {
        window.start as u64
    } else {
        end.saturating_sub(control_state_window_unit_ms(window.unit))
    };
    (start, end)
}

pub(crate) fn control_state_window_unit_ms(unit: ControlStateWindowUnit) -> u64 {
    match unit {
        ControlStateWindowUnit::Second => 1000,
        ControlStateWindowUnit::Minute => 60_000,
        ControlStateWindowUnit::Hour => 60 * 60_000,
        ControlStateWindowUnit::Day => 24 * 60 * 60_000,
    }
}

pub(crate) fn parse_http_endpoint(endpoint: &str) -> Result<(String, u16, String)> {
    let without_scheme = endpoint.strip_prefix("http://").ok_or_else(|| Error {
        code: 0,
        message: "Rust proxy SDK currently expects an http:// endpoint".to_string(),
    })?;
    let (authority, path) = without_scheme
        .split_once('/')
        .unwrap_or((without_scheme, ""));
    let (host, port) = if let Some((host, port)) = authority.rsplit_once(':') {
        let port = port.parse::<u16>().map_err(|_| Error {
            code: 0,
            message: "invalid proxy endpoint port".to_string(),
        })?;
        (host.to_string(), port)
    } else {
        (authority.to_string(), 80)
    };
    let base_path = if path.is_empty() {
        String::new()
    } else {
        format!("/{path}")
    };
    Ok((host, port, base_path))
}

#[cfg(all(test, feature = "proxy"))]
mod response_decode_equivalence {
    use super::*;

    /// The decoders as they were written before, kept to compare against.
    mod previous {
        pub(super) fn json_byte_array_to_string(value: serde_json::Value) -> String {
            let bytes = value
                .as_array()
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .map(|item| item.as_u64().unwrap_or_default() as u8)
                .collect::<Vec<_>>();
            String::from_utf8_lossy(&bytes).into_owned()
        }

        pub(super) fn response_hash_entries_to_strings(
            response: serde_json::Value,
        ) -> Vec<(String, String)> {
            response
                .get("entries")
                .and_then(|value| value.as_array())
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .filter_map(|entry| {
                    let entry = entry.as_array()?;
                    let field = entry.first()?.as_str()?.to_string();
                    let value = super::json_byte_array_to_string(entry.get(1)?.clone());
                    Some((field, value))
                })
                .collect()
        }
    }

    /// Taking a member answers what cloning it answered.
    ///
    /// Every decode path lifts its payload through this now, so it has to agree with
    /// `.get(name).cloned()` on every shape -- including a member that is PRESENT AND NULL,
    /// which two call sites tell apart from absent. It also has to leave the source usable,
    /// since the envelope is read for its status before the payload is lifted out.
    #[test]
    fn taking_a_member_answers_what_cloning_it_answered() {
        let shapes = vec![
            serde_json::json!({"response": {"value": [104]}}),
            serde_json::json!({"response": null}),
            serde_json::json!({"other": 1}),
            serde_json::json!({}),
            serde_json::json!({"response": []}),
            serde_json::json!({"response": "text"}),
            // Not an object: both forms answer None.
            serde_json::json!([1, 2]),
            serde_json::json!(null),
            serde_json::json!(7),
        ];
        for shape in shapes {
            let cloned = shape.get("response").cloned();
            let mut taken_from = shape.clone();
            let taken = take_member(&mut taken_from, "response");
            assert_eq!(taken, cloned, "take disagreed with clone for {shape}");
        }

        // The member is left as Null rather than removed, so the rest of the envelope still
        // reads normally after the payload has been lifted out.
        let mut envelope = serde_json::json!({"status": {"ok": true}, "response": {"a": 1}});
        let payload = take_member(&mut envelope, "response").expect("the payload is there");
        assert_eq!(payload, serde_json::json!({"a": 1}));
        assert_eq!(envelope["status"]["ok"], serde_json::json!(true));
        assert!(
            envelope["response"].is_null(),
            "the member should be left null"
        );
        assert_eq!(
            take_member(&mut envelope, "response"),
            Some(serde_json::Value::Null),
            "a second take answers what a clone of the now-null member would"
        );
    }

    /// The body carries the same pairs it always carried.
    ///
    /// Asserts the PARSED body, not its bytes, and that is the whole point: `json!` rendered
    /// through a sorted map and this emits the three fixed fields first, so the byte order
    /// differs on purpose. A request body is parsed by the server on arrival -- never stored,
    /// read back, hashed or signed -- so only the pairs matter. The stored-record work in this
    /// client needed byte equality for exactly the opposite reason.
    #[test]
    fn the_service_body_carries_the_same_pairs() {
        use crate::{ProxyClient, ProxyOptions};

        let client = ProxyClient::connect(ProxyOptions::new(
            "http://127.0.0.1:1/gateway",
            "a-namespace",
            "a-table",
        ));

        // What the previous assembly produced, for the same inputs.
        fn previously(
            namespace: &str,
            table: &str,
            key: &str,
            extra: &[(&str, serde_json::Value)],
        ) -> serde_json::Value {
            let mut body = serde_json::json!({
                "namespace": namespace,
                "table_name": table,
                "key": key,
            });
            let object = body.as_object_mut().expect("object body");
            for (name, value) in extra {
                object.insert((*name).to_string(), value.clone());
            }
            body
        }

        // No extras.
        let now = serde_json::to_value(client.proxy_service_body("k", [])).expect("serialises");
        assert_eq!(now, previously("a-namespace", "a-table", "k", &[]));

        // One extra.
        let now = serde_json::to_value(
            client.proxy_service_body("k", [("field", serde_json::json!("f"))]),
        )
        .expect("serialises");
        assert_eq!(
            now,
            previously(
                "a-namespace",
                "a-table",
                "k",
                &[("field", serde_json::json!("f"))]
            )
        );

        // Several, including a nested value and one that shadows a fixed field -- the old
        // assembly let a later insert win, and a map still does.
        let extras = [
            ("ttl_s", serde_json::json!(3600u64)),
            ("value", serde_json::json!([1u8, 2, 3])),
            ("nested", serde_json::json!({"a": [1, {"b": null}]})),
        ];
        let now = serde_json::to_value(client.proxy_service_body("k", extras.clone()))
            .expect("serialises");
        assert_eq!(now, previously("a-namespace", "a-table", "k", &extras));

        // An extra that SHADOWS a fixed field. The old assembly inserted into a map, so the
        // extra replaced the fixed value; this emits both entries and the parser keeps the
        // last. Either way the pairs a server reads are the same, which is what is asserted.
        let shadowing = [("key", serde_json::json!("from-the-extra"))];
        let now =
            serde_json::to_value(client.proxy_service_body("from-the-argument", shadowing.clone()))
                .expect("serialises");
        assert_eq!(
            now,
            previously("a-namespace", "a-table", "from-the-argument", &shadowing),
            "a shadowing extra must resolve the way it always did"
        );

        // An empty key and an empty namespace still render as present fields.
        let blank = ProxyClient::connect(ProxyOptions::new("http://127.0.0.1:1", "", ""));
        let now = serde_json::to_value(blank.proxy_service_body("", [])).expect("serialises");
        assert_eq!(now, previously("", "", "", &[]));
    }

    /// A byte array decodes to the string it always decoded to.
    ///
    /// The decoder stopped cloning the array and now hands its buffer to the string, so the
    /// interesting cases are the ones where the bytes are NOT a clean UTF-8 string: the lossy
    /// path has to still replace exactly what it replaced.
    #[test]
    fn a_byte_array_decodes_to_what_it_did() {
        let cases = vec![
            serde_json::json!([]),
            serde_json::json!([104, 105]),
            serde_json::json!([0]),
            // Invalid UTF-8: a lone continuation byte, and a truncated sequence.
            serde_json::json!([0x80]),
            serde_json::json!([0xE2, 0x82]),
            // Valid multi-byte UTF-8, so the no-copy path must not corrupt it.
            serde_json::json!([0xE2, 0x9C, 0x93]),
            // Values outside a byte, and non-numbers, which both truncated to 0 before.
            serde_json::json!([300, 1000000]),
            serde_json::json!(["x", null, true]),
            // Not an array at all.
            serde_json::json!({}),
            serde_json::json!(null),
            serde_json::json!("text"),
        ];
        for case in cases {
            assert_eq!(
                json_byte_array_to_string(case.clone()),
                previous::json_byte_array_to_string(case.clone()),
                "a byte array decoded differently: {case}"
            );
        }
    }

    /// Hash entries decode to the same pairs, in the same order.
    #[test]
    fn the_hash_entries_decode_to_what_they_did() {
        let cases = vec![
            serde_json::json!({}),
            serde_json::json!({"entries": []}),
            serde_json::json!({"entries": [["a", [104, 105]]]}),
            // Order must survive.
            serde_json::json!({"entries": [["b", [50]], ["a", [49]], ["c", [51]]]}),
            // Shapes the old filter_map dropped: short entry, non-array entry, non-string field.
            serde_json::json!({"entries": [["a"]]}),
            serde_json::json!({"entries": ["not an array"]}),
            serde_json::json!({"entries": [[7, [49]]]}),
            serde_json::json!({"entries": [[null, [49]], ["ok", [50]]]}),
            // A value that is not an array decodes to the empty string, as before.
            serde_json::json!({"entries": [["a", "not an array"]]}),
            // entries present but not an array.
            serde_json::json!({"entries": {}}),
            serde_json::json!({"entries": null}),
        ];
        for case in cases {
            assert_eq!(
                response_hash_entries_to_strings(case.clone()),
                previous::response_hash_entries_to_strings(case.clone()),
                "hash entries decoded differently: {case}"
            );
        }
    }
}

#[cfg(all(test, feature = "proxy"))]
mod response_decode_cost {
    use super::*;
    use crate::alloc_count::measure;

    fn byte_array(len: usize) -> serde_json::Value {
        serde_json::json!((0..len).map(|i| (i % 251) as u8).collect::<Vec<u8>>())
    }

    fn hash_response(entries: usize, value_len: usize) -> serde_json::Value {
        serde_json::json!({
            "entries": (0..entries)
                .map(|i| serde_json::json!([format!("field{i}"), byte_array(value_len)]))
                .collect::<Vec<_>>()
        })
    }

    fn points_response(points: usize) -> serde_json::Value {
        serde_json::json!({
            "points": (0..points)
                .map(|i| serde_json::json!({"timestamp_ms": 1_700_000_000_000u64 + i as u64,
                                            "value": i as f64}))
                .collect::<Vec<_>>()
        })
    }

    /// What decoding one response costs, by step.
    ///
    /// Ignored: it prints a measurement rather than asserting one. Counters are process-wide, so
    /// nothing here starts a thread.
    #[test]
    #[ignore]
    fn what_decoding_a_response_costs() {
        println!("    {:<44} {:>8} {:>10}", "step", "allocs", "bytes");

        // Every owned value a step consumes is built OUTSIDE the measured region. Building it
        // costs more than the step does, so measuring it too hides most of the difference.
        for len in [64usize, 1024] {
            let value = byte_array(len);
            let (a, b) = measure(|| json_byte_array_to_string(value));
            println!(
                "    {:<44} {a:>8} {b:>10}",
                format!("byte array -> String, {len} B")
            );
        }

        for entries in [1usize, 8, 64] {
            let response = hash_response(entries, 64);
            let (a, b) = measure(|| response_hash_entries_to_strings(response));
            println!(
                "    {:<44} {a:>8} {b:>10}",
                format!("hash entries -> Vec, {entries} fields")
            );
        }

        for points in [1usize, 64] {
            let response = points_response(points);
            let (a, b) = measure(|| response_feature_points(response));
            println!(
                "    {:<44} {a:>8} {b:>10}",
                format!("feature points, {points}")
            );
        }

        // Assembling the body: the Value the client used to build, against what it sends now.
        {
            let extras = [
                ("field", serde_json::json!("a-field-name")),
                ("value", serde_json::json!([1u8, 2, 3, 4, 5, 6, 7, 8])),
                ("ttl_s", serde_json::json!(3600u64)),
            ];
            let (a, b) = measure(|| {
                let mut body = serde_json::json!({
                    "namespace": "a-namespace",
                    "table_name": "a-table",
                    "key": "a-key",
                });
                let object = body.as_object_mut().expect("object body");
                for (name, value) in &extras {
                    object.insert((*name).to_string(), value.clone());
                }
                serde_json::to_string(&body).expect("renders")
            });
            println!(
                "    {:<44} {a:>8} {b:>10}",
                "body as a Value, then rendered"
            );

            let client = crate::ProxyClient::connect(crate::ProxyOptions::new(
                "http://127.0.0.1:1/gateway",
                "a-namespace",
                "a-table",
            ));
            let (a, b) = measure(|| {
                serde_json::to_string(&client.proxy_service_body("a-key", extras.clone()))
                    .expect("renders")
            });
            println!("    {:<44} {a:>8} {b:>10}", "body serialised straight out");
        }

        // Preparing a request, before any payload is touched. The first two now happen ONCE at
        // connect; they are measured here because they used to happen on every request, and the
        // third is what a request still pays.
        {
            let endpoint = "http://10.0.0.7:8080/gateway";
            let key = "an-api-key-of-ordinary-length";
            let (a, b) = measure(|| parse_http_endpoint(endpoint));
            println!(
                "    {:<44} {a:>8} {b:>10}",
                "endpoint parse (now once, at connect)"
            );
            let (a, b) = measure(|| format!("Bearer {key}"));
            println!(
                "    {:<44} {a:>8} {b:>10}",
                "Authorization (now once, at connect)"
            );

            let (host, port, base) = parse_http_endpoint(endpoint).expect("parses");
            let path = "/ProxyService/HGet";
            let (a, b) = measure(|| format!("http://{host}:{port}{base}{path}"));
            println!(
                "    {:<44} {a:>8} {b:>10}",
                "request URI, as it was formatted"
            );

            let prefix = format!("http://{host}:{port}{base}");
            let (a, b) = measure(|| {
                let mut uri = String::with_capacity(prefix.len() + path.len());
                uri.push_str(&prefix);
                uri.push_str(path);
                uri
            });
            println!(
                "    {:<44} {a:>8} {b:>10}",
                "request URI, as it is built now"
            );
        }

        // The step EVERY call goes through: lift one member out of an owned response envelope.
        for fields in [1usize, 64] {
            let envelope = serde_json::json!({ "status": {"ok": true},
                                              "response": hash_response(fields, 64) });

            let by_clone = envelope.clone();
            let (a, b) = measure(|| {
                by_clone
                    .get("response")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!({}))
            });
            println!(
                "    {:<44} {a:>8} {b:>10}",
                format!("lift member by CLONE, {fields} fields")
            );

            let mut by_take = envelope.clone();
            let (a, b) = measure(|| {
                take_member(&mut by_take, "response").unwrap_or_else(|| serde_json::json!({}))
            });
            println!(
                "    {:<44} {a:>8} {b:>10}",
                format!("lift member by TAKE, {fields} fields")
            );
        }
    }
}
