// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

fn source(provider: &ContextModelProviderConfig, id: &str, body: &str) -> ContextExtractRequest {
    ContextExtractRequest {
        shard_id: 1,
        tenant_hash: 42,
        source_kind: ContextSourceKind::Chat,
        source_id: id.into(),
        title: "Cedar deployment".into(),
        body: body.into(),
        timestamp_ms: 1000,
        provider: provider.clone(),
    }
}

fn entity_text(summary: &ContextExtractSummaries) -> String {
    summary
        .entities
        .iter()
        .map(|entity| format!("{} {}", entity.name, entity.value))
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

#[test]
fn live_ollama_summary_keeps_durable_facts_in_entities() {
    let (model, base_url) = if let Ok(model) = std::env::var("TS_TEST_OLLAMA_CHAT_MODEL") {
        (model, std::env::var("TS_TEST_OLLAMA_BASE_URL")
            .unwrap_or_else(|_| "http://127.0.0.1:11434".into()))
    } else {
        // Exercise the real provider and wire format with a local endpoint in CI.
        use crate::http::{json_response, serve_connections, StreamAction};
        use serde_json::json;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            serve_connections(listener.incoming().take(3), |_, _| StreamAction::Declined, |request| {
                let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                assert_eq!(body["model"], "test-chat");
                assert_eq!(request.path, "/api/chat");
                let prompt = body["messages"].as_array().unwrap().last().unwrap()["content"].as_str().unwrap();
                let preference = json!({"source_index":1,"l0":"Cedar uses Rust","l1":"The user prefers Rust for Cedar services.",
                    "entities":[{"kind":"preference","name":"Cedar language","value":"Rust"}]});
                let reply = if prompt.contains("Friday") {
                    assert!(prompt.contains("prefer Rust"));
                    json!({"items":[{"source_index":0,"l0":"Cedar deployment",
                        "l1":"Cedar deploys Friday using TemporalStore.",
                        "entities":[{"kind":"decision","name":"Deployment","value":"Friday using TemporalStore"}]},preference]})
                } else if prompt.contains("Ubuntu") {
                    json!({"l0":"Repository policy","l1":"Use TemporalStore and Ubuntu with CPU and memory constraints.",
                        "entities":[{"kind":"constraint","name":"Resources","value":"TemporalStore on Ubuntu; optimize CPU and memory"}]})
                } else {
                    assert!(prompt.contains("prefer Rust"));
                    let mut single = preference;
                    single.as_object_mut().unwrap().remove("source_index");
                    single
                };
                json_response(200, &json!({"message":{"content":reply.to_string()}}))
            }).unwrap();
        });
        ("test-chat".to_string(), format!("http://{addr}"))
    };
    let provider = ContextModelProviderConfig {
        provider_name: "live-local-model".into(),
        provider_kind: ContextProviderKind::Ollama,
        base_url,
        model,
        timeout_ms: 30_000,
        max_retries: 0,
        mock_mode: false,
        ..ContextModelProviderConfig::default()
    };
    let preference = source(&provider, "preference", "I prefer Rust for Cedar services.");
    let started = std::time::Instant::now();
    let single = context_summaries_for_extract(&provider, &preference).unwrap();
    assert!(single.l0.to_lowercase().contains("rust"), "{single:?}");
    assert!(single.l1.to_lowercase().contains("rust"), "{single:?}");
    assert!(entity_text(&single).contains("rust"), "{single:?}");
    assert!(single
        .entities
        .iter()
        .any(|entity| entity.kind == "preference"));
    println!("single_summary_ms={}", started.elapsed().as_millis());

    let deployment = source(
        &provider,
        "deployment",
        "The Cedar deployment is on Friday and uses TemporalStore.",
    );
    let started = std::time::Instant::now();
    let results = context_summaries_for_extract_batch_with_limit(&provider, &[&deployment, &preference], 2);
    assert_eq!(results.len(), 2);
    let deployment_summary = results[0].as_ref().unwrap();
    let preference_summary = results[1].as_ref().unwrap();
    let facts = entity_text(deployment_summary);
    assert!(facts.contains("friday"), "{deployment_summary:?}");
    assert!(facts.contains("temporalstore"), "{deployment_summary:?}");
    assert!(
        deployment_summary.l1.to_lowercase().contains("friday"),
        "{deployment_summary:?}"
    );
    assert!(
        deployment_summary
            .l1
            .to_lowercase()
            .contains("temporalstore"),
        "{deployment_summary:?}"
    );
    assert!(!facts.contains("rust"), "{deployment_summary:?}");
    assert!(
        entity_text(preference_summary).contains("rust"),
        "{preference_summary:?}"
    );
    assert!(
        preference_summary
            .entities
            .iter()
            .any(|entity| entity.kind == "preference"),
        "{preference_summary:?}"
    );
    assert!(
        !entity_text(preference_summary).contains("friday"),
        "{preference_summary:?}"
    );
    println!("batch_summary_ms={}", started.elapsed().as_millis());

    let constraints = source(
        &provider,
        "constraints",
        "Use TemporalStore code only for memory ingestion and retrieval. Store repositories in Ubuntu local folders. Optimize CPU and memory usage for large corpora.",
    );
    let started = std::time::Instant::now();
    let summary = context_summaries_for_extract(&provider, &constraints).unwrap();
    let supported = entity_text(&summary);
    for fact in ["temporalstore", "ubuntu", "cpu", "memory"] {
        assert!(supported.contains(fact), "missing {fact}: {summary:?}");
    }
    for definition in [
        "routing abstract",
        "semantic synthesis",
        "field definitions",
    ] {
        assert!(
            !summary.l0.contains(definition) && !summary.l1.contains(definition),
            "{summary:?}"
        );
    }
    assert!(!summary.l0.trim_start().starts_with('{'), "{summary:?}");
    assert!(!summary.l1.trim_start().starts_with('{'), "{summary:?}");
    println!("constraint_summary_ms={}", started.elapsed().as_millis());
}
