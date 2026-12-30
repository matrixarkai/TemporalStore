// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Test part 3, split from tests.rs.
#![allow(clippy::all)]
use super::*;
use super::helpers::*;

#[test]
fn table_write_refreshes_due_topology_before_network() {
    let data_addr = free_local_addr();
    let observed_shard = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    std::thread::spawn({
        let data_addr = data_addr.clone();
        let observed_shard = std::sync::Arc::clone(&observed_shard);
        move || {
            serve(&data_addr, move |request| {
                match (request.method.as_str(), request.path.as_str()) {
                    ("POST", "/execute") => {
                        let req = parse_json::<ExecuteRequest>(&request.body).unwrap();
                        observed_shard.store(req.shard_id, std::sync::atomic::Ordering::Relaxed);
                        json_response(
                            200,
                            &ExecuteResponse {
                                status: Status::ok(),
                                response: CommandResponse::Empty,
                            },
                        )
                    }
                    _ => json_response(404, &Status::error("not_found", "not found")),
                }
            })
            .unwrap();
        }
    });
    wait_for_http(&data_addr);

    let meta_addr = free_local_addr();
    let first_shard = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(10));
    std::thread::spawn({
        let meta_addr = meta_addr.clone();
        let data_addr = data_addr.clone();
        let first_shard = std::sync::Arc::clone(&first_shard);
        move || {
            serve(&meta_addr, move |request| {
                match (request.method.as_str(), request.path.as_str()) {
                    ("POST", "/tables/topology") => {
                        let first_shard_id = first_shard.load(std::sync::atomic::Ordering::Relaxed);
                        json_response(
                            200,
                            &TableTopologyResponse {
                                status: Status::ok(),
                                table: Some(crate::meta::TableMetaInfo {
                                    table_id: 1,
                                    namespace: "ns".to_string(),
                                    table_name: "tbl".to_string(),
                                    state: crate::meta::MetaEntityState::Normal,
                                    topology_version: first_shard_id,
                                    first_shard_id,
                                    shard_count: 1,
                                    replica_count: 1,
                                    partition_version: 0,
                                    serving_options: crate::meta::TableServingOptions::default(),
                                }),
                                shards: vec![crate::meta::TableShard {
                                    raft_route: None,
                                    load_version: 0,
                                    shard_id: first_shard_id,
                                    start_bucket: 0,
                                    end_bucket: u64::MAX,
                                    primary: Some(data_addr.clone()),
                                    replicas: vec![data_addr.clone()],
                                    primary_endpoint: None,
                                    replica_endpoints: Vec::new(),
                                }],
                                unchanged: false,
                            },
                        )
                    }
                    _ => json_response(404, &Status::error("not_found", "not found")),
                }
            })
            .unwrap();
        }
    });
    wait_for_http(&meta_addr);

    let client = TemporalStoreClient::with_options(ClientOptions {
        meta_addr: Some(meta_addr),
        meta_sync_interval_ms: 1,
        ..ClientOptions::default()
    });
    let table = client.open_table_from_meta("ns", "tbl").unwrap();
    assert_eq!(table.options().first_shard_id, 10);
    first_shard.store(20, std::sync::atomic::Ordering::Relaxed);
    std::thread::sleep(Duration::from_millis(5));

    table.set("stale-write", b"value".to_vec()).unwrap();
    assert_eq!(
        observed_shard.load(std::sync::atomic::Ordering::Relaxed),
        20
    );
    assert_eq!(table.options().first_shard_id, 20);
}

#[test]
fn client_drop_percent_sampler_is_deterministic_and_bounded() {
    assert!(!key_is_dropped_by_percent("k", 0));
    assert!(key_is_dropped_by_percent("k", 100));
    assert_eq!(
        key_is_dropped_by_percent("stable-key", 17),
        key_is_dropped_by_percent("stable-key", 17)
    );
    assert_eq!(
        key_is_dropped_by_percent("k", 255),
        key_is_dropped_by_percent("k", 100)
    );
}

#[test]
fn client_retries_retryable_read_status_before_returning() {
    let proxy_addr = free_local_addr();
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let attempts_for_server = attempts.clone();
    let proxy_addr_for_listener = proxy_addr.clone();
    std::thread::spawn(move || {
        serve(&proxy_addr_for_listener, move |request| {
            match (request.method.as_str(), request.path.as_str()) {
                ("POST", "/execute") => {
                    let attempt =
                        attempts_for_server.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if attempt == 0 {
                        json_response(
                            200,
                            &ExecuteResponse {
                                status: Status::error("retry_later", "loading"),
                                response: CommandResponse::Empty,
                            },
                        )
                    } else {
                        json_response(
                            200,
                            &ExecuteResponse {
                                status: Status::ok(),
                                response: CommandResponse::Bytes {
                                    value: Some(b"ok".to_vec()),
                                },
                            },
                        )
                    }
                }
                _ => json_response(404, &Status::error("not_found", "not found")),
            }
        })
        .unwrap();
    });
    wait_for_http(&proxy_addr);

    let client = TemporalStoreClient::with_options(ClientOptions {
        proxy_addr: proxy_addr.clone(),
        ..ClientOptions::default()
    });
    let table = client.open_table(
        "ns",
        "tbl",
        TableOptions {
            retry_backoff_ms: 0,
            ..TableOptions::default()
        },
    );

    assert_eq!(table.get("retry-key").unwrap(), Some(b"ok".to_vec()));
    assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[test]
fn client_does_not_retry_write_status_without_write_retry_budget() {
    let proxy_addr = free_local_addr();
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let attempts_for_server = attempts.clone();
    let proxy_addr_for_listener = proxy_addr.clone();
    std::thread::spawn(move || {
        serve(&proxy_addr_for_listener, move |request| {
            match (request.method.as_str(), request.path.as_str()) {
                ("POST", "/execute") => {
                    attempts_for_server.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    json_response(
                        200,
                        &ExecuteResponse {
                            status: Status::error("retry_later", "write loading"),
                            response: CommandResponse::Empty,
                        },
                    )
                }
                _ => json_response(404, &Status::error("not_found", "not found")),
            }
        })
        .unwrap();
    });
    wait_for_http(&proxy_addr);

    let client = TemporalStoreClient::with_options(ClientOptions {
        proxy_addr: proxy_addr.clone(),
        ..ClientOptions::default()
    });
    let table = client.open_table("ns", "tbl", TableOptions::default());

    let err = table.set("retry-write", b"v".to_vec()).unwrap_err();
    assert!(err.to_string().contains("write loading"));
    assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn a_write_refused_while_its_shard_is_loading_is_worth_asking_again() {
    // The data node refuses a foreground write while its shard is loading, reloading or
    // unloading and answers lifecycle_write_blocked. Each of those states ends on its own --
    // the shard finishes and serves -- and the write is refused BEFORE it executes, so asking
    // again cannot duplicate anything. The client treated it as fatal, so a rebalance, a
    // restart or a dump/load cycle surfaced to the caller as failed writes, while the sibling
    // conditions it already retries (partition_loading, shard_not_loaded) say the same thing.
    let blocked = classify_retry_decision(
        &Status::error("lifecycle_write_blocked", "shard 1 is reloading for dump"),
        true,
        0,
        2,
        false,
    );
    assert!(
        blocked.retryable,
        "a shard that is loading will finish loading"
    );
    assert!(
        blocked.would_retry,
        "with retry budget in hand the client should ask again"
    );
    assert!(
        !blocked.topology_retry,
        "the shard has not moved, so re-resolving the route would name the same node"
    );

    // Budget still governs it. The budget-free retry is only for rejections that prove the
    // write never reached the shard, and this one is not routed through that path.
    let no_budget = classify_retry_decision(
        &Status::error("lifecycle_write_blocked", "shard 1 is reloading for dump"),
        true,
        0,
        1,
        false,
    );
    assert!(
        !no_budget.would_retry,
        "a write with no budget left must not repeat itself"
    );
}

#[test]
fn client_retry_classifier_separates_safe_topology_retry_from_unsafe_write_retry() {
    let unsafe_write_retry = classify_retry_decision(
        &Status::error("retry_later", "possibly applied"),
        true,
        0,
        1,
        false,
    );
    assert!(unsafe_write_retry.retryable);
    assert!(!unsafe_write_retry.topology_retry);
    assert!(!unsafe_write_retry.safe_budget_free_write_retry);
    assert!(
        !unsafe_write_retry.would_retry,
        "write retry without budget must not duplicate a possibly applied write"
    );

    let safe_topology_retry = classify_retry_decision(
        &Status::error("meta_changed", "not applied on stale route"),
        true,
        0,
        1,
        false,
    );
    assert!(safe_topology_retry.retryable);
    assert!(safe_topology_retry.topology_retry);
    assert!(safe_topology_retry.safe_budget_free_write_retry);
    assert!(
        safe_topology_retry.would_retry,
        "stale topology rejection may refresh and retry once even with no write retry budget"
    );

    let duplicate_topology_retry = classify_retry_decision(
        &Status::error("meta_changed", "still stale"),
        true,
        1,
        1,
        true,
    );
    assert!(!duplicate_topology_retry.safe_budget_free_write_retry);
    assert!(
        !duplicate_topology_retry.would_retry,
        "budget-free topology retry is intentionally single-shot"
    );
}

#[test]
fn client_background_meta_sync_updates_existing_table_handle() {
    let meta_addr = free_local_addr();
    let first_shard = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(10));
    std::thread::spawn({
        let first_shard = std::sync::Arc::clone(&first_shard);
        let meta_addr = meta_addr.clone();
        move || {
            serve(&meta_addr, move |request| {
                match (request.method.as_str(), request.path.as_str()) {
                    ("POST", "/tables/topology") => {
                        let first_shard_id = first_shard.load(std::sync::atomic::Ordering::Relaxed);
                        json_response(
                            200,
                            &TableTopologyResponse {
                                status: Status::ok(),
                                table: Some(crate::meta::TableMetaInfo {
                                    table_id: 1,
                                    namespace: "ns".to_string(),
                                    table_name: "tbl".to_string(),
                                    state: crate::meta::MetaEntityState::Normal,
                                    topology_version: first_shard_id,
                                    first_shard_id,
                                    shard_count: 2,
                                    replica_count: 1,
                                    partition_version: 0,
                                    serving_options: crate::meta::TableServingOptions::default(),
                                }),
                                shards: Vec::new(),
                                unchanged: false,
                            },
                        )
                    }
                    _ => json_response(404, &Status::error("not_found", "not found")),
                }
            })
            .unwrap();
        }
    });
    wait_for_http(&meta_addr);

    let client = TemporalStoreClient::with_options(ClientOptions {
        meta_addr: Some(meta_addr),
        meta_sync_interval_ms: 10,
        topo_error_retry_interval_ms: 5,
        ..ClientOptions::default()
    });
    let table = client.open_table_from_meta("ns", "tbl").unwrap();
    assert!((10..12).contains(&table.shard_id_for_key("k")));
    first_shard.store(20, std::sync::atomic::Ordering::Relaxed);
    let syncer = client.start_meta_sync_loop_handle(ClientMetaSyncLoopOptions {
        tick_ms: 5,
        max_tables_per_tick: 1,
    });

    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        let shard = table.shard_id_for_key("k");
        if (20..22).contains(&shard) {
            assert!(client.stats().meta_sync_total >= 2);
            syncer.stop_and_join().unwrap();
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    syncer.stop_and_join().unwrap();
    panic!("client meta sync loop did not refresh table options");
}

#[test]
fn table_routes_keys_to_shards_and_pipeline_splits_batches() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    engine.load_shard(2);
    let server_addr = free_local_addr();
    let meta_addr = free_local_addr();
    let engine_for_server = engine.clone();
    let server_addr_for_thread = server_addr.clone();
    std::thread::spawn(move || {
        serve(&server_addr_for_thread, move |request| {
            match (request.method.as_str(), request.path.as_str()) {
                ("POST", "/execute") => {
                    let req = parse_json::<ExecuteRequest>(&request.body).unwrap();
                    json_response(200, &engine_for_server.execute(req))
                }
                ("POST", "/batch_execute") => {
                    let req = parse_json::<BatchExecuteRequest>(&request.body).unwrap();
                    json_response(200, &engine_for_server.batch_execute(req))
                }
                _ => json_response(404, &Status::error("not_found", "not found")),
            }
        })
        .unwrap();
    });
    let server_addr_for_meta = server_addr.clone();
    let meta_addr_for_thread = meta_addr.clone();
    std::thread::spawn(move || {
        serve(&meta_addr_for_thread, move |request| {
            match (request.method.as_str(), request.path.as_str()) {
                ("GET", "/shards/1") | ("GET", "/shards/2") => {
                    let shard_id = request.path.trim_start_matches("/shards/").parse().unwrap();
                    json_response(
                        200,
                        &GetShardResponse {
                            status: Status::ok(),
                            location: Some(ShardLocation {
                                registered_at_ms: 0,
                                preferred_location: String::new(),
                                state: crate::meta::MetaEntityState::Normal,
                                shard_id,
                                server_addr: server_addr_for_meta.clone(),
                                latest_snapshot: None,
                            }),
                        },
                    )
                }
                _ => json_response(404, &Status::error("not_found", "not found")),
            }
        })
        .unwrap();
    });
    wait_for_http(&server_addr);
    wait_for_http(&meta_addr);

    let client = TemporalStoreClient::with_options(ClientOptions {
        proxy_addr: "127.0.0.1:1".to_string(),
        meta_addr: Some(meta_addr),
        route_cache_ttl_ms: 60_000,
        ..ClientOptions::default()
    });
    let table = client.open_table(
        "ns",
        "tbl",
        TableOptions {
            first_shard_id: 1,
            shard_count: 2,
            ..TableOptions::default()
        },
    );
    let key_one = key_for_shard(&table, 1);
    let key_two = key_for_shard(&table, 2);

    table.set(&key_one, b"one".to_vec()).unwrap();
    table.set(&key_two, b"two".to_vec()).unwrap();
    assert_eq!(table.get(&key_one).unwrap(), Some(b"one".to_vec()));
    assert_eq!(table.get(&key_two).unwrap(), Some(b"two".to_vec()));

    table
        .hmset(
            &key_one,
            vec![
                ("a".to_string(), b"1".to_vec()),
                ("b".to_string(), b"2".to_vec()),
            ],
        )
        .unwrap();
    assert_eq!(table.hlen(&key_one).unwrap(), 2);
    assert_eq!(
        table
            .hmget(&key_one, vec!["a".to_string(), "z".to_string()])
            .unwrap(),
        vec![Some(b"1".to_vec()), None]
    );

    let mut pipeline = table.pipeline();
    pipeline.set(&key_one, b"one-batch".to_vec());
    pipeline.set(&key_two, b"two-batch".to_vec());
    pipeline.get(&key_one);
    pipeline.get(&key_two);
    let response = pipeline.sync().unwrap();
    assert_eq!(response.responses.len(), 4);
    assert_eq!(
        response.responses[2].response,
        CommandResponse::Bytes {
            value: Some(b"one-batch".to_vec())
        }
    );
    assert_eq!(
        response.responses[3].response,
        CommandResponse::Bytes {
            value: Some(b"two-batch".to_vec())
        }
    );

    // A pipeline is not limited to the operations with a named method on it. `sync` hands the
    // queue to `batch_execute`, which takes the whole command surface, so a set command -- which
    // has no named pipeline method -- goes through `push` and comes back answered.
    let mut any = table.pipeline();
    assert!(any.is_empty());
    any.push(Command::SetAdd {
        key: key_one.clone(),
        member: b"m1".to_vec(),
    });
    any.push(Command::SetAdd {
        key: key_one.clone(),
        member: b"m2".to_vec(),
    });
    any.push(Command::SetMembers {
        key: key_one.clone(),
    });
    assert_eq!(any.len(), 3);
    let mixed = any.sync().unwrap();
    assert!(mixed.status.ok, "{mixed:?}");
    assert_eq!(mixed.responses.len(), 3);
    match &mixed.responses[2].response {
        CommandResponse::Members { members } => {
            let mut seen: Vec<Vec<u8>> = members.clone();
            seen.sort();
            assert_eq!(seen, vec![b"m1".to_vec(), b"m2".to_vec()]);
        }
        other => panic!("expected the set members back, got {other:?}"),
    }
    assert!(any.is_empty(), "sync drains the queue");

    let stats = client.stats();
    assert!(stats.route_cache_hits > 0);
    assert!(stats.route_refreshes >= 2);
    assert_eq!(client.route_cache_size(), 2);
    client.close_table(&table).unwrap();
    assert_eq!(client.route_cache_size(), 0);
    assert!(client
        .cached_table("ns".to_string(), "tbl".to_string())
        .is_none());
}

// shared-corpus: control_client_pipeline_batch_partial_timeout_contract
#[test]
fn pipeline_batches_partial_failures_and_timeout_budget_contract() {
    let proxy_addr = free_local_addr();
    let batch_requests = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let batch_requests_for_server = std::sync::Arc::clone(&batch_requests);
    let proxy_addr_for_listener = proxy_addr.clone();
    std::thread::spawn(move || {
        serve(&proxy_addr_for_listener, move |request| {
            match (request.method.as_str(), request.path.as_str()) {
                ("POST", "/batch_execute") => {
                    batch_requests_for_server.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let req = parse_json::<BatchExecuteRequest>(&request.body).unwrap();
                    assert_eq!(req.commands.len(), 3);
                    json_response(
                        200,
                        &BatchExecuteResponse {
                            status: Status::ok(),
                            responses: vec![
                                ExecuteResponse {
                                    status: Status::ok(),
                                    response: CommandResponse::Empty,
                                },
                                ExecuteResponse {
                                    status: Status::error("partial_failure", "field rejected"),
                                    response: CommandResponse::Empty,
                                },
                                ExecuteResponse {
                                    status: Status::ok(),
                                    response: CommandResponse::Bytes {
                                        value: Some(b"after-partial".to_vec()),
                                    },
                                },
                            ],
                        },
                    )
                }
                _ => json_response(404, &Status::error("not_found", "not found")),
            }
        })
        .unwrap();
    });
    wait_for_http(&proxy_addr);

    let client = TemporalStoreClient::with_options(ClientOptions {
        proxy_addr,
        max_retries: 0,
        ..ClientOptions::default()
    });
    let table = client.open_table(
        "ns",
        "pipe",
        TableOptions {
            connect_timeout_ms: 200,
            io_timeout_ms: 250,
            max_write_retries: 0,
            retry_backoff_ms: 0,
            ..TableOptions::default()
        },
    );
    let http_options = table.http_options_for_test();
    assert_eq!(http_options.connect_timeout_ms, 200);
    assert_eq!(http_options.io_timeout_ms, 250);
    assert_eq!(http_options.max_retries, 0);

    let mut pipeline = table.pipeline();
    pipeline.set("pipe-key", b"value".to_vec());
    pipeline.hset("pipe-key", "field", b"value".to_vec());
    pipeline.get("pipe-key");
    let response = pipeline.sync().unwrap();
    assert!(response.status.ok);
    assert_eq!(response.responses.len(), 3);
    assert!(response.responses[0].status.ok);
    assert_eq!(response.responses[1].status.code, "partial_failure");
    assert_eq!(
        response.responses[2].response,
        CommandResponse::Bytes {
            value: Some(b"after-partial".to_vec())
        }
    );
    assert_eq!(
        batch_requests.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "unsafe write batches must not be retried without explicit write budget"
    );

    let unsafe_write_retry = classify_retry_decision(
        &Status::error("retry_later", "possibly applied"),
        true,
        0,
        1,
        false,
    );
    assert!(unsafe_write_retry.retryable);
    assert!(!unsafe_write_retry.would_retry);
    let stale_route_retry = classify_retry_decision(
        &Status::error("meta_changed", "not applied"),
        true,
        0,
        1,
        false,
    );
    assert!(stale_route_retry.safe_budget_free_write_retry);
    assert!(stale_route_retry.would_retry);
}

#[test]
fn a_routed_write_sends_the_fencing_token_when_the_topology_gives_one() {
    // The token only closes the stale-route window if the routed write actually carries it, so
    // this asserts the PATH the write took, not just that it succeeded.
    //
    // Both halves matter. With a token the write must take the checked path -- the one a node
    // that no longer holds that version refuses. With no token it must keep the unchecked path,
    // or every client whose metaserver does not send one would start failing.
    fn write_once(topology_load_version: u64) -> (String, u64) {
        let node_addr = free_local_addr();
        let meta_addr = free_local_addr();
        let seen: std::sync::Arc<std::sync::Mutex<Option<(String, u64)>>> =
            std::sync::Arc::new(std::sync::Mutex::new(None));

        let node_server = node_addr.clone();
        let node_seen = std::sync::Arc::clone(&seen);
        std::thread::spawn(move || {
            serve(&node_server, move |request| {
                match (request.method.as_str(), request.path.as_str()) {
                    ("POST", "/execute") => {
                        let _ = parse_json::<ExecuteRequest>(&request.body).unwrap();
                        *node_seen.lock().expect("seen lock poisoned") =
                            Some(("/execute".to_string(), 0));
                        json_response(
                            200,
                            &ExecuteResponse {
                                status: Status::ok(),
                                response: CommandResponse::Empty,
                            },
                        )
                    }
                    ("POST", "/execute_checked") => {
                        let checked =
                            parse_json::<crate::control::CheckedExecuteRequest>(&request.body)
                                .unwrap();
                        *node_seen.lock().expect("seen lock poisoned") =
                            Some(("/execute_checked".to_string(), checked.load_version));
                        json_response(
                            200,
                            &crate::control::CheckedExecuteResponse {
                                status: Status::ok(),
                                response: ExecuteResponse {
                                    status: Status::ok(),
                                    response: CommandResponse::Empty,
                                },
                            },
                        )
                    }
                    _ => json_response(404, &Status::error("not_found", "not found")),
                }
            })
            .unwrap();
        });
        wait_for_http(&node_addr);

        let meta_server = meta_addr.clone();
        let primary = node_addr.clone();
        std::thread::spawn(move || {
            serve(&meta_server, move |request| {
                match (request.method.as_str(), request.path.as_str()) {
                    ("POST", "/tables/topology") => json_response(
                        200,
                        &TableTopologyResponse {
                            status: Status::ok(),
                            table: Some(TableMetaInfo {
                                table_id: 5,
                                namespace: "ns".to_string(),
                                table_name: "fenced".to_string(),
                                state: crate::meta::MetaEntityState::Normal,
                                topology_version: 3,
                                first_shard_id: 1,
                                shard_count: 1,
                                replica_count: 1,
                                partition_version: 0,
                                serving_options: crate::meta::TableServingOptions::default(),
                            }),
                            shards: vec![TableShard {
                                raft_route: None,
                                load_version: topology_load_version,
                                shard_id: 1,
                                start_bucket: 0,
                                end_bucket: u32::MAX as u64,
                                primary: Some(primary.clone()),
                                replicas: vec![primary.clone()],
                                primary_endpoint: None,
                                replica_endpoints: Vec::new(),
                            }],
                            unchanged: false,
                        },
                    ),
                    _ => json_response(404, &Status::error("not_found", "not found")),
                }
            })
            .unwrap();
        });
        wait_for_http(&meta_addr);

        let client = TemporalStoreClient::with_options(ClientOptions {
            meta_addr: Some(meta_addr),
            meta_sync_interval_ms: 1,
            ..ClientOptions::default()
        });
        let table = client.open_table(
            "ns",
            "fenced",
            TableOptions {
                first_shard_id: 1,
                shard_count: 1,
                ..TableOptions::default()
            },
        );

        // Force the topology sync: without a synced table route the client falls back to
        // resolving the shard on its own, which never carries a token.
        std::thread::sleep(Duration::from_millis(20));
        assert_eq!(
            client.run_due_meta_sync_once(ClientMetaSyncLoopOptions {
                tick_ms: 1,
                max_tables_per_tick: 1,
            }),
            1,
            "the table topology should have synced"
        );

        // Through the TABLE handle, so routing goes via the table topology -- which is where the
        // token lives. A raw shard-id route resolves through /shards/{id} and never sees one.
        let response = table
            .execute(Command::StringSet {
                key: "k".to_string(),
                value: b"v".to_vec(),
            })
            .expect("the routed write should reach the node");
        assert!(
            response.status.ok,
            "unexpected write failure: {:?}",
            response.status
        );
        let observed = seen
            .lock()
            .expect("seen lock poisoned")
            .clone()
            .expect("the node saw no write at all");
        observed
    }

    assert_eq!(
        write_once(9),
        ("/execute_checked".to_string(), 9),
        "a write with a known token must take the checked path, carrying that exact version"
    );
    // CONTROL: no token, so nothing changes for a client whose metaserver does not send one.
    assert_eq!(
        write_once(0),
        ("/execute".to_string(), 0),
        "a write with no token must keep the unchecked path"
    );
}

#[test]
fn a_merge_append_sends_its_retry_token_and_reports_a_replayed_receipt() {
    let proxy_addr = free_local_addr();
    let seen: Arc<std::sync::Mutex<Vec<crate::types::Command>>> = Arc::default();
    let seen_for_server = seen.clone();
    let addr_for_server = proxy_addr.clone();
    std::thread::spawn(move || {
        serve(&addr_for_server, move |request| match request.path.as_str() {
            "/execute" | "/execute_checked" => {
                let req = parse_json::<ExecuteRequest>(&request.body).unwrap();
                let mut seen = seen_for_server.lock().expect("seen lock poisoned");
                seen.push(req.command);
                // The node answers the first application's counts, and from the second request on
                // says it was a replay: what a key does for a token it still remembers.
                json_response(
                    200,
                    &ExecuteResponse {
                        status: Status::ok(),
                        response: CommandResponse::CellMergeReceipt {
                            samples_written: 1,
                            cells_created: 2,
                            cells_merged: 3,
                            replayed: seen.len() > 1,
                        },
                    },
                )
            }
            _ => json_response(404, &Status::error("not_found", "not found")),
        })
        .unwrap();
    });
    wait_for_http(&proxy_addr);

    let client = TemporalStoreClient::with_options(ClientOptions {
        proxy_addr: proxy_addr.clone(),
        ..ClientOptions::default()
    });
    let table = client.open_table("ns", "tbl", TableOptions::default());
    let point = crate::types::FeaturePoint { timestamp_ms: 5, value: vec![1, 2, 3] };

    // Zero is a token like any other: it must reach the node, not be read as "no token".
    let first = table
        .feature_merge_cells_with_token("k", vec![point.clone()], 0)
        .unwrap();
    assert_eq!(
        crate::types::CellMergeSummary {
            samples_written: 1,
            cells_created: 2,
            cells_merged: 3,
            replayed: false,
        },
        first
    );
    let again = table
        .feature_merge_cells_with_token("k", vec![point.clone()], 0)
        .unwrap();
    assert!(again.replayed, "the replayed flag was dropped on the way back");
    assert_eq!((1, 2, 3), (again.samples_written, again.cells_created, again.cells_merged));
    // CONTROL: the tokenless method puts no token on the command.
    table.feature_merge_cells("k", vec![point.clone()]).unwrap();

    let command = |retry_token| crate::types::Command::FeatureAppendWithPolicy {
        key: "k".to_string(),
        points: vec![point.clone()],
        policy: crate::types::FeatureWritePolicy::MergeReduce,
        retry_token,
    };
    assert_eq!(
        vec![command(Some(0)), command(Some(0)), command(None)],
        *seen.lock().expect("seen lock poisoned")
    );
}
