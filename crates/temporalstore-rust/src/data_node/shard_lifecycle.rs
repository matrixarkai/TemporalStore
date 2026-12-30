// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Shard load/reload/unload helpers, extracted from data_node.rs.

use super::*;
use crate::control::{LoadShardRequest, LoadShardResponse, UnloadShardRequest, UnloadShardResponse};
use crate::types::Status;

impl DataNodeRuntimeInner {
    pub(super) fn shard_generation_lock(&self, shard_id: ShardId) -> &RwLock<()> {
        &self.shard_generation_locks[shard_id as usize % SHARD_GENERATION_LOCKS]
    }
}

pub(super) fn load_shard_with_inner(
    inner: &DataNodeRuntimeInner,
    request: LoadShardRequest,
) -> LoadShardResponse {
    load_shard_with_shared_tail_inner(inner, request, || Ok(()))
}

pub(super) fn load_shard_with_shared_tail_inner(
    inner: &DataNodeRuntimeInner,
    request: LoadShardRequest,
    replay_tail: impl FnOnce() -> Result<(), Status>,
) -> LoadShardResponse {
    load_shard_with_shared_install_inner(inner, request, || Ok(()), |()| replay_tail())
}

pub(super) fn load_shard_with_shared_install_inner<T>(
    inner: &DataNodeRuntimeInner,
    request: LoadShardRequest,
    install: impl FnOnce() -> Result<T, Status>,
    replay_tail: impl FnOnce(T) -> Result<(), Status>,
) -> LoadShardResponse {
    let _generation = inner.shard_generation_lock(request.shard_id)
        .write()
        .expect("shard generation lock poisoned");
    if let Err(status) =
        validate_lifecycle_token_inner(inner, request.shard_id, "load", request.load_version)
    {
        record_lifecycle_state_inner(
            inner,
            request.shard_id,
            "failed",
            "load",
            request.load_version,
            Some(status.clone()),
        );
        return LoadShardResponse { status };
    }
    record_lifecycle_state_inner(
        inner,
        request.shard_id,
        "loading",
        "load",
        request.load_version,
        None,
    );
    let response = inner.engine.load_shard_with_shared_install(request.clone(), install, replay_tail);
    record_lifecycle_state_inner(
        inner,
        request.shard_id,
        final_loaded_lifecycle_state(request.readonly, &response.status),
        "load",
        request.load_version,
        Some(response.status.clone()),
    );
    response
}

pub(super) fn reload_shard_with_inner(
    inner: &DataNodeRuntimeInner,
    request: LoadShardRequest,
) -> LoadShardResponse {
    reload_shard_with_shared_install_inner(inner, request, || Ok(()), |()| Ok(()), || Ok(()))
}

pub(super) fn reload_shard_with_shared_install_inner<T>(
    inner: &DataNodeRuntimeInner,
    request: LoadShardRequest,
    install: impl FnOnce() -> Result<T, Status>,
    replay_tail: impl FnOnce(T) -> Result<(), Status>,
    validate_loaded: impl FnOnce() -> Result<(), Status>,
) -> LoadShardResponse {
    let _generation = inner.shard_generation_lock(request.shard_id)
        .write()
        .expect("shard generation lock poisoned");
    if let Err(status) =
        validate_lifecycle_token_inner(inner, request.shard_id, "reload", request.load_version)
    {
        record_lifecycle_state_inner(
            inner,
            request.shard_id,
            "failed",
            "reload",
            request.load_version,
            Some(status.clone()),
        );
        return LoadShardResponse { status };
    }
    record_lifecycle_state_inner(
        inner,
        request.shard_id,
        "reloading",
        "reload",
        request.load_version,
        None,
    );
    let response = inner.engine.reload_shard_with_shared_install(
        request.clone(), install, replay_tail, validate_loaded,
    );
    record_lifecycle_state_inner(
        inner,
        request.shard_id,
        final_loaded_lifecycle_state(request.readonly, &response.status),
        "reload",
        request.load_version,
        Some(response.status.clone()),
    );
    response
}

pub(super) fn unload_shard_with_inner(
    inner: &DataNodeRuntimeInner,
    request: UnloadShardRequest,
    reject_when_busy: bool,
    expected_load_version: Option<u64>,
) -> UnloadShardResponse {
    let _generation = inner.shard_generation_lock(request.shard_id)
        .write()
        .expect("shard generation lock poisoned");
    let info = inner.engine.get_info(request.shard_id).info;
    if let Some(expected) = expected_load_version {
        let Some(info) = info.as_ref() else {
            return UnloadShardResponse { status: Status::ok() };
        };
        if info.load_version != expected || info.recovering {
            return UnloadShardResponse {
                status: Status::error("lifecycle_token_mismatch", "source shard generation changed"),
            };
        }
        if !info.loaded {
            return UnloadShardResponse { status: Status::ok() };
        }
    }
    let load_version = info.map(|info| info.load_version).unwrap_or_default();
    if reject_when_busy && shard_has_queued_or_running_work(inner, request.shard_id) {
        let status = Status::error(
            "shard_busy",
            format!(
                "cannot unload shard {} while data node work is queued or running",
                request.shard_id
            ),
        );
        record_lifecycle_state_inner(
            inner,
            request.shard_id,
            "failed",
            "unload",
            load_version,
            Some(status.clone()),
        );
        return UnloadShardResponse { status };
    }
    if let Err(status) =
        validate_lifecycle_token_inner(inner, request.shard_id, "unload", load_version)
    {
        record_lifecycle_state_inner(
            inner,
            request.shard_id,
            "failed",
            "unload",
            load_version,
            Some(status.clone()),
        );
        return UnloadShardResponse { status };
    }
    record_lifecycle_state_inner(
        inner,
        request.shard_id,
        "unloading",
        "unload",
        load_version,
        None,
    );
    let response = inner.engine.unload_shard_with(request.clone());
    let state = if response.status.ok {
        "unloaded"
    } else {
        "failed"
    };
    record_lifecycle_state_inner(
        inner,
        request.shard_id,
        state,
        "unload",
        load_version,
        Some(response.status.clone()),
    );
    response
}

