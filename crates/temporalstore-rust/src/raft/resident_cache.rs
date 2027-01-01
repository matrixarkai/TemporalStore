// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::types::{ExecuteResponse, StringSetCondition};

// The payload is already resident in the leader log. Index only the entries
// admitted by this runtime, never a recovered or previously led suffix.
#[derive(Debug, Default)]
pub(super) struct ResidentCache {
    term: u64,
    pending: BTreeMap<u64, (String, usize)>,
    keys: BTreeMap<String, u64>,
    charge: usize,
    wake: Option<mpsc::SyncSender<()>>,
}

impl ResidentCache {
    fn retire(&mut self, node: &RaftNode) {
        if self.term != node.current_term {
            self.term = node.current_term;
            self.pending.clear();
            self.keys.clear();
            self.charge = 0;
        }
        while self
            .pending
            .first_key_value()
            .is_some_and(|(&i, _)| i <= node.applied_index)
        {
            let (_, (key, size)) = self.pending.pop_first().unwrap();
            self.keys.remove(&key);
            self.charge -= size;
        }
    }

    fn schedule(&mut self, runtime: &ProductionRaftRuntime) -> bool {
        if self.wake.is_none() {
            let (tx, rx) = mpsc::sync_channel(1);
            let owner = runtime.cluster.clone();
            let transport = runtime.transport();
            let worker = thread::Builder::new()
                .name("raft-cache-flush".into())
                .spawn(move || {
                    let mut retry = false;
                    loop {
                        if retry {
                            if matches!(
                                rx.recv_timeout(Duration::from_millis(100)),
                                Err(mpsc::RecvTimeoutError::Disconnected)
                            ) {
                                break;
                            }
                        } else if rx.recv().is_err() {
                            break;
                        }
                        owner.ensure_follower_pipeline(&transport);
                        let staged = owner.inner.write().unwrap().stage_configured_wal();
                        retry = match staged.and_then(|batch| owner.finish_staged_unlocked(batch)) {
                            Ok(()) => {
                                owner.ring_replication();
                                false
                            }
                            Err(error) => {
                                tracing::error!(%error, "resident cache WAL flush failed");
                                true
                            }
                        };
                    }
                });
            if worker.is_err() {
                return false;
            }
            self.wake = Some(tx);
        }
        match self.wake.as_ref().unwrap().try_send(()) {
            Ok(()) | Err(mpsc::TrySendError::Full(())) => true,
            Err(mpsc::TrySendError::Disconnected(())) => {
                self.wake = None;
                false
            }
        }
    }
}

impl ProductionRaftRuntime {
    /// A successful cache insertion is visible to leader reads only. The
    /// value can disappear on failover until replicated. Return the command
    /// untouched if it requires the ordinary proposal path.
    pub fn try_resident_insert(
        &self,
        policy: &TemporalEngine,
        command: Command,
    ) -> Result<CommandResponse, Command> {
        let Command::StringSetConditional {
            ref key,
            ref value,
            condition: StringSetCondition::IfNotExists,
            ttl_ms: None,
            return_old: false,
            keep_ttl: false,
        } = command
        else {
            return Err(command);
        };
        let shard_id = self.options.shard_id;
        let local = self.options.local_node_id;
        let size = key.len().saturating_add(value.len());
        let mut view = self.resident.lock().unwrap();
        let cluster = &self.cluster;
        // This receipt promises leader-local visibility only. Replication
        // setup and quorum progress belong to the worker after admission.
        let mut inner = cluster.inner.write().unwrap();
        if inner.local_node_id != Some(local)
            || inner.ensure_proposal_leader().is_err()
            || inner.has_unresolved_prior_term(local)
            || command_size_bytes(&command) > inner.config.max_memory_replicate_log_bytes
        {
            return Err(command);
        }
        let node = inner.nodes.get_mut(&local).unwrap();
        if !policy.async_cache_enabled(shard_id) || !node.replica_role.can_serve_data() {
            return Err(command);
        }
        view.retire(node);
        let index = node_next_log_index(node);
        // A pending delete or another mutation outside this view must apply
        // before deciding the conditional result.
        if index
            != node
                .applied_index
                .saturating_add(1 + view.pending.len() as u64)
            || view.pending.len() >= 4096
            || view.charge.saturating_add(size) > 64 << 20
        {
            return Err(command);
        }
        if view.keys.contains_key(key) {
            return Ok(CommandResponse::Integer { value: 0 });
        }
        if !node.engine.cache_key_absent(shard_id, key) || !view.schedule(self) {
            return Err(command);
        }
        // The worker needs this same lock, so the wake cannot overtake append.
        let key = key.clone();
        let term = node.current_term;
        append_entry(
            node,
            RaftLogEntry {
                term,
                index,
                shard_id,
                command,
                leader_time_ms: current_time_ms(),
            },
        );
        view.keys.insert(key.clone(), index);
        view.pending.insert(index, (key, size));
        view.charge += size;
        Ok(CommandResponse::Integer { value: 1 })
    }

    /// Validate the complete batch before moving any payload. On fallback
    /// the caller retains every command in its original order.
    pub fn try_resident_batch(
        &self,
        policy: &TemporalEngine,
        commands: &mut Vec<Command>,
    ) -> Option<Vec<ExecuteResponse>> {
        if commands.len() < 2 || commands.len() > 64 {
            return None;
        }
        let shard_id = self.options.shard_id;
        let local = self.options.local_node_id;
        let mut view = self.resident.lock().unwrap();
        let mut inner = self.cluster.inner.write().unwrap();
        if inner.local_node_id != Some(local)
            || inner.ensure_proposal_leader().is_err()
            || inner.has_unresolved_prior_term(local)
            || !policy.async_cache_enabled(shard_id)
        {
            return None;
        }
        let limit = inner.config.max_memory_replicate_log_bytes;
        let node = inner.nodes.get_mut(&local)?;
        view.retire(node);
        let mut index = node_next_log_index(node);
        if !node.replica_role.can_serve_data()
            || index
                != node
                    .applied_index
                    .saturating_add(1 + view.pending.len() as u64)
            || view.pending.len() + commands.len() > 4096
        {
            return None;
        }
        let mut charge = view.charge;
        for command in commands.iter() {
            let Command::StringSetConditional {
                key,
                value,
                condition: StringSetCondition::IfNotExists,
                ttl_ms: None,
                return_old: false,
                keep_ttl: false,
            } = command
            else {
                return None;
            };
            charge = charge.checked_add(key.len())?.checked_add(value.len())?;
            if charge > 64 << 20
                || command_size_bytes(command) > limit
                || !node.engine.cache_key_absent(shard_id, key)
            {
                return None;
            }
        }
        if !view.schedule(self) {
            return None;
        }
        let term = node.current_term;
        let leader_time_ms = current_time_ms();
        let mut responses = Vec::with_capacity(commands.len());
        for command in commands.drain(..) {
            let Command::StringSetConditional {
                ref key, ref value, ..
            } = command
            else {
                unreachable!()
            };
            let fresh = !view.keys.contains_key(key);
            if fresh {
                let size = key.len() + value.len();
                view.keys.insert(key.clone(), index);
                view.pending.insert(index, (key.clone(), size));
                view.charge += size;
                append_entry(
                    node,
                    RaftLogEntry {
                        term,
                        index,
                        shard_id,
                        command,
                        leader_time_ms,
                    },
                );
                index += 1;
            }
            responses.push(ExecuteResponse {
                status: Status::ok(),
                response: CommandResponse::Integer {
                    value: if fresh { 1 } else { 0 },
                },
            });
        }
        Some(responses)
    }

    pub fn resident_cache_read(
        &self,
        policy: &TemporalEngine,
        command: &Command,
    ) -> Option<ExecuteResponse> {
        self.resident_cache_reads(policy, std::slice::from_ref(command))?
            .pop()
    }

    pub fn resident_cache_reads(
        &self,
        policy: &TemporalEngine,
        commands: &[Command],
    ) -> Option<Vec<ExecuteResponse>> {
        if commands.is_empty()
            || commands.len() > 64
            || !commands.iter().all(|command| {
                matches!(
                    command,
                    Command::StringGet { .. } | Command::StringLen { .. }
                )
            })
        {
            return None;
        }
        let mut view = self.resident.lock().unwrap();
        if view.pending.is_empty() {
            return None;
        }
        let inner = self.cluster.inner.read().unwrap();
        let local = self.options.local_node_id;
        let node = inner.nodes.get(&local)?;
        view.retire(node);
        if inner.leader_id != local
            || node.role != RaftRole::Leader
            || !node.alive
            || !node.replica_role.can_serve_data()
            || inner.has_unresolved_prior_term(local)
            || !policy.async_cache_enabled(inner.shard_id)
        {
            return None;
        }
        // Resolve every key before copying any payload. A miss must leave the
        // caller free to use ordinary reads without copying a partial batch.
        let mut found = Vec::with_capacity(commands.len());
        for command in commands {
            let (key, length) = match command {
                Command::StringGet { key } => (key, false),
                Command::StringLen { key } => (key, true),
                _ => return None,
            };
            let index = *view.keys.get(key)?;
            let pos = node
                .log
                .binary_search_by_key(&index, |entry| entry.index)
                .ok()?;
            let entry = &node.log[pos];
            let Command::StringSetConditional {
                key: stored, value, ..
            } = &entry.command
            else {
                return None;
            };
            if entry.term != view.term || stored != key {
                return None;
            }
            found.push((length, value));
        }
        Some(
            found
                .into_iter()
                .map(|(length, value)| {
                    let response = if length {
                        CommandResponse::Integer {
                            value: value.len() as i64,
                        }
                    } else {
                        CommandResponse::Bytes {
                            value: Some(value.clone()),
                        }
                    };
                    ExecuteResponse {
                        status: Status::ok(),
                        response,
                    }
                })
                .collect(),
        )
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    fn open(path: &Path) -> ProductionRaftRuntime {
        let runtime = ProductionRaftRuntime::start(ProductionRaftRuntimeOptions {
            snapshot_check_interval_ms: 0,
            engine: ProductionRaftEngineKind::TemporalRaft,
            shard_id: 91,
            local_node_id: 1,
            nodes: vec![ProductionRaftNode {
                node_id: 1,
                addr: "127.0.0.1:19101".into(),
            }],
            wal_dir: path.display().to_string(),
            config: RaftConfig::default(),
            rpc: RaftRpcRuntimeOptions::default(),
            security: ProductionRaftSecurity::plaintext_for_local_chaos("token"),
            heartbeat_interval_ms: 5,
            election_tick_ms: 1,
            max_catchup_entries_per_heartbeat: 1,
            allow_plaintext_for_local_chaos: true,
        })
        .unwrap();
        runtime
    }

    fn serving_policy() -> TemporalEngine {
        let engine = TemporalEngine::default();
        let response = engine.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 91,
            load_version: 1,
            local_node_id: Some(1),
            shard_uri: "local://shard/91".into(),
            start_routing_bucket: 0,
            end_routing_bucket: 1023,
            readonly: false,
            table_name: "kvcache/model".into(),
        });
        assert!(response.status.ok, "{response:?}");
        assert!(engine.async_cache_enabled(91));
        engine
    }

    fn insert() -> Command {
        Command::StringSetConditional {
            key: "row".into(),
            value: vec![5; 128],
            condition: StringSetCondition::IfNotExists,
            ttl_ms: None,
            return_old: false,
            keep_ttl: false,
        }
    }

    fn len() -> Command {
        Command::StringLen { key: "row".into() }
    }

    #[test]
    fn resident_insert_precedes_wal_and_is_discarded_on_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = open(dir.path());
        let policy = serving_policy();
        let (tx, rx) = mpsc::sync_channel(1);
        runtime.resident.lock().unwrap().wake = Some(tx);
        let before = runtime.status().commit_index;
        // Simulate an unavailable voting majority with only the local
        // replica available. Hold the flush notification until after GET.
        {
            let mut inner = runtime.cluster.inner.write().unwrap();
            inner.joint_membership = Some(JointConsensusMembership {
                old_voters: vec![1, 2, 3],
                new_voters: vec![1, 2, 3],
            });
            assert!(inner.check_proposal_quorum().is_err());
        }
        assert_eq!(
            runtime.try_resident_insert(&policy, insert()).unwrap(),
            CommandResponse::Integer { value: 1 }
        );
        assert_eq!(
            runtime.try_resident_insert(&policy, insert()).unwrap(),
            CommandResponse::Integer { value: 0 }
        );
        assert_eq!(
            runtime
                .resident_cache_read(&policy, &len())
                .unwrap()
                .response,
            CommandResponse::Integer { value: 128 }
        );
        let get = Command::StringGet { key: "row".into() };
        assert_eq!(
            runtime.resident_cache_read(&policy, &get).unwrap().response,
            CommandResponse::Bytes {
                value: Some(vec![5; 128])
            }
        );
        assert_eq!(runtime.status().commit_index, before);
        assert_eq!(
            runtime.cluster.read_from_replica(1, len()).unwrap(),
            CommandResponse::Integer { value: 0 }
        );
        rx.try_recv().unwrap();
        drop(runtime);
        let reopened = open(dir.path());
        let fresh = serving_policy();
        assert!(reopened.resident_cache_read(&fresh, &len()).is_none());
        assert_eq!(
            reopened.cluster.read_from_replica(1, len()).unwrap(),
            CommandResponse::Integer { value: 0 }
        );
    }

    #[test]
    fn batch_admission_preserves_duplicates_and_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = open(dir.path());
        let policy = serving_policy();
        let (tx, rx) = mpsc::sync_channel(1);
        runtime.resident.lock().unwrap().wake = Some(tx);
        let mut mixed = vec![insert(), len()];
        assert!(runtime.try_resident_batch(&policy, &mut mixed).is_none());
        assert_eq!(mixed.len(), 2);
        assert!(runtime.resident_cache_read(&policy, &len()).is_none());
        let mut batch = vec![insert(), insert()];
        let result = runtime.try_resident_batch(&policy, &mut batch).unwrap();
        let get = Command::StringGet { key: "row".into() };
        let miss = Command::StringGet {
            key: "absent".into(),
        };
        assert!(runtime
            .resident_cache_reads(&policy, &[len(), miss])
            .is_none());
        let values = runtime
            .resident_cache_reads(&policy, &[len(), get, len()])
            .unwrap();
        assert_eq!(values.len(), 3);
        assert_eq!(values[0].response, CommandResponse::Integer { value: 128 });
        assert_eq!(
            values[1],
            runtime
                .resident_cache_read(&policy, &Command::StringGet { key: "row".into() })
                .unwrap()
        );
        assert_eq!(values[2], values[0]);
        assert!(batch.is_empty());
        assert_eq!(result[0].response, CommandResponse::Integer { value: 1 });
        assert_eq!(result[1].response, CommandResponse::Integer { value: 0 });
        assert_eq!(
            runtime
                .resident_cache_read(&policy, &len())
                .unwrap()
                .response,
            CommandResponse::Integer { value: 128 }
        );
        rx.try_recv().unwrap();
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn resident_read_rejects_prior_term() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = open(dir.path());
        let policy = serving_policy();
        let (tx, _rx) = mpsc::sync_channel(1);
        runtime.resident.lock().unwrap().wake = Some(tx);
        runtime.try_resident_insert(&policy, insert()).unwrap();
        runtime
            .cluster
            .inner
            .write()
            .unwrap()
            .nodes
            .get_mut(&1)
            .unwrap()
            .current_term += 1;
        assert!(runtime.resident_cache_read(&policy, &len()).is_none());
        assert!(runtime.try_resident_insert(&policy, insert()).is_err());
    }

    #[test]
    fn resident_worker_commits_and_sync_override_bypasses_view() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = open(dir.path());
        let policy = serving_policy();
        let target = runtime.status().commit_index + 1;
        runtime.try_resident_insert(&policy, insert()).unwrap();
        runtime
            .cluster
            .wait_for_applied_index(1, target, 5000)
            .unwrap();
        assert!(runtime.resident_cache_read(&policy, &len()).is_none());
        assert_eq!(
            runtime.cluster.read_from_replica(1, len()).unwrap(),
            CommandResponse::Integer { value: 128 }
        );
        let engine = policy.clone();
        let mut config = engine.get_config(91).config;
        config.async_storage = false;
        config.version += 1;
        assert!(
            engine
                .set_config(crate::control::SetConfigRequest {
                    shard_id: 91,
                    config
                })
                .ok
        );
        assert!(!policy.async_cache_enabled(91));
        assert_eq!(
            runtime.try_resident_insert(&policy, insert()).unwrap_err(),
            insert()
        );
        drop(runtime);
        let reopened = open(dir.path());
        assert_eq!(
            reopened.cluster.read_from_replica(1, len()).unwrap(),
            CommandResponse::Integer { value: 128 }
        );
    }
}
