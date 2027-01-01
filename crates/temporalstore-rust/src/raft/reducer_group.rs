// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

type Ticket = ((u64, u64), Instant, Result<(), RaftError>);
type Reply = mpsc::SyncSender<Result<Ticket, RaftError>>;

pub(super) struct Group {
    pub(super) enabled: bool,
    pending: Mutex<Vec<(Command, Reply)>>,
}

impl Default for Group {
    fn default() -> Self {
        Self {
            enabled: crate::env_flag::env_bool("TS_RAFT_GROUP_REDUCER_WRITES", false),
            pending: Mutex::default(),
        }
    }
}

impl RaftCluster {
    /// The first caller gathers only writers that have already arrived by the
    /// time it acquires the cluster lock. There is no timer or dedicated worker.
    pub(super) fn group_reducer<T: RaftTransport + Clone + Send + 'static>(
        &self,
        command: Command,
        transport: &T,
    ) -> Result<Result<CommandResponse, RaftError>, Command> {
        let (tx, rx) = mpsc::sync_channel(1);
        let first = {
            let mut queue = self.reducer_group.pending.lock().unwrap();
            if queue.len() >= 64 {
                return Err(command);
            }
            let first = queue.is_empty();
            queue.push((command, tx));
            first
        };
        if first {
            self.ensure_follower_pipeline(transport);
            self.stage_reducers();
        }
        Ok(match rx.recv() {
            Ok(Ok((proposal, started, flushed))) => {
                self.wait_pipeline_result(proposal, started, flushed)
            }
            Ok(Err(error)) => Err(error),
            Err(_) => Err(RaftError::Wal("reducer admission interrupted".into())),
        })
    }

    fn stage_reducers(&self) {
        let mut inner = self.inner.write().expect("raft cluster lock poisoned");
        let requests = std::mem::take(&mut *self.reducer_group.pending.lock().unwrap());
        let mut accepted = Vec::with_capacity(requests.len());
        for (command, reply) in requests {
            match Self::append_pipeline_command(&mut inner, command, None, None) {
                Ok(Some(proposal)) => accepted.push((proposal, reply)),
                Ok(None) => unreachable!("no reclaim fence on reducer inserts"),
                Err(error) => {
                    let _ = reply.send(Err(error));
                }
            }
        }
        if accepted.is_empty() {
            return;
        }
        let staged = match inner.stage_configured_wal() {
            Ok(staged) => staged,
            Err(error) => {
                drop(inner);
                for (_, reply) in accepted {
                    let _ = reply.send(Err(error.clone()));
                }
                return;
            }
        };
        for (proposal, _) in &accepted {
            inner.response_waiters.insert(*proposal);
        }
        drop(inner);
        let started = Instant::now();
        self.ring_replication();
        let flushed = self.finish_staged_unlocked(staged);
        for (proposal, reply) in accepted {
            if reply
                .send(Ok((proposal, started, flushed.clone())))
                .is_err()
            {
                let mut inner = self.inner.write().unwrap();
                inner.response_waiters.remove(&proposal);
                inner.pending_responses.remove(&proposal);
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    fn increment(value: i64) -> Command {
        Command::TemporalAggregateIncr {
            key: "counter".into(),
            metric: "sum".into(),
            dimensions: vec![],
            timestamp_ms: 120,
            bucket_width_ms: 100,
            value,
            op: crate::types::TemporalAggregateOp::Sum,
            ttl_ms: None,
        }
    }

    #[test]
    fn grouped_feature_retry_preserves_each_receipt_and_log_slot() {
        use crate::engine::window_raft_fixture;
        use crate::types::{FeaturePoint, FeatureWritePolicy};

        let dir = tempfile::tempdir().unwrap();
        let cluster =
            RaftCluster::new_single_shard_with_wal(dir.path(), 81, [1], RaftConfig::default())
                .unwrap();
        cluster.set_local_node_id(1);
        cluster.ensure_follower_pipeline(&cluster);
        let mut replies = Vec::new();
        for id in (1..=32).chain(1..=32) {
            let command = Command::FeatureAppendWithPolicy {
                key: window_raft_fixture::key(id),
                points: vec![FeaturePoint {
                    timestamp_ms: 100,
                    value: window_raft_fixture::value(id, 2),
                }],
                policy: FeatureWritePolicy::MergeReduce,
                retry_token: Some(id),
            };
            let (tx, rx) = mpsc::sync_channel(1);
            cluster.reducer_group.pending.lock().unwrap().push((command, tx));
            replies.push(rx);
        }
        cluster.stage_reducers();
        for (i, rx) in replies.into_iter().enumerate().rev() {
            let (proposal, start, flushed) = rx.try_recv().unwrap().unwrap();
            assert_eq!(proposal.1, i as u64 + 1);
            let answer = cluster.wait_pipeline_result(proposal, start, flushed).unwrap();
            assert!(matches!(
                answer,
                CommandResponse::CellMergeReceipt {
                    samples_written: 1,
                    cells_created: 1,
                    cells_merged: 0,
                    replayed,
                    ..
                } if replayed == (i >= 32)
            ), "{answer:?}");
        }
        let record = LocalRaftWal::new(dir.path()).load_node(81, 1).unwrap().unwrap();
        assert_eq!(record.hard_state.commit_index, 64);
        assert_eq!(record.entries.len(), 64);
        for i in 0..32 {
            assert_eq!(record.entries[i].command, record.entries[i + 32].command);
        }
        let inner = cluster.inner.read().unwrap();
        assert!(inner.pending_responses.is_empty() && inner.response_waiters.is_empty());
    }

    #[test]
    fn reducer_group_preserves_every_index_and_cumulative_answer() {
        let dir = tempfile::tempdir().unwrap();
        let cluster =
            RaftCluster::new_single_shard_with_wal(dir.path(), 81, [1], RaftConfig::default())
                .unwrap();
        cluster.set_local_node_id(1);
        cluster.ensure_follower_pipeline(&cluster);
        let mut replies = Vec::new();
        for value in 1..=64 {
            let (tx, rx) = mpsc::sync_channel(1);
            cluster
                .reducer_group
                .pending
                .lock()
                .unwrap()
                .push((increment(value), tx));
            replies.push(rx);
        }
        cluster.stage_reducers();
        for (i, reply) in replies.into_iter().enumerate().rev() {
            let (proposal, start, flushed) = reply.try_recv().unwrap().unwrap();
            let n = i as i64 + 1;
            assert_eq!(proposal.1, n as u64);
            let answer = cluster
                .wait_pipeline_result(proposal, start, flushed)
                .unwrap();
            assert!(
                matches!(answer, CommandResponse::TemporalAggregate {
                value, has_value: true, ..
            } if value == n * (n + 1) / 2),
                "{answer:?}"
            );
        }
        let record = LocalRaftWal::new(dir.path())
            .load_node(81, 1)
            .unwrap()
            .unwrap();
        assert_eq!(record.hard_state.commit_index, 64);
        assert_eq!(record.entries.len(), 64);
        for (i, entry) in record.entries.iter().enumerate() {
            assert_eq!(entry.command, increment(i as i64 + 1));
        }
        let inner = cluster.inner.read().unwrap();
        assert!(inner.pending_responses.is_empty() && inner.response_waiters.is_empty());
    }

    #[test]
    fn reducer_group_rejects_lost_leadership_without_appending() {
        let cluster = RaftCluster::new_single_shard(81, [1, 2, 3]);
        cluster.set_local_node_id(2);
        let mut replies = Vec::new();
        for value in 1..=4 {
            let (tx, rx) = mpsc::sync_channel(1);
            cluster
                .reducer_group
                .pending
                .lock()
                .unwrap()
                .push((increment(value), tx));
            replies.push(rx);
        }
        cluster.stage_reducers();
        for rx in replies {
            assert!(matches!(
                rx.try_recv().unwrap(),
                Err(RaftError::ProposalNotStarted { .. })
            ));
        }
        let inner = cluster.inner.read().unwrap();
        assert!(inner.response_waiters.is_empty());
        assert!(inner.nodes.values().all(|node| node.log.is_empty()));
    }
}
