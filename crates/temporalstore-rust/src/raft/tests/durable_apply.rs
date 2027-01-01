// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The committed-entry apply loops against the durable engine-WAL commit.
//!
//! `execute_raft_apply_batch_at` turns every otherwise-ok response into `wal_commit_failed`
//! when the coalesced barrier fails, so that raft apply "surfaces the durability failure
//! instead of acking". These tests hold both apply loops to that contract. The loops own the
//! monotonic exactly-once floor `max_applied_index`, documented as "never re-execute an index
//! that was already applied" -- so moving it over an entry whose bytes never reached the disk
//! bars the very replay that makes a lost engine-WAL tail recoverable.

#![allow(clippy::all)]
use super::*;
use crate::types::{ExecuteResponse, Status};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;

const SHARD: ShardId = 7;
const COMMITTED: u64 = 3;

/// A node whose engine keeps a real on-disk WAL, with that WAL replaced by a DIRECTORY so the
/// next durable append cannot open it (EISDIR fails even for root, unlike a chmod which root
/// bypasses).
fn node_whose_durable_wal_is_broken(dir: &std::path::Path) -> RaftNode {
    let indexes = dir.join("indexes");
    let engine =
        TemporalEngine::with_local_dirs(1 << 20, dir.join("cache"), dir.join("blocks"), &indexes);
    engine.load_shard(SHARD);
    let baseline = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::StringSet {
            key: "baseline".to_string(),
            value: b"v".to_vec(),
        },
    });
    assert!(
        baseline.status.ok,
        "positive control: the engine must accept a write BEFORE the WAL is broken, else the \
         test proves nothing about the break; got {:?}",
        baseline.status
    );

    let wal_path = indexes.join("wals").join(format!("shard-{SHARD}.wal.bin"));
    assert!(
        wal_path.is_file(),
        "positive control: the baseline write must have produced a WAL file at {wal_path:?}"
    );
    fs::remove_file(&wal_path).unwrap();
    fs::create_dir(&wal_path).unwrap();

    let mut node = new_node(1, RaftRole::Follower, SHARD);
    node.engine = engine;
    node
}

fn commit_string_writes(node: &mut RaftNode) {
    for index in 1..=COMMITTED {
        append_entry(
            node,
            RaftLogEntry {
                leader_time_ms: 0,
                term: 1,
                index,
                shard_id: SHARD,
                command: Command::StringSet {
                    key: format!("k{index}"),
                    value: b"v".to_vec(),
                },
            },
        );
    }
    node.commit_index = COMMITTED;
}

fn probe_batch(node: &RaftNode, command: impl Fn(u64) -> Command) -> Vec<ExecuteResponse> {
    let batch: Vec<(ExecuteRequest, Option<u64>)> = (1..=COMMITTED)
        .map(|index| {
            (
                ExecuteRequest {
                    shard_id: SHARD,
                    command: command(index),
                },
                Some(0u64),
            )
        })
        .collect();
    node.engine.execute_raft_apply_batch_at(batch)
}

/// Prove the treatment ran: with the WAL broken, a batch apply of exactly `COMMITTED` entries
/// must report `COMMITTED` durability failures -- not zero (a vacuous run) and not fewer.
fn assert_every_apply_is_a_durability_failure(node: &RaftNode) {
    let responses = probe_batch(node, |index| Command::StringSet {
        key: format!("probe{index}"),
        value: b"v".to_vec(),
    });
    assert_eq!(
        responses.len() as u64,
        COMMITTED,
        "denominator: the probe batch must produce one response per entry"
    );
    let failed = responses
        .iter()
        .filter(|response| !response.status.ok)
        .count() as u64;
    let durability_failed = responses
        .iter()
        .filter(|response| response.status.code == "wal_commit_failed")
        .count() as u64;
    // Halves asserted separately: "some response failed" and "the failure is the DURABILITY one"
    // are different claims, and one combined assertion would let either stand in for both.
    assert_eq!(
        failed, COMMITTED,
        "vacuity floor: all {COMMITTED} probe applies must fail on a broken WAL, got {failed}"
    );
    assert_eq!(
        durability_failed, COMMITTED,
        "all {COMMITTED} failures must be wal_commit_failed, got {durability_failed}: {:?}",
        responses
            .iter()
            .map(|response| response.status.code.clone())
            .collect::<Vec<_>>()
    );
}

#[test]
fn apply_committed_does_not_advance_the_exactly_once_floor_over_a_failed_durable_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = node_whose_durable_wal_is_broken(dir.path());
    assert_every_apply_is_a_durability_failure(&node);
    commit_string_writes(&mut node);

    apply_committed(&mut node);

    // Halves asserted separately: the apply CURSOR and the exactly-once FLOOR are two different
    // fields with two different jobs, and only the floor is what bars a retry.
    assert_eq!(
        node.applied_index, 0,
        "apply cursor must stay at 0: none of the {COMMITTED} committed entries reached the disk"
    );
    assert_eq!(
        node.max_applied_index, 0,
        "the monotonic exactly-once floor must stay at 0, or raft replay is barred from \
         re-applying {COMMITTED} entries whose engine-WAL bytes were never made durable"
    );
    assert!(
        node.applied.is_empty(),
        "an entry whose durable commit failed must not stay in the applied set, or the next \
         apply pass skips it forever: {:?}",
        node.applied
    );
}

#[test]
fn apply_committed_recording_does_not_advance_the_floor_over_a_failed_durable_commit() {
    // The SECOND copy of the loop. A guard covering one copy leaves the other with the defect.
    let dir = tempfile::tempdir().unwrap();
    let mut node = node_whose_durable_wal_is_broken(dir.path());
    assert_every_apply_is_a_durability_failure(&node);
    commit_string_writes(&mut node);

    let waiters: BTreeSet<_> = (1..=COMMITTED).map(|index| (1, index)).collect();
    let mut captured = BTreeMap::new();
    apply_committed_recording(&mut node, &waiters, &mut captured);

    assert_eq!(
        node.applied_index, 0,
        "apply cursor must stay at 0 on the recording loop too"
    );
    assert_eq!(
        node.max_applied_index, 0,
        "the exactly-once floor must stay at 0 on the recording loop too"
    );
    assert_eq!(
        captured.len(),
        0,
        "a waiting proposer must not be handed a response for a write that is not durable; \
         {} of {COMMITTED} indexes were answered",
        captured.len()
    );
}

#[test]
fn only_a_durability_failure_holds_the_apply_floor_back() {
    // The control, and the reason the classifier reads the durability CODE rather than
    // `status.ok`: a command that fails DETERMINISTICALLY (the same answer on every replica) is a
    // real applied outcome, and holding the floor back on one would wedge the whole group forever.
    // Three separate claims, asserted separately -- a single `==` between two of them would let
    // either stand in for both.
    let ok = ExecuteResponse {
        status: Status::ok(),
        response: CommandResponse::Empty,
    };
    let deterministic = ExecuteResponse {
        status: Status::error("wrong_type", "list push against a string key"),
        response: CommandResponse::Empty,
    };
    let durability = ExecuteResponse {
        status: Status::error("wal_commit_failed", "durable WAL commit barrier failed"),
        response: CommandResponse::Empty,
    };
    assert!(
        apply_reached_durable_storage(&ok),
        "a successful apply reached durable storage"
    );
    assert!(
        apply_reached_durable_storage(&deterministic),
        "a deterministic command rejection is an applied outcome and must not hold the floor back"
    );
    assert!(
        !apply_reached_durable_storage(&durability),
        "a failed durable WAL commit must hold the floor back"
    );
}

#[test]
fn a_healthy_batch_still_advances_the_apply_floor_to_every_index() {
    // The other half of the control: the guard must not fire on the path that carries every
    // ordinary write. Without this, the two tests above would pass just as well against an apply
    // loop that advanced nothing at all.
    let dir = tempfile::tempdir().unwrap();
    let indexes = dir.path().join("indexes");
    let engine = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        &indexes,
    );
    engine.load_shard(SHARD);
    let mut node = new_node(1, RaftRole::Follower, SHARD);
    node.engine = engine;
    commit_string_writes(&mut node);

    apply_committed(&mut node);

    assert_eq!(
        node.applied_index, COMMITTED,
        "a healthy batch must advance the apply cursor to every one of {COMMITTED} indexes"
    );
    assert_eq!(
        node.max_applied_index, COMMITTED,
        "a healthy batch must advance the exactly-once floor to every one of {COMMITTED} indexes"
    );
    assert_eq!(
        node.applied.len() as u64,
        COMMITTED,
        "all {COMMITTED} indexes stay in the applied set on the healthy path"
    );
}

#[test]
fn a_reused_log_index_cannot_supply_an_earlier_terms_receipt() {
    let mut captured = BTreeMap::from([((2, 7), CommandResponse::Empty)]);
    assert!(take_durable_response(&mut captured, (1, 7)).is_err());
    assert!(matches!(take_durable_response(&mut captured, (2, 7)), Ok(CommandResponse::Empty)));
    assert!(take_durable_response(&mut captured, (2, 7)).is_err());
}

#[test]
fn recording_only_answers_waiters_for_the_applied_term() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = new_node(1, RaftRole::Follower, SHARD);
    node.engine = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    node.engine.load_shard(SHARD);
    commit_string_writes(&mut node);
    let waiters = BTreeSet::from([(1, 1), (2, 1), (2, 2), (1, 3)]);
    let mut captured = BTreeMap::new();
    apply_committed_recording(&mut node, &waiters, &mut captured);
    assert_eq!(node.applied_index, COMMITTED);
    assert_eq!(captured.keys().copied().collect::<Vec<_>>(), [(1, 1), (1, 3)]);
}

#[test]
fn recovery_requires_contiguous_committed_entries_even_with_a_legacy_fence() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = RaftCluster::new_single_shard_with_wal(
        dir.path(), SHARD, [1, 2, 3], RaftConfig::default(),
    ).unwrap();
    for i in 1..=COMMITTED {
        cluster.propose(Command::StringSet {
            key: format!("k{i}"),
            value: vec![i as u8],
        }).unwrap();
    }
    let wal = LocalRaftWal::new(dir.path());
    let record = wal.load_node(SHARD, 1).unwrap().unwrap();
    assert_eq!(record.hard_state.commit_index, COMMITTED);
    assert!(record.installed_snapshot.is_none());
    assert_eq!(record.entries.len(), COMMITTED as usize);
    for legacy in [false, true] {
        let mut valid = record.clone();
        if legacy {
            valid.apply_snapshot_fence = Default::default();
        }
        validate_raft_apply_snapshot_fence(&valid).unwrap();
        for missing in 0..valid.entries.len() {
            let mut damaged = valid.clone();
            damaged.entries.remove(missing);
            assert!(matches!(
                validate_raft_apply_snapshot_fence(&damaged),
                Err(RaftError::ApplySnapshotFence(message))
                    if message.contains("noncontiguous recovered")
            ));
        }
    }
}

#[test]
fn quorum_commit_between_timeout_and_cleanup_keeps_the_exact_receipt() {
    let cluster = RaftCluster::new_single_shard(SHARD, [1, 2, 3]);
    let term = cluster.hard_state(1).unwrap().current_term;
    let proposal = (term, 1);
    let other = (term + 1, 1);
    {
        let mut inner = cluster.inner.write().unwrap();
        let leader = inner.nodes.get_mut(&1).unwrap();
        append_entry(leader, RaftLogEntry {
            term,
            index: 1,
            shard_id: SHARD,
            leader_time_ms: 1,
            command: Command::StringSet {
                key: "receipt-race".to_owned(),
                value: vec![42],
            },
        });
        inner.response_waiters.extend([proposal, other]);
    }
    // Stop at the same boundary as a timed-out caller, then let the
    // follower sender advance the quorum before the caller can clean up.
    let observed = cluster.wait_for_quorum_commit(1, std::time::Duration::ZERO);
    assert!(!observed);
    cluster.inner.write().unwrap().nodes.get_mut(&2).unwrap().pipeline_state.match_index = 1;
    cluster.advance_quorum_commit();
    let mut inner = cluster.inner.write().unwrap();
    assert_eq!(inner.nodes[&1].applied_index, 1);
    let expected = inner.pending_responses[&proposal].clone();
    assert!(matches!(
        inner.finish_pipeline_proposal(other, observed),
        Err(RaftError::NoMajority { .. })
    ));
    assert_eq!(inner.finish_pipeline_proposal(proposal, observed).unwrap(), expected);
    assert!(inner.response_waiters.is_empty());
    assert!(inner.pending_responses.is_empty());
    assert!(matches!(
        inner.finish_pipeline_proposal(proposal, true),
        Err(RaftError::Wal(_))
    ));
}

#[test]
fn commit_wal_failure_withholds_only_new_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let blocked = dir.path().join("not-a-directory");
    fs::write(&blocked, b"prevent WAL directory creation").unwrap();
    let cluster = RaftCluster::new_single_shard(SHARD, [1, 2, 3]);
    let term = cluster.hard_state(1).unwrap().current_term;
    for index in 1..=3 {
        {
            let mut inner = cluster.inner.write().unwrap();
            let leader = inner.nodes.get_mut(&1).unwrap();
            append_entry(leader, RaftLogEntry {
                term,
                index,
                shard_id: SHARD,
                leader_time_ms: 1,
                command: Command::StringSet {
                    key: format!("receipt-{index}"),
                    value: vec![index as u8],
                },
            });
            inner.response_waiters.insert((term, index));
            inner.nodes.get_mut(&2).unwrap().pipeline_state.match_index = index;
            if index == 2 {
                inner.wal = Some(LocalRaftWal::new(blocked.clone()));
            }
        }
        cluster.advance_quorum_commit();
    }
    let inner = cluster.inner.read().unwrap();
    assert_eq!(inner.nodes[&1].commit_index, 3);
    assert_eq!(inner.nodes[&1].applied_index, 3);
    assert!(inner.pending_responses.contains_key(&(term, 1)));
    assert!(!inner.pending_responses.contains_key(&(term, 2)));
    assert!(!inner.pending_responses.contains_key(&(term, 3)));
    assert!(inner.last_durable_fingerprint.is_empty());
}

#[test]
fn restored_voter_waits_for_election_before_serving_local_data() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = RaftCluster::new_single_shard_with_wal(
        dir.path(), SHARD, [1, 2, 3], RaftConfig::default(),
    ).unwrap();
    cluster.propose(Command::StringSet {
        key: "before".into(), value: vec![7],
    }).unwrap();
    drop(cluster);
    let get = || Command::StringGet { key: "before".into() };
    for local in [1, 2] {
        let recovered = RaftCluster::restore_single_shard_with_factory(
            dir.path(), SHARD, [1, 2, 3], RaftConfig::default(), None, Some(local),
        ).unwrap();
        recovered.set_local_node_id(local);
        assert!(!recovered.status().leader_lease_valid);
        assert!(!recovered.is_local_leader(local));
        assert!(recovered.read_index(local).is_err());
        assert!(recovered.try_read_point_from_ready_leader(local, get()).is_err());
        assert!(recovered.read_from_replica(local, get()).is_err());
        assert!(recovered.read_batch_from_replica(local, vec![get()]).is_err());
    }
    let fixture = RaftCluster::restore_single_shard_from_wal(
        dir.path(), SHARD, [1, 2, 3], RaftConfig::default(),
    ).unwrap();
    assert_eq!(fixture.read_from_replica(1, get()).unwrap(),
               CommandResponse::Bytes { value: Some(vec![7]) });
}

#[test]
fn restored_single_voter_keeps_local_read_access() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = RaftCluster::new_single_shard_with_wal(
        dir.path(), SHARD, [1], RaftConfig::default(),
    ).unwrap();
    cluster.propose(Command::StringSet {
        key: "before".into(), value: vec![7],
    }).unwrap();
    drop(cluster);
    let recovered = RaftCluster::restore_single_shard_with_factory(
        dir.path(), SHARD, [1], RaftConfig::default(), None, Some(1),
    ).unwrap();
    recovered.set_local_node_id(1);
    assert!(recovered.is_local_leader(1));
    assert!(recovered.read_index(1).is_ok());
    assert_eq!(recovered.read_from_replica(1, Command::StringGet {
        key: "before".into(),
    }).unwrap(), CommandResponse::Bytes { value: Some(vec![7]) });
}

#[test]
fn deployed_read_index_does_not_rebuild_a_wal_fingerprint() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = RaftCluster::new_single_shard_with_wal(
        dir.path(), SHARD, [1, 2, 3], RaftConfig::default(),
    ).unwrap();
    cluster.set_local_node_id(1);
    cluster.inner.write().unwrap().last_durable_fingerprint.clear();
    let initial = cluster.read_safety_runtime_state().read_index_requests;
    for _ in 0..10 {
        cluster.read_index(1).unwrap();
    }
    assert!(cluster.read_index(9).is_err());
    assert_eq!(cluster.read_safety_runtime_state().read_index_requests, initial + 11);
    assert!(cluster.inner.read().unwrap().last_durable_fingerprint.is_empty());
    cluster.propose(Command::StringSet {
        key: "still-durable".into(), value: vec![1],
    }).unwrap();
    let record = LocalRaftWal::new(dir.path()).load_node(SHARD, 1).unwrap().unwrap();
    assert_eq!(record.hard_state.commit_index, 1);
}

#[test]
fn deployed_follower_waits_for_reported_commit_even_after_short_probe() {
    let cluster = RaftCluster::new_single_shard(SHARD, [1, 2, 3]);
    cluster.set_local_node_id(2);
    let probe = |leader_commit| AppendEntriesRequest {
        rpc: None,
        shard_id: SHARD,
        term: 2,
        leader_id: 1,
        target_id: 2,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![],
        leader_commit,
    };
    let get = || Command::StringGet { key: "late".into() };
    assert!(cluster.receive_append_entries(probe(0)).unwrap().success);
    assert!(cluster.read_index(2).is_ok());
    for commit in [6, 0] {
        assert!(cluster.receive_append_entries(probe(commit)).unwrap().success);
        assert!(matches!(cluster.read_index(2),
            Err(RaftError::ReplicaLagging { leader_commit_index: 6, .. })));
        assert!(cluster.read_from_replica(2, get()).is_err());
        assert!(cluster.read_batch_from_replica(2, vec![get()]).is_err());
    }
    let mut outdated = probe(99);
    outdated.term = 1;
    assert!(!cluster.receive_append_entries(outdated).unwrap().success);
    let mut catch_up = probe(6);
    catch_up.entries = (1..=6).map(|index| RaftLogEntry {
        term: 2,
        index,
        shard_id: SHARD,
        leader_time_ms: 1,
        command: Command::StringSet { key: "late".into(), value: vec![index as u8] },
    }).collect();
    let last = catch_up.entries.pop().unwrap();
    assert!(cluster.receive_append_entries(catch_up).unwrap().success);
    assert!(cluster.read_index(2).is_err());
    let mut finish = probe(6);
    finish.prev_log_index = 5;
    finish.prev_log_term = 2;
    finish.entries.push(last);
    assert!(cluster.receive_append_entries(finish).unwrap().success);
    assert_eq!(cluster.read_index(2).unwrap().read_index, 6);
    assert!(cluster.read_from_replica(2, get()).is_ok());
}

#[test]
fn old_term_suffix_cannot_be_read_as_an_empty_committed_prefix() {
    let cluster = RaftCluster::new_single_shard(SHARD, [1, 2, 3]);
    cluster.set_local_node_id(2);
    let old = RaftLogEntry {
        index: 1, term: 1, shard_id: SHARD, leader_time_ms: 1,
        command: Command::StringSet { key: "prior".into(), value: vec![9] },
    };
    let mut request = AppendEntriesRequest {
        rpc: None, shard_id: SHARD, term: 2, leader_id: 1, target_id: 2,
        prev_log_index: 0, prev_log_term: 0, entries: vec![old], leader_commit: 0,
    };
    let get = || Command::StringGet { key: "prior".into() };
    assert!(cluster.receive_append_entries(request.clone()).unwrap().success);
    assert!(cluster.read_index(2).is_err());
    assert!(cluster.read_from_replica(2, get()).is_err());
    request.prev_log_index = 1;
    request.prev_log_term = 1;
    request.entries = vec![RaftLogEntry {
        index: 2, term: 2, shard_id: SHARD, leader_time_ms: 2,
        command: Command::LeaderEstablish,
    }];
    assert!(cluster.receive_append_entries(request.clone()).unwrap().success);
    assert!(cluster.read_batch_from_replica(2, vec![get()]).is_err());
    request.prev_log_index = 2;
    request.prev_log_term = 2;
    request.entries.clear();
    request.leader_commit = 2;
    assert!(cluster.receive_append_entries(request).unwrap().success);
    assert_eq!(cluster.read_index(2).unwrap().read_index, 2);
    assert!(cluster.read_from_replica(2, get()).is_ok());
}

#[test]
fn new_leader_cannot_read_before_resolving_inherited_suffix() {
    let cluster = RaftCluster::new_single_shard(SHARD, [1, 2, 3]);
    cluster.set_local_node_id(2);
    let request = AppendEntriesRequest {
        rpc: None, shard_id: SHARD, term: 2, leader_id: 1, target_id: 2,
        prev_log_index: 0, prev_log_term: 0, leader_commit: 0,
        entries: vec![RaftLogEntry {
            index: 1, term: 2, shard_id: SHARD, leader_time_ms: 1,
            command: Command::StringSet { key: "inherited".into(), value: vec![4] },
        }],
    };
    assert!(cluster.receive_append_entries(request).unwrap().success);
    let vote = cluster.prepare_campaign(2).unwrap();
    assert!(cluster.conclude_campaign(2, vote.term, 2).unwrap());
    assert!(cluster.is_local_leader(2));
    let get = || Command::StringGet { key: "inherited".into() };
    assert!(cluster.read_index(2).is_err());
    assert!(cluster.try_read_point_from_ready_leader(2, get()).is_err());
    assert!(cluster.read_from_replica(2, get()).is_err());
    assert!(cluster.read_batch_from_replica(2, vec![get()]).is_err());
}

#[test]
fn handoff_wait_tracks_local_commit_instead_of_successor_progress() {
    let cluster = RaftCluster::new_single_shard(SHARD, [1, 2, 3]);
    cluster.set_local_node_id(1);
    {
        let mut inner = cluster.inner.write().unwrap();
        inner.leader_id = 2;
        inner.nodes.get_mut(&2).unwrap().commit_index = 1;
    }
    assert!(!cluster.wait_for_quorum_commit(1, std::time::Duration::ZERO));
    {
        let mut inner = cluster.inner.write().unwrap();
        inner.nodes.get_mut(&1).unwrap().commit_index = 1;
        inner.nodes.get_mut(&2).unwrap().commit_index = 0;
    }
    assert!(cluster.wait_for_quorum_commit(1, std::time::Duration::ZERO));
}

#[test]
fn handoff_wakes_waiters_when_every_pending_slot_was_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = RaftCluster::new_single_shard(SHARD, [1, 2, 3]);
    cluster.set_local_node_id(1);
    let term = cluster.hard_state(1).unwrap().current_term;
    let entry = |term| RaftLogEntry {
        term,
        index: 1,
        shard_id: SHARD,
        leader_time_ms: 1,
        command: Command::StringSet {
            key: "replaced".into(),
            value: vec![term as u8],
        },
    };
    {
        let mut inner = cluster.inner.write().unwrap();
        append_entry(inner.nodes.get_mut(&1).unwrap(), entry(term));
        inner.response_waiters.insert((term, 1));
        inner.wal = Some(LocalRaftWal::new(dir.path().join("wal")));
    }
    let epoch = || *cluster.commit_signal.0.lock().unwrap();
    let before = epoch();
    let mut append = AppendEntriesRequest {
        rpc: None,
        shard_id: SHARD,
        target_id: 1,
        leader_id: 2,
        term: term + 1,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![entry(term + 1)],
        leader_commit: 0,
    };
    assert!(cluster.receive_append_entries(append.clone()).unwrap().success);
    assert_eq!(epoch(), before);
    append.leader_commit = 1;
    assert!(cluster.receive_append_entries(append).unwrap().success);
    assert_ne!(epoch(), before);
    let mut inner = cluster.inner.write().unwrap();
    assert!(inner.pending_responses.is_empty());
    assert!(matches!(
        inner.finish_pipeline_proposal((term, 1), true),
        Err(RaftError::ProposalSuperseded { index: 1, .. })
    ));
    assert!(inner.response_waiters.is_empty());
}

#[test]
fn former_leader_only_answers_matching_waiters_after_local_commit_persistence() {
    for fail in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let cluster = RaftCluster::new_single_shard(SHARD, [1, 2, 3]);
        cluster.set_local_node_id(1);
        let term = cluster.hard_state(1).unwrap().current_term;
        let entry = |index, term| RaftLogEntry {
            term,
            index,
            shard_id: SHARD,
            leader_time_ms: 1,
            command: Command::StringSet {
                key: format!("handoff-{index}"),
                value: vec![term as u8],
            },
        };
        {
            let mut inner = cluster.inner.write().unwrap();
            let old = inner.nodes.get_mut(&1).unwrap();
            append_entry(old, entry(1, term));
            append_entry(old, entry(2, term));
            inner.response_waiters.extend([(term, 1), (term, 2)]);
            let path = dir.path().join("wal");
            if fail {
                fs::write(&path, b"blocked").unwrap();
            }
            inner.wal = Some(LocalRaftWal::new(path));
        }
        let result = cluster.receive_append_entries(AppendEntriesRequest {
            rpc: None,
            shard_id: SHARD,
            target_id: 1,
            leader_id: 2,
            term: term + 1,
            prev_log_index: 1,
            prev_log_term: term,
            entries: vec![entry(2, term + 1)],
            leader_commit: 2,
        });
        let mut inner = cluster.inner.write().unwrap();
        assert_eq!(inner.nodes[&1].applied_index, 2);
        if fail {
            assert!(matches!(result, Err(RaftError::Wal(_))));
            assert!(inner.pending_responses.is_empty());
            assert!(inner.last_durable_fingerprint.is_empty());
        } else {
            assert!(result.unwrap().success);
            assert!(inner.finish_pipeline_proposal((term, 1), true).is_ok());
        }
        assert!(matches!(
            inner.finish_pipeline_proposal((term, 2), true),
            Err(RaftError::ProposalSuperseded {
                index: 2,
                proposal_term,
                committed_term,
            }) if proposal_term == term && committed_term == term + 1
        ));
        assert!(inner.pending_responses.is_empty());
    }
}

#[test]
fn raft_wal_coalesce_requires_a_completed_barrier() {
    for deployed in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let cluster = RaftCluster::new_single_shard_with_wal(
            dir.path(), SHARD, [1, 2, 3], RaftConfig::default(),
        ).unwrap();
        if deployed {
            cluster.set_local_node_id(1);
        }
        let mut inner = cluster.inner.write().unwrap();
        inner.last_durable_fingerprint.clear();
        let expected = if deployed { 1 } else { 3 };
        let first = inner.stage_configured_wal().unwrap();
        assert_eq!(first.len(), expected);
        // Simulate the gap between staging and finishing outside the cluster lock.
        let retry = inner.stage_configured_wal().unwrap();
        assert_eq!(retry.len(), expected, "unflushed bytes cannot satisfy a retry");
        // A flush for the first ticket can cover both writes on the same file.
        inner.finish_staged_wal(first).unwrap();
        assert!(inner.stage_configured_wal().unwrap().is_empty());
        inner.finish_staged_wal(retry).unwrap();
        assert!(inner.stage_configured_wal().unwrap().is_empty());
    }
}
