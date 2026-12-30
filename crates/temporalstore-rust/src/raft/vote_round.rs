// SPDX-License-Identifier: Apache-2.0
//! Timer election RPCs. A silent minority must not hold up a reachable quorum.
use super::{RaftNodeId, VoteRequest, VoteResponse};
use std::collections::BTreeSet;
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct VoteRound {
    // Bound lingering calls across elections, even if transport retries outlive a round.
    busy: Arc<Mutex<BTreeSet<RaftNodeId>>>,
}

struct Pending(Arc<Mutex<BTreeSet<RaftNodeId>>>, RaftNodeId);

impl Drop for Pending {
    fn drop(&mut self) {
        self.0.lock().unwrap().remove(&self.1);
    }
}

impl VoteRound {
    pub(super) fn collect(
        &self,
        template: VoteRequest,
        peers: &[RaftNodeId],
        budget: Duration,
        request: impl Fn(VoteRequest) -> Option<VoteResponse> + Clone + Send + 'static,
        quorum: impl Fn(&BTreeSet<RaftNodeId>) -> bool,
        higher: impl Fn(u64) + Clone + Send + 'static,
    ) -> (BTreeSet<RaftNodeId>, u64) {
        let start = Instant::now();
        let mut grants = BTreeSet::from([template.candidate_id]);
        let term = template.term;
        if quorum(&grants) {
            return (grants, term);
        }
        // Each round owns its own receiver. Late votes cannot count in another term.
        let (tx, rx) = mpsc::channel();
        for &id in peers {
            if id == template.candidate_id || !self.busy.lock().unwrap().insert(id) {
                continue;
            }
            let pending = Pending(self.busy.clone(), id);
            let tx = tx.clone();
            let request = request.clone();
            let higher = higher.clone();
            let vote = VoteRequest {
                target_id: id,
                ..template.clone()
            };
            let probe = vote.pre_vote;
            // A spawn failure counts as a missing vote and releases the pending slot.
            let _ = std::thread::Builder::new()
                .name("raft-vote".into())
                .spawn(move || {
                    let response = request(vote);
                    // Release before publishing the grant so the real vote can follow immediately.
                    drop(pending);
                    if let Some(response) = response {
                        if !probe && response.term > term {
                            // The timer may already have won and dropped its receiver.
                            higher(response.term);
                        }
                        let _ = tx.send((id, response));
                    }
                });
        }
        drop(tx);
        while let Ok((id, response)) = rx.recv_timeout(budget.saturating_sub(start.elapsed())) {
            if !template.pre_vote && response.term > term {
                return (grants, response.term);
            }
            if response.vote_granted && (template.pre_vote || response.term == term) {
                grants.insert(id);
                if quorum(&grants) {
                    break;
                }
            }
        }
        (grants, term)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vote(pre_vote: bool) -> VoteRequest {
        VoteRequest {
            rpc: None,
            shard_id: 1,
            term: 3,
            candidate_id: 2,
            target_id: 0,
            last_log_index: 1,
            last_log_term: 2,
            pre_vote,
        }
    }

    fn yes(term: u64) -> Option<VoteResponse> {
        Some(VoteResponse {
            term,
            vote_granted: true,
            reject_reason: None,
        })
    }

    #[test]
    fn silent_peer_cannot_hold_quorum_or_hide_late_higher_term() {
        let round = VoteRound::default();
        let (release, wait) = mpsc::channel();
        let wait = Arc::new(Mutex::new(wait));
        let (report, terms) = mpsc::channel();
        let (grants, term) = round.collect(
            vote(false),
            &[1, 3],
            Duration::from_secs(2),
            move |req| {
                if req.target_id == 1 {
                    wait.lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(5))
                        .unwrap();
                    return Some(VoteResponse {
                        term: 9,
                        vote_granted: false,
                        reject_reason: None,
                    });
                }
                yes(3)
            },
            |ids| ids.len() >= 2,
            move |term| report.send(term).unwrap(),
        );
        assert_eq!(grants, BTreeSet::from([2, 3]));
        assert_eq!(term, 3);
        assert!(round.busy.lock().unwrap().contains(&1));
        release.send(()).unwrap();
        assert_eq!(terms.recv_timeout(Duration::from_secs(2)).unwrap(), 9);
    }

    #[test]
    fn joint_quorum_and_stale_replies() {
        let round = VoteRound::default();
        let joint = |ids: &BTreeSet<u64>| ids.contains(&1) && ids.contains(&3);
        let (grants, _) = round.collect(
            vote(true),
            &[1, 3],
            Duration::from_secs(2),
            |_| yes(2),
            joint,
            |_| unreachable!(),
        );
        assert!(joint(&grants));
        let (grants, _) = round.collect(
            vote(false),
            &[1, 3],
            Duration::from_secs(2),
            |req| yes(if req.target_id == 3 { 2 } else { 3 }),
            joint,
            |_| unreachable!(),
        );
        assert_eq!(grants, BTreeSet::from([1, 2]));
        assert!(!joint(&grants));
    }
}
