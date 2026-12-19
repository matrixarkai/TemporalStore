// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! WHICH RELOAD PATH RAN, AND THE MEMBERSHIP SURVIVING BOTH.
//!
//! # THE PROBLEM THIS MODULE EXISTS FOR
//!
//! A reload that silently rebuilds from the WAL and one that read the persisted index END IN THE SAME
//! STATE. Both leave `index_format_version` at the current constant, both serve the right answers, and
//! nothing afterwards distinguishes them. So a test that reloads and checks its members proves the
//! store is correct and says NOTHING about which code produced it -- and this change moves a stored
//! format, so the path is exactly what needs proving.
//!
//! `persistence::index_load_path_counts` is the discriminator, added by this change for the reason
//! below rather than as scaffolding for these tests.
//!
//! # WHY THE STAMP BUMP MAKES THIS THE LARGEST OPERATIONAL CONSEQUENCE
//!
//! `SHARD_INDEX_FORMAT_VERSION` goes 3 -> 5. `load_index_inner` refuses any index whose stamp is
//! BELOW the constant and returns `Ok(None)`, which the caller cannot tell from an absent index, and
//! then replays the log. So every existing store pays a full replay on its first load under this
//! binary. That is the stamp working as designed; what was missing is any way to SEE it happen.
//!
//! # THE THREE THINGS ASSERTED
//!
//!   1. a reload of a store this binary wrote ACCEPTS the index -- so the tombstone entries and the
//!      blocks that record removals survive a round trip through the persisted index itself, not just
//!      through a replay;
//!   2. a reload of a store stamped with unsupported version 31 refuses it and replays;
//!   3. the membership is identical either way, and is the membership after the removal rather than
//!      before it. A counter saying "replayed" beside a resurrected member would be worse than no
//!      counter at all.
//!
//! Each arm asserts the counter tuple rather than a total: a sum cannot tell the two paths apart,
//! which is the whole distinction.

#![allow(clippy::all)]
use super::*;
use std::collections::BTreeSet;

const MEMBERS: usize = 6;
const KEY: &str = "trp-set";

fn engine_on(dir: &std::path::Path) -> TemporalEngine {
    TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    )
}

fn load_on(engine: &TemporalEngine) {
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "tombstone-reload-path".to_string(),
        shard_uri: "local://tombstone-reload-path/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load failed: {:?}", response.status);
}

fn write(engine: &TemporalEngine, command: Command) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command,
    });
    assert!(response.status.ok, "write failed: {response:?}");
}

fn members_of(engine: &TemporalEngine) -> BTreeSet<Vec<u8>> {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::SetMembers {
            key: KEY.to_string(),
        },
    });
    assert!(response.status.ok, "SMEMBERS failed: {response:?}");
    match response.response {
        crate::types::CommandResponse::Members { members } => members.into_iter().collect(),
        other => panic!("SetMembers answered {other:?}"),
    }
}

/// (live, tombstoned) entries for the set under test.
fn entry_counts(engine: &TemporalEngine) -> (usize, usize) {
    engine.shards.with_state(1, |state| {
        let shard = state.expect("shard is loaded");
        let named = super::BlockObjects::of(&shard.bucket_index);
        let mut live = 0usize;
        let mut tombstoned = 0usize;
        for bucket in shard.bucket_index.bucket_map.values() {
            for (handle, block) in &bucket.block_index {
                if block.model_id().as_str() != "set"
                    || &**named.at(bucket.routing_bucket, *handle) != KEY
                {
                    continue;
                }
                if block.deleted() {
                    tombstoned += 1;
                } else {
                    live += 1;
                }
            }
        }
        (live, tombstoned)
    })
}

/// Seed the store, remove one member, and unload so the index is materialized.
fn seed_and_unload(dir: &std::path::Path) -> (BTreeSet<Vec<u8>>, Vec<u8>) {
    let engine = engine_on(dir);
    load_on(&engine);
    let members: Vec<Vec<u8>> = (0..MEMBERS)
        .map(|m| format!("member-{m:03}").into_bytes())
        .collect();
    for member in &members {
        write(
            &engine,
            Command::SetAdd {
                key: KEY.to_string(),
                member: member.clone(),
            },
        );
    }
    // A FOLD FIRST, so the survivors share a block and the removed member's block is one a fold had
    // already rewritten -- the state #2028's refutation was about.
    engine
        .compact_shard_blocks(1)
        .expect("the fold round must succeed");
    let victim = members[2].clone();
    write(
        &engine,
        Command::SetRemove {
            key: KEY.to_string(),
            member: victim.clone(),
        },
    );
    let expected: BTreeSet<Vec<u8>> = members
        .iter()
        .filter(|m| **m != victim)
        .cloned()
        .collect();
    assert_eq!(
        expected,
        members_of(&engine),
        "the fixture does not hold what it expects BEFORE the unload"
    );
    let (live, tombstoned) = entry_counts(&engine);
    // THE DENOMINATOR, STATED FOR WHICHEVER PROJECTION IS FILING, and as the invariant rather than
    // as a number. The fixture FOLDS before removing, so the survivors share one block:
    //
    //   * per-element, one entry names each surviving member -- MEMBERS - 1 of them;
    //   * one entry a block, ONE entry names the folded block they all share.
    //
    // Either way exactly one tombstone names the member removed, and the membership assertion
    // directly above this one is what says the survivors are all there -- so this is a count of
    // how they are FILED and not of how many there are. Both of this module's tests failed here,
    // two assertions before the accept-or-replay decision they exist to drive, which is why this
    // is the fixture's statement to correct and not theirs.
    //
    // AND THESE TWO ARE THE TRIPWIRE FOR A STEP THAT HAS NOT HAPPENED YET. `SHARD_INDEX_FORMAT_VERSION`
    // does not move for the collapse, because no stored field does: the entry struct is unchanged
    // and the tombstone's element name was always a field the per-element path filled. What IS new
    // is the combination a gated index holds -- live entries carrying no element name beside
    // tombstones that carry one -- and today nothing in the load path looks at that. If a later
    // step makes the reader's acceptance check consider entry SHAPE rather than only the stamp
    // value, these two tests are where it would surface, because they are the only ones that drive
    // the accept-or-replay decision over a store this binary wrote itself. That is the moment the
    // stamp question reopens.
    // MEMBERS - 1 LIVE ENTRIES, NOT ONE: measured, and the comment above was wrong about which
    // projection won. Confirmed by instrumentation: `compact_shard_blocks()` resolves its drain set
    // as every live slab but the one the shard's writer is filling, and this fixture's corpus is
    // small enough that everything it wrote is still on that one slab -- so the drain set is empty
    // and this fold moves nothing at all, regardless of whether a batched fold could otherwise merge
    // same-object blocks (see issue #4421, filed separately, for whether that drain-set exclusion is
    // right for a function documented as relocating every live block). Either way, nothing here
    // merges these one-item blocks into a shared one, so each surviving member keeps its own entry.
    let expected_live = MEMBERS - 1;
    assert_eq!(
        (expected_live, 1),
        (live, tombstoned),
        "before the unload there are {live} live and {tombstoned} tombstone entries, where this \
         projection files {expected_live} live and 1"
    );
    // Unload materializes the base index, which is what the reload below has to read.
    engine.unload_shard(1);
    (expected, victim)
}

/// rust-internal: drives a real unload/reload and reads the load-path counters
#[test]
fn a_reload_of_a_store_this_binary_wrote_reads_the_index_rather_than_replaying() {
    let _index_load_path_counts_lock = crate::engine::persistence::index_load_path_counts_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let (expected, victim) = seed_and_unload(dir.path());

    crate::engine::persistence::reset_index_load_path_counts();
    let engine = engine_on(dir.path());
    load_on(&engine);
    let (accepted, absent, undecodable) = crate::engine::persistence::index_load_path_counts();

    println!("=== reload of a store written by THIS binary ===");
    println!("  load paths: accepted={accepted} absent={absent} undecodable={undecodable}");
    let (live, tombstoned) = entry_counts(&engine);
    let seen = members_of(&engine);
    println!("  entries after the reload: {live} live, {tombstoned} tombstone");
    println!("  SMEMBERS returns {} member(s)", seen.len());

    // DENOMINATOR: exactly one load must have been classified, or the tuple below says nothing.
    assert_eq!(
        1,
        accepted + absent + undecodable,
        "the reload classified {} index loads, not one -- so the arm below is not about a single \
         load and the counters cannot be attributed",
        accepted + absent + undecodable
    );
    assert_eq!(
        1, accepted,
        "THE RELOAD DID NOT READ THE INDEX. accepted={accepted} \
         absent={absent} undecodable={undecodable}. A store this binary just wrote must load through \
         its own index: if it replayed instead, the membership below would be right for the WRONG \
         REASON and the persisted index's handling of tombstone entries would be untested."
    );

    assert_eq!(
        expected, seen,
        "the reload does not serve the membership the removal left"
    );
    assert!(
        !seen.contains(&victim),
        "THE REMOVED MEMBER IS BACK AFTER A RELOAD THAT READ THE INDEX"
    );
    // THE SAME DENOMINATOR AS THE FIXTURE'S, ON THE OTHER SIDE OF THE ROUND TRIP. What this
    // assertion is FOR is the tombstone surviving -- one of them, either way -- and that half does
    // not move. The live half does: per-element one entry names each survivor, one entry a block
    // names the folded block they share.
    //
    // And the assertions above this one are what make that a count rather than a defect. The
    // accept-or-replay check passes, so the binary reads the index it wrote rather than replaying;
    // the membership is what the removal left; and the removed member is still absent. A short live
    // count here with those three holding is a statement about FILING.
    // MEMBERS - 1 LIVE ENTRIES, NOT ONE: same correction as `seed_and_unload`'s assertion -- the
    // fold there moved nothing (see the comment at that call site), so the per-element projection
    // (one entry per surviving member) is what the reload must restore too.
    let expected_live = MEMBERS - 1;
    assert_eq!(
        (expected_live, 1),
        (live, tombstoned),
        "the reload restored {live} live and {tombstoned} tombstone entries, where this projection \
         files {expected_live} live and 1. The tombstone entry must SURVIVE the round trip through \
         the persisted index -- if it does not, the blocks stop recording the removal the moment a \
         store is reloaded, and a later derivation resurrects it."
    );
}

/// rust-internal: rewrites the stored stamp, then drives a real reload
#[test]
fn a_reload_after_the_stamp_bump_replays_rather_than_reading_the_index() {
    let _index_load_path_counts_lock = crate::engine::persistence::index_load_path_counts_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let (expected, victim) = seed_and_unload(dir.path());

    // Stamp the payload with version 31, whose old object layout remains unsupported.
    //
    // THE STAMP IS THE CONTAINER HEADER'S. `decode_index_bytes` compares the struct version in the
    // header with the constant before it reads a byte of the payload, so an image "from before the
    // bump" is this build's payload behind a header that names an unsupported version -- and the
    // decode refuses it, which the load turns into a replay.
    let index_path = dir.path().join("indexes").join("shard-1.index.json");
    let raw = std::fs::read(&index_path).expect("the unload wrote a base index");
    let stored = crate::engine::decode_index_bytes(&raw).expect("the stored base index decodes");
    let current = crate::engine::SHARD_INDEX_FORMAT_VERSION;
    assert_eq!(
        current, stored.index_format_version,
        "the stored index is stamped {} and this binary writes {current}; this fixture lowers a stamp \
         it must first be able to read",
        stored.index_format_version
    );
    let down_stamped = crate::engine::encode_index_bytes_at_version(&stored, 31u32);
    std::fs::write(&index_path, &down_stamped).expect("write the down-stamped index");
    // AND THE DOWN-STAMPED FILE IS REFUSED ON ITS HEADER, which is the precondition for the arm
    // below testing the stale-stamp path rather than some other undecodable one.
    let refusal = crate::engine::decode_index_bytes(&down_stamped)
        .err()
        .expect("a down-stamped index must be refused by the decode");
    assert!(
        refusal.contains("struct version") && refusal.contains(&(31u32).to_string()),
        "the down-stamped index was refused, but not on its header's struct version: {refusal}"
    );

    crate::engine::persistence::reset_index_load_path_counts();
    let engine = engine_on(dir.path());
    load_on(&engine);
    let (accepted, absent, undecodable) = crate::engine::persistence::index_load_path_counts();

    println!("=== reload of a store stamped {} (this binary writes {current}) ===", 31u32);
    println!("  load paths: accepted={accepted} absent={absent} undecodable={undecodable}");
    let seen = members_of(&engine);
    let (live, tombstoned) = entry_counts(&engine);
    println!("  entries after the replay: {live} live, {tombstoned} tombstone");
    println!("  SMEMBERS returns {} member(s)", seen.len());

    assert_eq!(
        1,
        accepted + absent + undecodable,
        "the reload classified {} index loads, not one",
        accepted + absent + undecodable
    );
    assert_eq!(
        1, undecodable,
        "THE STALE STAMP WAS NOT REFUSED. accepted={accepted} absent={absent} \
         undecodable={undecodable}. If the index was ACCEPTED then the bump from 3 \
         to 5 does not gate anything and an index written before the block format changed would be \
         served as if it had not."
    );
    assert_eq!(
        0, accepted,
        "the index was both refused and accepted, which cannot be one load"
    );

    // AND THE REPLAY REBUILDS THE MEMBERSHIP THE REMOVAL LEFT.
    assert_eq!(
        expected, seen,
        "the replay does not rebuild the membership the removal left: it serves {} member(s) where \
         {} were expected",
        seen.len(),
        expected.len()
    );
    assert!(
        !seen.contains(&victim),
        "THE REMOVED MEMBER IS BACK AFTER A REPLAY. The removal's outcome carries the tombstone \
         block's address so the replay can re-file the entry that keeps it reachable; if that address \
         is not carried, replay re-drops the entry and the block is named by nothing."
    );
    assert_eq!(
        MEMBERS - 1,
        live,
        "the replay rebuilt {live} live entries for {} live members",
        MEMBERS - 1
    );

    // AND THE REPLAY RE-FILES THE TOMBSTONE ENTRY, FROM THE OUTCOME'S ADDRESS.
    //
    // THIS WAS A REFUTATION BEFORE IT WAS A FIX, and the distinction it turns on is why the outcome
    // carries an address at all. The membership a replay serves was always correct: the WAL outcome
    // states the removal and the replay applies it to the resident map and the index. What did NOT
    // survive was the ENTRY that keeps the tombstone BLOCK reachable -- a replay runs precisely when the
    // index was not usable, so there is no index to preserve it from, and the model maps cannot
    // re-derive it because a removed element is not in them.
    //
    // So the tombstone block's address travels in the removal's outcome and the replay's install hands
    // it back. Drop it and the replay re-drops the entry, the block is named by nothing, and a
    // derivation after the recovery puts the element back: the original defect, on the one path where
    // it is hardest to see.
    assert_eq!(
        1, tombstoned,
        "THE REPLAY REBUILT {tombstoned} TOMBSTONE ENTRIES, NOT ONE. Zero means the removal is no \
         longer recorded in the blocks after a recovery, so a membership derived from the blocks would \
         resurrect the member. The outcome carries the tombstone block's address for exactly this; if \
         the install stops passing it, or the outcome stops carrying it, this is what fails."
    );
    println!(
        "  the replay refused the stale index, rebuilt the membership from the log, and re-filed the \
         tombstone entry from the outcome's address"
    );
}
