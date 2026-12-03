// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Four expiry decisions on the command layer that nothing was watching.
//!
//! A mutation audit of this layer scored 7 killed out of 18 attempted -- the lowest of the nine
//! element names it covered. Four of the survivors are guarded here. They are four separate
//! claims, in four tests, because a single test that fires for any of them says nothing about
//! which one it was watching.
//!
//! WHAT THE FOUR HAVE IN COMMON. Every one of them is invisible to the command's own ANSWER.
//! `TTL` replies -2 whether or not the collection was recorded; `PERSIST` replies 0 down both
//! branches; `EXPIRE key 0` replies 1 whether the key was discarded or merely given a deadline
//! of now; and a key whose deadline is exactly the current instant reads as absent either way
//! a millisecond later. So each test below asks the SHARD, not the reply -- and asks it before
//! anything else has had a chance to expire the key lazily.
//!
//! WHICH ENTRY POINT, AND WHY. All four go through `engine.execute`, not `execute_durable`.
//! That is a deliberate choice and not the default one: production reads reach
//! `execute_read_only_fast_path`, which only `execute_durable` can enter, and a test through
//! `execute` cannot see it. None of the four sites is on that fast path. Two of them
//! (`CommonTtl`, `CommonPersist`) are arms of `execute_on_shard`, which the fast path never
//! reaches because it answers before dispatch; one is in the RESP layer above the engine
//! entirely; and one is in `validate_command_preconditions`, which runs on the shared path
//! ahead of the fast-path check and is reached identically by both routes. `execute` is
//! therefore the narrower route that still contains all four, and going through
//! `execute_durable` would add a storage override that none of these claims is about.

#![allow(clippy::all)]
use super::*;

use crate::redis::{execute_redis_command, RespValue};

/// Drive one RESP command against a live engine on shard 1, through `engine.execute`.
fn resp(engine: &TemporalEngine, args: &[&str]) -> RespValue {
    let argv: Vec<Vec<u8>> = args.iter().map(|arg| arg.as_bytes().to_vec()).collect();
    execute_redis_command(argv, 1, |command| {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command,
        });
        if response.status.ok {
            Ok(response.response)
        } else {
            Err(response.status.message.clone())
        }
    })
}

/// Arm a deadline in the past WITHOUT letting any command collect the key on the way in.
///
/// Going through `EXPIRE` would run the very arms under test and answer the question there
/// instead; sleeping past a short deadline would make the test a race. This writes the
/// deadline straight into the shard, which is what the clock would have produced anyway.
fn backdate(engine: &TemporalEngine, key: &str) {
    engine.shards.with_state_mut(1, |shard| {
        let shard = shard.expect("shard 1 is loaded");
        let past = crate::engine::resolve_now_ms().saturating_sub(60_000);
        crate::engine::set_expiry(shard, key.to_string(), past);
    })
}

/// Live blocks accounted for, and whether this routing bucket retains an owner entry.
/// A deletion-only pending owner is not a live block.
fn index_state(engine: &TemporalEngine, key: &str) -> (usize, bool) {
    engine.shards.with_state(1, |shard| {
        let shard = shard.expect("shard 1 is loaded");
        let bucket = crate::engine::block_routing_bucket(key, 0, u32::MAX);
        (
            // BOTH HOMES. An object's refs live in its slot row where it has one, so counting the
            // lookup alone reads ZERO for a shard of strings -- which is what this helper did, and the
            // denominator below went to 0 while the writes were registering perfectly well.
            shard.bucket_index.objects_naming_blocks(),
            shard.bucket_index.bucket_map.contains_key(&bucket),
        )
    })
}

/// What the SHARD holds for a key: (the record is still there, a deadline is still recorded).
fn shard_state(engine: &TemporalEngine, key: &str) -> (bool, bool) {
    engine.shards.with_state(1, |shard| {
        let shard = shard.expect("shard 1 is loaded");
        (
            shard.strings().contains_key(key),
            shard.expires_at_ms().contains_key(key),
        )
    })
}

/// Forget which objects are waiting to be written out, so the next command's marking is the
/// only thing the count below can be measuring. A dump does exactly this when it completes.
fn forget_pending_writes(engine: &TemporalEngine) -> usize {
    engine.shards.with_state_mut(1, |shard| {
        let shard = shard.expect("shard 1 is loaded");
        shard.dirty_objects.clear();
        shard.dirty_objects.len()
    })
}

/// How many objects are marked as needing a write, and whether this key is one of them.
fn pending_writes(engine: &TemporalEngine, key: &str) -> (usize, bool) {
    engine.shards.with_state(1, |shard| {
        let shard = shard.expect("shard 1 is loaded");
        (
            shard.dirty_objects.len(),
            shard.dirty_objects.contains(key),
        )
    })
}

// =====================================================================================
// ONE: a `TTL` HIDES an expired key; the periodic round that collects it maintains the index.
// =====================================================================================

/// `TTL` on a key whose deadline has passed answers -2 and removes nothing: a read hides an
/// expired key, and only the periodic expirer (or a write) removes it. The round that does must
/// maintain the block index and keep the pending deletion it filed until durable completion.
///
/// SO THE CLAIM IS COUNTED, NOT ASSERTED AS A FLAG. It reads how many blocks the index accounts
/// for: unchanged across the read, and fallen by one across the collecting round.
///
/// THE CONTROL IS A SECOND KEY THAT IS STILL LIVE. Without it, an index that had been emptied
/// wholesale -- or a rebuild that dropped everything it touched -- would satisfy the claim and
/// look like a result.
///
/// Empty deleted ownership remains pending until successful durable completion. The block
/// denominator must fall immediately; its exact deletion authority must survive until then.
#[test]
fn a_ttl_hides_an_expired_key_and_the_collecting_round_maintains_the_block_index() {
    let _clock = crate::engine::ReplayClockGuard::enter(Some(100_000));
    let dir = tempfile::tempdir().unwrap();
    let open = || {
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        engine
    };
    let engine = open();
    engine.shards.with_state(1, |state| {
        let state = state.unwrap();
        assert_eq!(state.source_owner_range, Some(state.routing_range()), "fresh source must qualify actual filing");
    });

    // ---- DENOMINATOR: two records, two blocks, both accounted for -----------------------
    for key in ["ttl:collected", "ttl:live"] {
        assert_eq!(
            RespValue::SimpleString("OK".to_string()),
            resp(&engine, &["SET", key, "v"]),
            "DENOMINATOR: {key} has to be written before its block can be accounted for",
        );
    }
    let (blocks_before, collected_bucket_before) = index_state(&engine, "ttl:collected");
    let (_, live_bucket_before) = index_state(&engine, "ttl:live");
    assert_eq!(
        2, blocks_before,
        "DENOMINATOR: the index must account for the two blocks just written, and it \
         accounted for {blocks_before}. Every count below is a change from this one, so if \
         writes are not registering here there is nothing for the rest of the test to measure.",
    );
    assert!(
        collected_bucket_before && live_bucket_before,
        "DENOMINATOR: both keys' routing buckets must be in the bucket map before either can \
         be observed leaving it",
    );
    let collected_bucket = engine.routing_bucket_for_key(1, "ttl:collected");
    let live_bucket = engine.routing_bucket_for_key(1, "ttl:live");
    assert_ne!(collected_bucket, live_bucket, "the live control must be an independent owner");
    let initial = ttl_owner_authority(&engine, collected_bucket);
    assert!(initial.generation > 0 && initial.wal > 0);
    assert_eq!(initial.objects.len(), 1);
    assert!(initial.deleted_ids.is_empty() && !initial.deleted);
    let (records, truncated) = engine.wal_store.scan_decoded(1, 0, u64::MAX, 1 << 20).unwrap();
    assert!(!truncated);
    assert!(records.iter().any(|(_, record)| record.sequence == initial.wal
        && record.outcomes.iter().any(|item| item.object_key == "ttl:collected" && !item.deleted)),
        "the retained earliest claim must name an actual acknowledged write");

    let collected_bucket = engine.routing_bucket_for_key(1, "ttl:collected");
    assert_ne!(collected_bucket, engine.routing_bucket_for_key(1, "ttl:live"));
    let (object_id, generation, wal, index) = engine.shards.with_state(1, |state| {
        let node = state.unwrap().bucket_index.bucket_map.get(&collected_bucket).unwrap();
        assert_eq!(node.object_index.object_count(), 1);
        assert!(node.deleted_object_index.is_empty() && !node.deleted());
        (
            *node.object_index.iter().next().unwrap(),
            node.dirty_generation,
            node.first_dirty_wal_sequence,
            node.first_dirty_index_log_sequence,
        )
    });

    // Only one of them expires, and it expires without any command seeing it.
    backdate(&engine, "ttl:collected");

    // ---- THE READ: TTL hides the expired key and changes nothing -----------------------
    let wal_before_read = engine.write_ahead_log_store().cached_last_sequence(1);
    let owner_before_read = ttl_owner_authority(&engine, collected_bucket);
    assert_eq!(
        RespValue::Integer(-2),
        resp(&engine, &["TTL", "ttl:collected"]),
        "TTL on a key whose deadline has passed answers -2",
    );
    assert_eq!(
        (true, true),
        shard_state(&engine, "ttl:collected"),
        "a TTL is a read: the record and its deadline stay for the periodic expirer",
    );
    assert_eq!(
        (blocks_before, true),
        index_state(&engine, "ttl:collected"),
        "a TTL is a read: the index must account for exactly what it did before",
    );
    assert_eq!(
        ttl_owner_authority(&engine, collected_bucket),
        owner_before_read,
        "a read moved the owner",
    );
    assert_eq!(
        wal_before_read,
        engine.write_ahead_log_store().cached_last_sequence(1),
        "a read of an expired key wrote a log record",
    );

    // ---- THE COLLECTION: one periodic round removes it, and the index is maintained ----
    let report = engine
        .sweep_expired_records_for_maintenance(ShardExpirySweepRequest {
            shard_id: 1,
            max_hot_buckets_per_round: 100,
            max_cold_buckets_per_round: 0,
            load_cold_buckets: false,
        })
        .unwrap();
    assert_eq!(report.expired_records_removed, 1, "{report:?}");
    let (record, deadline) = shard_state(&engine, "ttl:collected");
    assert!(
        !record && !deadline,
        "the record must have left the shard, or the count below would be measuring nothing",
    );

    let (blocks_after, collected_bucket_after) = index_state(&engine, "ttl:collected");
    assert_eq!(
        1, blocks_after,
        "THE CLAIM: the index accounted for {blocks_before} blocks and must now account for 1, \
         and it accounts for {blocks_after}. A count that has not moved is a collection that \
         skipped index maintenance -- so the index still accounts for a block belonging to a \
         record that is no longer there, and reclaim will go on treating it as live.",
    );
    assert!(collected_bucket_after, "the empty owner still holds the uncompleted deletion");
    engine.shards.with_state(1, |state| {
        let node = state.unwrap().bucket_index.bucket_map.get(&collected_bucket).unwrap();
        assert!(node.dirty() && node.deleted());
        assert!(node.block_index.is_empty() && node.tombstone_elements.is_empty());
        assert_eq!(node.object_index.object_count(), 1);
        assert!(node.object_index.contains(&object_id));
        assert_eq!(node.deleted_object_index.object_count(), 1);
        assert!(node.deleted_object_index.contains(&object_id));
        assert!(node.dirty_generation >= generation && node.dirty_generation > 0);
        assert_eq!(node.first_dirty_wal_sequence, wal);
        assert_eq!(node.first_dirty_index_log_sequence, index);
    });
    let pending = ttl_owner_authority(&engine, collected_bucket);

    // ---- CONTROL: the live key's block is untouched -------------------------------------
    // Without this, an index that had simply been emptied would satisfy the claim above.
    let (_, live_bucket_after) = index_state(&engine, "ttl:live");
    assert!(
        live_bucket_after,
        "CONTROL: the key that has NOT expired must keep its routing bucket. It lost it, so \
         the maintenance is dropping live blocks rather than the collected one.",
    );
    assert_eq!(
        RespValue::Integer(-1),
        resp(&engine, &["TTL", "ttl:live"]),
        "CONTROL: a key with no deadline answers -1, not -2. A -2 here means the control key \
         was collected too and the claim above held for the wrong reason.",
    );
    let (blocks_control, _) = index_state(&engine, "ttl:live");
    assert_eq!(
        1, blocks_control,
        "CONTROL: a TTL that collects NOTHING must not change the count. It moved to \
         {blocks_control}, so the count falls on any TTL at all and says nothing about \
         collection.",
    );

    // Preserve the no-deadline control above, then arm a real future deadline to verify
    // the unrelated owner's full logical/TTL authority survives selected completion.
    let expiry = engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::CommonExpire { key: "ttl:live".into(), ttl_ms: 60_000 } });
    assert!(expiry.status.ok, "{:?}", expiry.status);
    assert_eq!(expiry.response, CommandResponse::Empty);
    let live_deadline = engine.shards.with_state(1, |state| {
        *state.unwrap().expires_at_ms().get("ttl:live").unwrap()
    });
    assert!(live_deadline > crate::engine::resolve_now_ms());
    let live_pending = ttl_owner_authority(&engine, live_bucket);
    assert_eq!(ttl_owner_authority(&engine, collected_bucket), pending,
        "unrelated live deadline writes must not reset pending deletion authority");

    // Publishing without the completion contract must not silently retire live accounting.
    let capture = engine.create_bucket_dump_manifest(1, [collected_bucket]).unwrap();
    engine.validate_bucket_dump_manifest(&capture).unwrap();
    assert_eq!(ttl_owner_authority(&engine, collected_bucket), pending);
    assert!(crate::engine::decode_index_bytes(&capture.index_bytes).unwrap()
        .bucket_index.bucket_map.contains_key(&collected_bucket));

    let completed = engine.create_bucket_dump_manifest_and_clear(1, [collected_bucket], true).unwrap();
    assert!(completed.wal_sequence >= pending.wal && completed.wal_sequence > 0);
    assert_eq!(completed.bucket_ids, vec![collected_bucket]);
    assert_eq!(completed.bucket_summaries.len(), 1);
    assert_eq!(completed.bucket_summaries[0].object_count, 0);
    assert_eq!(completed.live_block_refs, 0);
    assert!(completed.index_bytes.is_empty());
    let mut persisted = Vec::new();
    engine.index_log_store.for_each_bucket_dump_record(1, |record| {
        if record.routing_bucket == collected_bucket {
            persisted.push(record);
        }
    }).unwrap();
    assert_eq!(persisted.len(), 1, "completion must persist the selected deletion");
    let record = &persisted[0];
    assert_eq!(record.dumped_wal_sequence, completed.wal_sequence);
    assert!(record.items.is_empty());
    assert_eq!(record.key_states, vec![serde_json::json!({"key": "ttl:collected"})]);
    assert_eq!(index_state(&engine, "ttl:collected"), (1, false));
    assert_eq!(ttl_owner_authority(&engine, live_bucket), live_pending);
    engine.shards.with_state(1, |state| {
        let state = state.unwrap();
        assert_eq!(state.dirty_objects.bucket_count(collected_bucket), 0);
        assert_eq!(state.expires_at_ms().get("ttl:live"), Some(&live_deadline));
    });
    let read = engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::StringGet { key: "ttl:live".into() } });
    assert!(read.status.ok, "{:?}", read.status);
    assert_eq!(read.response, CommandResponse::Bytes { value: Some(b"v".to_vec()) });
    assert_eq!(shard_state(&engine, "ttl:collected"), (false, false));

    drop(engine);
    let reopened = open();
    assert_eq!(shard_state(&reopened, "ttl:collected"), (false, false));
    assert_eq!(shard_state(&reopened, "ttl:live"), (true, true));
    reopened.shards.with_state(1, |state| {
        assert_eq!(
            state.unwrap().expires_at_ms().get("ttl:live"),
            Some(&live_deadline),
        );
    });
}

// =====================================================================================
// TWO: a `PERSIST` that collects an expired key has to REPORT that it collected one.
// =====================================================================================

/// `PERSIST` on a key whose deadline has passed removes the record, and must say that it did.
///
/// THE LINE. `execute_on_shard`'s `CommonPersist` arm opens with
/// `if remove_if_expired(shard, &key)`. Weakening it to `if remove_if_expired(..) && false`
/// still runs the call -- the left side is evaluated before the right -- so the record still
/// leaves the shard. Execution then falls into the branch meant for a key that is still LIVE,
/// which finds nothing to clear, so `removed` stays false and the reply is
/// `Integer { value: 0 }`: the very same reply the taken branch gives. Nothing about the
/// answer moves. What moves is that the removal is no longer reported.
///
/// WHY THAT MATTERS HERE AND DIFFERENTLY FROM `TTL`. `CommonPersist` IS a write command and
/// DOES carry object keys, so an unreported removal skips the WAL append for the command and
/// leaves the object unmarked for the next write-out. The count below is the marking.
///
/// WHY NOTHING COULD HAVE GUARDED THIS BEFORE. This branch reported a mutation and staged no
/// record of what it had done, so it tripped the standing "changed the shard and recorded
/// nothing" check in every debug build: `SET k v PX 5`, wait, `PERSIST k` panicked on an
/// unmodified tree. A test could not stand here until that was fixed -- and the mutation
/// SUPPRESSED the panic, because a branch that reports nothing never reaches the check. That
/// is the whole reason this one survived: the honest tree crashed where the mutant ran clean.
///
/// THE CONTROL IS THE OTHER BRANCH. `PERSIST` on a key with a live deadline reports a mutation
/// too, by a route the mutation does not touch -- so it still passes under the mutant, and it
/// is what proves the count can see a marking at all.
#[test]
fn persist_on_a_key_whose_deadline_has_passed_reports_what_it_removed() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);

    for key in ["persist:collected", "persist:live"] {
        assert_eq!(
            RespValue::SimpleString("OK".to_string()),
            resp(&engine, &["SET", key, "v"]),
            "DENOMINATOR: {key} has to exist before PERSIST can do anything to it",
        );
    }
    backdate(&engine, "persist:collected");

    // ---- DENOMINATOR: the count starts at zero, so what it reaches is this command's ----
    let cleared = forget_pending_writes(&engine);
    assert_eq!(
        0, cleared,
        "DENOMINATOR: the pending-write set must start empty, and it held {cleared}. Without \
         this the seeding SET's own marking would satisfy the claim below.",
    );

    // ---- THE CLAIM -----------------------------------------------------------------------
    assert_eq!(
        RespValue::Integer(0),
        resp(&engine, &["PERSIST", "persist:collected"]),
        "PERSIST on a key whose deadline has passed answers 0: there was no live deadline to \
         remove. Both branches answer 0, which is why the count below is the test and this is \
         not.",
    );
    let (record, deadline) = shard_state(&engine, "persist:collected");
    assert!(
        !record && !deadline,
        "the record must have left the shard. It does so either way -- `remove_if_expired` \
         runs before the weakened condition is applied -- so this is a precondition for the \
         count, not the claim.",
    );

    let (pending, marked) = pending_writes(&engine, "persist:collected");
    assert!(
        marked,
        "THE CLAIM: the key the command removed must be marked for write-out, and it was not. \
         The removal went unreported, so the command's whole durability block was skipped: no \
         WAL entry was appended for it and nothing marks the object as changed. The record is \
         gone from memory and nothing durable says so.",
    );
    assert!(
        pending > 0,
        "and the pending-write count must have risen from 0; it reads {pending}",
    );

    // ---- CONTROL: the live-deadline branch still reports, and is not what was weakened ---
    let cleared = forget_pending_writes(&engine);
    assert_eq!(0, cleared, "CONTROL DENOMINATOR: the count is zeroed again");
    assert_eq!(
        RespValue::Integer(1),
        resp(&engine, &["EXPIRE", "persist:live", "3600"]),
        "CONTROL: arm a real deadline an hour out",
    );
    let cleared = forget_pending_writes(&engine);
    assert_eq!(0, cleared, "CONTROL DENOMINATOR: and zeroed once more");
    assert_eq!(
        RespValue::Integer(1),
        resp(&engine, &["PERSIST", "persist:live"]),
        "CONTROL: PERSIST on a key that really has a deadline answers 1",
    );
    let (pending_control, marked_control) = pending_writes(&engine, "persist:live");
    assert!(
        marked_control && pending_control > 0,
        "CONTROL: the live-deadline branch must mark its object too ({pending_control} \
         pending). This branch is untouched by the weakening above, so it is what shows the \
         count is capable of reporting a marking -- if it fails, the claim above proved \
         nothing.",
    );
    let (record_control, deadline_control) = shard_state(&engine, "persist:live");
    assert!(
        record_control && !deadline_control,
        "CONTROL: and the live key keeps its record while losing its deadline, which is what \
         PERSIST is for",
    );
}

// =====================================================================================
// THREE: `EXPIRE key 0` discards the key.
// =====================================================================================

/// A relative expiry of ZERO discards the key, exactly as a negative one does.
///
/// THE LINE. `expire_response` in the RESP layer opens with `if ttl <= 0 { discard_key_now(..) }`.
/// Narrowing it to `if ttl < 0` sends a zero down the ordinary path instead, as
/// `CommonExpire { ttl_ms: 0 }` -- a deadline of "now plus nothing".
///
/// WHY NO ANSWER CHANGES. Both routes reply 1. The discard replies 1 because the key was
/// there; the deadline-of-now replies 1 because the command was accepted. And both leave the
/// key unreadable, because a deadline equal to the instant has already passed, so the very
/// next `GET` collects it lazily and answers nil. A test written on the reply, or on a
/// following read, is satisfied by either.
///
/// WHAT ACTUALLY DIFFERS is the shard. A discard removes the record now. A deadline of now
/// leaves the record sitting in `strings` with an entry in `expires_at_ms`, waiting for
/// something to come and collect it -- so the key the caller asked to discard is still
/// occupying the store, and is still there to be resurrected by anything that clears its
/// deadline before a read arrives.
///
/// WHY ZERO AND NOT NEGATIVE. The existing guard on this surface covers `EXPIRE k -1` and the
/// absolute spellings. Zero is the only value the two comparisons disagree on, and no test
/// used it. The negative case is asserted below as the control that makes the claim mean
/// something.
///
/// THE TWO HALVES ARE COUNTED SEPARATELY. `EXPIRE` and `PEXPIRE` are two verbs through the one
/// function, and one combined "nothing survived" count reads full from whichever is fixed
/// first.
#[test]
fn a_relative_expiry_of_zero_discards_the_key() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);

    fn seed(engine: &TemporalEngine, key: &str) {
        assert_eq!(
            RespValue::SimpleString("OK".to_string()),
            resp(engine, &["SET", key, "v"]),
            "DENOMINATOR: {key} has to be there before a zero expiry can discard it",
        );
        let (record, _) = shard_state(engine, key);
        assert!(record, "DENOMINATOR: and the shard has to be holding it");
    }

    // ---- THE TWO HALVES, EACH COUNTED --------------------------------------------------
    let mut attempted = 0usize;
    let mut survivors = 0usize;
    let mut survivor_names: Vec<&str> = Vec::new();

    for (label, key, verb) in [
        ("EXPIRE with a relative time of zero", "zero:expire", "EXPIRE"),
        ("PEXPIRE with a relative time of zero", "zero:pexpire", "PEXPIRE"),
    ] {
        seed(&engine, key);
        attempted += 1;
        assert_eq!(
            RespValue::Integer(1),
            resp(&engine, &[verb, key, "0"]),
            "{label}: the key was there, so the reply is 1",
        );
        // THE SHARD IS ASKED FIRST AND THE ORDER IS LOAD-BEARING. `GET` and `PTTL` both run
        // lazy expiry, so either of them would collect the record this is trying to observe
        // and the claim would hold for the wrong reason.
        let (record, deadline) = shard_state(&engine, key);
        if record || deadline {
            survivors += 1;
            survivor_names.push(label);
        }
    }

    assert_eq!(
        2, attempted,
        "VACUITY FLOOR: both spellings must have been exercised, and only {attempted} were",
    );
    assert_eq!(
        0, survivors,
        "{survivors} of {attempted} zero-length expiries left the key in the shard: \
         {survivor_names:?}. A zero relative time is a request to discard the key now, and a \
         record still sitting in `strings` under a deadline of `now` is not a discarded key -- \
         it is a key waiting to be collected, which still occupies the store and is still \
         there for anything that clears its deadline to bring back. Every reply was 1 and \
         every following GET answers nil either way, so the shard is the only place this is \
         visible.",
    );

    // ---- CONTROL: a NEGATIVE time discards too, which is the already-guarded half --------
    // Without this, a discard that had stopped working entirely would be indistinguishable
    // from the two claims above passing.
    seed(&engine, "zero:negative");
    assert_eq!(
        RespValue::Integer(1),
        resp(&engine, &["EXPIRE", "zero:negative", "-1"]),
    );
    let (record, deadline) = shard_state(&engine, "zero:negative");
    assert!(
        !record && !deadline,
        "CONTROL: a negative relative time still discards. If this fails the discard is broken \
         outright and the claims above were not about zero at all.",
    );

    // ---- CONTROL: a POSITIVE time arms a deadline and KEEPS the record -------------------
    // This is what stops the fix from being "discard whatever you are given".
    seed(&engine, "zero:positive");
    assert_eq!(
        RespValue::Integer(1),
        resp(&engine, &["EXPIRE", "zero:positive", "3600"]),
    );
    let (record, deadline) = shard_state(&engine, "zero:positive");
    assert!(
        record && deadline,
        "CONTROL: an hour out must leave the record in place WITH a deadline recorded. This is \
         the denominator for both `!deadline` claims above: without it they would also hold if \
         the expiry index never recorded anything at all.",
    );

    // ---- CONTROL: zero on a key that is not there answers 0, not an error ----------------
    assert_eq!(
        RespValue::Integer(0),
        resp(&engine, &["EXPIRE", "zero:absent", "0"]),
        "CONTROL: discarding something already gone is a no-op that succeeded",
    );
}

// =====================================================================================
// FOUR: validation treats a deadline EQUAL to the instant as passed.
// =====================================================================================

/// A key whose stored deadline is exactly the current instant is already gone, and
/// `EXPIRE` on it must be refused rather than resurrect it.
///
/// THE LINE. `validate_command_preconditions` pre-checks `Command::CommonExpire` with
/// `*expires_at <= resolve_now_ms()`. Narrowing it to `<` changes the answer in exactly one
/// millisecond -- the one where the stored deadline equals the clock -- and in no other.
///
/// WHY IT IS NOT ALREADY COVERED. Inverting this comparison is killed by three tests, and the
/// boundary by none. There is a guard on the equal-to-the-instant boundary elsewhere on this
/// surface, but it is on the EXECUTOR's comparison in `remove_if_expired`. This is a second,
/// separate comparison, in a different function, reached earlier, and it decides something
/// else: not "collect this key" but "refuse this command". A guard on one says nothing about
/// the other, which is how a boundary can be guarded and still survive.
///
/// WHAT THE NARROWED COMPARISON DOES. Validation lets the command through, execution collects
/// the expired record on the way past, finds no record left to arm, and reports success -- so
/// the caller is told 1, "the deadline is set", about a key that no longer exists. The honest
/// answer is 0.
///
/// WHY THE CLOCK IS FROZEN. The instant cannot be hit by timing. `resolve_now_ms` answers the
/// replay clock when one is installed, so `ReplayClockGuard` pins it and the comparison is
/// exact rather than a race.
///
/// THE THREE CASES ARE COUNTED SEPARATELY. One combined "refused" count reads full from the
/// past case alone -- which the narrowing does not change -- and says nothing about the
/// boundary, which is the whole subject.
#[test]
fn expire_on_a_key_whose_deadline_is_exactly_now_is_refused() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);

    for key in ["validate:past", "validate:equal", "validate:future"] {
        assert_eq!(
            RespValue::SimpleString("OK".to_string()),
            resp(&engine, &["SET", key, "v"]),
            "DENOMINATOR: {key} must exist, or every refusal below is just 'no such key'",
        );
    }

    // One instant, used for the deadlines AND for the comparison, so it is exact.
    let instant = engine.shards.with_state_mut(1, |shard| {
        let shard = shard.expect("shard 1 is loaded");
        let instant = crate::engine::resolve_now_ms();
        crate::engine::set_expiry(shard, "validate:past".to_string(), instant - 1);
        crate::engine::set_expiry(shard, "validate:equal".to_string(), instant);
        crate::engine::set_expiry(shard, "validate:future".to_string(), instant + 60_000);
        instant
    });

    // Frozen across all three commands below.
    let _clock = crate::engine::ReplayClockGuard::enter(Some(instant));

    // ---- CONTROL: one millisecond BEHIND the instant is refused -------------------------
    // The narrowing does not change this case, so it is what shows validation is refusing
    // anything at all. Without it a validator that had stopped checking would satisfy the
    // "future" control below and the claim would be the only thing failing, with no way to
    // tell a broken validator from a narrowed one.
    assert_eq!(
        RespValue::Integer(0),
        resp(&engine, &["EXPIRE", "validate:past", "3600"]),
        "CONTROL: a key whose deadline passed a millisecond ago is gone, and arming a new \
         deadline on it must be refused. It was not, so validation is not testing deadlines \
         here and nothing else in this test means anything.",
    );

    // ---- THE CLAIM: the instant ITSELF counts as passed ---------------------------------
    assert_eq!(
        RespValue::Integer(0),
        resp(&engine, &["EXPIRE", "validate:equal", "3600"]),
        "THE CLAIM: a deadline EQUAL to the instant has passed, so the key is gone and EXPIRE \
         on it answers 0. A 1 here is the comparison reading `<` where it has to read `<=`: \
         validation let the command through, execution collected the expired record on the way \
         past and had nothing left to arm, and the caller was told the deadline was set on a \
         key that does not exist.",
    );

    // ---- CONTROL: a deadline still AHEAD is accepted ------------------------------------
    // Without this, a validator that refused everything would satisfy both claims above.
    assert_eq!(
        RespValue::Integer(1),
        resp(&engine, &["EXPIRE", "validate:future", "3600"]),
        "CONTROL: a key whose deadline is still ahead is live, and arming a new deadline on it \
         must be accepted. It was refused, so validation is rejecting live keys.",
    );

    // ---- and the shard agrees with the three answers ------------------------------------
    let (record, _) = shard_state(&engine, "validate:future");
    assert!(
        record,
        "CONTROL: the live key must still be in the shard after its deadline was re-armed",
    );
}

// =====================================================================================
// FIVE: and the same discarded-answer shape, everywhere it could occur.
// =====================================================================================

/// Each command expiry result must be reflected in mutation reporting. The syntax-tree guard
/// accepts accumulation, initialization, and checked branches that report a removal. It rejects
/// discarded results and raw record removal outside the cache-aware helper, and plants a
/// discarded-result control to verify the detector.
#[test]
fn every_drop_if_expired_call_accumulates_into_the_mutation_report() {
    super::deadline_source_guards::assert_mutation_reports(include_str!("../execute_on_shard.rs"));
}

#[derive(Debug, PartialEq, Eq)]
struct TtlOwnerAuthority {
    generation: u64, wal: u64, index: u64, dirty: bool, deleted: bool,
    objects: std::collections::BTreeSet<u64>, deleted_ids: std::collections::BTreeSet<u64>,
    blocks: usize, tombstones: usize, dirty_keys: u64,
}

fn ttl_owner_authority(engine: &TemporalEngine, bucket: u32) -> TtlOwnerAuthority {
    engine.shards.with_state(1, |state| {
        let state = state.unwrap();
        let node = state.bucket_index.bucket_map.get(&bucket).expect("actual pending/live owner");
        TtlOwnerAuthority {
            generation: node.dirty_generation, wal: node.first_dirty_wal_sequence,
            index: node.first_dirty_index_log_sequence, dirty: node.dirty(), deleted: node.deleted(),
            objects: node.object_index.iter().copied().collect(),
            deleted_ids: node.deleted_object_index.iter().copied().collect(),
            blocks: node.block_index.len(), tombstones: node.tombstone_elements.len(),
            dirty_keys: state.dirty_objects.bucket_count(bucket),
        }
    })
}

fn expiry_rebuild_fixture() -> (TemporalEngine, [u32; 3], Vec<TtlOwnerAuthority>) {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let keys = ["ttl:collected", "ttl:later", "ttl:live"];
    for key in keys {
        assert_eq!(resp(&engine, &["SET", key, "v"]), RespValue::SimpleString("OK".into()));
    }
    let buckets = keys.map(|key| engine.routing_bucket_for_key(1, key));
    assert_eq!(buckets.into_iter().collect::<std::collections::BTreeSet<_>>().len(), 3);
    let initial = buckets.map(|bucket| ttl_owner_authority(&engine, bucket)).into_iter().collect::<Vec<_>>();
    let (records, truncated) = engine.wal_store.scan_decoded(1, 0, u64::MAX, 1 << 20).unwrap();
    assert!(!truncated);
    for (key, owner) in keys.into_iter().zip(&initial) {
        assert!(owner.wal > 0 && owner.generation > 0 && !owner.deleted);
        assert!(records.iter().any(|(_, record)| record.sequence == owner.wal
            && record.outcomes.iter().any(|item| item.object_key == key && !item.deleted)));
    }
    (engine, buckets, initial)
}

fn assert_expired_owner_preserved(owner: &TtlOwnerAuthority, initial: &TtlOwnerAuthority) {
    assert!(owner.dirty && owner.deleted, "{owner:?}");
    assert!(owner.generation >= initial.generation, "{owner:?}");
    assert_eq!((owner.wal, owner.index), (initial.wal, initial.index));
    assert_eq!(owner.deleted_ids, initial.objects);
    assert_eq!(owner.objects, owner.deleted_ids);
    assert_eq!((owner.blocks, owner.tombstones), (0, 0));
}

#[test]
fn first_index_rebuild_keeps_ttl_owner_through_later_exists_and_real_readd() {
    let _clock = crate::engine::ReplayClockGuard::enter(Some(100_000));
    let (engine, buckets, initial) = expiry_rebuild_fixture();
    // ---- READS HIDE: TTL and EXISTS answer absent, remove nothing, rebuild nothing ----------
    backdate(&engine, "ttl:collected");
    backdate(&engine, "ttl:later");
    let owners_before_reads = [
        ttl_owner_authority(&engine, buckets[0]),
        ttl_owner_authority(&engine, buckets[1]),
    ];
    let before = crate::engine::storage_bucket_internals::first_index_rebuilds_for_test();
    assert_eq!(resp(&engine, &["TTL", "ttl:collected"]), RespValue::Integer(-2));
    assert_eq!(resp(&engine, &["EXISTS", "ttl:later"]), RespValue::Integer(0));
    assert_eq!(crate::engine::storage_bucket_internals::first_index_rebuilds_for_test(), before);
    assert_eq!(shard_state(&engine, "ttl:collected"), (true, true));
    assert_eq!(shard_state(&engine, "ttl:later"), (true, true));
    assert_eq!(ttl_owner_authority(&engine, buckets[0]), owners_before_reads[0]);
    assert_eq!(ttl_owner_authority(&engine, buckets[1]), owners_before_reads[1]);

    // ---- THE EXPIRER COLLECTS, AND A FIRST-INDEX REBUILD KEEPS BOTH PENDING OWNERS ----------
    assert_eq!(engine.sweep_expired_records(1).unwrap().expired_records_removed, 2);
    engine.shards.with_state_mut(1, |state| {
        let state = state.unwrap(); let (start, end) = state.routing_range();
        crate::engine::storage_bucket_internals::rebuild_bucket_first_index(1, state, start, end);
    });
    assert!(crate::engine::storage_bucket_internals::first_index_rebuilds_for_test() > before);
    let first = ttl_owner_authority(&engine, buckets[0]);
    assert_expired_owner_preserved(&first, &initial[0]);
    let second = ttl_owner_authority(&engine, buckets[1]);
    assert_expired_owner_preserved(&second, &initial[1]);
    // A read of a collected key changes nothing either.
    assert_eq!(resp(&engine, &["EXISTS", "ttl:later"]), RespValue::Integer(0));
    assert_eq!(ttl_owner_authority(&engine, buckets[0]), first);
    assert_eq!(ttl_owner_authority(&engine, buckets[1]), second);
    assert_eq!(shard_state(&engine, "ttl:collected"), (false, false));
    assert_eq!(shard_state(&engine, "ttl:later"), (false, false));
    assert_eq!(ttl_owner_authority(&engine, buckets[2]), initial[2]);

    assert_eq!(resp(&engine, &["SET", "ttl:collected", "again"]), RespValue::SimpleString("OK".into()));
    engine.shards.with_state_mut(1, |state| {
        let state = state.unwrap(); let (start, end) = state.routing_range();
        crate::engine::storage_bucket_internals::rebuild_bucket_first_index(1, state, start, end);
    });
    let readded = ttl_owner_authority(&engine, buckets[0]);
    assert!(!readded.deleted);
    assert!(readded.deleted_ids.is_disjoint(&initial[0].objects));
    assert_eq!(resp(&engine, &["GET", "ttl:collected"]), RespValue::Bulk(Some(b"again".to_vec())));
    assert_eq!(ttl_owner_authority(&engine, buckets[1]), second);

    assert_eq!(resp(&engine, &["GET", "ttl:live"]), RespValue::Bulk(Some(b"v".to_vec())));
}

#[test]
fn first_index_rebuild_preserves_real_batch_ttl_and_exists_in_both_orders() {
    let _clock = crate::engine::ReplayClockGuard::enter(Some(100_000));
    for ttl_first in [true, false] {
        let (engine, buckets, initial) = expiry_rebuild_fixture();
        backdate(&engine, "ttl:collected"); backdate(&engine, "ttl:later");
        let ttl = Command::CommonTtl { key: "ttl:collected".into() };
        let exists = Command::CommonExists { key: "ttl:later".into() };
        let commands = if ttl_first { vec![ttl, exists] } else { vec![exists, ttl] };
        let owners_before_reads = [
            ttl_owner_authority(&engine, buckets[0]),
            ttl_owner_authority(&engine, buckets[1]),
        ];
        let before = crate::engine::storage_bucket_internals::first_index_rebuilds_for_test();
        let result = engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands });
        assert!(result.status.ok, "{:?}", result.status);
        assert_eq!(result.responses.len(), 2);
        let expected = if ttl_first { [-2, 0] } else { [0, -2] };
        for (response, value) in result.responses.iter().zip(expected) {
            assert!(response.status.ok, "{:?}", response.status);
            assert_eq!(response.response, CommandResponse::Integer { value });
        }
        // A batch of reads hides both lapsed keys and changes nothing.
        assert_eq!(crate::engine::storage_bucket_internals::first_index_rebuilds_for_test(), before);
        assert_eq!(shard_state(&engine, "ttl:collected"), (true, true));
        assert_eq!(shard_state(&engine, "ttl:later"), (true, true));
        assert_eq!(ttl_owner_authority(&engine, buckets[0]), owners_before_reads[0]);
        assert_eq!(ttl_owner_authority(&engine, buckets[1]), owners_before_reads[1]);
        // The expirer collects them, and a first-index rebuild keeps both pending owners.
        assert_eq!(engine.sweep_expired_records(1).unwrap().expired_records_removed, 2);
        engine.shards.with_state_mut(1, |state| {
            let state = state.unwrap(); let (start, end) = state.routing_range();
            crate::engine::storage_bucket_internals::rebuild_bucket_first_index(1, state, start, end);
        });
        assert!(crate::engine::storage_bucket_internals::first_index_rebuilds_for_test() >= before + 1);
        assert_expired_owner_preserved(&ttl_owner_authority(&engine, buckets[0]), &initial[0]);
        assert_expired_owner_preserved(&ttl_owner_authority(&engine, buckets[1]), &initial[1]);
        assert_eq!(shard_state(&engine, "ttl:collected"), (false, false));
        assert_eq!(shard_state(&engine, "ttl:later"), (false, false));
        assert_eq!(resp(&engine, &["GET", "ttl:live"]), RespValue::Bulk(Some(b"v".to_vec())));
        assert_eq!(ttl_owner_authority(&engine, buckets[2]), initial[2]);
    }
}

#[test]
fn expiry_owners_keep_real_claims_across_mixed_batch_rebuilds() {
    let _clock = crate::engine::ReplayClockGuard::enter(Some(100_000));
    for reverse in [false, true] {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let keys = ["ttl:collected", "ttl:fallback", "ttl:later", "ttl:live"];
        let buckets = keys.map(|key| engine.routing_bucket_for_key(1, key));
        assert_eq!(buckets.iter().collect::<std::collections::BTreeSet<_>>().len(), keys.len());
        for key in keys {
            assert_eq!(resp(&engine, &["SET", key, "v"]), RespValue::SimpleString("OK".into()));
        }
        let prior = buckets.map(|bucket| ttl_owner_authority(&engine, bucket));
        for key in &keys[..3] {
            backdate(&engine, key);
        }
        let mut commands = vec![
            Command::CommonTtl { key: keys[0].into() },
            Command::StringGet { key: keys[1].into() },
        ];
        if reverse {
            commands.reverse();
        }
        commands.push(Command::SeenCheck { key: "ttl:seen".into(), member: b"m".to_vec(), window_ms: 1_000 });
        let batch = engine.batch_execute(crate::types::BatchExecuteRequest { shard_id: 1, commands });
        assert!(batch.status.ok, "{batch:?}");
        assert!(
            batch.responses.iter().all(|reply| reply.status.ok),
            "{batch:?}",
        );
        assert_eq!(resp(&engine, &["GET", keys[2]]), RespValue::Bulk(None));
        // The reads in a mixed batch hide the lapsed keys and remove none of them.
        for key in &keys[..3] {
            assert_eq!(shard_state(&engine, key), (true, true), "a read removed {key}");
        }
        // The expirer collects all three.
        assert_eq!(engine.sweep_expired_records(1).unwrap().expired_records_removed, 3);
        for i in 0..3 {
            let pending = ttl_owner_authority(&engine, buckets[i]);
            assert!(pending.dirty && pending.deleted);
            assert!(pending.generation >= prior[i].generation);
            assert!(prior[i].wal > 0);
            assert_eq!(pending.wal, prior[i].wal);
            assert_eq!(pending.index, prior[i].index);
            assert_eq!(pending.deleted_ids, prior[i].objects);
            assert_eq!((pending.blocks, pending.tombstones), (0, 0));
            assert_eq!(shard_state(&engine, keys[i]), (false, false));
        }
        let live = ttl_owner_authority(&engine, buckets[3]);
        assert!(!live.deleted);
        assert_eq!(live.blocks, 1);
        assert_eq!(live.objects, prior[3].objects);
    }
}
