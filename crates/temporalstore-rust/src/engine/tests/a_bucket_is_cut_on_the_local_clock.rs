// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A Control State bucket is cut on the server's LOCAL clock: an hour bucket starts on the local
//! hour and a day bucket at local midnight, converted back with the write's own UTC offset.
//!
//! The zone below is pinned per thread: -5 h standard, -4 h daylight, clocks forward at
//! 2026-03-08 07:00Z and back at 2026-11-01 06:00Z. Every expected start was computed from that
//! rule, not read off the code under test.
//!
//! PLANT: `CUT_IN_UTC_FOR_PLANT` cuts buckets in epoch time, the shape this replaced, and the
//! engine arm below must then disagree with the local-time answer.
#![allow(clippy::all)]
use super::*;
use crate::engine::product_model::{
    control_state_local_bucket_start_ms, CUT_IN_UTC_FOR_PLANT, TEST_LOCAL_OFFSET,
};

const SPRING_S: i64 = 1_772_953_200; // 2026-03-08 07:00Z
const FALL_S: i64 = 1_793_512_800; // 2026-11-01 06:00Z
const DAY_MS: u64 = 86_400_000;
const HOUR_MS: u64 = 3_600_000;

fn eastern(epoch_s: i64) -> i64 {
    if (SPRING_S..FALL_S).contains(&epoch_s) {
        -4 * 3_600
    } else {
        -5 * 3_600
    }
}

fn india(_epoch_s: i64) -> i64 {
    5 * 3_600 + 1_800
}

fn cut(epoch_s: u64, precision_ms: u64, zone: fn(i64) -> i64) -> u64 {
    control_state_local_bucket_start_ms(epoch_s * 1_000, precision_ms, zone) / 1_000
}

#[test]
fn a_bucket_starts_on_the_local_hour_and_at_local_midnight_across_daylight_saving() {
    // An ordinary day: local midnight is 05:00Z, not 00:00Z.
    assert_eq!(1_772_859_600, cut(1_772_902_800, DAY_MS, eastern), "2026-03-07 12:00 EST");
    // The day the clocks go forward: the write's offset is -4 h, so local midnight read in it is
    // 04:00Z -- an hour before the true midnight (05:00Z). That is the format's cut.
    assert_eq!(1_772_942_400, cut(1_772_985_600, DAY_MS, eastern), "2026-03-08 12:00 EDT");
    // The first hour after the jump starts at 03:00 EDT.
    assert_eq!(1_772_953_200, cut(1_772_955_000, HOUR_MS, eastern), "2026-03-08 03:30 EDT");
    // The hour that repeats when the clocks go back is two buckets, one per offset.
    assert_eq!(1_793_509_200, cut(1_793_511_000, HOUR_MS, eastern), "2026-11-01 01:30 EDT");
    assert_eq!(1_793_512_800, cut(1_793_514_600, HOUR_MS, eastern), "2026-11-01 01:30 EST");
    // The day the clocks go back: local midnight read in -5 h is 05:00Z, an hour after the true
    // midnight (04:00Z).
    assert_eq!(1_793_509_200, cut(1_793_552_400, DAY_MS, eastern), "2026-11-01 12:00 EST");
    // A half-hour zone: the hour is not the UTC hour either.
    assert_eq!(1_772_875_800, cut(1_772_877_600, HOUR_MS, india), "2026-03-07 15:30 IST");
}

/// What the engine files a day-precision increment under, on the pinned zone, read back through
/// `ControlStateDetail` (which reports a bucket's start).
fn filed_day_start_ms(plant_utc: bool) -> u64 {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            TEST_LOCAL_OFFSET.with(|cell| cell.set(None));
            CUT_IN_UTC_FOR_PLANT.with(|cell| cell.set(false));
        }
    }
    let _reset = Reset;
    TEST_LOCAL_OFFSET.with(|cell| cell.set(Some(eastern)));
    CUT_IN_UTC_FOR_PLANT.with(|cell| cell.set(plant_utc));
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ControlStateIncrementWithOptions {
            key: "cap:local".to_string(),
            timestamp_ms: 1_772_902_800_000, // 2026-03-07 12:00 EST
            amount: 1,
            precision_ms: Some(DAY_MS),
            ttl_ms: None,
            uuid: None,
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
    let CommandResponse::FeaturePoints { points } = engine
        .execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ControlStateDetail {
                key: "cap:local".to_string(),
                start_ms: 0,
                end_ms: u64::MAX,
                count: None,
            },
        })
        .response
    else {
        panic!("ControlStateDetail did not answer with points");
    };
    assert_eq!(1, points.len(), "DENOMINATOR: the increment has to be filed: {points:?}");
    points[0].timestamp_ms
}

#[test]
fn the_engine_files_a_day_bucket_at_local_midnight() {
    assert_eq!(1_772_859_600_000, filed_day_start_ms(false), "local midnight, 05:00Z");
}

/// PLANT for the guard above: cut in UTC, the engine files the bucket at 00:00Z, and the guard's
/// expectation does not hold.
#[test]
fn a_utc_cut_fails_the_local_midnight_guard() {
    let utc = filed_day_start_ms(true);
    assert_eq!(1_772_841_600_000, utc, "the plant really cut in UTC (00:00Z)");
    assert_ne!(1_772_859_600_000, utc, "the local-midnight guard must reject a UTC cut");
}
