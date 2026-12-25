// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! PROTOTYPE ONLY -- not wired into production, not called from anywhere outside this file.
//!
//! Explores the space tradeoff behind the dump format question in #4683/#4661: a delta dump
//! (writing only what changed since the last round) needs its own, explicit way to prove a key's
//! absence, since a reader can no longer assume "not written this round" means "deleted" -- it
//! might just mean "unchanged". The usual answer is an explicit tombstone record for every
//! deletion, kept until some base image has folded it in and every reader is known to have seen
//! it.
//!
//! This measures, for a synthetic corpus and a synthetic per-round change mix, how the total
//! bytes written compare between "always write a complete image every round" (the current
//! format) and "write only the changed and deleted records, with an explicit tombstone for each
//! deletion" (a delta format), across a run of successive rounds. It says nothing about how a
//! tombstone's own lifecycle (when it is safe to drop) would be implemented -- only whether the
//! basic space trade is favorable enough to be worth that design work.

#[cfg(test)]
mod tests {
    const RECORD_BYTES: u64 = 180; // a representative per-object dump record size, round number
    const TOMBSTONE_BYTES: u64 = 24; // a key identity + a deletion marker, no value payload

    struct RoundMix {
        unchanged: u64,
        modified: u64,
        deleted: u64,
    }

    fn full_image_bytes(corpus: u64) -> u64 {
        corpus * RECORD_BYTES
    }

    fn delta_bytes(mix: &RoundMix) -> u64 {
        mix.modified * RECORD_BYTES + mix.deleted * TOMBSTONE_BYTES
    }

    /// A corpus that holds roughly steady in size: each round modifies a small fraction and
    /// deletes a small fraction (replaced by an equal number of new inserts, folded into
    /// "modified" for this synthetic model since a new key's first record costs the same as a
    /// changed one).
    fn steady_state_mix(corpus: u64, modified_frac: f64, deleted_frac: f64) -> RoundMix {
        let modified = (corpus as f64 * modified_frac) as u64;
        let deleted = (corpus as f64 * deleted_frac) as u64;
        RoundMix { unchanged: corpus - modified - deleted, modified, deleted }
    }

    #[test]
    fn delta_vs_full_image_bytes_across_rounds_at_two_scales() {
        const ROUNDS: u32 = 20;
        const MODIFIED_FRAC: f64 = 0.03; // 3% of the corpus changes between rounds
        const DELETED_FRAC: f64 = 0.01; // 1% of the corpus is deleted between rounds

        for &corpus in &[100_000u64, 300_000u64] {
            let mix = steady_state_mix(corpus, MODIFIED_FRAC, DELETED_FRAC);
            let full_total: u64 = full_image_bytes(corpus) * ROUNDS as u64;
            let delta_total: u64 =
                full_image_bytes(corpus) /* round 0 needs a base image regardless */
                + delta_bytes(&mix) * (ROUNDS as u64 - 1);

            println!(
                "DELTA VS FULL @ {corpus} keys, {ROUNDS} rounds, {:.0}% modified + {:.0}% deleted/round: \
                 full-image total {} MB ({} MB/round flat), delta total {} MB ({:.2} MB/round after round 0), \
                 delta is {:.1}% of full-image total",
                MODIFIED_FRAC * 100.0,
                DELETED_FRAC * 100.0,
                full_total / 1_000_000,
                full_image_bytes(corpus) / 1_000_000,
                delta_total / 1_000_000,
                delta_bytes(&mix) as f64 / 1_000_000.0,
                delta_total as f64 / full_total as f64 * 100.0,
            );
            assert!(mix.unchanged < corpus, "sanity: unchanged must be less than corpus");
        }
    }

    /// The tombstone's own carrying cost: if deleted keys accumulate indefinitely (no mechanism
    /// ever retires a tombstone), how many rounds before the tombstone set alone costs as much as
    /// just writing a full image -- the worst case a real design has to rule out, not optimize.
    #[test]
    fn unretired_tombstone_accumulation_crossover_point() {
        const DELETED_FRAC: f64 = 0.01;
        let corpus = 300_000u64;
        let full_image = full_image_bytes(corpus);
        let per_round_tombstones = (corpus as f64 * DELETED_FRAC) as u64;

        let mut accumulated_tombstones: u64 = 0;
        let mut crossover_round = None;
        for round in 1..=2000u32 {
            accumulated_tombstones += per_round_tombstones;
            if accumulated_tombstones * TOMBSTONE_BYTES >= full_image && crossover_round.is_none()
            {
                crossover_round = Some(round);
                break;
            }
        }

        println!(
            "UNRETIRED TOMBSTONE CROSSOVER @ {corpus} keys, {:.0}% deleted/round, never retired: \
             tombstones alone match a full image's size after {} rounds",
            DELETED_FRAC * 100.0,
            crossover_round.map_or("never within 2000".to_string(), |r| r.to_string()),
        );
        assert!(crossover_round.is_some(), "expected a crossover within 2000 rounds at this delete rate");
    }
}
