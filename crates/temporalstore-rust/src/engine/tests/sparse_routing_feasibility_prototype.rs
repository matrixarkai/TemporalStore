// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! PROTOTYPE ONLY -- not wired into production, not called from anywhere outside this file.
//!
//! Explores whether a lazily-growing, per-key-hash-keyed routing structure (the shape a slot map
//! uses: one entry per distinct key, created on first write, never resized) is a feasible
//! replacement for the current fixed-size routing-bucket array for the specific operations the
//! dump round's cost actually depends on: point lookup by key, and a scan over a selected range
//! of routing units.
//!
//! NOT a measurement of the real engine's dump cost. This measures only the two primitive
//! operations in isolation, on a synthetic BTreeMap standing in for what a real implementation
//! would need, to get a first-order answer to "is the lookup/scan cost of a sparse, per-key
//! structure in the same ballpark as the current fixed array, or does it change the picture
//! entirely" before any real design commitment.

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Instant;

    /// Stands in for the current engine's routing unit: a fixed-size array, each slot holding
    /// however many keys hash into it. Lookup is hash % count; a scan over a selected range of
    /// units visits exactly those array slots.
    struct FixedBucketRouting {
        buckets: Vec<Vec<u64>>,
    }

    impl FixedBucketRouting {
        fn new(bucket_count: usize) -> Self {
            Self { buckets: vec![Vec::new(); bucket_count] }
        }

        fn insert(&mut self, key_hash: u64) {
            let index = (key_hash % self.buckets.len() as u64) as usize;
            self.buckets[index].push(key_hash);
        }

        fn lookup(&self, key_hash: u64) -> Option<&u64> {
            let index = (key_hash % self.buckets.len() as u64) as usize;
            self.buckets[index].iter().find(|&&k| k == key_hash)
        }

        /// A selected range of routing units, dumped as a complete image: every key in each unit.
        fn scan_range(&self, start: usize, count: usize) -> usize {
            self.buckets[start..(start + count).min(self.buckets.len())]
                .iter()
                .map(|bucket| bucket.len())
                .sum()
        }
    }

    /// Stands in for a lazily-growing, per-key routing unit: one entry per distinct key, created
    /// on first write, keyed by the key's own hash directly (no fixed modulus). A "routing unit"
    /// here is one map entry -- the slot-map shape, where a unit holds close to one key forever
    /// regardless of corpus size.
    struct SparseKeyRouting {
        entries: BTreeMap<u64, ()>,
    }

    impl SparseKeyRouting {
        fn new() -> Self {
            Self { entries: BTreeMap::new() }
        }

        fn insert(&mut self, key_hash: u64) {
            self.entries.insert(key_hash, ());
        }

        fn lookup(&self, key_hash: u64) -> Option<&u64> {
            self.entries.get_key_value(&key_hash).map(|(k, _)| k)
        }

        /// A selected range of routing units: a contiguous slice of the ordered key space,
        /// starting after `after` and taking the next `count` entries -- the sparse-map analogue
        /// of "the next N routing buckets" a bounded dump round selects today.
        fn scan_range(&self, after: u64, count: usize) -> usize {
            self.entries.range(after..).take(count).count()
        }
    }

    fn synthetic_hash(seed: u64) -> u64 {
        // A simple, fast, deterministic stand-in for the engine's own stable_object_hash --
        // this prototype is about structure and scan shape, not about matching the real hash.
        use std::hash::Hasher;
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        hasher.write_u64(seed);
        hasher.finish()
    }

    #[test]
    #[ignore]
    fn point_lookup_cost_fixed_vs_sparse_at_300k_keys() {
        const KEYS: u64 = 300_000;
        const FIXED_BUCKET_COUNT: usize = 1800; // the shipped default dump-round bucket cap's scale

        let mut fixed = FixedBucketRouting::new(FIXED_BUCKET_COUNT);
        let mut sparse = SparseKeyRouting::new();
        let hashes: Vec<u64> = (0..KEYS).map(synthetic_hash).collect();
        for &h in &hashes {
            fixed.insert(h);
            sparse.insert(h);
        }

        let sample: Vec<u64> = hashes.iter().step_by(37).copied().collect();

        let started = Instant::now();
        for &h in &sample {
            std::hint::black_box(fixed.lookup(h));
        }
        let fixed_elapsed = started.elapsed();

        let started = Instant::now();
        for &h in &sample {
            std::hint::black_box(sparse.lookup(h));
        }
        let sparse_elapsed = started.elapsed();

        println!(
            "POINT LOOKUP @ {KEYS} keys, {} samples: fixed-array {:?} ({:.1}ns/op), sparse-map {:?} ({:.1}ns/op), ratio {:.2}x",
            sample.len(),
            fixed_elapsed,
            fixed_elapsed.as_nanos() as f64 / sample.len() as f64,
            sparse_elapsed,
            sparse_elapsed.as_nanos() as f64 / sample.len() as f64,
            sparse_elapsed.as_nanos() as f64 / fixed_elapsed.as_nanos().max(1) as f64,
        );
    }

    #[test]
    #[ignore]
    fn bounded_round_scan_cost_fixed_vs_sparse_at_two_scales() {
        const FIXED_BUCKET_COUNT: usize = 1800;
        const ROUND_BUCKET_CAP: usize = 200; // DEFAULT_MAX_DUMP_BUCKETS_PER_ROUND, shipped value

        for &keys in &[100_000u64, 300_000u64] {
            let mut fixed = FixedBucketRouting::new(FIXED_BUCKET_COUNT);
            let mut sparse = SparseKeyRouting::new();
            for seed in 0..keys {
                let h = synthetic_hash(seed);
                fixed.insert(h);
                sparse.insert(h);
            }

            // The fixed side: a round's cap is a count of ARRAY SLOTS, each holding proportionally
            // more keys as the corpus grows against the SAME fixed slot count -- this is exactly
            // the mechanism #4683 describes.
            let fixed_items = fixed.scan_range(0, ROUND_BUCKET_CAP);

            // The sparse side: a round's cap is a count of MAP ENTRIES directly -- each one still
            // close to one key, by construction, regardless of corpus size.
            let sparse_items = sparse.scan_range(0, ROUND_BUCKET_CAP);

            println!(
                "BOUNDED ROUND SCAN @ {keys} keys, cap={ROUND_BUCKET_CAP} units: fixed-array covers \
                 {fixed_items} keys ({:.1} keys/unit), sparse-map covers {sparse_items} keys \
                 ({:.1} keys/unit, should stay ~1.0 by construction)",
                fixed_items as f64 / ROUND_BUCKET_CAP as f64,
                sparse_items as f64 / ROUND_BUCKET_CAP as f64,
            );
        }
    }
}
