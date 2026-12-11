#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
export CARGO_TERM_COLOR=never
unset RUST_TEST_NOCAPTURE
out="${RUNNER_TEMP:-/tmp}/dump-reclaim-controls"
mkdir -p "$out"
tests=(
  engine::tests::a_dump_writes_its_records_without_a_frontier::a_failed_record_append_followed_by_another_dump_and_a_trim_loses_nothing
  engine::tests::a_dump_writes_its_records_without_a_frontier::a_dump_planted_to_append_after_the_clear_loses_the_hash_when_another_dump_and_a_trim_follow
)
passed=0
for test in "${tests[@]}"; do
  log="$out/exact-$passed.log"
  cargo test --locked --release -p temporalstore-rust --lib "$test" \
    -- --exact --test-threads=1 --color never 2>&1 | tee "$log"
  [[ $(grep -Fxc "test $test ... ok" "$log") -eq 1 ]]
  grep -Eq '^test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured;' "$log"
  passed=$((passed+1))
done
[[ $passed -eq 2 ]]
printf 'DUMP_RECLAIM_CONTROLS passed=%s\n' "$passed"
