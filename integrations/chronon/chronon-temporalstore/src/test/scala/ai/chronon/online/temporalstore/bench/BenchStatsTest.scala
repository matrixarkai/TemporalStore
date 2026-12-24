// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore.bench

import org.scalatest.funsuite.AnyFunSuite

/** Offline checks of the benchmark's own arithmetic and corpus: no node needed, so they run on every
  * `sbt test`. A benchmark whose percentile or payload generator is wrong would print confident,
  * meaningless numbers, so those two are pinned here.
  */
class BenchStatsTest extends AnyFunSuite {

  test("percentile is nearest-rank over the sorted samples") {
    val s = (1L to 100L).toArray
    assert(BenchStats.percentile(s, 50.0) == 50L)
    assert(BenchStats.percentile(s, 99.0) == 99L)
    assert(BenchStats.percentile(s, 100.0) == 100L)
    // a short sample set: p99 of 10 samples is the largest one actually observed
    assert(BenchStats.percentile((1L to 10L).toArray, 99.0) == 10L)
    assert(BenchStats.percentile(Array(7L), 50.0) == 7L)
  }

  test("summarize sorts and reports min, max and the percentiles") {
    val s = BenchStats.summarize(Seq(5000L, 1000L, 3000L, 2000L, 4000L))
    assert(s.n == 5 && s.minNs == 1000L && s.maxNs == 5000L && s.p50Ns == 3000L && s.p99Ns == 5000L)
    assert(s.p50Us == 3L)
  }

  test("summarizeAt reports when the slowest sample started") {
    val s = BenchStats.summarizeAt(Array(1000L, 9000L, 2000L), Array(1000000000L, 2500000000L, 4000000000L))
    assert(s.maxNs == 9000L && s.maxAtSec == 2.5)
    assert(BenchStats.summarize(Seq(1L)).maxAtSec.isNaN)
  }

  test("drift is relative to the first value") {
    assert(BenchStats.drift(100L, 125L) == 0.25)
    assert(BenchStats.drift(100L, 75L) == 0.25)
    assert(BenchStats.drift(0L, 0L) == 0.0)
  }

  test("every corpus row has the same key and value width, whatever the index") {
    val indices = Seq(0L, 1L, 19L, 20L, 999L, 123456789L, 9999999999L)
    indices.foreach { i =>
      assert(BenchCorpus.key(i).length == BenchCorpus.KeyBytes)
      assert(BenchCorpus.value(i).length == BenchCorpus.ValueBytes)
      assert(BenchCorpus.streamValue(i, 3).length == BenchCorpus.StreamValueBytes)
    }
    assert(BenchCorpus.rowPayloadBytes == 144)
  }

  test("the corpus is a pure function of the index and distinct keys are distinct") {
    assert(java.util.Arrays.equals(BenchCorpus.key(42), BenchCorpus.key(42)))
    assert(java.util.Arrays.equals(BenchCorpus.value(42), BenchCorpus.value(42)))
    assert(!java.util.Arrays.equals(BenchCorpus.value(42), BenchCorpus.value(43)))
    assert(!java.util.Arrays.equals(BenchCorpus.streamValue(42, 0), BenchCorpus.streamValue(42, 1)))
    val keys = (0L until 5000L).map(i => java.nio.ByteBuffer.wrap(BenchCorpus.key(i))).toSet
    assert(keys.size == 5000)
  }

  test("streaming entities are spread over every GroupBy") {
    val withStream = (0L until 2000L).filter(BenchCorpus.hasStream)
    assert(withStream.map(BenchCorpus.groupOf).toSet.size == BenchCorpus.GroupBys)
    // one entity in StreamEvery has streaming points: 2000 entities -> 200
    assert(withStream.size == 200)
    assert(BenchCorpus.batchDataset(3) == "BENCH_GB_03__1_BATCH" && BenchCorpus.streamDataset(3) == "BENCH_GB_03__1_STREAMING")
  }
}
