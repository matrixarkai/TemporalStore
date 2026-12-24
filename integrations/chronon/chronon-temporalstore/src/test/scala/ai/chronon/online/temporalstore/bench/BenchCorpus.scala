// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore.bench

import java.nio.ByteBuffer

/** The synthetic corpus the scale benchmark loads, as pure functions of an entity index.
  *
  * Everything is derived from the index, so the benchmark can check a read against what was
  * written without holding the corpus in memory, and so two runs (or two corpus sizes) write the
  * same bytes for the same index. Widths are fixed: every row of every corpus size has a
  * [[KeyBytes]]-byte key and a [[ValueBytes]]-byte value, so per-row payload is identical across
  * arms and a latency comparison between sizes compares the same work per key.
  *
  * Layout, modelled on a Chronon deployment with [[GroupBys]] GroupBys that each have a batch and a
  * streaming dataset: entity `i` lives in GroupBy `i % GroupBys`; its batch row is in
  * `BENCH_GB_<g>__1_BATCH`; one entity in [[StreamEvery]] also has [[StreamPoints]] streaming points
  * in `BENCH_GB_<g>__1_STREAMING` (the rest have no recent events, so a streaming read of them is an
  * empty timeline, as it is for most entities in production).
  */
object BenchCorpus {
  val GroupBys = 20
  val KeyBytes = 16
  val ValueBytes = 128
  val StreamValueBytes = 32
  val StreamPoints = 4
  val StreamEvery = 10L

  /** What `GroupByUpload` would call batchEndTsMillis; every batch row carries it. */
  val BatchEndTsMillis = 1700000000000L

  def batchDataset(group: Int): String = f"BENCH_GB_$group%02d__1_BATCH"
  def streamDataset(group: Int): String = f"BENCH_GB_$group%02d__1_STREAMING"
  def groupOf(index: Long): Int = (index % GroupBys).toInt
  def hasStream(index: Long): Boolean = (index / GroupBys) % StreamEvery == 0

  def streamTs(point: Int): Long = BatchEndTsMillis + (point + 1) * 1000L

  /** SplitMix64 finaliser: a cheap, well-mixed 64-bit hash. */
  def mix(x: Long): Long = {
    var z = x + 0x9e3779b97f4a7c15L
    z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L
    z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL
    z ^ (z >>> 31)
  }

  def key(index: Long): Array[Byte] = {
    val b = ByteBuffer.allocate(KeyBytes)
    b.putLong(index)
    b.putLong(mix(index))
    b.array()
  }

  private def fill(width: Int, seed: Long): Array[Byte] = {
    val out = new Array[Byte](width)
    val b = ByteBuffer.wrap(out)
    var chunk = 0L
    while (b.remaining() >= 8) { b.putLong(mix(seed * 1000003L + chunk)); chunk += 1 }
    var tail = mix(seed * 1000003L + chunk)
    while (b.hasRemaining) { b.put((tail & 0xff).toByte); tail >>>= 8 }
    out
  }

  def value(index: Long): Array[Byte] = fill(ValueBytes, index * 2L)
  def streamValue(index: Long, point: Int): Array[Byte] = fill(StreamValueBytes, index * 2L + 1L + point * 4000037L)

  /** Bytes of key + value per batch row; asserted equal in every arm. */
  def rowPayloadBytes: Int = KeyBytes + ValueBytes
}

/** Latency statistics. Nearest-rank percentiles over the raw samples: no interpolation, so a
  * reported p99 is a latency that was actually observed.
  */
object BenchStats {

  /** `p` in (0, 100]; `sorted` ascending and non-empty. */
  def percentile(sorted: Array[Long], p: Double): Long = {
    require(sorted.nonEmpty, "no samples")
    require(p > 0.0 && p <= 100.0, s"percentile $p out of range")
    val rank = math.ceil(p / 100.0 * sorted.length).toInt
    sorted(math.max(1, math.min(sorted.length, rank)) - 1)
  }

  /** `maxAtSec` is when (seconds into the arm) the slowest sample started; NaN when not recorded. */
  final case class Summary(n: Int, minNs: Long, p50Ns: Long, p99Ns: Long, maxNs: Long, maxAtSec: Double = Double.NaN) {
    def p50Us: Long = math.round(p50Ns / 1000.0)
    def p99Us: Long = math.round(p99Ns / 1000.0)
  }

  def summarize(samplesNs: Seq[Long]): Summary = {
    val s = samplesNs.toArray.sorted
    Summary(s.length, s.head, percentile(s, 50.0), percentile(s, 99.0), s.last)
  }

  /** As [[summarize]], also recording when the slowest sample started (`startsNs` parallel to the samples). */
  def summarizeAt(samplesNs: Array[Long], startsNs: Array[Long]): Summary = {
    require(samplesNs.length == startsNs.length, "samples and start times differ in length")
    val worst = samplesNs.indices.maxBy(i => samplesNs(i))
    summarize(samplesNs.toSeq).copy(maxAtSec = startsNs(worst) / 1e9)
  }

  /** |b - a| / a. */
  def drift(a: Long, b: Long): Double = math.abs(b - a).toDouble / math.max(1L, a).toDouble
}
