// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.matrixark.chronon.loader

import ai.chronon.api.PartitionSpec

/** The version timestamp every row of one upload partition is written with.
  *
  * Chronon's batch upload for `ds` serves data up to the END of that day. `GroupByUpload.scala`
  * records `batchEndDate = partitionSpec.after(endDs)` in the group-by serving info, and
  * `GroupByServingInfoParsed.batchEndTsMillis = partitionSpec.epochMillis(batchEndDate)`. So for an
  * upload table partition `ds`:
  *
  * {{{
  *   batchEndTsMillis = epochMillis(after(ds))      // 00:00:00.000 UTC of the NEXT day
  * }}}
  *
  * This class calls Chronon's own `PartitionSpec` (from the published `api` artifact) rather than
  * restating the arithmetic, so a change in Chronon's partition handling is a change here.
  */
final class PartitionTime private (val spec: PartitionSpec) {

  /** `ds` must be exactly one partition value in the configured format. Chronon's parser is
    * lenient (a month 13 rolls over, trailing text is ignored), which for a loader would turn a typo
    * into a plausible but wrong timestamp, so a value that does not survive a round trip is refused.
    */
  def requireValid(ds: String): String = {
    require(ds != null && ds.nonEmpty, "ds is required")
    val canonical =
      try spec.at(spec.epochMillis(ds))
      catch { case e: Exception => throw new IllegalArgumentException(s"ds '$ds' does not match ${spec.format}", e) }
    require(canonical == ds, s"ds '$ds' is not a valid ${spec.format} partition (it reads as '$canonical')")
    ds
  }

  /** The partition after `ds`, which is what Chronon stores as `batchEndDate`. */
  def batchEndDate(ds: String): String = spec.after(requireValid(ds))

  /** The timestamp, in epoch milliseconds, that every row of partition `ds` is written with. */
  def batchEndTsMillis(ds: String): Long = spec.epochMillis(batchEndDate(ds))
}

object PartitionTime {
  val DefaultFormat = "yyyy-MM-dd"
  val DayMillis: Long = 24L * 60L * 60L * 1000L

  /** Daily partitions in `format` (Chronon's default is `yyyy-MM-dd`). */
  def daily(format: String = DefaultFormat): PartitionTime =
    new PartitionTime(PartitionSpec(format = format, spanMillis = DayMillis))
}
