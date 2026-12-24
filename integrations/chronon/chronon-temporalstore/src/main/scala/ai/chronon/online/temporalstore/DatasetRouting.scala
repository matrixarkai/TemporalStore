// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore

/** Where a Chronon dataset lives in TemporalStore: `(namespace, table)`.
  *
  * A table decides which shards hold a dataset. It does NOT give the dataset a key space of its
  * own: keys are shard-wide, so two tables on the same shard that both held the key `h:00` would
  * be holding ONE row. [[keyPrefix]] is therefore put in front of every key the adapter writes or
  * reads.
  */
final case class TableRef(namespace: String, table: String) {
  def keyPrefix: String = s"$namespace:$table:"
}

/** What a dataset is for, which decides which write and read shape serves it. */
sealed trait DatasetKind
object DatasetKind {

  /** The metadata dataset: a handful of readable keys, latest value wins. */
  case object Metadata extends DatasetKind

  /** A group-by upload (`<name>_BATCH`) or any other latest-value dataset. */
  case object Batch extends DatasetKind

  /** `<name>_STREAMING`: true multi-version timelines, and tiled. NOT served by this module; the
    * streaming path is a separate change, so using one fails loudly instead of being quietly
    * stored with the wrong semantics.
    */
  case object Streaming extends DatasetKind
}

/** Dataset name -> TemporalStore table, inside one shared namespace.
  *
  * Chronon names (`CHRONON_METADATA`, `TEAM_GROUP_BY_V1_BATCH`) are already identifier-like, but
  * the proxy rejects a `/` in either name, and a dataset is caller-supplied. Rewriting a name
  * could make two datasets share a table, so a name with anything outside `[A-Za-z0-9_.-]` is
  * refused rather than rewritten.
  */
final class DatasetRouting(val namespace: String) {
  require(
    namespace.nonEmpty && !namespace.contains('/') && !namespace.contains(':'),
    s"invalid namespace '$namespace' (it must be non-empty and contain no '/' or ':')"
  )

  def tableFor(dataset: String): TableRef = {
    require(dataset != null && dataset.nonEmpty, "dataset name is required")
    require(
      dataset.forall(DatasetRouting.isTableChar),
      s"dataset '$dataset' has characters outside [A-Za-z0-9_.-]; rename it rather than risk two datasets sharing a table"
    )
    TableRef(namespace, dataset)
  }

  def kindOf(dataset: String): DatasetKind = DatasetRouting.kindOf(dataset)
}

object DatasetRouting {
  val DefaultNamespace = "chronon"

  /** Chronon's `Constants.MetadataDataset`. */
  val MetadataDataset = "CHRONON_METADATA"

  val StreamingSuffix = "_STREAMING"

  private def isTableChar(c: Char): Boolean =
    (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '.' || c == '-'

  def kindOf(dataset: String): DatasetKind =
    if (dataset == MetadataDataset) DatasetKind.Metadata
    else if (dataset.endsWith(StreamingSuffix)) DatasetKind.Streaming
    else DatasetKind.Batch
}
