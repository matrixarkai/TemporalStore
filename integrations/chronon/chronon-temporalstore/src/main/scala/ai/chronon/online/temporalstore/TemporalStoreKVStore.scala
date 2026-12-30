// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore

import java.util.NoSuchElementException

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration._
import scala.concurrent.{Await, Future}
import scala.util.{Failure, Success, Try}

import ai.chronon.online.KVStore
import ai.chronon.online.KVStore.{GetRequest, GetResponse, PutRequest, TimedValue}
import com.google.protobuf.ByteString
import temporalstore.v1.{
  Command,
  CommandResponse,
  FeatureAppend,
  FeatureAppendWithPolicy,
  FeaturePoint,
  FeatureQuery,
  FeatureWritePolicy,
  HashEntry,
  HashGet,
  HashMultiGet,
  HashMultiSetIfTimestampOlder
}

/** Chronon's `KVStore` on TemporalStore, for the batch, metadata and streaming datasets.
  *
  * Batch/metadata layout: one table per dataset inside one namespace; one hash per Chronon key,
  * named `<namespace>:<dataset>:` + [[KeyEncoding.encodeKey]] (the prefix because keys are
  * shard-wide, see [[TableRef]]), with two fields: `v` (the value bytes) and `_ts` (the version
  * timestamp). A write is `HashMultiSetIfTimestampOlder` on `_ts`, so the newest version wins
  * whatever order writers arrive in; a read is `HashMultiGet` of both fields. Only the latest
  * version of a key is kept, which is what Chronon serves from a batch or metadata dataset.
  *
  * Streaming layout (`<name>_STREAMING`): each key is a TemporalStore feature series, same table
  * and key-prefix scheme as above but always hex-encoded (never the metadata dataset's literal
  * branch). Two shapes, chosen per dataset by `config.tiledDatasets`:
  *
  *   - '''untiled''' (the default for a `_STREAMING` dataset): every `PutRequest` is a pure
  *     `FeatureAppend` — a new point, never an overwrite, exactly what Chronon's Flink/Spark
  *     streaming writer re-emits as events land (see `AvroCodecFn.scala`'s untiled path). A read
  *     with `afterTsMillis` set is a `FeatureQuery{start_ms = afterTsMillis, end_ms = now}`.
  *   - '''tiled''' (dataset name listed in `config.tiledDatasets`): Chronon's tiled Flink writer
  *     (`TiledAvroCodecFn.scala`) re-emits the *same* tile repeatedly with a growing IR, keyed by
  *     `tsMillis = latest event ts in the tile`, as a `PutRequest` that looks, on the wire,
  *     '''identical''' to an untiled one — same `PutRequest(keyBytes, valueBytes, dataset,
  *     Some(tsMillis))` shape, same dataset-name convention. There is no field in `PutRequest` or
  *     `GetRequest` that says "this is a tile". The adapter floors `tsMillis` to
  *     `config.tileBucketMs` and writes `FeatureAppendWithPolicy{policy = UPSERT}` keyed on the
  *     floored timestamp. UPSERT, not REPLACE_EXISTING: the server applies REPLACE_EXISTING only
  *     when a point already exists at that exact timestamp (confirmed by reading
  *     `execute_on_shard.rs`'s policy match: `ReplaceExisting => exists`), so the FIRST write to a
  *     bucket would silently do nothing under REPLACE_EXISTING -- UPSERT writes unconditionally
  *     and overwrites in place at that timestamp, which is a growing tile's prior IR overwritten
  *     instead of piling up one point per re-emission. See the module README's "Tiled streaming"
  *     section for
  *     why one fixed bucket size is a known limitation, and [[TemporalStoreConfig.validate]] for
  *     the startup refusal when a tiled dataset is named with no bucket size configured.
  *
  * Durability: writes are issued on the server's ordinary write path, which commits durably before
  * it answers. The adapter never asks for the asynchronous-storage mode, and that mode is a
  * per-shard server setting, not something a caller turns on per request.
  * TODO: an explicit opt-out flag for the fast asynchronous mode belongs here when a caller needs
  * it; until then durable is the only behavior and there is nothing to configure.
  *
  * Out of scope here, and refused or left to the trait instead of half-done:
  *   - `bulkPut`: it is Spark-driver side; a standalone batch loader does that job.
  *   - `multiPutWithNotification`: not overridden, so the trait's default
  *     `UnsupportedOperationException` applies.
  */
class TemporalStoreKVStore(
    val config: TemporalStoreConfig,
    client: TemporalStoreClient,
    admin: Option[TableAdmin],
    clock: () => Long
) extends KVStore
    with AutoCloseable {

  def this(config: TemporalStoreConfig) =
    this(
      config,
      new GrpcTemporalStoreClient(config)(scala.concurrent.ExecutionContext.global),
      config.metaAdminUrl.map(url => new HttpTableAdmin(config, url, config.metaAdminToken)),
      () => System.currentTimeMillis()
    )

  private val routing = new DatasetRouting(config.namespace)

  /** A key no Chronon key can equal (every Chronon key encodes to `s:` or `h:`); reading it asks
    * "does this table exist" and changes nothing.
    */
  private val ProbeKey = "__temporalstore_probe__"

  /** Idempotent create-if-absent.
    *
    * `ProxyService` can read and write a table but has no call that creates one, so creation goes
    * through the metaserver's admin endpoint ([[TableAdmin]], configured by
    * `temporalstore.meta.admin.url`); asking for a table that exists is a no-op. Without an admin
    * endpoint the most this can do is check: it returns if the table exists and otherwise throws
    * an exception that says how to fix it.
    */
  override def create(dataset: String): Unit = {
    val table = routing.tableFor(dataset)
    admin match {
      case Some(a) => a.ensureTable(table)
      case None =>
        val probe = Command(
          kind = Command.Kind.HashGet(HashGet(key = table.keyPrefix + ProbeKey, field = KeyEncoding.ValueField))
        )
        try Await.result(client.execute(table, Seq(probe)), (config.timeoutMillis + 1000L).millis)
        catch {
          case e: TableNotFoundException =>
            throw new IllegalStateException(
              s"table ${table.namespace}/${table.table} does not exist and ${TemporalStoreConfig.MetaAdminUrlKey} " +
                "is not set, so the adapter cannot create it",
              e
            )
        }
    }
    ()
  }

  override def multiGet(requests: Seq[GetRequest]): Future[Seq[GetResponse]] = {
    if (requests.isEmpty) return Future.successful(Seq.empty)
    val results = new Array[Try[Seq[TimedValue]]](requests.size)
    // Group by dataset, remembering each request's position so the answer can be put back in order
    // and, above all, so each response carries the SAME GetRequest object it was asked with.
    val byDataset = requests.zipWithIndex.groupBy(_._1.dataset)
    val batches = byDataset.iterator.flatMap { case (dataset, indexed) =>
      val table = routing.tableFor(dataset)
      val kind = DatasetRouting.kindOf(dataset)
      indexed.grouped(config.maxBatchCommands).map(chunk => (table, kind, chunk))
    }
    // Each worker constructs only its next batch. Dataset grouping retains the input positions,
    // but command graphs and RPC futures are bounded across all datasets in this call.
    def worker(): Future[Unit] = {
      val next = batches.synchronized {
        if (batches.hasNext) Some(batches.next()) else None
      }
      next match {
        case None => Future.successful(())
        case Some((table, kind, chunk)) =>
          val read = kind match {
            case DatasetKind.Streaming =>
              client.execute(table, chunk.map { case (r, _) => readCommand(table, r, kind) })
            case _ =>
              val literal = kind == DatasetKind.Metadata
              val keys = chunk.map { case (r, _) => table.keyPrefix + KeyEncoding.encodeKey(r.keyBytes, literal) }
              client.readHashProjection(table, keys, KeyEncoding.ReadFields)
          }
          read.map { responses =>
            chunk.zip(responses).foreach { case ((request, i), response) =>
              results(i) = decodeRead(request, response, kind)
            }
          }.recover {
            // A table nobody has created holds nothing: every key in it is simply absent.
            case e: TableNotFoundException =>
              chunk.foreach { case (r, i) => results(i) = Failure(new NoSuchElementException(e.getMessage)) }
            case e: Throwable =>
              chunk.foreach { case (_, i) => results(i) = Failure(e) }
          }.flatMap(_ => worker())
      }
    }
    val workers = Seq.fill(math.min(config.maxConcurrentReadBatches, requests.size))(worker())
    Future.sequence(workers).map { _ =>
      requests.iterator.zip(results.iterator).map { case (request, result) => GetResponse(request, result) }.toVector
    }
  }

  override def multiPut(keyValueDatasets: Seq[PutRequest]): Future[Seq[Boolean]] = {
    val outcome = new Array[Boolean](keyValueDatasets.size)
    // The adapter stamps a missing timestamp itself, once per call: TemporalStore applies no
    // clock of its own to this write, so an unstamped put would have no version to order by.
    val stamp = clock()
    val byDataset = keyValueDatasets.zipWithIndex.groupBy(_._1.dataset)
    // Chunks of one dataset run one after another, so two puts of the same key keep their order.
    val perDataset: Seq[Future[Unit]] = byDataset.toSeq.map { case (dataset, indexed) =>
      val table = routing.tableFor(dataset)
      val kind = DatasetRouting.kindOf(dataset)
      val tiled = kind == DatasetKind.Streaming && config.tiledDatasets.contains(dataset)
      val chunks = chunkWrites(indexed)
      def writeNext(): Future[Unit] = {
        if (!chunks.hasNext) Future.successful(())
        else {
          val chunk = chunks.next()
          val commands = chunk.map { case (p, _) => writeCommand(table, p, kind, tiled, stamp) }
          executeCreatingTable(table, commands).map { responses =>
            chunk.zip(responses).foreach { case ((_, i), response) =>
              outcome(i) = response.status.exists(_.ok)
            }
          }.recover { case e: Throwable =>
            logger.warn(s"multiPut of ${chunk.size} rows to $dataset failed: ${e.getMessage}")
            chunk.foreach { case (_, i) => outcome(i) = false }
          }.flatMap(_ => writeNext())
        }
      }
      Future.successful(()).flatMap(_ => writeNext())
    }
    Future.sequence(perDataset).map(_ => outcome.toSeq)
  }

  /** A write to a table that does not exist yet creates it (when an admin endpoint is configured)
    * and retries once. Chronon's metadata upload never calls `create`, so without this the first
    * upload into a fresh deployment would fail.
    */
  private def executeCreatingTable(table: TableRef, commands: Seq[Command]): Future[Seq[CommandResponse]] =
    client.execute(table, commands).recoverWith {
      case _: TableNotFoundException if admin.isDefined =>
        Future(admin.get.ensureTable(table)).flatMap(_ => client.execute(table, commands))
    }

  override def bulkPut(sourceOfflineTable: String, destinationOnlineDataSet: String, partition: String): Unit =
    throw new UnsupportedOperationException("use the standalone batch loader — see PR 2")

  override def close(): Unit = client.close()

  // -- helpers ----------------------------------------------------------------------------

  private def readCommand(table: TableRef, request: GetRequest, kind: DatasetKind): Command = kind match {
    case DatasetKind.Streaming =>
      Command(
        kind = Command.Kind.FeatureQuery(
          FeatureQuery(
            key = table.keyPrefix + KeyEncoding.encodeKey(request.keyBytes, literalAllowed = false),
            startMs = request.afterTsMillis.getOrElse(0L),
            endMs = clock(),
            // 0 asks the server for its own default bound rather than the adapter guessing one;
            // Chronon's own GetRequest carries no limit for this call to forward.
            limit = 0
          )
        )
      )
    case _ =>
      val literal = kind == DatasetKind.Metadata
      Command(
        kind = Command.Kind.HashMultiGet(
          HashMultiGet(
            key = table.keyPrefix + KeyEncoding.encodeKey(request.keyBytes, literal),
            fields = KeyEncoding.ReadFields
          )
        )
      )
  }

  private def writeCommand(table: TableRef, put: PutRequest, kind: DatasetKind, tiled: Boolean, stamp: Long): Command = {
    val millis = put.tsMillis.getOrElse(stamp)
    kind match {
      case DatasetKind.Streaming =>
        val key = table.keyPrefix + KeyEncoding.encodeKey(put.keyBytes, literalAllowed = false)
        val point = FeaturePoint(timestampMs = if (tiled) floorToBucket(millis) else millis, value = ByteString.copyFrom(put.valueBytes))
        if (tiled)
          Command(
            kind = Command.Kind.FeatureAppendWithPolicy(
              FeatureAppendWithPolicy(
                key = key,
                points = Seq(point),
                policy = FeatureWritePolicy.FEATURE_WRITE_POLICY_UPSERT
              )
            )
          )
        else
          Command(kind = Command.Kind.FeatureAppend(FeatureAppend(key = key, points = Seq(point))))
      case _ =>
        val literal = kind == DatasetKind.Metadata
        val ts = KeyEncoding.timestampOf(millis)
        Command(
          kind = Command.Kind.HashMultiSetIfTimestampOlder(
            HashMultiSetIfTimestampOlder(
              key = table.keyPrefix + KeyEncoding.encodeKey(put.keyBytes, literal),
              timestampField = KeyEncoding.TimestampField,
              timestampSeconds = ts.seconds,
              timestampNanos = ts.nanos,
              entries = Seq(
                HashEntry(field = KeyEncoding.ValueField, value = ByteString.copyFrom(put.valueBytes)),
                HashEntry(field = KeyEncoding.TimestampField, value = ts.toByteString)
              )
            )
          )
        )
    }
  }

  /** Floors a tiled write's timestamp to `config.tileBucketMs`, as decided in
    * [[TemporalStoreConfig.validate]]: a tiled dataset can only reach here with `tileBucketMs` set,
    * since the config that pairs a tiled dataset with no bucket size is refused at construction.
    */
  private def floorToBucket(millis: Long): Long = {
    val bucket = config.tileBucketMs.getOrElse(
      // Unreachable in practice: TemporalStoreConfig.validate refuses this combination eagerly,
      // at Api/config construction, long before any write reaches here.
      throw new IllegalStateException(
        s"tiled streaming write with no ${TemporalStoreConfig.TileBucketMsKey} configured; " +
          "this should have been refused at startup"
      )
    )
    millis - Math.floorMod(millis, bucket)
  }

  /** Split by command count and by payload bytes, so one call never exceeds the proxy's message limit. */
  private def chunkWrites(indexed: Seq[(PutRequest, Int)]): Iterator[Seq[(PutRequest, Int)]] = {
    val pending = indexed.iterator.buffered
    new Iterator[Seq[(PutRequest, Int)]] {
      override def hasNext: Boolean = pending.hasNext

      override def next(): Seq[(PutRequest, Int)] = {
        if (!hasNext) throw new NoSuchElementException("no write batches remain")
        val current = ArrayBuffer.empty[(PutRequest, Int)]
        var bytes = 0L
        var full = false
        while (current.size < config.maxBatchCommands && pending.hasNext && !full) {
          val item = pending.head
          val size = item._1.keyBytes.length.toLong + item._1.valueBytes.length + 64
          if (current.nonEmpty && bytes + size > config.maxBatchBytes)
            full = true
          else {
            current += pending.next()
            bytes += size
          }
        }
        current.toVector
      }
    }
  }

  private def decodeRead(request: GetRequest, response: CommandResponse, kind: DatasetKind): Try[Seq[TimedValue]] = {
    if (response.status.exists(st => !st.ok && st.code.contains("not_found")))
      return Failure(new NoSuchElementException(s"no value for key in dataset ${request.dataset}"))
    if (!response.status.exists(_.ok))
      return Failure(
        new TemporalStoreException(
          "read refused: " + response.status.map(s => s"${s.code}: ${s.message}").getOrElse("no status")
        )
      )
    kind match {
      case DatasetKind.Streaming =>
        // A feature query answers with however many points matched (zero is a normal, empty
        // timeline, not a missing key: there is no single-key "exists" check for a series).
        Success(response.featurePoints.map(p => TimedValue(p.value.toByteArray, p.timestampMs)))
      case _ =>
        def present(i: Int): Boolean = response.valuesPresent match {
          case Some(bits) =>
            val bytes = bits.toByteArray
            i / 8 < bytes.length && ((bytes(i / 8) >> (i % 8)) & 1) == 1
          case None => i < response.values.size
        }
        val valueIx = 0
        val tsIx = 1
        if (response.values.size < 2 || !present(valueIx) || !present(tsIx))
          Failure(new NoSuchElementException(s"no value for key in dataset ${request.dataset}"))
        else {
          val millis = KeyEncoding.millisOf(response.values(tsIx).toByteArray)
          if (request.afterTsMillis.exists(millis < _)) Success(Seq.empty)
          else Success(Seq(TimedValue(response.values(valueIx).toByteArray, millis)))
        }
    }
  }
}
