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
import temporalstore.v1.{Command, CommandResponse, HashEntry, HashGet, HashMultiGet, HashMultiSetIfTimestampOlder}

/** Chronon's `KVStore` on TemporalStore, for the batch and metadata datasets.
  *
  * Layout: one table per dataset inside one namespace; one hash per Chronon key, named
  * `<namespace>:<dataset>:` + [[KeyEncoding.encodeKey]] (the prefix because keys are shard-wide,
  * see [[TableRef]]), with two fields: `v` (the value bytes) and `_ts` (the version
  * timestamp). A write is `HashMultiSetIfTimestampOlder` on `_ts`, so the newest version wins
  * whatever order writers arrive in; a read is `HashMultiGet` of both fields. Only the latest
  * version of a key is kept, which is what Chronon serves from a batch or metadata dataset.
  *
  * Durability: writes are issued on the server's ordinary write path, which commits durably before
  * it answers. The adapter never asks for the asynchronous-storage mode, and that mode is a
  * per-shard server setting, not something a caller turns on per request.
  * TODO: an explicit opt-out flag for the fast asynchronous mode belongs here when a caller needs
  * it; until then durable is the only behavior and there is nothing to configure.
  *
  * Out of scope here, and refused or left to the trait instead of half-done:
  *   - `<name>_STREAMING` datasets (timelines and tiles): the streaming path is a separate change.
  *     A read answers `Failure(UnsupportedOperationException)` per request, a write fails.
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
    requireServed(dataset)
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
    val results = new Array[Try[Seq[TimedValue]]](requests.size)
    // Group by dataset, remembering each request's position so the answer can be put back in order
    // and, above all, so each response carries the SAME GetRequest object it was asked with.
    val byDataset = requests.zipWithIndex.groupBy(_._1.dataset)
    val perDataset: Seq[Future[Unit]] = byDataset.toSeq.map { case (dataset, indexed) =>
      Try(requireServed(dataset)) match {
        case Failure(e) =>
          indexed.foreach { case (_, i) => results(i) = Failure(e) }
          Future.successful(())
        case Success(_) =>
          val table = routing.tableFor(dataset)
          val literal = DatasetRouting.kindOf(dataset) == DatasetKind.Metadata
          val chunks = indexed.grouped(config.maxBatchCommands).toSeq
          Future
            .sequence(chunks.map { chunk =>
              val commands = chunk.map { case (r, _) => readCommand(table, r, literal) }
              client.execute(table, commands).map { responses =>
                chunk.zip(responses).foreach { case ((request, i), response) =>
                  results(i) = decodeRead(request, response)
                }
              }.recover {
                // A table nobody has created holds nothing: every key in it is simply absent.
                case e: TableNotFoundException =>
                  chunk.foreach { case (r, i) => results(i) = Failure(new NoSuchElementException(e.getMessage)) }
                case e: Throwable =>
                  chunk.foreach { case (_, i) => results(i) = Failure(e) }
              }
            })
            .map(_ => ())
      }
    }
    Future.sequence(perDataset).map { _ =>
      requests.indices.map(i => GetResponse(requests(i), results(i)))
    }
  }

  override def multiPut(keyValueDatasets: Seq[PutRequest]): Future[Seq[Boolean]] = {
    Try(keyValueDatasets.map(_.dataset).distinct.foreach(requireServed)) match {
      case Failure(e) => return Future.failed(e)
      case Success(_) => ()
    }
    val outcome = new Array[Boolean](keyValueDatasets.size)
    // The adapter stamps a missing timestamp itself, once per call: TemporalStore applies no
    // clock of its own to this write, so an unstamped put would have no version to order by.
    val stamp = clock()
    val byDataset = keyValueDatasets.zipWithIndex.groupBy(_._1.dataset)
    // Chunks of one dataset run one after another, so two puts of the same key keep their order.
    val perDataset: Seq[Future[Unit]] = byDataset.toSeq.map { case (dataset, indexed) =>
      val table = routing.tableFor(dataset)
      val literal = DatasetRouting.kindOf(dataset) == DatasetKind.Metadata
      val chunks = chunkWrites(indexed)
      chunks.foldLeft(Future.successful(())) { (previous, chunk) =>
        previous.flatMap { _ =>
          val commands = chunk.map { case (p, _) => writeCommand(table, p, literal, stamp) }
          executeCreatingTable(table, commands).map { responses =>
            chunk.zip(responses).foreach { case ((_, i), response) =>
              outcome(i) = response.status.exists(_.ok)
            }
          }.recover { case e: Throwable =>
            logger.warn(s"multiPut of ${chunk.size} rows to $dataset failed: ${e.getMessage}")
            chunk.foreach { case (_, i) => outcome(i) = false }
          }
        }
      }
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

  private def requireServed(dataset: String): Unit =
    if (DatasetRouting.kindOf(dataset) == DatasetKind.Streaming)
      throw new UnsupportedOperationException(
        s"dataset '$dataset' is a streaming dataset; this module serves batch and metadata datasets only"
      )

  private def readCommand(table: TableRef, request: GetRequest, literal: Boolean): Command =
    Command(
      kind = Command.Kind.HashMultiGet(
        HashMultiGet(
          key = table.keyPrefix + KeyEncoding.encodeKey(request.keyBytes, literal),
          fields = KeyEncoding.ReadFields
        )
      )
    )

  private def writeCommand(table: TableRef, put: PutRequest, literal: Boolean, stamp: Long): Command = {
    val millis = put.tsMillis.getOrElse(stamp)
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

  /** Split by command count and by payload bytes, so one call never exceeds the proxy's message limit. */
  private def chunkWrites(indexed: Seq[(PutRequest, Int)]): Seq[Seq[(PutRequest, Int)]] = {
    val chunks = ArrayBuffer.empty[Seq[(PutRequest, Int)]]
    var current = ArrayBuffer.empty[(PutRequest, Int)]
    var bytes = 0L
    indexed.foreach { item =>
      val size = item._1.keyBytes.length.toLong + item._1.valueBytes.length + 64
      if (current.nonEmpty && (current.size >= config.maxBatchCommands || bytes + size > config.maxBatchBytes)) {
        chunks += current.toList
        current = ArrayBuffer.empty
        bytes = 0L
      }
      current += item
      bytes += size
    }
    if (current.nonEmpty) chunks += current.toList
    chunks.toList
  }

  private def decodeRead(request: GetRequest, response: CommandResponse): Try[Seq[TimedValue]] = {
    if (response.status.exists(st => !st.ok && st.code.contains("not_found")))
      return Failure(new NoSuchElementException(s"no value for key in dataset ${request.dataset}"))
    if (!response.status.exists(_.ok))
      return Failure(
        new TemporalStoreException(
          "read refused: " + response.status.map(s => s"${s.code}: ${s.message}").getOrElse("no status")
        )
      )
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
