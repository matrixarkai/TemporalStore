// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.matrixark.chronon.loader

import java.nio.charset.StandardCharsets
import java.util.concurrent.{ExecutorService, Executors, Semaphore, TimeUnit}
import java.util.concurrent.atomic.AtomicLong

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.control.NonFatal

import temporalstore.v1.Command

/** How the loader batches and retries. */
final case class LoaderSettings(
    namespace: String = Layout.DefaultNamespace,
    timeoutMillis: Long = 10000L,
    maxBatchCommands: Int = 256,
    maxBatchBytes: Int = 4 * 1024 * 1024,
    /** Batches in flight at once. Memory is bounded by about `parallelism * maxBatchBytes`. */
    parallelism: Int = 4,
    /** Extra attempts for a batch whose rows were not all accepted. Safe: the write is idempotent. */
    retries: Int = 3,
    retryBackoffMillis: Long = 200L
) {
  require(maxBatchCommands > 0 && maxBatchBytes > 0 && parallelism > 0 && retries >= 0, "invalid loader settings")
}

/** The outcome of one partition load.
  *
  * `rowsWritten` counts rows the server ACCEPTED. A stale row (its partition is older than what is
  * stored) is accepted and then ignored by the server, so this is not "rows that changed";
  * that is the point of a write that is safe to repeat.
  */
final case class LoadReport(
    dataset: String,
    ds: String,
    batchEndTsMillis: Long,
    rowsWritten: Long,
    batches: Long,
    retriedBatches: Long,
    servingInfoWritten: Boolean,
    read: ReadStats
)

/** A load that did not finish. The serving-info row is written last, so a failed load never
  * announces a batch end for data that is not all there.
  */
class LoadFailedException(message: String, cause: Throwable = null) extends LoaderException(message, cause)

/** Loads one partition of a Chronon upload table into TemporalStore.
  *
  * Every row, the `group_by_serving_info` row included, is written with the same
  * `HashMultiSetIfTimestampOlder` the KVStore adapter uses, stamped `batchEndTsMillis` of the
  * partition. That write keeps the NEWEST version of a key whatever order writers arrive in, which
  * gives the loader three properties without any bookkeeping of its own:
  *
  *   - a retry of a load that already finished changes nothing (same timestamp, not strictly newer);
  *   - a retry of a load that stopped half way finishes it;
  *   - loading an OLDER partition over a newer one leaves the newer values in place.
  *
  * Rows are sent as `BatchExecuteRequest`s of up to `maxBatchCommands` commands or `maxBatchBytes`
  * bytes. The proxy routes each command to its shard from the table and key, so a batch may span
  * shards; the loader keeps no topology.
  *
  * The serving-info row goes LAST, after every data row was accepted: Chronon's fetcher reads it to
  * learn where the batch ends and where streaming begins, so it must not run ahead of the data.
  */
final class BatchLoader(
    client: LoaderClient,
    admin: Option[TableAdmin],
    reader: UploadTableReader,
    settings: LoaderSettings,
    time: PartitionTime
) {

  private val servingInfoKey = Layout.ServingInfoKey.getBytes(StandardCharsets.UTF_8)

  def load(location: String, dataset: String, ds: String): LoadReport = {
    val table = tableFor(dataset)
    val ts = time.batchEndTsMillis(ds) // also validates ds; nothing has been touched yet

    admin.foreach(_.ensureTable(table))

    val pool: ExecutorService = Executors.newFixedThreadPool(settings.parallelism)
    val inFlight = new Semaphore(settings.parallelism)
    val failures = new java.util.concurrent.ConcurrentLinkedQueue[Throwable]()
    val written = new AtomicLong(0)
    val batches = new AtomicLong(0)
    val retried = new AtomicLong(0)

    def submit(rows: Seq[UploadRow]): Unit = {
      inFlight.acquire()
      batches.incrementAndGet()
      pool.execute(new Runnable {
        override def run(): Unit =
          try {
            val attempts = writeBatch(table, rows, ts)
            if (attempts > 1) retried.incrementAndGet()
            written.addAndGet(rows.size.toLong)
          } catch { case NonFatal(e) => failures.add(e) }
          finally inFlight.release()
      })
    }

    var servingInfo: Option[UploadRow] = None
    var current = ArrayBuffer.empty[UploadRow]
    var currentBytes = 0L
    def flush(): Unit = if (current.nonEmpty) {
      submit(current.toList)
      current = ArrayBuffer.empty
      currentBytes = 0L
    }

    val stats =
      try {
        val s = reader.forEachRow(location, ds) { row =>
          if (java.util.Arrays.equals(row.key, servingInfoKey)) {
            if (servingInfo.isDefined)
              throw new LoadFailedException(s"$location has more than one ${Layout.ServingInfoKey} row for ds=$ds")
            servingInfo = Some(row)
          } else {
            // A failure already seen stops the read early; there is no point queueing more.
            if (!failures.isEmpty) throw new LoadFailedException("a batch failed; stopping the read")
            val size = row.key.length.toLong + row.value.length + 96
            if (current.nonEmpty && (current.size >= settings.maxBatchCommands || currentBytes + size > settings.maxBatchBytes))
              flush()
            current += row
            currentBytes += size
          }
        }
        flush()
        s
      } catch {
        case NonFatal(e) =>
          pool.shutdown()
          pool.awaitTermination(settings.timeoutMillis * (settings.retries + 2L), TimeUnit.MILLISECONDS)
          // If the read stopped because a batch failed, report that batch's error, not ours.
          throw (if (!failures.isEmpty) wrap(failures.peek(), failures) else wrap(e, failures))
      }
    pool.shutdown()
    pool.awaitTermination(Long.MaxValue, TimeUnit.NANOSECONDS)
    if (!failures.isEmpty) throw wrap(failures.peek(), failures)

    if (stats.rowsMatched == 0)
      throw new LoadFailedException(
        s"no rows for ds=$ds under $location (scanned ${stats.rowsScanned} rows in ${stats.files} files); nothing was written"
      )

    val servingInfoWritten = servingInfo match {
      case Some(row) =>
        try writeBatch(table, Seq(row), ts)
        catch { case NonFatal(e) => throw wrap(e, failures) }
        true
      case None => false
    }
    LoadReport(
      dataset = dataset,
      ds = ds,
      batchEndTsMillis = ts,
      rowsWritten = written.get + (if (servingInfoWritten) 1 else 0),
      batches = batches.get + (if (servingInfoWritten) 1 else 0),
      retriedBatches = retried.get,
      servingInfoWritten = servingInfoWritten,
      read = stats
    )
  }

  private def wrap(e: Throwable, failures: java.util.Collection[Throwable]): LoadFailedException = e match {
    case l: LoadFailedException => l
    case _ =>
      new LoadFailedException(
        s"load failed (${failures.size} failed batch(es)); the serving-info row was NOT written. First error: ${e.getMessage}",
        e
      )
  }

  private def tableFor(dataset: String): TableRef = {
    require(dataset != null && dataset.nonEmpty, "dataset is required")
    require(
      dataset.forall(c => c.isLetterOrDigit && c < 128 || c == '_' || c == '.' || c == '-'),
      s"dataset '$dataset' has characters outside [A-Za-z0-9_.-]"
    )
    require(
      !dataset.endsWith(Layout.StreamingSuffix),
      s"dataset '$dataset' is a streaming dataset; the loader writes batch datasets (<group_by>_BATCH)"
    )
    require(
      dataset != Layout.MetadataDataset,
      s"dataset '$dataset' is the metadata dataset; the loader writes batch datasets (<group_by>_BATCH)"
    )
    TableRef(settings.namespace, dataset)
  }

  /** Write `rows` as one batch, retrying the rows that were not accepted. Returns the attempts used. */
  private def writeBatch(table: TableRef, rows: Seq[UploadRow], ts: Long): Int = {
    var pending: Seq[UploadRow] = rows
    var attempt = 0
    var lastError = ""
    while (pending.nonEmpty && attempt <= settings.retries) {
      if (attempt > 0) Thread.sleep(settings.retryBackoffMillis * attempt)
      attempt += 1
      val commands: Seq[Command] = pending.map(r => Layout.writeCommand(table, r.key, r.value, ts))
      try {
        val responses = Await.result(client.execute(table, commands), (settings.timeoutMillis + 2000L).millis)
        val rejected = pending.zip(responses).filterNot { case (_, resp) => resp.status.exists(_.ok) }
        if (rejected.nonEmpty)
          lastError = s"${rejected.size} of ${pending.size} rows refused: " +
            rejected.head._2.status.map(s => s"${s.code}: ${s.message}").getOrElse("no status")
        pending = rejected.map(_._1)
      } catch {
        case e: TableNotFoundException =>
          // Retrying cannot create a table; say how to.
          throw new LoadFailedException(
            s"table ${table.namespace}/${table.table} does not exist and no admin endpoint was given to create it " +
              "(pass --meta-admin-url)",
            e
          )
        case NonFatal(e) => lastError = e.toString
      }
    }
    if (pending.nonEmpty)
      throw new LoadFailedException(
        s"${pending.size} rows of a batch were not accepted after $attempt attempts on ${table.namespace}/${table.table}: $lastError"
      )
    attempt
  }
}
