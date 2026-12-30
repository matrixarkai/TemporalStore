// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.{LinkedBlockingDeque, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.{Await, Future, Promise}
import scala.concurrent.duration._
import scala.util.{Failure, Success}

import ai.chronon.online.KVStore.{GetRequest, GetResponse}
import com.google.protobuf.ByteString
import org.scalatest.funsuite.AnyFunSuite
import temporalstore.v1.{Command, CommandResponse, FeaturePoint, Status}

class BoundedReadTest extends AnyFunSuite {
  private val ok = Some(Status(ok = true, code = "ok"))

  private def key(command: Command): String = command.kind match {
    case Command.Kind.HashMultiGet(read) => read.key
    case Command.Kind.FeatureQuery(read) => read.key
    case other => fail(s"unexpected read: $other")
  }

  private def answer(command: Command): CommandResponse = command.kind match {
    case Command.Kind.HashMultiGet(read) =>
      CommandResponse(status = ok, values = Seq(ByteString.copyFromUtf8(read.key),
        ByteString.copyFrom(KeyEncoding.timestampBytes(42L))),
        valuesPresent = Some(ByteString.copyFrom(Array[Byte](3))))
    case Command.Kind.FeatureQuery(read) =>
      CommandResponse(status = ok, featurePoints = Seq(FeaturePoint(
        timestampMs = 42L, value = ByteString.copyFromUtf8(read.key))))
    case other => fail(s"unexpected read: $other")
  }

  private class GatedClient extends TemporalStoreClient {
    case class Pending(commands: Seq[Command], result: Promise[Seq[CommandResponse]])
    val queue = new LinkedBlockingDeque[Pending]()
    val calls = new AtomicInteger
    val active = new AtomicInteger
    val peak = new AtomicInteger

    override def execute(table: TableRef, commands: Seq[Command]): Future[Seq[CommandResponse]] = {
      calls.incrementAndGet()
      val now = active.incrementAndGet()
      peak.updateAndGet(previous => math.max(previous, now))
      val result = Promise[Seq[CommandResponse]]()
      queue.addLast(Pending(commands, result))
      result.future
    }

    def complete(error: Option[Throwable] = None): Seq[String] = {
      // Completing the newest pending call first forces output order to differ from RPC order.
      val pending = queue.pollLast(5, TimeUnit.SECONDS)
      assert(pending != null, "read worker stopped before consuming every batch")
      active.decrementAndGet()
      error match {
        case Some(failure) => pending.result.failure(failure)
        case None => pending.result.success(pending.commands.map(answer))
      }
      pending.commands.map(key)
    }
    override def close(): Unit = ()
  }

  private def store(client: TemporalStoreClient, limit: Int, batch: Int = 2): TemporalStoreKVStore =
    new TemporalStoreKVStore(TemporalStoreConfig("unused:1", maxBatchCommands = batch,
      maxConcurrentReadBatches = limit), client, None, () => 100L)

  private def expectedKey(request: GetRequest): String = {
    val table = new DatasetRouting("chronon").tableFor(request.dataset)
    table.keyPrefix + KeyEncoding.encodeKey(request.keyBytes,
      DatasetRouting.kindOf(request.dataset) == DatasetKind.Metadata)
  }

  private def batchCount(requests: Seq[GetRequest], size: Int): Int =
    requests.groupBy(_.dataset).values.map(rows => (rows.size + size - 1) / size).sum

  private def verify(requests: Seq[GetRequest], responses: Seq[GetResponse]): Unit = {
    assert(responses.size == requests.size)
    requests.iterator.zip(responses.iterator).foreach { case (request, response) =>
      assert(response.request eq request)
      val values = response.values.get
      assert(values.size == 1 && values.head.millis == 42L)
      assert(new String(values.head.bytes, UTF_8) == expectedKey(request))
    }
  }

  test("one read limit covers all datasets and reversed completions retain row identity") {
    val requests = (0 until 101).map { i =>
      val dataset = if (i % 5 == 0) "CHRONON_METADATA"
        else if (i % 5 == 1) "GB_STREAMING" else s"GB_${i % 5}_BATCH"
      GetRequest(Array[Byte](i.toByte, 0xff.toByte), dataset)
    }
    val client = new GatedClient
    val result = store(client, limit = 3).multiGet(requests)
    assert(client.calls.get == 3 && client.active.get == 3)
    for (_ <- 0 until batchCount(requests, 2)) client.complete()
    verify(requests, Await.result(result, 10.seconds))
    assert(client.peak.get == 3 && client.active.get == 0)
    assert(client.calls.get == batchCount(requests, 2))
  }

  test("a serial read limit retains duplicate requests without eagerly creating more calls") {
    val repeated = GetRequest(Array[Byte](0, 0xff.toByte), "GB_BATCH")
    val requests = List.fill(9)(repeated)
    val client = new GatedClient
    val result = store(client, limit = 1).multiGet(requests)
    assert(client.calls.get == 1)
    for (_ <- 0 until batchCount(requests, 2)) client.complete()
    verify(requests, Await.result(result, 10.seconds))
    assert(client.peak.get == 1)
  }

  test("failed chunks release their slot and all remaining chunks finish") {
    val requests = (0 until 31).map(i => GetRequest(s"key-$i".getBytes(UTF_8), "GB_BATCH"))
    val client = new GatedClient
    val result = store(client, limit = 2).multiGet(requests)
    val missing = client.complete(Some(new TableNotFoundException("table not found"))).toSet
    val refused = client.complete(Some(new IllegalStateException("backend refused"))).toSet
    for (_ <- 2 until batchCount(requests, 2)) client.complete()
    val responses = Await.result(result, 10.seconds)
    requests.iterator.zip(responses.iterator).foreach { case (request, response) =>
      assert(response.request eq request)
      val encoded = expectedKey(request)
      response.values match {
        case Failure(error) if missing(encoded) => assert(error.isInstanceOf[java.util.NoSuchElementException])
        case Failure(error) if refused(encoded) => assert(error.isInstanceOf[IllegalStateException])
        case Success(values) =>
          assert(!missing(encoded) && !refused(encoded))
          assert(new String(values.head.bytes, UTF_8) == encoded)
        case other => fail(s"unexpected outcome: $other")
      }
    }
    assert(client.calls.get == batchCount(requests, 2) && client.peak.get == 2)
  }

  test("an empty request starts no RPC") {
    val client = new GatedClient
    assert(Await.result(store(client, limit = 8).multiGet(Seq.empty), 5.seconds).isEmpty)
    assert(client.calls.get == 0)
  }

  test("large reads create only the configured number of outstanding batches") {
    val requests = (0 until 4096).map(i => GetRequest(s"key-$i".getBytes(UTF_8), s"GB_${i % 20}_BATCH"))
    val client = new GatedClient
    val result = store(client, limit = 4, batch = 1).multiGet(requests)
    assert(client.calls.get == 4 && client.queue.size == 4)
    for (_ <- requests) client.complete()
    verify(requests, Await.result(result, 10.seconds))
    assert(client.peak.get == 4 && client.calls.get == 4096)
  }

  test("response assembly traverses a list without indexed lookups") {
    class CountingRequests extends scala.collection.AbstractSeq[GetRequest] {
      private val rows = (0 until 2000).map(i => GetRequest(s"key-$i".getBytes(UTF_8), "GB_BATCH")).toList
      val lookups = new AtomicInteger
      override def length: Int = rows.length
      override def iterator: Iterator[GetRequest] = rows.iterator
      override def apply(index: Int): GetRequest = {
        lookups.incrementAndGet()
        rows(index)
      }
    }
    val requests = new CountingRequests
    val client = new TemporalStoreClient {
      override def execute(table: TableRef, commands: Seq[Command]): Future[Seq[CommandResponse]] =
        Future.successful(commands.map(answer))
      override def close(): Unit = ()
    }
    val responses = Await.result(store(client, limit = 3).multiGet(requests), 10.seconds)
    verify(requests, responses)
    assert(requests.lookups.get == 0)
  }

  test("read concurrency and command limits are validated at construction and from properties") {
    assert(TemporalStoreConfig("unused:1").maxConcurrentReadBatches == 8)
    assert(TemporalStoreConfig.fromProps(Map(TemporalStoreConfig.ProxyTargetKey -> "unused:1",
      TemporalStoreConfig.MaxConcurrentReadBatchesKey -> "3")).maxConcurrentReadBatches == 3)
    for (limit <- Seq(0, -1, 33)) intercept[IllegalArgumentException] {
      TemporalStoreConfig("unused:1", maxConcurrentReadBatches = limit)
    }
    intercept[IllegalArgumentException] { TemporalStoreConfig("unused:1", maxBatchCommands = 0) }
  }
}
