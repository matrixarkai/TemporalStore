// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore

import java.util.concurrent.{LinkedBlockingQueue, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.{Await, Future, Promise}
import scala.concurrent.duration._

import ai.chronon.online.KVStore.PutRequest
import org.scalatest.funsuite.AnyFunSuite
import temporalstore.v1.{Command, CommandResponse, Status}

class LazyWriteTest extends AnyFunSuite {
  private class GatedClient extends TemporalStoreClient {
    case class Pending(table: TableRef, commands: Seq[Command], result: Promise[Seq[CommandResponse]])
    val queue = new LinkedBlockingQueue[Pending]()
    val calls = new AtomicInteger
    override def execute(table: TableRef, commands: Seq[Command]): Future[Seq[CommandResponse]] = {
      calls.incrementAndGet()
      val result = Promise[Seq[CommandResponse]]()
      queue.add(Pending(table, commands, result))
      result.future
    }
    def next(): Pending = {
      val pending = queue.poll(5, TimeUnit.SECONDS)
      assert(pending != null, "write sequence stopped before its next batch")
      pending
    }
    def succeed(pending: Pending): Unit = pending.result.success(
      pending.commands.map(_ => CommandResponse(status = Some(Status(ok = true, code = "ok")))))
    override def close(): Unit = ()
  }

  private def row(value: Byte, size: Int = 1): PutRequest =
    PutRequest(Array[Byte](1), Array.fill[Byte](size)(value), "GB_BATCH", None)

  private def store(client: TemporalStoreClient, count: Int = 2, bytes: Int = 4096): TemporalStoreKVStore =
    new TemporalStoreKVStore(TemporalStoreConfig("unused:1", maxBatchCommands = count,
      maxBatchBytes = bytes), client, None, () => 42L)

  private def chunks(adapter: TemporalStoreKVStore, rows: Seq[(PutRequest, Int)]): Iterator[Seq[(PutRequest, Int)]] = {
    val method = classOf[TemporalStoreKVStore].getDeclaredMethods.find(_.getName.endsWith("chunkWrites")).get
    method.setAccessible(true)
    method.invoke(adapter, rows).asInstanceOf[Iterator[Seq[(PutRequest, Int)]]]
  }

  test("write chunking consumes only the next command-bounded batch") {
    val consumed = new AtomicInteger
    val rows = new scala.collection.AbstractSeq[(PutRequest, Int)] {
      override def length: Int = 10000
      override def apply(index: Int): (PutRequest, Int) = (row(index.toByte), index)
      override def iterator: Iterator[(PutRequest, Int)] = (0 until length).iterator.map { index =>
        consumed.incrementAndGet()
        apply(index)
      }
    }
    val iterator = chunks(store(new GatedClient), rows)
    assert(consumed.get == 0)
    assert(iterator.next().map(_._2) == Seq(0, 1))
    assert(consumed.get == 2)
    assert(iterator.next().map(_._2) == Seq(2, 3))
    assert(consumed.get == 4)
  }

  test("byte boundaries and an oversized row preserve batch order") {
    val rows = Seq(row(1), row(2), row(3, 200), row(4), row(5)).zipWithIndex
    val iterator = chunks(store(new GatedClient, count = 10, bytes = 132), rows)
    assert(iterator.map(_.map(_._2)).toList == List(Seq(0, 1), Seq(2), Seq(3, 4)))
    assert(!iterator.hasNext)
    intercept[java.util.NoSuchElementException](iterator.next())
  }

  test("one dataset writes sequentially and continues after a failed batch") {
    val client = new GatedClient
    val rows = (0 until 9).map(i => row(i.toByte))
    val result = store(client).multiPut(rows)
    val first = client.next()
    assert(client.calls.get == 1 && client.queue.isEmpty)
    assert(first.commands.map(_.getHashMultiSetIfTimestampOlder.entries.head.value.byteAt(0)) == Seq[Byte](0, 1))
    first.result.failure(new IllegalStateException("refused batch"))
    val emitted = scala.collection.mutable.ArrayBuffer.empty[Byte]
    for (_ <- 0 until 4) {
      val pending = client.next()
      assert(client.queue.isEmpty)
      emitted ++= pending.commands.map(_.getHashMultiSetIfTimestampOlder.entries.head.value.byteAt(0))
      client.succeed(pending)
    }
    assert(Await.result(result, 10.seconds) == Seq(false, false) ++ Seq.fill(7)(true))
    assert(emitted.toSeq == (2 until 9).map(_.toByte))
    assert(client.calls.get == 5)
  }

  test("many immediately completed write batches do not build a recursive call stack") {
    val calls = new AtomicInteger
    val client = new TemporalStoreClient {
      override def execute(table: TableRef, commands: Seq[Command]): Future[Seq[CommandResponse]] = {
        calls.incrementAndGet()
        Future.successful(commands.map(_ => CommandResponse(status = Some(Status(ok = true, code = "ok")))))
      }
      override def close(): Unit = ()
    }
    assert(Await.result(store(client, count = 1).multiPut((0 until 10000).map(i => row(i.toByte))),
      20.seconds).forall(identity))
    assert(calls.get == 10000)
  }

  test("interleaved datasets retain their own order and return outcomes in input order") {
    val client = new GatedClient
    val rows = (0 until 21).map(i => row(i.toByte).copy(dataset = s"GB_${i % 3}_BATCH"))
    val result = store(client).multiPut(rows)
    val seen = scala.collection.mutable.Map.empty[String, Vector[Byte]]
    val failed = scala.collection.mutable.Set.empty[Byte]
    for (index <- 0 until 12) {
      val pending = client.next()
      val values = pending.commands.map(_.getHashMultiSetIfTimestampOlder.entries.head.value.byteAt(0))
      val dataset = pending.table.table
      seen.update(dataset, seen.getOrElse(dataset, Vector.empty) ++ values)
      if (index == 1) {
        failed ++= values
        pending.result.failure(new IllegalStateException("one dataset batch failed"))
      } else client.succeed(pending)
    }
    val outcome = Await.result(result, 10.seconds)
    assert(outcome == rows.map(request => !failed(request.valueBytes(0))))
    for (dataset <- 0 until 3) {
      val expected = rows.filter(_.dataset == s"GB_${dataset}_BATCH").map(_.valueBytes(0))
      val table = new DatasetRouting("chronon").tableFor(s"GB_${dataset}_BATCH").table
      assert(seen(table) == expected)
    }
    assert(client.calls.get == 12 && failed.size == 2)
  }

  test("empty writes start no RPC") {
    val client = new GatedClient
    assert(Await.result(store(client).multiPut(Seq.empty), 5.seconds).isEmpty)
    assert(client.calls.get == 0)
  }
}
