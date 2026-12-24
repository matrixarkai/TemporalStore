// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore

import java.net.InetSocketAddress
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.{Await, ExecutionContext}
import scala.concurrent.duration._

import com.google.protobuf.ByteString
import io.grpc.{ServerServiceDefinition, Status => GrpcStatus}
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.grpc.stub.{ServerCalls, StreamObserver}
import org.scalatest.funsuite.AnyFunSuite
import temporalstore.v1._

class SharedProjectionTest extends AnyFunSuite {
  private implicit val ec: ExecutionContext = ExecutionContext.global
  private val table = TableRef("chronon", "T_GB_BATCH")
  private val ok = Some(Status(ok = true, code = "ok"))

  private def reply(rows: Seq[CommandResponse]): ProxyStreamEvent =
    ProxyStreamEvent(status = ok, batchExecute = Some(BatchExecuteResponse(status = ok, responses = rows)))

  private def withClient(
      projection: ProxyHashBatchGetRequest => ProxyStreamEvent,
      legacy: ProxyStreamRequest => ProxyStreamEvent = _ => throw new AssertionError("unexpected fallback")
  )(run: GrpcTemporalStoreClient => Unit): Unit = {
    def unary[A, B](f: A => B): ServerCalls.UnaryMethod[A, B] = new ServerCalls.UnaryMethod[A, B] {
      override def invoke(request: A, observer: StreamObserver[B]): Unit =
        try {
          observer.onNext(f(request))
          observer.onCompleted()
        } catch { case error: Throwable => observer.onError(error) }
    }
    val service = ServerServiceDefinition.builder(ProxyServiceGrpc.SERVICE.getName)
      .addMethod(ProxyServiceGrpc.METHOD_PROXY_BATCH_HASH_MULTI_GET, ServerCalls.asyncUnaryCall(unary(projection)))
      .addMethod(ProxyServiceGrpc.METHOD_PROXY_EXECUTE, ServerCalls.asyncUnaryCall(unary(legacy)))
      .build()
    val server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
      .addService(service).build().start()
    val client = new GrpcTemporalStoreClient(TemporalStoreConfig(s"127.0.0.1:${server.getPort}"))
    try run(client)
    finally {
      client.close()
      server.shutdownNow()
      assert(server.awaitTermination(5, TimeUnit.SECONDS))
    }
  }

  test("shared reads keep duplicate keys, field order, presence and per-row refusals") {
    val keys = Seq("h:00ff", "s:metadata/key", "h:00ff")
    val rows = Seq(
      CommandResponse(status = ok, values = Seq(ByteString.EMPTY, ByteString.copyFromUtf8("ts")),
        valuesPresent = Some(ByteString.copyFrom(Array[Byte](3)))),
      CommandResponse(status = ok, values = Seq(ByteString.EMPTY, ByteString.EMPTY),
        valuesPresent = Some(ByteString.copyFrom(Array[Byte](0)))),
      CommandResponse(status = Some(Status(ok = false, code = "read_refused")))
    )
    withClient(request => {
      assert(request.namespaceName == table.namespace && request.tableName == table.table)
      assert(request.keys == keys)
      assert(request.fields == KeyEncoding.ReadFields)
      reply(rows)
    }) { client =>
      assert(Await.result(client.readHashProjection(table, keys, KeyEncoding.ReadFields), 5.seconds) == rows)
      assert(Await.result(client.readHashProjection(table, Seq.empty, KeyEncoding.ReadFields), 5.seconds).isEmpty)
    }
  }

  test("only UNIMPLEMENTED falls back and later calls skip the unsupported method") {
    val sharedCalls = new AtomicInteger
    val legacyCalls = new AtomicInteger
    withClient(_ => {
      sharedCalls.incrementAndGet()
      throw GrpcStatus.UNIMPLEMENTED.asRuntimeException()
    }, request => {
      legacyCalls.incrementAndGet()
      val commands = request.getBatchExecute.commands
      assert(commands.map(_.getHashMultiGet.key) == Seq("a", "a", "b"))
      assert(commands.forall(_.getHashMultiGet.fields == KeyEncoding.ReadFields))
      reply(commands.map(_ => CommandResponse(status = ok)))
    }) { client =>
      for (_ <- 0 until 2)
        assert(Await.result(client.readHashProjection(table, Seq("a", "a", "b"), KeyEncoding.ReadFields), 5.seconds).size == 3)
      assert(sharedCalls.get == 1 && legacyCalls.get == 2)
    }
  }

  test("authorization and resource errors never fall back or disable shared reads") {
    for (status <- Seq(GrpcStatus.PERMISSION_DENIED, GrpcStatus.RESOURCE_EXHAUSTED, GrpcStatus.DEADLINE_EXCEEDED)) {
      val calls = new AtomicInteger
      withClient(_ => {
        calls.incrementAndGet()
        throw status.asRuntimeException()
      }) { client =>
        for (_ <- 0 until 2) {
          val error = intercept[io.grpc.StatusRuntimeException] {
            Await.result(client.readHashProjection(table, Seq("a"), KeyEncoding.ReadFields), 5.seconds)
          }
          assert(GrpcStatus.fromThrowable(error).getCode == status.getCode)
        }
        assert(calls.get == 2)
      }
    }
  }

  test("shared reads reject malformed replies without falling back") {
    val malformed = Seq(
      reply(Seq.empty),
      ProxyStreamEvent(status = ok),
      reply(Seq(CommandResponse(status = ok))).copy(status = None),
      ProxyStreamEvent(status = ok, batchExecute = Some(BatchExecuteResponse(
        status = Some(Status(ok = false, code = "backend_unavailable")))))
    )
    malformed.foreach { event =>
      withClient(_ => event) { client =>
        intercept[TemporalStoreException] {
          Await.result(client.readHashProjection(table, Seq("a"), KeyEncoding.ReadFields), 5.seconds)
        }
      }
    }
  }

  test("missing tables retain their typed failure") {
    withClient(_ => ProxyStreamEvent(status = Some(Status(ok = false, code = "not_found", message = "table not found")))) {
      client => intercept[TableNotFoundException] {
        Await.result(client.readHashProjection(table, Seq("a"), KeyEncoding.ReadFields), 5.seconds)
      }
    }
  }

  test("shared request bytes avoid repeated commands and field names") {
    for (count <- Seq(1, 100, 256)) {
      val keys = (0 until count).map(i => table.keyPrefix + "h:" + f"$i%032x")
      val shared = ProxyHashBatchGetRequest(namespaceName = table.namespace, tableName = table.table,
        keys = keys, fields = KeyEncoding.ReadFields)
      val expanded = ProxyStreamRequest(namespaceName = table.namespace, tableName = table.table,
        kind = ProxyStreamRequest.Kind.BatchExecute(BatchExecuteRequest(commands = keys.map(key =>
          Command(kind = Command.Kind.HashMultiGet(HashMultiGet(key = key, fields = KeyEncoding.ReadFields)))))))
      assert(shared.serializedSize < expanded.serializedSize)
      info(s"keys=$count shared_bytes=${shared.serializedSize} expanded_bytes=${expanded.serializedSize}")
    }
  }
}
