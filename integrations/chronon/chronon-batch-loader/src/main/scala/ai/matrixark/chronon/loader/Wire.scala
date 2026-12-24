// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.matrixark.chronon.loader

import java.io.{ByteArrayOutputStream, InputStream}
import java.net.{HttpURLConnection, URL}
import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeUnit

import scala.concurrent.{ExecutionContext, Future}

import com.google.protobuf.ByteString
import com.google.protobuf.timestamp.Timestamp
import io.grpc.ManagedChannel
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import temporalstore.v1.{
  BatchExecuteRequest,
  Command,
  CommandResponse,
  HashEntry,
  HashMultiSetIfTimestampOlder,
  ProxyServiceGrpc,
  ProxyStreamRequest
}

// The Chronon KVStore adapter (`integrations/chronon/chronon-temporalstore`) and this loader must
// agree, byte for byte, on where a Chronon row lives in TemporalStore: the loader writes what the
// adapter's `multiGet` reads. This file therefore restates the adapter's row layout, and the
// "row layout" test in `LoaderOfflineTest` pins it with the same literal key the adapter's own tests
// pin (`chronon:T_GB_BATCH:h:010203`). It is a copy, not
// a dependency, only because the two are separate sbt builds; if the adapter is ever published as
// a library, this file should become a dependency on it.

/** Where a Chronon dataset lives: one table per dataset inside one namespace. */
final case class TableRef(namespace: String, table: String) {

  /** Keys are shard-wide, a table only chooses shards, so every key carries this prefix. */
  def keyPrefix: String = s"$namespace:$table:"
}

object Layout {
  val DefaultNamespace = "chronon"

  /** Chronon's `Constants.MetadataDataset`. Not a batch dataset; the loader refuses it. */
  val MetadataDataset = "CHRONON_METADATA"
  val StreamingSuffix = "_STREAMING"

  /** Chronon's `Constants.GroupByServingInfoKey`: the one extra row of every upload table. */
  val ServingInfoKey = "group_by_serving_info"

  val HexPrefix = "h:"

  /** Hash field holding the value bytes. */
  val ValueField = "v"

  /** Hash field holding the version timestamp (a protobuf `Timestamp`); the conditional write
    * compares it, which is what makes the newest version win.
    */
  val TimestampField = "_ts"

  private val HexDigits = "0123456789abcdef".toCharArray

  def hex(bytes: Array[Byte]): String = {
    val out = new Array[Char](bytes.length * 2)
    var i = 0
    while (i < bytes.length) {
      val v = bytes(i) & 0xff
      out(2 * i) = HexDigits(v >>> 4)
      out(2 * i + 1) = HexDigits(v & 0x0f)
      i += 1
    }
    new String(out)
  }

  /** The key of a row in a batch dataset. The adapter keeps printable-ASCII keys readable (`s:`)
    * only in the metadata dataset, which the loader never writes, so a batch key is always hex.
    */
  def batchKey(table: TableRef, keyBytes: Array[Byte]): String = table.keyPrefix + HexPrefix + hex(keyBytes)

  def timestampOf(millis: Long): Timestamp =
    Timestamp(seconds = Math.floorDiv(millis, 1000L), nanos = (Math.floorMod(millis, 1000L) * 1000000L).toInt)

  def millisOf(timestampBytes: Array[Byte]): Long = {
    val ts = Timestamp.parseFrom(timestampBytes)
    ts.seconds * 1000L + ts.nanos / 1000000L
  }

  /** The conditional write for one upload row: store `v` and `_ts` only if `_ts` is newer than
    * what is there. This is the command the adapter's `multiPut` issues for a batch row.
    */
  def writeCommand(table: TableRef, keyBytes: Array[Byte], valueBytes: Array[Byte], tsMillis: Long): Command = {
    val ts = timestampOf(tsMillis)
    Command(
      kind = Command.Kind.HashMultiSetIfTimestampOlder(
        HashMultiSetIfTimestampOlder(
          key = batchKey(table, keyBytes),
          timestampField = TimestampField,
          timestampSeconds = ts.seconds,
          timestampNanos = ts.nanos,
          entries = Seq(
            HashEntry(field = ValueField, value = ByteString.copyFrom(valueBytes)),
            HashEntry(field = TimestampField, value = ts.toByteString)
          )
        )
      )
    )
  }
}

/** Settings for reaching a node. */
final case class ClientConfig(
    proxyTarget: String,
    namespace: String = Layout.DefaultNamespace,
    timeoutMillis: Long = 10000L,
    metaAdminUrl: Option[String] = None,
    metaAdminToken: Option[String] = None,
    firstShardId: Long = 1L,
    shardCount: Long = 1L,
    replicaCount: Long = 1L
) {
  require(
    namespace.nonEmpty && !namespace.contains('/') && !namespace.contains(':'),
    s"invalid namespace '$namespace' (it must be non-empty and contain no '/' or ':')"
  )
}

class LoaderException(message: String, cause: Throwable = null) extends RuntimeException(message, cause)

/** The table does not exist; the proxy cannot create one. */
class TableNotFoundException(message: String) extends LoaderException(message)

/** The one thing the loader needs from a node: run an ordered batch of commands against a table and
  * get one response per command back. A trait so the loader's own logic is testable without a node.
  */
trait LoaderClient extends AutoCloseable {
  def execute(table: TableRef, commands: Seq[Command]): Future[Seq[CommandResponse]]
}

/** gRPC client for `temporalstore.v1.ProxyService`. The proxy derives the owning shard of every
  * command from the table and the command's key, so a batch may mix keys of many shards and the
  * loader needs no topology. The listener is plaintext: use a trusted network.
  */
final class GrpcLoaderClient(config: ClientConfig)(implicit ec: ExecutionContext) extends LoaderClient {

  private val channel: ManagedChannel =
    NettyChannelBuilder.forTarget(config.proxyTarget).usePlaintext().maxInboundMessageSize(64 * 1024 * 1024).build()

  private val stub = ProxyServiceGrpc.stub(channel)

  override def execute(table: TableRef, commands: Seq[Command]): Future[Seq[CommandResponse]] = {
    if (commands.isEmpty) return Future.successful(Seq.empty)
    val request = ProxyStreamRequest(
      kind = ProxyStreamRequest.Kind.BatchExecute(BatchExecuteRequest(commands = commands)),
      namespaceName = table.namespace,
      tableName = table.table
    )
    stub.withDeadlineAfter(config.timeoutMillis, TimeUnit.MILLISECONDS).proxyExecute(request).map { event =>
      val status = event.status
      if (!status.exists(_.ok)) {
        val text = status.map(s => s"${s.code}: ${s.message}").getOrElse("no status")
        val message = s"proxy refused batch on ${table.namespace}/${table.table}: $text"
        if (text.contains("table not found")) throw new TableNotFoundException(message)
        throw new LoaderException(message)
      }
      val batch = event.batchExecute.getOrElse(throw new LoaderException("proxy reply carried no batch_execute payload"))
      if (batch.status.exists(!_.ok))
        throw new LoaderException(
          s"data node refused batch on ${table.namespace}/${table.table}: " +
            batch.status.map(s => s"${s.code}: ${s.message}").getOrElse("")
        )
      if (batch.responses.size != commands.size)
        throw new LoaderException(s"proxy returned ${batch.responses.size} responses for ${commands.size} commands")
      batch.responses
    }
  }

  override def close(): Unit = {
    channel.shutdown()
    if (!channel.awaitTermination(5, TimeUnit.SECONDS)) channel.shutdownNow()
    ()
  }
}

/** Creates tables. The proxy can read and write a table but has no call that creates one; creation
  * is the metaserver's admin endpoint (`POST /tables`).
  */
trait TableAdmin {

  /** Create `table` if it does not exist. Returns normally if it already did. */
  def ensureTable(table: TableRef): Unit
}

final class HttpTableAdmin(config: ClientConfig, baseUrl: String, token: Option[String]) extends TableAdmin {

  override def ensureTable(table: TableRef): Unit = {
    val body = HttpTableAdmin.createBody(table, config.firstShardId, config.shardCount, config.replicaCount)
    val conn = new URL(baseUrl.stripSuffix("/") + "/tables").openConnection().asInstanceOf[HttpURLConnection]
    try {
      conn.setRequestMethod("POST")
      conn.setConnectTimeout(config.timeoutMillis.toInt)
      conn.setReadTimeout(config.timeoutMillis.toInt)
      conn.setDoOutput(true)
      conn.setRequestProperty("Content-Type", "application/json")
      token.foreach(t => conn.setRequestProperty("Authorization", s"Bearer $t"))
      val out = conn.getOutputStream
      try out.write(body.getBytes(StandardCharsets.UTF_8))
      finally out.close()
      val code = conn.getResponseCode
      val stream = if (code >= 400) conn.getErrorStream else conn.getInputStream
      val text = if (stream == null) "" else HttpTableAdmin.readAll(stream)
      HttpTableAdmin.interpret(table, code, text)
    } finally conn.disconnect()
  }
}

object HttpTableAdmin {

  def createBody(table: TableRef, firstShardId: Long, shardCount: Long, replicaCount: Long): String =
    s"""{"namespace":${quote(table.namespace)},"table_name":${quote(table.table)},""" +
      s""""first_shard_id":$firstShardId,"shard_count":$shardCount,"replica_count":$replicaCount}"""

  private def quote(s: String): String = {
    val sb = new StringBuilder("\"")
    s.foreach {
      case '"'          => sb.append("\\\"")
      case '\\'         => sb.append("\\\\")
      case c if c < ' ' => sb.append(f"\\u${c.toInt}%04x")
      case c            => sb.append(c)
    }
    sb.append('"').toString
  }

  private val OkPattern = """"ok"\s*:\s*(true|false)""".r
  private val CodePattern = """"code"\s*:\s*"([^"]*)"""".r
  private val MessagePattern = """"message"\s*:\s*"([^"]*)"""".r

  /** Success is `ok: true` or the code `already_exists`; anything else is an error. */
  def interpret(table: TableRef, httpCode: Int, body: String): Unit = {
    val ok = OkPattern.findFirstMatchIn(body).exists(_.group(1) == "true")
    val code = CodePattern.findFirstMatchIn(body).map(_.group(1)).getOrElse("")
    val message = MessagePattern.findFirstMatchIn(body).map(_.group(1)).getOrElse("")
    if (!(ok || code == "already_exists"))
      throw new LoaderException(
        s"creating table ${table.namespace}/${table.table} failed (HTTP $httpCode): " +
          (if (code.nonEmpty) s"$code: $message" else body.take(300))
      )
  }

  private def readAll(in: InputStream): String = {
    val out = new ByteArrayOutputStream()
    val buf = new Array[Byte](4096)
    try {
      var n = in.read(buf)
      while (n >= 0) { out.write(buf, 0, n); n = in.read(buf) }
    } finally in.close()
    new String(out.toByteArray, StandardCharsets.UTF_8)
  }
}
