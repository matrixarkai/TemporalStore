// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore

import java.util.concurrent.TimeUnit

import scala.concurrent.{ExecutionContext, Future}

import io.grpc.ManagedChannel
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import temporalstore.v1.{
  BatchExecuteRequest,
  Command,
  CommandResponse,
  ProxyServiceGrpc,
  ProxyStreamRequest
}

/** Settings for the adapter. Every key is optional except the proxy address.
  *
  * `metaAdminUrl` is what makes `create` work: the proxy's gRPC listener has no call that creates a
  * table, and a table must exist before the proxy will route to it, so creation goes to the
  * metaserver's admin HTTP endpoint (`POST /tables`). The three layout settings say where a new
  * table lives: it spans `shardCount` shards starting at `firstShardId`, each held by
  * `replicaCount` replicas. The defaults suit a single-node deployment.
  */
final case class TemporalStoreConfig(
    proxyTarget: String,
    namespace: String = DatasetRouting.DefaultNamespace,
    timeoutMillis: Long = 10000L,
    maxBatchCommands: Int = 256,
    maxBatchBytes: Int = 4 * 1024 * 1024,
    metaAdminUrl: Option[String] = None,
    metaAdminToken: Option[String] = None,
    firstShardId: Long = 1L,
    shardCount: Long = 1L,
    replicaCount: Long = 1L
)

object TemporalStoreConfig {
  val ProxyTargetKey = "temporalstore.proxy.target"
  val NamespaceKey = "temporalstore.namespace"
  val TimeoutKey = "temporalstore.timeout.millis"
  val MaxBatchCommandsKey = "temporalstore.batch.max.commands"
  val MaxBatchBytesKey = "temporalstore.batch.max.bytes"
  val MetaAdminUrlKey = "temporalstore.meta.admin.url"
  val MetaAdminTokenKey = "temporalstore.meta.admin.token"
  val FirstShardIdKey = "temporalstore.table.first.shard.id"
  val ShardCountKey = "temporalstore.table.shard.count"
  val ReplicaCountKey = "temporalstore.table.replica.count"

  /** From the `userConf` map Chronon hands every `Api`. */
  def fromProps(props: Map[String, String]): TemporalStoreConfig = {
    val target = props.getOrElse(
      ProxyTargetKey,
      throw new IllegalArgumentException(s"$ProxyTargetKey (host:port of the proxy gRPC listener) is required")
    )
    val defaults = TemporalStoreConfig(target)
    TemporalStoreConfig(
      proxyTarget = target,
      namespace = props.getOrElse(NamespaceKey, defaults.namespace),
      timeoutMillis = props.get(TimeoutKey).map(_.toLong).getOrElse(defaults.timeoutMillis),
      maxBatchCommands = props.get(MaxBatchCommandsKey).map(_.toInt).getOrElse(defaults.maxBatchCommands),
      maxBatchBytes = props.get(MaxBatchBytesKey).map(_.toInt).getOrElse(defaults.maxBatchBytes),
      metaAdminUrl = props.get(MetaAdminUrlKey).filter(_.nonEmpty),
      metaAdminToken = props.get(MetaAdminTokenKey).filter(_.nonEmpty),
      firstShardId = props.get(FirstShardIdKey).map(_.toLong).getOrElse(defaults.firstShardId),
      shardCount = props.get(ShardCountKey).map(_.toLong).getOrElse(defaults.shardCount),
      replicaCount = props.get(ReplicaCountKey).map(_.toLong).getOrElse(defaults.replicaCount)
    )
  }
}

/** The one thing the KVStore needs from the server: run an ordered batch of commands against a
  * table and get one response per command back, in order. A trait so the adapter's own logic can
  * be tested without a node.
  */
trait TemporalStoreClient extends AutoCloseable {

  /** Execute `commands` in order on `table`. The returned sequence has one entry per command.
    * Fails the future if the call itself is refused or the reply is malformed.
    */
  def execute(table: TableRef, commands: Seq[Command]): Future[Seq[CommandResponse]]
}

/** gRPC client for `temporalstore.v1.ProxyService`. The proxy derives the owning shard of every
  * command from the table and the command's key, so the adapter needs no topology of its own.
  *
  * The proxy listener is plaintext; run it on a trusted network or terminate TLS at the ingress.
  */
final class GrpcTemporalStoreClient(config: TemporalStoreConfig)(implicit ec: ExecutionContext)
    extends TemporalStoreClient {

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
        throw new TemporalStoreException(message)
      }
      val batch = event.batchExecute.getOrElse(
        throw new TemporalStoreException("proxy reply carried no batch_execute payload")
      )
      val inner = batch.status
      if (inner.exists(!_.ok))
        throw new TemporalStoreException(
          s"data node refused batch on ${table.namespace}/${table.table}: " +
            inner.map(s => s"${s.code}: ${s.message}").getOrElse("")
        )
      if (batch.responses.size != commands.size)
        throw new TemporalStoreException(
          s"proxy returned ${batch.responses.size} responses for ${commands.size} commands"
        )
      batch.responses
    }
  }

  override def close(): Unit = {
    channel.shutdown()
    if (!channel.awaitTermination(5, TimeUnit.SECONDS)) channel.shutdownNow()
    ()
  }
}

class TemporalStoreException(message: String, cause: Throwable = null) extends RuntimeException(message, cause)

/** The table has not been created. Raised by the client so the KV store can tell "no such table"
  * (create it, or, on a read, there is nothing to find) from a real failure.
  */
class TableNotFoundException(message: String) extends TemporalStoreException(message)
