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
  HashMultiGet,
  ProxyHashBatchGetRequest,
  ProxyServiceGrpc,
  ProxyStreamEvent,
  ProxyStreamRequest
}

/** Settings for the adapter. Every key is optional except the proxy address.
  *
  * `metaAdminUrl` is what makes `create` work: the proxy's gRPC listener has no call that creates a
  * table, and a table must exist before the proxy will route to it, so creation goes to the
  * metaserver's admin HTTP endpoint (`POST /tables`). The three layout settings say where a new
  * table lives: it spans `shardCount` shards starting at `firstShardId`, each held by
  * `replicaCount` replicas. The defaults suit a single-node deployment.
  *
  * `tiledDatasets` and `tileBucketMs` are for the tiled-streaming write path (see
  * [[TemporalStoreKVStore]] and the module README's "Tiled streaming" section): Chronon's own wire
  * format (`PutRequest`/`GetRequest`) carries no signal that distinguishes a tiled write from an
  * untiled one, so the adapter is told out of band which `_STREAMING` dataset names are tiled, and
  * at what fixed bucket size. [[TemporalStoreConfig.validate]] refuses a `tiledDatasets` entry with
  * no `tileBucketMs`, eagerly, so a misconfigured deployment fails at startup rather than on first
  * write.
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
    replicaCount: Long = 1L,
    tileBucketMs: Option[Long] = None,
    tiledDatasets: Set[String] = Set.empty,
    maxConcurrentReadBatches: Int = 8
) {

  /** Eager so a bad combination is caught at construction, not on first use (`TemporalStoreApi`
    * evaluates `config` outside any `lazy val`, which is what makes this run at `Api` startup).
    */
  TemporalStoreConfig.validate(this)
}

object TemporalStoreConfig {
  val ProxyTargetKey = "temporalstore.proxy.target"
  val NamespaceKey = "temporalstore.namespace"
  val TimeoutKey = "temporalstore.timeout.millis"
  val MaxBatchCommandsKey = "temporalstore.batch.max.commands"
  val MaxBatchBytesKey = "temporalstore.batch.max.bytes"
  val MaxConcurrentReadBatchesKey = "temporalstore.read.max.concurrent.batches"
  val MetaAdminUrlKey = "temporalstore.meta.admin.url"
  val MetaAdminTokenKey = "temporalstore.meta.admin.token"
  val FirstShardIdKey = "temporalstore.table.first.shard.id"
  val ShardCountKey = "temporalstore.table.shard.count"
  val ReplicaCountKey = "temporalstore.table.replica.count"

  /** A single, fixed, per-deployment bucket size (milliseconds) for every tiled streaming dataset.
    * There is no per-`GroupBy` resolution lookup: see the module README's "Tiled streaming"
    * section for why a fixed size is wrong for a `GroupBy` whose natural tile resolution differs
    * from it, and why this milestone accepts that limitation anyway.
    */
  val TileBucketMsKey = "temporalstore.chronon.tile_bucket_ms"

  /** Comma-separated `_STREAMING` dataset names that are tiled. Every other `_STREAMING` dataset is
    * treated as untiled (a pure, never-overwritten append).
    */
  val TiledDatasetsKey = "temporalstore.chronon.tiled_datasets"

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
      replicaCount = props.get(ReplicaCountKey).map(_.toLong).getOrElse(defaults.replicaCount),
      tileBucketMs = props.get(TileBucketMsKey).map(_.toLong).filter(_ > 0),
      tiledDatasets = props.get(TiledDatasetsKey).map(parseTiledDatasets).getOrElse(defaults.tiledDatasets),
      maxConcurrentReadBatches = props.get(MaxConcurrentReadBatchesKey).map(_.toInt).getOrElse(defaults.maxConcurrentReadBatches)
    )
  }

  private def parseTiledDatasets(raw: String): Set[String] =
    raw.split(',').map(_.trim).filter(_.nonEmpty).toSet

  /** Refuses a deployment that names a tiled streaming dataset but gives it no fixed tile size:
    * every write to that dataset would otherwise silently pick some overwrite granularity, which
    * is exactly the "quietly stored with the wrong semantics" outcome this adapter avoids
    * elsewhere. Called eagerly by [[TemporalStoreConfig]]'s own constructor.
    */
  def validate(config: TemporalStoreConfig): Unit = {
    require(config.maxBatchCommands > 0, s"$MaxBatchCommandsKey must be positive")
    require(config.maxConcurrentReadBatches >= 1 && config.maxConcurrentReadBatches <= 32,
      s"$MaxConcurrentReadBatchesKey must be between 1 and 32")
    if (config.tiledDatasets.nonEmpty && config.tileBucketMs.isEmpty)
      throw new IllegalArgumentException(
        s"$TiledDatasetsKey names tiled streaming dataset(s) (${config.tiledDatasets.mkString(", ")}) " +
          s"but $TileBucketMsKey is not set. Tiled streaming needs a fixed per-deployment tile " +
          "bucket size because Chronon's own PutRequest/GetRequest wire format carries no signal " +
          "distinguishing a tiled write from an untiled one (see the module README's " +
          "\"Tiled streaming\" section); refusing at startup rather than guessing one."
      )
    config.tiledDatasets.find(!_.endsWith(DatasetRouting.StreamingSuffix)).foreach { bad =>
      throw new IllegalArgumentException(
        s"$TiledDatasetsKey lists '$bad', which does not end in '${DatasetRouting.StreamingSuffix}'; " +
          "only a streaming dataset can be tiled"
      )
    }
    config.tileBucketMs.foreach { ms =>
      if (ms <= 0L) throw new IllegalArgumentException(s"$TileBucketMsKey must be positive, was $ms")
    }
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

  /** Read a shared field projection, preserving key order and duplicate keys. */
  def readHashProjection(table: TableRef, keys: Seq[String], fields: Seq[String]): Future[Seq[CommandResponse]] =
    execute(table, keys.map(key => Command(kind = Command.Kind.HashMultiGet(HashMultiGet(key = key, fields = fields)))))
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
  @volatile private var projectionSupported = true

  override def readHashProjection(
      table: TableRef,
      keys: Seq[String],
      fields: Seq[String]
  ): Future[Seq[CommandResponse]] = {
    if (keys.isEmpty) return Future.successful(Seq.empty)
    if (!projectionSupported) return super.readHashProjection(table, keys, fields)
    val request = ProxyHashBatchGetRequest(
      namespaceName = table.namespace,
      tableName = table.table,
      keys = keys,
      fields = fields
    )
    stub.withDeadlineAfter(config.timeoutMillis, TimeUnit.MILLISECONDS).proxyBatchHashMultiGet(request)
      .map(event => decodeBatch(table, keys.size, event))
      .recoverWith {
        case error if io.grpc.Status.fromThrowable(error).getCode == io.grpc.Status.Code.UNIMPLEMENTED =>
          projectionSupported = false
          super.readHashProjection(table, keys, fields)
      }
  }

  override def execute(table: TableRef, commands: Seq[Command]): Future[Seq[CommandResponse]] = {
    if (commands.isEmpty) return Future.successful(Seq.empty)
    val request = ProxyStreamRequest(
      kind = ProxyStreamRequest.Kind.BatchExecute(BatchExecuteRequest(commands = commands)),
      namespaceName = table.namespace,
      tableName = table.table
    )
    stub.withDeadlineAfter(config.timeoutMillis, TimeUnit.MILLISECONDS).proxyExecute(request)
      .map(event => decodeBatch(table, commands.size, event))
  }

  private def decodeBatch(table: TableRef, expected: Int, event: ProxyStreamEvent): Seq[CommandResponse] = {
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
    if (batch.responses.size != expected)
      throw new TemporalStoreException(
        s"proxy returned ${batch.responses.size} responses for $expected commands"
      )
    batch.responses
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
