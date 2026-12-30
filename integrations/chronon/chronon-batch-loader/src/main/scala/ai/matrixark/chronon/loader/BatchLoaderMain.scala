// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.matrixark.chronon.loader

import java.io.PrintStream

import scala.concurrent.ExecutionContext
import scala.util.control.NonFatal

/** Command line for the batch loader:
  *
  * {{{
  *   sbt "run --location /warehouse/team.gb_v1__1_upload --dataset TEAM_GB_V1__1_BATCH \
  *            --ds 2024-03-01 --proxy 127.0.0.1:50051 --meta-admin-url http://127.0.0.1:9000"
  * }}}
  *
  * Exit status: 0 loaded, 1 the load failed (safe to run again), 2 the arguments were wrong.
  */
object BatchLoaderMain {

  final case class Args(
      location: String,
      dataset: String,
      ds: String,
      proxy: String,
      namespace: String,
      metaAdminUrl: Option[String],
      metaAdminToken: Option[String],
      partitionFormat: String,
      timeoutMillis: Long,
      batchCommands: Int,
      batchBytes: Int,
      parallelism: Int,
      retries: Int,
      shardCount: Long,
      firstShardId: Long,
      replicaCount: Long
  )

  val Usage: String =
    """usage: BatchLoaderMain --location <dir-or-file> --dataset <NAME_BATCH> --ds <partition> --proxy <host:port> [options]
      |
      |  --location         directory (or single file) holding the upload table's Parquet files
      |  --dataset          the Chronon batch dataset to write, e.g. TEAM_GB_V1__1_BATCH
      |  --ds               the upload partition to load, e.g. 2024-03-01
      |  --proxy            host:port of the TemporalStore proxy gRPC listener
      |  --namespace        TemporalStore namespace (default chronon)
      |  --meta-admin-url   metaserver http address; when given, the dataset's table is created if absent
      |  --meta-admin-token admin token (or set TEMPORALSTORE_META_ADMIN_TOKEN, which keeps it out of argv)
      |  --partition-format Chronon's partition format (default yyyy-MM-dd)
      |  --timeout-ms       per-call deadline (default 10000)
      |  --batch-commands   rows per proxy call (default 256)
      |  --batch-bytes      payload bytes per proxy call (default 4194304)
      |  --parallelism      batches in flight (default 4)
      |  --retries          extra attempts for a batch (default 3)
      |  --table-shards, --table-first-shard, --table-replicas   layout of a table the loader creates (default 1, 1, 1)
      |""".stripMargin

  def parse(argv: Seq[String], env: Map[String, String] = sys.env): Either[String, Args] = {
    def pairs(rest: List[String], acc: Map[String, String]): Either[String, Map[String, String]] = rest match {
      case Nil                                           => Right(acc)
      case flag :: value :: tail if flag.startsWith("--") && !value.startsWith("--") =>
        pairs(tail, acc + (flag.drop(2) -> value))
      case flag :: _ => Left(s"missing value for $flag")
    }
    pairs(argv.toList, Map.empty).flatMap { m =>
      val known = Set(
        "location", "dataset", "ds", "proxy", "namespace", "meta-admin-url", "meta-admin-token", "partition-format",
        "timeout-ms", "batch-commands", "batch-bytes", "parallelism", "retries", "table-shards", "table-first-shard",
        "table-replicas"
      )
      m.keys.find(!known(_)) match {
        case Some(k) => Left(s"unknown option --$k")
        case None =>
          def need(k: String): Either[String, String] = m.get(k).toRight(s"--$k is required")
          def num(k: String, default: Long): Either[String, Long] =
            m.get(k).map(v => scala.util.Try(v.toLong).toOption.filter(_ > 0).toRight(s"--$k must be a positive number")).getOrElse(Right(default))
          for {
            location <- need("location")
            dataset <- need("dataset")
            ds <- need("ds")
            proxy <- need("proxy")
            timeout <- num("timeout-ms", 10000L)
            commands <- num("batch-commands", 256L)
            bytes <- num("batch-bytes", 4L * 1024 * 1024)
            parallelism <- num("parallelism", 4L)
            retries <- m.get("retries").map(v => scala.util.Try(v.toInt).toOption.filter(_ >= 0).toRight("--retries must be 0 or more")).getOrElse(Right(3))
            shards <- num("table-shards", 1L)
            first <- num("table-first-shard", 1L)
            replicas <- num("table-replicas", 1L)
          } yield Args(
            location = location,
            dataset = dataset,
            ds = ds,
            proxy = proxy,
            namespace = m.getOrElse("namespace", Layout.DefaultNamespace),
            metaAdminUrl = m.get("meta-admin-url").filter(_.nonEmpty),
            metaAdminToken = m.get("meta-admin-token").orElse(env.get("TEMPORALSTORE_META_ADMIN_TOKEN")).filter(_.nonEmpty),
            partitionFormat = m.getOrElse("partition-format", PartitionTime.DefaultFormat),
            timeoutMillis = timeout,
            batchCommands = commands.toInt,
            batchBytes = bytes.toInt,
            parallelism = parallelism.toInt,
            retries = retries,
            shardCount = shards,
            firstShardId = first,
            replicaCount = replicas
          )
      }
    }
  }

  /** Runs one load and returns the exit status. Separate from `main` so tests can call it. */
  def run(argv: Seq[String], out: PrintStream, err: PrintStream, env: Map[String, String] = sys.env): Int =
    parse(argv, env) match {
      case Left(problem) =>
        err.println(s"error: $problem")
        err.println(Usage)
        2
      case Right(a) =>
        try {
          val client = ClientConfig(
            proxyTarget = a.proxy,
            namespace = a.namespace,
            timeoutMillis = a.timeoutMillis,
            metaAdminUrl = a.metaAdminUrl,
            metaAdminToken = a.metaAdminToken,
            firstShardId = a.firstShardId,
            shardCount = a.shardCount,
            replicaCount = a.replicaCount
          )
          val settings = LoaderSettings(
            namespace = a.namespace,
            timeoutMillis = a.timeoutMillis,
            maxBatchCommands = a.batchCommands,
            maxBatchBytes = a.batchBytes,
            parallelism = a.parallelism,
            retries = a.retries
          )
          val time = PartitionTime.daily(a.partitionFormat)
          val grpc = new GrpcLoaderClient(client)(ExecutionContext.global)
          try {
            val admin = client.metaAdminUrl.map(url => new HttpTableAdmin(client, url, client.metaAdminToken))
            val loader = new BatchLoader(grpc, admin, new ParquetUploadReader(), settings, time)
            val r = loader.load(a.location, a.dataset, a.ds)
            out.println(
              s"loaded ${r.dataset} ds=${r.ds}: ${r.rowsWritten} rows accepted in ${r.batches} batches " +
                s"(${r.retriedBatches} needed a retry), batchEndTsMillis=${r.batchEndTsMillis}, " +
                s"serving info ${if (r.servingInfoWritten) "written" else "NOT FOUND in the table"}; " +
                s"read ${r.read.rowsMatched} of ${r.read.rowsScanned} rows in ${r.read.files} files"
            )
            if (!r.servingInfoWritten)
              err.println(s"warning: the upload table had no ${Layout.ServingInfoKey} row; the fetcher will not see this batch end")
            0
          } finally grpc.close()
        } catch {
          case e: IllegalArgumentException =>
            err.println(s"error: ${e.getMessage}")
            2
          case NonFatal(e) =>
            err.println(s"load failed: ${e.getMessage}")
            err.println("Nothing was lost: the write is idempotent, so running the same command again is safe.")
            1
        }
    }

  def main(args: Array[String]): Unit = {
    val code = run(args.toSeq, System.out, System.err)
    if (code != 0) sys.exit(code)
  }
}
