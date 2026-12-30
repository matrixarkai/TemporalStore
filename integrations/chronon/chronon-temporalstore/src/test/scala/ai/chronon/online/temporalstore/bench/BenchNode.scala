// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore.bench

import java.io.File
import java.net.{HttpURLConnection, ServerSocket, URL}
import java.nio.file.{Files, Path}
import java.util.concurrent.TimeUnit

import scala.collection.JavaConverters._

/** One single-shard TemporalStore node (metaserver + data node + gRPC proxy) as subprocesses, every
  * persistent directory fresh and under `workRoot`. The same environment as the conformance test
  * uses, plus nothing that changes durability: `async_storage` is left at the server default (off).
  */
final class BenchNode private (
    val workDir: File,
    val metaHttp: Int,
    val proxyGrpc: Int,
    procs: List[(String, Process)]
) {
  def metaAdminUrl: String = s"http://127.0.0.1:$metaHttp"
  def proxyTarget: String = s"127.0.0.1:$proxyGrpc"

  /** Resident set size of the data node, kB (from /proc), or -1 when unreadable. */
  def dataNodeRssKb: Long = procs.find(_._1 == "matrixark_rust_datanode").map { case (_, p) =>
    try {
      val line = Files.readAllLines(new File(s"/proc/${p.pid()}/status").toPath).asScala.find(_.startsWith("VmRSS:"))
      line.map(_.split("\\s+")(1).toLong).getOrElse(-1L)
    } catch { case _: Exception => -1L }
  }.getOrElse(-1L)

  /** Bytes under the node's working directory (blocks, indexes, WAL, cache). */
  def diskBytes: Long = BenchNode.dirBytes(workDir.toPath)

  /** (count, worst elapsed in microseconds) of the `temporalstore_slow_request` lines the data node
    * has logged so far. The node logs a request that took longer than its own threshold (10 ms in
    * the build measured here), so this is what the node itself saw, independent of the client clock.
    */
  def dataNodeSlowRequests: (Long, Long) = {
    val log = new File(workDir, "matrixark_rust_datanode.log")
    var count = 0L
    var worst = 0L
    if (log.exists()) {
      val pattern = """.*temporalstore_slow_request .*elapsed_us=(\d+).*""".r
      val src = scala.io.Source.fromFile(log, "UTF-8")
      try src.getLines().foreach {
        case pattern(us) => count += 1; worst = math.max(worst, us.toLong)
        case _           => ()
      } finally src.close()
    }
    (count, worst)
  }

  def stop(): Unit = {
    procs.foreach { case (_, p) => p.destroy() }
    procs.foreach { case (_, p) => if (!p.waitFor(15, TimeUnit.SECONDS)) p.destroyForcibly() }
  }

  /** Stops the processes and deletes every byte the node wrote (node logs are copied to `keepLogs`). */
  def destroy(keepLogs: Option[File]): Unit = {
    stop()
    keepLogs.foreach { d =>
      d.mkdirs()
      Option(workDir.listFiles()).getOrElse(Array.empty[File]).filter(_.getName.endsWith(".log")).foreach { f =>
        Files.copy(f.toPath, new File(d, f.getName).toPath, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
      }
    }
    val left = BenchNode.deleteTree(workDir)
    if (left > 0) System.err.println(s"warning: $left entries under $workDir could not be deleted")
  }
}

object BenchNode {
  private def freePort(): Int = {
    val s = new ServerSocket(0)
    try s.getLocalPort
    finally s.close()
  }

  def dirBytes(root: Path): Long = {
    var total = 0L
    val stream = Files.walk(root)
    try stream.iterator().asScala.foreach { p =>
      try if (Files.isRegularFile(p)) total += Files.size(p)
      catch { case _: Exception => () } // a file may vanish between listing and stat
    } finally stream.close()
    total
  }

  /** Deletes `f` and everything under it; returns how many entries could not be deleted. */
  def deleteTree(f: File): Int = {
    val failed = Option(f.listFiles()).map(_.map(deleteTree).sum).getOrElse(0)
    failed + (if (f.delete()) 0 else 1)
  }

  private def waitHealthy(port: Int, what: String, seconds: Int = 90): Unit = {
    val deadline = System.nanoTime() + seconds * 1000000000L
    while (System.nanoTime() < deadline) {
      try {
        val c = new URL(s"http://127.0.0.1:$port/health").openConnection().asInstanceOf[HttpURLConnection]
        c.setConnectTimeout(1000)
        c.setReadTimeout(1000)
        if (c.getResponseCode == 200) return
      } catch { case _: Exception => () }
      Thread.sleep(300)
    }
    throw new IllegalStateException(s"$what never answered /health on port $port")
  }

  /** `dataNodeEnv` is added to the data node's environment after the defaults below (and wins over them). */
  def start(binDir: File, workRoot: File, cacheMemoryBytes: Long, dataNodeEnv: Map[String, String] = Map.empty): BenchNode = {
    workRoot.mkdirs()
    val workDir = Files.createTempDirectory(workRoot.toPath, "chronon-scale-").toFile
    val Seq(metaHttp, metaGrpc, dataHttp, dataGrpc, proxyHttp, proxyGrpc) = Seq.fill(6)(freePort())
    def dir(n: String): String = { val d = new File(workDir, n); d.mkdirs(); d.getAbsolutePath }
    val meta = Map(
      "TS_META_BIND_ADDR" -> s"127.0.0.1:$metaHttp",
      "TS_META_ADDR" -> s"127.0.0.1:$metaHttp",
      "TS_META_GRPC_BIND_ADDR" -> s"127.0.0.1:$metaGrpc"
    )
    val data = meta ++ Map(
      "TS_SERVER_BIND_ADDR" -> s"127.0.0.1:$dataHttp",
      "TS_SERVER_ADVERTISE_ADDR" -> s"127.0.0.1:$dataHttp",
      "TS_SERVER_GRPC_BIND_ADDR" -> s"127.0.0.1:$dataGrpc",
      "TS_SERVER_GRPC_ADVERTISE_ADDR" -> s"127.0.0.1:$dataGrpc",
      "TS_SHARD_ID" -> "1",
      "TS_CACHE_DIR" -> dir("cache"),
      "TS_BLOCK_STORE_DIR" -> dir("blocks"),
      "TS_INDEX_DIR" -> dir("indexes"),
      "TS_REPLICA_REPLAY_CURSOR_DIR" -> dir("replay"),
      "TS_CACHE_MEMORY_BYTES" -> cacheMemoryBytes.toString
    ) ++ dataNodeEnv
    val proxy = Map(
      "TS_PROXY_BIND_ADDR" -> s"127.0.0.1:$proxyHttp",
      "TS_PROXY_GRPC_BIND_ADDR" -> s"127.0.0.1:$proxyGrpc",
      "TS_META_ADDR" -> s"127.0.0.1:$metaHttp",
      "TS_META_GRPC_TARGET" -> s"127.0.0.1:$metaGrpc",
      // The proxy's 200 ms default backend timeout is shorter than a durable write on this disk.
      "TS_PROXY_IO_TIMEOUT_MS" -> "10000",
      "TS_PROXY_CONNECT_TIMEOUT_MS" -> "2000"
    )
    var procs = List.empty[(String, Process)]
    def launch(name: String, env: Map[String, String]): Unit = {
      val exe = new File(binDir, name)
      require(exe.canExecute, s"$exe is not an executable file")
      val pb = new ProcessBuilder(exe.getAbsolutePath)
      env.foreach { case (k, v) => pb.environment().put(k, v) }
      pb.redirectErrorStream(true)
      pb.redirectOutput(new File(workDir, s"$name.log"))
      procs = (name -> pb.start()) :: procs
    }
    try {
      launch("matrixark_rust_metaserver", meta)
      waitHealthy(metaHttp, "metaserver")
      launch("matrixark_rust_datanode", data)
      waitHealthy(dataHttp, "data node")
      launch("matrixark_rust_service_proxy", proxy)
      waitHealthy(proxyHttp, "proxy")
    } catch {
      case e: Throwable =>
        procs.foreach(_._2.destroyForcibly())
        procs.foreach { case (_, p) => p.waitFor(15, TimeUnit.SECONDS) }
        deleteTree(workDir)
        throw e
    }
    new BenchNode(workDir, metaHttp, proxyGrpc, procs)
  }
}
