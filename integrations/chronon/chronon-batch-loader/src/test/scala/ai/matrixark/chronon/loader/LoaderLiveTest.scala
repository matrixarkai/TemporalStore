// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.matrixark.chronon.loader

import java.io.{ByteArrayOutputStream, File, PrintStream}
import java.net.{HttpURLConnection, ServerSocket, URL}
import java.nio.file.Files
import java.util.concurrent.TimeUnit

import scala.concurrent.Await
import scala.concurrent.duration._

import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import temporalstore.v1.{Command, HashMultiGet}

/** Loads synthetic Chronon upload tables into a real TemporalStore node: a metaserver, a data node
  * and the gRPC proxy, started as subprocesses from prebuilt binaries.
  *
  * Set `TEMPORALSTORE_BIN_DIR` to a directory holding `matrixark_rust_metaserver`,
  * `matrixark_rust_datanode` and `matrixark_rust_service_proxy`. Without it every test here is
  * cancelled (not failed), so a plain `sbt test` on a machine with no node stays green and says so.
  * The binaries come from `cargo build --release -p temporalstore-rust --bin matrixark_rust_metaserver
  * --bin matrixark_rust_datanode --bin matrixark_rust_service_proxy`.
  */
class LoaderLiveTest extends AnyFunSuite with BeforeAndAfterAll {
  import TestBytes._
  import TestParquet._

  private val binDir: Option[File] =
    sys.env.get("TEMPORALSTORE_BIN_DIR").filter(_.nonEmpty).map(new File(_))

  private var workDir: File = _
  private var processes: List[Process] = Nil
  private var client: ClientConfig = _
  private var grpc: GrpcLoaderClient = _
  private var settings: LoaderSettings = _

  private val time = PartitionTime.daily()
  private val patience = 60.seconds

  private def freePort(): Int = {
    val s = new ServerSocket(0)
    try s.getLocalPort
    finally s.close()
  }

  private def waitHealthy(port: Int, what: String, seconds: Int = 60): Unit = {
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
    fail(s"$what never answered /health on port $port; logs are under $workDir")
  }

  private def start(name: String, env: Map[String, String]): Unit = {
    val exe = new File(binDir.get, name)
    require(exe.canExecute, s"$exe is not an executable file")
    val pb = new ProcessBuilder(exe.getAbsolutePath)
    env.foreach { case (k, v) => pb.environment().put(k, v) }
    pb.redirectErrorStream(true)
    pb.redirectOutput(new File(workDir, s"$name.log"))
    processes = pb.start() :: processes
  }

  private var metaHttp = 0
  private var proxyGrpc = 0

  override def beforeAll(): Unit = {
    if (binDir.isEmpty) return
    workDir = Files.createTempDirectory("chronon-batch-loader-").toFile
    val ports = Seq.fill(6)(freePort())
    val Seq(mh, metaGrpc, dataHttp, dataGrpc, proxyHttp, pg) = ports
    metaHttp = mh
    proxyGrpc = pg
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
      "TS_CACHE_MEMORY_BYTES" -> "67108864"
    )
    val proxy = Map(
      "TS_PROXY_BIND_ADDR" -> s"127.0.0.1:$proxyHttp",
      "TS_PROXY_GRPC_BIND_ADDR" -> s"127.0.0.1:$proxyGrpc",
      "TS_META_ADDR" -> s"127.0.0.1:$metaHttp",
      "TS_META_GRPC_TARGET" -> s"127.0.0.1:$metaGrpc",
      // The proxy gives its backend calls 200 ms by default; a durable write on a slow disk takes
      // longer and is then reported as "outcome unknown" although it may have landed.
      "TS_PROXY_IO_TIMEOUT_MS" -> "10000",
      "TS_PROXY_CONNECT_TIMEOUT_MS" -> "2000"
    )
    start("matrixark_rust_metaserver", meta)
    waitHealthy(metaHttp, "metaserver")
    start("matrixark_rust_datanode", data)
    waitHealthy(dataHttp, "data node")
    start("matrixark_rust_service_proxy", proxy)
    waitHealthy(proxyHttp, "proxy")

    client = ClientConfig(proxyTarget = s"127.0.0.1:$proxyGrpc", metaAdminUrl = Some(s"http://127.0.0.1:$metaHttp"))
    grpc = new GrpcLoaderClient(client)(scala.concurrent.ExecutionContext.global)
    // Small batches so a few hundred rows span many calls and several run at once.
    settings = LoaderSettings(maxBatchCommands = 16, parallelism = 3)
  }

  override def afterAll(): Unit = {
    if (grpc != null) grpc.close()
    processes.foreach { p =>
      p.destroy()
      if (!p.waitFor(10, TimeUnit.SECONDS)) p.destroyForcibly()
    }
    if (workDir != null) {
      val keep = new File("target/node-logs")
      keep.mkdirs()
      Option(workDir.listFiles()).getOrElse(Array.empty[File]).filter(_.getName.endsWith(".log")).foreach { f =>
        Files.copy(f.toPath, new File(keep, f.getName).toPath, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
      }
      delete(workDir)
    }
  }

  private def live(name: String)(body: => Unit): Unit =
    test(name) {
      assume(binDir.isDefined, "TEMPORALSTORE_BIN_DIR is not set; no node to test against")
      body
    }

  /** One upload table on disk, as Chronon leaves it: a directory of Parquet files. */
  private def uploadTable(ds: String, tag: String, n: Int, from: Int = 0, files: Int = 2): File = {
    val dir = tempDir("upload-")
    val rows = partition(ds, tag, n, from)
    rows.grouped(math.max(1, (rows.size + files - 1) / files)).zipWithIndex.foreach { case (chunk, i) =>
      write(new File(dir, f"part-$i%05d.snappy.parquet"), chunk)
    }
    dir
  }

  private def loadWith(dir: File, dataset: String, ds: String): LoadReport =
    new BatchLoader(
      grpc,
      Some(new HttpTableAdmin(client, client.metaAdminUrl.get, None)),
      new ParquetUploadReader(),
      settings,
      time
    ).load(dir.getAbsolutePath, dataset, ds)

  /** What the server holds for a row, read with the same `HashMultiGet` of `v` and `_ts` the adapter uses. */
  private def readRow(dataset: String, keyBytes: Array[Byte]): Option[(Array[Byte], Long)] = {
    val table = TableRef(client.namespace, dataset)
    val cmd = Command(
      kind = Command.Kind.HashMultiGet(HashMultiGet(key = Layout.batchKey(table, keyBytes), fields = Seq(Layout.ValueField, Layout.TimestampField)))
    )
    val r = Await.result(grpc.execute(table, Seq(cmd)), patience).head
    if (!r.status.exists(_.ok) || r.values.size < 2) None
    else {
      val bits = r.valuesPresent.map(_.toByteArray)
      val present = bits.forall(b => b.nonEmpty && (b(0) & 3) == 3)
      if (present) Some((r.values(0).toByteArray, Layout.millisOf(r.values(1).toByteArray))) else None
    }
  }

  private def valueOf(dataset: String, i: Int) = readRow(dataset, key(i)).map(r => utf8(r._1))

  live("a partition lands: every row and the serving-info row, each stamped with the day's end") {
    val ds = "2024-03-01"
    val dir = uploadTable(ds, "first", 200)
    try {
      val report = loadWith(dir, "LIVE_LAND_BATCH", ds)
      assert(report.batchEndTsMillis == 1709337600000L, "2024-03-02T00:00:00Z")
      assert(report.rowsWritten == 201 && report.servingInfoWritten && report.read.rowsMatched == 201)
      assert(report.batches > 10, s"expected many batches, got ${report.batches}")
      (0 until 200).foreach { i =>
        val (v, ts) = readRow("LIVE_LAND_BATCH", key(i)).getOrElse(fail(s"row $i missing"))
        assert(v.sameElements(value("first", i)), s"row $i holds the wrong bytes")
        assert(ts == 1709337600000L, s"row $i has ts $ts")
      }
      val (info, infoTs) = readRow("LIVE_LAND_BATCH", ServingInfoKey).getOrElse(fail("serving info missing"))
      assert(info.sameElements(servingInfo(ds)) && infoTs == 1709337600000L)
    } finally delete(dir)
  }

  live("loading the same partition again is a no-op, including when the retry carries different bytes") {
    val ds = "2024-03-01"
    val first = uploadTable(ds, "orig", 60)
    val same = uploadTable(ds, "orig", 60)
    val different = uploadTable(ds, "changed", 60)
    try {
      loadWith(first, "LIVE_RETRY_BATCH", ds)
      val again = loadWith(same, "LIVE_RETRY_BATCH", ds)
      assert(again.rowsWritten == 61, "the retry is accepted, not an error")
      (0 until 60).foreach { i => assert(valueOf("LIVE_RETRY_BATCH", i).contains(utf8(value("orig", i)))) }
      // Same timestamp is not strictly newer, so the stored row stands: a re-run does not rewrite.
      loadWith(different, "LIVE_RETRY_BATCH", ds)
      (0 until 60).foreach { i =>
        assert(valueOf("LIVE_RETRY_BATCH", i).contains(utf8(value("orig", i))), s"row $i was rewritten by a retry")
        assert(readRow("LIVE_RETRY_BATCH", key(i)).get._2 == 1709337600000L)
      }
    } finally { delete(first); delete(same); delete(different) }
  }

  live("a load that stopped half way is finished by running it again") {
    val ds = "2024-03-01"
    val half = uploadTable(ds, "v", 30, files = 1) // rows 0..29 and the serving-info row
    val full = uploadTable(ds, "v", 100)
    try {
      loadWith(half, "LIVE_RESUME_BATCH", ds)
      assert(readRow("LIVE_RESUME_BATCH", key(80)).isEmpty)
      loadWith(full, "LIVE_RESUME_BATCH", ds)
      (0 until 100).foreach { i => assert(valueOf("LIVE_RESUME_BATCH", i).contains(utf8(value("v", i))), s"row $i") }
    } finally { delete(half); delete(full) }
  }

  live("an older partition loaded over a newer one is rejected by the server, row by row") {
    val newer = uploadTable("2024-03-01", "new", 50)
    val older = uploadTable("2024-02-29", "old", 50) // the same keys, different bytes
    val olderPlus = uploadTable("2024-02-29", "old", 5, from = 500) // five keys the newer one never had
    try {
      loadWith(newer, "LIVE_STALE_BATCH", "2024-03-01")
      val stale = loadWith(older, "LIVE_STALE_BATCH", "2024-02-29")
      assert(stale.batchEndTsMillis == 1709251200000L && stale.rowsWritten == 51, "accepted by the call, ignored by the server")
      (0 until 50).foreach { i =>
        val (v, ts) = readRow("LIVE_STALE_BATCH", key(i)).get
        assert(utf8(v) == utf8(value("new", i)), s"row $i was overwritten by an older partition")
        assert(ts == 1709337600000L)
      }
      val (info, infoTs) = readRow("LIVE_STALE_BATCH", ServingInfoKey).get
      assert(info.sameElements(servingInfo("2024-03-01")) && infoTs == 1709337600000L, "serving info must not go back")

      // The rule is per key: a key the newer partition never held has nothing to lose to, so it is stored,
      // with the older stamp. (A batch fetch only asks for keys of the current batch.)
      loadWith(olderPlus, "LIVE_STALE_BATCH", "2024-02-29")
      assert(readRow("LIVE_STALE_BATCH", key(502)).exists(_._2 == 1709251200000L))
    } finally { delete(newer); delete(older); delete(olderPlus) }
  }

  live("a newer partition replaces an older one, serving info included") {
    val older = uploadTable("2024-03-01", "day1", 40)
    val newer = uploadTable("2024-03-02", "day2", 40)
    try {
      loadWith(older, "LIVE_ROLL_BATCH", "2024-03-01")
      loadWith(newer, "LIVE_ROLL_BATCH", "2024-03-02")
      (0 until 40).foreach { i =>
        val (v, ts) = readRow("LIVE_ROLL_BATCH", key(i)).get
        assert(utf8(v) == utf8(value("day2", i)) && ts == 1709424000000L, s"row $i")
      }
      assert(readRow("LIVE_ROLL_BATCH", ServingInfoKey).get._1.sameElements(servingInfo("2024-03-02")))
    } finally { delete(older); delete(newer) }
  }

  live("the same keys in two datasets stay apart") {
    val a = uploadTable("2024-03-01", "alpha", 10)
    val b = uploadTable("2024-03-01", "beta", 10)
    try {
      loadWith(a, "LIVE_ISO_A_BATCH", "2024-03-01")
      loadWith(b, "LIVE_ISO_B_BATCH", "2024-03-01")
      assert(valueOf("LIVE_ISO_A_BATCH", 3).contains(utf8(value("alpha", 3))))
      assert(valueOf("LIVE_ISO_B_BATCH", 3).contains(utf8(value("beta", 3))))
    } finally { delete(a); delete(b) }
  }

  live("the command line loads a partition, creating the table, and a second run succeeds") {
    val dir = uploadTable("2024-03-05", "cli", 25)
    try {
      def run(): (Int, String, String) = {
        val o = new ByteArrayOutputStream()
        val e = new ByteArrayOutputStream()
        val code = BatchLoaderMain.run(
          Seq("--location", dir.getAbsolutePath, "--dataset", "LIVE_CLI_BATCH", "--ds", "2024-03-05",
            "--proxy", client.proxyTarget, "--meta-admin-url", client.metaAdminUrl.get, "--batch-commands", "8"),
          new PrintStream(o), new PrintStream(e), Map.empty
        )
        (code, o.toString, e.toString)
      }
      val (code1, out1, err1) = run()
      assert(code1 == 0, s"first run: $err1")
      assert(out1.contains("loaded LIVE_CLI_BATCH ds=2024-03-05: 26 rows accepted") && out1.contains("batchEndTsMillis=1709683200000"), out1)
      val (code2, out2, err2) = run()
      assert(code2 == 0, s"second run: $err2")
      assert(out2.contains("26 rows accepted"))
      (0 until 25).foreach { i => assert(valueOf("LIVE_CLI_BATCH", i).contains(utf8(value("cli", i)))) }
    } finally delete(dir)
  }
}
