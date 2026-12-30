// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore

import java.io.File
import java.net.{HttpURLConnection, ServerSocket, URL}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.concurrent.TimeUnit

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.{Failure, Success}

import ai.chronon.online.KVStore.{GetRequest, PutRequest}
import com.google.protobuf.ByteString
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import temporalstore.v1.{Command, HashGet}

/** Runs the adapter against a real TemporalStore node: a metaserver, a data node and the gRPC
  * proxy, started as subprocesses from prebuilt binaries.
  *
  * Set `TEMPORALSTORE_BIN_DIR` to a directory holding `matrixark_rust_metaserver`,
  * `matrixark_rust_datanode` and `matrixark_rust_service_proxy`. Without it every test here is
  * cancelled (not failed), so a plain `sbt test` on a machine with no node stays green and says so.
  * The binaries come from `cargo build --release -p temporalstore-rust --bin matrixark_rust_metaserver
  * --bin matrixark_rust_datanode --bin matrixark_rust_service_proxy`.
  */
class TemporalStoreKVStoreConformanceTest extends AnyFunSuite with BeforeAndAfterAll {

  private val binDir: Option[File] =
    sys.env.get("TEMPORALSTORE_BIN_DIR").filter(_.nonEmpty).map(new File(_))

  private var workDir: File = _
  private var processes: List[Process] = Nil
  private var store: TemporalStoreKVStore = _
  private var rawClient: GrpcTemporalStoreClient = _
  private var config: TemporalStoreConfig = _
  // A second adapter, over the same node, configured for tiled streaming on T_TILE_STREAMING
  // and T_TILE2_STREAMING: separate from `store` because tiling is per-deployment config, not
  // per-call, and `store` above deliberately has none configured.
  private var tiledStore: TemporalStoreKVStore = _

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

  override def beforeAll(): Unit = {
    if (binDir.isEmpty) return
    workDir = Files.createTempDirectory("chronon-temporalstore-").toFile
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
      "TS_CACHE_MEMORY_BYTES" -> "67108864"
    )
    val proxy = Map(
      "TS_PROXY_BIND_ADDR" -> s"127.0.0.1:$proxyHttp",
      "TS_PROXY_GRPC_BIND_ADDR" -> s"127.0.0.1:$proxyGrpc",
      "TS_META_ADDR" -> s"127.0.0.1:$metaHttp",
      "TS_META_GRPC_TARGET" -> s"127.0.0.1:$metaGrpc",
      // The proxy gives its backend calls 200 ms by default. A durable write commits before it
      // answers, which on a slow disk takes longer, and the proxy then reports the write as
      // "outcome unknown" even though it may have landed. Give it room.
      "TS_PROXY_IO_TIMEOUT_MS" -> "10000",
      "TS_PROXY_CONNECT_TIMEOUT_MS" -> "2000"
    )
    start("matrixark_rust_metaserver", meta)
    waitHealthy(metaHttp, "metaserver")
    start("matrixark_rust_datanode", data)
    waitHealthy(dataHttp, "data node")
    start("matrixark_rust_service_proxy", proxy)
    waitHealthy(proxyHttp, "proxy")

    // A small batch size so the multi-chunk path is exercised by modest tests.
    config = TemporalStoreConfig(
      proxyTarget = s"127.0.0.1:$proxyGrpc",
      maxBatchCommands = 4,
      metaAdminUrl = Some(s"http://127.0.0.1:$metaHttp")
    )
    store = new TemporalStoreKVStore(config)
    rawClient = new GrpcTemporalStoreClient(config)(scala.concurrent.ExecutionContext.global)
    tiledStore = new TemporalStoreKVStore(
      config.copy(tileBucketMs = Some(60000L), tiledDatasets = Set("T_TILE_STREAMING", "T_TILE2_STREAMING"))
    )
  }

  override def afterAll(): Unit = {
    if (store != null) store.close()
    if (tiledStore != null) tiledStore.close()
    if (rawClient != null) rawClient.close()
    processes.foreach { p =>
      p.destroy()
      if (!p.waitFor(10, TimeUnit.SECONDS)) p.destroyForcibly()
    }
    if (workDir != null) {
      // Keep the node logs next to the test output: a failure here is usually a node-side message.
      val keep = new File("target/node-logs")
      keep.mkdirs()
      Option(workDir.listFiles()).getOrElse(Array.empty[File]).filter(_.getName.endsWith(".log")).foreach { f =>
        Files.copy(f.toPath, new File(keep, f.getName).toPath, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
      }
      def rm(f: File): Unit = { Option(f.listFiles()).foreach(_.foreach(rm)); f.delete(); () }
      rm(workDir)
    }
  }

  private def live(name: String)(body: => Unit): Unit =
    test(name) {
      assume(binDir.isDefined, "TEMPORALSTORE_BIN_DIR is not set; no node to test against")
      body
    }

  private val patience = 30.seconds
  private def bytes(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)
  private def avroLike(n: Int): Array[Byte] = Array[Byte](0x02, (n & 0x7f).toByte, 0xff.toByte, 0x00, 0x80.toByte)

  private def get1(dataset: String, key: Array[Byte], after: Option[Long] = None) = {
    val req = GetRequest(key, dataset, after)
    Await.result(store.multiGet(Seq(req)), patience).head.values
  }

  live("create is idempotent and a missing key is a NoSuchElementException Failure") {
    store.create("T_CREATE_BATCH")
    store.create("T_CREATE_BATCH")
    get1("T_CREATE_BATCH", avroLike(1)) match {
      case Failure(e: NoSuchElementException) => ()
      case other                              => fail(s"expected NoSuchElementException, got $other")
    }
  }

  live("a read from a table nobody created finds nothing; a write to one creates it") {
    // Chronon's metadata upload never calls create(), so the first write must be able to.
    assert(get1("T_LAZY_BATCH", avroLike(2)).failed.get.isInstanceOf[NoSuchElementException])
    val ok = Await.result(store.multiPut(Seq(PutRequest(avroLike(2), bytes("lazy"), "T_LAZY_BATCH", Some(5L)))), patience)
    assert(ok == Seq(true))
    assert(get1("T_LAZY_BATCH", avroLike(2)).get.head.bytes.sameElements(bytes("lazy")))
  }

  live("without an admin endpoint, create checks and says what is missing") {
    val noAdmin = new TemporalStoreKVStore(config.copy(metaAdminUrl = None))
    try {
      store.create("T_CREATE_BATCH")
      noAdmin.create("T_CREATE_BATCH")
      val e = intercept[IllegalStateException](noAdmin.create("T_NEVER_MADE_BATCH"))
      assert(e.getMessage.contains("temporalstore.meta.admin.url"))
    } finally noAdmin.close()
  }

  live("a binary key round-trips its bytes and its timestamp exactly") {
    store.create("T_RT_BATCH")
    val key = avroLike(3)
    val value = Array.tabulate[Byte](300)(i => (i * 7).toByte) // includes 0x00, 0xff, high bytes
    assert(Await.result(store.multiPut(Seq(PutRequest(key, value, "T_RT_BATCH", Some(1700000000123L)))), patience) == Seq(true))
    val got = get1("T_RT_BATCH", key).get
    assert(got.size == 1)
    assert(got.head.bytes.sameElements(value))
    assert(got.head.millis == 1700000000123L)
  }

  live("an empty value is a present value, not a missing key") {
    store.create("T_EMPTY_BATCH")
    Await.result(store.multiPut(Seq(PutRequest(avroLike(4), Array.emptyByteArray, "T_EMPTY_BATCH", Some(9L)))), patience)
    val got = get1("T_EMPTY_BATCH", avroLike(4))
    assert(got.isSuccess, s"empty value read back as $got")
    assert(got.get.head.bytes.isEmpty)
  }

  live("tsMillis = None is stamped by the adapter with the clock at call time") {
    store.create("T_STAMP_BATCH")
    val before = System.currentTimeMillis()
    Await.result(store.multiPut(Seq(PutRequest(avroLike(5), bytes("now"), "T_STAMP_BATCH"))), patience)
    val after = System.currentTimeMillis()
    val millis = get1("T_STAMP_BATCH", avroLike(5)).get.head.millis
    assert(millis >= before && millis <= after, s"stamp $millis outside [$before, $after]")
  }

  live("max timestamp wins: newer replaces, older is ignored, a tie keeps the first") {
    store.create("T_VERSIONS_BATCH")
    val key = avroLike(6)
    def put(v: String, ts: Long) =
      Await.result(store.multiPut(Seq(PutRequest(key, bytes(v), "T_VERSIONS_BATCH", Some(ts)))), patience)
    def current = get1("T_VERSIONS_BATCH", key).get.head
    put("A", 1000L)
    assert(new String(current.bytes, StandardCharsets.UTF_8) == "A" && current.millis == 1000L)
    put("B", 2000L)
    assert(new String(current.bytes, StandardCharsets.UTF_8) == "B" && current.millis == 2000L)
    // A late-arriving older version is accepted by the call (it is not an error) but not served.
    assert(put("C-old", 1500L) == Seq(true))
    assert(new String(current.bytes, StandardCharsets.UTF_8) == "B" && current.millis == 2000L)
    put("D", 3000L)
    // Same timestamp: the stored one is not older, so the first write at that time stands.
    put("E-tie", 3000L)
    assert(new String(current.bytes, StandardCharsets.UTF_8) == "D" && current.millis == 3000L)
    // Millisecond resolution survives: 3000 -> 3001 is a newer version.
    put("F", 3001L)
    assert(new String(current.bytes, StandardCharsets.UTF_8) == "F" && current.millis == 3001L)
  }

  live("max timestamp wins inside one multiPut, whatever the order within the batch") {
    store.create("T_ORDER_BATCH")
    val key = avroLike(7)
    val puts = Seq(
      PutRequest(key, bytes("newest"), "T_ORDER_BATCH", Some(900L)),
      PutRequest(key, bytes("oldest"), "T_ORDER_BATCH", Some(100L)),
      PutRequest(key, bytes("middle"), "T_ORDER_BATCH", Some(500L))
    )
    assert(Await.result(store.multiPut(puts), patience) == Seq(true, true, true))
    val got = get1("T_ORDER_BATCH", key).get.head
    assert(new String(got.bytes, StandardCharsets.UTF_8) == "newest" && got.millis == 900L)
  }

  live("afterTsMillis hides a version older than the bound but the key still exists") {
    store.create("T_AFTER_BATCH")
    Await.result(store.multiPut(Seq(PutRequest(avroLike(8), bytes("v"), "T_AFTER_BATCH", Some(1000L)))), patience)
    assert(get1("T_AFTER_BATCH", avroLike(8), Some(1000L)).get.size == 1)
    assert(get1("T_AFTER_BATCH", avroLike(8), Some(1001L)).get.isEmpty)
    assert(get1("T_AFTER_BATCH", avroLike(99), Some(0L)).isFailure)
  }

  live("GetResponse.request is the very object that was passed in") {
    store.create("T_ID_BATCH")
    store.create("T_ID2_BATCH")
    Await.result(
      store.multiPut(
        Seq(
          PutRequest(avroLike(10), bytes("x"), "T_ID_BATCH", Some(1L)),
          PutRequest(avroLike(11), bytes("y"), "T_ID2_BATCH", Some(1L))
        )
      ),
      patience
    )
    // Two equal-looking requests, a missing key, two datasets, interleaved: identity, not equality.
    val requests = Seq(
      GetRequest(avroLike(10), "T_ID_BATCH"),
      GetRequest(avroLike(11), "T_ID2_BATCH"),
      GetRequest(avroLike(10), "T_ID_BATCH"),
      GetRequest(avroLike(12), "T_ID_BATCH")
    )
    val responses = Await.result(store.multiGet(requests), patience)
    assert(responses.size == requests.size)
    requests.zip(responses).foreach { case (req, resp) => assert(resp.request eq req, s"rebuilt request for $req") }
    assert(responses(0).values.isSuccess && responses(1).values.isSuccess && responses(2).values.isSuccess)
    assert(responses(3).values.failed.get.isInstanceOf[NoSuchElementException])
    assert(responses(1).values.get.head.bytes.sameElements(bytes("y")))
  }

  live("more keys than one batch holds come back each with its own value, in request order") {
    store.create("T_MANY_BATCH")
    val n = 23 // maxBatchCommands is 4 in this test, so six chunks
    val puts = (0 until n).map(i => PutRequest(avroLike(100 + i), bytes(s"value-$i"), "T_MANY_BATCH", Some(10L + i)))
    val ok = Await.result(store.multiPut(puts), patience)
    assert(ok == Seq.fill(n)(true))
    val requests = (0 until n).reverse.map(i => GetRequest(avroLike(100 + i), "T_MANY_BATCH"))
    val responses = Await.result(store.multiGet(requests), patience)
    responses.zip((0 until n).reverse).foreach { case (resp, i) =>
      assert(resp.values.get.head.bytes.sameElements(bytes(s"value-$i")))
      assert(resp.values.get.head.millis == 10L + i)
    }
  }

  live("metadata keys are stored as readable s: keys and binary keys as h: hex, under the dataset prefix, on the server") {
    store.create(DatasetRouting.MetadataDataset)
    store.create("T_LAYOUT_BATCH")
    val metaKey = bytes("group_by_serving_info/team.group_by_v1")
    val binKey = avroLike(13)
    Await.result(
      store.multiPut(
        Seq(
          PutRequest(metaKey, bytes("{\"k\":1}"), DatasetRouting.MetadataDataset, Some(7L)),
          PutRequest(binKey, bytes("bin"), "T_LAYOUT_BATCH", Some(7L))
        )
      ),
      patience
    )
    def rawValue(dataset: String, key: String): Option[Array[Byte]] = {
      val cmd = Command(kind = Command.Kind.HashGet(HashGet(key = key, field = KeyEncoding.ValueField)))
      val r = Await.result(rawClient.execute(TableRef(config.namespace, dataset), Seq(cmd)), patience).head
      if (r.valuePresent.contains(true)) Some(r.value.toByteArray) else None
    }
    assert(rawValue(DatasetRouting.MetadataDataset, "chronon:CHRONON_METADATA:s:group_by_serving_info/team.group_by_v1").exists(_.sameElements(bytes("{\"k\":1}"))))
    assert(rawValue("T_LAYOUT_BATCH", "chronon:T_LAYOUT_BATCH:h:" + KeyEncoding.hex(binKey)).exists(_.sameElements(bytes("bin"))))
    // And the metadata round trip through the adapter.
    assert(get1(DatasetRouting.MetadataDataset, metaKey).get.head.bytes.sameElements(bytes("{\"k\":1}")))
  }

  live("the same key in two datasets is two different values") {
    store.create("T_ISO_A_BATCH")
    store.create("T_ISO_B_BATCH")
    val key = avroLike(14)
    Await.result(
      store.multiPut(
        Seq(PutRequest(key, bytes("a"), "T_ISO_A_BATCH", Some(1L)), PutRequest(key, bytes("b"), "T_ISO_B_BATCH", Some(1L)))
      ),
      patience
    )
    assert(get1("T_ISO_A_BATCH", key).get.head.bytes.sameElements(bytes("a")))
    assert(get1("T_ISO_B_BATCH", key).get.head.bytes.sameElements(bytes("b")))
  }

  live("bulkPut and multiPutWithNotification are refused; streaming is served") {
    intercept[UnsupportedOperationException](store.bulkPut("t", "d", "p"))
    intercept[UnsupportedOperationException](store.multiPutWithNotification(Seq.empty, "topic"))
  }

  live("untiled streaming: events at different timestamps are all retained, never overwritten") {
    store.create("T_EVT_STREAMING")
    val key = avroLike(15)
    val puts = Seq(
      PutRequest(key, bytes("e1"), "T_EVT_STREAMING", Some(1000L)),
      PutRequest(key, bytes("e2"), "T_EVT_STREAMING", Some(2000L)),
      PutRequest(key, bytes("e3"), "T_EVT_STREAMING", Some(3000L))
    )
    assert(Await.result(store.multiPut(puts), patience) == Seq(true, true, true))
    val all = get1("T_EVT_STREAMING", key).get
    assert(all.map(_.millis).sorted == Seq(1000L, 2000L, 3000L), s"expected all three events, got $all")
    assert(all.map(v => new String(v.bytes, StandardCharsets.UTF_8)).toSet == Set("e1", "e2", "e3"))
  }

  live("untiled streaming: afterTsMillis returns exactly the right subset") {
    store.create("T_AFTERFILT_STREAMING")
    val key = avroLike(16)
    val puts = (1 to 5).map(i => PutRequest(key, bytes(s"e$i"), "T_AFTERFILT_STREAMING", Some(i * 1000L)))
    Await.result(store.multiPut(puts), patience)
    def afterMillis(ts: Long): Seq[Long] = get1("T_AFTERFILT_STREAMING", key, Some(ts)).get.map(_.millis).sorted
    assert(afterMillis(0L) == Seq(1000L, 2000L, 3000L, 4000L, 5000L))
    assert(afterMillis(2500L) == Seq(3000L, 4000L, 5000L))
    assert(afterMillis(5000L) == Seq(5000L))
    assert(afterMillis(5001L) == Seq.empty)
  }

  live("tiled streaming: growing re-emissions into the same bucket overwrite, not append") {
    tiledStore.create("T_TILE_STREAMING")
    val key = avroLike(17)
    // Three re-emissions of one growing tile, all inside the 60s bucket starting at 120000ms.
    val puts = Seq(
      PutRequest(key, bytes("ir-v1"), "T_TILE_STREAMING", Some(121000L)),
      PutRequest(key, bytes("ir-v2"), "T_TILE_STREAMING", Some(150000L)),
      PutRequest(key, bytes("ir-v3-final"), "T_TILE_STREAMING", Some(179999L))
    )
    assert(Await.result(tiledStore.multiPut(puts), patience) == Seq(true, true, true))
    val got = Await.result(tiledStore.multiGet(Seq(GetRequest(key, "T_TILE_STREAMING"))), patience).head.values.get
    assert(got.size == 1, s"expected exactly one point for the bucket, got $got")
    assert(got.head.millis == 120000L, "stored under the floored bucket start")
    assert(new String(got.head.bytes, StandardCharsets.UTF_8) == "ir-v3-final")
  }

  live("tiled streaming: distinct buckets hold distinct points") {
    tiledStore.create("T_TILE2_STREAMING")
    val key = avroLike(18)
    val puts = Seq(
      PutRequest(key, bytes("bucket0"), "T_TILE2_STREAMING", Some(5000L)),
      PutRequest(key, bytes("bucket1"), "T_TILE2_STREAMING", Some(65000L))
    )
    assert(Await.result(tiledStore.multiPut(puts), patience) == Seq(true, true))
    val got = Await.result(tiledStore.multiGet(Seq(GetRequest(key, "T_TILE2_STREAMING"))), patience).head.values.get.sortBy(_.millis)
    assert(got.map(_.millis) == Seq(0L, 60000L))
  }

  live("tiled streaming with no tile_bucket_ms refuses at construction, not on the first write") {
    val e = intercept[IllegalArgumentException](
      new TemporalStoreKVStore(config.copy(tiledDatasets = Set("T_UNCONFIGURED_TILE_STREAMING")))
    )
    assert(e.getMessage.contains(TemporalStoreConfig.TileBucketMsKey))
    // And through the Api Chronon actually constructs.
    val e2 = intercept[IllegalArgumentException](
      new TemporalStoreApi(
        Map(
          TemporalStoreConfig.ProxyTargetKey -> config.proxyTarget,
          TemporalStoreConfig.TiledDatasetsKey -> "T_UNCONFIGURED_TILE_STREAMING"
        )
      )
    )
    assert(e2.getMessage.contains(TemporalStoreConfig.TileBucketMsKey))
  }
}
