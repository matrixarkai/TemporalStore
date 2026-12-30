// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore

import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentLinkedQueue

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration._
import scala.concurrent.{Await, Future}
import scala.util.Failure

import ai.chronon.online.KVStore.{GetRequest, PutRequest}
import com.google.protobuf.ByteString
import org.scalatest.funsuite.AnyFunSuite
import temporalstore.v1.{Command, CommandResponse, FeaturePoint, FeatureWritePolicy, Status}

/** Everything about the adapter that needs no node: key and timestamp encoding, routing, batching,
  * stamping, and the identity of the request echoed back. A recording client stands in for the
  * proxy, so this suite runs anywhere `sbt test` does.
  */
class AdapterOfflineTest extends AnyFunSuite {

  private val ok = Some(Status(ok = true, code = "ok"))
  private def bytes(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)
  private val patience = 10.seconds

  /** Records every batch, and answers reads from what it was last given for that key. Hash rows
    * (batch/metadata) and feature series (streaming) are kept in separate tables, as the server
    * itself would: a hash write never touches a feature series and vice versa.
    */
  private class RecordingClient(failWith: Option[Throwable] = None, existing: Option[Set[String]] = None)
      extends TemporalStoreClient {
    val batches = new ConcurrentLinkedQueue[(TableRef, Seq[Command])]()
    val created = new java.util.concurrent.ConcurrentHashMap[String, Boolean]()
    def exists(table: TableRef): Boolean =
      existing.forall(_.contains(table.table)) || created.containsKey(table.table)
    private val rows = new java.util.concurrent.ConcurrentHashMap[String, (Array[Byte], Array[Byte])]()
    // key -> all points ever appended or replaced-in-place, in append order (an UPSERT write at
    // a timestamp already present overwrites that entry rather than adding a new one).
    private val series = new java.util.concurrent.ConcurrentHashMap[String, ArrayBuffer[FeaturePoint]]()

    override def execute(table: TableRef, commands: Seq[Command]): Future[Seq[CommandResponse]] = {
      batches.add((table, commands))
      failWith match {
        case Some(e) => Future.failed(e)
        case None if !exists(table) => Future.failed(new TableNotFoundException(s"table not found: ${table.table}"))
        case None =>
          Future.successful(commands.map { c =>
            c.kind match {
              case Command.Kind.HashMultiSetIfTimestampOlder(w) =>
                rows.put(table.table + "/" + w.key, (w.entries(0).value.toByteArray, w.entries(1).value.toByteArray))
                CommandResponse(status = ok, integer = Some(1L))
              case Command.Kind.HashMultiGet(g) =>
                Option(rows.get(table.table + "/" + g.key)) match {
                  case Some((v, t)) =>
                    CommandResponse(
                      status = ok,
                      values = Seq(ByteString.copyFrom(v), ByteString.copyFrom(t)),
                      valuesPresent = Some(ByteString.copyFrom(Array[Byte](3)))
                    )
                  case None =>
                    CommandResponse(
                      status = ok,
                      values = Seq(ByteString.EMPTY, ByteString.EMPTY),
                      valuesPresent = Some(ByteString.copyFrom(Array[Byte](0)))
                    )
                }
              case Command.Kind.FeatureAppend(a) =>
                val buf = series.computeIfAbsent(table.table + "/" + a.key, _ => ArrayBuffer.empty)
                buf synchronized { buf ++= a.points }
                CommandResponse(status = ok, count = a.points.size.toLong)
              case Command.Kind.FeatureAppendWithPolicy(a) =>
                assert(a.policy == FeatureWritePolicy.FEATURE_WRITE_POLICY_UPSERT, "only UPSERT is used by this adapter")
                val buf = series.computeIfAbsent(table.table + "/" + a.key, _ => ArrayBuffer.empty)
                buf synchronized {
                  a.points.foreach { p =>
                    val existingIx = buf.indexWhere(_.timestampMs == p.timestampMs)
                    if (existingIx >= 0) buf(existingIx) = p else buf += p
                  }
                }
                CommandResponse(status = ok, count = a.points.size.toLong)
              case Command.Kind.FeatureQuery(q) =>
                val buf = Option(series.get(table.table + "/" + q.key)).getOrElse(ArrayBuffer.empty)
                val matched = buf.filter(p => p.timestampMs >= q.startMs && p.timestampMs < q.endMs).sortBy(_.timestampMs)
                CommandResponse(status = ok, featurePoints = matched.toSeq)
              case _ => CommandResponse(status = ok)
            }
          })
      }
    }
    override def close(): Unit = ()
    def commands: Seq[(TableRef, Seq[Command])] = batches.asScala.toSeq
  }

  private class RecordingAdmin(client: RecordingClient) extends TableAdmin {
    val ensured = new ConcurrentLinkedQueue[TableRef]()
    override def ensureTable(table: TableRef): Unit = { ensured.add(table); client.created.put(table.table, true); () }
  }

  private def store(
      client: TemporalStoreClient,
      clock: () => Long = () => 42L,
      batch: Int = 256,
      admin: Option[TableAdmin] = None,
      config: TemporalStoreConfig = TemporalStoreConfig("unused:1")
  ) = new TemporalStoreKVStore(config.copy(maxBatchCommands = batch), client, admin, clock)

  test("key encoding: metadata literals stay readable, everything else is hex") {
    assert(KeyEncoding.encodeKey(bytes("group_by_serving_info/a.b"), literalAllowed = true) == "s:group_by_serving_info/a.b")
    // The same printable bytes in a feature dataset still go through hex.
    assert(KeyEncoding.encodeKey(bytes("abc"), literalAllowed = false) == "h:616263")
    assert(KeyEncoding.encodeKey(Array[Byte](0x00, 0xff.toByte, 0x7f), literalAllowed = true) == "h:00ff7f")
    // A non-printable byte forces hex even in the metadata dataset; an empty key is never literal.
    assert(KeyEncoding.encodeKey(Array[Byte](0x41, 0x0a), literalAllowed = true) == "h:410a")
    assert(KeyEncoding.encodeKey(Array.emptyByteArray, literalAllowed = true) == "h:")
  }

  test("batch and metadata use shared projections while streaming keeps timeline commands") {
    val projections = new ConcurrentLinkedQueue[(TableRef, Seq[String], Seq[String])]()
    val client = new RecordingClient {
      override def readHashProjection(table: TableRef, keys: Seq[String], fields: Seq[String]): Future[Seq[CommandResponse]] = {
        projections.add((table, keys, fields))
        super.readHashProjection(table, keys, fields)
      }
    }
    val s = store(client, batch = 2)
    val binary = Array[Byte](0, 0xff.toByte)
    val puts = Seq(
      PutRequest(binary, bytes("batch"), "T_GB_BATCH", Some(10L)),
      PutRequest(bytes("info"), bytes("meta"), "CHRONON_METADATA", Some(11L)),
      PutRequest(binary, bytes("stream"), "T_GB_STREAMING", Some(12L))
    )
    assert(Await.result(s.multiPut(puts), patience).forall(identity))
    val requests = Seq(
      GetRequest(binary, "T_GB_BATCH"),
      GetRequest(binary, "T_GB_STREAMING"),
      GetRequest(bytes("info"), "CHRONON_METADATA"),
      GetRequest(binary, "T_GB_BATCH", Some(20L))
    )
    val responses = Await.result(s.multiGet(requests), patience)
    assert(responses.size == requests.size)
    responses.zip(requests).foreach { case (response, request) => assert(response.request eq request) }
    assert(new String(responses(0).values.get.head.bytes, StandardCharsets.UTF_8) == "batch")
    assert(new String(responses(1).values.get.head.bytes, StandardCharsets.UTF_8) == "stream")
    assert(new String(responses(2).values.get.head.bytes, StandardCharsets.UTF_8) == "meta")
    assert(responses(3).values.get.isEmpty)
    val recorded = projections.asScala.toSeq
    assert(recorded.size == 2)
    assert(recorded.forall(_._3 == KeyEncoding.ReadFields))
    assert(recorded.find(_._1.table == "T_GB_BATCH").get._2 == Seq.fill(2)("chronon:T_GB_BATCH:h:00ff"))
    assert(recorded.find(_._1.table == "CHRONON_METADATA").get._2 == Seq("chronon:CHRONON_METADATA:s:info"))
  }

  test("key encoding is injective over a spread of keys") {
    val keys = (for (a <- 0 to 255; b <- Seq(0, 0x41, 0x7f, 0xff)) yield Array[Byte](a.toByte, b.toByte)) ++
      Seq(Array.emptyByteArray, bytes("s:x"), bytes("h:78"), bytes("x"))
    val encoded = keys.map(k => KeyEncoding.encodeKey(k, literalAllowed = true))
    assert(encoded.distinct.size == keys.map(_.toSeq).distinct.size)
  }

  test("timestamps round-trip to the millisecond, including before the epoch") {
    Seq(0L, 1L, 999L, 1000L, 1700000000123L, Long.MaxValue / 1000000L, -1L, -1500L).foreach { ms =>
      assert(KeyEncoding.millisOf(KeyEncoding.timestampBytes(ms)) == ms, s"ms=$ms")
    }
    val ts = KeyEncoding.timestampOf(1700000000123L)
    assert(ts.seconds == 1700000000L && ts.nanos == 123000000)
  }

  test("dataset routing: one shared namespace, kinds by name, unsafe names refused") {
    val r = new DatasetRouting("chronon")
    assert(r.tableFor("TEAM_GB_V1_BATCH") == TableRef("chronon", "TEAM_GB_V1_BATCH"))
    assert(r.kindOf("CHRONON_METADATA") == DatasetKind.Metadata)
    assert(r.kindOf("TEAM_GB_V1_BATCH") == DatasetKind.Batch)
    assert(r.kindOf("TEAM_GB_V1_STREAMING") == DatasetKind.Streaming)
    intercept[IllegalArgumentException](r.tableFor("a/b"))
    intercept[IllegalArgumentException](r.tableFor(""))
    intercept[IllegalArgumentException](new DatasetRouting("a/b"))
    intercept[IllegalArgumentException](new DatasetRouting("a:b"))
    assert(TableRef("chronon", "T_GB_BATCH").keyPrefix == "chronon:T_GB_BATCH:")
    assert(TemporalStoreConfig.fromProps(Map("temporalstore.proxy.target" -> "h:1")).namespace == "chronon")
    assert(
      TemporalStoreConfig.fromProps(Map("temporalstore.proxy.target" -> "h:1", "temporalstore.namespace" -> "team")).namespace == "team"
    )
    intercept[IllegalArgumentException](TemporalStoreConfig.fromProps(Map.empty))
  }

  test("a write is a conditional hash write on the timestamp field, with v and _ts entries") {
    val client = new RecordingClient
    val s = store(client)
    val put = PutRequest(Array[Byte](1, 2, 3), bytes("val"), "T_GB_BATCH", Some(1700000000123L))
    assert(Await.result(s.multiPut(Seq(put)), patience) == Seq(true))
    val (table, cmds) = client.commands.head
    assert(table == TableRef("chronon", "T_GB_BATCH"))
    val w = cmds.head.getHashMultiSetIfTimestampOlder
    assert(w.key == "chronon:T_GB_BATCH:h:010203")
    assert(w.timestampField == "_ts")
    assert(w.timestampSeconds == 1700000000L && w.timestampNanos == 123000000)
    assert(w.entries.map(_.field) == Seq("v", "_ts"))
    assert(w.entries(0).value.toByteArray.sameElements(bytes("val")))
    assert(KeyEncoding.millisOf(w.entries(1).value.toByteArray) == 1700000000123L)
  }

  test("a missing tsMillis is stamped from the clock, once per call; an explicit one is kept") {
    val client = new RecordingClient
    val s = store(client, clock = () => 5000L)
    Await.result(
      s.multiPut(
        Seq(
          PutRequest(Array[Byte](1), bytes("a"), "T_GB_BATCH"),
          PutRequest(Array[Byte](2), bytes("b"), "T_GB_BATCH", Some(77L))
        )
      ),
      patience
    )
    val cmds = client.commands.flatMap(_._2).map(_.getHashMultiSetIfTimestampOlder)
    assert(cmds.map(c => c.timestampSeconds * 1000 + c.timestampNanos / 1000000) == Seq(5000L, 77L))
  }

  test("a read asks for v and _ts, and the response echoes the identical request object") {
    val client = new RecordingClient
    val s = store(client)
    val key = Array[Byte](9, 9)
    Await.result(s.multiPut(Seq(PutRequest(key, bytes("v1"), "T_GB_BATCH", Some(10L)))), patience)
    val a = GetRequest(key, "T_GB_BATCH")
    val b = GetRequest(key, "T_GB_BATCH") // equal in content, a different object
    val missing = GetRequest(Array[Byte](8), "T_GB_BATCH")
    val reqs = Seq(a, missing, b)
    val resp = Await.result(s.multiGet(reqs), patience)
    assert(resp.size == 3)
    reqs.zip(resp).foreach { case (r, p) => assert(p.request eq r) }
    assert(resp(0).values.get.head.millis == 10L && resp(2).values.get.head.bytes.sameElements(bytes("v1")))
    assert(resp(1).values.failed.get.isInstanceOf[NoSuchElementException])
    val read = client.commands.last._2.head.getHashMultiGet
    assert(read.fields == Seq("v", "_ts"))
  }

  test("batches are split at maxBatchCommands and each chunk goes to its own dataset's table") {
    val client = new RecordingClient
    val s = store(client, batch = 3)
    val puts = (0 until 7).map(i => PutRequest(Array[Byte](i.toByte), bytes("v"), "T_ONE_BATCH", Some(1L))) ++
      Seq(PutRequest(Array[Byte](0), bytes("w"), "T_TWO_BATCH", Some(1L)))
    assert(Await.result(s.multiPut(puts), patience) == Seq.fill(8)(true))
    val one = client.commands.filter(_._1.table == "T_ONE_BATCH").map(_._2.size)
    assert(one == Seq(3, 3, 1))
    assert(client.commands.count(_._1.table == "T_TWO_BATCH") == 1)
  }

  test("a failed batch is false for its rows and a Failure for its reads, not a thrown exception") {
    val s = store(new RecordingClient(failWith = Some(new TemporalStoreException("down"))))
    assert(Await.result(s.multiPut(Seq(PutRequest(Array[Byte](1), bytes("v"), "T_GB_BATCH", Some(1L)))), patience) == Seq(false))
    val r = GetRequest(Array[Byte](1), "T_GB_BATCH")
    val resp = Await.result(s.multiGet(Seq(r)), patience)
    assert(resp.head.request eq r)
    assert(resp.head.values.isInstanceOf[Failure[_]])
  }

  test("bulkPut and multiPutWithNotification are refused; streaming reads and writes are not") {
    val s = store(new RecordingClient)
    val resp = Await.result(s.multiGet(Seq(GetRequest(Array[Byte](1), "T_X_STREAMING"))), patience)
    // An unwritten streaming key is an empty timeline, not a missing-key error.
    assert(resp.head.values.get.isEmpty)
    val f = Await.result(s.multiPut(Seq(PutRequest(Array[Byte](1), bytes("v"), "T_X_STREAMING", Some(1L)))), patience)
    assert(f == Seq(true))
    val e = intercept[UnsupportedOperationException](s.bulkPut("t", "d", "p"))
    assert(e.getMessage.contains("standalone batch loader"))
    intercept[UnsupportedOperationException](s.multiPutWithNotification(Seq.empty, "topic"))
  }

  test("untiled streaming: every put is a pure append, never an overwrite") {
    val client = new RecordingClient
    val s = store(client, clock = () => 1000000L)
    val key = Array[Byte](5, 5)
    Await.result(
      s.multiPut(
        Seq(
          PutRequest(key, bytes("e1"), "T_EVT_STREAMING", Some(100L)),
          PutRequest(key, bytes("e2"), "T_EVT_STREAMING", Some(200L)),
          PutRequest(key, bytes("e3"), "T_EVT_STREAMING", Some(300L))
        )
      ),
      patience
    )
    client.commands.flatMap(_._2).foreach(_.getFeatureAppend) // throws if any command isn't a FeatureAppend
    val all = Await.result(s.multiGet(Seq(GetRequest(key, "T_EVT_STREAMING"))), patience).head.values.get
    assert(all.map(_.millis).sorted == Seq(100L, 200L, 300L), "all three events must be retained, none overwritten")
    assert(all.map(v => new String(v.bytes, StandardCharsets.UTF_8)).toSet == Set("e1", "e2", "e3"))
  }

  test("untiled streaming: afterTsMillis filters the returned subset") {
    val client = new RecordingClient
    val s = store(client, clock = () => 1000000L)
    val key = Array[Byte](6, 6)
    Await.result(
      s.multiPut(
        (1 to 5).map(i => PutRequest(key, bytes(s"e$i"), "T_FILT_STREAMING", Some(i * 100L)))
      ),
      patience
    )
    def after(ts: Long) =
      Await.result(s.multiGet(Seq(GetRequest(key, "T_FILT_STREAMING", Some(ts)))), patience).head.values.get.map(_.millis).sorted
    assert(after(0L) == Seq(100L, 200L, 300L, 400L, 500L))
    assert(after(250L) == Seq(300L, 400L, 500L))
    assert(after(500L) == Seq(500L))
    assert(after(501L) == Seq.empty)
  }

  test("tiled streaming: growing writes to the same bucket overwrite in place, not append") {
    val client = new RecordingClient
    val config = TemporalStoreConfig("unused:1", tileBucketMs = Some(60000L), tiledDatasets = Set("T_TILE_STREAMING"))
    val s = store(client, clock = () => 1000000L, config = config)
    val key = Array[Byte](7, 7)
    // Three "growing tile" re-emissions, all landing in the same 60s bucket starting at 120000.
    Await.result(
      s.multiPut(
        Seq(
          PutRequest(key, bytes("ir-v1"), "T_TILE_STREAMING", Some(121000L)),
          PutRequest(key, bytes("ir-v2"), "T_TILE_STREAMING", Some(145000L)),
          PutRequest(key, bytes("ir-v3-final"), "T_TILE_STREAMING", Some(179999L))
        )
      ),
      patience
    )
    client.commands.flatMap(_._2).foreach { c =>
      assert(c.getFeatureAppendWithPolicy.policy == FeatureWritePolicy.FEATURE_WRITE_POLICY_UPSERT)
    }
    val got = Await.result(s.multiGet(Seq(GetRequest(key, "T_TILE_STREAMING"))), patience).head.values.get
    assert(got.size == 1, s"exactly one point for the bucket, got $got")
    assert(got.head.millis == 120000L, "keyed on the floored bucket start, not the latest event ts")
    assert(new String(got.head.bytes, StandardCharsets.UTF_8) == "ir-v3-final", "the latest re-emission wins")
  }

  test("tiled streaming: two different buckets are two different points") {
    val client = new RecordingClient
    val config = TemporalStoreConfig("unused:1", tileBucketMs = Some(1000L), tiledDatasets = Set("T_TILE2_STREAMING"))
    val s = store(client, clock = () => 1000000L, config = config)
    val key = Array[Byte](8, 8)
    Await.result(
      s.multiPut(
        Seq(
          PutRequest(key, bytes("bucket0"), "T_TILE2_STREAMING", Some(500L)),
          PutRequest(key, bytes("bucket1"), "T_TILE2_STREAMING", Some(1500L))
        )
      ),
      patience
    )
    val got = Await.result(s.multiGet(Seq(GetRequest(key, "T_TILE2_STREAMING"))), patience).head.values.get.sortBy(_.millis)
    assert(got.map(_.millis) == Seq(0L, 1000L))
  }

  test("tiled streaming with no tile_bucket_ms is refused at construction, not on first write") {
    val e = intercept[IllegalArgumentException](
      TemporalStoreConfig("unused:1", tiledDatasets = Set("T_NOBUCKET_STREAMING"))
    )
    assert(e.getMessage.contains(TemporalStoreConfig.TileBucketMsKey))
    assert(e.getMessage.contains("T_NOBUCKET_STREAMING"))
    // Same refusal through the Chronon-facing entry point: constructing the Api itself throws.
    val e2 = intercept[IllegalArgumentException](
      new TemporalStoreApi(
        Map(
          "temporalstore.proxy.target" -> "127.0.0.1:1",
          TemporalStoreConfig.TiledDatasetsKey -> "T_NOBUCKET_STREAMING"
        )
      )
    )
    assert(e2.getMessage.contains(TemporalStoreConfig.TileBucketMsKey))
  }

  test("a tiled dataset name must itself be a streaming dataset") {
    val e = intercept[IllegalArgumentException](
      TemporalStoreConfig("unused:1", tileBucketMs = Some(1000L), tiledDatasets = Set("T_NOT_STREAMING_BATCH"))
    )
    assert(e.getMessage.contains("T_NOT_STREAMING_BATCH"))
  }

  test("tiled_datasets and tile_bucket_ms come from the Chronon userConf map") {
    val c = TemporalStoreConfig.fromProps(
      Map(
        "temporalstore.proxy.target" -> "p:1",
        TemporalStoreConfig.TileBucketMsKey -> "60000",
        TemporalStoreConfig.TiledDatasetsKey -> "A_STREAMING, B_STREAMING,,C_STREAMING"
      )
    )
    assert(c.tileBucketMs.contains(60000L))
    assert(c.tiledDatasets == Set("A_STREAMING", "B_STREAMING", "C_STREAMING"))
    val d = TemporalStoreConfig.fromProps(Map("temporalstore.proxy.target" -> "p:1"))
    assert(d.tileBucketMs.isEmpty && d.tiledDatasets.isEmpty)
  }

  test("the Api wires the KV store and a flag store that is never set") {
    val flags = new NoOpFlagStore
    assert(!flags.isSet("anything", new java.util.HashMap[String, String]()))
    val api = new TemporalStoreApi(Map("temporalstore.proxy.target" -> "127.0.0.1:1"))
    val kv = api.genKvStore
    assert(kv.isInstanceOf[TemporalStoreKVStore])
    assert(api.genKvStore eq kv)
    kv.asInstanceOf[TemporalStoreKVStore].close()
  }

  test("a write to a table that does not exist creates it once and retries; a read just finds nothing") {
    val client = new RecordingClient(existing = Some(Set.empty))
    val admin = new RecordingAdmin(client)
    val s = store(client, admin = Some(admin))
    val r = GetRequest(Array[Byte](1), "T_NEW_BATCH")
    val before = Await.result(s.multiGet(Seq(r)), patience).head.values
    assert(before.failed.get.isInstanceOf[NoSuchElementException])
    assert(admin.ensured.isEmpty, "a read must not create a table")
    assert(Await.result(s.multiPut(Seq(PutRequest(Array[Byte](1), bytes("v"), "T_NEW_BATCH", Some(3L)))), patience) == Seq(true))
    assert(admin.ensured.asScala.toSeq == Seq(TableRef("chronon", "T_NEW_BATCH")))
    assert(Await.result(s.multiGet(Seq(r)), patience).head.values.get.head.millis == 3L)
  }

  test("without an admin endpoint a write to a missing table is false, and create says what is missing") {
    val client = new RecordingClient(existing = Some(Set("T_HAVE_BATCH")))
    val s = store(client)
    assert(Await.result(s.multiPut(Seq(PutRequest(Array[Byte](1), bytes("v"), "T_NOPE_BATCH", Some(1L)))), patience) == Seq(false))
    s.create("T_HAVE_BATCH") // exists: fine
    val e = intercept[IllegalStateException](s.create("T_NOPE_BATCH"))
    assert(e.getMessage.contains("temporalstore.meta.admin.url"))
  }

  test("create asks the admin to ensure the table, for any dataset kind including streaming") {
    val client = new RecordingClient()
    val admin = new RecordingAdmin(client)
    val s = store(client, admin = Some(admin))
    s.create("T_MADE_BATCH")
    s.create("T_MADE_BATCH")
    s.create("T_MADE_STREAMING")
    assert(admin.ensured.asScala.toSeq == Seq(TableRef("chronon", "T_MADE_BATCH"), TableRef("chronon", "T_MADE_BATCH"), TableRef("chronon", "T_MADE_STREAMING")))
  }

  test("the admin request body and the metaserver's answers") {
    val body = HttpTableAdmin.createBody(TableRef("chronon", "T_GB_BATCH"), 1L, 4L, 3L)
    assert(
      body == """{"namespace":"chronon","table_name":"T_GB_BATCH","first_shard_id":1,"shard_count":4,"replica_count":3}"""
    )
    assert(HttpTableAdmin.createBody(TableRef("a\"b", "t"), 1, 1, 1).contains("\"a\\\"b\""))
    val t = TableRef("chronon", "T")
    HttpTableAdmin.interpret(t, 200, """{"status":{"ok":true,"code":"ok","message":""}}""")
    HttpTableAdmin.interpret(t, 200, """{"status":{"ok":false,"code":"already_exists","message":"table already exists"}}""")
    val e = intercept[TemporalStoreException](
      HttpTableAdmin.interpret(t, 401, """{"status":{"ok":false,"code":"unauthorized","message":"missing or invalid admin token"}}""")
    )
    assert(e.getMessage.contains("unauthorized") && e.getMessage.contains("401"))
    intercept[TemporalStoreException](HttpTableAdmin.interpret(t, 500, "not json"))
  }

  test("settings come from the Chronon userConf map") {
    val c = TemporalStoreConfig.fromProps(
      Map(
        "temporalstore.proxy.target" -> "p:1",
        "temporalstore.meta.admin.url" -> "http://m:2",
        "temporalstore.meta.admin.token" -> "tok",
        "temporalstore.table.first.shard.id" -> "7",
        "temporalstore.table.shard.count" -> "4",
        "temporalstore.table.replica.count" -> "3"
      )
    )
    assert(c.metaAdminUrl.contains("http://m:2") && c.metaAdminToken.contains("tok"))
    assert(c.firstShardId == 7L && c.shardCount == 4L && c.replicaCount == 3L)
    val d = TemporalStoreConfig.fromProps(Map("temporalstore.proxy.target" -> "p:1"))
    assert(d.metaAdminUrl.isEmpty && d.firstShardId == 1L && d.shardCount == 1L && d.replicaCount == 1L)
  }

  test("the same Chronon key in two datasets, or two namespaces, is two different server keys") {
    val client = new RecordingClient
    val a = store(client)
    val b = new TemporalStoreKVStore(TemporalStoreConfig("unused:1", namespace = "other"), client, None, () => 1L)
    Seq(
      (a, "T_A_BATCH"),
      (a, "T_B_BATCH"),
      (b, "T_A_BATCH")
    ).foreach { case (s, d) => Await.result(s.multiPut(Seq(PutRequest(Array[Byte](7), bytes("v"), d, Some(1L)))), patience) }
    val keys = client.commands.flatMap(_._2).map(_.getHashMultiSetIfTimestampOlder.key)
    assert(keys == Seq("chronon:T_A_BATCH:h:07", "chronon:T_B_BATCH:h:07", "other:T_A_BATCH:h:07"))
  }
}
