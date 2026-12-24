// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.matrixark.chronon.loader

import java.io.{ByteArrayOutputStream, File, PrintStream}
import java.time.{LocalDate, ZoneOffset}

import scala.collection.JavaConverters._

import ai.chronon.api.PartitionSpec
import org.scalatest.funsuite.AnyFunSuite

/** Everything about the loader that needs no node: the batch end timestamp, the Parquet read, the
  * row layout, batching, retries and ordering, and the command line. Runs on every `sbt test`.
  */
class LoaderOfflineTest extends AnyFunSuite {
  import TestBytes._
  import TestParquet._

  private val ChrononSpec = PartitionSpec("yyyy-MM-dd", 24L * 60 * 60 * 1000)

  // ---- batchEndTsMillis -------------------------------------------------------------------------

  test("batchEndTsMillis is the start of the day AFTER ds, in UTC, for hand-checked dates") {
    val time = PartitionTime.daily()
    val expected = Seq(
      "1970-01-01" -> 86400000L, // the epoch day ends at 24h
      "2023-01-01" -> 1672617600000L, // 2023-01-02T00:00:00Z
      "2023-12-31" -> 1704067200000L, // across a year boundary: 2024-01-01T00:00:00Z
      "2024-02-28" -> 1709164800000L, // 2024-02-29T00:00:00Z, a leap day
      "2024-02-29" -> 1709251200000L, // 2024-03-01T00:00:00Z
      "2024-03-10" -> 1710115200000L, // a US daylight-saving change day: still exactly 24h
      "2026-12-19" -> 1797724800000L // 2026-12-20T00:00:00Z
    )
    expected.foreach { case (ds, millis) => assert(time.batchEndTsMillis(ds) == millis, s"ds=$ds") }
  }

  test("batchEndTsMillis equals Chronon's own formula: epochMillis(after(ds)), and ds + one span") {
    val time = PartitionTime.daily()
    val days = Seq("2019-06-30", "2020-02-29", "2021-12-31", "2024-03-01", "2025-07-04", "2026-01-01")
    days.foreach { ds =>
      // GroupByUpload: batchEndDate = partitionSpec.after(endDs);
      // GroupByServingInfoParsed: batchEndTsMillis = partitionSpec.epochMillis(batchEndDate).
      val chronon = ChrononSpec.epochMillis(ChrononSpec.after(ds))
      assert(time.batchEndTsMillis(ds) == chronon, s"ds=$ds")
      assert(time.batchEndDate(ds) == ChrononSpec.after(ds))
      assert(chronon == ChrononSpec.epochMillis(ds) + ChrononSpec.spanMillis)
      // And with the calendar, independent of Chronon's class.
      val viaJavaTime = LocalDate.parse(ds).plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant.toEpochMilli
      assert(time.batchEndTsMillis(ds) == viaJavaTime, s"ds=$ds")
    }
  }

  test("another partition format works, and the result does not depend on the JVM's time zone") {
    val compact = PartitionTime.daily("yyyyMMdd")
    assert(compact.batchEndTsMillis("20240229") == 1709251200000L)
    val before = java.util.TimeZone.getDefault
    try {
      Seq("Pacific/Kiritimati", "America/Los_Angeles", "UTC").foreach { zone =>
        java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone(zone))
        assert(PartitionTime.daily().batchEndTsMillis("2024-03-10") == 1710115200000L, zone)
      }
    } finally java.util.TimeZone.setDefault(before)
  }

  test("a ds that is not exactly one partition value is refused, not silently rolled over") {
    val time = PartitionTime.daily()
    Seq("2024-13-01", "2024-02-30", "2024-3-1", "2024-03-01x", "03/01/2024", "", "garbage").foreach { bad =>
      intercept[IllegalArgumentException](time.batchEndTsMillis(bad))
    }
  }

  // ---- row layout -------------------------------------------------------------------------------

  test("row layout is the one the KVStore adapter reads: prefix, hex key, v and _ts, conditional write") {
    val table = TableRef("chronon", "T_GB_BATCH")
    assert(Layout.batchKey(table, Array[Byte](1, 2, 3)) == "chronon:T_GB_BATCH:h:010203")
    // The serving-info row is a batch row like any other: the adapter reads it back under hex.
    assert(Layout.batchKey(table, ServingInfoKey) == "chronon:T_GB_BATCH:h:" + Layout.hex(ServingInfoKey))
    val w = Layout.writeCommand(table, Array[Byte](1, 2, 3), utf8Bytes("val"), 1700000000123L).getHashMultiSetIfTimestampOlder
    assert(w.key == "chronon:T_GB_BATCH:h:010203")
    assert(w.timestampField == "_ts")
    assert(w.timestampSeconds == 1700000000L && w.timestampNanos == 123000000)
    assert(w.entries.map(_.field) == Seq("v", "_ts"))
    assert(w.entries(0).value.toByteArray.sameElements(utf8Bytes("val")))
    assert(Layout.millisOf(w.entries(1).value.toByteArray) == 1700000000123L)
    assert(w.ttlMs.isEmpty)
  }

  private def utf8Bytes(s: String) = s.getBytes("UTF-8")

  // ---- Parquet read -----------------------------------------------------------------------------

  test("the Parquet reader returns key and value bytes exactly, for the requested ds only") {
    val dir = tempDir("loader-read-")
    try {
      // Two files, as Spark would write them, with a row of another ds mixed in.
      write(new File(dir, "part-00000.snappy.parquet"), partition("2024-03-01", "a", 5) :+ ((key(99), value("other", 99), "2024-02-29")))
      write(new File(dir, "part-00001.snappy.parquet"), partition("2024-03-01", "b", 5, from = 5).init)
      new File(dir, "_SUCCESS").createNewFile()
      val got = scala.collection.mutable.ArrayBuffer.empty[UploadRow]
      val stats = new ParquetUploadReader().forEachRow(dir.getAbsolutePath, "2024-03-01")(got += _)
      assert(stats.files == 2, s"markers and checksum files are not data: $stats")
      assert(stats.rowsScanned == 12 && stats.rowsMatched == 5 + 1 + 5)
      assert(got.size == 11)
      assert(got.exists(r => r.key.sameElements(key(3)) && r.value.sameElements(value("a", 3))))
      assert(got.exists(r => r.key.sameElements(key(7)) && r.value.sameElements(value("b", 7))))
      assert(got.exists(r => r.key.sameElements(ServingInfoKey) && r.value.sameElements(servingInfo("2024-03-01"))))
      assert(!got.exists(r => r.key.sameElements(key(99))), "a row of another ds must not be read")
    } finally delete(dir)
  }

  test("a Hive-partitioned layout (ds only in the directory name) is read by directory") {
    val dir = tempDir("loader-hive-")
    try {
      write(new File(dir, "ds=2024-03-01/part-0.parquet"), partition("2024-03-01", "a", 3), withDs = false)
      write(new File(dir, "ds=2024-02-29/part-0.parquet"), partition("2024-02-29", "old", 3), withDs = false)
      val got = scala.collection.mutable.ArrayBuffer.empty[UploadRow]
      val stats = new ParquetUploadReader().forEachRow(dir.getAbsolutePath, "2024-03-01")(got += _)
      assert(stats.rowsMatched == 4 && got.size == 4)
      assert(got.forall(r => !utf8(r.value).startsWith("old")))
      val none = new ParquetUploadReader().forEachRow(dir.getAbsolutePath, "2030-01-01")(_ => ())
      assert(none.rowsMatched == 0)
    } finally delete(dir)
  }

  test("a table without key_bytes and value_bytes is refused with a message that names the column") {
    val dir = tempDir("loader-bad-")
    try {
      val schema = org.apache.parquet.schema.MessageTypeParser.parseMessageType("message m { optional binary ds (UTF8); optional int64 n; }")
      val factory = new org.apache.parquet.example.data.simple.SimpleGroupFactory(schema)
      val w = org.apache.parquet.hadoop.example.ExampleParquetWriter
        .builder(new org.apache.hadoop.fs.Path(new File(dir, "x.parquet").getAbsolutePath))
        .withType(schema)
        .build()
      try w.write(factory.newGroup().append("ds", "2024-03-01").append("n", 1L))
      finally w.close()
      val e = intercept[IllegalArgumentException](new ParquetUploadReader().forEachRow(dir.getAbsolutePath, "2024-03-01")(_ => ()))
      assert(e.getMessage.contains("key_bytes"))
    } finally delete(dir)
  }

  // ---- the loader -------------------------------------------------------------------------------

  private val Ts = PartitionTime.daily().batchEndTsMillis("2024-03-01")

  private def loader(node: LoaderClient, rows: Seq[(Array[Byte], Array[Byte])], settings: LoaderSettings = LoaderSettings(retryBackoffMillis = 1L), admin: Option[TableAdmin] = None) =
    new BatchLoader(node, admin, new CannedReader(rows), settings, PartitionTime.daily())

  private def data(n: Int, tag: String = "a") = (0 until n).map(i => (key(i), value(tag, i)))

  test("every row, the serving-info row included, is written with batchEndTsMillis") {
    val node = new FakeNode
    val rows = data(10) :+ ((ServingInfoKey, servingInfo("2024-03-01")))
    val report = loader(node, rows).load("ignored", "T_GB_BATCH", "2024-03-01")
    assert(report.batchEndTsMillis == Ts && report.rowsWritten == 11 && report.servingInfoWritten)
    assert(node.rows.size == 11)
    node.rows.values.asScala.foreach { case (_, ts) => assert(ts == Ts) }
    val serving = node.rows.get(Layout.batchKey(TableRef("chronon", "T_GB_BATCH"), ServingInfoKey))
    assert(serving._1.sameElements(servingInfo("2024-03-01")))
  }

  test("the serving-info row is written last, even when it is the first row of the table") {
    val node = new FakeNode
    val rows = ((ServingInfoKey, servingInfo("2024-03-01"))) +: data(40)
    loader(node, rows, LoaderSettings(maxBatchCommands = 7, parallelism = 3, retryBackoffMillis = 1L)).load("x", "T_GB_BATCH", "2024-03-01")
    val order = node.applied.asScala.toList
    assert(order.size == 41)
    assert(order.last == Layout.batchKey(TableRef("chronon", "T_GB_BATCH"), ServingInfoKey), "serving info must be last")
  }

  test("batches respect the command and byte limits, and no row is lost or doubled") {
    val node = new FakeNode
    val rows = data(100)
    loader(node, rows, LoaderSettings(maxBatchCommands = 8, parallelism = 4, retryBackoffMillis = 1L)).load("x", "T_GB_BATCH", "2024-03-01")
    val sizes = node.batches.asScala.map(_.size).toList
    assert(sizes.forall(_ <= 8) && sizes.sum == 100 && sizes.size == 13, sizes.toString)
    assert(node.rows.size == 100)

    val byBytes = new FakeNode
    val fat = (0 until 20).map(i => (key(i), Array.fill[Byte](1000)(1)))
    loader(byBytes, fat, LoaderSettings(maxBatchBytes = 3000, retryBackoffMillis = 1L)).load("x", "T_GB_BATCH", "2024-03-01")
    assert(byBytes.batches.asScala.forall(_.size <= 2) && byBytes.rows.size == 20)
  }

  test("running the same load twice is a no-op the second time") {
    val node = new FakeNode
    val rows = data(30) :+ ((ServingInfoKey, servingInfo("2024-03-01")))
    val l = loader(node, rows)
    l.load("x", "T_GB_BATCH", "2024-03-01")
    val snapshot = node.rows.asScala.map { case (k, (v, t)) => k -> ((v.toSeq, t)) }.toMap
    val again = l.load("x", "T_GB_BATCH", "2024-03-01")
    assert(again.rowsWritten == 31)
    assert(node.rows.asScala.map { case (k, (v, t)) => k -> ((v.toSeq, t)) }.toMap == snapshot)
  }

  test("an older partition does not overwrite a newer one; a newer one does") {
    val node = new FakeNode
    val table = TableRef("chronon", "T_GB_BATCH")
    loader(node, data(5, "new") :+ ((ServingInfoKey, servingInfo("2024-03-01")))).load("x", "T_GB_BATCH", "2024-03-01")
    loader(node, data(5, "old") :+ ((ServingInfoKey, servingInfo("2024-02-29")))).load("x", "T_GB_BATCH", "2024-02-29")
    (0 until 5).foreach { i => assert(utf8(node.rows.get(Layout.batchKey(table, key(i)))._1).startsWith("new")) }
    assert(node.rows.get(Layout.batchKey(table, ServingInfoKey))._1.sameElements(servingInfo("2024-03-01")))
    loader(node, data(5, "newer") :+ ((ServingInfoKey, servingInfo("2024-03-02")))).load("x", "T_GB_BATCH", "2024-03-02")
    (0 until 5).foreach { i =>
      val (v, ts) = node.rows.get(Layout.batchKey(table, key(i)))
      assert(utf8(v).startsWith("newer") && ts == PartitionTime.daily().batchEndTsMillis("2024-03-02"))
    }
  }

  test("a batch that fails once is retried and the load completes") {
    val node = new FakeNode(failFirstCalls = 2)
    val report = loader(node, data(20) :+ ((ServingInfoKey, servingInfo("2024-03-01")))).load("x", "T_GB_BATCH", "2024-03-01")
    assert(node.rows.size == 21 && report.retriedBatches >= 1)
  }

  test("a batch that keeps failing fails the load, and the serving-info row is NOT written") {
    val node = new FakeNode(alwaysFail = true)
    val e = intercept[LoadFailedException](
      loader(node, data(20) :+ ((ServingInfoKey, servingInfo("2024-03-01"))), LoaderSettings(retries = 1, retryBackoffMillis = 1L)).load("x", "T_GB_BATCH", "2024-03-01")
    )
    assert(e.getMessage.contains("not accepted") || e.getMessage.contains("failed"))
    assert(node.rows.isEmpty)
  }

  test("data rows failing in one batch leave the serving-info row unwritten, the rest of the data in place") {
    // Fail every call from the 3rd on: early batches land, a later one cannot, serving info must not.
    val flaky = new FakeNode {
      override def execute(table: TableRef, commands: Seq[temporalstore.v1.Command]) =
        if (calls.get >= 2) { calls.incrementAndGet(); scala.concurrent.Future.failed(new LoaderException("down")) }
        else super.execute(table, commands)
    }
    intercept[LoadFailedException](
      loader(flaky, data(50) :+ ((ServingInfoKey, servingInfo("2024-03-01"))),
        LoaderSettings(maxBatchCommands = 5, parallelism = 1, retries = 0, retryBackoffMillis = 1L)).load("x", "T_GB_BATCH", "2024-03-01")
    )
    assert(!flaky.rows.containsKey(Layout.batchKey(TableRef("chronon", "T_GB_BATCH"), ServingInfoKey)))
  }

  test("a missing table with no admin endpoint says how to fix it; with one, it is created first") {
    val e = intercept[LoadFailedException](loader(new FakeNode(existing = false), data(2), LoaderSettings(retries = 0)).load("x", "T_GB_BATCH", "2024-03-01"))
    assert(e.getMessage.contains("--meta-admin-url"))
    val ensured = new java.util.concurrent.ConcurrentLinkedQueue[TableRef]()
    val admin = new TableAdmin { override def ensureTable(t: TableRef): Unit = { ensured.add(t); () } }
    loader(new FakeNode, data(2), admin = Some(admin)).load("x", "T_GB_BATCH", "2024-03-01")
    assert(ensured.asScala.toList == List(TableRef("chronon", "T_GB_BATCH")))
  }

  test("streaming and metadata datasets, a bad ds and an empty partition are refused before anything is written") {
    val node = new FakeNode
    intercept[IllegalArgumentException](loader(node, data(2)).load("x", "T_GB_STREAMING", "2024-03-01"))
    intercept[IllegalArgumentException](loader(node, data(2)).load("x", "CHRONON_METADATA", "2024-03-01"))
    intercept[IllegalArgumentException](loader(node, data(2)).load("x", "a/b", "2024-03-01"))
    intercept[IllegalArgumentException](loader(node, data(2)).load("x", "T_GB_BATCH", "2024-13-01"))
    assert(node.calls.get == 0)
    val empty = new BatchLoader(node, None, new CannedReader(Nil, Some(ReadStats(3, 40, 0))), LoaderSettings(), PartitionTime.daily())
    val e = intercept[LoadFailedException](empty.load("/some/dir", "T_GB_BATCH", "2024-03-01"))
    assert(e.getMessage.contains("no rows for ds=2024-03-01") && node.calls.get == 0)
  }

  test("an upload table with no serving-info row loads its data and says so") {
    val node = new FakeNode
    val report = loader(node, data(3)).load("x", "T_GB_BATCH", "2024-03-01")
    assert(!report.servingInfoWritten && report.rowsWritten == 3)
  }

  test("a table with two serving-info rows is refused") {
    val node = new FakeNode
    intercept[LoadFailedException](
      loader(node, data(2) ++ Seq((ServingInfoKey, servingInfo("a")), (ServingInfoKey, servingInfo("b")))).load("x", "T_GB_BATCH", "2024-03-01")
    )
  }

  // ---- command line -----------------------------------------------------------------------------

  private def capture(args: Seq[String], env: Map[String, String] = Map.empty): (Int, String, String) = {
    val o = new ByteArrayOutputStream()
    val e = new ByteArrayOutputStream()
    val code = BatchLoaderMain.run(args, new PrintStream(o), new PrintStream(e), env)
    (code, o.toString, e.toString)
  }

  test("the command line parses every option, takes the token from the environment, and rejects mistakes") {
    val full = BatchLoaderMain
      .parse(
        Seq("--location", "/w/t", "--dataset", "T_GB_BATCH", "--ds", "2024-03-01", "--proxy", "h:1", "--namespace", "team",
          "--meta-admin-url", "http://m:2", "--partition-format", "yyyyMMdd", "--batch-commands", "10", "--parallelism", "2", "--retries", "0"),
        Map("TEMPORALSTORE_META_ADMIN_TOKEN" -> "secret")
      )
      .right.get
    assert(full.location == "/w/t" && full.namespace == "team" && full.metaAdminUrl.contains("http://m:2"))
    assert(full.metaAdminToken.contains("secret") && full.batchCommands == 10 && full.retries == 0 && full.partitionFormat == "yyyyMMdd")
    val defaults = BatchLoaderMain.parse(Seq("--location", "l", "--dataset", "d", "--ds", "s", "--proxy", "p"), Map.empty).right.get
    assert(defaults.namespace == "chronon" && defaults.timeoutMillis == 10000L && defaults.batchCommands == 256 && defaults.metaAdminToken.isEmpty)

    val (code, _, err) = capture(Seq("--location", "l"))
    assert(code == 2 && err.contains("--dataset is required") && err.contains("usage:"))
    assert(capture(Seq("--bogus", "1"))._1 == 2)
    assert(capture(Seq("--location"))._1 == 2)
    assert(capture(Seq("--location", "l", "--dataset", "d", "--ds", "s", "--proxy", "p", "--parallelism", "0"))._3.contains("positive"))
    // A bad ds is caught as a usage error before a connection is made to anything.
    val bad = capture(Seq("--location", "/nonexistent", "--dataset", "T_GB_BATCH", "--ds", "2024-13-01", "--proxy", "127.0.0.1:1"))
    assert(bad._1 == 2 && bad._3.contains("2024-13-01"))
  }

  test("a load that cannot reach the proxy exits 1 and says running it again is safe") {
    val dir = tempDir("loader-cli-")
    try {
      write(new File(dir, "part-0.parquet"), partition("2024-03-01", "a", 3))
      val (code, _, err) = capture(
        Seq("--location", dir.getAbsolutePath, "--dataset", "T_GB_BATCH", "--ds", "2024-03-01", "--proxy", "127.0.0.1:1",
          "--timeout-ms", "500", "--retries", "0")
      )
      assert(code == 1, err)
      assert(err.contains("running the same command again is safe"))
    } finally delete(dir)
  }
}
