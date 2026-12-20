// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.matrixark.chronon.loader

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.Future

import com.google.protobuf.ByteString
import org.apache.hadoop.fs.Path
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.ParquetFileWriter
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.MessageTypeParser
import temporalstore.v1.{Command, CommandResponse, Status}

/** Writes synthetic upload tables: Parquet files with the column layout `GroupByUpload` produces. */
object TestParquet {

  /** The layout Chronon writes: the debug sample columns, and `ds` as a column. */
  val WithDs = MessageTypeParser.parseMessageType(
    """message spark_schema {
      |  optional binary key_bytes;
      |  optional binary value_bytes;
      |  optional binary key_json (UTF8);
      |  optional binary value_json (UTF8);
      |  optional binary ds (UTF8);
      |}""".stripMargin
  )

  /** A Hive-partitioned layout: `ds` lives in the directory name, not in the file. */
  val WithoutDs = MessageTypeParser.parseMessageType(
    """message spark_schema {
      |  optional binary key_bytes;
      |  optional binary value_bytes;
      |  optional binary key_json (UTF8);
      |  optional binary value_json (UTF8);
      |}""".stripMargin
  )

  def tempDir(prefix: String): File = Files.createTempDirectory(prefix).toFile

  def delete(f: File): Unit = {
    Option(f.listFiles()).foreach(_.foreach(delete))
    f.delete()
    ()
  }

  /** Write `rows` (key, value, ds) to `file`; `ds` is a column when `withDs`, else it is dropped. */
  def write(file: File, rows: Seq[(Array[Byte], Array[Byte], String)], withDs: Boolean = true): Unit = {
    file.getParentFile.mkdirs()
    val schema = if (withDs) WithDs else WithoutDs
    val factory = new SimpleGroupFactory(schema)
    val writer = ExampleParquetWriter
      .builder(new Path(file.getAbsolutePath))
      .withType(schema)
      .withCompressionCodec(CompressionCodecName.SNAPPY) // what Spark writes by default
      .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
      .build()
    try rows.foreach { case (k, v, ds) =>
      val g = factory.newGroup()
      g.append("key_bytes", Binary.fromConstantByteArray(k))
      g.append("value_bytes", Binary.fromConstantByteArray(v))
      g.append("key_json", new String(k, StandardCharsets.ISO_8859_1).filter(c => c >= ' ' && c < 127))
      g.append("value_json", "debug")
      if (withDs) g.append("ds", ds)
      writer.write(g)
    } finally writer.close()
  }

  def key(i: Int): Array[Byte] = Array[Byte](0x02, (i >> 8).toByte, (i & 0xff).toByte, 0xff.toByte, 0x00)

  def value(tag: String, i: Int): Array[Byte] = s"$tag-$i".getBytes(StandardCharsets.UTF_8) ++ Array[Byte](0x00, 0x80.toByte)

  val ServingInfoKey: Array[Byte] = Layout.ServingInfoKey.getBytes(StandardCharsets.UTF_8)

  def servingInfo(ds: String): Array[Byte] = s"""{"batchEndDate":"after-$ds"}""".getBytes(StandardCharsets.UTF_8)

  /** An upload partition as Chronon writes it: `n` data rows and the serving-info row. */
  def partition(ds: String, tag: String, n: Int, from: Int = 0): Seq[(Array[Byte], Array[Byte], String)] =
    (from until from + n).map(i => (key(i), value(tag, i), ds)) :+ ((ServingInfoKey, servingInfo(ds), ds))
}

/** A stand-in for the proxy that applies the same rule the server does: a write is kept only if its
  * `_ts` is strictly newer than the stored one. Optionally fails calls, to exercise retries.
  */
class FakeNode(failFirstCalls: Int = 0, alwaysFail: Boolean = false, existing: Boolean = true) extends LoaderClient {
  val rows = new ConcurrentHashMap[String, (Array[Byte], Long)]()
  val batches = new java.util.concurrent.ConcurrentLinkedQueue[Seq[Command]]()
  val calls = new AtomicInteger(0)
  /** The order rows were applied in, by key. */
  val applied = new java.util.concurrent.ConcurrentLinkedQueue[String]()

  private val ok = Some(Status(ok = true, code = "ok"))

  override def execute(table: TableRef, commands: Seq[Command]): Future[Seq[CommandResponse]] = {
    val n = calls.incrementAndGet()
    batches.add(commands)
    if (!existing) return Future.failed(new TableNotFoundException(s"table not found: ${table.table}"))
    if (alwaysFail || n <= failFirstCalls) return Future.failed(new LoaderException("injected failure"))
    Future.successful(commands.map { c =>
      val w = c.getHashMultiSetIfTimestampOlder
      val ts = w.timestampSeconds * 1000L + w.timestampNanos / 1000000L
      rows.synchronized {
        val current = Option(rows.get(w.key))
        if (current.forall(_._2 < ts)) rows.put(w.key, (w.entries.head.value.toByteArray, ts))
        applied.add(w.key)
      }
      CommandResponse(status = ok)
    })
  }
  override def close(): Unit = ()
}

/** A reader that returns canned rows, so loader logic is testable without Parquet. */
class CannedReader(rows: Seq[(Array[Byte], Array[Byte])], stats: Option[ReadStats] = None) extends UploadTableReader {
  override def forEachRow(location: String, ds: String)(f: UploadRow => Unit): ReadStats = {
    rows.foreach { case (k, v) => f(UploadRow(k, v)) }
    stats.getOrElse(ReadStats(1, rows.size.toLong, rows.size.toLong))
  }
}

object TestBytes {
  def utf8(bytes: Array[Byte]): String = new String(bytes, StandardCharsets.UTF_8)
  def bs(b: Array[Byte]): ByteString = ByteString.copyFrom(b)
}
