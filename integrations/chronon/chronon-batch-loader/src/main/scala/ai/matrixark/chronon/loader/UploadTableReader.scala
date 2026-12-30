// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.matrixark.chronon.loader

import scala.collection.mutable.ArrayBuffer

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.parquet.example.data.Group
import org.apache.parquet.hadoop.example.GroupReadSupport
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.hadoop.{ParquetFileReader, ParquetReader}
import org.apache.parquet.hadoop.api.ReadSupport
import org.apache.parquet.schema.{MessageType, PrimitiveType, Type}

/** One row of a Chronon upload table: the key and value bytes (`key_bytes`, `value_bytes`). The
  * table also holds `key_json` and `value_json`, debug samples the loader does not read.
  */
final case class UploadRow(key: Array[Byte], value: Array[Byte])

/** What a read covered. `rowsMatched` is the rows of the requested partition handed to the caller. */
final case class ReadStats(files: Int, rowsScanned: Long, rowsMatched: Long)

trait UploadTableReader {

  /** Call `f` for every row of partition `ds` of the upload table at `location`. */
  def forEachRow(location: String, ds: String)(f: UploadRow => Unit): ReadStats
}

/** Reads a Chronon upload table straight from its Parquet files, with no Spark and no metastore.
  *
  * Chronon writes `<group_by>_upload` as a plain Parquet table (`TableUtils.insertUnPartitioned`,
  * file format PARQUET) with the columns `key_bytes: binary`, `value_bytes: binary`,
  * `key_json: string`, `value_json: string` and `ds: string`. `location` is the directory holding
  * the table's files (its warehouse location), or one Parquet file. Two layouts are understood:
  *
  *   - `ds` is a column in the file (what Chronon writes today): rows whose `ds` equals the
  *     requested partition are used, the others are skipped, so one directory may hold several.
  *   - `ds` is only a directory (`.../ds=2024-03-01/part-0.parquet`, a Hive-partitioned layout):
  *     the files under the requested partition's directory are used whole.
  *
  * A file with neither, or a file under a different `ds=` directory, contributes nothing; so a
  * partition with no rows at all is reported by the caller, not silently loaded as empty.
  */
final class ParquetUploadReader(conf: Configuration = new Configuration()) extends UploadTableReader {
  import ParquetUploadReader._

  override def forEachRow(location: String, ds: String)(f: UploadRow => Unit): ReadStats = {
    val root = new Path(location)
    val fs = root.getFileSystem(conf)
    require(fs.exists(root), s"upload table location does not exist: $location")
    val files = listDataFiles(fs, root)
    var scanned = 0L
    var matched = 0L
    files.foreach { status =>
      val path = status.getPath
      val pathDs = DsDirectory.findAllIn(path.toUri.getPath).matchData.map(_.group(1)).toList.lastOption
      // A file under another partition's directory can be skipped without opening it, when it does
      // not carry a ds column of its own. A file that does is decided row by row below.
      val schema = readSchema(path)
      val hasDs = schema.containsField(DsColumn)
      if (hasDs || pathDs.contains(ds)) {
        val projected = project(schema, path, withDs = hasDs)
        val readConf = new Configuration(conf)
        readConf.set(ReadSupport.PARQUET_READ_SCHEMA, projected.toString)
        val reader = ParquetReader.builder(new GroupReadSupport(), path).withConf(readConf).build()
        try {
          var group = reader.read()
          while (group != null) {
            scanned += 1
            val rowDs = if (hasDs) Some(dsOf(group, path)) else pathDs
            if (rowDs.contains(ds)) {
              matched += 1
              f(UploadRow(bytesOf(group, KeyColumn, path), bytesOf(group, ValueColumn, path)))
            }
            group = reader.read()
          }
        } finally reader.close()
      }
    }
    ReadStats(files.size, scanned, matched)
  }

  private def listDataFiles(fs: org.apache.hadoop.fs.FileSystem, root: Path): Seq[FileStatus] = {
    val out = ArrayBuffer.empty[FileStatus]
    val it = fs.listFiles(root, true)
    while (it.hasNext) {
      val status = it.next()
      val name = status.getPath.getName
      // Spark and Hive leave markers and checksum files beside the data: `_SUCCESS`, `.part-0.crc`.
      if (status.isFile && !name.startsWith("_") && !name.startsWith(".")) out += status
    }
    out.sortBy(_.getPath.toString).toList
  }

  private def readSchema(path: Path): MessageType = {
    val reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, conf))
    try reader.getFooter.getFileMetaData.getSchema
    finally reader.close()
  }

  private def project(schema: MessageType, path: Path, withDs: Boolean): MessageType = {
    def column(name: String): Type = {
      require(schema.containsField(name), s"$path has no column '$name' (a Chronon upload table has key_bytes and value_bytes)")
      val field = schema.getFields.get(schema.getFieldIndex(name))
      require(
        field.isPrimitive && field.asPrimitiveType.getPrimitiveTypeName == PrimitiveType.PrimitiveTypeName.BINARY,
        s"$path: column '$name' must be a binary column, found $field"
      )
      field
    }
    val fields = Seq(column(KeyColumn), column(ValueColumn)) ++ (if (withDs) Seq(column(DsColumn)) else Nil)
    new MessageType(schema.getName, fields: _*)
  }

  private def bytesOf(group: Group, column: String, path: Path): Array[Byte] = {
    if (group.getFieldRepetitionCount(column) == 0) throw new IllegalStateException(s"$path: a row has a null $column")
    group.getBinary(column, 0).getBytes
  }

  private def dsOf(group: Group, path: Path): String = {
    if (group.getFieldRepetitionCount(DsColumn) == 0) throw new IllegalStateException(s"$path: a row has a null ds")
    group.getBinary(DsColumn, 0).toStringUsingUTF8
  }
}

object ParquetUploadReader {
  val KeyColumn = "key_bytes"
  val ValueColumn = "value_bytes"
  val DsColumn = "ds"
  private val DsDirectory = """/ds=([^/]+)""".r
}
