// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore

import java.io.{ByteArrayOutputStream, InputStream}
import java.net.{HttpURLConnection, URL}
import java.nio.charset.StandardCharsets

/** Creates tables. `ProxyService` can read and write a table but has no call that creates one, so
  * creation is a separate, administrative step; this is the seam for it.
  */
trait TableAdmin {

  /** Create `table` if it does not exist. Returns normally if it already did. */
  def ensureTable(table: TableRef): Unit
}

/** Creates tables through the metaserver's admin HTTP endpoint (`POST /tables`).
  *
  * The metaserver answers a table that already exists with the code `already_exists`, which is
  * what makes this idempotent. A namespace is created implicitly with its first table. If the
  * metaserver was started with `TS_META_ADMIN_TOKEN`, pass the same value as `token`.
  */
final class HttpTableAdmin(config: TemporalStoreConfig, baseUrl: String, token: Option[String]) extends TableAdmin {

  override def ensureTable(table: TableRef): Unit = {
    val body = HttpTableAdmin.createBody(table, config.firstShardId, config.shardCount, config.replicaCount)
    val conn = new URL(baseUrl.stripSuffix("/") + "/tables").openConnection().asInstanceOf[HttpURLConnection]
    try {
      conn.setRequestMethod("POST")
      conn.setConnectTimeout(config.timeoutMillis.toInt)
      conn.setReadTimeout(config.timeoutMillis.toInt)
      conn.setDoOutput(true)
      conn.setRequestProperty("Content-Type", "application/json")
      token.foreach(t => conn.setRequestProperty("Authorization", s"Bearer $t"))
      val out = conn.getOutputStream
      try out.write(body.getBytes(StandardCharsets.UTF_8))
      finally out.close()
      val code = conn.getResponseCode
      val stream = if (code >= 400) conn.getErrorStream else conn.getInputStream
      val text = if (stream == null) "" else HttpTableAdmin.readAll(stream)
      HttpTableAdmin.interpret(table, code, text)
    } finally conn.disconnect()
  }
}

object HttpTableAdmin {

  def createBody(table: TableRef, firstShardId: Long, shardCount: Long, replicaCount: Long): String =
    s"""{"namespace":${quote(table.namespace)},"table_name":${quote(table.table)},""" +
      s""""first_shard_id":$firstShardId,"shard_count":$shardCount,"replica_count":$replicaCount}"""

  private def quote(s: String): String = {
    val sb = new StringBuilder("\"")
    s.foreach {
      case '"'          => sb.append("\\\"")
      case '\\'         => sb.append("\\\\")
      case c if c < ' ' => sb.append(f"\\u${c.toInt}%04x")
      case c            => sb.append(c)
    }
    sb.append('"').toString
  }

  private val OkPattern = """"ok"\s*:\s*(true|false)""".r
  private val CodePattern = """"code"\s*:\s*"([^"]*)"""".r
  private val MessagePattern = """"message"\s*:\s*"([^"]*)"""".r

  /** Success is `ok: true` or the code `already_exists`; anything else is an error. */
  def interpret(table: TableRef, httpCode: Int, body: String): Unit = {
    val ok = OkPattern.findFirstMatchIn(body).exists(_.group(1) == "true")
    val code = CodePattern.findFirstMatchIn(body).map(_.group(1)).getOrElse("")
    val message = MessagePattern.findFirstMatchIn(body).map(_.group(1)).getOrElse("")
    if (!(ok || code == "already_exists"))
      throw new TemporalStoreException(
        s"creating table ${table.namespace}/${table.table} failed (HTTP $httpCode): " +
          (if (code.nonEmpty) s"$code: $message" else body.take(300))
      )
  }

  private def readAll(in: InputStream): String = {
    val out = new ByteArrayOutputStream()
    val buf = new Array[Byte](4096)
    try {
      var n = in.read(buf)
      while (n >= 0) { out.write(buf, 0, n); n = in.read(buf) }
    } finally in.close()
    new String(out.toByteArray, StandardCharsets.UTF_8)
  }
}
