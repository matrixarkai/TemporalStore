// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore

import java.nio.charset.StandardCharsets

import com.google.protobuf.timestamp.Timestamp

/** How Chronon bytes become TemporalStore keys, fields and timestamps.
  *
  * Chronon keys are opaque bytes: binary Avro for feature data, literal ASCII for the few metadata
  * rows (for example `group_by_serving_info/<team>.<name>`). TemporalStore keys are strings, so:
  *
  *   - a key in the metadata dataset that is printable ASCII is kept readable: `"s:" + literal`
  *   - every other key is `"h:" + lowercase hex`
  *
  * The mapping is a pure function of `(dataset, keyBytes)`, and it is injective: the two prefixes
  * are disjoint and each branch is injective on its own, so no two distinct keys share a string.
  */
object KeyEncoding {
  val LiteralPrefix = "s:"
  val HexPrefix = "h:"

  /** Hash field holding the value bytes. */
  val ValueField = "v"

  /** Hash field holding the version timestamp, as a protobuf `Timestamp`. The same field is named
    * as the conditional write's `timestamp_field`, which is what makes the newest version win.
    */
  val TimestampField = "_ts"

  /** Both fields, in the order every read asks for them. */
  val ReadFields: Seq[String] = Seq(ValueField, TimestampField)

  private val HexDigits = "0123456789abcdef".toCharArray

  def isPrintableAscii(bytes: Array[Byte]): Boolean = {
    var i = 0
    while (i < bytes.length) {
      val b = bytes(i)
      if (b < 0x20 || b > 0x7e) return false
      i += 1
    }
    true
  }

  def hex(bytes: Array[Byte]): String = {
    val out = new Array[Char](bytes.length * 2)
    var i = 0
    while (i < bytes.length) {
      val v = bytes(i) & 0xff
      out(2 * i) = HexDigits(v >>> 4)
      out(2 * i + 1) = HexDigits(v & 0x0f)
      i += 1
    }
    new String(out)
  }

  /** The TemporalStore key for a Chronon key. `literalAllowed` is true only for the metadata
    * dataset, so a feature key that happens to be printable still goes through the hex branch.
    */
  def encodeKey(keyBytes: Array[Byte], literalAllowed: Boolean): String =
    if (literalAllowed && keyBytes.nonEmpty && isPrintableAscii(keyBytes))
      LiteralPrefix + new String(keyBytes, StandardCharsets.US_ASCII)
    else HexPrefix + hex(keyBytes)

  /** A version timestamp as the protobuf `Timestamp` the server compares: seconds and nanos. */
  def timestampOf(millis: Long): Timestamp =
    Timestamp(seconds = Math.floorDiv(millis, 1000L), nanos = (Math.floorMod(millis, 1000L) * 1000000L).toInt)

  def timestampBytes(millis: Long): Array[Byte] = timestampOf(millis).toByteArray

  /** The inverse of [[timestampBytes]], exact to the millisecond. */
  def millisOf(timestampBytes: Array[Byte]): Long = {
    val ts = Timestamp.parseFrom(timestampBytes)
    ts.seconds * 1000L + ts.nanos / 1000000L
  }
}
