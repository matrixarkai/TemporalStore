// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore.bench

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, StandardOpenOption}

/** Bounded, buffered output; serialization and validation happen after the request clock stops. */
private[bench] final class ReadSamples(file: File, corpusSize: Long, readConcurrency: Int) extends AutoCloseable {
  private val writer = Files.newBufferedWriter(file.toPath, StandardCharsets.UTF_8,
    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
  writer.write("corpus,phase,shape,iteration,measured,requests,proxy_calls,read_concurrency,start_ns,elapsed_ns,status,error\n")

  private def quoted(value: String): String =
    "\"" + value.replace("\r", "\\r").replace("\n", "\\n").replace("\"", "\"\"") + "\""

  def record(phase: String, shape: String, iteration: Int, measured: Boolean, requests: Int,
             proxyCalls: Int, startNs: Long, elapsedNs: Long, status: String, error: String): Unit = {
    writer.write(s"$corpusSize,${quoted(phase)},${quoted(shape)},$iteration,$measured,$requests,$proxyCalls,$readConcurrency,$startNs,$elapsedNs,${quoted(status)},${quoted(error)}\n")
  }

  override def close(): Unit = writer.close()
}
