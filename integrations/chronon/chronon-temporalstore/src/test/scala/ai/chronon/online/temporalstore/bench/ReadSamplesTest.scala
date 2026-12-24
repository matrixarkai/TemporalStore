// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore.bench

import java.nio.charset.StandardCharsets
import java.nio.file.{FileAlreadyExistsException, Files}

import scala.collection.JavaConverters._

import org.scalatest.funsuite.AnyFunSuite

class ReadSamplesTest extends AnyFunSuite {
  test("read concurrency can be controlled without changing corpus or sample defaults") {
    val defaults = ScaleBench.parse(Array("--bin-dir", "/unused"))
    assert(defaults.readConcurrency == 8)
    for (limit <- Seq(1, 8, 32)) {
      val actual = ScaleBench.parse(Array("--bin-dir", "/unused", "--read-concurrency", limit.toString))
      assert(actual == defaults.copy(readConcurrency = limit))
    }
    for (limit <- Seq(0, -1, 33)) {
      intercept[IllegalArgumentException] {
        ScaleBench.parse(Array("--bin-dir", "/unused", "--read-concurrency", limit.toString))
      }
    }
  }

  test("raw samples preserve order, warmups, tails and both failure kinds") {
    val dir = Files.createTempDirectory("chronon-read-samples-")
    val file = dir.resolve("reads.csv")
    try {
      val samples = new ReadSamples(file.toFile, 1000000L, 8)
      try {
        samples.record("single", "warm", 0, false, 1, 1, 10L, 20L, "ok", "")
        samples.record("batch", "mixed", 3, true, 10000, 40, 30L, 9000000000L, "ok", "")
        samples.record("single", "cold", 0, true, 1, 1, 40L, 30000000000L,
          "call_error", "timeout, \"late\"\nnext\rline")
        samples.record("verify-all", "mixed", 1, false, 5000, 20, 50L, 60L,
          "verification_error", "wrong value")
      } finally samples.close()
      val lines = Files.readAllLines(file, StandardCharsets.UTF_8).asScala
      assert(lines.size == 5)
      assert(lines.head == "corpus,phase,shape,iteration,measured,requests,proxy_calls,read_concurrency,start_ns,elapsed_ns,status,error")
      assert(lines(1) == "1000000,\"single\",\"warm\",0,false,1,1,8,10,20,\"ok\",\"\"")
      assert(lines(2) == "1000000,\"batch\",\"mixed\",3,true,10000,40,8,30,9000000000,\"ok\",\"\"")
      assert(lines(3).endsWith("\"call_error\",\"timeout, \"\"late\"\"\\nnext\\rline\""))
      assert(lines(4).endsWith("\"verification_error\",\"wrong value\""))
    } finally {
      Files.deleteIfExists(file)
      Files.delete(dir)
    }
  }

  test("a repeated run cannot overwrite previous raw samples") {
    val file = Files.createTempFile("chronon-read-samples-existing-", ".csv")
    try intercept[FileAlreadyExistsException] { new ReadSamples(file.toFile, 1000L, 1) }
    finally Files.delete(file)
  }
}
