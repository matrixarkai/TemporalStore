// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

package ai.chronon.online.temporalstore.bench

import java.io.{File, PrintWriter}
import java.nio.file.Files
import java.util.concurrent.Executors

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}

import ai.chronon.online.KVStore.{GetRequest, GetResponse, PutRequest}
import ai.chronon.online.temporalstore.{TemporalStoreConfig, TemporalStoreKVStore}

/** Corpus-size scale benchmark for the Chronon adapter, against a real single-shard node.
  *
  * Every read and write goes through [[TemporalStoreKVStore]] (the adapter's own `multiGet` /
  * `multiPut`), never a raw proxy call. The discipline is that of `docs/feast_online_store_benchmark.md`:
  *
  *  - '''Read back before any clock starts''' (a sample), and '''after the last clock stops''' (every
  *    key, both datasets): a run that cannot return what it wrote fails instead of reporting.
  *  - '''Every timed call is verified''' after its timer stops (exact value bytes, version timestamp,
  *    streaming point count), so no latency is reported for an answer that was wrong or short.
  *  - '''Matched payload''': every arm writes the same key and value widths; asserted.
  *  - '''A drift control''': the first corpus size is run again last on a fresh node. If any compared
  *    p50 moved more than `--control-tolerance` (default 25%) the whole run is marked VOID.
  *  - '''Load is stamped''' on every phase (I/O and CPU pressure from /proc/pressure, load average);
  *    a run whose peak pressure exceeded the thresholds is marked PROVISIONAL.
  *  - '''Guards''' on memory and disk are checked during the load; an arm stops (and is reported as
  *    stopped) rather than exhaust either.
  *
  * Run (JDK 17, from the module directory, node binaries in TEMPORALSTORE_BIN_DIR):
  * {{{
  * sbt "Test/runMain ai.chronon.online.temporalstore.bench.ScaleBench --sizes 1000,100000,1000000"
  * }}}
  */
object ScaleBench {

  final case class Options(
      sizes: Seq[Long],
      binDir: File,
      workDir: File,
      outDir: File,
      cacheBytes: Long,
      loadCallRows: Int,
      loadConcurrency: Int,
      loadRetries: Int,
      coldReads: Int,
      warmReads: Int,
      maxIoPressure: Double,
      maxCpuPressure: Double,
      maxMemPressure: Double,
      controlTolerance: Double,
      minMemAvailGb: Double,
      minDiskFreeGb: Double,
      jitWarm: Boolean,
      dataNodeEnv: Map[String, String],
      readConcurrency: Int = 8
  )

  def parse(args: Array[String]): Options = {
    val m = args.sliding(2, 2).collect { case Array(k, v) if k.startsWith("--") => k.drop(2) -> v }.toMap
    def d(k: String, default: String) = m.getOrElse(k, default)
    val bin = sys.env.get("TEMPORALSTORE_BIN_DIR").filter(_.nonEmpty).orElse(m.get("bin-dir"))
    require(bin.isDefined, "set TEMPORALSTORE_BIN_DIR (or --bin-dir) to a directory with the three node binaries")
    val readConcurrency = d("read-concurrency", "8").toInt
    require(readConcurrency >= 1 && readConcurrency <= 32, "--read-concurrency must be between 1 and 32")
    Options(
      sizes = d("sizes", "1000,100000").split(',').map(_.trim.replace("_", "").toLong).toSeq,
      binDir = new File(bin.get),
      workDir = new File(d("work-dir", "target/scale-bench-work")),
      outDir = new File(d("out-dir", "target/scale-bench")),
      cacheBytes = d("cache-bytes", "67108864").toLong,
      loadCallRows = d("load-call-rows", "10000").toInt,
      loadConcurrency = d("load-concurrency", "4").toInt,
      loadRetries = d("load-retries", "3").toInt,
      coldReads = d("cold-reads", "2000").toInt,
      warmReads = d("warm-reads", "2000").toInt,
      maxIoPressure = d("max-io-pressure", "25").toDouble,
      maxCpuPressure = d("max-cpu-pressure", "25").toDouble,
      maxMemPressure = d("max-mem-pressure", "25").toDouble,
      controlTolerance = d("control-tolerance", "0.25").toDouble,
      minMemAvailGb = d("min-mem-avail-gb", "2").toDouble,
      minDiskFreeGb = d("min-disk-free-gb", "15").toDouble,
      jitWarm = d("jit-warm", "true").toBoolean,
      // e.g. --node-env MATRIXARK_STORAGE_MANAGER_TICK_MS=0 ; comma-separated KEY=VALUE pairs for the data node
      dataNodeEnv = d("node-env", "").split(',').map(_.trim).filter(_.contains("=")).map { kv =>
        val i = kv.indexOf('='); kv.take(i) -> kv.drop(i + 1)
      }.toMap,
      readConcurrency = readConcurrency
    )
  }

  // ---------------------------------------------------------------------------------------------
  // host load and guards

  final case class Load(io: Double, cpu: Double, load1: Double)

  private def pressure(file: String): Double =
    try {
      val line = Files.readAllLines(new File(file).toPath).asScala.find(_.startsWith("some"))
      line.flatMap(_.split("\\s+").find(_.startsWith("avg10=")).map(_.drop(6).toDouble)).getOrElse(0.0)
    } catch { case _: Exception => 0.0 } // no PSI is "not loaded", the harness's own convention

  def loadNow(): Load = {
    val l1 =
      try Files.readAllLines(new File("/proc/loadavg").toPath).get(0).split("\\s+")(0).toDouble
      catch { case _: Exception => 0.0 }
    Load(pressure("/proc/pressure/io"), pressure("/proc/pressure/cpu"), l1)
  }

  private def memAvailGb(): Double =
    try {
      val line = Files.readAllLines(new File("/proc/meminfo").toPath).asScala.find(_.startsWith("MemAvailable:")).get
      line.split("\\s+")(1).toDouble / 1048576.0
    } catch { case _: Exception => Double.MaxValue }

  final class GuardStop(msg: String) extends RuntimeException(msg)

  private def checkGuards(o: Options, what: String): Unit = {
    val mem = memAvailGb()
    val disk = o.workDir.getUsableSpace / 1073741824.0
    if (mem < o.minMemAvailGb) throw new GuardStop(f"$what: MemAvailable $mem%.1f GB < ${o.minMemAvailGb}%.1f GB guard")
    if (disk < o.minDiskFreeGb) throw new GuardStop(f"$what: disk free $disk%.1f GB < ${o.minDiskFreeGb}%.1f GB guard")
  }

  private def swapUsedMiB(): Double =
    try {
      val lines = Files.readAllLines(new File("/proc/meminfo").toPath).asScala
      def kb(name: String) = lines.find(_.startsWith(name)).map(_.split("\\s+")(1).toDouble).getOrElse(0.0)
      (kb("SwapTotal:") - kb("SwapFree:")) / 1024.0
    } catch { case _: Exception => 0.0 }

  /** Samples host pressure while an arm runs and keeps the worst of each (and the lowest MemAvailable). */
  final class Peaks {
    @volatile var io = 0.0
    @volatile var cpu = 0.0
    @volatile var mem = 0.0
    @volatile var load1 = 0.0
    @volatile var minMemAvailGb = Double.MaxValue
    @volatile var maxSwapMiB = 0.0
    @volatile private var running = true
    private val t = new Thread(new Runnable {
      override def run(): Unit =
        while (running) {
          val l = loadNow()
          io = math.max(io, l.io); cpu = math.max(cpu, l.cpu); load1 = math.max(load1, l.load1)
          mem = math.max(mem, pressure("/proc/pressure/memory"))
          minMemAvailGb = math.min(minMemAvailGb, memAvailGb())
          maxSwapMiB = math.max(maxSwapMiB, swapUsedMiB())
          try Thread.sleep(500) catch { case _: InterruptedException => () }
        }
    })
    t.setDaemon(true)
    t.start()
    def stop(): Unit = { running = false; t.interrupt() }
  }

  // ---------------------------------------------------------------------------------------------
  // results

  final case class Cell(arm: String, size: Long, phase: String, shape: String, batch: Int, proxyCalls: Int, s: BenchStats.Summary)
  final case class ArmMeta(
      arm: String,
      size: Long,
      batchRows: Long,
      streamPoints: Long,
      loadSeconds: Double,
      rssAfterLoadKb: Long,
      diskAfterLoadBytes: Long,
      rssEndKb: Long,
      diskEndBytes: Long,
      payloadBytes: Int,
      verifiedBeforeClock: Int,
      verifiedAfter: Long,
      peakIo: Double,
      peakCpu: Double,
      peakLoad1: Double,
      peakMemPressure: Double,
      minMemAvailGb: Double,
      maxSwapMiB: Double,
      nodeSlowRequests: Long,
      nodeWorstSlowUs: Long,
      loadRetriedRows: Long,
      stopped: Option[String]
  )

  // ---------------------------------------------------------------------------------------------
  // verification

  private def batchReq(i: Long) = GetRequest(BenchCorpus.key(i), BenchCorpus.batchDataset(BenchCorpus.groupOf(i)), None)
  private def streamReq(i: Long) =
    GetRequest(BenchCorpus.key(i), BenchCorpus.streamDataset(BenchCorpus.groupOf(i)), Some(BenchCorpus.BatchEndTsMillis))

  /** None when the answer is exactly what was written for entity `i`, else what is wrong. */
  private def checkBatch(i: Long, r: GetResponse): Option[String] =
    r.values match {
      case scala.util.Failure(e) => Some(s"batch key $i: ${e.getClass.getSimpleName}: ${e.getMessage}")
      case scala.util.Success(vs) =>
        if (vs.size != 1) Some(s"batch key $i: ${vs.size} versions")
        else if (vs.head.millis != BenchCorpus.BatchEndTsMillis) Some(s"batch key $i: ts ${vs.head.millis}")
        else if (!java.util.Arrays.equals(vs.head.bytes, BenchCorpus.value(i))) Some(s"batch key $i: value bytes differ")
        else None
    }

  private def checkStream(i: Long, r: GetResponse): Option[String] =
    r.values match {
      case scala.util.Failure(e) => Some(s"stream key $i: ${e.getClass.getSimpleName}: ${e.getMessage}")
      case scala.util.Success(vs) =>
        if (!BenchCorpus.hasStream(i)) { if (vs.isEmpty) None else Some(s"stream key $i: ${vs.size} points, expected none") }
        else if (vs.size != BenchCorpus.StreamPoints) Some(s"stream key $i: ${vs.size} points")
        else {
          val sorted = vs.sortBy(_.millis)
          val bad = sorted.zipWithIndex.find { case (tv, p) =>
            tv.millis != BenchCorpus.streamTs(p) || !java.util.Arrays.equals(tv.bytes, BenchCorpus.streamValue(i, p))
          }
          bad.map { case (_, p) => s"stream key $i: point $p differs" }
        }
    }

  // ---------------------------------------------------------------------------------------------
  // sampling

  /** `k` distinct indices in [0, n), none in `exclude`. */
  private def sampleDistinct(rng: java.util.SplittableRandom, n: Long, k: Int, exclude: collection.Set[Long]): Array[Long] = {
    require(k <= n - exclude.size, s"cannot draw $k distinct from $n minus ${exclude.size}")
    if (n <= 200000L && k.toLong * 2 > n - exclude.size) {
      val all = (0L until n).filterNot(exclude.contains).toArray
      var i = all.length - 1
      while (i > 0) { val j = rng.nextInt(i + 1); val t = all(i); all(i) = all(j); all(j) = t; i -= 1 }
      all.take(k)
    } else {
      val seen = mutable.HashSet.empty[Long]
      val out = new Array[Long](k)
      var c = 0
      while (c < k) {
        val v = (rng.nextLong() >>> 1) % n
        if (!exclude.contains(v) && seen.add(v)) { out(c) = v; c += 1 }
      }
      out
    }
  }

  private def proxyCalls(reqs: Seq[GetRequest], maxCommands: Int): Int =
    reqs.groupBy(_.dataset).values.map(g => (g.size + maxCommands - 1) / maxCommands).sum

  private[bench] def batchPlans(rng: java.util.SplittableRandom, n: Long, entities: Int,
                               mixed: Boolean, count: Int): Iterator[(Seq[GetRequest], Seq[Long], Seq[Boolean])] =
    (0 until count).iterator.map { _ =>
      val idx = sampleDistinct(rng, n, entities, Set.empty[Long])
      if (mixed) {
        val reqs = idx.flatMap(i => Seq(batchReq(i), streamReq(i))).toSeq
        (reqs, idx.flatMap(i => Seq(i, i)).toSeq, idx.flatMap(_ => Seq(false, true)).toSeq)
      } else (idx.map(batchReq).toSeq, idx.toSeq, idx.map(_ => false).toSeq)
    }

  // ---------------------------------------------------------------------------------------------
  // one arm

  private val Await60 = 120.seconds

  def runArm(o: Options, label: String, n: Long, rows: ArrayBuffer[Cell], keepLogs: File): ArmMeta = {
    val sampleDir = new File(o.outDir, "samples")
    Files.createDirectories(sampleDir.toPath)
    val samples = new ReadSamples(new File(sampleDir, label.replaceAll("[^A-Za-z0-9_.=-]", "_") + ".csv"), n, o.readConcurrency)
    try runArmWithSamples(o, label, n, rows, keepLogs, samples)
    finally samples.close()
  }

  private def runArmWithSamples(o: Options, label: String, n: Long, rows: ArrayBuffer[Cell],
                                keepLogs: File, samples: ReadSamples): ArmMeta = {
    println(s"\n=== arm $label: corpus $n entities ===")
    checkGuards(o, s"$label before start")
    val peaks = new Peaks
    val loadRetriedRows = new java.util.concurrent.atomic.AtomicLong(0L)
    val armT0 = System.nanoTime()
    var lastStartNs = 0L // when the most recent timed call began, relative to the arm's start
    val node = BenchNode.start(o.binDir, o.workDir, o.cacheBytes, o.dataNodeEnv)
    val config = TemporalStoreConfig(proxyTarget = node.proxyTarget, metaAdminUrl = Some(node.metaAdminUrl),
      timeoutMillis = 30000L, maxConcurrentReadBatches = o.readConcurrency)
    val store = new TemporalStoreKVStore(config)
    val pool = Executors.newFixedThreadPool(o.loadConcurrency)
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(pool)
    var stopped: Option[String] = None
    var batchRows = 0L
    var streamPoints = 0L
    var loadSeconds = 0.0
    var rssLoad = -1L
    var diskLoad = 0L
    var verifiedBefore = 0
    var verifiedAfter = 0L

    def stamp(what: String)(body: => Unit): Unit = {
      val a = loadNow(); val t0 = System.nanoTime()
      body
      val b = loadNow()
      println(f"  [$what] ${(System.nanoTime() - t0) / 1e9}%.1fs  io ${a.io}%.1f->${b.io}%.1f%%  cpu ${a.cpu}%.1f->${b.cpu}%.1f%%  load1 ${a.load1}%.1f->${b.load1}%.1f  memAvail ${memAvailGb()}%.1f GB")
    }

    def fail(msg: String): Nothing = throw new IllegalStateException(s"arm $label: $msg")

    /** Checks that `resp` answers `reqs` in order and, for the entity indices in `idx`, correctly. */
    def verify(reqs: Seq[GetRequest], resp: Seq[GetResponse], idx: Seq[Long], isStream: Seq[Boolean]): Unit = {
      if (resp.size != reqs.size) fail(s"asked ${reqs.size} got ${resp.size}")
      var k = 0
      while (k < reqs.size) {
        if (!(resp(k).request eq reqs(k))) fail("response does not carry the request object it answered")
        val err = if (isStream(k)) checkStream(idx(k), resp(k)) else checkBatch(idx(k), resp(k))
        err.foreach(fail)
        k += 1
      }
    }

    def checked(phase: String, shape: String, iteration: Int, measured: Boolean,
                reqs: Seq[GetRequest], idx: Seq[Long], isStream: Seq[Boolean]): Long = {
      val calls = proxyCalls(reqs, config.maxBatchCommands)
      val t0 = System.nanoTime()
      lastStartNs = t0 - armT0
      var elapsed = 0L
      var status = "call_error"
      var error = ""
      try {
        val resp = Await.result(store.multiGet(reqs), Await60)
        elapsed = System.nanoTime() - t0
        status = "verification_error"
        verify(reqs, resp, idx, isStream)
        status = "ok"
        elapsed
      } catch {
        case t: Throwable =>
          if (status == "call_error") elapsed = System.nanoTime() - t0
          error = t.getClass.getName + ": " + Option(t.getMessage).getOrElse("")
          throw t
      } finally {
        samples.record(phase, shape, iteration, measured, reqs.size, calls, lastStartNs, elapsed, status, error)
      }
    }

    try {
      // -- tables first, so no timed or loading call ever pays for a create
      val datasets = (0 until BenchCorpus.GroupBys).flatMap(g => Seq(BenchCorpus.batchDataset(g), BenchCorpus.streamDataset(g)))
      datasets.foreach(store.create)

      // -- load: batch rows, then streaming points; durable path (the adapter never asks for async)
      stamp("load") {
        val t0 = System.nanoTime()
        // `retriable`: a refused row may be written again. True for batch rows only: the write keeps the
        // newest timestamp and a tie keeps the first, so applying it twice is the same as once. A
        // refused streaming append is NOT retried (the outcome may be "applied", and a second append
        // would add a duplicate point), so that fails the arm.
        def loadCalls(total: Long, build: (Long, Long) => Seq[PutRequest], what: String, retriable: Boolean): Long = {
          val starts = 0L until total by o.loadCallRows.toLong
          var done = 0L
          var calls = 0
          starts.grouped(o.loadConcurrency * 4).foreach { wave =>
            val fs = wave.map { s =>
              Future {
                val puts = build(s, math.min(total, s + o.loadCallRows))
                var pending = puts
                var attempt = 0
                while (pending.nonEmpty) {
                  val ok = Await.result(store.multiPut(pending), Await60)
                  if (ok.size != pending.size) fail(s"$what write answered ${ok.size} of ${pending.size}")
                  val refused = pending.zip(ok).collect { case (p, false) => p }
                  if (refused.nonEmpty) {
                    if (!retriable || attempt >= o.loadRetries)
                      fail(s"$what write refused (${refused.size} of ${pending.size}, after $attempt retries)")
                    attempt += 1
                    loadRetriedRows.addAndGet(refused.size.toLong)
                    Thread.sleep(1000L * attempt)
                  }
                  pending = refused
                }
                puts.size.toLong
              }
            }
            done += Await.result(Future.sequence(fs), 600.seconds).sum
            calls += wave.size
            if (calls % 40 == 0) checkGuards(o, s"$label loading $what ($done rows)")
          }
          done
        }
        batchRows = loadCalls(
          n,
          (s, e) => (s until e).map(i => PutRequest(BenchCorpus.key(i), BenchCorpus.value(i), BenchCorpus.batchDataset(BenchCorpus.groupOf(i)), Some(BenchCorpus.BatchEndTsMillis))),
          "batch",
          retriable = true
        )
        // streaming: entities that have it, StreamPoints points each, one call carries all of an entity's points
        val streamEntities = (0L until n).filter(BenchCorpus.hasStream)
        val streamArr = streamEntities.toArray
        streamPoints = loadCalls(
          streamArr.length.toLong,
          (s, e) =>
            (s until e).flatMap { j =>
              val i = streamArr(j.toInt)
              (0 until BenchCorpus.StreamPoints).map { p =>
                PutRequest(BenchCorpus.key(i), BenchCorpus.streamValue(i, p), BenchCorpus.streamDataset(BenchCorpus.groupOf(i)), Some(BenchCorpus.streamTs(p)))
              }
            },
          "stream",
          retriable = false
        )
        streamPoints = streamArr.length.toLong * BenchCorpus.StreamPoints // loadCalls counted puts; same number
        loadSeconds = (System.nanoTime() - t0) / 1e9
      }
      if (batchRows != n) fail(s"loaded $batchRows batch rows, expected $n")
      rssLoad = node.dataNodeRssKb
      diskLoad = node.diskBytes
      println(f"  loaded $batchRows batch rows + $streamPoints stream points in $loadSeconds%.1fs (${(batchRows + streamPoints) / loadSeconds}%.0f puts/s); data node RSS ${rssLoad / 1024} MiB, node dirs ${diskLoad / 1048576.0}%.1f MiB")

      val rng = new java.util.SplittableRandom(0x5eed0001L ^ n)

      // -- read back a sample BEFORE any clock starts
      val verifyN = math.max(math.min(2000L, n / 10), math.min(100L, n)).toInt
      val verifySet = sampleDistinct(rng, n, verifyN, Set.empty[Long])
      stamp("verify-sample") {
        verifySet.grouped(500).zipWithIndex.foreach { case (g, k) =>
          val reqs = g.flatMap(i => Seq(batchReq(i), streamReq(i))).toSeq
          checked("verify-sample", "mixed", k, false, reqs,
            g.flatMap(i => Seq(i, i)).toSeq, g.flatMap(_ => Seq(false, true)).toSeq)
        }
      }
      verifiedBefore = verifySet.length
      val verified = verifySet.toSet

      // -- single-key reads
      stamp("single-cold") {
        val coldN = math.min(o.coldReads.toLong, n - verified.size).toInt
        val idx = sampleDistinct(rng, n, coldN, verified)
        val reqs = idx.map(batchReq)
        val samples = new Array[Long](coldN)
        val starts = new Array[Long](coldN)
        var k = 0
        while (k < coldN) {
          val ns = checked("single", "cold", k, true, Seq(reqs(k)), Seq(idx(k)), Seq(false))
          samples(k) = ns
          starts(k) = lastStartNs
          k += 1
        }
        rows += Cell(label, n, "single", "cold (each key touched once)", 1, 1, BenchStats.summarizeAt(samples, starts))
      }
      stamp("single-warm") {
        val hotN = math.max(1, math.min(512L, n / 2)).toInt
        val hot = sampleDistinct(rng, n, hotN, Set.empty[Long])
        val hotReqs = hot.map(batchReq)
        for (pass <- 0 until 2; k <- 0 until hotN)
          checked("single", "warm", pass * hotN + k, false, Seq(hotReqs(k)), Seq(hot(k)), Seq(false))
        val samples = new Array[Long](o.warmReads)
        val starts = new Array[Long](o.warmReads)
        var k = 0
        while (k < o.warmReads) {
          val h = rng.nextInt(hotN)
          val ns = checked("single", "warm", k, true, Seq(hotReqs(h)), Seq(hot(h)), Seq(false))
          samples(k) = ns
          starts(k) = lastStartNs
          k += 1
        }
        rows += Cell(label, n, "single", s"warm (hot set $hotN)", 1, 1, BenchStats.summarizeAt(samples, starts))
      }

      // -- batch fan-out shapes
      def iterations(b: Int): Int = if (b <= 100) 400 else if (b <= 1000) 150 else 50
      for (shape <- Seq("batch_only", "mixed"); b <- Seq(100, 1000, 10000)) {
        val entities = if (shape == "mixed") b / 2 else b
        if (entities.toLong > n) println(s"  [$shape B=$b] skipped: needs $entities distinct entities, corpus has $n")
        else stamp(s"$shape B=$b") {
          val iters = iterations(b)
          val warmIters = 3
          val plan = batchPlans(rng, n, entities, shape == "mixed", iters + warmIters)
          val samples = new Array[Long](iters)
          val starts = new Array[Long](iters)
          var callsPerBatch = 0
          plan.zipWithIndex.foreach { case ((reqs, idx, isStream), k) =>
            if (k == 0) callsPerBatch = proxyCalls(reqs, config.maxBatchCommands)
            val ns = checked("batch", shape, k, k >= warmIters, reqs, idx, isStream)
            if (k >= warmIters) { samples(k - warmIters) = ns; starts(k - warmIters) = lastStartNs }
          }
          rows += Cell(label, n, "batch", shape, b, callsPerBatch, BenchStats.summarizeAt(samples, starts))
        }
      }

      // -- read EVERY key back after the last clock stopped
      stamp("verify-all") {
        (0L until n).grouped(2500).zipWithIndex.foreach { case (g, k) =>
          val reqs = g.flatMap(i => Seq(batchReq(i), streamReq(i)))
          checked("verify-all", "mixed", k, false, reqs, g.flatMap(i => Seq(i, i)), g.flatMap(_ => Seq(false, true)))
          verifiedAfter += g.size
        }
      }
      if (verifiedAfter != n) fail(s"verified $verifiedAfter of $n")
    } catch {
      case g: GuardStop =>
        stopped = Some(g.getMessage)
        println(s"  STOPPED by guard: ${g.getMessage}")
      case t: Throwable =>
        // Any other failure still removes the node and every byte it wrote before it propagates.
        println(s"  arm $label FAILED: ${t.getMessage}; stopping the node and removing its directories")
        peaks.stop()
        pool.shutdownNow()
        try store.close() catch { case _: Throwable => () }
        node.destroy(Some(new File(keepLogs, label.replaceAll("[^A-Za-z0-9_.=-]", "_"))))
        throw t
    }

    val rssEnd = node.dataNodeRssKb
    val diskEnd = node.diskBytes
    peaks.stop()
    pool.shutdown()
    store.close()
    val (slowCount, slowWorstUs) = node.dataNodeSlowRequests
    node.destroy(Some(new File(keepLogs, label.replaceAll("[^A-Za-z0-9_.=-]", "_"))))
    println(
      f"  arm $label peaks: io ${peaks.io}%.1f%%  cpu ${peaks.cpu}%.1f%%  mem ${peaks.mem}%.1f%%  load1 ${peaks.load1}%.1f; " +
        f"lowest MemAvailable ${peaks.minMemAvailGb}%.1f GB, swap used up to ${peaks.maxSwapMiB}%.0f MiB; " +
        s"data node logged $slowCount slow requests (worst $slowWorstUs us); node dirs removed"
    )
    ArmMeta(
      label, n, batchRows, streamPoints, loadSeconds, rssLoad, diskLoad, rssEnd, diskEnd, BenchCorpus.rowPayloadBytes,
      verifiedBefore, verifiedAfter, peaks.io, peaks.cpu, peaks.load1, peaks.mem, peaks.minMemAvailGb, peaks.maxSwapMiB,
      slowCount, slowWorstUs, loadRetriedRows.get(), stopped
    )
  }

  // ---------------------------------------------------------------------------------------------

  private def us(n: Long): String = f"$n%,d us"

  /** Exit status: 0 a valid run, 3 the run is VOID or PROVISIONAL or an arm was stopped, 1 a failure.
    * The JVM is always ended explicitly: the adapter's gRPC and the harness's own pools hold non-daemon
    * threads, and a plain return (or an uncaught exception) would otherwise leave the process alive.
    */
  def main(args: Array[String]): Unit = {
    val code =
      try run(args)
      catch { case t: Throwable => t.printStackTrace(); 1 }
    System.out.flush()
    sys.exit(code)
  }

  private def run(args: Array[String]): Int = {
    val o = parse(args)
    o.outDir.mkdirs()
    o.workDir.mkdirs()
    val logs = new File(o.outDir, "node-logs")
    println(s"scale bench: sizes ${o.sizes.mkString(",")}, binaries ${o.binDir}, work dir ${o.workDir}, cache ${o.cacheBytes} B")
    val memGb = memAvailGb()
    println(f"host: ${Runtime.getRuntime.availableProcessors} CPUs visible to the JVM, MemAvailable $memGb%.1f GB, loadavg ${loadNow().load1}%.2f")

    val cells = ArrayBuffer.empty[Cell]
    val metas = ArrayBuffer.empty[ArmMeta]
    if (o.jitWarm) {
      println("\n(arm 0: JIT and connection warm-up on the smallest size; discarded)")
      runArm(o, "warmup", o.sizes.min, ArrayBuffer.empty, logs)
    }
    val plan = o.sizes.zipWithIndex.map { case (n, i) => (if (i == 0) s"control_a n=$n" else s"n=$n", n) } :+ (s"control_b n=${o.sizes.head}", o.sizes.head)
    var stoppedEarly = false
    plan.foreach { case (label, n) =>
      if (!stoppedEarly) {
        val m = runArm(o, label, n, cells, logs)
        metas += m
        if (m.stopped.isDefined) stoppedEarly = true
      }
    }

    // matched payload: every arm wrote the same widths
    require(metas.map(_.payloadBytes).distinct.size == 1, "payload widths differ across arms")

    // drift control: control_a vs control_b p50s
    val a = cells.filter(_.arm.startsWith("control_a")); val b = cells.filter(_.arm.startsWith("control_b"))
    val compared = Seq(("single", "cold (each key touched once)", 1), ("single", "warm", 1), ("batch", "batch_only", 100), ("batch", "batch_only", 1000), ("batch", "mixed", 100), ("batch", "mixed", 1000))
    def find(cs: Seq[Cell], k: (String, String, Int)) = cs.find(c => c.phase == k._1 && c.shape.startsWith(k._2) && c.batch == k._3)
    val drifts = compared.flatMap { k => for (x <- find(a, k); y <- find(b, k)) yield (k, BenchStats.drift(x.s.p50Ns, y.s.p50Ns), x.s.p50Us, y.s.p50Us) }
    val maxDrift = if (drifts.isEmpty) Double.NaN else drifts.map(_._2).max
    val void = drifts.isEmpty || maxDrift > o.controlTolerance
    val peakIo = metas.map(_.peakIo).maxOption0; val peakCpu = metas.map(_.peakCpu).maxOption0; val peakMem = metas.map(_.peakMemPressure).maxOption0
    val provisional = peakIo > o.maxIoPressure || peakCpu > o.maxCpuPressure || peakMem > o.maxMemPressure

    val out = new StringBuilder
    out ++= "| arm | corpus | phase | shape | batch | proxy calls | n | min | p50 | p99 | max | max started at |\n|---|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|\n"
    cells.foreach { c =>
      out ++= f"| ${c.arm} | ${c.size} | ${c.phase} | ${c.shape} | ${c.batch} | ${c.proxyCalls} | ${c.s.n} | ${us(c.s.minNs / 1000)} | ${us(c.s.p50Us)} | ${us(c.s.p99Us)} | ${us(c.s.maxNs / 1000)} | ${c.s.maxAtSec}%.1f s |\n"
    }
    out ++= "\n| arm | batch rows | stream points | load s | puts/s | RSS after load MiB | node dirs after load MiB | RSS end MiB | node dirs end MiB | payload B/row | read back before | read back after | peak io % | peak cpu % | peak mem % | peak load1 | lowest MemAvailable GB | swap MiB | node slow requests | worst us | load rows retried | stopped |\n|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|\n"
    metas.foreach { m =>
      val rate = if (m.loadSeconds > 0) (m.batchRows + m.streamPoints) / m.loadSeconds else 0.0
      out ++= f"| ${m.arm} | ${m.batchRows} | ${m.streamPoints} | ${m.loadSeconds}%.1f | $rate%.0f | ${m.rssAfterLoadKb / 1024} | ${m.diskAfterLoadBytes / 1048576.0}%.1f | ${m.rssEndKb / 1024} | ${m.diskEndBytes / 1048576.0}%.1f | ${m.payloadBytes} | ${m.verifiedBeforeClock} | ${m.verifiedAfter} | ${m.peakIo}%.1f | ${m.peakCpu}%.1f | ${m.peakMemPressure}%.1f | ${m.peakLoad1}%.1f | ${m.minMemAvailGb}%.1f | ${m.maxSwapMiB}%.0f | ${m.nodeSlowRequests} | ${m.nodeWorstSlowUs} | ${m.loadRetriedRows} | ${m.stopped.getOrElse("no")} |\n"
    }
    out ++= s"\nRead concurrency: ${o.readConcurrency} batches per multiGet. Raw read calls, including warm-ups, verification calls and failures, are in samples/*.csv. " +
      "Within each arm, measured=true and status=ok identify summary samples; the entire warmup arm is excluded from results.md. " +
      "proxy_calls is the planned logical fanout, not observed retries or transport bytes. " +
      "Sample serialization and value verification are outside request clocks.\n"
    if (o.dataNodeEnv.nonEmpty) out ++= s"\ndata node environment added: ${o.dataNodeEnv.map { case (k, v) => s"$k=$v" }.mkString(", ")}\n"
    out ++= "\ncontrol drift (control_b vs control_a, p50):\n"
    drifts.foreach { case (k, d, x, y) => out ++= f"  ${k._1} ${k._2} B=${k._3}: $x us -> $y us (${d * 100}%.1f%%)\n" }
    out ++= f"  max drift ${maxDrift * 100}%.1f%% (tolerance ${o.controlTolerance * 100}%.0f%%)\n"
    if (void) out ++= "**VOID** -- the control moved beyond tolerance (or could not be compared); no cross-size comparison from this run is usable.\n"
    if (provisional) out ++= f"**PROVISIONAL** -- peak pressure I/O $peakIo%.1f%% (limit ${o.maxIoPressure}%.0f%%), CPU $peakCpu%.1f%% (limit ${o.maxCpuPressure}%.0f%%), memory $peakMem%.1f%% (limit ${o.maxMemPressure}%.0f%%): these figures include contention from other work on the host.\n"
    println("\n" + out)
    val pw = new PrintWriter(new File(o.outDir, "results.md"))
    try pw.write(out.toString) finally pw.close()
    if (void || provisional || stoppedEarly) 3 else 0
  }

  private implicit class MaxOpt(s: Seq[Double]) { def maxOption0: Double = if (s.isEmpty) 0.0 else s.max }
}
