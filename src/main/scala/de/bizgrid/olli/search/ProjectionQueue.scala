package de.bizgrid.olli.search

import java.nio.file.{Files, Path, StandardCopyOption, StandardOpenOption}
import java.nio.channels.FileChannel
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** Prototype durable, single-process work queue. One retained input per entity; atomic replace and
  * file fsync before Kafka ACK. Hold an exclusive directory lock to reject concurrent writers.
  * Solr's revision is 2*sourceRevision + phase (0=properties, 1=extracted), so late extraction can
  * never overwrite a newer entity or resurrect removed properties. Queue volume is generation-specific.
  */
final class ProjectionQueue(root: Path, basic: Projector, full: Projector) extends AutoCloseable {
  Files.createDirectories(root)
  private val lockChannel = FileChannel.open(root.resolve("writer.lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE)
  private val lock = Option(lockChannel.tryLock()).getOrElse(throw new IllegalStateException("Queue already has a writer"))
  private val running = new AtomicBoolean(true)
  val failures = new AtomicLong()
  private val worker = new Thread(() => run(), "search-extraction")
  worker.setDaemon(true)
  def start(): Unit = worker.start()
  def replayRetained(): Unit = synchronized {
    val stream = Files.list(root)
    try stream.iterator().asScala.filter(_.getFileName.toString.endsWith(".json")).foreach { file =>
      val value = read(file)
      value("done") = false; value("retryAt") = "0"; value("attempts") = 0
      save(file, value)
    } finally stream.close()
  }
  private def path(state: State): Path = root.resolve(s"${state.id}.json")
  private def read(file: Path): ujson.Value = ujson.read(Files.readString(file))
  private def save(file: Path, value: ujson.Value): Unit = {
    val tmp = Files.createTempFile(root, "pending-", ".tmp")
    try {
      val channel = FileChannel.open(tmp, StandardOpenOption.WRITE)
      try {
        val bytes = java.nio.ByteBuffer.wrap(ujson.write(value).getBytes(UTF_8))
        while (bytes.hasRemaining) channel.write(bytes)
        channel.force(true)
      } finally channel.close()
      Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
      // Directory fsync is supported on the Linux deployment filesystem. Windows refuses it.
      if (!System.getProperty("os.name").startsWith("Windows")) {
        val directory = FileChannel.open(root, StandardOpenOption.READ)
        try directory.force(true) finally directory.close()
      }
    } finally Files.deleteIfExists(tmp)
  }
  def accept(state: State): Unit = synchronized {
    val file = path(state)
    val previous = if (Files.exists(file)) Some(read(file)) else None
    if (previous.forall(_("payload")("sourceRevision").str.toLong < state.revision)) {
      val payload = ujson.Obj("contractVersion" -> 1, "entity" -> state.entity, "sourceRevision" -> state.revision.toString,
        "lifecycle" -> (if (state.deleted) "deleted" else "active"))
      save(file, ujson.Obj("payload" -> payload, "done" -> false, "retryAt" -> "0", "attempts" -> 0))
    }
    // Persist to Solr before ACK even on redelivery; phase guard protects newer completed documents.
    if (previous.forall(_("payload")("sourceRevision").str.toLong <= state.revision)) basic(state)
  }
  private[search] def tick(now: Long = System.currentTimeMillis()): Unit = {
    val stream = Files.list(root)
    val files = try stream.iterator().asScala.filter(_.getFileName.toString.endsWith(".json")).toVector finally stream.close()
    files.takeWhile(_ => running.get()).foreach { file =>
      val job = synchronized(read(file))
      if (!job("done").bool && job("retryAt").str.toLong <= now) {
        val state = State.fromJson(job("payload"))
        val result = scala.util.Try { basic(state); full(state) }
        synchronized {
          val current = read(file)
          if (current("payload")("sourceRevision").str == state.revision.toString) {
            result match {
              case scala.util.Success(_) => current("done") = true
              case scala.util.Failure(_) =>
                failures.incrementAndGet()
                val attempts = current("attempts").num.toInt + 1
                current("attempts") = math.min(attempts, 30)
                current("retryAt") = (now + math.min(300000L, 1000L << math.min(attempts, 18))).toString
            }
            save(file, current)
          }
        }
      }
    }
  }
  private def run(): Unit = while (running.get()) {
    try tick() catch { case NonFatal(_) => failures.incrementAndGet() }
    if (running.get()) Thread.sleep(500)
  }
  def close(): Unit = {
    running.set(false)
    worker.join(45000)
    if (!worker.isAlive) { lock.release(); lockChannel.close() }
  }
}
