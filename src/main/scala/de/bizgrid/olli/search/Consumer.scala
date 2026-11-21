package de.bizgrid.olli.search

import java.time.Duration
import java.util.Properties
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong, AtomicReference}
import org.apache.kafka.clients.consumer.KafkaConsumer
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** At-least-once. Failures never advance offsets; poison records deliberately stop their partition
  * rather than silently making an older, possibly sensitive state searchable indefinitely.
  */
final class Consumer(servers: String, topic: String, group: String, project: State => Unit) extends AutoCloseable {
  private val running = new AtomicBoolean(true)
  val ready = new AtomicBoolean(false)
  val processed = new AtomicLong()
  val failures = new AtomicLong()
  private val active = new AtomicReference[KafkaConsumer[String, Array[Byte]]]()
  private val log = org.slf4j.LoggerFactory.getLogger(getClass)
  private val thread = new Thread(() => run(), "search-projector")
  thread.setDaemon(true)
  def start(): Unit = thread.start()
  private def run(): Unit = while (running.get()) {
    val properties = new Properties()
    Map("bootstrap.servers" -> servers, "group.id" -> group, "enable.auto.commit" -> "false",
      "auto.offset.reset" -> "earliest", "max.poll.records" -> "1", "max.poll.interval.ms" -> "300000",
      "key.deserializer" -> "org.apache.kafka.common.serialization.StringDeserializer",
      "value.deserializer" -> "org.apache.kafka.common.serialization.ByteArrayDeserializer").foreach((k, v) => properties.setProperty(k, v))
    val consumer = new KafkaConsumer[String, Array[Byte]](properties)
    active.set(consumer)
    try {
      consumer.subscribe(List(topic, topic + ".backfill").asJava)
      while (running.get()) {
        val records = consumer.poll(Duration.ofSeconds(1))
        records.asScala.foreach { record =>
          try {
            project(State.decode(record.key(), record.value()))
            consumer.commitSync()
            processed.incrementAndGet()
          } catch {
            case NonFatal(error) =>
              log.error("Projection failed at {}:{}:{} ({})", record.topic(), Int.box(record.partition()), Long.box(record.offset()), error.getClass.getSimpleName)
              throw error
          }
        }
        ready.set(!consumer.assignment().isEmpty)
      }
    } catch {
      case NonFatal(_) if running.get() => failures.incrementAndGet(); ready.set(false); Thread.sleep(1000)
      case NonFatal(_) => ()
    } finally { ready.set(false); active.set(null); consumer.close(Duration.ofSeconds(2)) }
  }
  def close(): Unit = { running.set(false); Option(active.get()).foreach(_.wakeup()); thread.join(5000) }
}
