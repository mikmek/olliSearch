package de.bizgrid.olli.search

import com.typesafe.config.ConfigFactory
import java.nio.file.Path
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.{Executors, Semaphore}
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.{ContentTypes, HttpEntity, HttpResponse, StatusCodes}
import org.apache.pekko.http.scaladsl.server.{Route, ExceptionHandler}
import org.apache.pekko.http.scaladsl.server.Directives.*
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

final class Routes(search: Search, clients: Vector[(String, Principal)], ready: () => Boolean,
                   metrics: () => ujson.Value = () => ujson.Obj())(implicit ec: ExecutionContext) {
  private val started = System.nanoTime()
  private val permits = new Semaphore(8)
  private def response(status: Int, value: ujson.Value): HttpResponse =
    HttpResponse(StatusCodes.getForKey(status).get, entity = HttpEntity(ContentTypes.`application/json`, ujson.write(value)))
  private def auth(header: Option[String]): Option[Principal] = header.filter(_.startsWith("Bearer ")).flatMap { value =>
    val token = value.drop(7).getBytes(UTF_8)
    clients.find((expected, _) => MessageDigest.isEqual(expected.getBytes(UTF_8), token)).map(_._2)
  }
  val route: Route = handleExceptions(ExceptionHandler {
    case ApiError(status, code) => complete(response(status, ujson.Obj("error" -> code)))
    case _: IllegalArgumentException => complete(response(400, ujson.Obj("error" -> "invalid-request")))
    case NonFatal(_) => complete(response(503, ujson.Obj("error" -> "search-unavailable")))
  }) {
    concat(
      path("health" / "live") { get { complete(response(200, ujson.Obj("status" -> "ok"))) } },
      path("health" / "ready") { get { onSuccess(Future(ready())) { ok =>
        complete(response(if (ok) 200 else 503, ujson.Obj("status" -> (if (ok) "ready" else "unavailable"))))
      }}},
      path("metrics") { get { complete(response(200, ujson.Obj("service" -> "olli-search", "status" -> "ok",
        "uptimeSeconds" -> ((System.nanoTime() - started) / 1000000000L).toDouble, "metrics" -> metrics()))) } },
      path("api" / "search" / "v1" / "query") { post {
        optionalHeaderValueByName("Authorization") { authorization =>
          auth(authorization) match {
            case None => complete(response(401, ujson.Obj("error" -> "authentication-required")))
            case Some(principal) => withSizeLimit(16384) { entity(as[String]) { body =>
              val parsed = try Query.parse(ujson.read(body)) catch { case NonFatal(_) => throw ApiError(400, "invalid-request") }
              if (!permits.tryAcquire()) complete(response(429, ujson.Obj("error" -> "query-capacity")))
              else onSuccess(Future {
                try {
                  if (!ready()) throw ApiError(503, "projection-unavailable")
                  search.query(principal, parsed)
                } finally permits.release()
              }) { result => complete(response(200, result)) }
            }}
          }
        }
      }}
    )
  }
}

object Main {
  def main(args: Array[String]): Unit = {
    val config = ConfigFactory.load()
    val c = config.getConfig("ollisearch")
    implicit val system: ActorSystem[Nothing] = ActorSystem(Behaviors.empty, "olli-search", config)
    val executor = Executors.newFixedThreadPool(12)
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutorService(executor)
    try {
      val web = new Web
      val solr = new Solr(c.getString("solr-url"), web)
      val bindings = c.getConfigList("profiles").asScala.toVector.map { p =>
        Binding(UUID.fromString(p.getString("tenant")), p.getString("target"), UUID.fromString(p.getString("uuid")), p.getString("etag"))
      }
      val profiles = Profiles.load(bindings, c.getString("schema-url"), web)
      val generation = c.getString("generation") + ":" + Hash.text(bindings.mkString("|"))
      solr.ensureConfiguration(Hash.text("olli-search-v1:" + generation))
      val media = new Media(c.getString("media-url"), c.getString("media-token"), Path.of(c.getString("extraction-cache")), web)
      val projector = new Projector(solr, profiles, media.locations)
      val queue = new ProjectionQueue(Path.of(c.getString("extraction-cache"), "states-" + Hash.text(generation)),
        new Projector(solr, profiles, completed = false), projector)
      // Also repairs an empty restored core. Repeat on every start so a crash halfway through
      // resetting jobs cannot leave completed flags referring to a lost index.
      queue.replayRetained()
      val consumer = new Consumer(c.getString("kafka-servers"), c.getString("kafka-topic"), c.getString("kafka-group"), queue.accept)
      val clients = c.getConfigList("clients").asScala.toVector.map { client =>
        val token = client.getString("token")
        require(token.getBytes(UTF_8).length >= 32 && !token.startsWith("REPLACE_"), "Configure a random client token of at least 32 bytes")
        token -> Principal(UUID.fromString(client.getString("tenant")), client.getStringList("projects").asScala.map(UUID.fromString).toSet)
      }
      require(clients.map(_._1).distinct.size == clients.size, "A client token must have exactly one tenant")
      val search = new Search(solr, profiles, new Cursors(c.getString("cursor-secret"), generation))
      val routes = new Routes(search, clients, () => solr.ready && consumer.ready.get(), () =>
        ujson.Obj("search_processed_total" -> consumer.processed.get().toDouble, "search_failures_total" -> consumer.failures.get().toDouble,
          "search_extraction_failures_total" -> queue.failures.get().toDouble))
      queue.start()
      consumer.start()
      Http().newServerAt(c.getString("host"), c.getInt("port")).bind(routes.route).failed.foreach { error =>
        system.log.error("HTTP bind failed", error); system.terminate()
      }
      system.whenTerminated.foreach { _ => consumer.close(); queue.close(); executor.shutdown() }
    } catch { case NonFatal(error) => executor.shutdown(); system.terminate(); throw error }
  }
}
