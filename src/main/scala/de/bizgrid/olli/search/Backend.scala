package de.bizgrid.olli.search

import java.net.{URI, URLEncoder}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Duration

final case class BackendError(status: Int) extends RuntimeException(s"Backend returned HTTP $status")
final class Web {
  private val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).followRedirects(HttpClient.Redirect.NEVER).build()
  def bytes(url: String, body: Option[String] = None, headers: Map[String, String] = Map.empty, limit: Int = 8 * 1024 * 1024): Array[Byte] = {
    val builder = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(20))
    headers.foreach((k, v) => builder.header(k, v))
    body.foreach(b => builder.header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(b)))
    val response = client.send(builder.build(), HttpResponse.BodyHandlers.ofInputStream())
    val in = response.body()
    val timeout = Web.scheduler.schedule(new Runnable { def run(): Unit = in.close() }, 20, java.util.concurrent.TimeUnit.SECONDS)
    try {
      if (response.statusCode() / 100 != 2) throw BackendError(response.statusCode())
      val out = in.readNBytes(limit + 1)
      require(out.length <= limit, "Backend response too large")
      out
    } finally { timeout.cancel(false); in.close() }
  }
  def json(url: String, body: Option[ujson.Value] = None, headers: Map[String, String] = Map.empty): ujson.Value =
    ujson.read(bytes(url, body.map(ujson.write(_)), headers))
}

trait Index {
  def put(document: ujson.Obj): Unit
  def query(parameters: Vector[(String, String)]): ujson.Value
  def ready: Boolean
}
final class Solr(baseUrl: String, web: Web) extends Index {
  def verifyDurability(): Unit = Solr.requireDurableLog(web.bytes(s"$baseUrl/admin/file?file=solrconfig.xml&contentType=text/xml"))
  def ensureConfiguration(fingerprint: String): Boolean = {
    verifyDurability()
    val id = "_olli_search_configuration"
    def current: Option[ujson.Value] = web.json(s"$baseUrl/get?id=$id").obj.get("doc").filter(_ != ujson.Null)
    val fresh = current.isEmpty
    if (fresh) {
      val existing = query(Vector("q" -> "*:*", "rows" -> "0"))("response")("numFound").num
      require(existing == 0, "Nonempty core has no configuration marker; create a new core")
      put(ujson.Obj("id" -> id, "tenant" -> "__system__", "project" -> "__system__", "source_revision" -> "1",
        "deleted" -> false, "locations_json" -> "{}", "configuration" -> fingerprint))
    }
    require(current.exists(_("configuration").str == fingerprint), "Core belongs to another profile/generation; rebuild into a new core")
    fresh
  }
  def put(document: ujson.Obj): Unit = {
    // The configured DocBasedVersionConstraintsProcessor does comparison + optimistic concurrency.
    // FSYNC transaction log before ACK; the configset commits segments and opens searchers periodically.
    // A hard commit per document serializes backfills on index-wide fsync/segment work.
    web.json(s"$baseUrl/update?update.chain=source-revision", Some(ujson.Arr(document)))
    ()
  }
  def query(parameters: Vector[(String, String)]): ujson.Value = {
    val params = ujson.Obj()
    parameters.groupMap(_._1)(_._2).foreach { (key, values) =>
      params(key) = if (values.size == 1) ujson.Str(values.head) else ujson.Arr.from(values)
    }
    web.json(s"$baseUrl/select", Some(ujson.Obj("params" -> params)))
  }
  def ready: Boolean = scala.util.Try(web.json(s"$baseUrl/admin/ping")).isSuccess
}

object Solr {
  private[search] def requireDurableLog(config: Array[Byte]): Unit = {
    val factory = javax.xml.parsers.DocumentBuilderFactory.newInstance()
    factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true)
    factory.setAttribute(javax.xml.XMLConstants.ACCESS_EXTERNAL_DTD, "")
    factory.setAttribute(javax.xml.XMLConstants.ACCESS_EXTERNAL_SCHEMA, "")
    val document = factory.newDocumentBuilder().parse(new java.io.ByteArrayInputStream(config))
    val xpath = javax.xml.xpath.XPathFactory.newInstance().newXPath()
    val level = xpath.evaluate("/config/updateHandler/updateLog/str[@name='syncLevel']", document).trim
    require(level == "FSYNC", "Solr transaction log must use syncLevel=FSYNC before updates can be acknowledged")
  }
}

object Web {
  private val scheduler = java.util.concurrent.Executors.newSingleThreadScheduledExecutor((r: Runnable) => {
    val t = new Thread(r, "http-body-deadline"); t.setDaemon(true); t
  })
}

final case class Binding(tenant: java.util.UUID, target: String, uuid: java.util.UUID, etag: String)
/** Immutable, explicitly activated profiles. Changing a binding requires a fresh index generation. */
final class Profiles(val active: Map[(java.util.UUID, String), Profile]) {
  val combinations: Vector[(Double, String)] = (Vector(1.0 -> "text-neutral") ++
    active.values.toVector.flatMap(_.rules.filter(_.index).map(r => r.weight -> r.analyzer))).distinct
  require(combinations.size <= 32, "Too many search analyzer/weight combinations")
  def locations(state: State): Vector[Location] = active.get(state.tenant -> state.schema) match {
    case Some(profile) => profile.locations(state)
    case None => Selector.strings(state.data).map { (p, text) =>
      Location(text, ujson.Obj("kind" -> "entityProperty", "pointer" -> p))
    }
  }
  def queryFields: String = (for {
    slot <- 0 until Projector.MaxLocations
    (weight, analyzer) <- combinations
  } yield s"${Location("", ujson.Obj(), weight, analyzer).field(slot)}^$weight").mkString(" ")
}
object Profiles {
  def load(bindings: Vector[Binding], base: String, web: Web): Profiles = {
    require(bindings.map(b => b.tenant -> b.target).distinct.size == bindings.size, "Ambiguous profile activation")
    val active = bindings.map { b =>
      // Fixed service address; never request an arbitrary schema URL supplied in an event.
      val value = web.json(s"$base/ollischema/by-id/${b.uuid}", headers = Map("Accept" -> "application/json", "Cache-Control" -> "no-cache"))
      require(value("etag").str == b.etag, "Profile ETag changed")
      val info = value("info")
      require(info("metaType").str == "search" && info("target").str == b.target && info("status").str == "released", "Invalid profile target/status")
      require(value("validity")("state").str == "valid", "Search profile is not valid")
      info.obj.get("tenant").foreach(t => require(t.str == b.tenant.toString, "Profile tenant mismatch"))
      (b.tenant -> b.target) -> Profile.parse(value("document"))
    }.toMap
    new Profiles(active)
  }
}

final class Projector(index: Index, profiles: Profiles, media: State => Vector[Location] = _ => Vector.empty, completed: Boolean = true) {
  def apply(state: State): Unit = index.put(document(state))
  def document(state: State): ujson.Obj = {
    val properties = profiles.locations(state)
    val extracted = media(state)
    val descriptor = Media.descriptor(state)
    val extractionStatus = if (!completed) "pending" else descriptor match {
      case Some(m) if !Media.Cleared(Media.status(m)) => "blocked"
      case Some(m) if !Media.Formats(m("contentType").str.toLowerCase.takeWhile(_ != ';').trim) => "unsupported"
      case Some(_) if extracted.forall(_.text.trim.isEmpty) => "no-text"
      case _ => "complete"
    }
    val all = Vector(Location(state.id.toString, ujson.Obj("kind" -> "entityProperty", "pointer" -> "/id"))) ++ properties ++ extracted
    val doc = ujson.Obj("id" -> state.id.toString, "tenant" -> state.tenant.toString, "project" -> state.project.toString,
      "source_revision" -> Math.addExact(Math.multiplyExact(state.revision, 2L), if (completed) 1L else 0L).toString,
      "deleted" -> state.deleted, "extraction_status" -> extractionStatus)
    val locators = ujson.Obj()
    var budget = Projector.MaxCharacters
    var partial = all.size > Projector.MaxLocations || all.exists(_.partial) || extractionStatus != "complete"
    all.take(Projector.MaxLocations).zipWithIndex.foreach { (location, slot) =>
      val clean = location.text.replace('\ue000', ' ').replace('\ue001', ' ')
      val text = clean.codePoints().limit(budget.toLong).toArray
      partial ||= clean.codePointCount(0, clean.length) > text.length
      budget -= text.length
      val field = location.field(slot)
      doc(field) = new String(text, 0, text.length)
      val locator = ujson.read(ujson.write(location.locator)).obj
      locator("snippetAllowed") = ujson.Bool(location.snippet)
      locator("sourceRevision") = ujson.Str(state.revision.toString)
      locators(field) = ujson.Obj.from(locator)
    }
    doc("locations_json") = ujson.write(locators)
    doc("partial") = partial
    doc
  }
}
object Projector {
  val MaxLocations = 128
  val MaxCharacters = 500000
}
