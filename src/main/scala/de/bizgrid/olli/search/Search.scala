package de.bizgrid.olli.search

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.{Base64, UUID}
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

final case class ApiError(status: Int, code: String) extends RuntimeException(code)
final case class Principal(tenant: UUID, projects: Set[UUID]) // empty projects = whole tenant
final case class Query(text: String, project: Option[UUID], deletion: String, size: Int, cursor: Option[String])
object Query {
  def parse(body: ujson.Value): Query = {
    val text = body("query").str.trim
    require(text.nonEmpty && text.codePointCount(0, text.length) <= 500 && !text.exists(c => Character.isISOControl(c)), "Invalid query")
    val size = body.obj.get("pageSize").fold(10.0)(_.num)
    require(size.isWhole && size >= 1 && size <= 100, "Invalid pageSize")
    val deletion = body.obj.get("deletion").fold("all")(_.str)
    require(Set("all", "active", "deleted")(deletion), "Invalid deletion filter")
    Query(text, body.obj.get("projectId").filter(_ != ujson.Null).map(v => UUID.fromString(v.str)), deletion, size.toInt,
      body.obj.get("cursor").filter(_ != ujson.Null).map(_.str))
  }
  // Treat input as text with optional quoted phrases, never as a Solr query language or local params.
  def solr(text: String): String = {
    require(text.count(_ == '"') % 2 == 0, "Unclosed phrase")
    val tokens = "\"[^\"]+\"|[^\\s\"]+".r.findAllIn(text).toVector
    require(tokens.nonEmpty && tokens.size <= 32, "Too many search terms")
    tokens.map { raw =>
      val token = raw.stripPrefix("\"").stripSuffix("\"")
      "\"" + token.flatMap(c => if ("\\\"".contains(c)) s"\\$c" else c.toString) + "\""
    }.mkString(" ")
  }
}

final class Cursors(secret: String, generation: String, now: () => Long = () => System.currentTimeMillis()) {
  require(secret.getBytes(UTF_8).length >= 32 && !secret.startsWith("REPLACE_"), "Configure a random cursor secret of at least 32 bytes")
  private val encoder = Base64.getUrlEncoder.withoutPadding()
  private def signature(data: String): Array[Byte] = {
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(new SecretKeySpec(secret.getBytes(UTF_8), "HmacSHA256"))
    mac.doFinal(data.getBytes(UTF_8))
  }
  def encode(binding: String, offset: Int): String = {
    val data = encoder.encodeToString(ujson.write(ujson.Obj("binding" -> binding, "offset" -> offset,
      "generation" -> generation, "expires" -> (now() + 15 * 60 * 1000).toString)).getBytes(UTF_8))
    s"$data.${encoder.encodeToString(signature(data))}"
  }
  def decode(token: String, binding: String): Int = try {
    require(token.length <= 2048)
    val parts = token.split("\\.", -1)
    require(parts.length == 2 && MessageDigest.isEqual(signature(parts(0)), Base64.getUrlDecoder.decode(parts(1))))
    val value = ujson.read(Base64.getUrlDecoder.decode(parts(0)))
    require(value("binding").str == binding && value("generation").str == generation && value("expires").str.toLong > now())
    val offset = value("offset").num
    require(offset.isWhole && offset >= 0 && offset <= 10000)
    offset.toInt
  } catch { case scala.util.control.NonFatal(_) => throw ApiError(409, "invalid-cursor") }
}

object Snippets {
  /** Plain text and Unicode code-point offsets, no HTML from Solr crosses the API boundary. */
  def decode(fragment: String): (String, ujson.Arr) = {
    val text = new StringBuilder
    val ranges = ujson.Arr()
    var position = 0
    var start: Option[Int] = None
    fragment.codePoints().toArray.foreach { cp =>
      if (cp == 0xe000) start = Some(position)
      else if (cp == 0xe001) { start.foreach(s => if (position > s) ranges.value += ujson.Obj("start" -> s, "end" -> position)); start = None }
      else if (position < 300) { text.append(new String(Character.toChars(cp))); position += 1 }
    }
    (text.result(), ranges)
  }
}

final class Search(index: Index, profiles: Profiles, cursors: Cursors) {
  def query(principal: Principal, q: Query): ujson.Value = {
    q.project.foreach(p => if (principal.projects.nonEmpty && !principal.projects(p)) throw ApiError(403, "project-denied"))
    val binding = Hash.text(ujson.write(ujson.Arr(q.text, principal.tenant.toString,
      q.project.fold("")(_.toString), q.deletion, q.size, principal.projects.toVector.map(_.toString).sorted.mkString(","), "entity-visible")))
    val offset = q.cursor.fold(0)(cursors.decode(_, binding))
    if (offset + q.size > 10000) throw ApiError(429, "pagination-limit")
    val filters = Vector("fq" -> s"tenant:${principal.tenant}") ++
      q.project.toVector.map(p => "fq" -> s"project:$p") ++
      (if (q.project.isEmpty && principal.projects.nonEmpty) Vector("fq" -> s"project:(${principal.projects.toVector.sorted.mkString(" OR ")})") else Vector.empty) ++
      (if (q.deletion == "all") Vector.empty else Vector("fq" -> s"deleted:${q.deletion == "deleted"}"))
    val parameters = Vector("q" -> Query.solr(q.text), "defType" -> "edismax", "qf" -> profiles.queryFields,
      "mm" -> "100%", "q.op" -> "AND", "sow" -> "false", "uf" -> "-*", "sort" -> "score desc,id asc",
      "start" -> offset.toString, "rows" -> (q.size + 1).toString,
      "fl" -> "id,deleted,partial,extraction_status,locations_json", "hl" -> "true", "hl.method" -> "unified", "hl.fl" -> "s*",
      "hl.requireFieldMatch" -> "true", "hl.snippets" -> "2", "hl.fragsize" -> "180", "hl.encoder" -> "default",
      "hl.maxAnalyzedChars" -> Projector.MaxCharacters.toString, "hl.tag.pre" -> "\ue000", "hl.tag.post" -> "\ue001") ++ filters
    val result = index.query(parameters)
    if (result.obj.get("responseHeader").flatMap(_.obj.get("partialResults")).exists(v => v != ujson.False))
      throw ApiError(503, "query-incomplete")
    val docs = result("response")("docs").arr.toVector
    val highlighting = result.obj.getOrElse("highlighting", ujson.Obj())
    val items = docs.take(q.size).map { doc =>
      val id = doc("id").str
      val locators = ujson.read(doc("locations_json").str)
      val highlights = highlighting.obj.getOrElse(id, ujson.Obj())
      val locations = highlights.obj.toVector.sortBy(_._1).flatMap { (field, fragments) =>
        locators.obj.get(field).filter(_("snippetAllowed").bool).toVector.flatMap { locator =>
          fragments.arr.toVector.take(2).map { fragment =>
            val (text, ranges) = Snippets.decode(fragment.str)
            val out = ujson.Obj.from(locator.obj.filterNot(_._1 == "snippetAllowed"))
            out("snippet") = text
            out("matchRanges") = ranges
            out
          }
        }
      }.take(5)
      ujson.Obj("entityId" -> id, "deleted" -> doc("deleted"), "stateRef" -> ujson.Obj("type" -> "current"),
        "locations" -> ujson.Arr.from(locations), "partial" -> doc.obj.getOrElse("partial", ujson.False),
        "indexingStatus" -> doc.obj.getOrElse("extraction_status", ujson.Str("complete")))
    }
    ujson.Obj("items" -> ujson.Arr.from(items), "nextCursor" ->
      (if (docs.size > q.size) ujson.Str(cursors.encode(binding, offset + q.size)) else ujson.Null))
  }
}
