package de.bizgrid.olli.search

import java.util.UUID
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import de.bizgrid.olli.event.{OlliCbor, OlliEventEnvelope}

object Hash {
  def bytes(value: Array[Byte]): String = MessageDigest.getInstance("SHA-256").digest(value).map(b => f"${b & 255}%02x").mkString
  def text(value: String): String = bytes(value.getBytes(UTF_8))
}

final case class State(id: UUID, tenant: UUID, project: UUID, revision: Long, deleted: Boolean, entity: ujson.Value) {
  def schema: String = entity("schema").str
  def data: ujson.Value = entity("data")
}
object State {
  def fromJson(value: ujson.Value): State = {
    require(value("contractVersion").num == 1, "Unsupported state contract")
    val e = value("entity")
    val revision = value("sourceRevision").str.toLong
    require(revision > 0, "Revision must be positive")
    val lifecycle = value("lifecycle").str
    require(Set("active", "deleted")(lifecycle), "Invalid lifecycle")
    State(UUID.fromString(e("id").str), UUID.fromString(e("tenant").str), UUID.fromString(e("project").str),
      revision, lifecycle == "deleted", e)
  }
  def decode(key: String, bytes: Array[Byte]): State = {
    import OlliEventEnvelope.given
    require(bytes != null && bytes.length <= 4 * 1024 * 1024, "Invalid state size")
    val env = OlliCbor.decode[OlliEventEnvelope](bytes).fold(e => throw new IllegalArgumentException(e.message), identity)
    require(env.eventType == "EntityStateAvailable" && env.schemaVersion == 1 && env.aggregateType == "entity", "Unexpected event")
    val state = fromJson(env.payload)
    require(key == state.id.toString && env.aggregateId == state.id && env.tenantId.contains(state.tenant), "Envelope mismatch")
    state
  }
}

/** Only names, nonnegative indexes and wildcards. Returns concrete RFC-6901 pointers. */
object Selector {
  private val Token = """(?:\.([A-Za-z_][A-Za-z0-9_]*)|\[(\*|0|[1-9][0-9]*)\])""".r
  def steps(selector: String): Vector[String] = {
    require(selector.startsWith("$") && selector.length <= 512, "Invalid search selector")
    var position = 1
    val result = Token.findAllMatchIn(selector).map { m =>
      require(m.start == position, "Unsupported search selector")
      position = m.end
      Option(m.group(1)).getOrElse(m.group(2))
    }.toVector
    require(position == selector.length && result.nonEmpty, "Unsupported search selector")
    result
  }
  def escape(s: String): String = s.replace("~", "~0").replace("/", "~1")
  def select(root: ujson.Value, selector: String): Vector[(String, ujson.Value)] =
    steps(selector).foldLeft(Vector("/data" -> root)) { (nodes, step) =>
      nodes.flatMap { (path, node) => node match {
        case a: ujson.Arr if step == "*" => a.value.zipWithIndex.map((v, i) => s"$path/$i" -> v).toVector
        case a: ujson.Arr => step.toIntOption.filter(i => i >= 0 && i < a.value.size).map(i => Vector(s"$path/$i" -> a(i))).getOrElse(Vector.empty)
        case o: ujson.Obj => o.value.get(step).map(v => Vector(s"$path/${escape(step)}" -> v)).getOrElse(Vector.empty)
        case _ => Vector.empty
      }}
    }
  def strings(root: ujson.Value, path: String = "/data", depth: Int = 0): Vector[(String, String)] = {
    require(depth <= 64, "Entity nesting exceeds limit")
    root match {
      case ujson.Str(s) if s.nonEmpty => Vector(path -> s)
      case o: ujson.Obj => o.value.toVector.sortBy(_._1).flatMap((k, v) => strings(v, s"$path/${escape(k)}", depth + 1))
      case a: ujson.Arr => a.value.toVector.zipWithIndex.flatMap((v, i) => strings(v, s"$path/$i", depth + 1))
      case _ => Vector.empty
    }
  }
}

final case class Rule(id: String, selector: String, index: Boolean, weight: Double, analyzer: String, snippet: Boolean)
final case class Profile(rules: Vector[Rule]) {
  def locations(state: State): Vector[Location] = {
    val candidates = rules.flatMap(r => Selector.select(state.data, r.selector).flatMap { (pointer, value) =>
      Selector.strings(value, pointer).map((p, text) => (p, text, r))
    })
    candidates.groupBy(_._1).toVector.sortBy(_._1).flatMap { (pointer, matches) =>
      if (matches.exists(!_._3.index)) None
      else {
        val settings = matches.map(_._3).map(r => (r.weight, r.analyzer, r.snippet)).distinct
        require(settings.size == 1, "Conflicting search rules")
        val r = matches.head._3
        Some(Location(matches.head._2, ujson.Obj("kind" -> "entityProperty", "pointer" -> pointer), r.weight, r.analyzer, r.snippet))
      }
    }
  }
}
object Profile {
  val Analyzers = Set("text-de", "text-neutral")
  def parse(document: ujson.Value): Profile = {
    val p = document("x-olli-search")
    require(p("contractVersion").num == 1 && p("defaultPolicy").str == "exclude", "Invalid search contract")
    val rules = p("rules").arr.toVector.map { r =>
      val selector = r("selector").str
      Selector.steps(selector)
      val index = r("index").bool
      val weight = r.obj.get("weight").fold(1.0)(_.num)
      val analyzer = r.obj.get("analyzer").fold("text-neutral")(_.str)
      require(weight.isFinite && weight > 0 && weight <= 100 && Analyzers(analyzer), "Invalid weight/analyzer")
      val id = r("id").str
      require(id.matches("[A-Za-z][A-Za-z0-9_-]{0,63}"), "Invalid rule id")
      Rule(id, selector, index, weight, analyzer, r.obj.get("snippet").fold(true)(_.bool))
    }
    require(rules.size <= 128 && rules.map(_.id).distinct.size == rules.size, "Too many or duplicate rules")
    Profile(rules)
  }
}
final case class Location(text: String, locator: ujson.Obj, weight: Double = 1, analyzer: String = "text-neutral", snippet: Boolean = true, partial: Boolean = false) {
  def field(slot: Int): String = s"s${slot}_${java.lang.Double.toHexString(weight).replaceAll("[^a-zA-Z0-9]", "x")}_${if (analyzer == "text-de") "de" else "neutral"}"
}
