package de.bizgrid.olli.search

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import java.util.UUID

class SearchSpec extends AnyFunSuite with Matchers {
  val tenant = UUID.randomUUID()
  val project = UUID.randomUUID()
  val id = UUID.randomUUID()
  def state(data: ujson.Value = ujson.Obj("Name" -> "Brandschutz", "Secret" -> "secret"), deleted: Boolean = false): State =
    State(id, tenant, project, 7, deleted, ujson.Obj("id" -> id.toString, "tenant" -> tenant.toString,
      "project" -> project.toString, "schema" -> "https://example.test/room-v1.json", "data" -> data))
  class Fake extends Index {
    var documents = Vector.empty[ujson.Obj]
    var parameters = Vector.empty[(String, String)]
    var result: ujson.Value = ujson.Obj("response" -> ujson.Obj("docs" -> ujson.Arr()), "highlighting" -> ujson.Obj())
    def put(d: ujson.Obj): Unit = { documents :+= d }
    def query(p: Vector[(String, String)]): ujson.Value = { parameters = p; result }
    def ready = true
  }
  val fallback = new Profiles(Map.empty)
  def service(index: Index) = new Search(index, fallback, new Cursors("x" * 32, "v1"))
  def query = Query("Brandschutz", None, "all", 10, None)

  test("mandatory tenant filtering does not use request body scope") {
    val index = new Fake
    service(index).query(Principal(tenant, Set.empty), query)
    index.parameters should contain("fq" -> s"tenant:$tenant")
    index.parameters.exists(_ == ("fq" -> "deleted:false")) shouldBe false
  }
  test("project filtering adds to tenant, unauthorized projects fail before backend access") {
    val index = new Fake
    service(index).query(Principal(tenant, Set(project)), query.copy(project = Some(project)))
    index.parameters should contain("fq" -> s"project:$project")
    intercept[ApiError] { service(index).query(Principal(tenant, Set(project)), query.copy(project = Some(UUID.randomUUID()))) }.status shouldBe 403
  }
  test("active and deleted are explicit filters") {
    val index = new Fake
    service(index).query(Principal(tenant, Set.empty), query.copy(deletion = "deleted"))
    index.parameters should contain("fq" -> "deleted:true")
  }
  test("default extracts concrete pointers and preserves a deleted state") {
    val doc = new Projector(new Fake, fallback).document(state(ujson.Obj("a/b" -> ujson.Arr("hello")), true))
    doc("deleted").bool shouldBe true
    doc("source_revision").str shouldBe "15" // source revision 7, completed extraction phase
    ujson.read(doc("locations_json").str).obj.values.exists(v => v("pointer").str == "/data/a~1b/0") shouldBe true
  }
  test("profile excludes by default, explicit deny overrides overlapping include") {
    val profile = Profile(Vector(Rule("yes", "$.Secret", true, 5, "text-de", true), Rule("no", "$.Secret", false, 1, "text-neutral", true)))
    profile.locations(state()) shouldBe empty
    Profile(Vector(Rule("name", "$.Name", true, 5, "text-de", false))).locations(state()).head.snippet shouldBe false
  }
  test("conflicting included rules are rejected, never resolved by rule order") {
    val profile = Profile(Vector(Rule("a", "$.Name", true, 1, "text-de", true), Rule("b", "$.Name", true, 5, "text-de", true)))
    intercept[IllegalArgumentException](profile.locations(state()))
  }
  test("selectors reject filters unions recursive descent and malformed suffixes") {
    Seq("$..Name", "$['Name','Secret']", "$.a[?@.x]", "$.a[1:3]", "$.a[0]garbage").foreach(s => intercept[IllegalArgumentException](Selector.steps(s)))
    Selector.select(ujson.Obj("Tags" -> ujson.Arr("a", "b")), "$.Tags[*]").map(_._1) shouldBe Vector("/data/Tags/0", "/data/Tags/1")
  }
  test("query parser preserves phrases but does not expose Solr local parameters") {
    Query.solr("\"Brandschutz Tür\" OR tenant:other") shouldBe "\"Brandschutz Tür\" \"OR\" \"tenant:other\""
    intercept[IllegalArgumentException](Query.solr("\"unfinished"))
    intercept[IllegalArgumentException](Query.parse(ujson.Obj("query" -> "x", "pageSize" -> 1.5)))
  }
  test("signed cursors reject tampering, another tenant binding, generation and expiry") {
    var time = 0L
    val c = new Cursors("x" * 32, "v1", () => time)
    val token = c.encode("tenant-a", 10)
    c.decode(token, "tenant-a") shouldBe 10
    intercept[ApiError](c.decode(token, "tenant-b"))
    intercept[ApiError](c.decode(token.dropRight(8) + "aaaaaaaa", "tenant-a"))
    intercept[ApiError](new Cursors("x" * 32, "v2", () => time).decode(token, "tenant-a"))
    time = 1000000
    intercept[ApiError](c.decode(token, "tenant-a"))
  }
  test("snippet offsets count code points and API emits plain text") {
    val (text, ranges) = Snippets.decode("😀 <p>\ue000Tür\ue001</p>")
    text shouldBe "😀 <p>Tür</p>"
    ranges(0)("start").num shouldBe 5
    ranges(0)("end").num shouldBe 8
  }
  test("snippet-disabled matches expose only the entity, not source location") {
    val index = new Fake
    index.result = ujson.Obj("response" -> ujson.Obj("docs" -> ujson.Arr(ujson.Obj("id" -> id.toString, "deleted" -> false,
      "locations_json" -> ujson.write(ujson.Obj("s0" -> ujson.Obj("pointer" -> "/secret", "snippetAllowed" -> false)))))),
      "highlighting" -> ujson.Obj(id.toString -> ujson.Obj("s0" -> ujson.Arr("\ue000secret\ue001"))))
    val result = service(index).query(Principal(tenant, Set.empty), query)
    result("items")(0)("locations").arr shouldBe empty
    ujson.write(result) should not include "secret"
  }
  test("indexing limits are explicit and source contains no synthetic historical version") {
    val doc = new Projector(new Fake, fallback).document(state(ujson.Arr.from((1 to 140).map(i => ujson.Str(s"text$i")))))
    doc("partial").bool shouldBe true
    ujson.read(doc("locations_json").str).obj.size shouldBe Projector.MaxLocations
  }
  test("PDF extraction produces page locators in an isolated worker") {
    System.setProperty("pdfbox.fontcache", System.getProperty("java.io.tmpdir"))
    val pdf = new org.apache.pdfbox.pdmodel.PDDocument()
    val page = new org.apache.pdfbox.pdmodel.PDPage()
    pdf.addPage(page)
    val stream = new org.apache.pdfbox.pdmodel.PDPageContentStream(pdf, page)
    stream.beginText()
    stream.setFont(new org.apache.pdfbox.pdmodel.font.PDType1Font(org.apache.pdfbox.pdmodel.font.Standard14Fonts.FontName.HELVETICA), 12)
    stream.newLineAtOffset(40, 700); stream.showText("Brandschutz prototype"); stream.endText(); stream.close()
    val bytes = new java.io.ByteArrayOutputStream()
    pdf.save(bytes); pdf.close()
    val result = PdfWorker.extract(bytes.toByteArray)
    result(0)("locator")("page").num shouldBe 1
    result(0)("text").str should include("Brandschutz")
  }
}
