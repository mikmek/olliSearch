package de.bizgrid.olli.search

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.concurrent.Eventually
import org.scalatest.time.{Millis, Seconds, Span}
import java.util.UUID

/** Opt-in against a dedicated, disposable core. Exercises the actual configset, not a mock. */
class SolrIntegrationSpec extends AnyFunSuite with Matchers with Eventually {
  override implicit val patienceConfig: PatienceConfig = PatienceConfig(Span(10, Seconds), Span(100, Millis))
  test("Solr configset: tenant isolation, revisions, delete retention, snippets, cross-field AND and boosts") {
    val url = sys.env.getOrElse("OLLI_SEARCH_SOLR_TEST_URL", cancel("No dedicated Solr test core configured"))
    require(url.endsWith("/ollisearch-test"), "Integration tests require the disposable ollisearch-test core")
    val web = new Web
    val index = new Solr(url, web)
    index.verifyDurability()
    val a = UUID.randomUUID(); val b = UUID.randomUUID(); val p = UUID.randomUUID()
    val first = UUID.randomUUID(); val second = UUID.randomUUID(); val other = UUID.randomUUID()
    val profile = Profile(Vector(Rule("title", "$.Name", true, 5, "text-de", true), Rule("body", "$.Description", true, 1, "text-de", true)))
    val profiles = new Profiles(Map((a -> "room") -> profile, (b -> "room") -> profile))
    val projection = new Projector(index, profiles)
    val search = new Search(index, profiles, new Cursors("test-secret-" * 4, "test"))
    def state(id: UUID, tenant: UUID, revision: Long, name: String, body: String, deleted: Boolean = false) =
      State(id, tenant, p, revision, deleted, ujson.Obj("schema" -> "room", "data" -> ujson.Obj("Name" -> name, "Description" -> body)))
    try {
      projection(state(first, a, 2, "Brandschutz", "Tür", true))
      projection(state(first, a, 1, "obsolete", "obsolete")) // delayed event must not resurrect or replace
      projection(state(second, a, 1, "Raum", "Brandschutz Tür"))
      projection(state(other, b, 1, "Brandschutz", "Tür"))
      val query = Query("Brandschutz Tür", None, "all", 10, None)
      eventually {
      val result = search.query(Principal(a, Set.empty), query)
      result("items").arr.map(_("entityId").str).toSet shouldBe Set(first.toString, second.toString)
      result("items")(0)("entityId").str shouldBe first.toString
      result("items").arr.find(_("entityId").str == first.toString).get("deleted").bool shouldBe true
      result("items").arr.forall(_("locations").arr.nonEmpty) shouldBe true
      search.query(Principal(a, Set.empty), query.copy(deletion = "active"))("items").arr.size shouldBe 1
      search.query(Principal(a, Set.empty), query.copy(text = "obsolete"))("items").arr shouldBe empty
      }
    } finally {
      web.json(s"$url/update?commit=true", Some(ujson.Obj("delete" -> ujson.Arr.from(Vector(first, second, other).map(id => ujson.Obj("id" -> id.toString))))))
    }
  }
}
