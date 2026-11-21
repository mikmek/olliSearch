package de.bizgrid.olli.search

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers
import org.apache.pekko.http.scaladsl.testkit.ScalatestRouteTest
import org.apache.pekko.http.scaladsl.model.*
import org.apache.pekko.http.scaladsl.model.headers.RawHeader
import java.util.UUID

class RoutesSpec extends AnyWordSpec with Matchers with ScalatestRouteTest {
  val index = new Index {
    def put(doc: ujson.Obj): Unit = ()
    def query(p: Vector[(String,String)]): ujson.Value = ujson.Obj("response" -> ujson.Obj("docs" -> ujson.Arr()))
    def ready = true
  }
  val tenant = UUID.randomUUID()
  val search = new Search(index, new Profiles(Map.empty), new Cursors("x" * 32, "v1"))
  val route = new Routes(search, Vector("test-token" -> Principal(tenant, Set.empty)), () => true)(system.dispatcher).route
  val body = HttpEntity(ContentTypes.`application/json`, """{"query":"door"}""")
  "Search API" should {
    "reject a forged tenant header without credentials" in {
      Post("/api/search/v1/query", body).withHeaders(RawHeader("X-Tenant-ID", tenant.toString)) ~> route ~> check { status shouldBe StatusCodes.Unauthorized }
    }
    "accept a configured tenant-bound token" in {
      Post("/api/search/v1/query", body).withHeaders(RawHeader("Authorization", "Bearer test-token")) ~> route ~> check {
        status shouldBe StatusCodes.OK
        responseAs[String] should include("items")
      }
    }
    "reject malformed bodies" in {
      Post("/api/search/v1/query", HttpEntity(ContentTypes.`application/json`, "{}"))
        .withHeaders(RawHeader("Authorization", "Bearer test-token")) ~> route ~> check { status shouldBe StatusCodes.BadRequest }
    }
  }
}
