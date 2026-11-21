package de.bizgrid.olli.search

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import java.nio.file.Files
import java.util.UUID

class ProjectionQueueSpec extends AnyFunSuite with Matchers {
  test("failed extraction survives restart, newer source replaces old work, repeated delivery cannot undo completion") {
    val root = Files.createTempDirectory("search-queue-test-")
    class MemoryIndex extends Index {
      var latest: Option[ujson.Obj] = None
      def put(doc: ujson.Obj): Unit = if (latest.forall(_("source_revision").str.toLong < doc("source_revision").str.toLong)) latest = Some(doc)
      def query(p: Vector[(String, String)]): ujson.Value = ujson.Obj()
      def ready = true
    }
    val index = new MemoryIndex
    val profiles = new Profiles(Map.empty)
    val basic = new Projector(index, profiles, completed = false)
    var unavailable = true
    val full = new Projector(index, profiles, _ => {
      if (unavailable) throw new IllegalStateException("media unavailable")
      Vector(Location("document", ujson.Obj("kind" -> "mediaContent")))
    })
    val state = State(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), 1, false,
      ujson.Obj("schema" -> "room", "data" -> ujson.Obj("title" -> "original")))
    state.entity("id") = state.id.toString
    state.entity("tenant") = state.tenant.toString
    state.entity("project") = state.project.toString
    val q1 = new ProjectionQueue(root, basic, full)
    q1.accept(state); q1.tick(0)
    index.latest.get("extraction_status").str shouldBe "pending"
    q1.failures.get() shouldBe 1
    q1.close()
    val q2 = new ProjectionQueue(root, basic, full)
    try {
      val newer = state.copy(revision = 2, deleted = true)
      q2.accept(newer)
      unavailable = false
      q2.tick(1000000)
      q2.accept(state)
      q2.accept(newer)
      index.latest.get("source_revision").str shouldBe "5"
      index.latest.get("extraction_status").str shouldBe "complete"
      index.latest.get("deleted").bool shouldBe true
      val stored = ujson.read(Files.readString(root.resolve(s"${state.id}.json")))
      stored("done").bool shouldBe true
      stored("payload")("sourceRevision").str shouldBe "2"
    } finally q2.close()
  }
}
