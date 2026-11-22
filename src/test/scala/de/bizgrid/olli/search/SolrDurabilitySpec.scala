package de.bizgrid.olli.search

import org.scalatest.funsuite.AnyFunSuite
import java.nio.charset.StandardCharsets.UTF_8

class SolrDurabilitySpec extends AnyFunSuite {
  test("acknowledged updates require an explicitly fsynced transaction log") {
    def xml(level: String) = s"<config><updateHandler><updateLog><str name='syncLevel'>$level</str></updateLog></updateHandler></config>".getBytes(UTF_8)
    Solr.requireDurableLog(xml("FSYNC"))
    for (level <- Vector("FLUSH", "NONE", "", "fsync")) {
      intercept[IllegalArgumentException](Solr.requireDurableLog(xml(level)))
    }
    intercept[IllegalArgumentException](Solr.requireDurableLog("<config/>".getBytes(UTF_8)))
  }
}
