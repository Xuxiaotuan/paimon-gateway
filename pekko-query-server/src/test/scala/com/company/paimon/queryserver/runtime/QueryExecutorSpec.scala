package com.company.paimon.queryserver.runtime

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class QueryExecutorSpec extends AnyWordSpec with Matchers {
  "QueryExecutor.unavailable" should {
    "report not ready until a real execution pipeline is installed" in {
      QueryExecutor.unavailable.isReady shouldBe false
    }
  }
}
