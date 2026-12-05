package com.company.paimon.queryserver.config

import com.typesafe.config.ConfigFactory
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class ServerSettingsSpec extends AnyWordSpec with Matchers {
  "ServerSettings" should {
    "load externally supplied service settings" in {
      val settings = ServerSettings.fromConfig(ConfigFactory.parseString("""
        paimon-query-server {
          internal-host = "127.0.0.1"
          internal-port = 9000
          service-token = "test-token"
          max-request-bytes = 1234
          max-rows = 100
          max-timeout-millis = 2000
          max-splits = 20
          max-parallelism = 2
          max-active-queries = 3
          max-result-bytes = 4096
        }
      """))

      settings.internalHost shouldBe "127.0.0.1"
      settings.internalPort shouldBe 9000
      settings.serviceToken shouldBe "test-token"
      settings.maxRequestBytes shouldBe 1234
      settings.maxRows shouldBe 100
      settings.maxTimeoutMillis shouldBe 2000L
      settings.maxSplits shouldBe 20
      settings.maxParallelism shouldBe 2
      settings.maxActiveQueries shouldBe 3
      settings.maxResultBytes shouldBe 4096L
      settings.e2eReadHook.enabled shouldBe false
    }

    "reject an empty service token" in {
      val config = ConfigFactory.parseString("""
        paimon-query-server {
          internal-host = "127.0.0.1"
          internal-port = 8091
          service-token = ""
          max-request-bytes = 65536
          max-rows = 1000
          max-timeout-millis = 30000
          max-splits = 256
          max-parallelism = 4
          max-active-queries = 4
          max-result-bytes = 2097152
        }
      """)

      an[IllegalArgumentException] shouldBe thrownBy(ServerSettings.fromConfig(config))
    }

    "reject non-positive configured limits" in {
      val config = ConfigFactory.parseString("""
        paimon-query-server {
          internal-host = "127.0.0.1"
          internal-port = 8091
          service-token = "test-token"
          max-request-bytes = 0
          max-rows = 1000
          max-timeout-millis = 30000
          max-splits = 256
          max-parallelism = 4
          max-active-queries = 4
          max-result-bytes = 2097152
        }
      """)

      an[IllegalArgumentException] shouldBe thrownBy(ServerSettings.fromConfig(config))
    }

    "enable the slow-read hook only behind the exact local E2E gate" in {
      val enabled = ServerSettings.fromConfig(ConfigFactory.parseString(serverConfig(
        enabled = true,
        confirmation = E2eReadHookSettings.RequiredConfirmation,
        warehouse = "file:///warehouse")))

      enabled.e2eReadHook shouldBe E2eReadHookSettings(
        enabled = true,
        confirmation = E2eReadHookSettings.RequiredConfirmation,
        tenantId = "task-10-e2e",
        table = "wide_records",
        rowDelayMillis = 5000,
        signalDirectory = "/tmp/paimon-query-e2e")

      an[IllegalArgumentException] shouldBe thrownBy(ServerSettings.fromConfig(ConfigFactory.parseString(
        serverConfig(enabled = true, confirmation = "almost-correct", warehouse = "file:///warehouse"))))
      an[IllegalArgumentException] shouldBe thrownBy(ServerSettings.fromConfig(ConfigFactory.parseString(
        serverConfig(
          enabled = true,
          confirmation = E2eReadHookSettings.RequiredConfirmation,
          warehouse = "s3://production/warehouse"))))
    }
  }

  private def serverConfig(enabled: Boolean, confirmation: String, warehouse: String): String = s"""
    paimon-query-server {
      internal-host = "0.0.0.0"
      internal-port = 8091
      service-token = "task-10-compose-test-token"
      max-request-bytes = 65536
      max-rows = 1000
      max-timeout-millis = 30000
      max-splits = 256
      max-parallelism = 4
      max-active-queries = 4
      max-result-bytes = 2097152
      catalogs.local {
        metastore = "filesystem"
        warehouse = "$warehouse"
      }
      e2e-read-hook {
        enabled = $enabled
        confirmation = "$confirmation"
        tenant-id = "task-10-e2e"
        table = "wide_records"
        row-delay-millis = 5000
        signal-directory = "/tmp/paimon-query-e2e"
      }
    }
  """
}
