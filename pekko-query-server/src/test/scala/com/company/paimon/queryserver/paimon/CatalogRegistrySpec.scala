package com.company.paimon.queryserver.paimon

import com.company.paimon.queryserver.config.{CatalogSettings, ServerSettings}
import com.company.paimon.queryserver.plan.TableRef
import com.typesafe.config.ConfigFactory
import org.apache.paimon.catalog.{Catalog, CatalogContext, CatalogFactory, Identifier}
import org.apache.paimon.catalog.FileSystemCatalogFactory
import org.apache.paimon.fs.{FileIO, Path => PaimonPath}
import org.apache.paimon.options.Options
import org.apache.paimon.schema.Schema
import org.apache.paimon.types.DataTypes
import org.scalatest.EitherValues
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.nio.file.{Files, Path}
import java.util.Locale
import scala.jdk.CollectionConverters._

class CatalogRegistrySpec extends AnyWordSpec with Matchers with EitherValues {
  "ServerSettings catalog aliases" should {
    "load the exact external catalogs object shape and flattened string options" in {
      val warehouse = Files.createTempDirectory("catalog-settings-").toUri.toString
      try {
        val settings = ServerSettings.fromConfig(ConfigFactory.parseString(serverConfig(s"""
          catalogs.local {
            metastore = "filesystem"
            warehouse = "$warehouse"
            options {
              cache-enabled = "false"
              "s3.access-key" = "configured-secret"
            }
          }
        """)))

        settings.catalogs shouldBe Vector(CatalogSettings(
          alias = "local",
          metastore = "filesystem",
          warehouse = warehouse,
          options = Map("cache-enabled" -> "false", "s3.access-key" -> "configured-secret")))
      } finally deleteRecursively(Path.of(new java.net.URI(warehouse)))
    }

    "reject blank alias metastore and warehouse values" in {
      val invalid = Vector(
        CatalogSettings(" ", "filesystem", "file:///tmp/warehouse", Map.empty),
        CatalogSettings("local", " ", "file:///tmp/warehouse", Map.empty),
        CatalogSettings("local", "filesystem", " ", Map.empty))

      invalid.foreach { catalog =>
        withClue(catalog.alias) {
          CatalogRegistry.create(Vector(catalog)).left.value.code shouldBe "CATALOG_UNAVAILABLE"
        }
      }
    }

    "reject duplicate aliases before creating any catalog" in {
      val settings = Vector(
        CatalogSettings("local", "filesystem", "file:///tmp/one", Map.empty),
        CatalogSettings("local", "filesystem", "file:///tmp/two", Map.empty))

      val error = CatalogRegistry.create(settings).left.value
      error.code shouldBe "CATALOG_UNAVAILABLE"
      error.message.toLowerCase should include("duplicate")
      error.message should not include "/tmp/one"
      error.message should not include "/tmp/two"
    }

    "canonicalize aliases with Locale ROOT and reject case-insensitive collisions" in {
      val warehouse = Files.createTempDirectory("catalog-alias-case-")
      try {
        val settings = ServerSettings.fromConfig(ConfigFactory.parseString(serverConfig(s"""
          catalogs.Local {
            metastore = "filesystem"
            warehouse = "${warehouse.toUri}"
            options = {}
          }
        """)))
        settings.catalogs.map(_.alias) shouldBe Vector("local")
        settings.catalogs.head.alias shouldBe "Local".toLowerCase(Locale.ROOT)

        val collision = ConfigFactory.parseString(serverConfig(s"""
          catalogs.Local {
            metastore = "filesystem"
            warehouse = "${warehouse.toUri}"
            options = {}
          }
          catalogs.local {
            metastore = "filesystem"
            warehouse = "${warehouse.toUri}"
            options = {}
          }
        """))
        intercept[IllegalArgumentException] {
          ServerSettings.fromConfig(collision)
        }

        CatalogRegistry.create(Vector(
          CatalogSettings("Local", "filesystem", warehouse.toUri.toString, Map.empty),
          CatalogSettings("local", "filesystem", warehouse.toUri.toString, Map.empty)))
          .left.value.code shouldBe "CATALOG_UNAVAILABLE"
      } finally deleteRecursively(warehouse)
    }

    "redact service tokens catalog warehouses and catalog options from ServerSettings strings" in {
      val token = "service-token-must-not-leak"
      val warehouse = "file:///warehouse-must-not-leak"
      val accessKey = "access-key-must-not-leak"
      val settings = ServerSettings.fromConfig(ConfigFactory.parseString(serverConfig(s"""
        service-token = "$token"
        catalogs.local {
          metastore = "filesystem"
          warehouse = "$warehouse"
          options."s3.access-key" = "$accessKey"
        }
      """)))

      val rendered = settings.toString
      rendered should not include token
      rendered should not include warehouse
      rendered should not include accessKey
      rendered should include("serviceToken=<redacted>")
      rendered should include("catalogs=<redacted>")
    }
  }

  "CatalogRegistry" should {
    "load only the Hadoop linkage required for local catalogs" in {
      Class.forName("org.apache.hadoop.conf.Configuration").getName shouldBe
        "org.apache.hadoop.conf.Configuration"
      Class.forName("org.apache.hadoop.hdfs.HdfsConfiguration").getName shouldBe
        "org.apache.hadoop.hdfs.HdfsConfiguration"
      intercept[ClassNotFoundException] {
        Class.forName("org.apache.hadoop.hdfs.DistributedFileSystem")
      }
    }

    "construct and close an S3 catalog without performing object-store IO" in {
      Class.forName("org.apache.paimon.s3.S3Loader").getName shouldBe "org.apache.paimon.s3.S3Loader"
      val options = Options.fromMap((Map(
          "metastore" -> "filesystem",
          "warehouse" -> "s3://task-6-classloading-smoke/warehouse",
          "s3.access-key" -> "classloading-only-access-key",
          "s3.secret-key" -> "classloading-only-secret-key",
          "s3.endpoint" -> "http://127.0.0.1:1",
          "s3.region" -> "us-east-1",
          "s3.path.style.access" -> "true")).asJava)
      val context = CatalogContext.create(options)
      val path = new PaimonPath("s3://task-6-classloading-smoke/warehouse")
      val fileIO = FileIO.get(path, context)
      var catalog: Catalog = null
      try {
        catalog = new FileSystemCatalogFactory().create(fileIO, path, context)
      } finally {
        if (catalog != null) catalog.close()
        else fileIO.close()
      }
    }

    "merge configured options while explicit metastore and warehouse remain authoritative" in withTempWarehouse { warehouse =>
      val writerCatalog = filesystemCatalog(warehouse)
      try {
        writerCatalog.createDatabase("default", true)
        writerCatalog.createTable(
          Identifier.create("default", "records"),
          Schema.newBuilder().column("id", DataTypes.INT()).build(),
          false)
      } finally writerCatalog.close()

      val ignoredWarehouse = Files.createTempDirectory("ignored-catalog-option-")
      try {
        val configured = CatalogSettings(
          alias = "local",
          metastore = "filesystem",
          warehouse = warehouse.toUri.toString,
          options = Map(
            "metastore" -> "not-a-real-metastore",
            "warehouse" -> ignoredWarehouse.toUri.toString,
            "cache-enabled" -> "false"))
        val registry = CatalogRegistry.create(Vector(configured)).value
        try {
          val resolved = registry.resolve(TableRef("local", "default", "records")).value
          resolved.rowType.getFieldNames.asScala.toVector shouldBe Vector("id")
        } finally registry.close()
      } finally deleteRecursively(ignoredWarehouse)
    }

    "resolve configured aliases case-insensitively" in withTempWarehouse { warehouse =>
      val writerCatalog = filesystemCatalog(warehouse)
      try {
        writerCatalog.createDatabase("default", true)
        writerCatalog.createTable(
          Identifier.create("default", "records"),
          Schema.newBuilder().column("id", DataTypes.INT()).build(),
          false)
      } finally writerCatalog.close()

      val registry = CatalogRegistry.create(Vector(CatalogSettings(
        "Local",
        "filesystem",
        warehouse.toUri.toString,
        Map.empty))).value
      try {
        registry.resolve(TableRef("local", "default", "records")).value.rowType.getFieldCount shouldBe 1
        registry.resolve(TableRef("LOCAL", "default", "records")).value.rowType.getFieldCount shouldBe 1
      } finally registry.close()
    }

    "map unknown aliases and missing tables to stable safe errors" in withTempWarehouse { warehouse =>
      val registry = CatalogRegistry.create(Vector(CatalogSettings(
        "local",
        "filesystem",
        warehouse.toUri.toString,
        Map.empty))).value
      try {
        val unknown = registry.table(TableRef("file:///not-a-catalog", "default", "records")).left.value
        unknown.code shouldBe "CATALOG_UNAVAILABLE"
        unknown.message should not include "file:///not-a-catalog"

        val missing = registry.resolve(TableRef("local", "default", "missing-secret-table")).left.value
        missing.code shouldBe "TABLE_NOT_FOUND"
        missing.message should not include warehouse.toString
        missing.message should not include "missing-secret-table"
      } finally registry.close()
    }

    "map catalog construction failures without exposing options credentials or warehouse paths" in withTempWarehouse { warehouse =>
      val secret = "do-not-leak-this-access-key"
      val error = CatalogRegistry.create(Vector(CatalogSettings(
        alias = "broken",
        metastore = "not-a-real-metastore",
        warehouse = warehouse.toUri.toString,
        options = Map("s3.access-key" -> secret)))).left.value

      error.code shouldBe "CATALOG_UNAVAILABLE"
      error.message should not include secret
      error.message should not include warehouse.toString
    }
  }

  private def serverConfig(catalogs: String): String = s"""
    paimon-query-server {
      internal-host = "127.0.0.1"
      internal-port = 8091
      service-token = "test-token"
      max-request-bytes = 65536
      max-rows = 1000
      max-timeout-millis = 30000
      max-splits = 256
      max-parallelism = 4
      max-active-queries = 4
      max-result-bytes = 2097152
      $catalogs
    }
  """

  private def filesystemCatalog(warehouse: Path): Catalog = {
    val options = Options.fromMap(Map(
      "metastore" -> "filesystem",
      "warehouse" -> warehouse.toUri.toString).asJava)
    CatalogFactory.createCatalog(CatalogContext.create(options))
  }

  private def withTempWarehouse(test: Path => Unit): Unit = {
    val warehouse = Files.createTempDirectory("catalog-registry-")
    try test(warehouse)
    finally deleteRecursively(warehouse)
  }

  private def deleteRecursively(root: Path): Unit = {
    if (Files.exists(root)) {
      val paths = Files.walk(root)
      try paths.sorted(java.util.Comparator.reverseOrder()).forEach(path => Files.deleteIfExists(path))
      finally paths.close()
    }
  }
}
