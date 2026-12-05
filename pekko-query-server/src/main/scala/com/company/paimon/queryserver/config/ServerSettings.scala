package com.company.paimon.queryserver.config

import com.typesafe.config.{Config, ConfigUtil}

import java.util.Locale
import scala.jdk.CollectionConverters._

final case class CatalogSettings(
    alias: String,
    metastore: String,
    warehouse: String,
    options: Map[String, String]) {
  override def toString: String =
    s"CatalogSettings(alias=$alias, metastore=$metastore, warehouse=<redacted>, options=<redacted>)"
}

final case class E2eReadHookSettings(
    enabled: Boolean,
    confirmation: String,
    tenantId: String,
    table: String,
    rowDelayMillis: Long,
    signalDirectory: String)

object E2eReadHookSettings {
  val RequiredConfirmation = "task-10-e2e-slow-read-only"
  val Disabled: E2eReadHookSettings = E2eReadHookSettings(
    enabled = false,
    confirmation = "",
    tenantId = "",
    table = "",
    rowDelayMillis = 0L,
    signalDirectory = "")
}

final case class ServerSettings(
    internalHost: String,
    internalPort: Int,
    serviceToken: String,
    maxRequestBytes: Long,
    maxRows: Int,
    maxTimeoutMillis: Long,
    maxSplits: Int,
    maxParallelism: Int,
    maxActiveQueries: Int,
    maxResultBytes: Long = 2097152L,
    catalogs: Vector[CatalogSettings] = Vector.empty,
    e2eReadHook: E2eReadHookSettings = E2eReadHookSettings.Disabled,
    consumerLeaseEnabled: Boolean = false) {
  override def toString: String =
    s"ServerSettings(internalHost=$internalHost, internalPort=$internalPort, serviceToken=<redacted>, " +
      s"maxRequestBytes=$maxRequestBytes, maxRows=$maxRows, maxTimeoutMillis=$maxTimeoutMillis, " +
      s"maxSplits=$maxSplits, maxParallelism=$maxParallelism, maxActiveQueries=$maxActiveQueries, " +
      s"maxResultBytes=$maxResultBytes, " +
      s"catalogs=<redacted>, e2eReadHookEnabled=${e2eReadHook.enabled})"
}

object ServerSettings {
  private val MaxRequestBytes = 64L * 1024L

  def fromConfig(config: Config): ServerSettings = {
    val server = config.getConfig("paimon-query-server")
    val settings = ServerSettings(
      internalHost = server.getString("internal-host"),
      internalPort = server.getInt("internal-port"),
      serviceToken = if (server.hasPath("service-token")) server.getString("service-token") else "",
      maxRequestBytes = server.getBytes("max-request-bytes"),
      maxRows = server.getInt("max-rows"),
      maxTimeoutMillis = server.getLong("max-timeout-millis"),
      maxSplits = server.getInt("max-splits"),
      maxParallelism = server.getInt("max-parallelism"),
      maxActiveQueries = server.getInt("max-active-queries"),
      maxResultBytes = server.getBytes("max-result-bytes"),
      catalogs = readCatalogs(server),
      e2eReadHook = readE2eReadHook(server),
      consumerLeaseEnabled = server.hasPath("consumer-lease-enabled") && server.getBoolean("consumer-lease-enabled"))
    validate(settings)
    settings
  }

  private def validate(settings: ServerSettings): Unit = {
    require(settings.internalHost.nonEmpty, "paimon-query-server.internal-host must not be empty")
    require(settings.internalPort > 0 && settings.internalPort <= 65535, "paimon-query-server.internal-port must be a valid TCP port")
    require(settings.serviceToken.nonEmpty, "paimon-query-server.service-token must be configured externally")
    require(settings.maxRequestBytes > 0 && settings.maxRequestBytes <= MaxRequestBytes, "paimon-query-server.max-request-bytes must be between 1 and 65536")
    require(settings.maxRows > 0, "paimon-query-server.max-rows must be positive")
    require(settings.maxTimeoutMillis > 0, "paimon-query-server.max-timeout-millis must be positive")
    require(settings.maxSplits > 0, "paimon-query-server.max-splits must be positive")
    require(settings.maxParallelism > 0, "paimon-query-server.max-parallelism must be positive")
    require(settings.maxActiveQueries > 0, "paimon-query-server.max-active-queries must be positive")
    require(settings.maxResultBytes > 0, "paimon-query-server.max-result-bytes must be positive")
    require(
      settings.catalogs.map(catalog => canonicalAlias(catalog.alias)).distinct.size == settings.catalogs.size,
      "paimon-query-server.catalogs must not contain duplicate aliases")
    settings.catalogs.foreach { catalog =>
      require(catalog.alias.trim.nonEmpty, "paimon-query-server catalog alias must not be blank")
      require(catalog.metastore.trim.nonEmpty, s"paimon-query-server.catalogs.${catalog.alias}.metastore must not be blank")
      require(catalog.warehouse.trim.nonEmpty, s"paimon-query-server.catalogs.${catalog.alias}.warehouse must not be blank")
    }
    if (settings.e2eReadHook.enabled) validateE2eReadHook(settings)
  }

  private def validateE2eReadHook(settings: ServerSettings): Unit = {
    val hook = settings.e2eReadHook
    require(
      hook.confirmation == E2eReadHookSettings.RequiredConfirmation,
      "paimon-query-server.e2e-read-hook requires the exact Task 10 confirmation")
    require(settings.serviceToken == "task-10-compose-test-token",
      "paimon-query-server.e2e-read-hook requires the isolated Task 10 service token")
    require(hook.tenantId == "task-10-e2e",
      "paimon-query-server.e2e-read-hook is restricted to the Task 10 tenant")
    require(hook.table == "wide_records",
      "paimon-query-server.e2e-read-hook is restricted to wide_records")
    require(hook.rowDelayMillis == 5000L,
      "paimon-query-server.e2e-read-hook requires the fixed 5000 ms row delay")
    require(hook.signalDirectory == "/tmp/paimon-query-e2e",
      "paimon-query-server.e2e-read-hook requires the isolated signal directory")
    require(
      settings.catalogs == Vector(CatalogSettings("local", "filesystem", "file:///warehouse", Map.empty)),
      "paimon-query-server.e2e-read-hook requires the exact local filesystem fixture catalog")
  }

  private def readE2eReadHook(server: Config): E2eReadHookSettings = {
    if (!server.hasPath("e2e-read-hook")) E2eReadHookSettings.Disabled
    else {
      val hook = server.getConfig("e2e-read-hook")
      E2eReadHookSettings(
        enabled = hook.getBoolean("enabled"),
        confirmation = hook.getString("confirmation"),
        tenantId = hook.getString("tenant-id"),
        table = hook.getString("table"),
        rowDelayMillis = hook.getLong("row-delay-millis"),
        signalDirectory = hook.getString("signal-directory"))
    }
  }

  private def readCatalogs(server: Config): Vector[CatalogSettings] = {
    if (!server.hasPath("catalogs")) Vector.empty
    else server.getObject("catalogs").entrySet().asScala.toVector.sortBy(_.getKey).map { entry =>
      val alias = canonicalAlias(entry.getKey)
      val catalog = entry.getValue.asInstanceOf[com.typesafe.config.ConfigObject].toConfig
      val options = if (!catalog.hasPath("options")) Map.empty[String, String]
      else {
        val configured = catalog.getConfig("options")
        configured.entrySet().asScala.iterator.map { option =>
          ConfigUtil.splitPath(option.getKey).asScala.mkString(".") -> configured.getString(option.getKey)
        }.toMap
      }
      CatalogSettings(
        alias = alias,
        metastore = catalog.getString("metastore"),
        warehouse = catalog.getString("warehouse"),
        options = options)
    }
  }

  private def canonicalAlias(alias: String): String = alias.trim.toLowerCase(Locale.ROOT)
}
