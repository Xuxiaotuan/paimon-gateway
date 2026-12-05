package com.company.paimon.queryserver.paimon

import com.company.paimon.queryserver.config.CatalogSettings
import com.company.paimon.queryserver.plan.TableRef
import com.company.paimon.queryserver.protocol.EngineError
import com.company.paimon.queryserver.sql.{ResolvedTable, TableMetadataProvider}
import org.apache.paimon.catalog.{Catalog, CatalogContext, CatalogFactory, Identifier}
import org.apache.paimon.options.Options
import org.apache.paimon.table.Table

import java.util.Locale
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

final class CatalogRegistry private (catalogs: Map[String, Catalog])
    extends TableMetadataProvider
    with AutoCloseable {

  def table(ref: TableRef): Either[EngineError, Table] =
    Option(ref).flatMap(value => Option(value.catalog)).map(CatalogRegistry.canonicalAlias).flatMap(catalogs.get) match {
    case None => Left(EngineError.catalogUnavailable("The requested catalog alias is not configured"))
    case Some(catalog) =>
      try Right(catalog.getTable(Identifier.create(ref.database, ref.table)))
      catch {
        case _: Catalog.TableNotExistException => Left(EngineError.tableNotFound)
        case NonFatal(_) => Left(EngineError.catalogUnavailable("The configured catalog is unavailable"))
      }
  }

  def catalog(alias: String): Either[EngineError, Catalog] =
    Option(alias).map(CatalogRegistry.canonicalAlias).flatMap(catalogs.get)
      .toRight(EngineError.catalogUnavailable("The requested catalog alias is not configured"))

  override def resolve(ref: TableRef): Either[EngineError, ResolvedTable] =
    table(ref).flatMap { value =>
      try Right(ResolvedTable(ref, value.rowType()))
      catch {
        case NonFatal(_) => Left(EngineError.catalogUnavailable("The configured catalog is unavailable"))
      }
    }

  override def close(): Unit = {
    var failure: Throwable = null
    catalogs.toVector.sortBy(_._1).foreach { case (_, catalog) =>
      try catalog.close()
      catch {
        case error: Throwable if failure != null => failure.addSuppressed(error)
        case error: Throwable                    => failure = error
      }
    }
    if (failure != null) throw failure
  }

  override def toString: String = s"CatalogRegistry(aliases=${catalogs.keys.toVector.sorted.mkString(",")})"
}

object CatalogRegistry {
  def create(settings: Seq[CatalogSettings]): Either[EngineError, CatalogRegistry] = {
    validate(settings).flatMap { validated =>
      val created = mutable.LinkedHashMap.empty[String, Catalog]
      try {
        validated.foreach { catalog =>
          val merged = catalog.options ++ Map(
            "metastore" -> catalog.metastore,
            "warehouse" -> catalog.warehouse)
          val options = Options.fromMap(merged.asJava)
          created += canonicalAlias(catalog.alias) -> CatalogFactory.createCatalog(CatalogContext.create(options))
        }
        Right(new CatalogRegistry(created.toMap))
      } catch {
        case NonFatal(_) =>
          created.values.foreach(value => try value.close() catch { case NonFatal(_) => () })
          Left(EngineError.catalogUnavailable("A configured catalog could not be created"))
      }
    }
  }

  private def validate(settings: Seq[CatalogSettings]): Either[EngineError, Vector[CatalogSettings]] = {
    val values = settings.toVector
    if (values.exists(value => value == null || value.alias == null || value.alias.trim.isEmpty ||
        value.metastore == null || value.metastore.trim.isEmpty ||
        value.warehouse == null || value.warehouse.trim.isEmpty)) {
      Left(EngineError.catalogUnavailable("Catalog alias, metastore, and warehouse must not be blank"))
    } else if (values.map(value => canonicalAlias(value.alias)).distinct.size != values.size) {
      Left(EngineError.catalogUnavailable("Duplicate catalog aliases are not allowed"))
    } else Right(values.map(value => value.copy(alias = canonicalAlias(value.alias))))
  }

  private def canonicalAlias(alias: String): String = alias.trim.toLowerCase(Locale.ROOT)
}
