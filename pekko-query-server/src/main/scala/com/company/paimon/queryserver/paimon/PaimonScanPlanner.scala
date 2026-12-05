package com.company.paimon.queryserver.paimon

import com.company.paimon.queryserver.plan.{CompiledPredicate, PhysicalQuery, RowPredicate}
import com.company.paimon.queryserver.protocol.EngineError
import org.apache.paimon.utils.SnapshotNotExistException
import org.apache.paimon.table.Table
import org.apache.paimon.table.source.ReadBuilder

import java.io.{FileNotFoundException, IOException, UncheckedIOException}
import java.util.{Collections, LinkedHashMap => JLinkedHashMap, Map => JMap}
import org.apache.paimon.table.source.Split
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

final class PaimonScanPlanner(registry: CatalogRegistry, serverMaxSplits: Int) {
  private case class SplitCacheKey(
      catalog: String,
      database: String,
      table: String,
      snapshotId: Long,
      pushdown: Option[String],
      limit: Option[Int])

  private val splitPlanCache: JMap[SplitCacheKey, Vector[Split]] =
    Collections.synchronizedMap(new JLinkedHashMap[SplitCacheKey, Vector[Split]](128, 0.75f, true) {
      override def removeEldestEntry(eldest: JMap.Entry[SplitCacheKey, Vector[Split]]): Boolean = size() > 128
    })
  def plan(
      query: PhysicalQuery,
      compiledPredicate: Option[CompiledPredicate],
      requestedMaxSplits: Int): Either[EngineError, PlannedScan] = {
    if (query == null) Left(EngineError.internal("Physical query must be present"))
    else if (serverMaxSplits <= 0 || requestedMaxSplits <= 0) {
      Left(EngineError.scanLimitExceeded("Split caps must be positive"))
    } else if (query.limit < 0 || query.limit == Int.MaxValue) {
      Left(EngineError.scanLimitExceeded("The query limit cannot reserve a truncation row"))
    } else if (query.filter.isDefined != compiledPredicate.isDefined) {
      Left(EngineError.internal("Compiled predicate does not match the physical query"))
    } else registry.table(query.table).flatMap { table =>
      for {
        sourceType <- validateIndexes(query, table)
        outputIndexes <- deriveOutputIndexes(query)
        snapshotId <- selectSnapshot(table, query.requestedSnapshot)
        planned <- snapshotId match {
          case None => emptyScan(sourceType, query, compiledPredicate, outputIndexes)
          case Some(value) =>
            for {
              pushdown <- materializePushdown(compiledPredicate)
              scan <- buildScan(
                table,
                value,
                query,
                pushdown,
                compiledPredicate,
                outputIndexes,
                math.min(serverMaxSplits, requestedMaxSplits))
            } yield scan
        }
      } yield planned
    }
  }

  private def validateIndexes(query: PhysicalQuery, table: Table): Either[EngineError, org.apache.paimon.types.RowType] = {
    val required = query.requiredSourceFields
    try {
      val sourceType = table.rowType()
      val count = sourceType.getFieldCount
      if (required.distinct.size != required.size) {
        Left(EngineError.internal("Required source indexes contain duplicates"))
      } else if (required.exists(index => index < 0 || index >= count)) {
        Left(EngineError.internal("Required source index is out of range"))
      } else Right(sourceType)
    } catch {
      case NonFatal(_) => Left(EngineError.catalogUnavailable("The configured catalog is unavailable"))
    }
  }

  private def deriveOutputIndexes(query: PhysicalQuery): Either[EngineError, Vector[Int]] = {
    if (query.aggregate.isDefined) {
      Right(query.outputFields.indices.toVector)
    } else {
      val bySource = query.requiredSourceFields.zipWithIndex.toMap
      val indexes = query.outputFields.map(field => bySource.get(field.sourceIndex))
      if (indexes.exists(_.isEmpty)) Left(EngineError.internal("Output source index is missing from required indexes"))
      else Right(indexes.flatten)
    }
  }

  private def selectSnapshot(table: Table, requested: Option[Long]): Either[EngineError, Option[Long]] = requested match {
    case Some(snapshotId) if snapshotId <= 0 => Left(EngineError.snapshotNotFound)
    case Some(snapshotId) =>
      try {
        val snapshot = table.snapshot(snapshotId)
        if (snapshot == null || snapshot.id() != snapshotId) Left(EngineError.snapshotNotFound)
        else Right(Some(snapshotId))
      } catch {
        case error if isMissingSnapshot(error) => Left(EngineError.snapshotNotFound)
        case NonFatal(_) => Left(EngineError.catalogUnavailable("The configured catalog is unavailable"))
      }
    case None =>
      try {
        val latest = table.latestSnapshot()
        if (latest == null) Left(EngineError.internal("The catalog returned an invalid latest snapshot state"))
        else if (latest.isEmpty) Right(None)
        else if (latest.get().id() <= 0) Left(EngineError.internal("The catalog returned an invalid snapshot identifier"))
        else Right(Some(latest.get().id()))
      } catch {
        case NonFatal(_) => Left(EngineError.catalogUnavailable("The configured catalog is unavailable"))
      }
  }

  private def emptyScan(
      sourceType: org.apache.paimon.types.RowType,
      query: PhysicalQuery,
      compiledPredicate: Option[CompiledPredicate],
      outputIndexes: Vector[Int]): Either[EngineError, PlannedScan] =
    try Right(PlannedScan(
      snapshotId = None,
      readType = sourceType.project(query.requiredSourceFields.toArray),
      readBuilder = None,
      splits = Vector.empty,
      residual = compiledPredicate.map(_.residual).getOrElse(MatchAll),
      outputIndexes = outputIndexes))
    catch {
      case NonFatal(_) => Left(EngineError.internal("The empty scan could not be represented"))
    }

  private def materializePushdown(
      compiledPredicate: Option[CompiledPredicate]): Either[EngineError, Option[org.apache.paimon.predicate.Predicate]] =
    try Right(compiledPredicate.flatMap(_.pushdown))
    catch {
      case NonFatal(_) => Left(EngineError.internal("The compiled predicate could not be materialized"))
    }

  private def buildScan(
      table: Table,
      snapshotId: Long,
      query: PhysicalQuery,
      pushdown: Option[org.apache.paimon.predicate.Predicate],
      compiledPredicate: Option[CompiledPredicate],
      outputIndexes: Vector[Int],
      splitCap: Int): Either[EngineError, PlannedScan] = {
    try {
      val pinnedTable = table.copy(Map(
        "scan.mode" -> "from-snapshot-full",
        "scan.snapshot-id" -> snapshotId.toString).asJava)
      var readBuilder: ReadBuilder = pinnedTable.newReadBuilder().withProjection(query.requiredSourceFields.toArray)
      pushdown.foreach(predicate => readBuilder = readBuilder.withFilter(predicate))
      val pushdownLimit =
        if (compiledPredicate.isEmpty && query.orderBy.isEmpty && query.aggregate.isEmpty) {
          val lim = query.limit + 1
          readBuilder = readBuilder.withLimit(lim)
          Some(lim)
        } else None
      val readType = readBuilder.readType()
      val cacheKey = SplitCacheKey(
        query.table.catalog,
        query.table.database,
        query.table.table,
        snapshotId,
        pushdown.map(_.toString),
        pushdownLimit)
      val splits = Option(splitPlanCache.get(cacheKey)).getOrElse {
        val plannedSplits = readBuilder.newScan().plan().splits().asScala.toVector
        splitPlanCache.put(cacheKey, plannedSplits)
        plannedSplits
      }
      if (splits.size > splitCap) {
        Left(EngineError.scanLimitExceeded("The planned split count exceeds the configured cap"))
      } else Right(PlannedScan(
        snapshotId = Some(snapshotId),
        readType = readType,
        readBuilder = Some(readBuilder),
        splits = splits,
        residual = compiledPredicate.map(_.residual).getOrElse(MatchAll),
        outputIndexes = outputIndexes))
    } catch {
      case error if isStorageFailure(error) =>
        Left(EngineError.catalogUnavailable("The configured catalog is unavailable"))
      case NonFatal(_) => Left(EngineError.internal("The Paimon scan could not be planned"))
    }
  }

  private def isStorageFailure(error: Throwable): Boolean = {
    var current = error
    while (current != null) {
      current match {
        case _: IOException | _: UncheckedIOException => return true
        case _                                        => current = current.getCause
      }
    }
    false
  }

  private def isMissingSnapshot(error: Throwable): Boolean = {
    var current = error
    while (current != null) {
      current match {
        case _: SnapshotNotExistException | _: FileNotFoundException => return true
        case _                                                     => current = current.getCause
      }
    }
    false
  }

  private object MatchAll extends RowPredicate {
    override def test(row: Vector[Any]): Either[EngineError, Boolean] = Right(true)
  }
}
