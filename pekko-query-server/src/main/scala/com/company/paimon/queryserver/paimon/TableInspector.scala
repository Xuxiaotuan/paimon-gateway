package com.company.paimon.queryserver.paimon

import com.company.paimon.queryserver.plan.TableRef
import com.company.paimon.queryserver.protocol.EngineError
import org.apache.paimon.Snapshot
import org.apache.paimon.consumer.ConsumerManager
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.source.DataSplit
import spray.json._

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

final case class SnapshotSummary(
    snapshotId: Long,
    commitKind: String,
    commitTimeMillis: Long,
    totalRecordCount: Option[Long],
    deltaRecordCount: Option[Long],
    commitUser: String)

final case class TagSummary(
    tagName: String,
    snapshotId: Long,
    commitTimeMillis: Long)

final case class ConsumerSummary(
    consumerId: String,
    nextSnapshotId: Long)

final case class TableInspectionReport(
    catalog: String,
    database: String,
    table: String,
    primaryKeys: Vector[String],
    partitionKeys: Vector[String],
    bucketCount: Int,
    deletionVectorsEnabled: Boolean,
    changelogProducer: String,
    mergeEngine: String,
    latestSnapshotId: Option[Long],
    snapshotCount: Long,
    totalFileCount: Int,
    l0FileCount: Int,
    totalSizeBytes: Long,
    dvBoundFileCount: Int,
    rawConvertibleSplits: Int,
    totalSplits: Int,
    healthStatus: String,
    healthHints: Vector[String],
    recentSnapshots: Vector[SnapshotSummary],
    tags: Vector[TagSummary],
    consumers: Vector[ConsumerSummary])

final case class RuntimeGrid(
    columns: Vector[String],
    types: Vector[String],
    rows: Vector[Vector[JsValue]],
    truncated: Boolean)

object TableInspectionJsonProtocol extends DefaultJsonProtocol {
  implicit val snapshotSummaryFormat: RootJsonFormat[SnapshotSummary] = jsonFormat6(SnapshotSummary.apply)
  implicit val tagSummaryFormat: RootJsonFormat[TagSummary] = jsonFormat3(TagSummary.apply)
  implicit val consumerSummaryFormat: RootJsonFormat[ConsumerSummary] = jsonFormat2(ConsumerSummary.apply)
  implicit val tableInspectionReportFormat: RootJsonFormat[TableInspectionReport] = jsonFormat22(TableInspectionReport.apply)
  implicit val runtimeGridFormat: RootJsonFormat[RuntimeGrid] = jsonFormat4(RuntimeGrid.apply)
}

final class TableInspector(registry: CatalogRegistry) {
  private val MaxRecentSnapshots = 20

  def inspect(ref: TableRef): Either[EngineError, TableInspectionReport] =
    registry.table(ref).flatMap {
      case fsTable: FileStoreTable =>
        try Right(buildReport(ref, fsTable))
        catch {
          case NonFatal(_) => Left(EngineError.internal("Unable to inspect Paimon table storage metadata"))
        }
      case _ =>
        Left(EngineError.unsupportedSql("Storage inspection is only supported for FileStoreTable"))
    }

  private def buildReport(ref: TableRef, table: FileStoreTable): TableInspectionReport = {
    val opts = table.options().asScala
    val dvEnabled = opts.get("deletion-vectors.enabled").exists(_.equalsIgnoreCase("true"))
    val changelogProducer = opts.getOrElse("changelog-producer", "none")
    val mergeEngine = opts.getOrElse("merge-engine", "deduplicate")
    val bucketCount = opts.get("bucket").flatMap(s => scala.util.Try(s.toInt).toOption).getOrElse(-1)

    val sm = table.snapshotManager()
    val latestOpt = Option(sm.latestSnapshotId()).map(_.longValue())
    val earliestOpt = Option(sm.earliestSnapshotId()).map(_.longValue())
    val snapshotCount = (latestOpt, earliestOpt) match {
      case (Some(l), Some(e)) if l >= e => l - e + 1L
      case _                            => 0L
    }

    val recentSnapshots = latestOpt match {
      case None => Vector.empty
      case Some(latestId) =>
        val minId = math.max(earliestOpt.getOrElse(1L), latestId - MaxRecentSnapshots + 1L)
        val buf = ArrayBuffer.empty[SnapshotSummary]
        var sid = latestId
        while (sid >= minId) {
          if (sm.snapshotExists(sid)) {
            val snap: Snapshot = sm.snapshot(sid)
            buf += SnapshotSummary(
              snapshotId = snap.id(),
              commitKind = snap.commitKind().name(),
              commitTimeMillis = snap.timeMillis(),
              totalRecordCount = Option(snap.totalRecordCount()).map(_.longValue()),
              deltaRecordCount = Option(snap.deltaRecordCount()).map(_.longValue()),
              commitUser = Option(snap.commitUser()).getOrElse(""))
          }
          sid -= 1L
        }
        buf.toVector
    }

    var totalFiles = 0
    var l0Files = 0
    var totalSize = 0L
    var dvBoundFiles = 0
    var rawConvertibleSplits = 0
    var totalSplits = 0

    if (latestOpt.isDefined) {
      val splits = table.newReadBuilder().newScan().plan().splits().asScala.toVector
      totalSplits = splits.size
      splits.foreach {
        case ds: DataSplit =>
          if (ds.rawConvertible()) rawConvertibleSplits += 1
          val files = ds.dataFiles().asScala
          totalFiles += files.size
          files.foreach { dfm =>
            if (dfm.level() == 0) l0Files += 1
            totalSize += dfm.fileSize()
          }
          if (ds.deletionFiles().isPresent) {
            dvBoundFiles += ds.deletionFiles().get().asScala.count(_ != null)
          }
        case _ => ()
      }
    }

    val tags = try {
      val tm = table.tagManager()
      tm.tags().asScala.toVector.flatMap { case (snap, tagNames) =>
        tagNames.asScala.map { tagName =>
          TagSummary(tagName, snap.id(), snap.timeMillis())
        }
      }.sortBy(_.snapshotId)(Ordering[Long].reverse)
    } catch { case NonFatal(_) => Vector.empty }

    val consumers = try {
      val cm = new ConsumerManager(table.fileIO(), table.location())
      cm.consumers().asScala.toVector.map { case (cid, nextSnap) =>
        ConsumerSummary(cid, nextSnap.longValue())
      }.sortBy(_.consumerId)
    } catch { case NonFatal(_) => Vector.empty }

    val hints = ArrayBuffer.empty[String]
    val status =
      if (latestOpt.isEmpty) {
        hints += "表暂无已提交快照"
        "EMPTY"
      } else if (l0Files >= 10) {
        hints += s"存在 $l0Files 个未合并的 L0 文件，可能触发 S3 多路归并读放大，建议执行 Compaction"
        "L0_PRESSURE"
      } else {
        if (table.primaryKeys().asScala.nonEmpty && !dvEnabled && l0Files > 1) {
          hints += s"主键表未开启 Deletion Vectors（当前 L0=$l0Files），交互式点查将走 SortMergeReader 归并"
        }
        if (consumers.nonEmpty) {
          hints += s"当前有 ${consumers.size} 个活跃 Consumer 租约锁定快照水位，请留意快照过期回收进度"
        }
        if (hints.isEmpty) hints += "存储布局健康"
        "HEALTHY"
      }

    TableInspectionReport(
      catalog = ref.catalog,
      database = ref.database,
      table = ref.table,
      primaryKeys = table.primaryKeys().asScala.toVector,
      partitionKeys = table.partitionKeys().asScala.toVector,
      bucketCount = bucketCount,
      deletionVectorsEnabled = dvEnabled,
      changelogProducer = changelogProducer,
      mergeEngine = mergeEngine,
      latestSnapshotId = latestOpt,
      snapshotCount = snapshotCount,
      totalFileCount = totalFiles,
      l0FileCount = l0Files,
      totalSizeBytes = totalSize,
      dvBoundFileCount = dvBoundFiles,
      rawConvertibleSplits = rawConvertibleSplits,
      totalSplits = totalSplits,
      healthStatus = status,
      healthHints = hints.toVector,
      recentSnapshots = recentSnapshots,
      tags = tags,
      consumers = consumers)
  }

  def runtimeMetadata(ref: TableRef, kind: String): Either[EngineError, RuntimeGrid] =
    registry.table(ref).flatMap {
      case fsTable: FileStoreTable =>
        try {
          kind.toLowerCase match {
            case "snapshots"  => Right(readSnapshots(fsTable))
            case "schemas"    => Right(readSchemas(fsTable))
            case "options"    => Right(readOptions(fsTable))
            case "partitions" => Right(readPartitions(fsTable))
            case "files"      => Right(readFiles(fsTable))
            case other        => Left(EngineError.unsupportedSql(s"Unsupported runtime metadata kind: $other"))
          }
        } catch {
          case NonFatal(_) => Left(EngineError.internal(s"Unable to read Paimon runtime metadata: $kind"))
        }
      case _ =>
        Left(EngineError.unsupportedSql("Runtime metadata inspection is only supported for FileStoreTable"))
    }

  private def jsOptLong(v: java.lang.Long): JsValue =
    if (v == null) JsNull else JsNumber(v.longValue())

  private def jsInstant(millis: Long): JsValue =
    JsString(java.time.Instant.ofEpochMilli(millis).toString)

  private def formatPartition(table: FileStoreTable, ds: DataSplit): String = {
    val keys = table.partitionKeys().asScala.toVector
    if (keys.isEmpty || ds.partition() == null) "<unpartitioned>"
    else {
      val rowType = table.schema().logicalPartitionType()
      keys.zipWithIndex.map { case (k, idx) =>
        val v =
          if (ds.partition().isNullAt(idx)) "NULL"
          else org.apache.paimon.data.InternalRow.createFieldGetter(rowType.getTypeAt(idx), idx).getFieldOrNull(ds.partition())
        s"$k=${String.valueOf(v)}"
      }.mkString(", ")
    }
  }

  private def readSnapshots(table: FileStoreTable): RuntimeGrid = {
    val maxRows = 100
    val sm = table.snapshotManager()
    val latestOpt = Option(sm.latestSnapshotId()).map(_.longValue())
    val earliestOpt = Option(sm.earliestSnapshotId()).map(_.longValue())
    val rows = ArrayBuffer.empty[Vector[JsValue]]
    var truncated = false
    latestOpt.foreach { latestId =>
      val minId = earliestOpt.getOrElse(1L)
      var sid = latestId
      while (sid >= minId && rows.size < maxRows) {
        if (sm.snapshotExists(sid)) {
          val snap = sm.snapshot(sid)
          rows += Vector(
            JsNumber(snap.id()),
            JsNumber(snap.schemaId()),
            JsString(Option(snap.commitUser()).getOrElse("")),
            JsNumber(snap.commitIdentifier()),
            JsString(snap.commitKind().name()),
            jsInstant(snap.timeMillis()),
            jsOptLong(snap.totalRecordCount()),
            jsOptLong(snap.deltaRecordCount()))
        }
        sid -= 1L
      }
      if (sid >= minId) truncated = true
    }
    RuntimeGrid(
      columns = Vector("snapshot_id", "schema_id", "commit_user", "commit_identifier", "commit_kind", "commit_time", "total_record_count", "delta_record_count"),
      types = Vector("BIGINT", "BIGINT", "STRING", "BIGINT", "STRING", "TIMESTAMP", "BIGINT", "BIGINT"),
      rows = rows.toVector,
      truncated = truncated)
  }

  private def readSchemas(table: FileStoreTable): RuntimeGrid = {
    val schemas = table.schemaManager().listAll().asScala.toVector.sortBy(_.id())(Ordering[Long].reverse)
    val rows = schemas.map { s =>
      val fieldsStr = s.fields().asScala.map(f => s"${f.name()}: ${f.`type`().asSQLString()}").mkString(", ")
      Vector(
        JsNumber(s.id()),
        JsString(fieldsStr),
        JsString(s.partitionKeys().asScala.mkString(", ")),
        JsString(s.primaryKeys().asScala.mkString(", ")),
        JsString(s.options().asScala.toVector.sortBy(_._1).map { case (k, v) => s"$k=$v" }.mkString("; ")),
        Option(s.comment()).map(JsString(_)).getOrElse(JsNull))
    }
    RuntimeGrid(
      columns = Vector("schema_id", "fields", "partition_keys", "primary_keys", "options", "comment"),
      types = Vector("BIGINT", "STRING", "STRING", "STRING", "STRING", "STRING"),
      rows = rows,
      truncated = false)
  }

  private def readOptions(table: FileStoreTable): RuntimeGrid = {
    val rows = table.options().asScala.toVector.sortBy(_._1).map { case (k, v) =>
      Vector(JsString(k), JsString(v))
    }
    RuntimeGrid(
      columns = Vector("key", "value"),
      types = Vector("STRING", "STRING"),
      rows = rows,
      truncated = false)
  }

  private def readPartitions(table: FileStoreTable): RuntimeGrid = {
    val splits =
      if (table.snapshotManager().latestSnapshotId() == null) Vector.empty
      else table.newReadBuilder().newScan().plan().splits().asScala.toVector
    val agg = scala.collection.mutable.LinkedHashMap.empty[String, (Long, Long, Int, Long)]
    splits.foreach {
      case ds: DataSplit =>
        val partKey = formatPartition(table, ds)
        val (prevRows, prevBytes, prevFiles, prevTs) = agg.getOrElse(partKey, (0L, 0L, 0, 0L))
        var r = prevRows
        var b = prevBytes
        var f = prevFiles
        var t = prevTs
        ds.dataFiles().asScala.foreach { dfm =>
          r += dfm.rowCount()
          b += dfm.fileSize()
          f += 1
          t = math.max(t, dfm.creationTimeEpochMillis())
        }
        agg.update(partKey, (r, b, f, t))
      case _ => ()
    }
    val rows = agg.toVector.sortBy(_._1).map { case (part, (r, b, f, t)) =>
      Vector(
        JsString(part),
        JsNumber(r),
        JsNumber(b),
        JsNumber(f),
        if (t > 0L) jsInstant(t) else JsNull)
    }
    RuntimeGrid(
      columns = Vector("partition", "record_count", "file_size_in_bytes", "file_count", "last_update_time"),
      types = Vector("STRING", "BIGINT", "BIGINT", "INT", "TIMESTAMP"),
      rows = rows,
      truncated = false)
  }

  private def readFiles(table: FileStoreTable): RuntimeGrid = {
    val maxRows = 100
    val splits =
      if (table.snapshotManager().latestSnapshotId() == null) Vector.empty
      else table.newReadBuilder().newScan().plan().splits().asScala.toVector
    val rows = ArrayBuffer.empty[Vector[JsValue]]
    var truncated = false
    val it = splits.iterator
    while (it.hasNext && !truncated) {
      it.next() match {
        case ds: DataSplit =>
          val partKey = formatPartition(table, ds)
          val fileIt = ds.dataFiles().asScala.iterator
          while (fileIt.hasNext && !truncated) {
            if (rows.size >= maxRows) {
              truncated = true
            } else {
              val dfm = fileIt.next()
              rows += Vector(
                JsString(partKey),
                JsNumber(ds.bucket()),
                JsString(dfm.fileName()),
                JsString(Option(dfm.fileFormat()).getOrElse("")),
                JsNumber(dfm.schemaId()),
                JsNumber(dfm.level()),
                JsNumber(dfm.rowCount()),
                JsNumber(dfm.fileSize()),
                jsInstant(dfm.creationTimeEpochMillis()))
            }
          }
        case _ => ()
      }
    }
    RuntimeGrid(
      columns = Vector("partition", "bucket", "file_path", "file_format", "schema_id", "level", "record_count", "file_size_in_bytes", "creation_time"),
      types = Vector("STRING", "INT", "STRING", "STRING", "BIGINT", "INT", "BIGINT", "BIGINT", "TIMESTAMP"),
      rows = rows.toVector,
      truncated = truncated)
  }
}
