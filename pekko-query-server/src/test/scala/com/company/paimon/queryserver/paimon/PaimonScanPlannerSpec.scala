package com.company.paimon.queryserver.paimon

import com.company.paimon.queryserver.config.CatalogSettings
import com.company.paimon.queryserver.plan.{CompiledPredicate, OutputField, PhysicalQuery, PlannerFailureFixture, PredicateCompiler, TableRef}
import com.company.paimon.queryserver.protocol.{EngineError, QueryIdentity, QueryLimits, QueryRequest}
import com.company.paimon.queryserver.sql.SqlPlanner
import org.apache.paimon.catalog.{Catalog, CatalogContext, CatalogFactory, Identifier}
import org.apache.paimon.data.{BinaryString, GenericRow, InternalRow}
import org.apache.paimon.options.Options
import org.apache.paimon.reader.RecordReader
import org.apache.paimon.schema.Schema
import org.apache.paimon.table.Table
import org.apache.paimon.table.sink.{BatchTableCommit, BatchTableWrite}
import org.apache.paimon.types.DataTypes
import org.scalatest.{EitherValues, OptionValues}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, StandardOpenOption}
import java.util.UUID
import scala.collection.mutable
import scala.jdk.CollectionConverters._

class PaimonScanPlannerSpec extends AnyWordSpec with Matchers with EitherValues with OptionValues {
  private val identity = QueryIdentity(UUID.fromString("00000000-0000-0000-0000-000000000006"), 1)

  "PaimonScanPlanner" should {
    "pin latest once and honor explicit old snapshots for append-only and primary-key tables" in withWarehouse { fixture =>
      val append = createTwoSnapshotTable(fixture.writerCatalog, "append_records", primaryKey = false)
      val primary = createTwoSnapshotTable(fixture.writerCatalog, "primary_records", primaryKey = true)
      fixture.reopenRegistry()

      val appendLatest = fixture.plan("select id, name from append_records limit 100", None).value
      val appendOld = fixture.plan("select id, name from append_records limit 100", Some(append.firstSnapshot)).value
      appendLatest.snapshotId shouldBe Some(append.secondSnapshot)
      appendOld.snapshotId shouldBe Some(append.firstSnapshot)
      readOutput(appendLatest) shouldBe Vector(Vector[Any](1, "old"), Vector[Any](2, "new"), Vector[Any](3, "third"))
      readOutput(appendOld) shouldBe Vector(Vector[Any](1, "old"))

      val primaryLatest = fixture.plan("select id, name from primary_records limit 100", None).value
      val primaryOld = fixture.plan("select id, name from primary_records limit 100", Some(primary.firstSnapshot)).value
      primaryLatest.snapshotId shouldBe Some(primary.secondSnapshot)
      primaryOld.snapshotId shouldBe Some(primary.firstSnapshot)
      readOutput(primaryLatest) shouldBe Vector(Vector[Any](1, "new"), Vector[Any](2, "stable"), Vector[Any](3, "third"))
      readOutput(primaryOld) shouldBe Vector(Vector[Any](1, "old"), Vector[Any](2, "stable"))

      info(s"append snapshots=${append.firstSnapshot},${append.secondSnapshot} latest=${readOutput(appendLatest)} old=${readOutput(appendOld)}")
      info(s"primary-key snapshots=${primary.firstSnapshot},${primary.secondSnapshot} latest=${readOutput(primaryLatest)} old=${readOutput(primaryOld)}")
    }

    "project required fields, retain filter-only positions, apply fresh pushdown, and preserve unfiltered limit plus one" in withWarehouse { fixture =>
      createTwoSnapshotTable(fixture.writerCatalog, "append_records", primaryKey = false)
      createWideTable(fixture.writerCatalog, "limit_records", buckets = 3) shouldBe 3
      fixture.reopenRegistry()

      val filtered = fixture.plan("select name from append_records where id >= 2 limit 100", None).value
      filtered.readType.getFieldNames.asScala.toVector shouldBe Vector("id", "name")
      filtered.outputIndexes shouldBe Vector(1)
      val filteredRequiredRows = readRequired(filtered)
      filteredRequiredRows shouldBe Vector(Vector[Any](2, "new"), Vector[Any](3, "third"))
      filteredRequiredRows.map(filtered.residual.test) should contain only Right(true)
      filteredRequiredRows.map(row => filtered.outputIndexes.map(row)) shouldBe
        Vector(Vector[Any]("new"), Vector[Any]("third"))

      val limited = fixture.plan("select id from limit_records limit 1", None).value
      limited.readType.getFieldNames.asScala.toVector shouldBe Vector("id")
      limited.splits.size shouldBe 2
      readRequired(limited).size shouldBe 2
    }

    "leave filtered scans physically unbounded so exact residuals can satisfy the SQL limit" in withWarehouse { fixture =>
      val wide = createWideTableFixture(fixture.writerCatalog, "limit_records", buckets = 3)
      wide.splits shouldBe 3
      fixture.reopenRegistry()
      val laterId = wide.idsByBucket.last._2
      val physical = fixture.physical(
        s"select id from limit_records where id = $laterId limit 1",
        None).value
      val residualOnly = PlannerFailureFixture.residualOnlyIntEquals(index = 0, expected = laterId)

      val planned = new PaimonScanPlanner(fixture.registry, 256)
        .plan(physical, Some(residualOnly), 256).value

      readRequired(planned).map(_.head) should contain(laterId)
      readOutput(planned) shouldBe Vector(Vector[Any](laterId))
    }

    "allow LIMIT zero and configure one truncation row for a non-empty table" in withWarehouse { fixture =>
      createWideTable(fixture.writerCatalog, "limit_records", buckets = 3) shouldBe 3
      fixture.reopenRegistry()

      val planned = fixture.plan("select id from limit_records limit 0", None).value
      planned.snapshotId shouldBe defined
      planned.readBuilder shouldBe defined
      planned.splits.size shouldBe 1
      readRequired(planned).size shouldBe 1
    }

    "return an immutable empty plan without a snapshot or read builder for a never-written table" in withWarehouse { fixture =>
      createEmptyTable(fixture.writerCatalog, "empty_records")
      fixture.reopenRegistry()

      Vector(0, 10).foreach { limit =>
        val planned = fixture.plan(s"select name from empty_records limit $limit", None).value
        planned.snapshotId shouldBe None
        planned.readBuilder shouldBe None
        planned.readType.getFieldNames.asScala.toVector shouldBe Vector("name")
        planned.splits shouldBe Vector.empty
        planned.outputIndexes shouldBe Vector(0)
        planned.residual.test(Vector("unused")) shouldBe Right(true)
      }

      val physical = fixture.physical("select name from empty_records limit 0", Some(1L)).value
      new PaimonScanPlanner(fixture.registry, 256)
        .plan(physical, None, 256).left.value.code shouldBe "SNAPSHOT_NOT_FOUND"
    }

    "accept an immutable empty split vector after predicate pruning" in withWarehouse { fixture =>
      createTwoSnapshotTable(fixture.writerCatalog, "append_records", primaryKey = false)
      fixture.reopenRegistry()

      val planned = fixture.plan("select id from append_records where id = 9999 limit 10", None).value
      planned.splits shouldBe Vector.empty
      planned.splits shouldBe a[Vector[_]]
    }

    "reject a real 257-split table above the minimum request and server cap before any reader" in withWarehouse { fixture =>
      val rawSplits = createWideTable(fixture.writerCatalog, "wide_records", buckets = 257)
      rawSplits should be > 256
      fixture.reopenRegistry()

      val requestCapped = fixture.plan(
        "select id from wide_records limit 1000",
        None,
        requestMaxSplits = 256,
        serverMaxSplits = 300).left.value
      requestCapped.code shouldBe "SCAN_LIMIT_EXCEEDED"

      val serverCapped = fixture.plan(
        "select id from wide_records limit 1000",
        None,
        requestMaxSplits = 300,
        serverMaxSplits = 256).left.value
      serverCapped.code shouldBe "SCAN_LIMIT_EXCEEDED"
      info(s"wide table planned splits=$rawSplits requestCap=256 serverCap=256 rejected=SCAN_LIMIT_EXCEEDED")
    }

    "reject invalid split caps and limit plus one overflow explicitly" in withWarehouse { fixture =>
      createTwoSnapshotTable(fixture.writerCatalog, "append_records", primaryKey = false)
      fixture.reopenRegistry()

      Vector(0, -1).foreach { invalidCap =>
        fixture.plan(
          "select id from append_records limit 1",
          None,
          requestMaxSplits = invalidCap,
          serverMaxSplits = 256).left.value.code shouldBe "SCAN_LIMIT_EXCEEDED"
      }
      fixture.plan(
        "select id from append_records limit 1",
        None,
        requestMaxSplits = 256,
        serverMaxSplits = 0).left.value.code shouldBe "SCAN_LIMIT_EXCEEDED"

      val physical = fixture.physical("select id from append_records limit 1", None).value.copy(limit = Int.MaxValue)
      new PaimonScanPlanner(fixture.registry, 256)
        .plan(physical, None, 256)
        .left.value.code shouldBe "SCAN_LIMIT_EXCEEDED"
    }

    "map missing aliases tables and snapshots to stable safe codes" in withWarehouse { fixture =>
      createTwoSnapshotTable(fixture.writerCatalog, "append_records", primaryKey = false)
      fixture.reopenRegistry()
      val existing = fixture.physical("select id from append_records limit 1", None).value

      val unknownAlias = existing.copy(table = existing.table.copy(catalog = "unknown-secret-alias"))
      val aliasError = new PaimonScanPlanner(fixture.registry, 256).plan(unknownAlias, None, 256).left.value
      aliasError.code shouldBe "CATALOG_UNAVAILABLE"
      aliasError.message should not include "unknown-secret-alias"

      val missingTable = existing.copy(table = existing.table.copy(table = "missing-secret-table"))
      val tableError = new PaimonScanPlanner(fixture.registry, 256).plan(missingTable, None, 256).left.value
      tableError.code shouldBe "TABLE_NOT_FOUND"
      tableError.message should not include "missing-secret-table"

      Vector(-1L, 999999L).foreach { snapshot =>
        val snapshotError = new PaimonScanPlanner(fixture.registry, 256)
          .plan(existing.copy(requestedSnapshot = Some(snapshot)), None, 256)
          .left.value
        snapshotError.code shouldBe "SNAPSHOT_NOT_FOUND"
        snapshotError.message should not include fixture.warehouse.toString
      }
    }

    "map explicit snapshot storage failures to catalog unavailable" in withWarehouse { fixture =>
      val snapshots = createTwoSnapshotTable(fixture.writerCatalog, "append_records", primaryKey = false)
      fixture.reopenRegistry()
      val snapshotFile = findSnapshotFile(fixture.warehouse, snapshots.firstSnapshot)
      Files.writeString(
        snapshotFile,
        "malformed-snapshot-metadata",
        StandardCharsets.UTF_8,
        StandardOpenOption.TRUNCATE_EXISTING)

      val error = fixture.plan(
        "select id from append_records limit 1",
        Some(snapshots.firstSnapshot)).left.value
      error.code shouldBe "CATALOG_UNAVAILABLE"
      error.message should not include snapshotFile.toString
      error.message should not include "malformed-snapshot-metadata"
    }

    "map predicate materialization failures to internal execution error" in withWarehouse { fixture =>
      createTwoSnapshotTable(fixture.writerCatalog, "append_records", primaryKey = false)
      fixture.reopenRegistry()
      val physical = fixture.physical("select id from append_records where id = 1 limit 1", None).value

      val error = new PaimonScanPlanner(fixture.registry, 256)
        .plan(physical, Some(PlannerFailureFixture.materializationFailure), 256).left.value
      error.code shouldBe "INTERNAL_EXECUTION_ERROR"
      error.message should not include "predicate-secret"
    }

    "reject inconsistent required and output source-index contracts" in withWarehouse { fixture =>
      createTwoSnapshotTable(fixture.writerCatalog, "append_records", primaryKey = false)
      fixture.reopenRegistry()
      val physical = fixture.physical("select id from append_records limit 1", None).value
      val inconsistent = physical.copy(
        outputFields = Vector(OutputField("name", DataTypes.STRING(), sourceIndex = 1)),
        requiredSourceFields = Vector(0))

      new PaimonScanPlanner(fixture.registry, 256)
        .plan(inconsistent, None, 256)
        .left.value.code shouldBe "INTERNAL_EXECUTION_ERROR"
    }
  }

  private final class SnapshotFixture(val firstSnapshot: Long, val secondSnapshot: Long)
  private final class WideTableFixture(val splits: Int, val idsByBucket: Vector[(Int, Int)])

  private final class WarehouseFixture(val warehouse: Path, initialWriterCatalog: Catalog) {
    private var currentRegistry: Option[CatalogRegistry] = None
    val writerCatalog: Catalog = initialWriterCatalog

    def registry: CatalogRegistry = currentRegistry.getOrElse(fail("registry has not been opened"))

    def reopenRegistry(): Unit = {
      currentRegistry.foreach(_.close())
      currentRegistry = Some(CatalogRegistry.create(Vector(CatalogSettings(
        alias = "local",
        metastore = "filesystem",
        warehouse = warehouse.toUri.toString,
        options = Map("cache-enabled" -> "false")))).value)
    }

    def physical(sql: String, snapshot: Option[Long]): Either[EngineError, PhysicalQuery] =
      new SqlPlanner(registry).plan(QueryRequest(
        protocolVersion = "1",
        queryId = identity.queryId,
        attempt = identity.attempt,
        tenantId = "tenant-a",
        catalog = "local",
        database = "default",
        sql = sql,
        snapshot = snapshot,
        limits = QueryLimits(maxRows = 1000, timeoutMillis = 30000L, maxSplits = 1000, parallelism = 4)))

    def plan(
        sql: String,
        snapshot: Option[Long],
        requestMaxSplits: Int = 256,
        serverMaxSplits: Int = 256): Either[EngineError, PlannedScan] =
      physical(sql, snapshot).flatMap { query =>
        compiled(query).flatMap(predicate =>
          new PaimonScanPlanner(registry, serverMaxSplits).plan(query, predicate, requestMaxSplits))
      }

    def close(): Unit = currentRegistry.foreach(_.close())
  }

  private def compiled(query: PhysicalQuery): Either[EngineError, Option[CompiledPredicate]] =
    query.filter match {
      case Some(filter) => new PredicateCompiler().compile(filter, fixtureRowType(query), query.requiredSourceFields).map(Some(_))
      case None         => Right(None)
    }

  private def fixtureRowType(query: PhysicalQuery) =
    query.table.table match {
      case "append_records" | "primary_records" => DataTypes.ROW(
        DataTypes.FIELD(0, "id", DataTypes.INT().notNull()),
        DataTypes.FIELD(1, "name", DataTypes.STRING()))
      case "wide_records" | "limit_records" =>
        DataTypes.ROW(DataTypes.FIELD(0, "id", DataTypes.INT().notNull()))
      case "empty_records" => DataTypes.ROW(
        DataTypes.FIELD(0, "id", DataTypes.INT().notNull()),
        DataTypes.FIELD(1, "name", DataTypes.STRING()))
      case other => throw new IllegalArgumentException(s"unexpected fixture table $other")
    }

  private def createTwoSnapshotTable(catalog: Catalog, tableName: String, primaryKey: Boolean): SnapshotFixture = {
    val schema = Schema.newBuilder()
      .column("id", DataTypes.INT().notNull())
      .column("name", DataTypes.STRING())
      .option("bucket", "1")
      .option("bucket-key", "id")
    if (primaryKey) schema.primaryKey("id")
    catalog.createTable(Identifier.create("default", tableName), schema.build(), false)
    val table = catalog.getTable(Identifier.create("default", tableName))

    if (primaryKey) writeSnapshot(table, Vector(1 -> "old", 2 -> "stable"))
    else writeSnapshot(table, Vector(1 -> "old"))
    val first = table.latestSnapshot().orElseThrow().id()

    if (primaryKey) writeSnapshot(table, Vector(1 -> "new", 3 -> "third"))
    else writeSnapshot(table, Vector(2 -> "new", 3 -> "third"))
    val second = table.latestSnapshot().orElseThrow().id()
    second should be > first
    new SnapshotFixture(first, second)
  }

  private def createWideTable(catalog: Catalog, tableName: String, buckets: Int): Int =
    createWideTableFixture(catalog, tableName, buckets).splits

  private def createWideTableFixture(catalog: Catalog, tableName: String, buckets: Int): WideTableFixture = {
    val schema = Schema.newBuilder()
      .column("id", DataTypes.INT().notNull())
      .option("bucket", buckets.toString)
      .option("bucket-key", "id")
      .option("scan.max-splits-per-task", "1")
      .build()
    catalog.createTable(Identifier.create("default", tableName), schema, false)
    val table = catalog.getTable(Identifier.create("default", tableName))
    val builder = table.newBatchWriteBuilder()
    val write = builder.newWrite()
    val rowsByBucket = mutable.Map.empty[Int, GenericRow]
    var commit: BatchTableCommit = null
    try {
      commit = builder.newCommit()
      var id = 0
      while (rowsByBucket.size < buckets && id < 1000000) {
        val row = GenericRow.of(Int.box(id))
        rowsByBucket.getOrElseUpdate(write.getBucket(row), row)
        id += 1
      }
      rowsByBucket.size shouldBe buckets
      rowsByBucket.toVector.sortBy(_._1).foreach { case (_, row) => write.write(row) }
      commit.commit(write.prepareCommit())
    } finally closeWrite(write, Option(commit))
    new WideTableFixture(
      table.newReadBuilder().newScan().plan().splits().size(),
      rowsByBucket.toVector.sortBy(_._1).map { case (bucket, row) => bucket -> row.getInt(0) })
  }

  private def createEmptyTable(catalog: Catalog, tableName: String): Unit = {
    val schema = Schema.newBuilder()
      .column("id", DataTypes.INT().notNull())
      .column("name", DataTypes.STRING())
      .option("bucket", "1")
      .option("bucket-key", "id")
      .build()
    catalog.createTable(Identifier.create("default", tableName), schema, false)
  }

  private def writeSnapshot(table: Table, rows: Vector[(Int, String)]): Unit = {
    val builder = table.newBatchWriteBuilder()
    val write = builder.newWrite()
    var commit: BatchTableCommit = null
    try {
      commit = builder.newCommit()
      rows.foreach { case (id, name) =>
        write.write(GenericRow.of(Int.box(id), BinaryString.fromString(name)))
      }
      commit.commit(write.prepareCommit())
    } finally closeWrite(write, Option(commit))
  }

  private def closeWrite(write: BatchTableWrite, commit: Option[BatchTableCommit]): Unit = {
    var failure: Throwable = null
    try write.close()
    catch { case error: Throwable => failure = error }
    commit.foreach { acquired =>
      try acquired.close()
      catch {
        case error: Throwable if failure != null => failure.addSuppressed(error)
        case error: Throwable                    => failure = error
      }
    }
    if (failure != null) throw failure
  }

  private def readOutput(scan: PlannedScan): Vector[Vector[Any]] =
    readRequired(scan)
      .filter(row => scan.residual.test(row).fold(error => fail(error.toString), value => value))
      .map(row => scan.outputIndexes.map(row))
      .sortBy(row => row.headOption.map(String.valueOf).getOrElse(""))

  private def readRequired(scan: PlannedScan): Vector[Vector[Any]] = {
    val rows = Vector.newBuilder[Vector[Any]]
    scan.splits.foreach { split =>
      val reader = scan.readBuilder.value.newRead().createReader(split)
      try readBatches(reader, scan.readType, rows)
      finally reader.close()
    }
    rows.result().sortBy(row => row.headOption.map(String.valueOf).getOrElse(""))
  }

  private def readBatches(
      reader: RecordReader[InternalRow],
      rowType: org.apache.paimon.types.RowType,
      rows: scala.collection.mutable.Builder[Vector[Any], Vector[Vector[Any]]]): Unit = {
    var batch = reader.readBatch()
    while (batch != null) {
      try {
        var row = batch.next()
        while (row != null) {
          rows += InternalRowConverter.convert(row, rowType).value
          row = batch.next()
        }
      } finally batch.releaseBatch()
      batch = reader.readBatch()
    }
  }

  private def withWarehouse(test: WarehouseFixture => Unit): Unit = {
    val warehouse = Files.createTempDirectory("paimon-scan-planner-")
    var writerCatalog: Catalog = null
    var fixture: WarehouseFixture = null
    try {
      writerCatalog = filesystemCatalog(warehouse)
      fixture = new WarehouseFixture(warehouse, writerCatalog)
      writerCatalog.createDatabase("default", true)
      test(fixture)
    } finally {
      var failure: Throwable = null
      try if (fixture != null) fixture.close()
      catch { case error: Throwable => failure = error }
      try if (writerCatalog != null) writerCatalog.close()
      catch {
        case error: Throwable if failure != null => failure.addSuppressed(error)
        case error: Throwable                    => failure = error
      }
      try deleteRecursively(warehouse)
      catch {
        case error: Throwable if failure != null => failure.addSuppressed(error)
        case error: Throwable                    => failure = error
      }
      if (failure != null) throw failure
    }
  }

  private def filesystemCatalog(warehouse: Path): Catalog = {
    val options = Options.fromMap(Map(
      "metastore" -> "filesystem",
      "warehouse" -> warehouse.toUri.toString).asJava)
    CatalogFactory.createCatalog(CatalogContext.create(options))
  }

  private def findSnapshotFile(warehouse: Path, snapshotId: Long): Path = {
    val paths = Files.walk(warehouse)
    try paths
      .filter(path => path.getFileName.toString == s"snapshot-$snapshotId")
      .findFirst()
      .orElseThrow(() => new IllegalStateException(s"snapshot file $snapshotId was not found"))
    finally paths.close()
  }

  private def deleteRecursively(root: Path): Unit = {
    if (Files.exists(root)) {
      val paths = Files.walk(root)
      try paths.sorted(java.util.Comparator.reverseOrder()).forEach(path => Files.deleteIfExists(path))
      finally paths.close()
    }
  }
}
