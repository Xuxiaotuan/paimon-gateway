package com.company.paimon.queryserver.paimon

import com.company.paimon.queryserver.config.CatalogSettings
import com.company.paimon.queryserver.plan.{PredicateCompiler, TableRef}
import com.company.paimon.queryserver.protocol.{QueryLimits, QueryRequest}
import com.company.paimon.queryserver.runtime.{PaimonQueryExecutor, PaimonSplitSource}
import com.company.paimon.queryserver.sql.SqlPlanner
import org.apache.paimon.catalog.Identifier
import org.apache.paimon.consumer.{Consumer, ConsumerManager}
import org.apache.paimon.data.{BinaryString, GenericRow}
import org.apache.paimon.schema.Schema
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.types.{DataTypes, RowKind}
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.SystemMaterializer
import org.apache.pekko.stream.scaladsl.Sink
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import spray.json._

import java.io.FileNotFoundException
import java.nio.file.Files
import java.util.UUID
import scala.concurrent.Await
import scala.concurrent.duration._

class TableInspectorAndAnalyticsSpec extends AnyWordSpec with Matchers with BeforeAndAfterAll {
  private implicit val system: ActorSystem = ActorSystem("inspector-analytics-spec")
  private val tempDir = Files.createTempDirectory("pqs-inspector-spec-")

  override protected def afterAll(): Unit = {
    Await.ready(system.terminate(), 10.seconds)
    super.afterAll()
  }

  private def createSampleRegistry(): CatalogRegistry = {
    val warehouse = tempDir.toUri.toString
    val registry = CatalogRegistry.create(Seq(CatalogSettings("lab", "filesystem", warehouse, Map.empty)))
      .fold(e => fail(e.toString), identity)
    val cat = registry.catalog("lab").fold(e => fail(e.toString), identity)
    cat.createDatabase("sales", true)
    val id = Identifier.create("sales", "orders")
    val schema = Schema.newBuilder()
      .column("order_id", DataTypes.BIGINT().notNull())
      .column("status", DataTypes.STRING())
      .column("amount", DataTypes.BIGINT())
      .primaryKey("order_id")
      .option("bucket", "1")
      .option("write-only", "true")
      .build()
    cat.createTable(id, schema, false)
    val tbl = cat.getTable(id).asInstanceOf[FileStoreTable]
    val write = tbl.newBatchWriteBuilder().newWrite()
    val commit = tbl.newBatchWriteBuilder().newCommit()
    try {
      write.write(GenericRow.ofKind(RowKind.INSERT, Long.box(1L), BinaryString.fromString("PAID"), Long.box(100L)))
      write.write(GenericRow.ofKind(RowKind.INSERT, Long.box(2L), BinaryString.fromString("PAID"), Long.box(250L)))
      write.write(GenericRow.ofKind(RowKind.INSERT, Long.box(3L), BinaryString.fromString("PENDING"), Long.box(50L)))
      write.write(GenericRow.ofKind(RowKind.INSERT, Long.box(4L), BinaryString.fromString("SHIPPED"), Long.box(400L)))
      commit.commit(write.prepareCommit())
    } finally {
      write.close()
      commit.close()
    }
    tbl.createTag("v1-audit", 1L)
    new ConsumerManager(tbl.fileIO(), tbl.location()).resetConsumer("lease-1", new Consumer(1L))
    registry
  }

  private def runSqlJson(executor: PaimonQueryExecutor, sql: String): JsObject = {
    val req = QueryRequest(
      protocolVersion = "2",
      queryId = UUID.randomUUID(),
      attempt = 1,
      tenantId = "t1",
      catalog = "lab",
      database = "sales",
      sql = sql,
      snapshot = None,
      limits = QueryLimits(maxRows = 100, timeoutMillis = 15000L, maxSplits = 64, parallelism = 2))
    val handle = Await.result(executor.execute(req), 15.seconds)
    val mat = SystemMaterializer(system).materializer
    val bytes = Await.result(handle.entity.runWith(Sink.fold(org.apache.pekko.util.ByteString.empty)(_ ++ _))(mat), 15.seconds)
    bytes.utf8String.parseJson.asJsObject
  }

  "TableInspector and Analytics Runtime" should {
    "inspect snapshots, L0 files, tags, and consumers on a real Paimon table" in {
      val registry = createSampleRegistry()
      try {
        val inspector = new TableInspector(registry)
        val report = inspector.inspect(TableRef("lab", "sales", "orders")).fold(e => fail(e.toString), identity)
        report.latestSnapshotId shouldBe Some(1L)
        report.l0FileCount shouldBe 1
        report.totalFileCount shouldBe 1
        report.tags.map(_.tagName) shouldBe Vector("v1-audit")
        report.consumers.map(_.consumerId) shouldBe Vector("lease-1")
        report.recentSnapshots.size shouldBe 1

        val executor = PaimonQueryExecutor(
          new SqlPlanner(registry),
          registry,
          new PredicateCompiler,
          new PaimonScanPlanner(registry, 64))

        // 1) ORDER BY ... DESC LIMIT 2
        val top2 = runSqlJson(executor, "SELECT order_id, amount FROM orders ORDER BY amount DESC LIMIT 2")
        top2.fields("truncated") shouldBe JsBoolean(true)
        top2.fields("rows") shouldBe JsArray(
          JsArray(JsNumber(4), JsNumber(400)),
          JsArray(JsNumber(2), JsNumber(250)))

        // 2) Global COUNT(*) and SUM(amount)
        val globalAgg = runSqlJson(executor, "SELECT COUNT(*) AS cnt, SUM(amount) AS total FROM orders")
        globalAgg.fields("rows") shouldBe JsArray(JsArray(JsNumber(4), JsNumber(800)))

        // 3) GROUP BY status with ORDER BY total DESC
        val grouped = runSqlJson(
          executor,
          "SELECT status, COUNT(*) AS cnt, SUM(amount) AS total FROM orders GROUP BY status ORDER BY total DESC LIMIT 10")
        grouped.fields("rows") shouldBe JsArray(
          JsArray(JsString("SHIPPED"), JsNumber(1), JsNumber(400)),
          JsArray(JsString("PAID"), JsNumber(2), JsNumber(350)),
          JsArray(JsString("PENDING"), JsNumber(1), JsNumber(50)))
      } finally registry.close()
    }

    "classify FileNotFoundException and NoSuchKey as SNAPSHOT_EXPIRED" in {
      PaimonSplitSource.isSnapshotExpired(new FileNotFoundException("missing.parquet")) shouldBe true
      PaimonSplitSource.isSnapshotExpired(new RuntimeException("S3 error: NoSuchKey")) shouldBe true
      PaimonSplitSource.isSnapshotExpired(new IllegalStateException("unrelated error")) shouldBe false
    }
  }
}
