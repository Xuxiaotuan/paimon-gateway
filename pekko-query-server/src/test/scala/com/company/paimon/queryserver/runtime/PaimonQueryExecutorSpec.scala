package com.company.paimon.queryserver.runtime

import com.company.paimon.queryserver.paimon.{CatalogRegistry, PaimonScanPlanner, PlannedScan}
import com.company.paimon.queryserver.plan.{OutputField, PhysicalQuery, PredicateCompiler, RowPredicate, TableRef}
import com.company.paimon.queryserver.protocol.{EngineError, QueryIdentity, QueryLimits, QueryRequest}
import com.company.paimon.queryserver.config.E2eReadHookSettings
import com.company.paimon.queryserver.runtime.PaimonSplitSourceSpec.{ReadersFixture, _}
import com.company.paimon.queryserver.sql.SqlPlanner
import org.apache.pekko.{Done, NotUsed}
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.apache.pekko.stream.testkit.scaladsl.TestSink
import org.apache.pekko.util.ByteString
import org.apache.paimon.data.{BinaryString, GenericRow}
import org.apache.paimon.types.{DataTypes, RowType}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.nio.file.{Files, Path}
import java.util.{Comparator, UUID}
import java.util.concurrent.{ConcurrentLinkedQueue, TimeUnit, TimeoutException}
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._

class PaimonQueryExecutorSpec extends AnyWordSpec with Matchers with Eventually with BeforeAndAfterAll {
  private implicit val system: ActorSystem = ActorSystem("paimon-query-executor-spec")
  private implicit val executionContext: ExecutionContext = system.dispatcher

  override protected def afterAll(): Unit = {
    Await.result(system.terminate(), 5.seconds)
    super.afterAll()
  }

  "PaimonQueryExecutor" should {
    "wire residual filtering, output projection, and exact JSON metadata" in {
      val rowType = DataTypes.ROW(
        DataTypes.FIELD(0, "id", DataTypes.INT()),
        DataTypes.FIELD(1, "name", DataTypes.STRING()))
      val fixture = ReadersFixture(Vector(Vector(
        GenericRow.of(Int.box(1), BinaryString.fromString("skip")),
        GenericRow.of(Int.box(2), BinaryString.fromString("keep")))), rowType)
      val residual = new RowPredicate {
        override def test(row: Vector[Any]): Either[EngineError, Boolean] = Right(row.head == 2)
      }
      val query = physical(
        limit = 10,
        outputFields = Vector(OutputField("name", DataTypes.STRING(), sourceIndex = 1)),
        requiredSourceFields = Vector(0, 1))
      val scan = fixture.scan.copy(residual = residual, outputIndexes = Vector(1))
      val handle = execute(query, scan, request(maxRows = 10))

      entityBody(handle.entity) shouldBe
        """{"columns":["name"],"types":["STRING"],"rows":[["keep"]],"truncated":false}"""
      fixture.readerCloses.get() shouldBe 1
    }

    "take maxRows plus one globally, mark truncation, and close readers on the limit" in {
      val fixture = ReadersFixture(Vector(Vector.tabulate(20)(index => GenericRow.of(Int.box(index)))))
      val query = physical(limit = 2)
      val handle = execute(query, fixture.scan, request(maxRows = 10))

      entityBody(handle.entity) shouldBe
        """{"columns":["id"],"types":["INT"],"rows":[[0],[1]],"truncated":true}"""
      eventually {
        fixture.readerCloses.get() shouldBe 1
        fixture.batchReleases.get() shouldBe 1
      }
      fixture.nextCalls.get() should be <= 4
    }

    "stop encoding when the request result-byte budget is exhausted" in {
      val fixture = ReadersFixture(Vector(Vector(
        GenericRow.of(BinaryString.fromString("x" * 200)))), DataTypes.ROW(
        DataTypes.FIELD(0, "value", DataTypes.STRING())))
      val query = physical(
        limit = 1,
        outputFields = Vector(OutputField("value", DataTypes.STRING(), sourceIndex = 0)))

      val failure = intercept[EngineExecutionException] {
        entityBody(execute(query, fixture.scan, request(maxRows = 1, maxResultBytes = 64)).entity)
      }

      failure.error shouldBe EngineError.scanLimitExceeded("Preview result exceeds configured byte limit")
      eventually(fixture.readerCloses.get() shouldBe 1)
    }

    "close active readers when the completion timeout fails a slow consumer" in {
      val fixture = ReadersFixture(Vector(Vector.tabulate(20)(index => GenericRow.of(Int.box(index)))))
      val handle = execute(physical(limit = 20), fixture.scan, request(maxRows = 20, timeoutMillis = 150))
      val probe = handle.entity.runWith(TestSink.probe[ByteString])

      probe.request(2)
      probe.expectNext()
      probe.expectNext()
      eventually {
        fixture.activeReaders.get() shouldBe 1
      }

      val failure = probe.expectError()
      failure.getClass.getSimpleName should include("Timeout")
      eventually {
        fixture.readerCloses.get() shouldBe 1
        fixture.batchReleases.get() shouldBe 1
      }
    }

    "abort a materialized entity with a safe cancellation failure after closing active readers" in {
      val fixture = ReadersFixture(Vector(Vector.tabulate(20)(index => GenericRow.of(Int.box(index)))))
      val handle = execute(physical(limit = 20), fixture.scan, request(maxRows = 20))
      val probe = handle.entity.runWith(TestSink.probe[ByteString])

      probe.request(2)
      val partialBody = probe.expectNext().utf8String + probe.expectNext().utf8String
      eventually {
        fixture.activeReaders.get() shouldBe 1
      }

      val cancellation = handle.cancel()
      assertCancellation(probe.expectError())
      Await.result(cancellation, 3.seconds) shouldBe Done
      partialBody should not include "\"truncated\":"
      fixture.readerCloses.get() shouldBe 1
      fixture.batchReleases.get() shouldBe 1
    }

    "abort a pre-cancelled entity with a safe failure without opening a reader" in {
      val fixture = ReadersFixture(Vector(Vector(GenericRow.of(Int.box(1)))))
      val handle = execute(physical(limit = 1), fixture.scan, request(maxRows = 1))
      val chunks = new ConcurrentLinkedQueue[ByteString]()

      Await.result(handle.cancel(), 3.seconds) shouldBe Done
      val failure = intercept[EngineExecutionException] {
        Await.result(handle.entity.runForeach(chunks.add), 3.seconds)
      }
      assertCancellation(failure)
      chunks.asScala.iterator.map(_.utf8String).mkString should not include "\"truncated\":false}"
      fixture.newReadCalls.get() shouldBe 0
      fixture.readerCloses.get() shouldBe 0
    }

    "retain admission while createReader is opening and cancel only after the returned reader closes" in {
      val identity = QueryIdentity(UUID.randomUUID(), 1)
      val fixture = ReadersFixture(
        Vector(Vector(GenericRow.of(Int.box(1)))),
        blockFirstCreate = true)
      val handle = execute(
        physical(limit = 1, identity = identity),
        fixture.scan,
        request(maxRows = 1, identity = identity))
      val registry = new QueryRegistry(1)
      val reservation = accepted(registry.reserve(identity))
      registry.attach(reservation, handle) shouldBe true
      val watched = handle.entity.watchTermination() { (_, terminated) =>
        terminated.onComplete(_ => registry.release(reservation))
        NotUsed
      }
      val probe = watched.runWith(TestSink.probe[ByteString])
      probe.request(10)
      probe.expectNext()
      fixture.firstCreateEntered.await(3, TimeUnit.SECONDS) shouldBe true

      val cancellation = registry.cancel(identity)
      try {
        intercept[TimeoutException] {
          Await.result(cancellation, 250.millis)
        }
        registry.activeCount shouldBe 1
        fixture.readerCloseAttempts.get() shouldBe 0
      } finally fixture.releaseFirstCreate.countDown()

      assertCancellation(probe.expectError())
      Await.result(cancellation, 3.seconds) shouldBe true
      eventually {
        fixture.readerCloseAttempts.get() shouldBe 1
        fixture.activeReaders.get() shouldBe 0
        registry.activeCount shouldBe 0
      }
    }

    "keep registry drain pending until an opening reader is returned and closed" in {
      val identity = QueryIdentity(UUID.randomUUID(), 1)
      val fixture = ReadersFixture(
        Vector(Vector(GenericRow.of(Int.box(1)))),
        blockFirstCreate = true)
      val handle = execute(
        physical(limit = 1, identity = identity),
        fixture.scan,
        request(maxRows = 1, identity = identity))
      val registry = new QueryRegistry(1)
      val reservation = accepted(registry.reserve(identity))
      registry.attach(reservation, handle) shouldBe true
      val watched = handle.entity.watchTermination() { (_, terminated) =>
        terminated.onComplete(_ => registry.release(reservation))
        NotUsed
      }
      val probe = watched.runWith(TestSink.probe[ByteString])
      probe.request(10)
      probe.expectNext()
      fixture.firstCreateEntered.await(3, TimeUnit.SECONDS) shouldBe true

      val draining = registry.drain()
      try {
        intercept[TimeoutException] {
          Await.result(draining, 250.millis)
        }
        registry.reserve(QueryIdentity(UUID.randomUUID(), 1)) shouldBe ReservationResult.Overloaded
        fixture.readerCloseAttempts.get() shouldBe 0
      } finally fixture.releaseFirstCreate.countDown()

      assertCancellation(probe.expectError())
      Await.result(draining, 3.seconds) shouldBe Done
      fixture.readerCloseAttempts.get() shouldBe 1
      fixture.activeReaders.get() shouldBe 0
      registry.activeCount shouldBe 0
    }

    "release QueryRegistry admission on completion, timeout, and cancellation without stale-token races" in {
      verifyRegistryCleanup(TerminalMode.Completion)
      verifyRegistryCleanup(TerminalMode.Timeout)
      verifyRegistryCleanup(TerminalMode.Cancellation)
    }

    "surface planning errors through the typed execution failure" in {
      val expected = EngineError.internal("planned failure")
      val executor = new PaimonQueryExecutor(_ => Left(expected))

      val failure = intercept[EngineExecutionException] {
        Await.result(executor.execute(request()), 3.seconds)
      }

      failure.error shouldBe expected
    }

    "retain an unexpected planning defect as the typed failure cause" in {
      val expected = new IllegalStateException("planner-secret-must-not-leak")
      val executor = new PaimonQueryExecutor(_ => throw expected)

      val failure = intercept[EngineExecutionException] {
        Await.result(executor.execute(request()), 3.seconds)
      }

      failure.error shouldBe EngineError.internal("Query execution could not be prepared")
      failure.getCause shouldBe expected
      failure.getMessage should not include expected.getMessage
    }

    "compose the current SQL predicate and scan planners without changing their interfaces" in {
      val registry = CatalogRegistry.create(Vector.empty).value
      try {
        val executor = PaimonQueryExecutor(
          new SqlPlanner(registry),
          registry,
          new PredicateCompiler,
          new PaimonScanPlanner(registry, serverMaxSplits = 256))

        val failure = intercept[EngineExecutionException] {
          Await.result(executor.execute(request()), 3.seconds)
        }

        failure.error.code shouldBe "CATALOG_UNAVAILABLE"
      } finally registry.close()
    }

    "signal and hold only the designated E2E Paimon row stream until cancellation closes it" in {
      val signalDirectory = Files.createTempDirectory("paimon-e2e-read-hook-")
      val identity = QueryIdentity(UUID.randomUUID(), 1)
      val marker = signalDirectory.resolve(s"${identity.queryId}-${identity.attempt}.active")
      val fixture = ReadersFixture(Vector(Vector.tabulate(20)(index => GenericRow.of(Int.box(index)))))
      val hook = new E2eReadHook(E2eReadHookSettings(
        enabled = true,
        confirmation = E2eReadHookSettings.RequiredConfirmation,
        tenantId = "task-10-e2e",
        table = "wide_records",
        rowDelayMillis = 5000,
        signalDirectory = signalDirectory.toString))
      val executor = new PaimonQueryExecutor(
        _ => Right(physical(limit = 20, identity = identity, table = "wide_records") -> fixture.scan),
        hook)
      val handle = Await.result(executor.execute(request(
        maxRows = 20,
        identity = identity,
        tenantId = "task-10-e2e")), 3.seconds)
      val probe = handle.entity.runWith(TestSink.probe[ByteString])

      try {
        probe.request(100)
        eventually(Files.isRegularFile(marker) shouldBe true)
        probe.expectNext().utf8String should include("\"rows\":[")
        probe.expectNext().utf8String shouldBe "[0]"
        probe.expectNoMessage(250.millis)

        val cancelled = handle.cancel()
        assertCancellation(probe.expectError())
        Await.result(cancelled, 3.seconds) shouldBe Done
        eventually(Files.exists(marker) shouldBe false)
        fixture.readerCloses.get() shouldBe 1
      } finally deleteRecursively(signalDirectory)
    }

    "leave production and non-designated streams unmodified with no active signal" in {
      val signalDirectory = Files.createTempDirectory("paimon-disabled-e2e-read-hook-")
      val fixture = ReadersFixture(Vector(Vector(GenericRow.of(Int.box(1)))))
      val hook = new E2eReadHook(E2eReadHookSettings(
        enabled = false,
        confirmation = "",
        tenantId = "",
        table = "",
        rowDelayMillis = 0,
        signalDirectory = ""))
      val executor = new PaimonQueryExecutor(_ => Right(physical(limit = 1) -> fixture.scan), hook)

      try {
        val handle = Await.result(executor.execute(request(maxRows = 1)), 3.seconds)
        entityBody(handle.entity) should include("\"rows\":[[1]]")
        val files = Files.list(signalDirectory)
        try files.count() shouldBe 0L
        finally files.close()
      } finally deleteRecursively(signalDirectory)
    }
  }

  private def verifyRegistryCleanup(mode: TerminalMode): Unit = {
    val identity = QueryIdentity(UUID.randomUUID(), 1)
    val timeout = if (mode == TerminalMode.Timeout) 100L else 3000L
    val fixture = ReadersFixture(Vector(Vector.tabulate(20)(index => GenericRow.of(Int.box(index)))))
    val query = physical(limit = 20, identity = identity)
    val queryRequest = request(maxRows = 20, timeoutMillis = timeout, identity = identity)
    val handle = execute(query, fixture.scan, queryRequest)
    val registry = new QueryRegistry(1)
    val reservation = accepted(registry.reserve(identity))
    registry.attach(reservation, handle) shouldBe true
    val watched = handle.entity.watchTermination() { (_, terminated) =>
      terminated.onComplete(_ => registry.release(reservation))
      NotUsed
    }
    val probe = watched.runWith(TestSink.probe[ByteString])

    registry.reserve(QueryIdentity(UUID.randomUUID(), 1)) shouldBe ReservationResult.Overloaded
    mode match {
      case TerminalMode.Completion =>
        probe.request(100)
      case TerminalMode.Timeout =>
        probe.request(2)
        probe.expectNext()
        probe.expectNext()
        probe.expectError()
      case TerminalMode.Cancellation =>
        probe.request(2)
        probe.expectNext()
        probe.expectNext()
        Await.result(registry.cancel(identity), 3.seconds) shouldBe true
        probe.cancel()
    }

    eventually {
      registry.activeCount shouldBe 0
      fixture.activeReaders.get() shouldBe 0
    }
    val replacement = accepted(registry.reserve(identity))
    registry.release(reservation)
    registry.activeCount shouldBe 1
    registry.release(replacement)
  }

  private def execute(
      query: PhysicalQuery,
      scan: PlannedScan,
      queryRequest: QueryRequest): QueryHandle =
    Await.result(new PaimonQueryExecutor(_ => Right(query -> scan)).execute(queryRequest), 3.seconds)

  private def entityBody(entity: Source[ByteString, _]): String = {
    val chunks = mutable.ArrayBuffer.empty[ByteString]
    Await.result(entity.runForeach(chunks += _), 3.seconds)
    chunks.iterator.map(_.utf8String).mkString
  }

  private def assertCancellation(failure: Throwable): Unit = {
    failure shouldBe a[EngineExecutionException]
    val executionFailure = failure.asInstanceOf[EngineExecutionException]
    executionFailure.error shouldBe EngineError.internal("Query execution was cancelled")
    executionFailure.getMessage shouldBe "Query execution was cancelled"
  }

  private def physical(
      limit: Int,
      identity: QueryIdentity = QueryIdentity(UUID.randomUUID(), 1),
      outputFields: Vector[OutputField] = Vector(OutputField("id", DataTypes.INT(), sourceIndex = 0)),
      requiredSourceFields: Vector[Int] = Vector(0),
      table: String = "records"): PhysicalQuery =
    PhysicalQuery(
      identity = identity,
      table = TableRef("local", "default", table),
      outputFields = outputFields,
      filter = None,
      requiredSourceFields = requiredSourceFields,
      limit = limit,
      requestedSnapshot = None)

  private def request(
      maxRows: Int = 1000,
      timeoutMillis: Long = 3000L,
      identity: QueryIdentity = QueryIdentity(UUID.randomUUID(), 1),
      tenantId: String = "tenant-a",
      maxResultBytes: Long = 2097152L): QueryRequest =
    QueryRequest(
      protocolVersion = "2",
      queryId = identity.queryId,
      attempt = identity.attempt,
      tenantId = tenantId,
      catalog = "local",
      database = "default",
      sql = "select id from records",
      snapshot = None,
      limits = QueryLimits(
        maxRows, timeoutMillis, maxSplits = 256, parallelism = 2, maxResultBytes = maxResultBytes))

  private def deleteRecursively(root: Path): Unit = {
    if (Files.exists(root)) {
      val paths = Files.walk(root)
      try paths.sorted(Comparator.reverseOrder()).forEach(Files.delete)
      finally paths.close()
    }
  }

  private def accepted(result: ReservationResult): QueryReservation = result match {
    case ReservationResult.Accepted(reservation) => reservation
    case other                                   => fail(s"expected accepted reservation, got $other")
  }

  private sealed trait TerminalMode

  private object TerminalMode {
    case object Completion extends TerminalMode
    case object Timeout extends TerminalMode
    case object Cancellation extends TerminalMode
  }
}
