package com.company.paimon.queryserver.runtime

import com.company.paimon.queryserver.paimon.PlannedScan
import com.company.paimon.queryserver.plan.RowPredicate
import com.company.paimon.queryserver.protocol.EngineError
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.{Keep, Sink}
import org.apache.pekko.stream.testkit.scaladsl.TestSink
import org.apache.paimon.data.{GenericRow, InternalRow}
import org.apache.paimon.reader.RecordReader
import org.apache.paimon.table.source.{ReadBuilder, Split, TableRead}
import org.apache.paimon.types.{DataTypes, RowType}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.concurrent.Await
import scala.concurrent.duration._

class PaimonSplitSourceSpec extends AnyWordSpec with Matchers with Eventually with BeforeAndAfterAll {
  import PaimonSplitSourceSpec._

  private implicit val system: ActorSystem = ActorSystem("paimon-split-source-spec")

  override protected def afterAll(): Unit = {
    Await.result(system.terminate(), 5.seconds)
    super.afterAll()
  }

  "PaimonSplitSource" should {
    "let downstream demand bound reader pulls and convert rows before the next pull" in {
      val fixture = ReadersFixture(Vector(Vector.tabulate(100)(index => GenericRow.of(Int.box(index + 1)))))
      val source = PaimonSplitSource.create(fixture.scan, parallelism = 1).value
      val probe = source.runWith(TestSink.probe[Vector[Any]])

      probe.ensureSubscription().expectNoMessage(150.millis)
      fixture.nextCalls.get() shouldBe 0

      probe.request(1).expectNext(Vector[Any](1))
      fixture.nextCalls.get() should be <= 3
      probe.expectNoMessage(150.millis)

      probe.cancel()
      eventually {
        fixture.readerCloses.get() shouldBe 1
        fixture.batchReleases.get() shouldBe 1
      }
      fixture.pullThreads.asScala should not be empty
      all(fixture.pullThreads.asScala) should include("pekko-query-server.blocking-dispatcher")
    }

    "open no more than configured parallelism and close every reader on completion" in {
      val fixture = ReadersFixture(Vector.fill(6)(Vector.tabulate(4)(index => GenericRow.of(Int.box(index)))))
      val rows = mutable.ArrayBuffer.empty[Vector[Any]]

      Await.result(
        PaimonSplitSource.create(fixture.scan, parallelism = 2).value.runForeach(rows += _),
        5.seconds)

      rows.size shouldBe 24
      fixture.maxActiveReaders.get() should be <= 2
      fixture.readerCloses.get() shouldBe 6
      fixture.batchReleases.get() shouldBe 6
      fixture.activeReaders.get() shouldBe 0
    }

    "serialize shared-builder reader creation while leaving reader execution parallel" in {
      val fixture = ReadersFixture(
        Vector.fill(2)(Vector(GenericRow.of(Int.box(1)))),
        blockFirstCreate = true)
      val running = PaimonSplitSource.create(fixture.scan, parallelism = 2).value.runWith(Sink.ignore)

      fixture.firstCreateEntered.await(3, TimeUnit.SECONDS) shouldBe true
      try {
        fixture.secondCreateEntered.await(250, TimeUnit.MILLISECONDS) shouldBe false
        fixture.maxActiveCreations.get() shouldBe 1
      } finally fixture.releaseFirstCreate.countDown()

      Await.result(running, 3.seconds)
      fixture.readerCloses.get() shouldBe 2
    }

    "wrap reader creation failures and fail tracked completion without leaking third-party text" in {
      val fixture = ReadersFixture(
        Vector(Vector(GenericRow.of(Int.box(1)))),
        failures = ReaderFailures(create = true))
      val (closed, streamed) = PaimonSplitSource.create(fixture.scan, parallelism = 1).value
        .toMat(Sink.ignore)(Keep.both).run()

      assertSafeFailure(streamed, "Paimon split reader could not be opened")
      assertSafeFailure(closed, "Paimon split reader could not be opened")
      fixture.readerCloseAttempts.get() shouldBe 0
    }

    "wrap readBatch and next failures while still closing acquired resources" in {
      Vector(
        ReaderFailures(readBatch = true),
        ReaderFailures(next = true)).foreach { failures =>
        val fixture = ReadersFixture(
          Vector(Vector(GenericRow.of(Int.box(1)))),
          failures = failures)
        val (closed, streamed) = PaimonSplitSource.create(fixture.scan, parallelism = 1).value
          .toMat(Sink.ignore)(Keep.both).run()

        assertSafeFailure(streamed, "Paimon split reader could not read data")
        Await.result(closed, 3.seconds) shouldBe org.apache.pekko.Done
        fixture.readerCloseAttempts.get() shouldBe 1
        fixture.activeReaders.get() shouldBe 0
      }
    }

    "fail tracked completion safely for batch-release and reader-close failures with best-effort cleanup" in {
      Vector(
        ReaderFailures(releaseBatch = true),
        ReaderFailures(closeReader = true)).foreach { failures =>
        val fixture = ReadersFixture(
          Vector(Vector(GenericRow.of(Int.box(1)))),
          failures = failures)
        val (closed, streamed) = PaimonSplitSource.create(fixture.scan, parallelism = 1).value
          .toMat(Sink.ignore)(Keep.both).run()

        assertSafeFailure(streamed, "Paimon split reader could not be closed")
        assertSafeFailure(closed, "Paimon split reader could not be closed")
        fixture.readerCloseAttempts.get() shouldBe 1
        fixture.activeReaders.get() shouldBe 0
      }
    }

    "close the batch and reader when row conversion fails" in {
      val fixture = ReadersFixture(
        Vector(Vector(GenericRow.of("not-an-int"))),
        rowType = IntRowType)

      val failure = intercept[EngineExecutionException] {
        Await.result(PaimonSplitSource.create(fixture.scan, parallelism = 1).value.runWith(Sink.ignore), 3.seconds)
      }

      failure.error.code shouldBe "INTERNAL_EXECUTION_ERROR"
      eventually {
        fixture.readerCloses.get() shouldBe 1
        fixture.batchReleases.get() shouldBe 1
      }
    }

    "fail the stream when residual evaluation returns Left" in {
      val residualError = EngineError.internal("residual evaluation failed")
      val fixture = ReadersFixture(
        Vector(Vector(GenericRow.of(Int.box(1)))),
        residual = new RowPredicate {
          override def test(row: Vector[Any]): Either[EngineError, Boolean] = Left(residualError)
        })

      val failure = intercept[EngineExecutionException] {
        Await.result(PaimonSplitSource.create(fixture.scan, parallelism = 1).value.runWith(Sink.ignore), 3.seconds)
      }

      failure.error shouldBe residualError
      eventually {
        fixture.readerCloses.get() shouldBe 1
        fixture.batchReleases.get() shouldBe 1
      }
    }

    "return an empty source for the no-snapshot state without touching a builder" in {
      val scan = PlannedScan(None, IntRowType, None, Vector.empty, MatchAll, Vector(0))

      Await.result(PaimonSplitSource.create(scan, parallelism = 1).value.runWith(Sink.ignore), 3.seconds)
    }

    "return an empty source for predicate-pruned Some/Some state without touching the builder" in {
      val fixture = ReadersFixture(Vector.empty)

      Await.result(PaimonSplitSource.create(fixture.scan, parallelism = 1).value.runWith(Sink.ignore), 3.seconds)

      fixture.newReadCalls.get() shouldBe 0
    }

    "reject every malformed PlannedScan option and split state" in {
      val split = TestSplit(0)
      val builder = ReadersFixture(Vector.empty).builder
      val malformed = Vector(
        PlannedScan(Some(1L), IntRowType, None, Vector.empty, MatchAll, Vector(0)),
        PlannedScan(None, IntRowType, Some(builder), Vector.empty, MatchAll, Vector(0)),
        PlannedScan(None, IntRowType, None, Vector(split), MatchAll, Vector(0)),
        PlannedScan(Some(1L), IntRowType, None, Vector(split), MatchAll, Vector(0)),
        PlannedScan(None, IntRowType, Some(builder), Vector(split), MatchAll, Vector(0)))

      malformed.foreach { scan =>
        val error = PaimonSplitSource.create(scan, parallelism = 1).leftValue
        error.code shouldBe "INTERNAL_EXECUTION_ERROR"
      }
    }

    "reject non-positive parallelism before opening a reader" in {
      val fixture = ReadersFixture(Vector(Vector(GenericRow.of(Int.box(1)))))

      Vector(0, -1).foreach { parallelism =>
        PaimonSplitSource.create(fixture.scan, parallelism).leftValue.code shouldBe "INTERNAL_EXECUTION_ERROR"
      }
      fixture.newReadCalls.get() shouldBe 0
    }
  }

  private def assertSafeFailure(future: scala.concurrent.Future[_], message: String): Unit = {
    val failure = intercept[EngineExecutionException] {
      Await.result(future, 3.seconds)
    }
    failure.error shouldBe EngineError.internal(message)
    failure.getMessage shouldBe message
    throwableMessages(failure).mkString(" ") should not include ThirdPartySecret
  }

  private def throwableMessages(error: Throwable): Vector[String] =
    Vector(Option(error.getMessage).getOrElse("")) ++
      Option(error.getCause).toVector.flatMap(throwableMessages) ++
      error.getSuppressed.toVector.flatMap(throwableMessages)
}

object PaimonSplitSourceSpec {
  val IntRowType: RowType = DataTypes.ROW(DataTypes.FIELD(0, "id", DataTypes.INT()))

  object MatchAll extends RowPredicate {
    override def test(row: Vector[Any]): Either[EngineError, Boolean] = Right(true)
  }

  final case class TestSplit(id: Int) extends Split {
    override def rowCount(): Long = 0L
  }

  val ThirdPartySecret = "third-party-secret-/warehouse/credential"

  final case class ReaderFailures(
      create: Boolean = false,
      readBatch: Boolean = false,
      next: Boolean = false,
      releaseBatch: Boolean = false,
      closeReader: Boolean = false)

  final case class ReadersFixture(
      rowsBySplit: Vector[Vector[InternalRow]],
      rowType: RowType = IntRowType,
      residual: RowPredicate = MatchAll,
      failures: ReaderFailures = ReaderFailures(),
      blockFirstCreate: Boolean = false) {
    val nextCalls = new AtomicInteger(0)
    val newReadCalls = new AtomicInteger(0)
    val createReaderCalls = new AtomicInteger(0)
    val activeCreations = new AtomicInteger(0)
    val maxActiveCreations = new AtomicInteger(0)
    val readerCloses = new AtomicInteger(0)
    val readerCloseAttempts = new AtomicInteger(0)
    val batchReleases = new AtomicInteger(0)
    val batchReleaseAttempts = new AtomicInteger(0)
    val activeReaders = new AtomicInteger(0)
    val maxActiveReaders = new AtomicInteger(0)
    val pullThreads = new ConcurrentLinkedQueue[String]()
    val firstCreateEntered = new CountDownLatch(1)
    val secondCreateEntered = new CountDownLatch(1)
    val releaseFirstCreate = new CountDownLatch(1)
    val splits: Vector[Split] = rowsBySplit.indices.map(TestSplit.apply).toVector

    private val rows = splits.zip(rowsBySplit).toMap

    val builder: ReadBuilder = interfaceProxy(classOf[ReadBuilder]) { (method, _) =>
      method.getName match {
        case "newRead" =>
          newReadCalls.incrementAndGet()
          tableRead
        case "readType"  => rowType
        case "tableName" => "instrumented"
        case "toString"  => "InstrumentedReadBuilder"
        case "hashCode"  => Int.box(System.identityHashCode(this))
        case "equals"    => Boolean.box(false)
        case other         => throw new AssertionError(s"ReadBuilder was mutated through $other")
      }
    }

    val scan: PlannedScan = PlannedScan(
      snapshotId = Some(1L),
      readType = rowType,
      readBuilder = Some(builder),
      splits = splits,
      residual = residual,
      outputIndexes = Vector(0))

    private def tableRead: TableRead = interfaceProxy(classOf[TableRead]) { (method, args) =>
      method.getName match {
        case "createReader" if args != null && args.length == 1 && args(0).isInstanceOf[Split] =>
          val split = args(0).asInstanceOf[Split]
          val call = createReaderCalls.incrementAndGet()
          val active = activeCreations.incrementAndGet()
          maxActiveCreations.accumulateAndGet(active, Math.max)
          try {
            if (call == 1) {
              firstCreateEntered.countDown()
              if (blockFirstCreate && !releaseFirstCreate.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("timed out waiting to release reader creation")
              }
            } else if (call == 2) secondCreateEntered.countDown()
            if (failures.create) throw new IllegalStateException(ThirdPartySecret)
            new InstrumentedReader(rows(split), this)
          } finally activeCreations.decrementAndGet()
        case "toString" => "InstrumentedTableRead"
        case other        => throw new AssertionError(s"Unexpected TableRead call: $other")
      }
    }
  }

  final class InstrumentedReader(rows: Vector[InternalRow], fixture: ReadersFixture)
      extends RecordReader[InternalRow] {
    private val closed = new AtomicBoolean(false)
    private var batchCreated = false

    val active = fixture.activeReaders.incrementAndGet()
    fixture.maxActiveReaders.accumulateAndGet(active, Math.max)

    override def readBatch(): RecordReader.RecordIterator[InternalRow] = {
      if (fixture.failures.readBatch) throw new IllegalStateException(ThirdPartySecret)
      else if (batchCreated) null
      else {
        batchCreated = true
        new RecordReader.RecordIterator[InternalRow] {
          private var index = 0
          private val released = new AtomicBoolean(false)

          override def next(): InternalRow = {
            fixture.pullThreads.add(Thread.currentThread().getName)
            fixture.nextCalls.incrementAndGet()
            if (fixture.failures.next) throw new IllegalStateException(ThirdPartySecret)
            else if (index >= rows.size) null
            else {
              val row = rows(index)
              index += 1
              row
            }
          }

          override def releaseBatch(): Unit = {
            if (released.compareAndSet(false, true)) {
              fixture.batchReleaseAttempts.incrementAndGet()
              if (fixture.failures.releaseBatch) throw new IllegalStateException(ThirdPartySecret)
              fixture.batchReleases.incrementAndGet()
            }
          }
        }
      }
    }

    override def close(): Unit = {
      if (closed.compareAndSet(false, true)) {
        fixture.readerCloseAttempts.incrementAndGet()
        try {
          if (fixture.failures.closeReader) throw new IllegalStateException(ThirdPartySecret)
          fixture.readerCloses.incrementAndGet()
        } finally fixture.activeReaders.decrementAndGet()
      }
    }
  }

  private def interfaceProxy[T](interface: Class[T])(
      handler: (Method, Array[AnyRef]) => Any): T =
    Proxy.newProxyInstance(
      interface.getClassLoader,
      Array(interface),
      new InvocationHandler {
        override def invoke(proxy: Any, method: Method, args: Array[AnyRef]): AnyRef =
          handler(method, args).asInstanceOf[AnyRef]
      }).asInstanceOf[T]

  implicit final class EitherAssertions[A](private val result: Either[EngineError, A]) extends AnyVal {
    def value: A = result.fold(error => throw new AssertionError(error.toString), identity)
    def leftValue: EngineError = result.fold(identity, value => throw new AssertionError(s"expected Left, got $value"))
  }
}
