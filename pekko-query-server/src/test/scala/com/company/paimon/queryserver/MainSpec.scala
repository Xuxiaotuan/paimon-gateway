package com.company.paimon.queryserver

import com.company.paimon.queryserver.config.{CatalogSettings, ServerSettings}
import com.company.paimon.queryserver.protocol.QueryIdentity
import com.company.paimon.queryserver.runtime.{QueryHandle, QueryRegistry, ReservationResult}
import com.typesafe.config.ConfigFactory
import org.apache.pekko.{Done, NotUsed}
import org.apache.pekko.actor.{ActorSystem, CoordinatedShutdown}
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.util.ByteString
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.net.{InetAddress, ServerSocket}
import java.nio.file.{Files, Path}
import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future, Promise}

class MainSpec extends AnyWordSpec with Matchers with Eventually with BeforeAndAfterAll {
  private implicit val system: ActorSystem = ActorSystem("main-spec")
  private implicit val executionContext: ExecutionContext = system.dispatcher

  override protected def afterAll(): Unit = {
    Await.result(system.terminate(), 5.seconds)
    super.afterAll()
  }

  "Main shutdown lifecycle" should {
    "wait for a blocking catalog close after actor termination before completing lifecycle exit" in {
      val registry = new QueryRegistry(1)
      val actorTerminated = Promise[Done]()
      val closeStarted = Promise[Done]()
      val closeRelease = Promise[Done]()
      val closeCalls = new AtomicInteger(0)
      val closeSawTermination = new AtomicBoolean(false)
      val ownership = new CatalogCloseOwnership(
        () => {
          closeCalls.incrementAndGet()
          closeSawTermination.set(actorTerminated.isCompleted)
          closeStarted.trySuccess(Done)
          Await.result(closeRelease.future, 3.seconds)
        },
        _ => fail("successful close must not report a failure"))

      Await.result(Main.drainQueries(
        registry,
        ownership,
        3.seconds,
        _ => fail("successful drain must not report a failure")), 3.seconds) shouldBe Done
      closeCalls.get() shouldBe 0

      val exitCode = Main.completeLifecycleAfterTermination(
        actorTerminated.future,
        () => ownership.closeAfterTermination(),
        () => 0)
      Future(actorTerminated.success(Done))

      Await.result(closeStarted.future, 3.seconds) shouldBe Done
      actorTerminated.isCompleted shouldBe true
      closeSawTermination.get() shouldBe true
      exitCode.isCompleted shouldBe false
      closeRelease.success(Done)

      Await.result(exitCode, 3.seconds) shouldBe 0
      closeCalls.get() shouldBe 1
    }

    "permanently skip catalog close when the hard drain deadline expires" in {
      val registry = new QueryRegistry(1)
      val cleanup = Promise[Done]()
      val reported = new AtomicReference[Throwable]()
      val catalogCloseCalls = new AtomicInteger(0)
      val ownership = new CatalogCloseOwnership(
        () => catalogCloseCalls.incrementAndGet(),
        _ => fail("skipped close must not report a close failure"))
      val reservation = accepted(registry.reserve(QueryIdentity(UUID.randomUUID(), 1)))
      registry.attach(reservation, QueryHandle(
        Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed),
        () => cleanup.future)) shouldBe true

      val shutdown = Main.drainQueries(
        registry,
        ownership,
        100.millis,
        reported.set)

      Await.result(shutdown, 2.seconds) shouldBe Done
      catalogCloseCalls.get() shouldBe 0
      reported.get().getMessage shouldBe "Query cleanup exceeded its shutdown deadline"
      reported.get().getCause shouldBe null
      registry.activeCount shouldBe 1

      val actorTerminated = Promise[Done]()
      val exitCode = Main.completeLifecycleAfterTermination(
        actorTerminated.future,
        () => ownership.closeAfterTermination(),
        () => 0)
      actorTerminated.success(Done)
      Await.result(exitCode, 2.seconds) shouldBe 0
      catalogCloseCalls.get() shouldBe 0

      cleanup.success(Done)
      Await.result(registry.drain(), 2.seconds) shouldBe Done
      Await.result(Main.drainQueries(registry, ownership, 1.second, _ => ()), 2.seconds) shouldBe Done
      ownership.closeAfterTermination()
      registry.activeCount shouldBe 0
      catalogCloseCalls.get() shouldBe 0
    }

    "allow one post-termination close after terminal drain failure waits for every cleanup" in {
      val registry = new QueryRegistry(2)
      val firstCleanup = Promise[Done]()
      val secondCleanup = Promise[Done]()
      val expected = new RuntimeException("warehouse-path-and-token-must-not-leak")
      val reported = new AtomicReference[Throwable]()
      val closeCalls = new AtomicInteger(0)
      val ownership = new CatalogCloseOwnership(
        () => closeCalls.incrementAndGet(),
        _ => fail("successful catalog close must not report a failure"))
      Vector(firstCleanup, secondCleanup).foreach { cleanup =>
        val reservation = accepted(registry.reserve(QueryIdentity(UUID.randomUUID(), 1)))
        registry.attach(reservation, QueryHandle(
          Source.maybe[ByteString].mapMaterializedValue(_ => NotUsed),
          () => cleanup.future)) shouldBe true
      }

      val shutdown = Main.drainQueries(registry, ownership, 3.seconds, reported.set)
      firstCleanup.failure(expected)
      shutdown.isCompleted shouldBe false
      closeCalls.get() shouldBe 0
      secondCleanup.success(Done)

      Await.result(shutdown, 3.seconds) shouldBe Done
      reported.get().getMessage shouldBe "Query cleanup failed"
      reported.get().getStackTrace.toVector shouldBe expected.getStackTrace.toVector
      reported.get().getCause shouldBe null
      reported.get().toString should not include expected.getMessage
      registry.activeCount shouldBe 0
      closeCalls.get() shouldBe 0

      val actorTerminated = Promise[Done]()
      val exitCode = Main.completeLifecycleAfterTermination(
        actorTerminated.future,
        () => ownership.closeAfterTermination(),
        () => 1)
      actorTerminated.success(Done)

      Await.result(exitCode, 3.seconds) shouldBe 1
      closeCalls.get() shouldBe 1
    }

    "close catalogs only once when shutdown and post-termination cleanup repeat" in {
      val registry = new QueryRegistry(1)
      val closeCalls = new AtomicInteger(0)
      val ownership = new CatalogCloseOwnership(
        () => closeCalls.incrementAndGet(),
        _ => fail("successful catalog close must not report a failure"))

      Await.result(Main.drainQueries(registry, ownership, 3.seconds, _ => ()), 3.seconds) shouldBe Done
      Await.result(Main.drainQueries(registry, ownership, 3.seconds, _ => ()), 3.seconds) shouldBe Done
      val actorTerminated = Future.successful(Done)
      val firstExit = Main.completeLifecycleAfterTermination(
        actorTerminated,
        () => ownership.closeAfterTermination(),
        () => 0)
      val repeatedExit = Main.completeLifecycleAfterTermination(
        actorTerminated,
        () => ownership.closeAfterTermination(),
        () => 0)

      Await.result(firstExit, 3.seconds) shouldBe 0
      Await.result(repeatedExit, 3.seconds) shouldBe 0
      closeCalls.get() shouldBe 1
    }

    "load service-owned phase budgets when an external config omits shutdown settings" in {
      val externalConfig = Files.createTempFile("main-external-config-", ".conf")
      Files.writeString(externalConfig, "paimon-query-server { internal-port = 0 }")
      val loaded = ConfigFactory.load(ConfigFactory.parseFile(externalConfig.toFile))
      val externalSystem = ActorSystem(s"main-phase-config-${UUID.randomUUID()}", loaded)
      try {
        val coordinatedShutdown = CoordinatedShutdown(externalSystem)
        coordinatedShutdown.timeout(CoordinatedShutdown.PhaseServiceUnbind) shouldBe 15.seconds
        coordinatedShutdown.timeout(CoordinatedShutdown.PhaseServiceStop) shouldBe 15.seconds
        coordinatedShutdown.timeout(CoordinatedShutdown.PhaseServiceUnbind) should be > Main.HttpTerminationHardDeadline
        coordinatedShutdown.timeout(CoordinatedShutdown.PhaseServiceStop) should be > Main.ResourceDrainDeadline
      } finally {
        Await.result(externalSystem.terminate(), 5.seconds)
        Files.deleteIfExists(externalConfig)
      }
    }
  }

  "Main process boundary" should {
    "exit nonzero without launching when external configuration loading fails" in {
      val exitCode = new AtomicReference[Option[Int]](None)
      val reports = new AtomicInteger(0)
      val secretFailure = new RuntimeException("external-config-secret-must-not-leak")

      Main.runMain(
        () => throw secretFailure,
        _ => fail("startup must not run after configuration failure"),
        _ => fail("signal handler must not install after configuration failure"),
        code => exitCode.set(Some(code)),
        () => reports.incrementAndGet())

      exitCode.get() shouldBe Some(1)
      reports.get() shouldBe 1
    }

    "wait for failed lifecycle cleanup before invoking nonzero exit" in {
      val lifecycleExit = Promise[Int]()
      val exitCode = new AtomicReference[Option[Int]](None)
      val reports = new AtomicInteger(0)
      val signalInstalled = new AtomicBoolean(false)
      val lifecycle = ProcessLifecycle(lifecycleExit.future, () => Future.successful(Done))

      val running = Future {
        Main.runMain(
          () => settings(),
          _ => lifecycle,
          _ => signalInstalled.set(true),
          code => exitCode.set(Some(code)),
          () => reports.incrementAndGet())
      }

      eventually(signalInstalled.get() shouldBe true)
      exitCode.get() shouldBe None
      lifecycleExit.success(1)
      Await.result(running, 3.seconds)
      exitCode.get() shouldBe Some(1)
      reports.get() shouldBe 1
    }

    "handle termination through lifecycle shutdown and return zero without System exit" in {
      val lifecycleExit = Promise[Int]()
      val installedHandler = new AtomicReference[() => Unit]()
      val shutdownCalls = new AtomicInteger(0)
      val lifecycle = ProcessLifecycle(lifecycleExit.future, () => {
        shutdownCalls.incrementAndGet()
        lifecycleExit.trySuccess(0)
        Future.successful(Done)
      })

      val running = Future {
        Main.runMain(
          () => settings(),
          _ => lifecycle,
          handler => installedHandler.set(handler),
          code => fail(s"successful termination must not invoke System exit: $code"),
          () => fail("successful termination must not report startup failure"))
      }

      eventually(installedHandler.get() should not be null)
      installedHandler.get().apply()
      Await.result(running, 3.seconds)
      shutdownCalls.get() shouldBe 1
    }

    "return a failed lifecycle for zero configured catalogs without exiting the test JVM" in {
      val lifecycle = Main.start(settings())

      Await.result(lifecycle.exitCode, 5.seconds) shouldBe 1
    }

    "return a failed lifecycle after an occupied-port bind failure and resource cleanup" in {
      val warehouse = Files.createTempDirectory("main-bind-failure-")
      val socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))
      try {
        val catalog = CatalogSettings("local", "filesystem", warehouse.toUri.toString, Map.empty)
        val lifecycle = Main.start(settings(
          port = socket.getLocalPort,
          catalogs = Vector(catalog)))

        Await.result(lifecycle.exitCode, 5.seconds) shouldBe 1
      } finally {
        socket.close()
        deleteRecursively(warehouse)
      }
    }
  }

  private def accepted(result: ReservationResult) = result match {
    case ReservationResult.Accepted(reservation) => reservation
    case other                                   => fail(s"expected accepted reservation, got $other")
  }

  private def settings(
      port: Int = 8091,
      catalogs: Vector[CatalogSettings] = Vector.empty): ServerSettings =
    ServerSettings(
      internalHost = "127.0.0.1",
      internalPort = port,
      serviceToken = "main-spec-token",
      maxRequestBytes = 65536,
      maxRows = 1000,
      maxTimeoutMillis = 30000,
      maxSplits = 256,
      maxParallelism = 4,
      maxActiveQueries = 4,
      catalogs = catalogs)

  private def deleteRecursively(root: Path): Unit = {
    if (Files.exists(root)) {
      val paths = Files.walk(root)
      try paths.sorted(java.util.Comparator.reverseOrder()).forEach(path => Files.deleteIfExists(path))
      finally paths.close()
    }
  }
}
