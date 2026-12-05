package com.company.paimon.queryserver

import com.company.paimon.queryserver.config.ServerSettings
import com.company.paimon.queryserver.http.QueryRoutes
import com.company.paimon.queryserver.paimon.{CatalogRegistry, PaimonScanPlanner, TableInspector}
import com.company.paimon.queryserver.plan.PredicateCompiler
import com.company.paimon.queryserver.protocol.EngineError
import com.company.paimon.queryserver.runtime.{E2eReadHook, PaimonQueryExecutor, QueryExecutor, QueryRegistry}
import com.company.paimon.queryserver.sql.SqlPlanner
import com.typesafe.config.ConfigFactory
import org.apache.pekko.Done
import org.apache.pekko.actor.CoordinatedShutdown
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.actor.typed.scaladsl.adapter._
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.server.Route
import org.apache.pekko.pattern.after
import org.slf4j.LoggerFactory

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import sun.misc.{Signal, SignalHandler}
import scala.concurrent.Await
import scala.concurrent.ExecutionContext
import scala.concurrent.duration._
import scala.concurrent.Future
import scala.util.{Failure, Success}
import scala.util.control.NonFatal

object Main {
  private[queryserver] val ResourceDrainDeadline = 9.seconds
  private[queryserver] val HttpTerminationHardDeadline = 10.seconds
  private val StartupFailureExitCode = 1
  private val FailureShutdownDeadline = 30.seconds
  private val ProcessLogger = LoggerFactory.getLogger(Main.getClass)

  def main(args: Array[String]): Unit = {
    runMain(
      () => ServerSettings.fromConfig(ConfigFactory.load()),
      start,
      installTerminationSignal,
      code => System.exit(code),
      () => System.err.println("Pekko query server startup failed"))
  }

  private[queryserver] def runMain(
      loadSettings: () => ServerSettings,
      launch: ServerSettings => ProcessLifecycle,
      installSignal: (() => Unit) => Unit,
      exit: Int => Unit,
      reportStartupFailure: () => Unit): Unit = {
    var lifecycle: ProcessLifecycle = null
    val exitCode = try {
      lifecycle = launch(loadSettings())
      installSignal(() => {
        lifecycle.shutdown()
        ()
      })
      Await.result(lifecycle.exitCode, Duration.Inf)
    } catch {
      case NonFatal(_) =>
        if (lifecycle != null) {
          try {
            lifecycle.shutdown()
            Await.ready(lifecycle.exitCode, FailureShutdownDeadline)
          } catch {
            case NonFatal(_) => ()
          }
        }
        StartupFailureExitCode
    }
    if (exitCode != 0) {
      reportStartupFailure()
      exit(exitCode)
    }
  }

  private def installTerminationSignal(onTermination: () => Unit): Unit = {
    Signal.handle(new Signal("TERM"), new SignalHandler {
      override def handle(signal: Signal): Unit = onTermination()
    })
  }

  private[queryserver] def initialize(settings: ServerSettings)(
      implicit system: org.apache.pekko.actor.ActorSystem): Either[EngineError, InitializedQueryService] = {
    if (settings.catalogs.isEmpty) {
      Left(EngineError.catalogUnavailable("At least one configured catalog is required"))
    } else CatalogRegistry.create(settings.catalogs).flatMap { catalogs =>
      try {
        val executor = PaimonQueryExecutor(
          new SqlPlanner(catalogs),
          catalogs,
          new PredicateCompiler,
          new PaimonScanPlanner(catalogs, settings.maxSplits),
          new E2eReadHook(settings.e2eReadHook),
          Some(catalogs),
          settings.consumerLeaseEnabled)
        Right(new InitializedQueryService(executor, catalogs, new TableInspector(catalogs)))
      } catch {
        case NonFatal(_) =>
          try catalogs.close() catch { case NonFatal(_) => () }
          Left(EngineError.internal("Query service initialization failed"))
      }
    }
  }

  private[queryserver] def start(settings: ServerSettings): ProcessLifecycle = {
    val typedSystem: ActorSystem[Nothing] = ActorSystem(Behaviors.empty, "pekko-query-server")
    implicit val system: org.apache.pekko.actor.ActorSystem = typedSystem.classicSystem
    implicit val executionContext: ExecutionContext = typedSystem.executionContext
    val coordinatedShutdown = CoordinatedShutdown(system)
    val failureExitCode = new AtomicInteger(0)
    val catalogCloseOwnership = new AtomicReference[CatalogCloseOwnership]()
    val lifecycle = ProcessLifecycle(
      completeLifecycleAfterTermination(
        typedSystem.whenTerminated,
        () => Option(catalogCloseOwnership.get()).foreach(_.closeAfterTermination()),
        () => failureExitCode.get()),
      () => coordinatedShutdown.run(CoordinatedShutdown.UnknownReason))

    def failStartup(message: String): Unit = {
      if (failureExitCode.compareAndSet(0, StartupFailureExitCode)) {
        system.log.error(message)
        lifecycle.shutdown()
      }
    }

    try {
      initialize(settings) match {
        case Left(_) =>
          failStartup("Unable to initialize Pekko query server")
        case Right(service) =>
          val closeOwnership = new CatalogCloseOwnership(
            () => service.close(),
            failure => ProcessLogger.error("Post-termination catalog close failed", failure))
          catalogCloseOwnership.set(closeOwnership)
          val registry = new QueryRegistry(settings.maxActiveQueries)
          coordinatedShutdown.addTask(
            CoordinatedShutdown.PhaseServiceStop,
            "drain-queries") { () =>
            drainQueries(
              registry,
              closeOwnership,
              ResourceDrainDeadline,
              failure => system.log.error(failure, "Query-service shutdown cleanup failed"))
          }
          val routes = new QueryRoutes(
            settings,
            registry,
            service.executor,
            () => service.isReady,
            inspector = Some(service.inspector)).routes
          val binding =
            Http(system).newServerAt(settings.internalHost, settings.internalPort).bindFlow(Route.toFlow(routes))
          coordinatedShutdown.addTask(CoordinatedShutdown.PhaseServiceUnbind, "unbind-http") { () =>
            binding.transformWith {
              case Success(serverBinding) =>
                serverBinding.terminate(hardDeadline = HttpTerminationHardDeadline).map(_ => Done)
              case Failure(_) => Future.successful(Done)
            }
          }
          binding.failed.foreach(_ => failStartup("Unable to bind Pekko query server"))
      }
    } catch {
      case NonFatal(_) => failStartup("Unable to start Pekko query server")
    }
    lifecycle
  }

  private[queryserver] def drainQueries(
      registry: QueryRegistry,
      closeOwnership: CatalogCloseOwnership,
      hardDeadline: FiniteDuration,
      reportFailure: Throwable => Unit)(
      implicit system: org.apache.pekko.actor.ActorSystem,
      executionContext: ExecutionContext): Future[Done] = {
    val completedDrain = registry.drain().transform(result => Success(Some(result)))
    val deadline = after(hardDeadline, system.scheduler)(Future.successful(None))
    Future.firstCompletedOf(Vector(completedDrain, deadline)).map {
      case Some(Success(_)) =>
        closeOwnership.allowAfterDrain()
        Done
      case Some(Failure(failure)) =>
        closeOwnership.allowAfterDrain()
        reportSafely(reportFailure, sanitizedFailure("Query cleanup failed", failure))
        Done
      case None =>
        closeOwnership.skipPermanently()
        reportSafely(
          reportFailure,
          sanitizedFailure("Query cleanup exceeded its shutdown deadline", null))
        Done
    }
  }

  private[queryserver] def completeLifecycleAfterTermination[T](
      actorTermination: Future[T],
      afterTermination: () => Unit,
      exitCode: () => Int): Future[Int] =
    actorTermination.map { _ =>
      afterTermination()
      exitCode()
    }(ExecutionContext.parasitic)

  private def reportSafely(reportFailure: Throwable => Unit, failure: Throwable): Unit = {
    try reportFailure(failure)
    catch { case NonFatal(_) => () }
  }

  private def sanitizedFailure(message: String, failure: Throwable): Throwable = {
    val sanitized = new RuntimeException(message)
    sanitized.setStackTrace(Option(failure).map(_.getStackTrace).getOrElse(Array.empty))
    sanitized
  }
}

private[queryserver] final case class ProcessLifecycle(
    exitCode: Future[Int],
    shutdown: () => Future[Done])

private[queryserver] final class CatalogCloseOwnership(
    closeCatalogs: () => Unit,
    reportFailure: Throwable => Unit) {
  private val Pending = 0
  private val Allowed = 1
  private val Skipped = 2
  private val Closed = 3
  private val state = new AtomicInteger(Pending)

  def allowAfterDrain(): Unit = state.compareAndSet(Pending, Allowed)

  def skipPermanently(): Unit = state.compareAndSet(Pending, Skipped)

  def closeAfterTermination(): Unit = {
    if (state.compareAndSet(Allowed, Closed)) {
      try closeCatalogs()
      catch {
        case NonFatal(failure) =>
          val sanitized = new RuntimeException("Catalog close failed")
          sanitized.setStackTrace(Option(failure).map(_.getStackTrace).getOrElse(Array.empty))
          try reportFailure(sanitized)
          catch { case NonFatal(_) => () }
      }
    }
  }
}

private[queryserver] final class InitializedQueryService(
    val executor: QueryExecutor,
    catalogs: CatalogRegistry,
    val inspector: TableInspector)
    extends AutoCloseable {
  private val open = new AtomicBoolean(true)

  def isReady: Boolean = open.get() && executor.isReady

  override def close(): Unit = {
    if (open.compareAndSet(true, false)) catalogs.close()
  }
}
