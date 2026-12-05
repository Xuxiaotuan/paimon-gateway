package com.company.paimon.queryserver.runtime

import com.company.paimon.queryserver.config.E2eReadHookSettings
import com.company.paimon.queryserver.plan.TableRef
import com.company.paimon.queryserver.protocol.QueryRequest
import org.apache.pekko.Done
import org.apache.pekko.stream.ThrottleMode
import org.apache.pekko.stream.scaladsl.Source

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, LinkOption, Path, StandardOpenOption}
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.duration._
import scala.util.control.NonFatal

final class E2eReadHook(settings: E2eReadHookSettings) {
  def instrument(
      request: QueryRequest,
      table: TableRef,
      rows: Source[Vector[Any], Future[Done]]): Source[Vector[Any], Future[Done]] = {
    if (!matches(request, table)) rows
    else {
      val signal = new ActiveSignal(
        Path.of(settings.signalDirectory).resolve(s"${request.queryId}-${request.attempt}.active"))
      rows
        .map { row =>
          signal.start()
          row
        }
        .throttle(1, settings.rowDelayMillis.millis, 1, ThrottleMode.Shaping)
        .watchTermination() { (readersClosed, streamCompleted) =>
          streamCompleted.onComplete(_ => signal.stop())(ExecutionContext.parasitic)
          readersClosed
        }
    }
  }

  private def matches(request: QueryRequest, table: TableRef): Boolean =
    settings.enabled &&
      request.tenantId == settings.tenantId &&
      table.table == settings.table

  private final class ActiveSignal(path: Path) {
    private val started = new AtomicBoolean(false)

    def start(): Unit = {
      if (started.compareAndSet(false, true)) {
        Files.createDirectories(path.getParent)
        Files.writeString(
          path,
          "active\n",
          StandardCharsets.UTF_8,
          StandardOpenOption.CREATE_NEW,
          StandardOpenOption.WRITE,
          LinkOption.NOFOLLOW_LINKS)
      }
    }

    def stop(): Unit = {
      if (started.get()) {
        try Files.deleteIfExists(path)
        catch { case NonFatal(_) => () }
      }
    }
  }
}

object E2eReadHook {
  val Disabled: E2eReadHook = new E2eReadHook(E2eReadHookSettings.Disabled)
}
