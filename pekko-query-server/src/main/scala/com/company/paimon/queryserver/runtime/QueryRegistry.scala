package com.company.paimon.queryserver.runtime

import com.company.paimon.queryserver.protocol.QueryIdentity
import org.apache.pekko.Done

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import scala.jdk.CollectionConverters._
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

final class QueryRegistry(maxActiveQueries: Int)(implicit executionContext: ExecutionContext) {
  private val activeQueries = new AtomicInteger(0)
  private val entries = new ConcurrentHashMap[QueryIdentity, QueryEntry]()
  private var draining = false
  private var drainCompletion: Future[Done] = null

  def reserve(identity: QueryIdentity): ReservationResult = synchronized {
    if (entries.containsKey(identity)) ReservationResult.Duplicate
    else if (draining) ReservationResult.Overloaded
    else if (activeQueries.get() >= maxActiveQueries) ReservationResult.Overloaded
    else {
      val entry = new QueryEntry
      activeQueries.incrementAndGet()
      entries.put(identity, entry)
      ReservationResult.Accepted(new QueryReservation(identity, entry))
    }
  }

  def attach(reservation: QueryReservation, handle: QueryHandle): Boolean = synchronized {
    if (entries.get(reservation.identity) eq reservation.entry) reservation.entry.attach(handle)
    else false
  }

  def release(reservation: QueryReservation): Unit = synchronized {
    if (entries.get(reservation.identity) eq reservation.entry) {
      reservation.entry.completeStreamTermination().onComplete { _ =>
        remove(reservation)
      }
    }
  }

  private def remove(reservation: QueryReservation): Unit = synchronized {
    if (entries.remove(reservation.identity, reservation.entry)) activeQueries.decrementAndGet()
  }

  def failReservation(reservation: QueryReservation): Unit = synchronized {
    if (entries.remove(reservation.identity, reservation.entry)) {
      reservation.entry.completePendingCancellation()
      activeQueries.decrementAndGet()
    }
  }

  def cancel(identity: QueryIdentity): Future[Boolean] = Option(entries.get(identity)) match {
    case None => Future.successful(false)
    case Some(entry) =>
      entry.cancel().andThen {
        case Success(true) => release(new QueryReservation(identity, entry))
        case _             => ()
      }
  }

  def drain(): Future[Done] = synchronized {
    if (drainCompletion != null) drainCompletion
    else {
      draining = true
      val reservations = entries.entrySet().asScala.toVector.map { entry =>
        new QueryReservation(entry.getKey, entry.getValue)
      }
      val cleanups = reservations.map { reservation =>
        reservation.entry.cancel().transform {
          case Success(_) =>
            remove(reservation)
            Success(Option.empty[Throwable])
          case Failure(failure) =>
            remove(reservation)
            Success(Some(failure))
        }(ExecutionContext.parasitic)
      }
      drainCompletion = Future.sequence(cleanups).flatMap { results =>
        results.collectFirst { case Some(failure) => failure } match {
          case Some(failure) => Future.failed(failure)
          case None          => Future.successful(Done)
        }
      }(ExecutionContext.parasitic)
      drainCompletion
    }
  }

  def activeCount: Int = activeQueries.get()
}

final class QueryReservation private[runtime] (val identity: QueryIdentity, private[runtime] val entry: QueryEntry)

private[runtime] final class QueryEntry(
    beforeCancellationInstall: () => Unit = () => ())(
    implicit executionContext: ExecutionContext) {
  private val handle = new AtomicReference[QueryHandle]()
  private val cancellation = new AtomicReference[Promise[Boolean]]()
  private val cancellationStarted = new AtomicBoolean(false)
  private val terminated = new AtomicBoolean(false)
  private var handleCompletion: Future[Done] = null

  def attach(queryHandle: QueryHandle): Boolean = {
    val attached = handle.compareAndSet(null, queryHandle)
    if (attached) {
      Option(cancellation.get()).foreach(startCancellation(queryHandle, _))
    }
    attached
  }

  def cancel(): Future[Boolean] = {
    val existing = cancellation.get()
    if (existing != null) existing.future
    else if (terminated.get()) terminalCancellation()
    else {
      beforeCancellationInstall()
      val created = Promise[Boolean]()
      if (cancellation.compareAndSet(null, created)) {
        if (terminated.get()) created.completeWith(terminalCancellation())
        else Option(handle.get()).foreach(startCancellation(_, created))
        created.future
      }
      else {
        cancellation.get().future
      }
    }
  }

  def completePendingCancellation(): Unit = {
    terminated.set(true)
    Option(cancellation.get()).foreach(_.trySuccess(false))
  }

  def completeStreamTermination(): Future[Done] = {
    terminated.set(true)
    Option(handle.get()) match {
      case Some(queryHandle) => stopHandle(queryHandle)
      case None =>
        Option(cancellation.get()).foreach(_.trySuccess(false))
        Future.successful(Done)
    }
  }

  private def startCancellation(queryHandle: QueryHandle, result: Promise[Boolean]): Unit = {
    if (cancellationStarted.compareAndSet(false, true)) {
      stopHandle(queryHandle).onComplete {
        case Success(_: Done) => result.trySuccess(true)
        case Failure(error)   => result.tryFailure(error)
      }
    }
  }

  private def terminalCancellation(): Future[Boolean] = Option(handle.get()) match {
    case Some(queryHandle) => stopHandle(queryHandle).map(_ => false)
    case None              => Future.successful(false)
  }

  private def stopHandle(queryHandle: QueryHandle): Future[Done] = synchronized {
    if (handleCompletion == null) {
      handleCompletion = try queryHandle.cancel()
      catch { case error: Throwable => Future.failed(error) }
    }
    handleCompletion
  }
}

sealed trait ReservationResult

object ReservationResult {
  final case class Accepted(reservation: QueryReservation) extends ReservationResult
  case object Duplicate extends ReservationResult
  case object Overloaded extends ReservationResult
}
