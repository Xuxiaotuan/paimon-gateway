package com.company.paimon.queryserver.runtime

import com.company.paimon.queryserver.paimon.{InternalRowConverter, PlannedScan}
import com.company.paimon.queryserver.protocol.EngineError
import org.apache.pekko.{Done, NotUsed}
import org.apache.pekko.stream.Attributes
import org.apache.pekko.stream.scaladsl.Source
import org.apache.paimon.data.InternalRow
import org.apache.paimon.reader.RecordReader
import org.apache.paimon.table.source.{ReadBuilder, Split}
import org.apache.paimon.types.RowType

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.control.NonFatal

object PaimonSplitSource {
  val BlockingDispatcher = "pekko-query-server.blocking-dispatcher"

  def create(
      scan: PlannedScan,
      parallelism: Int): Either[EngineError, Source[Vector[Any], Future[Done]]] = {
    if (scan == null) Left(EngineError.internal("Planned scan must be present"))
    else if (parallelism <= 0) Left(EngineError.internal("Split parallelism must be positive"))
    else (scan.snapshotId, scan.readBuilder, scan.splits.isEmpty) match {
      case (None, None, true) => Right(empty)
      case (Some(_), Some(builder), true) if builder != null => Right(empty)
      case (Some(_), Some(builder), false) if builder != null =>
        if (scan.readType == null || scan.residual == null) {
          Left(EngineError.internal("Planned scan execution metadata must be present"))
        } else Right(readSplits(builder, scan, parallelism).mapConcat { row =>
          try scan.residual.test(row) match {
            case Right(true)  => row :: Nil
            case Right(false) => Nil
            case Left(error)  => throw new EngineExecutionException(error)
          } catch {
            case failure: EngineExecutionException => throw failure
            case NonFatal(_) =>
              throw new EngineExecutionException(
                EngineError.internal("Residual predicate evaluation failed"))
          }
        })
      case _ => Left(EngineError.internal("Planned scan has an invalid snapshot and reader state"))
    }
  }

  private def readSplits(
      builder: ReadBuilder,
      scan: PlannedScan,
      parallelism: Int): Source[Vector[Any], Future[Done]] = {
    val tracker = new ReaderTracker
    val acquisition = new ReaderAcquisition(builder, tracker)
    Source(scan.splits)
      .flatMapMerge(parallelism, splitSource(acquisition, _, scan.readType))
      .withAttributes(Attributes.inputBuffer(initial = 1, max = 1))
      .watchTermination() { (_, terminated) =>
        terminated.onComplete(_ => tracker.stopOpening())(ExecutionContext.parasitic)
        tracker.closed
      }
  }

  private def splitSource(
      acquisition: ReaderAcquisition,
      split: Split,
      rowType: RowType): Source[Vector[Any], NotUsed] =
    Source.unfoldResource[Vector[Any], SplitResource](
      create = () => acquisition.open(split, rowType),
      read = _.next(),
      close = _.close())
      .async(BlockingDispatcher, inputBufferSize = 1)

  private def empty: Source[Vector[Any], Future[Done]] =
    Source.empty[Vector[Any]].mapMaterializedValue(_ => Future.successful(Done))

  private val OpenFailure = EngineError.internal("Paimon split reader could not be opened")
  private val ReadFailure = EngineError.internal("Paimon split reader could not read data")
  private val CloseFailure = EngineError.internal("Paimon split reader could not be closed")
  private val SnapshotExpiredFailure =
    EngineError.snapshotExpired("The pinned snapshot or its data files have expired")

  private def wrapped(error: EngineError): EngineExecutionException =
    new EngineExecutionException(error)

  private[queryserver] def isSnapshotExpired(error: Throwable): Boolean = {
    var current = error
    while (current != null) {
      val name = current.getClass.getName
      val msg = Option(current.getMessage).getOrElse("")
      if (current.isInstanceOf[java.io.FileNotFoundException]
        || current.isInstanceOf[org.apache.paimon.utils.SnapshotNotExistException]
        || name.contains("NoSuchKey")
        || msg.contains("NoSuchKey")
        || msg.contains("404 Not Found")) {
        return true
      }
      current = current.getCause
    }
    false
  }

  private final class ReaderAcquisition(builder: ReadBuilder, tracker: ReaderTracker) {
    private val builderLock = new Object

    def open(split: Split, rowType: RowType): SplitResource = {
      val lease = tracker.beginOpening() match {
        case Right(value) => value
        case Left(error)  => throw error
      }
      var reader: RecordReader[InternalRow] = null
      try {
        builderLock.synchronized {
          if (tracker.isStopped) {
            lease.complete()
            throw EngineExecutionException.cancelled()
          }
          reader = builder.newRead().createReader(split)
          if (reader == null) throw new IllegalStateException("Paimon returned a null split reader")
        }

        if (tracker.isStopped) {
          val closeFailure = closeAfterTermination(reader)
          closeFailure match {
            case Some(error) =>
              lease.fail(error)
              throw error
            case None =>
              lease.complete()
              throw EngineExecutionException.cancelled()
          }
        }
        new SplitResource(reader, rowType, lease)
      } catch {
        case failure: EngineExecutionException => throw failure
        case NonFatal(cause) =>
          val failure = wrapped(if (isSnapshotExpired(cause)) SnapshotExpiredFailure else OpenFailure)
          lease.fail(failure)
          throw failure
      }
    }

    private def closeAfterTermination(reader: RecordReader[InternalRow]): Option[EngineExecutionException] =
      try {
        reader.close()
        None
      } catch {
        case NonFatal(_) => Some(wrapped(CloseFailure))
      }
  }

  private final class SplitResource(
      reader: RecordReader[InternalRow],
      rowType: RowType,
      lease: ReaderLease) {
    private var batch: RecordReader.RecordIterator[InternalRow] = null
    private var cleanupFailure: EngineExecutionException = null
    private var closed = false

    def next(): Option[Vector[Any]] = {
      try {
        while (true) {
          if (batch == null) {
            batch = reader.readBatch()
            if (batch == null) return None
          }

          val row = batch.next()
          if (row == null) releaseBatch()
          else InternalRowConverter.convert(row, rowType) match {
            case Right(converted) => return Some(converted)
            case Left(error)      => throw new EngineExecutionException(error)
          }
        }
        None
      } catch {
        case failure: EngineExecutionException => throw failure
        case NonFatal(cause) =>
          throw wrapped(if (isSnapshotExpired(cause)) SnapshotExpiredFailure else ReadFailure)
      }
    }

    def close(): Unit = synchronized {
      if (closed) return
      closed = true
      var failure = cleanupFailure
      try releaseBatch()
      catch {
        case error: EngineExecutionException => failure = combine(failure, error)
      }
      try reader.close()
      catch {
        case NonFatal(_) => failure = combine(failure, wrapped(CloseFailure))
      }
      if (failure == null) lease.complete() else lease.fail(failure)
      if (failure != null) throw failure
    }

    private def releaseBatch(): Unit = {
      val current = batch
      batch = null
      if (current != null) {
        try current.releaseBatch()
        catch {
          case NonFatal(_) =>
            val failure = wrapped(CloseFailure)
            cleanupFailure = combine(cleanupFailure, failure)
            throw failure
        }
      }
    }

    private def combine(
        existing: EngineExecutionException,
        additional: EngineExecutionException): EngineExecutionException = {
      if (existing == null) additional
      else existing
    }
  }

  private final class ReaderTracker {
    private val completed = Promise[Done]()
    private var active = 0
    private var stopped = false
    private var failure: EngineExecutionException = null

    def beginOpening(): Either[EngineExecutionException, ReaderLease] = synchronized {
      if (stopped) Left(EngineExecutionException.cancelled())
      else {
        active += 1
        Right(new ReaderLease(this))
      }
    }

    def isStopped: Boolean = synchronized(stopped)

    private[PaimonSplitSource] def released(error: EngineExecutionException): Unit = synchronized {
      if (error != null) {
        if (failure == null) failure = error
      }
      active -= 1
      completeIfClosed()
    }

    def stopOpening(): Unit = synchronized {
      stopped = true
      completeIfClosed()
    }

    def closed: Future[Done] = completed.future

    private def completeIfClosed(): Unit = {
      if (stopped && active == 0) {
        if (failure == null) completed.trySuccess(Done)
        else completed.tryFailure(failure)
      }
    }
  }

  private final class ReaderLease(tracker: ReaderTracker) {
    private var released = false

    def complete(): Unit = release(null)
    def fail(error: EngineExecutionException): Unit = release(error)

    private def release(error: EngineExecutionException): Unit = synchronized {
      if (!released) {
        released = true
        tracker.released(error)
      }
    }
  }
}
