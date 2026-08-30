package com.company.paimon.queryserver.runtime

import com.company.paimon.queryserver.paimon.{PaimonScanPlanner, PlannedScan}
import com.company.paimon.queryserver.plan.{PhysicalQuery, PredicateCompiler}
import com.company.paimon.queryserver.protocol.{EngineError, QueryRequest}
import com.company.paimon.queryserver.sql.{SqlPlanner, TableMetadataProvider}
import org.apache.pekko.{Done, NotUsed}
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.{KillSwitches, UniqueKillSwitch}
import org.apache.pekko.stream.scaladsl.{Keep, Source}
import org.apache.pekko.util.ByteString

import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

final class EngineExecutionException(val error: EngineError, cause: Throwable = null)
    extends RuntimeException(error.message) {
  if (cause != null) initCause(cause)
}

object EngineExecutionException {
  private val CancellationError = EngineError.internal("Query execution was cancelled")

  def cancelled(): EngineExecutionException = new EngineExecutionException(CancellationError)
}

final class PaimonQueryExecutor private[runtime] (
    planRequest: QueryRequest => Either[EngineError, (PhysicalQuery, PlannedScan)],
    e2eReadHook: E2eReadHook = E2eReadHook.Disabled)(
    implicit system: ActorSystem)
    extends QueryExecutor {
  private val blockingExecutionContext: ExecutionContext =
    system.dispatchers.lookup(PaimonSplitSource.BlockingDispatcher)

  override def execute(request: QueryRequest): Future[QueryHandle] =
    Future {
      val (query, scan) = planRequest(request).fold(
        error => throw new EngineExecutionException(error),
        identity)
      if (query.limit < 0 || query.limit == Int.MaxValue) {
        throw new EngineExecutionException(
          EngineError.internal("Physical query limit cannot reserve a truncation row"))
      }
      val rows = PaimonSplitSource.create(scan, request.limits.parallelism).fold(
        error => throw new EngineExecutionException(error),
        identity)
      createHandle(request, query, scan, rows)
    }(blockingExecutionContext).recoverWith {
      case failure: EngineExecutionException => Future.failed(failure)
      case NonFatal(failure) => Future.failed(new EngineExecutionException(
          EngineError.internal("Query execution could not be prepared"),
          failure))
    }(ExecutionContext.parasitic)

  private def createHandle(
      request: QueryRequest,
      query: PhysicalQuery,
      scan: PlannedScan,
      rows: Source[Vector[Any], Future[Done]]): QueryHandle = {
    val control = new StreamControl
    val columns = query.outputFields.map(_.name)
    val types = query.outputFields.map(_.logicalType.asSQLString)
    val controlledRows = e2eReadHook.instrument(request, query.table, rows)
      .viaMat(KillSwitches.single)(Keep.both)
      .mapMaterializedValue { case (readersCompleted, killSwitch) =>
        control.materialized(killSwitch, readersCompleted)
        NotUsed
      }
    val entity = controlledRows
      .map(project(_, scan.outputIndexes))
      .take(query.limit.toLong + 1L)
      .via(new PreviewJsonEncoder(
        columns, types, query.limit, maxResultBytes = request.limits.maxResultBytes))
      .completionTimeout(request.limits.timeoutMillis.millis)
    QueryHandle(entity, () => control.cancel())
  }

  private def project(row: Vector[Any], outputIndexes: Vector[Int]): Vector[Any] = {
    if (row == null || outputIndexes == null || outputIndexes.exists(index => index < 0 || index >= row.size)) {
      throw new EngineExecutionException(
        EngineError.internal("Planned output projection is invalid"))
    }
    outputIndexes.map(row)
  }

  private final class StreamControl {
    private val cancellationFailure = EngineExecutionException.cancelled()
    private var killSwitch: UniqueKillSwitch = null
    private var completion: Future[Done] = null
    private var cancelled = false

    def materialized(value: UniqueKillSwitch, terminated: Future[Done]): Unit = synchronized {
      killSwitch = value
      completion = terminated
      if (cancelled) killSwitch.abort(cancellationFailure)
    }

    def cancel(): Future[Done] = synchronized {
      if (!cancelled) {
        cancelled = true
        if (killSwitch != null) killSwitch.abort(cancellationFailure)
      }
      if (completion == null) Future.successful(Done) else completion
    }
  }
}

object PaimonQueryExecutor {
  def apply(
      sqlPlanner: SqlPlanner,
      metadataProvider: TableMetadataProvider,
      predicateCompiler: PredicateCompiler,
      scanPlanner: PaimonScanPlanner,
      e2eReadHook: E2eReadHook = E2eReadHook.Disabled)(implicit system: ActorSystem): PaimonQueryExecutor =
    new PaimonQueryExecutor(request =>
      for {
        query <- sqlPlanner.plan(request)
        resolved <- metadataProvider.resolve(query.table)
        compiled <- query.filter match {
          case Some(predicate) =>
            predicateCompiler.compile(predicate, resolved.rowType, query.requiredSourceFields).map(Some(_))
          case None => Right(None)
        }
        scan <- scanPlanner.plan(query, compiled, request.limits.maxSplits)
      } yield query -> scan,
      e2eReadHook)
}
