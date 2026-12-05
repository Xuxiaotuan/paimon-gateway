package com.company.paimon.queryserver.runtime

import com.company.paimon.queryserver.paimon.{CatalogRegistry, InternalRowConverter, PaimonScanPlanner, PlannedScan}
import com.company.paimon.queryserver.plan.{AggOp, AggregatePlan, PhysicalQuery, PredicateCompiler, SortSpec, TableRef}
import com.company.paimon.queryserver.protocol.{EngineError, QueryRequest}
import com.company.paimon.queryserver.sql.{SqlPlanner, TableMetadataProvider}
import org.apache.paimon.consumer.{Consumer, ConsumerManager}
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.source.{DataSplit, ReadBuilder, Split}
import org.apache.pekko.{Done, NotUsed}
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.{KillSwitches, UniqueKillSwitch}
import org.apache.pekko.stream.scaladsl.{Keep, Source}

import java.math.{BigDecimal => JBigDecimal}
import java.util.{Comparator, PriorityQueue}
import scala.collection.mutable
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
    e2eReadHook: E2eReadHook = E2eReadHook.Disabled,
    acquireConsumerLease: (TableRef, Long, String) => Unit = (_, _, _) => (),
    releaseConsumerLease: (TableRef, String) => Unit = (_, _) => ())(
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
      val leaseId = scan.snapshotId.map { snapId =>
        val id = s"pqs-${request.queryId}-${request.attempt}"
        acquireConsumerLease(query.table, snapId, id)
        id
      }
      tryFastCountStar(request, query, scan, leaseId)
        .orElse(tryParallelPartialAggregate(request, query, scan, leaseId))
        .getOrElse {
          val rows = PaimonSplitSource.create(scan, request.limits.parallelism).fold(
            error => {
              leaseId.foreach(releaseConsumerLease(query.table, _))
              throw new EngineExecutionException(error)
            },
            identity)
          createHandle(request, query, scan, rows, leaseId)
        }
    }(blockingExecutionContext).recoverWith {
      case failure: EngineExecutionException => Future.failed(failure)
      case NonFatal(failure) => Future.failed(new EngineExecutionException(
          EngineError.internal("Query execution could not be prepared"),
          failure))
    }(ExecutionContext.parasitic)

  private def tryFastCountStar(
      request: QueryRequest,
      query: PhysicalQuery,
      scan: PlannedScan,
      leaseId: Option[String]): Option[QueryHandle] = {
    if (e2eReadHook != E2eReadHook.Disabled || query.filter.isDefined) return None
    query.aggregate match {
      case Some(agg) if agg.groupBySourceIndexes.isEmpty && agg.aggregates.size == 1 && agg.aggregates.head.op == AggOp.CountStar =>
        val allRawConvertible = scan.splits.forall {
          case ds: DataSplit => ds.rawConvertible()
          case _             => false
        }
        if (!allRawConvertible) return None
        val total = scan.splits.foldLeft(0L) {
          case (acc, ds: DataSplit) => acc + ds.rowCount()
          case (acc, _)             => acc
        }
        leaseId.foreach(releaseConsumerLease(query.table, _))
        val columns = query.outputFields.map(_.name)
        val types = query.outputFields.map(_.logicalType.asSQLString)
        val singleRow = Vector(java.lang.Long.valueOf(total): Any)
        val entity = Source.single(singleRow)
          .via(new PreviewJsonEncoder(columns, types, query.limit, maxResultBytes = request.limits.maxResultBytes))
          .completionTimeout(request.limits.timeoutMillis.millis)
        Some(QueryHandle(entity, () => Future.successful(Done)))
      case _ => None
    }
  }

  private def tryParallelPartialAggregate(
      request: QueryRequest,
      query: PhysicalQuery,
      scan: PlannedScan,
      leaseId: Option[String]): Option[QueryHandle] = {
    if (e2eReadHook != E2eReadHook.Disabled || scan.splits.size <= 1) return None
    (query.aggregate, scan.readBuilder) match {
      case (Some(aggPlan), Some(builder)) if builder != null && scan.readType != null && scan.residual != null =>
        val bySource = query.requiredSourceFields.zipWithIndex.toMap
        val groupPositions = aggPlan.groupBySourceIndexes.map { srcIdx =>
          bySource.getOrElse(srcIdx,
            throw new EngineExecutionException(EngineError.internal("GROUP BY column missing from required fields")))
        }
        val aggPositions = aggPlan.aggregates.map { spec =>
          spec.sourceIndex.map { srcIdx =>
            bySource.getOrElse(srcIdx,
              throw new EngineExecutionException(EngineError.internal("Aggregate column missing from required fields")))
          }
        }
        val maxGroups = PaimonQueryExecutor.MaxAggregateGroups
        val parallelism = math.max(1, request.limits.parallelism)
        val control = new StreamControl
        val columns = query.outputFields.map(_.name)
        val types = query.outputFields.map(_.logicalType.asSQLString)

        val partialMaps = Source(scan.splits)
          .mapAsyncUnordered(parallelism) { split =>
            Future(aggregateSingleSplit(builder, split, scan, groupPositions, aggPositions, aggPlan, maxGroups))(blockingExecutionContext)
          }
          .viaMat(KillSwitches.single)(Keep.right)
          .watchTermination() { (killSwitch, terminated) =>
            leaseId.foreach { id =>
              terminated.onComplete(_ => releaseConsumerLease(query.table, id))(blockingExecutionContext)
            }
            control.materialized(killSwitch, terminated)
            NotUsed
          }

        val mergedRows = partialMaps
          .fold(mutable.LinkedHashMap.empty[Vector[Any], Array[PaimonQueryExecutor.AggState]]) { (global, partial) =>
            partial.foreach { case (key, localStates) =>
              global.get(key) match {
                case Some(existing) =>
                  var i = 0
                  while (i < existing.length) {
                    existing(i).merge(localStates(i))
                    i += 1
                  }
                case None =>
                  if (global.size >= maxGroups) {
                    throw new EngineExecutionException(
                      EngineError.scanLimitExceeded(s"GROUP BY cardinality exceeded maximum of $maxGroups groups"))
                  }
                  global.put(key, localStates)
              }
            }
            global
          }
          .mapConcat(finalizeAggregateGroups(_, query, aggPlan))

        val entity = mergedRows
          .via(new PreviewJsonEncoder(columns, types, query.limit, maxResultBytes = request.limits.maxResultBytes))
          .completionTimeout(request.limits.timeoutMillis.millis)
        Some(QueryHandle(entity, () => control.cancel()))
      case _ => None
    }
  }

  private def aggregateSingleSplit(
      builder: ReadBuilder,
      split: Split,
      scan: PlannedScan,
      groupPositions: Vector[Int],
      aggPositions: Vector[Option[Int]],
      aggPlan: AggregatePlan,
      maxGroups: Int): mutable.HashMap[Vector[Any], Array[PaimonQueryExecutor.AggState]] = {
    val local = mutable.HashMap.empty[Vector[Any], Array[PaimonQueryExecutor.AggState]]
    val reader = try builder.newRead().createReader(split)
    catch {
      case failure if PaimonSplitSource.isSnapshotExpired(failure) =>
        throw new EngineExecutionException(EngineError.snapshotExpired("The target Paimon snapshot has expired"), failure)
      case NonFatal(failure) =>
        throw new EngineExecutionException(EngineError.internal("Failed to open Paimon split reader"), failure)
    }
    try {
      var batch = reader.readBatch()
      while (batch != null) {
        try {
          var internalRow = batch.next()
          while (internalRow != null) {
            val row = InternalRowConverter.convert(internalRow, scan.readType) match {
              case Right(v)  => v
              case Left(err) => throw new EngineExecutionException(err)
            }
            val passed = scan.residual.test(row) match {
              case Right(b)  => b
              case Left(err) => throw new EngineExecutionException(err)
            }
            if (passed) {
              val key = groupPositions.map(row)
              val states = local.getOrElseUpdate(key, {
                if (local.size >= maxGroups) {
                  throw new EngineExecutionException(
                    EngineError.scanLimitExceeded(s"GROUP BY cardinality exceeded maximum of $maxGroups groups"))
                }
                aggPlan.aggregates.map(spec => PaimonQueryExecutor.AggState.create(spec.op)).toArray
              })
              var i = 0
              while (i < states.length) {
                val value = aggPositions(i).map(row).orNull
                states(i).accumulate(value)
                i += 1
              }
            }
            internalRow = batch.next()
          }
        } finally {
          batch.releaseBatch()
        }
        batch = reader.readBatch()
      }
    } finally {
      try reader.close() catch { case NonFatal(_) => () }
    }
    local
  }

  private def finalizeAggregateGroups(
      groups: mutable.LinkedHashMap[Vector[Any], Array[PaimonQueryExecutor.AggState]],
      query: PhysicalQuery,
      aggPlan: AggregatePlan): Vector[Vector[Any]] = {
    val rawAggRows: Vector[Vector[Any]] =
      if (groups.isEmpty && aggPlan.groupBySourceIndexes.isEmpty) {
        val emptyStates = aggPlan.aggregates.map(spec => PaimonQueryExecutor.AggState.create(spec.op).result())
        Vector(emptyStates)
      } else {
        groups.iterator.map { case (key, states) =>
          key ++ states.iterator.map(_.result()).toVector
        }.toVector
      }

    val projected = rawAggRows.map(row => query.outputFields.map(f => row(f.sourceIndex)))
    val ordered =
      if (query.orderBy.isEmpty) projected
      else {
        val cmp = PaimonQueryExecutor.rowComparator(query.orderBy)
        projected.sortWith((a, b) => cmp.compare(a, b) < 0)
      }
    ordered.take(query.limit + 1)
  }

  private def createHandle(
      request: QueryRequest,
      query: PhysicalQuery,
      scan: PlannedScan,
      rows: Source[Vector[Any], Future[Done]],
      leaseId: Option[String]): QueryHandle = {
    val control = new StreamControl
    val columns = query.outputFields.map(_.name)
    val types = query.outputFields.map(_.logicalType.asSQLString)
    val controlledRows = e2eReadHook.instrument(request, query.table, rows)
      .viaMat(KillSwitches.single)(Keep.both)
      .mapMaterializedValue { case (readersCompleted, killSwitch) =>
        leaseId.foreach { id =>
          readersCompleted.onComplete(_ => releaseConsumerLease(query.table, id))(blockingExecutionContext)
        }
        control.materialized(killSwitch, readersCompleted)
        NotUsed
      }

    val processedRows: Source[Vector[Any], NotUsed] = query.aggregate match {
      case Some(aggPlan) =>
        aggregateAndSort(controlledRows, query, aggPlan)
      case None if query.orderBy.nonEmpty =>
        sortTopN(controlledRows, query, scan.outputIndexes)
      case None =>
        controlledRows
          .map(project(_, scan.outputIndexes))
          .take(query.limit.toLong + 1L)
    }

    val entity = processedRows
      .via(new PreviewJsonEncoder(
        columns, types, query.limit, maxResultBytes = request.limits.maxResultBytes))
      .completionTimeout(request.limits.timeoutMillis.millis)
    QueryHandle(entity, () => control.cancel())
  }

  private def sortTopN(
      rows: Source[Vector[Any], NotUsed],
      query: PhysicalQuery,
      outputIndexes: Vector[Int]): Source[Vector[Any], NotUsed] = {
    val bySource = query.requiredSourceFields.zipWithIndex.toMap
    val sortSpecs = query.orderBy.map { spec =>
      val pos = bySource.getOrElse(spec.fieldIndex,
        throw new EngineExecutionException(EngineError.internal("Sort column index is missing from required fields")))
      spec.copy(fieldIndex = pos)
    }
    val capacity = query.limit + 1
    val forwardCmp = PaimonQueryExecutor.rowComparator(sortSpecs)
    val reverseCmp = forwardCmp.reversed()

    rows.fold(new PriorityQueue[Vector[Any]](math.max(1, math.min(capacity, 1024)), reverseCmp)) { (heap, row) =>
      if (capacity > 0) {
        if (heap.size() < capacity) {
          heap.offer(row)
        } else if (forwardCmp.compare(row, heap.peek()) < 0) {
          heap.poll()
          heap.offer(row)
        }
      }
      heap
    }.mapConcat { heap =>
      val sorted = new Array[Vector[Any]](heap.size())
      var i = heap.size() - 1
      while (i >= 0) {
        sorted(i) = project(heap.poll(), outputIndexes)
        i -= 1
      }
      sorted.toVector
    }
  }

  private def aggregateAndSort(
      rows: Source[Vector[Any], NotUsed],
      query: PhysicalQuery,
      aggPlan: AggregatePlan): Source[Vector[Any], NotUsed] = {
    val bySource = query.requiredSourceFields.zipWithIndex.toMap
    val groupPositions = aggPlan.groupBySourceIndexes.map { srcIdx =>
      bySource.getOrElse(srcIdx,
        throw new EngineExecutionException(EngineError.internal("GROUP BY column missing from required fields")))
    }
    val aggPositions = aggPlan.aggregates.map { spec =>
      spec.sourceIndex.map { srcIdx =>
        bySource.getOrElse(srcIdx,
          throw new EngineExecutionException(EngineError.internal("Aggregate column missing from required fields")))
      }
    }
    val maxGroups = PaimonQueryExecutor.MaxAggregateGroups

    rows.fold(mutable.LinkedHashMap.empty[Vector[Any], Array[PaimonQueryExecutor.AggState]]) { (groups, row) =>
      val key = groupPositions.map(row)
      val states = groups.getOrElseUpdate(key, {
        if (groups.size >= maxGroups) {
          throw new EngineExecutionException(
            EngineError.scanLimitExceeded(s"GROUP BY cardinality exceeded maximum of $maxGroups groups"))
        }
        aggPlan.aggregates.map(spec => PaimonQueryExecutor.AggState.create(spec.op)).toArray
      })
      var i = 0
      while (i < states.length) {
        val value = aggPositions(i).map(row).orNull
        states(i).accumulate(value)
        i += 1
      }
      groups
    }.mapConcat(finalizeAggregateGroups(_, query, aggPlan))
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
  val MaxAggregateGroups: Int = 100000

  def apply(
      sqlPlanner: SqlPlanner,
      metadataProvider: TableMetadataProvider,
      predicateCompiler: PredicateCompiler,
      scanPlanner: PaimonScanPlanner,
      e2eReadHook: E2eReadHook = E2eReadHook.Disabled,
      catalogs: Option[CatalogRegistry] = None,
      consumerLeaseEnabled: Boolean = false)(implicit system: ActorSystem): PaimonQueryExecutor = {
    val acquire: (TableRef, Long, String) => Unit = (ref, snapId, leaseId) => {
      if (consumerLeaseEnabled) {
        catalogs.foreach { reg =>
          reg.table(ref).foreach {
            case fsTable: FileStoreTable =>
              try {
                val cm = new ConsumerManager(fsTable.fileIO(), fsTable.location())
                cm.resetConsumer(leaseId, new Consumer(snapId))
              } catch { case NonFatal(_) => () }
            case _ => ()
          }
        }
      }
    }
    val release: (TableRef, String) => Unit = (ref, leaseId) => {
      if (consumerLeaseEnabled) {
        catalogs.foreach { reg =>
          reg.table(ref).foreach {
            case fsTable: FileStoreTable =>
              try {
                val cm = new ConsumerManager(fsTable.fileIO(), fsTable.location())
                cm.deleteConsumer(leaseId)
              } catch { case NonFatal(_) => () }
            case _ => ()
          }
        }
      }
    }
    new PaimonQueryExecutor(
      request =>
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
      e2eReadHook,
      acquire,
      release)
  }

  private[runtime] def rowComparator(specs: Vector[SortSpec]): Comparator[Vector[Any]] =
    (left: Vector[Any], right: Vector[Any]) => {
      var result = 0
      var i = 0
      while (i < specs.size && result == 0) {
        val spec = specs(i)
        val a = left(spec.fieldIndex)
        val b = right(spec.fieldIndex)
        result = compareValues(a, b, spec.ascending, spec.nullsFirst)
        i += 1
      }
      result
    }

  private[runtime] def compareValues(a: Any, b: Any, ascending: Boolean, nullsFirst: Boolean): Int = {
    if (a == null && b == null) 0
    else if (a == null) if (nullsFirst) -1 else 1
    else if (b == null) if (nullsFirst) 1 else -1
    else {
      val raw = compareNonNull(a, b)
      if (ascending) raw else -raw
    }
  }

  @SuppressWarnings(Array("unchecked"))
  private[runtime] def compareNonNull(a: Any, b: Any): Int = (a, b) match {
    case (x: java.lang.Number, y: java.lang.Number) =>
      (x, y) match {
        case (bd1: JBigDecimal, bd2: JBigDecimal) => bd1.compareTo(bd2)
        case (d1: java.lang.Double, d2: java.lang.Double) => java.lang.Double.compare(d1, d2)
        case (f1: java.lang.Float, f2: java.lang.Float) => java.lang.Float.compare(f1, f2)
        case _ => java.lang.Long.compare(x.longValue(), y.longValue())
      }
    case (x: Comparable[Any @unchecked], y) if x.getClass == y.getClass =>
      x.compareTo(y)
    case (x, y) =>
      x.toString.compareTo(y.toString)
  }

  private[runtime] sealed trait AggState {
    def accumulate(value: Any): Unit
    def merge(other: AggState): Unit
    def result(): Any
  }

  private[runtime] object AggState {
    def create(op: AggOp): AggState = op match {
      case AggOp.CountStar => new CountStarState
      case AggOp.CountCol  => new CountColState
      case AggOp.Sum       => new SumState
      case AggOp.Min       => new MinMaxState(isMin = true)
      case AggOp.Max       => new MinMaxState(isMin = false)
    }
  }

  private final class CountStarState extends AggState {
    private var count: Long = 0L
    override def accumulate(value: Any): Unit = count += 1L
    override def merge(other: AggState): Unit = other match {
      case o: CountStarState => count += o.count
      case _                 => ()
    }
    override def result(): Any = java.lang.Long.valueOf(count)
  }

  private final class CountColState extends AggState {
    private var count: Long = 0L
    override def accumulate(value: Any): Unit = if (value != null) count += 1L
    override def merge(other: AggState): Unit = other match {
      case o: CountColState => count += o.count
      case _                => ()
    }
    override def result(): Any = java.lang.Long.valueOf(count)
  }

  private final class SumState extends AggState {
    private var seen = false
    private var longSum: Long = 0L
    private var doubleSum: Double = 0.0
    private var decimalSum: JBigDecimal = null
    private var mode: Int = 0 // 0=long, 1=double, 2=decimal

    override def accumulate(value: Any): Unit = if (value != null) {
      seen = true
      value match {
        case bd: JBigDecimal =>
          mode = 2
          decimalSum = if (decimalSum == null) bd else decimalSum.add(bd)
        case d: java.lang.Double =>
          mode = 1
          doubleSum += d.doubleValue()
        case f: java.lang.Float =>
          mode = 1
          doubleSum += f.doubleValue()
        case n: java.lang.Number =>
          longSum += n.longValue()
        case _ => ()
      }
    }

    override def merge(other: AggState): Unit = other match {
      case o: SumState if o.seen =>
        seen = true
        if (o.mode == 2 || mode == 2) {
          mode = 2
          val a = if (decimalSum != null) decimalSum else if (mode == 1) JBigDecimal.valueOf(doubleSum) else JBigDecimal.valueOf(longSum)
          val b = if (o.decimalSum != null) o.decimalSum else if (o.mode == 1) JBigDecimal.valueOf(o.doubleSum) else JBigDecimal.valueOf(o.longSum)
          decimalSum = a.add(b)
        } else if (o.mode == 1 || mode == 1) {
          mode = 1
          doubleSum = (if (mode == 1) doubleSum else longSum.toDouble) + (if (o.mode == 1) o.doubleSum else o.longSum.toDouble)
        } else {
          longSum += o.longSum
        }
      case _ => ()
    }

    override def result(): Any = {
      if (!seen) null
      else mode match {
        case 2 => decimalSum
        case 1 => java.lang.Double.valueOf(doubleSum)
        case _ => java.lang.Long.valueOf(longSum)
      }
    }
  }

  private final class MinMaxState(isMin: Boolean) extends AggState {
    private var best: Any = null
    override def accumulate(value: Any): Unit = if (value != null) {
      if (best == null) best = value
      else {
        val cmp = compareNonNull(value, best)
        if ((isMin && cmp < 0) || (!isMin && cmp > 0)) best = value
      }
    }
    override def merge(other: AggState): Unit = other match {
      case o: MinMaxState if o.best != null => accumulate(o.best)
      case _                                => ()
    }
    override def result(): Any = best
  }
}
