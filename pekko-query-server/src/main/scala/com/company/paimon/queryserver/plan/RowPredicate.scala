package com.company.paimon.queryserver.plan

import com.company.paimon.queryserver.protocol.EngineError
import org.apache.paimon.predicate.Predicate

trait RowPredicate {
  def test(row: Vector[Any]): Either[EngineError, Boolean]
}

private[plan] trait PushdownFactory {
  def materialize(): Predicate
}

final class CompiledPredicate private[plan] (
    pushdownFactory: Option[PushdownFactory],
    val residual: RowPredicate) {
  def pushdown: Option[Predicate] = pushdownFactory.map(_.materialize())
}

private[plan] sealed trait SqlTruth {
  final def and(other: => SqlTruth): SqlTruth = this match {
    case SqlTruth.False   => SqlTruth.False
    case SqlTruth.True    => other
    case SqlTruth.Unknown => if (other == SqlTruth.False) SqlTruth.False else SqlTruth.Unknown
  }

  final def or(other: => SqlTruth): SqlTruth = this match {
    case SqlTruth.True    => SqlTruth.True
    case SqlTruth.False   => other
    case SqlTruth.Unknown => if (other == SqlTruth.True) SqlTruth.True else SqlTruth.Unknown
  }

  final def not: SqlTruth = this match {
    case SqlTruth.True    => SqlTruth.False
    case SqlTruth.False   => SqlTruth.True
    case SqlTruth.Unknown => SqlTruth.Unknown
  }
}

private[plan] object SqlTruth {
  case object True extends SqlTruth
  case object False extends SqlTruth
  case object Unknown extends SqlTruth
}

private[plan] object RowPredicate {
  def exact(evaluate: Vector[Any] => Either[EngineError, SqlTruth]): RowPredicate = new RowPredicate {
    override def test(row: Vector[Any]): Either[EngineError, Boolean] =
      evaluate(row).map(_ == SqlTruth.True)
  }
}
