package com.company.paimon.queryserver.plan

import com.company.paimon.queryserver.protocol.EngineError
import org.apache.paimon.predicate.Predicate

object PlannerFailureFixture {
  val materializationFailure: CompiledPredicate = new CompiledPredicate(
    Some(new PushdownFactory {
      override def materialize(): Predicate = throw new IllegalStateException("predicate-secret")
    }),
    new RowPredicate {
      override def test(row: Vector[Any]): Either[EngineError, Boolean] = Right(true)
    })

  def residualOnlyIntEquals(index: Int, expected: Int): CompiledPredicate = new CompiledPredicate(
    None,
    new RowPredicate {
      override def test(row: Vector[Any]): Either[EngineError, Boolean] =
        row.lift(index) match {
          case Some(value: java.lang.Integer) => Right(value.intValue() == expected)
          case _ => Left(EngineError.internal("Residual test row is invalid"))
        }
    })
}
