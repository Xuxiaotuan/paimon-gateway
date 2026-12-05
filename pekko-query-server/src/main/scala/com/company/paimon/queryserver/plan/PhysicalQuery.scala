package com.company.paimon.queryserver.plan

import com.company.paimon.queryserver.protocol.QueryIdentity
import org.apache.calcite.rex.RexNode
import org.apache.paimon.types.DataType

final case class TableRef(catalog: String, database: String, table: String)

final case class OutputField(name: String, logicalType: DataType, sourceIndex: Int)

final case class SortSpec(
    fieldIndex: Int,
    ascending: Boolean,
    nullsFirst: Boolean)

sealed trait AggOp
object AggOp {
  case object CountStar extends AggOp
  case object CountCol extends AggOp
  case object Sum extends AggOp
  case object Min extends AggOp
  case object Max extends AggOp
}

final case class AggregateSpec(
    op: AggOp,
    sourceIndex: Option[Int],
    name: String,
    outputType: DataType)

final case class AggregatePlan(
    groupBySourceIndexes: Vector[Int],
    aggregates: Vector[AggregateSpec])

final case class PhysicalQuery(
    identity: QueryIdentity,
    table: TableRef,
    outputFields: Vector[OutputField],
    filter: Option[RexNode],
    requiredSourceFields: Vector[Int],
    limit: Int,
    requestedSnapshot: Option[Long],
    orderBy: Vector[SortSpec] = Vector.empty,
    aggregate: Option[AggregatePlan] = None)
