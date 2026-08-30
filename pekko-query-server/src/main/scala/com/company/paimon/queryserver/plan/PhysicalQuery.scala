package com.company.paimon.queryserver.plan

import com.company.paimon.queryserver.protocol.QueryIdentity
import org.apache.calcite.rex.RexNode
import org.apache.paimon.types.DataType

final case class TableRef(catalog: String, database: String, table: String)

final case class OutputField(name: String, logicalType: DataType, sourceIndex: Int)

final case class PhysicalQuery(
    identity: QueryIdentity,
    table: TableRef,
    outputFields: Vector[OutputField],
    filter: Option[RexNode],
    requiredSourceFields: Vector[Int],
    limit: Int,
    requestedSnapshot: Option[Long])
