package com.company.paimon.queryserver.sql

import com.company.paimon.queryserver.plan.TableRef
import com.company.paimon.queryserver.protocol.EngineError
import org.apache.paimon.types.RowType

trait TableMetadataProvider {
  def resolve(ref: TableRef): Either[EngineError, ResolvedTable]
}

final case class ResolvedTable(ref: TableRef, rowType: RowType)
