package com.company.paimon.queryserver.sql

import com.company.paimon.queryserver.protocol.EngineError
import org.apache.calcite.jdbc.JavaTypeFactoryImpl
import org.apache.calcite.rel.`type`.{RelDataType, RelDataTypeFactory}
import org.apache.calcite.schema.{SchemaPlus, Table}
import org.apache.calcite.schema.impl.{AbstractSchema, AbstractTable}
import org.apache.calcite.tools.Frameworks
import org.apache.paimon.types.RowType

import java.util.Collections

final class CalciteSchema(table: ResolvedTable) extends AbstractSchema {
  override protected def getTableMap: java.util.Map[String, Table] =
    Collections.singletonMap(table.ref.table, new PaimonCalciteTable(table.rowType))
}

object CalciteSchema {
  def install(table: ResolvedTable): Either[EngineError, SchemaPlus] = {
    val validationFactory = new JavaTypeFactoryImpl(PaimonCalciteType.TypeSystem)
    PaimonCalciteType.toCalcite(table.rowType, validationFactory).map { _ =>
      val root = Frameworks.createRootSchema(true)
      root.add(table.ref.table, new PaimonCalciteTable(table.rowType))
      root.add(table.ref.database, new CalciteSchema(table))
      val catalog = root.add(table.ref.catalog, new AbstractSchema {})
      catalog.add(table.ref.database, new CalciteSchema(table))
      root
    }
  }
}

private final class PaimonCalciteTable(rowType: RowType) extends AbstractTable {
  override def getRowType(typeFactory: RelDataTypeFactory): RelDataType =
    PaimonCalciteType.toCalcite(rowType, typeFactory).fold(
      error => throw new IllegalArgumentException(error.message),
      converted => converted)
}
