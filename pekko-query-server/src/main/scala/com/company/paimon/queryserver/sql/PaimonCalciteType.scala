package com.company.paimon.queryserver.sql

import com.company.paimon.queryserver.protocol.EngineError
import org.apache.calcite.rel.`type`.{RelDataType, RelDataTypeFactory, RelDataTypeSystem, RelDataTypeSystemImpl}
import org.apache.calcite.sql.`type`.SqlTypeName
import org.apache.paimon.types._

import scala.jdk.CollectionConverters._

object PaimonCalciteType {
  val TypeSystem: RelDataTypeSystem = new RelDataTypeSystemImpl {
    override def getMaxNumericPrecision: Int = 38
    override def getMaxNumericScale: Int = 38

    override def getMaxPrecision(typeName: SqlTypeName): Int = typeName match {
      case SqlTypeName.TIME | SqlTypeName.TIMESTAMP | SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE => 9
      case SqlTypeName.CHAR | SqlTypeName.VARCHAR | SqlTypeName.BINARY | SqlTypeName.VARBINARY => Int.MaxValue
      case _ => super.getMaxPrecision(typeName)
    }
  }

  def toCalcite(dataType: DataType, typeFactory: RelDataTypeFactory): Either[EngineError, RelDataType] = {
    val converted = dataType.getTypeRoot match {
      case DataTypeRoot.BOOLEAN => sqlType(typeFactory, SqlTypeName.BOOLEAN)
      case DataTypeRoot.TINYINT => sqlType(typeFactory, SqlTypeName.TINYINT)
      case DataTypeRoot.SMALLINT => sqlType(typeFactory, SqlTypeName.SMALLINT)
      case DataTypeRoot.INTEGER => sqlType(typeFactory, SqlTypeName.INTEGER)
      case DataTypeRoot.BIGINT  => sqlType(typeFactory, SqlTypeName.BIGINT)
      case DataTypeRoot.FLOAT   => sqlType(typeFactory, SqlTypeName.REAL)
      case DataTypeRoot.DOUBLE  => sqlType(typeFactory, SqlTypeName.DOUBLE)
      case DataTypeRoot.DATE    => sqlType(typeFactory, SqlTypeName.DATE)
      case DataTypeRoot.DECIMAL =>
        val decimal = dataType.asInstanceOf[DecimalType]
        Right(typeFactory.createSqlType(SqlTypeName.DECIMAL, decimal.getPrecision, decimal.getScale))
      case DataTypeRoot.CHAR =>
        val charType = dataType.asInstanceOf[CharType]
        Right(typeFactory.createSqlType(SqlTypeName.CHAR, charType.getLength))
      case DataTypeRoot.VARCHAR =>
        val varchar = dataType.asInstanceOf[VarCharType]
        Right(typeFactory.createSqlType(SqlTypeName.VARCHAR, varchar.getLength))
      case DataTypeRoot.BINARY =>
        val binary = dataType.asInstanceOf[BinaryType]
        Right(typeFactory.createSqlType(SqlTypeName.BINARY, binary.getLength))
      case DataTypeRoot.VARBINARY =>
        val varbinary = dataType.asInstanceOf[VarBinaryType]
        Right(typeFactory.createSqlType(SqlTypeName.VARBINARY, varbinary.getLength))
      case DataTypeRoot.TIME_WITHOUT_TIME_ZONE =>
        val time = dataType.asInstanceOf[TimeType]
        Right(typeFactory.createSqlType(SqlTypeName.TIME, time.getPrecision))
      case DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE =>
        val timestamp = dataType.asInstanceOf[TimestampType]
        Right(typeFactory.createSqlType(SqlTypeName.TIMESTAMP, timestamp.getPrecision))
      case DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE =>
        val timestamp = dataType.asInstanceOf[LocalZonedTimestampType]
        Right(typeFactory.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, timestamp.getPrecision))
      case DataTypeRoot.ARRAY =>
        val array = dataType.asInstanceOf[ArrayType]
        toCalcite(array.getElementType, typeFactory).map(typeFactory.createArrayType(_, -1L))
      case DataTypeRoot.MAP =>
        val map = dataType.asInstanceOf[MapType]
        for {
          key <- toCalcite(map.getKeyType, typeFactory)
          value <- toCalcite(map.getValueType, typeFactory)
        } yield typeFactory.createMapType(key, value)
      case DataTypeRoot.ROW =>
        val row = dataType.asInstanceOf[RowType]
        row.getFields.asScala.foldLeft[Either[EngineError, RelDataTypeFactory.Builder]](
          Right(typeFactory.builder())) { (builder, field) =>
          for {
            current <- builder
            fieldType <- toCalcite(field.`type`(), typeFactory)
          } yield current.add(field.name(), fieldType)
        }.map(_.build())
      case unsupported =>
        Left(EngineError.unsupportedType(s"Unsupported Paimon type root: $unsupported"))
    }

    converted.map(typeFactory.createTypeWithNullability(_, dataType.isNullable))
  }

  private def sqlType(typeFactory: RelDataTypeFactory, typeName: SqlTypeName): Either[EngineError, RelDataType] =
    Right(typeFactory.createSqlType(typeName))
}
