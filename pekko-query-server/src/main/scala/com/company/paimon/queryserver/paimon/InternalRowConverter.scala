package com.company.paimon.queryserver.paimon

import com.company.paimon.queryserver.protocol.EngineError
import org.apache.paimon.data.{DataGetters, InternalArray, InternalMap, InternalRow}
import org.apache.paimon.types.{ArrayType, DataType, DataTypeRoot, DecimalType, LocalZonedTimestampType, MapType, RowType, TimestampType}

import java.time.{Instant, LocalDate, LocalTime}
import java.util.Base64
import scala.collection.immutable.VectorMap
import scala.util.control.NonFatal

object InternalRowConverter {
  def convert(row: InternalRow, rowType: RowType): Either[EngineError, Vector[Any]] = {
    if (row == null || rowType == null) Left(malformed)
    else try {
      validateType(rowType).flatMap { _ =>
        if (row.getFieldCount != rowType.getFieldCount) Left(malformed)
        else convertFields(row, rowType)
      }
    } catch {
      case NonFatal(_) => Left(malformed)
    }
  }

  private def convertFields(row: InternalRow, rowType: RowType): Either[EngineError, Vector[Any]] = {
    val values = Vector.newBuilder[Any]
    var index = 0
    while (index < rowType.getFieldCount) {
      value(row, index, rowType.getTypeAt(index)) match {
        case Left(error)      => return Left(error)
        case Right(converted) => values += converted
      }
      index += 1
    }
    Right(values.result())
  }

  private def validateType(dataType: DataType): Either[EngineError, Unit] = {
    if (dataType == null) Left(malformed)
    else dataType.getTypeRoot match {
      case DataTypeRoot.BOOLEAN | DataTypeRoot.TINYINT | DataTypeRoot.SMALLINT | DataTypeRoot.INTEGER |
          DataTypeRoot.BIGINT | DataTypeRoot.FLOAT | DataTypeRoot.DOUBLE | DataTypeRoot.DECIMAL |
          DataTypeRoot.CHAR | DataTypeRoot.VARCHAR | DataTypeRoot.BINARY | DataTypeRoot.VARBINARY |
          DataTypeRoot.DATE | DataTypeRoot.TIME_WITHOUT_TIME_ZONE | DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE |
          DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE => Right(())
      case DataTypeRoot.ARRAY => validateType(dataType.asInstanceOf[ArrayType].getElementType)
      case DataTypeRoot.MAP =>
        val mapType = dataType.asInstanceOf[MapType]
        mapType.getKeyType.getTypeRoot match {
          case DataTypeRoot.CHAR | DataTypeRoot.VARCHAR => validateType(mapType.getValueType)
          case unsupported => Left(EngineError.unsupportedType(s"Unsupported Paimon map key type root: $unsupported"))
        }
      case DataTypeRoot.ROW =>
        val rowType = dataType.asInstanceOf[RowType]
        var index = 0
        while (index < rowType.getFieldCount) {
          validateType(rowType.getTypeAt(index)) match {
            case Left(error) => return Left(error)
            case Right(_)    => ()
          }
          index += 1
        }
        Right(())
      case unsupported => Left(EngineError.unsupportedType(s"Unsupported Paimon type root: $unsupported"))
    }
  }

  private def value(container: DataGetters, index: Int, dataType: DataType): Either[EngineError, Any] = {
    if (container == null || dataType == null) Left(malformed)
    else if (container.isNullAt(index)) Right(null)
    else dataType.getTypeRoot match {
      case DataTypeRoot.BOOLEAN => Right(container.getBoolean(index))
      case DataTypeRoot.TINYINT => Right(container.getByte(index))
      case DataTypeRoot.SMALLINT => Right(container.getShort(index))
      case DataTypeRoot.INTEGER => Right(container.getInt(index))
      case DataTypeRoot.BIGINT => Right(container.getLong(index))
      case DataTypeRoot.FLOAT =>
        val converted = container.getFloat(index)
        if (converted.isFinite) Right(converted) else Left(malformed)
      case DataTypeRoot.DOUBLE =>
        val converted = container.getDouble(index)
        if (converted.isFinite) Right(converted) else Left(malformed)
      case DataTypeRoot.DECIMAL =>
        val decimalType = dataType.asInstanceOf[DecimalType]
        Option(container.getDecimal(index, decimalType.getPrecision, decimalType.getScale))
          .map(decimal => Right(decimal.toBigDecimal): Either[EngineError, Any])
          .getOrElse(Left(malformed))
      case DataTypeRoot.CHAR | DataTypeRoot.VARCHAR =>
        Option(container.getString(index)).map(value => Right(value.toString): Either[EngineError, Any])
          .getOrElse(Left(malformed))
      case DataTypeRoot.BINARY | DataTypeRoot.VARBINARY =>
        Option(container.getBinary(index)).map(bytes => Right(Base64.getEncoder.encodeToString(bytes)): Either[EngineError, Any])
          .getOrElse(Left(malformed))
      case DataTypeRoot.DATE => Right(LocalDate.ofEpochDay(container.getInt(index).toLong).toString)
      case DataTypeRoot.TIME_WITHOUT_TIME_ZONE =>
        Right(LocalTime.ofNanoOfDay(container.getInt(index).toLong * 1000000L).toString)
      case DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE =>
        val timestampType = dataType.asInstanceOf[TimestampType]
        Option(container.getTimestamp(index, timestampType.getPrecision))
          .map(timestamp => Right(timestamp.toLocalDateTime.toString): Either[EngineError, Any])
          .getOrElse(Left(malformed))
      case DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE =>
        val timestampType = dataType.asInstanceOf[LocalZonedTimestampType]
        Option(container.getTimestamp(index, timestampType.getPrecision))
          .map { timestamp =>
            val instant = Instant.ofEpochMilli(timestamp.getMillisecond)
              .plusNanos(timestamp.getNanoOfMillisecond.toLong)
            Right(instant.toString): Either[EngineError, Any]
          }
          .getOrElse(Left(malformed))
      case DataTypeRoot.ARRAY => convertArray(container.getArray(index), dataType.asInstanceOf[ArrayType])
      case DataTypeRoot.ROW => convertRow(container.getRow(index, dataType.asInstanceOf[RowType].getFieldCount), dataType.asInstanceOf[RowType])
      case DataTypeRoot.MAP => convertMap(container.getMap(index), dataType.asInstanceOf[MapType])
      case unsupported => Left(EngineError.unsupportedType(s"Unsupported Paimon type root: $unsupported"))
    }
  }

  private def convertArray(array: InternalArray, arrayType: ArrayType): Either[EngineError, Vector[Any]] = {
    if (array == null || array.size() < 0) Left(malformed)
    else {
      val values = Vector.newBuilder[Any]
      var index = 0
      while (index < array.size()) {
        value(array, index, arrayType.getElementType) match {
          case Left(error)      => return Left(error)
          case Right(converted) => values += converted
        }
        index += 1
      }
      Right(values.result())
    }
  }

  private def convertRow(row: InternalRow, rowType: RowType): Either[EngineError, Vector[Any]] = {
    if (row == null || row.getFieldCount != rowType.getFieldCount) Left(malformed)
    else convertFields(row, rowType)
  }

  private def convertMap(map: InternalMap, mapType: MapType): Either[EngineError, VectorMap[String, Any]] = {
    mapType.getKeyType.getTypeRoot match {
      case DataTypeRoot.CHAR | DataTypeRoot.VARCHAR => ()
      case unsupported => return Left(EngineError.unsupportedType(s"Unsupported Paimon map key type root: $unsupported"))
    }
    if (map == null || map.size() < 0) Left(malformed)
    else {
      val keys = map.keyArray()
      val values = map.valueArray()
      if (keys == null || values == null || keys.size() != map.size() || values.size() != map.size()) Left(malformed)
      else {
        val entries = Vector.newBuilder[(String, Any)]
        val rendered = scala.collection.mutable.HashSet.empty[String]
        var index = 0
        while (index < map.size()) {
          val key = value(keys, index, mapType.getKeyType) match {
            case Left(error)          => return Left(error)
            case Right(text: String)  => text
            case Right(_)             => return Left(malformed)
          }
          if (!rendered.add(key)) return Left(malformed)
          value(values, index, mapType.getValueType) match {
            case Left(error)      => return Left(error)
            case Right(converted) => entries += key -> converted
          }
          index += 1
        }
        Right(VectorMap.from(entries.result().sortBy(_._1)))
      }
    }
  }

  private def malformed: EngineError =
    EngineError.internal("Paimon row data does not match its declared type")
}
