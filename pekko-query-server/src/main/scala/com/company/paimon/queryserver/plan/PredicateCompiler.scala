package com.company.paimon.queryserver.plan

import com.company.paimon.queryserver.protocol.EngineError
import com.google.common.collect.{BoundType, Range}
import org.apache.calcite.avatica.util.ByteString
import org.apache.calcite.rel.`type`.RelDataType
import org.apache.calcite.rel.logical.LogicalValues
import org.apache.calcite.rex.{RexCall, RexInputRef, RexLiteral, RexNode, RexSubQuery, RexUnknownAs}
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.`type`.SqlTypeName
import org.apache.calcite.util.{DateString, NlsString, Sarg, TimeString, TimestampString}
import org.apache.paimon.predicate.{Predicate, PredicateBuilder}
import org.apache.paimon.types.{DataType, DataTypeRoot, DecimalType, RowType}

import java.math.{BigDecimal, BigInteger, RoundingMode}
import java.time.{Instant, LocalDate, LocalDateTime, LocalTime, ZoneOffset}
import java.util.Base64
import scala.jdk.CollectionConverters._
import scala.language.existentials
import scala.util.control.NonFatal

final class PredicateCompiler {
  import PredicateCompilerInternals._

  def compile(
      predicate: RexNode,
      rowType: RowType,
      requiredSourceIndexes: Vector[Int]): Either[EngineError, CompiledPredicate] =
    for {
      sourceToRow <- validateRequiredIndexes(rowType, requiredSourceIndexes)
      expression <- compileNode(predicate, rowType, sourceToRow)
    } yield new CompiledPredicate(
      expression.pushdown.map(pushdown => SpecFactory(rowType, pushdown.spec)),
      RowPredicate.exact(expression.evaluate))

  private def validateRequiredIndexes(
      rowType: RowType,
      required: Vector[Int]): Either[EngineError, Map[Int, Int]] = {
    if (required.distinct.size != required.size) {
      Left(EngineError.internal("Required source indexes contain duplicates"))
    } else if (required.exists(index => index < 0 || index >= rowType.getFieldCount)) {
      Left(EngineError.internal("Required source index is out of range"))
    } else Right(required.zipWithIndex.toMap)
  }

  private def compileNode(
      node: RexNode,
      rowType: RowType,
      sourceToRow: Map[Int, Int]): Either[EngineError, CompiledExpression] = node match {
    case subQuery: RexSubQuery => compileSubQuery(subQuery, rowType, sourceToRow)
    case call: RexCall         => compileCall(call, rowType, sourceToRow)
    case _                     => Left(EngineError.unsupportedSql(s"Unsupported predicate expression: ${node.getKind}"))
  }

  private def compileCall(
      call: RexCall,
      rowType: RowType,
      sourceToRow: Map[Int, Int]): Either[EngineError, CompiledExpression] = call.getKind match {
    case SqlKind.EQUALS | SqlKind.NOT_EQUALS | SqlKind.LESS_THAN | SqlKind.LESS_THAN_OR_EQUAL |
        SqlKind.GREATER_THAN | SqlKind.GREATER_THAN_OR_EQUAL =>
      compileComparison(call, rowType, sourceToRow)
    case SqlKind.IS_NULL | SqlKind.IS_NOT_NULL => compileNullCheck(call, rowType, sourceToRow)
    case SqlKind.AND    => compileAnd(call, rowType, sourceToRow)
    case SqlKind.OR     => compileOr(call, rowType, sourceToRow)
    case SqlKind.NOT    => compileNot(call, rowType, sourceToRow)
    case SqlKind.SEARCH => compileSearch(call, rowType, sourceToRow)
    case SqlKind.IN     => compileDirectIn(call, rowType, sourceToRow)
    case unsupported    => Left(EngineError.unsupportedSql(s"Unsupported predicate expression: $unsupported"))
  }

  private def compileComparison(
      call: RexCall,
      rowType: RowType,
      sourceToRow: Map[Int, Int]): Either[EngineError, CompiledExpression] = {
    if (call.operands.size() != 2) Left(EngineError.unsupportedSql("Comparison must have exactly two operands"))
    else {
      val left = call.operands.get(0)
      val right = call.operands.get(1)
      for {
        leftField <- fieldOperand(left, rowType, sourceToRow)
        rightField <- fieldOperand(right, rowType, sourceToRow)
        oriented <- (leftField, rightField) match {
          case (Some(field), None) => Right((field, right, call.getKind))
          case (None, Some(field)) => Right((field, left, call.getKind.reverse()))
          case _ => Left(EngineError.unsupportedSql("Comparison requires one column and one literal"))
        }
        (field, literalNode, kind) = oriented
        decoded <- foldLiteral(literalNode, field)
      } yield decoded match {
        case None => CompiledExpression(_ => Right(SqlTruth.Unknown), None)
        case Some(value) =>
          val pushdown = paimonLiteral(field, value).map { literal =>
            Pushdown(ComparisonSpec(kind, field.sourceIndex, literal), complete = true, negatable = true)
          }
          CompiledExpression(comparisonEvaluator(field, value, kind), pushdown)
      }
    }
  }

  private def compileNullCheck(
      call: RexCall,
      rowType: RowType,
      sourceToRow: Map[Int, Int]): Either[EngineError, CompiledExpression] = {
    if (call.operands.size() != 1) Left(EngineError.unsupportedSql("Null check must have exactly one operand"))
    else fieldOperand(call.operands.get(0), rowType, sourceToRow).flatMap {
      case Some(field) =>
        val isNull = call.getKind == SqlKind.IS_NULL
        val evaluate: Evaluation = row => rowValue(row, field).map { raw =>
          if ((raw == null) == isNull) SqlTruth.True else SqlTruth.False
        }
        Right(CompiledExpression(
          evaluate,
          Some(Pushdown(NullSpec(field.sourceIndex, isNull), complete = true, negatable = true))))
      case None => Left(EngineError.unsupportedSql("Null check requires a column"))
    }
  }

  private def compileAnd(
      call: RexCall,
      rowType: RowType,
      sourceToRow: Map[Int, Int]): Either[EngineError, CompiledExpression] =
    compileChildren(call, rowType, sourceToRow).flatMap { children =>
      if (children.isEmpty) Left(EngineError.unsupportedSql("AND requires operands"))
      else {
        val pushed = children.flatMap(_.pushdown)
        val pushdown = if (pushed.isEmpty) None else Some(Pushdown(
          combineAnd(pushed.map(_.spec)),
          complete = children.forall(_.pushdown.exists(_.complete)),
          negatable = children.forall(_.pushdown.exists(value => value.complete && value.negatable))))
        Right(CompiledExpression(andEvaluation(children), pushdown))
      }
    }

  private def compileOr(
      call: RexCall,
      rowType: RowType,
      sourceToRow: Map[Int, Int]): Either[EngineError, CompiledExpression] =
    compileChildren(call, rowType, sourceToRow).flatMap { children =>
      if (children.isEmpty) Left(EngineError.unsupportedSql("OR requires operands"))
      else {
        val complete = children.map(_.pushdown).collect { case Some(value) if value.complete => value }
        val pushdown = if (complete.size != children.size) None else Some(Pushdown(
          combineOr(complete.map(_.spec)),
          complete = true,
          negatable = complete.forall(_.negatable)))
        Right(CompiledExpression(orEvaluation(children), pushdown))
      }
    }

  private def compileNot(
      call: RexCall,
      rowType: RowType,
      sourceToRow: Map[Int, Int]): Either[EngineError, CompiledExpression] = {
    if (call.operands.size() != 1) Left(EngineError.unsupportedSql("NOT requires exactly one operand"))
    else compileNode(call.operands.get(0), rowType, sourceToRow).map { child =>
      val pushdown = child.pushdown
        .filter(value => value.complete && value.negatable)
        .map(value => Pushdown(NegatedSpec(value.spec), complete = true, negatable = true))
      CompiledExpression(row => child.evaluate(row).map(_.not), pushdown)
    }
  }

  private def compileChildren(
      call: RexCall,
      rowType: RowType,
      sourceToRow: Map[Int, Int]): Either[EngineError, Vector[CompiledExpression]] =
    sequence(call.operands.asScala.toVector.map(compileNode(_, rowType, sourceToRow)))

  private def compileSearch(
      call: RexCall,
      rowType: RowType,
      sourceToRow: Map[Int, Int]): Either[EngineError, CompiledExpression] = {
    if (call.operands.size() != 2) Left(EngineError.unsupportedSql("SEARCH must have exactly two operands"))
    else for {
      field <- requireField(call.operands.get(0), rowType, sourceToRow, "SEARCH")
      literal <- call.operands.get(1) match {
        case value: RexLiteral if value.getValue.isInstanceOf[Sarg[_]] => Right(value)
        case _ => Left(EngineError.unsupportedSql("SEARCH requires a literal Sarg"))
      }
      sarg = literal.getValue.asInstanceOf[Sarg[_]]
      pointSet <- sargPointSet(sarg)
      decoded <- sequence(pointSet.values.map(raw => decodeRawForType(raw, field.effectiveType)))
    } yield compileInValues(field, decoded.map(Some(_)), pointSet.complemented, sarg.nullAs)
  }

  private def compileDirectIn(
      call: RexCall,
      rowType: RowType,
      sourceToRow: Map[Int, Int]): Either[EngineError, CompiledExpression] = {
    if (call.operands.size() < 2) Left(EngineError.unsupportedSql("IN requires a column and literal values"))
    else for {
      field <- requireField(call.operands.get(0), rowType, sourceToRow, "IN")
      literals <- sequence(call.operands.asScala.drop(1).toVector.map(foldLiteral(_, field)))
    } yield compileInValues(field, literals, complemented = false, RexUnknownAs.UNKNOWN)
  }

  private def compileSubQuery(
      subQuery: RexSubQuery,
      rowType: RowType,
      sourceToRow: Map[Int, Int]): Either[EngineError, CompiledExpression] = {
    if (subQuery.getKind != SqlKind.IN || subQuery.operands.size() != 1) {
      Left(EngineError.unsupportedSql("Only literal IN subqueries are supported"))
    } else subQuery.rel match {
      case values: LogicalValues =>
        for {
          field <- requireField(subQuery.operands.get(0), rowType, sourceToRow, "IN")
          literals <- sequence(values.getTuples.asScala.toVector.map { tuple =>
            if (tuple.size() != 1) Left(EngineError.unsupportedSql("IN values must contain one literal column"))
            else foldLiteral(tuple.get(0), field)
          })
        } yield compileInValues(field, literals, complemented = false, RexUnknownAs.UNKNOWN)
      case _ => Left(EngineError.unsupportedSql("Non-literal IN is not supported"))
    }
  }

  private def compileInValues(
      field: FieldOperand,
      values: Vector[Option[ScalarValue]],
      complemented: Boolean,
      nullAs: RexUnknownAs): CompiledExpression = {
    val nonNull = values.flatten
    val hasNull = nonNull.size != values.size
    val evaluate: Evaluation = row => rowValue(row, field).flatMap { raw =>
      if (raw == null) Right(truthFromUnknownAs(nullAs))
      else decodeRowValue(raw, field).flatMap { actual =>
        sequence(nonNull.map(compare(actual, _))).map { comparisons =>
          val matches = comparisons.contains(0)
          if (!complemented) {
            if (matches) SqlTruth.True else if (hasNull) SqlTruth.Unknown else SqlTruth.False
          } else if (matches) SqlTruth.False
          else if (hasNull) SqlTruth.Unknown
          else SqlTruth.True
        }
      }
    }

    val converted = nonNull.map(paimonLiteral(field, _))
    val pushdown = if (values.isEmpty || hasNull || converted.exists(_.isEmpty) || nullAs == RexUnknownAs.TRUE) None
    else Some(Pushdown(
      InSpec(field.sourceIndex, converted.flatten, complemented),
      complete = true,
      negatable = nullAs == RexUnknownAs.UNKNOWN))
    CompiledExpression(evaluate, pushdown)
  }

  private def requireField(
      node: RexNode,
      rowType: RowType,
      sourceToRow: Map[Int, Int],
      operation: String): Either[EngineError, FieldOperand] =
    fieldOperand(node, rowType, sourceToRow).flatMap {
      case Some(field) => Right(field)
      case None        => Left(EngineError.unsupportedSql(s"$operation requires a column"))
    }

  private def fieldOperand(
      node: RexNode,
      rowType: RowType,
      sourceToRow: Map[Int, Int]): Either[EngineError, Option[FieldOperand]] = node match {
    case input: RexInputRef =>
      val sourceIndex = input.getIndex
      if (sourceIndex < 0 || sourceIndex >= rowType.getFieldCount) {
        Left(EngineError.internal("Predicate source index is out of range"))
      } else sourceToRow.get(sourceIndex) match {
        case None => Left(EngineError.internal(s"Predicate source index $sourceIndex is missing from required indexes"))
        case Some(rowIndex) =>
          val dataType = rowType.getTypeAt(sourceIndex)
          supportedScalar(dataType).map(_ => Some(FieldOperand(
            sourceIndex,
            rowIndex,
            dataType,
            input.getType,
            input.getType,
            Vector.empty)))
      }
    case cast: RexCall if cast.getKind == SqlKind.CAST && cast.operands.size() == 1 =>
      fieldOperand(cast.operands.get(0), rowType, sourceToRow).flatMap {
        case Some(field) if losslessColumnCast(field.effectiveType, cast.getType) =>
          Right(Some(field.copy(
            effectiveType = cast.getType,
            casts = field.casts :+ (field.effectiveType -> cast.getType))))
        case Some(_) => Left(EngineError.unsupportedSql("Only proven lossless column casts are supported"))
        case None    => Right(None)
      }
    case cast: RexCall if cast.getKind == SqlKind.CAST || cast.getKind == SqlKind.SAFE_CAST =>
      Left(EngineError.unsupportedSql("Only proven lossless column casts are supported"))
    case _ => Right(None)
  }

  private def supportedScalar(dataType: DataType): Either[EngineError, Unit] = dataType.getTypeRoot match {
    case DataTypeRoot.BOOLEAN | DataTypeRoot.TINYINT | DataTypeRoot.SMALLINT | DataTypeRoot.INTEGER |
        DataTypeRoot.BIGINT | DataTypeRoot.FLOAT | DataTypeRoot.DOUBLE | DataTypeRoot.DECIMAL |
        DataTypeRoot.CHAR | DataTypeRoot.VARCHAR | DataTypeRoot.BINARY | DataTypeRoot.VARBINARY |
        DataTypeRoot.DATE | DataTypeRoot.TIME_WITHOUT_TIME_ZONE | DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE |
        DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE => Right(())
    case unsupported => Left(EngineError.unsupportedType(s"Unsupported predicate type root: $unsupported"))
  }

  private def foldLiteral(node: RexNode, field: FieldOperand): Either[EngineError, Option[ScalarValue]] =
    foldLiteralNode(node).flatMap {
      case None => Right(None)
      case Some((value, literalType)) => castLiteral(value, literalType, field.effectiveType).map(Some(_))
    }

  private def foldLiteralNode(node: RexNode): Either[EngineError, Option[(ScalarValue, RelDataType)]] = node match {
    case literal: RexLiteral if literal.isNull => Right(None)
    case literal: RexLiteral => decodeRexLiteral(literal).map(value => Some(value -> literal.getType))
    case cast: RexCall if cast.getKind == SqlKind.CAST && cast.operands.size() == 1 =>
      foldLiteralNode(cast.operands.get(0)).flatMap {
        case None => Right(None)
        case Some((value, sourceType)) => castLiteral(value, sourceType, cast.getType).map(castValue => Some(castValue -> cast.getType))
      }
    case _: RexCall => Left(EngineError.unsupportedSql("Only deterministic literal CAST expressions are supported"))
    case _ => Left(EngineError.unsupportedSql("Predicate value must be a literal"))
  }

  private def decodeRexLiteral(literal: RexLiteral): Either[EngineError, ScalarValue] = {
    val raw = literal.getType.getSqlTypeName match {
      case SqlTypeName.DATE => literal.getValueAs(classOf[DateString])
      case SqlTypeName.TIME => literal.getValueAs(classOf[TimeString])
      case SqlTypeName.TIMESTAMP | SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE =>
        literal.getValueAs(classOf[TimestampString])
      case _ => literal.getValue3
    }
    decodeRawForType(raw, literal.getType)
  }

  private def decodeRawForType(raw: Any, dataType: RelDataType): Either[EngineError, ScalarValue] =
    try {
      dataType.getSqlTypeName match {
        case SqlTypeName.BOOLEAN => raw match {
          case value: java.lang.Boolean => Right(BooleanValue(value.booleanValue()))
          case _ => incompatibleLiteral
        }
        case SqlTypeName.TINYINT | SqlTypeName.SMALLINT | SqlTypeName.INTEGER | SqlTypeName.BIGINT |
            SqlTypeName.DECIMAL => exactDecimal(raw).map(DecimalValue)
        case SqlTypeName.REAL => finiteFloat(raw).map(value => FloatingValue(value.toDouble, single = true))
        case SqlTypeName.DOUBLE => finiteDouble(raw).map(value => FloatingValue(value, single = false))
        case SqlTypeName.CHAR | SqlTypeName.VARCHAR => raw match {
          case value: NlsString => Right(StringValue(value.getValue))
          case value: String    => Right(StringValue(value))
          case _ => incompatibleLiteral
        }
        case SqlTypeName.BINARY | SqlTypeName.VARBINARY => raw match {
          case value: ByteString => Right(BinaryValue(value.getBytes.toVector))
          case value: Array[Byte] => Right(BinaryValue(value.toVector))
          case _ => incompatibleLiteral
        }
        case SqlTypeName.DATE => raw match {
          case value: DateString => Right(DateValue(LocalDate.ofEpochDay(value.getDaysSinceEpoch.toLong)))
          case value: java.lang.Integer => Right(DateValue(LocalDate.ofEpochDay(value.longValue())))
          case _ => incompatibleLiteral
        }
        case SqlTypeName.TIME => raw match {
          case value: TimeString => Right(TimeValue(LocalTime.parse(value.toString)))
          case value: java.lang.Integer => Right(TimeValue(LocalTime.ofNanoOfDay(value.longValue() * 1000000L)))
          case _ => incompatibleLiteral
        }
        case SqlTypeName.TIMESTAMP => raw match {
          case value: TimestampString => Right(TimestampValue(parseLocalTimestamp(value.toString)))
          case value: java.lang.Long =>
            Right(TimestampValue(LocalDateTime.ofInstant(Instant.ofEpochMilli(value.longValue()), PredicateCompiler.SessionTimeZone)))
          case _ => incompatibleLiteral
        }
        case SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE => raw match {
          case value: TimestampString => Right(InstantValue(parseLocalTimestamp(value.toString).toInstant(PredicateCompiler.SessionTimeZone)))
          case value: java.lang.Long  => Right(InstantValue(Instant.ofEpochMilli(value.longValue())))
          case _ => incompatibleLiteral
        }
        case unsupported => Left(EngineError.unsupportedSql(s"Unsupported predicate literal type: $unsupported"))
      }
    } catch {
      case NonFatal(_) => incompatibleLiteral
    }

  private def castLiteral(
      value: ScalarValue,
      source: RelDataType,
      target: RelDataType): Either[EngineError, ScalarValue] = {
    val sourceName = source.getSqlTypeName
    val targetName = target.getSqlTypeName
    (value, sourceName, targetName) match {
      case (decimal: DecimalValue, from, to) if numericType(from) && numericType(to) =>
        castNumericLiteral(decimal, target)
      case (floating: FloatingValue, SqlTypeName.REAL, SqlTypeName.DOUBLE) => Right(floating.copy(single = false))
      case (floating: FloatingValue, from, to) if from == to => Right(floating)
      case (value: BooleanValue, SqlTypeName.BOOLEAN, SqlTypeName.BOOLEAN) => Right(value)
      case (StringValue(text), from, to) if stringType(from) && stringType(to) =>
        if ((to == SqlTypeName.CHAR) && text.length <= target.getPrecision) {
          Right(StringValue(padString(text, target.getPrecision)))
        } else if (to == SqlTypeName.VARCHAR && text.length <= target.getPrecision) Right(StringValue(text))
        else Left(EngineError.unsupportedSql("Literal CAST would truncate a character value"))
      case (BinaryValue(bytes), from, to) if binaryType(from) && binaryType(to) =>
        if (to == SqlTypeName.BINARY && bytes.size <= target.getPrecision) {
          Right(BinaryValue(padBinary(bytes, target.getPrecision)))
        } else if (to == SqlTypeName.VARBINARY && bytes.size <= target.getPrecision) Right(BinaryValue(bytes))
        else Left(EngineError.unsupportedSql("Literal CAST would truncate a binary value"))
      case (value: DateValue, SqlTypeName.DATE, SqlTypeName.DATE) => Right(value)
      case (value @ TimeValue(time), SqlTypeName.TIME, SqlTypeName.TIME) =>
        if (precisionFits(time.getNano, target.getPrecision)) Right(value)
        else Left(EngineError.unsupportedSql("Literal CAST would truncate temporal precision"))
      case (value @ TimestampValue(timestamp), SqlTypeName.TIMESTAMP, SqlTypeName.TIMESTAMP) =>
        if (precisionFits(timestamp.getNano, target.getPrecision)) Right(value)
        else Left(EngineError.unsupportedSql("Literal CAST would truncate temporal precision"))
      case (TimestampValue(timestamp), SqlTypeName.TIMESTAMP, SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE) =>
        if (precisionFits(timestamp.getNano, target.getPrecision)) {
          Right(InstantValue(timestamp.toInstant(PredicateCompiler.SessionTimeZone)))
        } else Left(EngineError.unsupportedSql("Literal CAST would truncate temporal precision"))
      case (value @ InstantValue(instant), SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE,
          SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE) =>
        if (precisionFits(instant.getNano, target.getPrecision)) Right(value)
        else Left(EngineError.unsupportedSql("Literal CAST would truncate temporal precision"))
      case _ => Left(EngineError.unsupportedSql("Literal CAST is not proven exact"))
    }
  }

  private def castNumericLiteral(value: DecimalValue, target: RelDataType): Either[EngineError, ScalarValue] =
    target.getSqlTypeName match {
      case SqlTypeName.TINYINT => exactNumber(value.value)(_.byteValueExact()).map(_ => value).toRight(
        EngineError.unsupportedSql("Literal CAST would overflow TINYINT"))
      case SqlTypeName.SMALLINT => exactNumber(value.value)(_.shortValueExact()).map(_ => value).toRight(
        EngineError.unsupportedSql("Literal CAST would overflow SMALLINT"))
      case SqlTypeName.INTEGER => exactNumber(value.value)(_.intValueExact()).map(_ => value).toRight(
        EngineError.unsupportedSql("Literal CAST would overflow INTEGER"))
      case SqlTypeName.BIGINT => exactNumber(value.value)(_.longValueExact()).map(_ => value).toRight(
        EngineError.unsupportedSql("Literal CAST would overflow BIGINT"))
      case SqlTypeName.DECIMAL =>
        exactNumber(value.value)(_.setScale(target.getScale, RoundingMode.UNNECESSARY))
          .filter(_.precision() <= target.getPrecision)
          .map(DecimalValue)
          .toRight(EngineError.unsupportedSql("Literal CAST would round or overflow DECIMAL"))
      case SqlTypeName.REAL =>
        val converted = value.value.floatValue()
        if (converted.isFinite && new BigDecimal(converted.toDouble).compareTo(value.value) == 0) {
          Right(FloatingValue(converted.toDouble, single = true))
        } else Left(EngineError.unsupportedSql("Literal CAST would round or overflow REAL"))
      case SqlTypeName.DOUBLE =>
        val converted = value.value.doubleValue()
        if (converted.isFinite && new BigDecimal(converted).compareTo(value.value) == 0) {
          Right(FloatingValue(converted, single = false))
        } else Left(EngineError.unsupportedSql("Literal CAST would round or overflow DOUBLE"))
      case _ => Left(EngineError.unsupportedSql("Literal numeric CAST is not supported"))
    }

  private def comparisonEvaluator(field: FieldOperand, literal: ScalarValue, kind: SqlKind): Evaluation = row =>
    rowValue(row, field).flatMap { raw =>
      if (raw == null) Right(SqlTruth.Unknown)
      else decodeRowValue(raw, field).flatMap(compare(_, literal)).map { ordering =>
        val passes = kind match {
          case SqlKind.EQUALS                => ordering == 0
          case SqlKind.NOT_EQUALS            => ordering != 0
          case SqlKind.LESS_THAN             => ordering < 0
          case SqlKind.LESS_THAN_OR_EQUAL    => ordering <= 0
          case SqlKind.GREATER_THAN          => ordering > 0
          case SqlKind.GREATER_THAN_OR_EQUAL => ordering >= 0
          case _                             => false
        }
        if (passes) SqlTruth.True else SqlTruth.False
      }
    }

  private def decodeRowValue(raw: Any, field: FieldOperand): Either[EngineError, ScalarValue] = {
    val decoded = try field.dataType.getTypeRoot match {
      case DataTypeRoot.BOOLEAN => raw match {
        case value: java.lang.Boolean => Right(BooleanValue(value.booleanValue()))
        case _ => incompatibleRow(field)
      }
      case DataTypeRoot.TINYINT => raw match {
        case value: java.lang.Byte => Right(DecimalValue(BigDecimal.valueOf(value.longValue())))
        case _ => incompatibleRow(field)
      }
      case DataTypeRoot.SMALLINT => raw match {
        case value: java.lang.Short => Right(DecimalValue(BigDecimal.valueOf(value.longValue())))
        case _ => incompatibleRow(field)
      }
      case DataTypeRoot.INTEGER => raw match {
        case value: java.lang.Integer => Right(DecimalValue(BigDecimal.valueOf(value.longValue())))
        case _ => incompatibleRow(field)
      }
      case DataTypeRoot.BIGINT => raw match {
        case value: java.lang.Long => Right(DecimalValue(BigDecimal.valueOf(value.longValue())))
        case _ => incompatibleRow(field)
      }
      case DataTypeRoot.DECIMAL => raw match {
        case value: BigDecimal => Right(DecimalValue(value))
        case _ => incompatibleRow(field)
      }
      case DataTypeRoot.FLOAT => raw match {
        case value: java.lang.Float if value.floatValue().isFinite =>
          Right(FloatingValue(value.floatValue().toDouble, single = true))
        case _ => incompatibleRow(field)
      }
      case DataTypeRoot.DOUBLE => raw match {
        case value: java.lang.Double if value.doubleValue().isFinite =>
          Right(FloatingValue(value.doubleValue(), single = false))
        case _ => incompatibleRow(field)
      }
      case DataTypeRoot.CHAR | DataTypeRoot.VARCHAR => raw match {
        case value: String if validVariableLength(value.length, field.sourceType) =>
          val normalized = if (field.sourceType.getSqlTypeName == SqlTypeName.CHAR) {
            padString(value, field.sourceType.getPrecision)
          } else value
          Right(StringValue(normalized))
        case _ => incompatibleRow(field)
      }
      case DataTypeRoot.BINARY | DataTypeRoot.VARBINARY => decodeRowBinary(raw, field)
      case DataTypeRoot.DATE => raw match {
        case value: String    => Right(DateValue(LocalDate.parse(value)))
        case value: LocalDate => Right(DateValue(value))
        case _ => incompatibleRow(field)
      }
      case DataTypeRoot.TIME_WITHOUT_TIME_ZONE => raw match {
        case value: String    => validateRowTime(LocalTime.parse(value), field)
        case value: LocalTime => validateRowTime(value, field)
        case _ => incompatibleRow(field)
      }
      case DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE => raw match {
        case value: String        => validateRowTimestamp(parseLocalTimestamp(value), field)
        case value: LocalDateTime => validateRowTimestamp(value, field)
        case _ => incompatibleRow(field)
      }
      case DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE => raw match {
        case value: String  => validateRowInstant(Instant.parse(value), field)
        case value: Instant => validateRowInstant(value, field)
        case _ => incompatibleRow(field)
      }
      case _ => incompatibleRow(field)
    } catch {
      case NonFatal(_) => incompatibleRow(field)
    }
    decoded.flatMap(applyColumnCasts(_, field))
  }

  private def decodeRowBinary(raw: Any, field: FieldOperand): Either[EngineError, ScalarValue] = {
    val bytes = raw match {
      case value: String =>
        try Right(Base64.getDecoder.decode(value).toVector)
        catch { case NonFatal(_) => incompatibleRow(field) }
      case value: Vector[_] if value.forall(_.isInstanceOf[Byte]) => Right(value.map(_.asInstanceOf[Byte]))
      case value: Array[Byte] => Right(value.toVector)
      case _ => incompatibleRow(field)
    }
    bytes.flatMap { value =>
      if (!validVariableLength(value.size, field.sourceType)) incompatibleRow(field)
      else if (field.sourceType.getSqlTypeName == SqlTypeName.BINARY) {
        Right(BinaryValue(padBinary(value, field.sourceType.getPrecision)))
      } else Right(BinaryValue(value))
    }
  }

  private def applyColumnCasts(value: ScalarValue, field: FieldOperand): Either[EngineError, ScalarValue] =
    field.casts.foldLeft[Either[EngineError, ScalarValue]](Right(value)) { case (result, (source, target)) =>
      result.flatMap { current =>
        castLiteral(current, source, target).left.map(_ =>
          EngineError.internal(s"Row value for source index ${field.sourceIndex} cannot satisfy its proven cast"))
      }
    }

  private def compare(left: ScalarValue, right: ScalarValue): Either[EngineError, Int] = (left, right) match {
    case (DecimalValue(a), DecimalValue(b))         => Right(a.compareTo(b))
    case (FloatingValue(a, _), FloatingValue(b, _)) =>
      Right(if (a == b) 0 else java.lang.Double.compare(a, b))
    case (BooleanValue(a), BooleanValue(b))         => Right(java.lang.Boolean.compare(a, b))
    case (StringValue(a), StringValue(b))           => Right(a.compareTo(b))
    case (DateValue(a), DateValue(b))               => Right(a.compareTo(b))
    case (TimeValue(a), TimeValue(b))               => Right(a.compareTo(b))
    case (TimestampValue(a), TimestampValue(b))     => Right(a.compareTo(b))
    case (InstantValue(a), InstantValue(b))         => Right(a.compareTo(b))
    case (BinaryValue(a), BinaryValue(b))           => Right(compareBinary(a, b))
    case _ => Left(EngineError.internal("Residual predicate received incompatible value representations"))
  }

  private def compareBinary(left: Vector[Byte], right: Vector[Byte]): Int = {
    val shared = math.min(left.size, right.size)
    var index = 0
    while (index < shared) {
      val compared = Integer.compare(java.lang.Byte.toUnsignedInt(left(index)), java.lang.Byte.toUnsignedInt(right(index)))
      if (compared != 0) return compared
      index += 1
    }
    Integer.compare(left.size, right.size)
  }

  private def paimonLiteral(field: FieldOperand, value: ScalarValue): Option[Any] = {
    val javaValue = (field.dataType.getTypeRoot, value) match {
      case (DataTypeRoot.BOOLEAN, BooleanValue(v)) => Some(Boolean.box(v))
      case (DataTypeRoot.TINYINT, DecimalValue(v)) => exactNumber(v)(_.byteValueExact()).map(Byte.box)
      case (DataTypeRoot.SMALLINT, DecimalValue(v)) => exactNumber(v)(_.shortValueExact()).map(Short.box)
      case (DataTypeRoot.INTEGER, DecimalValue(v)) => exactNumber(v)(_.intValueExact()).map(Int.box)
      case (DataTypeRoot.BIGINT, DecimalValue(v)) => exactNumber(v)(_.longValueExact()).map(Long.box)
      case (DataTypeRoot.FLOAT, FloatingValue(v, _)) =>
        val single = v.toFloat
        if (single.isFinite && single.toDouble == v) Some(Float.box(single)) else None
      case (DataTypeRoot.DOUBLE, FloatingValue(v, _)) if v.isFinite => Some(Double.box(v))
      case (DataTypeRoot.DECIMAL, DecimalValue(v)) =>
        val decimalType = field.dataType.asInstanceOf[DecimalType]
        exactNumber(v)(_.setScale(decimalType.getScale, RoundingMode.UNNECESSARY))
          .filter(_.precision() <= decimalType.getPrecision)
      case (DataTypeRoot.CHAR, StringValue(v)) if v.length >= field.sourceType.getPrecision &&
          v.drop(field.sourceType.getPrecision).forall(_ == ' ') => Some(v.take(field.sourceType.getPrecision))
      case (DataTypeRoot.VARCHAR, StringValue(v)) => Some(v)
      case (DataTypeRoot.DATE, DateValue(v)) => Some(v)
      case (DataTypeRoot.TIME_WITHOUT_TIME_ZONE, TimeValue(v)) if v.getNano % 1000000 == 0 => Some(v)
      case (DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE, TimestampValue(v)) => Some(v)
      case (DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE, InstantValue(v)) => Some(v)
      case (DataTypeRoot.BINARY | DataTypeRoot.VARBINARY, BinaryValue(_)) => None
      case _ => None
    }
    javaValue.flatMap { raw =>
      try Some(PredicateBuilder.convertJavaObject(field.dataType, raw))
      catch { case NonFatal(_) => None }
    }
  }

  private def losslessColumnCast(source: RelDataType, target: RelDataType): Boolean = {
    val sourceName = source.getSqlTypeName
    val targetName = target.getSqlTypeName
    if (sourceName == targetName) sourceName match {
      case SqlTypeName.CHAR | SqlTypeName.VARCHAR | SqlTypeName.BINARY | SqlTypeName.VARBINARY |
          SqlTypeName.TIME | SqlTypeName.TIMESTAMP | SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE =>
        target.getPrecision >= source.getPrecision
      case SqlTypeName.DECIMAL =>
        target.getScale >= source.getScale &&
          target.getPrecision - target.getScale >= source.getPrecision - source.getScale
      case SqlTypeName.BOOLEAN | SqlTypeName.TINYINT | SqlTypeName.SMALLINT | SqlTypeName.INTEGER |
          SqlTypeName.BIGINT | SqlTypeName.REAL | SqlTypeName.DOUBLE | SqlTypeName.DATE => true
      case _ => false
    } else {
      (integralRank(sourceName), integralRank(targetName)) match {
        case (Some(from), Some(to)) => to >= from
        case _ => sourceName == SqlTypeName.REAL && targetName == SqlTypeName.DOUBLE
      }
    }
  }

  private def sargPointSet(sarg: Sarg[_]): Either[EngineError, PointSet] = {
    val (ranges, complemented) = if (sarg.isPoints) (sarg.rangeSet.asRanges(), false)
    else if (sarg.isComplementedPoints) (sarg.rangeSet.complement().asRanges(), true)
    else return Left(EngineError.unsupportedSql("SEARCH supports only literal IN point sets"))

    val values = ranges.asScala.toVector.map(_.asInstanceOf[Range[_]]).map { range =>
      if (range.hasLowerBound && range.hasUpperBound &&
          range.lowerBoundType() == BoundType.CLOSED && range.upperBoundType() == BoundType.CLOSED &&
          range.lowerEndpoint() == range.upperEndpoint()) Right(range.lowerEndpoint())
      else Left(EngineError.unsupportedSql("SEARCH supports only literal IN point sets"))
    }
    sequence(values).map(PointSet(_, complemented))
  }

  private def andEvaluation(children: Vector[CompiledExpression]): Evaluation = row => {
    def loop(index: Int, accumulated: SqlTruth): Either[EngineError, SqlTruth] =
      if (index >= children.size || accumulated == SqlTruth.False) Right(accumulated)
      else children(index).evaluate(row).flatMap(next => loop(index + 1, accumulated.and(next)))
    loop(0, SqlTruth.True)
  }

  private def orEvaluation(children: Vector[CompiledExpression]): Evaluation = row => {
    def loop(index: Int, accumulated: SqlTruth): Either[EngineError, SqlTruth] =
      if (index >= children.size || accumulated == SqlTruth.True) Right(accumulated)
      else children(index).evaluate(row).flatMap(next => loop(index + 1, accumulated.or(next)))
    loop(0, SqlTruth.False)
  }

  private def rowValue(row: Vector[Any], field: FieldOperand): Either[EngineError, Any] =
    row.lift(field.rowIndex).toRight(EngineError.internal(
      s"Residual row is missing required value for source index ${field.sourceIndex}"))

  private def validateRowTime(value: LocalTime, field: FieldOperand): Either[EngineError, ScalarValue] =
    if (precisionFits(value.getNano, field.sourceType.getPrecision)) Right(TimeValue(value)) else incompatibleRow(field)

  private def validateRowTimestamp(value: LocalDateTime, field: FieldOperand): Either[EngineError, ScalarValue] =
    if (precisionFits(value.getNano, field.sourceType.getPrecision)) Right(TimestampValue(value)) else incompatibleRow(field)

  private def validateRowInstant(value: Instant, field: FieldOperand): Either[EngineError, ScalarValue] =
    if (precisionFits(value.getNano, field.sourceType.getPrecision)) Right(InstantValue(value)) else incompatibleRow(field)

  private def validVariableLength(length: Int, dataType: RelDataType): Boolean =
    length <= dataType.getPrecision

  private def precisionFits(nanos: Int, precision: Int): Boolean =
    precision >= 9 || nanos % math.pow(10, 9 - precision).toInt == 0

  private def padString(value: String, length: Int): String = value + (" " * (length - value.length))

  private def padBinary(value: Vector[Byte], length: Int): Vector[Byte] =
    value ++ Vector.fill(length - value.size)(0.toByte)

  private def parseLocalTimestamp(value: String): LocalDateTime =
    LocalDateTime.parse(value.replace(' ', 'T'))

  private def exactDecimal(value: Any): Either[EngineError, BigDecimal] = value match {
    case decimal: BigDecimal       => Right(decimal)
    case integer: BigInteger       => Right(new BigDecimal(integer))
    case number: java.lang.Byte    => Right(BigDecimal.valueOf(number.longValue()))
    case number: java.lang.Short   => Right(BigDecimal.valueOf(number.longValue()))
    case number: java.lang.Integer => Right(BigDecimal.valueOf(number.longValue()))
    case number: java.lang.Long    => Right(BigDecimal.valueOf(number.longValue()))
    case _                         => incompatibleLiteral
  }

  private def finiteFloat(value: Any): Either[EngineError, Float] = value match {
    case number: java.lang.Float if number.floatValue().isFinite => Right(number.floatValue())
    case decimal: BigDecimal =>
      val converted = decimal.floatValue()
      if (converted.isFinite && new BigDecimal(converted.toDouble).compareTo(decimal) == 0) Right(converted)
      else Left(EngineError.unsupportedSql("Floating literal would round or overflow REAL"))
    case integer: BigInteger => finiteFloat(new BigDecimal(integer))
    case number: java.lang.Byte    => finiteFloat(BigDecimal.valueOf(number.longValue()))
    case number: java.lang.Short   => finiteFloat(BigDecimal.valueOf(number.longValue()))
    case number: java.lang.Integer => finiteFloat(BigDecimal.valueOf(number.longValue()))
    case number: java.lang.Long    => finiteFloat(BigDecimal.valueOf(number.longValue()))
    case _ => incompatibleLiteral
  }

  private def finiteDouble(value: Any): Either[EngineError, Double] = value match {
    case number: java.lang.Double if number.doubleValue().isFinite => Right(number.doubleValue())
    case number: java.lang.Float if number.floatValue().isFinite   => Right(number.doubleValue())
    case decimal: BigDecimal =>
      val converted = decimal.doubleValue()
      if (converted.isFinite && new BigDecimal(converted).compareTo(decimal) == 0) Right(converted)
      else Left(EngineError.unsupportedSql("Floating literal would round or overflow DOUBLE"))
    case integer: BigInteger => finiteDouble(new BigDecimal(integer))
    case number: java.lang.Byte    => finiteDouble(BigDecimal.valueOf(number.longValue()))
    case number: java.lang.Short   => finiteDouble(BigDecimal.valueOf(number.longValue()))
    case number: java.lang.Integer => finiteDouble(BigDecimal.valueOf(number.longValue()))
    case number: java.lang.Long    => finiteDouble(BigDecimal.valueOf(number.longValue()))
    case _ => incompatibleLiteral
  }

  private def numericType(value: SqlTypeName): Boolean =
    integralRank(value).nonEmpty || value == SqlTypeName.DECIMAL || value == SqlTypeName.REAL || value == SqlTypeName.DOUBLE

  private def stringType(value: SqlTypeName): Boolean = value == SqlTypeName.CHAR || value == SqlTypeName.VARCHAR

  private def binaryType(value: SqlTypeName): Boolean = value == SqlTypeName.BINARY || value == SqlTypeName.VARBINARY

  private def integralRank(value: SqlTypeName): Option[Int] = value match {
    case SqlTypeName.TINYINT  => Some(0)
    case SqlTypeName.SMALLINT => Some(1)
    case SqlTypeName.INTEGER  => Some(2)
    case SqlTypeName.BIGINT   => Some(3)
    case _                    => None
  }

  private def truthFromUnknownAs(value: RexUnknownAs): SqlTruth = value match {
    case RexUnknownAs.TRUE    => SqlTruth.True
    case RexUnknownAs.FALSE   => SqlTruth.False
    case RexUnknownAs.UNKNOWN => SqlTruth.Unknown
  }

  private def incompatibleLiteral[A]: Either[EngineError, A] =
    Left(EngineError.unsupportedSql("Predicate literal is not compatible with its declared type"))

  private def incompatibleRow[A](field: FieldOperand): Either[EngineError, A] =
    Left(EngineError.internal(s"Row value for source index ${field.sourceIndex} does not match ${field.dataType}"))

  private def exactNumber[A](value: BigDecimal)(convert: BigDecimal => A): Option[A] =
    try Some(convert(value)) catch { case _: ArithmeticException => None }

  private def sequence[A](values: Vector[Either[EngineError, A]]): Either[EngineError, Vector[A]] =
    values.foldLeft[Either[EngineError, Vector[A]]](Right(Vector.empty)) { (result, value) =>
      for {
        accumulated <- result
        next <- value
      } yield accumulated :+ next
    }
}

object PredicateCompiler {
  val SessionTimeZone: ZoneOffset = ZoneOffset.UTC
}

private object PredicateCompilerInternals {
  type Evaluation = Vector[Any] => Either[EngineError, SqlTruth]

  final case class FieldOperand(
      sourceIndex: Int,
      rowIndex: Int,
      dataType: DataType,
      sourceType: RelDataType,
      effectiveType: RelDataType,
      casts: Vector[(RelDataType, RelDataType)])

  sealed trait PushdownSpec {
    def materialize(builder: PredicateBuilder): Predicate
  }

  final case class ComparisonSpec(kind: SqlKind, sourceIndex: Int, literal: Any) extends PushdownSpec {
    override def materialize(builder: PredicateBuilder): Predicate = kind match {
      case SqlKind.EQUALS                => builder.equal(sourceIndex, literal)
      case SqlKind.NOT_EQUALS            => builder.notEqual(sourceIndex, literal)
      case SqlKind.LESS_THAN             => builder.lessThan(sourceIndex, literal)
      case SqlKind.LESS_THAN_OR_EQUAL    => builder.lessOrEqual(sourceIndex, literal)
      case SqlKind.GREATER_THAN          => builder.greaterThan(sourceIndex, literal)
      case SqlKind.GREATER_THAN_OR_EQUAL => builder.greaterOrEqual(sourceIndex, literal)
      case unsupported => throw new IllegalStateException(s"Unsupported compiled comparison: $unsupported")
    }
  }

  final case class NullSpec(sourceIndex: Int, isNull: Boolean) extends PushdownSpec {
    override def materialize(builder: PredicateBuilder): Predicate =
      if (isNull) builder.isNull(sourceIndex) else builder.isNotNull(sourceIndex)
  }

  final case class InSpec(sourceIndex: Int, literals: Vector[Any], complemented: Boolean) extends PushdownSpec {
    override def materialize(builder: PredicateBuilder): Predicate = {
      val values = literals.map(_.asInstanceOf[Object]).asJava
      if (complemented) builder.notIn(sourceIndex, values) else builder.in(sourceIndex, values)
    }
  }

  final case class AndSpec(children: Vector[PushdownSpec]) extends PushdownSpec {
    override def materialize(builder: PredicateBuilder): Predicate =
      PredicateBuilder.and(children.map(_.materialize(builder)).asJava)
  }

  final case class OrSpec(children: Vector[PushdownSpec]) extends PushdownSpec {
    override def materialize(builder: PredicateBuilder): Predicate =
      PredicateBuilder.or(children.map(_.materialize(builder)).asJava)
  }

  final case class NegatedSpec(child: PushdownSpec) extends PushdownSpec {
    override def materialize(builder: PredicateBuilder): Predicate =
      child.materialize(builder).negate().orElseThrow(() =>
        new IllegalStateException("Compiled pushdown was marked negatable but Paimon rejected negation"))
  }

  final case class SpecFactory(rowType: RowType, spec: PushdownSpec) extends PushdownFactory {
    override def materialize(): Predicate = spec.materialize(new PredicateBuilder(rowType))
  }

  def combineAnd(children: Vector[PushdownSpec]): PushdownSpec =
    if (children.size == 1) children.head else AndSpec(children)

  def combineOr(children: Vector[PushdownSpec]): PushdownSpec =
    if (children.size == 1) children.head else OrSpec(children)

  final case class Pushdown(spec: PushdownSpec, complete: Boolean, negatable: Boolean)
  final case class CompiledExpression(evaluate: Evaluation, pushdown: Option[Pushdown])
  final case class PointSet(values: Vector[Any], complemented: Boolean)

  sealed trait ScalarValue
  final case class DecimalValue(value: BigDecimal) extends ScalarValue
  final case class FloatingValue(value: Double, single: Boolean) extends ScalarValue
  final case class BooleanValue(value: Boolean) extends ScalarValue
  final case class StringValue(value: String) extends ScalarValue
  final case class DateValue(value: LocalDate) extends ScalarValue
  final case class TimeValue(value: LocalTime) extends ScalarValue
  final case class TimestampValue(value: LocalDateTime) extends ScalarValue
  final case class InstantValue(value: Instant) extends ScalarValue
  final case class BinaryValue(value: Vector[Byte]) extends ScalarValue
}
