package com.company.paimon.queryserver.plan

import com.google.common.collect.{ImmutableRangeSet, Range}
import com.company.paimon.queryserver.protocol.{QueryLimits, QueryRequest}
import com.company.paimon.queryserver.protocol.EngineError
import com.company.paimon.queryserver.sql.{PaimonCalciteType, ResolvedTable, SqlPlanner, TableMetadataProvider}
import org.apache.calcite.jdbc.JavaTypeFactoryImpl
import org.apache.calcite.rel.logical.LogicalValues
import org.apache.calcite.rex.{RexBuilder, RexInputRef, RexLiteral, RexNode, RexSubQuery, RexUnknownAs, RexVisitorImpl}
import org.apache.calcite.sql.SqlKind
import org.apache.calcite.sql.fun.SqlStdOperatorTable
import org.apache.calcite.sql.`type`.SqlTypeName
import org.apache.calcite.util.{Sarg, TimestampString}
import org.apache.paimon.data.{BinaryString, Decimal, Timestamp}
import org.apache.paimon.predicate.{CompoundPredicate, LeafPredicate, Predicate}
import org.apache.paimon.types.{DataType, DataTypes}
import org.scalatest.{EitherValues, OptionValues}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.math.{BigDecimal, BigInteger}
import java.util.{Base64, UUID}
import scala.jdk.CollectionConverters._

class PredicateCompilerSpec extends AnyWordSpec with Matchers with OptionValues with EitherValues {
  private val tableRef = TableRef("paimon", "default", "records")
  private val rowType = DataTypes.ROW(
    DataTypes.FIELD(0, "id", DataTypes.BIGINT()),
    DataTypes.FIELD(1, "name", DataTypes.STRING()),
    DataTypes.FIELD(2, "deleted", DataTypes.BOOLEAN()),
    DataTypes.FIELD(3, "amount", DataTypes.DECIMAL(10, 2)),
    DataTypes.FIELD(4, "event_date", DataTypes.DATE()),
    DataTypes.FIELD(5, "event_time", DataTypes.TIME(3)),
    DataTypes.FIELD(6, "event_ts", DataTypes.TIMESTAMP(3)),
    DataTypes.FIELD(7, "payload", DataTypes.BYTES()),
    DataTypes.FIELD(8, "tiny", DataTypes.TINYINT()),
    DataTypes.FIELD(9, "tags", DataTypes.ARRAY(DataTypes.INT())),
    DataTypes.FIELD(10, "other_id", DataTypes.BIGINT()),
    DataTypes.FIELD(11, "small", DataTypes.SMALLINT()),
    DataTypes.FIELD(12, "integer_value", DataTypes.INT()),
    DataTypes.FIELD(13, "real_value", DataTypes.FLOAT()),
    DataTypes.FIELD(14, "double_value", DataTypes.DOUBLE()),
    DataTypes.FIELD(15, "fixed_char", DataTypes.CHAR(3)),
    DataTypes.FIELD(16, "fixed_binary", DataTypes.BINARY(3)),
    DataTypes.FIELD(17, "event_time9", DataTypes.TIME(9)),
    DataTypes.FIELD(18, "event_ts9", DataTypes.TIMESTAMP(9)),
    DataTypes.FIELD(19, "observed_at", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)),
    DataTypes.FIELD(20, "observed_at9", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9)),
    DataTypes.FIELD(21, "varchar5", DataTypes.VARCHAR(5)),
    DataTypes.FIELD(22, "varbinary5", DataTypes.VARBINARY(5)))
  private val planner = new SqlPlanner(new TableMetadataProvider {
    override def resolve(ref: TableRef): Either[EngineError, ResolvedTable] =
      if (ref == tableRef) Right(ResolvedTable(tableRef, rowType))
      else Left(EngineError("TABLE_NOT_FOUND", s"Table not found: ${ref.table}"))
  })
  private val compiler = new PredicateCompiler
  private val typeFactory = new JavaTypeFactoryImpl(PaimonCalciteType.TypeSystem)
  private val rexBuilder = new RexBuilder(typeFactory)

  "PredicateCompiler" should {
    "implement every comparison truth table with null yielding SQL UNKNOWN" in {
      val cases = Vector(
        ("id = 10", "Equal", 10L, true, 11L, false),
        ("id <> 10", "NotEqual", 11L, true, 10L, false),
        ("id < 10", "LessThan", 9L, true, 10L, false),
        ("id <= 10", "LessOrEqual", 10L, true, 11L, false),
        ("id > 10", "GreaterThan", 11L, true, 10L, false),
        ("id >= 10", "GreaterOrEqual", 10L, true, 9L, false))

      cases.foreach { case (condition, function, passing, passes, failing, fails) =>
        withClue(condition) {
          val compiled = compile(condition)
          leaf(compiled.pushdown.value).function().getClass.getSimpleName shouldBe function
          compiled.residual.test(Vector[Any](passing)) shouldBe Right(passes)
          compiled.residual.test(Vector[Any](failing)) shouldBe Right(fails)
          compiled.residual.test(Vector[Any](null)) shouldBe Right(false)
        }
      }
    }

    "implement IS NULL and IS NOT NULL over nullable rows" in {
      val isNull = compile("deleted is null")
      leaf(isNull.pushdown.value).function().getClass.getSimpleName shouldBe "IsNull"
      isNull.residual.test(Vector[Any](null)) shouldBe Right(true)
      isNull.residual.test(Vector[Any](true)) shouldBe Right(false)

      val isNotNull = compile("deleted is not null")
      leaf(isNotNull.pushdown.value).function().getClass.getSimpleName shouldBe "IsNotNull"
      isNotNull.residual.test(Vector[Any](null)) shouldBe Right(false)
      isNotNull.residual.test(Vector[Any](false)) shouldBe Right(true)
    }

    "preserve SQL three-valued semantics through AND OR and NOT" in {
      val and = compile("id = 10 and deleted = true")
      compound(and.pushdown.value).function().getClass.getSimpleName shouldBe "And"
      and.residual.test(Vector[Any](10L, true)) shouldBe Right(true)
      and.residual.test(Vector[Any](10L, null)) shouldBe Right(false)
      and.residual.test(Vector[Any](9L, null)) shouldBe Right(false)

      val or = compile("id = 10 or deleted = true")
      compound(or.pushdown.value).function().getClass.getSimpleName shouldBe "Or"
      or.residual.test(Vector[Any](10L, null)) shouldBe Right(true)
      or.residual.test(Vector[Any](9L, null)) shouldBe Right(false)
      or.residual.test(Vector[Any](9L, true)) shouldBe Right(true)

      val not = compile("not (id = 10)")
      leaf(not.pushdown.value).function().getClass.getSimpleName shouldBe "NotEqual"
      not.residual.test(Vector[Any](9L)) shouldBe Right(true)
      not.residual.test(Vector[Any](10L)) shouldBe Right(false)
      not.residual.test(Vector[Any](null)) shouldBe Right(false)
    }

    "evaluate IN and NOT IN null truth tables from Calcite's expanded OR form" in {
      val in = compile("id in (1, 2, null)")
      in.pushdown shouldBe None
      in.residual.test(Vector[Any](1L)) shouldBe Right(true)
      in.residual.test(Vector[Any](3L)) shouldBe Right(false)
      in.residual.test(Vector[Any](null)) shouldBe Right(false)

      val notInWithNull = compile("id not in (1, 2, null)")
      notInWithNull.pushdown shouldBe None
      notInWithNull.residual.test(Vector[Any](1L)) shouldBe Right(false)
      notInWithNull.residual.test(Vector[Any](3L)) shouldBe Right(false)
      notInWithNull.residual.test(Vector[Any](null)) shouldBe Right(false)

      val notIn = compile("id not in (1, 2)")
      notIn.pushdown should not be empty
      notIn.residual.test(Vector[Any](1L)) shouldBe Right(false)
      notIn.residual.test(Vector[Any](3L)) shouldBe Right(true)
      notIn.residual.test(Vector[Any](null)) shouldBe Right(false)
    }

    "compile Calcite SEARCH Sarg point sets instead of requiring a hand-expanded IN tree" in {
      val bigint = typeFactory.createSqlType(SqlTypeName.BIGINT)
      val search = rexBuilder.makeIn(
        rexBuilder.makeInputRef(bigint, 0),
        Vector(1L, 2L, 3L).map(value => rexBuilder.makeBigintLiteral(BigDecimal.valueOf(value))).asJava)
      search.getKind shouldBe SqlKind.SEARCH

      val compiled = success(compiler.compile(search, rowType, Vector(0)))
      compiled.pushdown should not be empty
      compiled.residual.test(Vector[Any](2L)) shouldBe Right(true)
      compiled.residual.test(Vector[Any](4L)) shouldBe Right(false)
      compiled.residual.test(Vector[Any](null)) shouldBe Right(false)
    }

    "compile Calcite's large literal IN RexSubQuery backed by LogicalValues" in {
      val values = (1 to 25).mkString(", ")
      val plan = planned(s"id in ($values)")
      plan.filter.value shouldBe a[RexSubQuery]
      plan.filter.value.getKind shouldBe SqlKind.IN
      plan.filter.value.asInstanceOf[RexSubQuery].rel shouldBe a[LogicalValues]

      val compiled = success(compiler.compile(plan.filter.value, rowType, plan.requiredSourceFields))
      leaf(compiled.pushdown.value).function().getClass.getSimpleName shouldBe "In"
      compiled.residual.test(Vector[Any](25L)) shouldBe Right(true)
      compiled.residual.test(Vector[Any](26L)) shouldBe Right(false)
      compiled.residual.test(Vector[Any](null)) shouldBe Right(false)
    }

    "push only exact safe AND parts and suppress unsafe OR or NOT pushdown" in {
      val encoded = Base64.getEncoder.encodeToString(Array[Byte](1, 2))

      val and = compile("id = 10 and payload = X'0102'")
      val pushedAnd = leaf(and.pushdown.value)
      pushedAnd.fieldName() shouldBe "id"
      and.residual.test(Vector[Any](10L, encoded)) shouldBe Right(true)
      and.residual.test(Vector[Any](10L, Base64.getEncoder.encodeToString(Array[Byte](1, 3)))) shouldBe Right(false)

      val or = compile("id = 10 or payload = X'0102'")
      or.pushdown shouldBe None
      or.residual.test(Vector[Any](9L, encoded)) shouldBe Right(true)
      or.residual.test(Vector[Any](10L, null)) shouldBe Right(true)

      val not = compile("not (payload = X'0102')")
      not.pushdown shouldBe None
      not.residual.test(Vector[Any](Base64.getEncoder.encodeToString(Array[Byte](1, 3)))) shouldBe Right(true)
      not.residual.test(Vector[Any](null)) shouldBe Right(false)
    }

    "preserve decimal date time timestamp string boolean and binary typed literals" in {
      val decimal = compileNode(
        comparison(3, rexBuilder.makeExactLiteral(new BigDecimal("12.30"), calciteType(rowType.getTypeAt(3)))),
        Vector(3))
      leaf(decimal.pushdown.value).literals().get(0) shouldBe a[Decimal]
      decimal.residual.test(Vector[Any](new BigDecimal("12.30"))) shouldBe Right(true)
      decimal.residual.test(Vector[Any](new BigDecimal("12.31"))) shouldBe Right(false)

      val date = compile("event_date = date '2026-08-30'")
      leaf(date.pushdown.value).literals().get(0) shouldBe Int.box(20695)
      date.residual.test(Vector[Any]("2026-08-30")) shouldBe Right(true)
      date.residual.test(Vector[Any]("2026-08-31")) shouldBe Right(false)

      val time = compile("event_time = time '12:34:56.123'")
      leaf(time.pushdown.value).literals().get(0) shouldBe Int.box(45296123)
      time.residual.test(Vector[Any]("12:34:56.123")) shouldBe Right(true)
      time.residual.test(Vector[Any]("12:34:56.124")) shouldBe Right(false)

      val timestamp = compile("event_ts = timestamp '2026-08-30 12:34:56.123'")
      leaf(timestamp.pushdown.value).literals().get(0) shouldBe a[Timestamp]
      timestamp.residual.test(Vector[Any]("2026-08-30T12:34:56.123")) shouldBe Right(true)
      timestamp.residual.test(Vector[Any]("2026-08-30T12:34:56.124")) shouldBe Right(false)

      val string = compile("name = 'résumé'")
      string.residual.test(Vector[Any]("résumé")) shouldBe Right(true)
      string.residual.test(Vector[Any]("resume")) shouldBe Right(false)

      val bool = compile("deleted = true")
      bool.residual.test(Vector[Any](true)) shouldBe Right(true)
      bool.residual.test(Vector[Any](false)) shouldBe Right(false)

      val binary = compile("payload = X'00FF'")
      binary.pushdown shouldBe None
      binary.residual.test(Vector[Any](Base64.getEncoder.encodeToString(Array[Byte](0, -1)))) shouldBe Right(true)
      binary.residual.test(Vector[Any](Base64.getEncoder.encodeToString(Array[Byte](0, 1)))) shouldBe Right(false)
    }

    "preserve local-zoned timestamp semantics without stringifying comparisons" in {
      val localType = DataTypes.ROW(DataTypes.FIELD(0, "observed_at", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9)))
      val literal = rexBuilder.makeTimestampWithLocalTimeZoneLiteral(
        new TimestampString("2026-08-30 12:34:56.123456789"),
        9)
      val expression = rexBuilder.makeCall(
        SqlStdOperatorTable.EQUALS,
        rexBuilder.makeInputRef(calciteType(localType.getTypeAt(0)), 0),
        literal)

      val compiled = success(compiler.compile(expression, localType, Vector(0)))
      leaf(compiled.pushdown.value).literals().get(0) shouldBe a[Timestamp]
      compiled.residual.test(Vector[Any]("2026-08-30T12:34:56.123456789Z")) shouldBe Right(true)
      compiled.residual.test(Vector[Any]("2026-08-30T12:34:56.123456788Z")) shouldBe Right(false)
    }

    "map source indexes into an arbitrary required-row layout while keeping pushdown source indexes" in {
      val plan = planned("event_ts >= timestamp '2026-08-30 12:34:56.123' and id = 10")
      val compiled = success(compiler.compile(plan.filter.value, rowType, Vector(6, 0)))
      val pushedLeaves = leaves(compiled.pushdown.value)
      pushedLeaves.map(_.index()).toSet shouldBe Set(0, 6)

      compiled.residual.test(Vector[Any]("2026-08-30T12:34:56.123", 10L)) shouldBe Right(true)
      compiled.residual.test(Vector[Any]("2026-08-30T12:34:56.122", 10L)) shouldBe Right(false)
      compiled.residual.test(Vector[Any]("2026-08-30T12:34:56.124", 9L)) shouldBe Right(false)
    }

    "reject missing duplicate and out-of-range required source index contracts explicitly" in {
      val filter = planned("id = 10").filter.value
      Vector(
        Vector.empty[Int] -> "missing",
        Vector(0, 0) -> "duplicate",
        Vector(0, 99) -> "out of range").foreach { case (required, clue) =>
        withClue(clue) {
          compiler.compile(filter, rowType, required).left.value.code shouldBe "INTERNAL_EXECUTION_ERROR"
        }
      }
    }

    "accept only demonstrably lossless normalized casts and avoid overflowing pushdown literals" in {
      val inRangePlan = planned("tiny = 2")
      inRangePlan.filter.value.toString should include("CAST")
      val inRange = success(compiler.compile(inRangePlan.filter.value, rowType, filterSourceIndexes(inRangePlan.filter.value)))
      leaf(inRange.pushdown.value).literals().get(0) shouldBe Byte.box(2.toByte)
      inRange.residual.test(Vector[Any](2.toByte)) shouldBe Right(true)
      inRange.residual.test(Vector[Any](3.toByte)) shouldBe Right(false)

      val outOfRangePlan = planned("tiny = 200")
      val outOfRange = success(compiler.compile(
        outOfRangePlan.filter.value,
        rowType,
        filterSourceIndexes(outOfRangePlan.filter.value)))
      outOfRange.pushdown shouldBe None
      outOfRange.residual.test(Vector[Any](127.toByte)) shouldBe Right(false)
      outOfRange.residual.test(Vector[Any](null)) shouldBe Right(false)

      rejected("cast(id as varchar) = '10'").code shouldBe "UNSUPPORTED_SQL"
    }

    "reject functions arithmetic column comparisons dynamic IN and unsupported nested expressions with stable codes" in {
      Vector(
        "upper(name) = 'X'",
        "id + 1 > 10",
        "id = cast(name as bigint)",
        "id in (?)",
        "id = tiny").foreach { condition =>
        withClue(condition) {
          rejected(condition).code shouldBe "UNSUPPORTED_SQL"
        }
      }

      rejected("tags = array[1]").code shouldBe "UNSUPPORTED_TYPE"

      val unsupportedType = DataTypes.ROW(DataTypes.FIELD(0, "variant_value", DataTypes.VARIANT()))
      val anyRef = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.ANY), 0)
      val isNull = rexBuilder.makeCall(SqlStdOperatorTable.IS_NULL, anyRef)
      compiler.compile(isNull, unsupportedType, Vector(0)).left.value.code shouldBe "UNSUPPORTED_TYPE"
    }

    "evaluate ordered three-valued AND OR and NOT truth tables" in {
      val values = Vector("TRUE" -> 1L, "FALSE" -> 2L, "UNKNOWN" -> null)
      val and = compile("id = 1 and other_id = 1")
      val or = compile("id = 1 or other_id = 1")

      values.foreach { case (leftName, left) =>
        values.foreach { case (rightName, right) =>
          val andExpected = leftName == "TRUE" && rightName == "TRUE"
          val orExpected = leftName == "TRUE" || rightName == "TRUE"
          withClue(s"$leftName AND $rightName") {
            and.residual.test(Vector[Any](left, right)) shouldBe Right(andExpected)
          }
          withClue(s"$leftName OR $rightName") {
            or.residual.test(Vector[Any](left, right)) shouldBe Right(orExpected)
          }
        }
      }

      val not = compile("not (id = 1)")
      not.residual.test(Vector[Any](1L)) shouldBe Right(false)
      not.residual.test(Vector[Any](2L)) shouldBe Right(true)
      not.residual.test(Vector[Any](null)) shouldBe Right(false)
    }

    "retain compound UNKNOWN until an outer NOT applies" in {
      val bigint = typeFactory.createSqlType(SqlTypeName.BIGINT)
      val one = rexBuilder.makeBigintLiteral(BigDecimal.ONE)
      val left = rexBuilder.makeCall(
        SqlStdOperatorTable.EQUALS,
        rexBuilder.makeInputRef(bigint, 0),
        one)
      val right = rexBuilder.makeCall(
        SqlStdOperatorTable.EQUALS,
        rexBuilder.makeInputRef(bigint, 10),
        one)
      val notAnd = rexBuilder.makeCall(
        SqlStdOperatorTable.NOT,
        rexBuilder.makeCall(SqlStdOperatorTable.AND, left, right))
      val notOr = rexBuilder.makeCall(
        SqlStdOperatorTable.NOT,
        rexBuilder.makeCall(SqlStdOperatorTable.OR, left, right))
      val compiledNotAnd = success(compiler.compile(notAnd, rowType, Vector(0, 10)))
      val compiledNotOr = success(compiler.compile(notOr, rowType, Vector(0, 10)))

      compiledNotAnd.residual.test(Vector[Any](null, 1L)) shouldBe Right(false) // NOT(UNKNOWN AND TRUE)
      compiledNotAnd.residual.test(Vector[Any](2L, null)) shouldBe Right(true) // NOT(FALSE AND UNKNOWN)
      compiledNotAnd.residual.test(Vector[Any](1L, 1L)) shouldBe Right(false) // NOT(TRUE AND TRUE)
      compiledNotOr.residual.test(Vector[Any](2L, null)) shouldBe Right(false) // NOT(FALSE OR UNKNOWN)
      compiledNotOr.residual.test(Vector[Any](1L, null)) shouldBe Right(false) // NOT(TRUE OR UNKNOWN)
      compiledNotOr.residual.test(Vector[Any](2L, 2L)) shouldBe Right(true) // NOT(FALSE OR FALSE)
    }

    "compile direct RexCall IN and ordinary complemented and null-policy SEARCH Sargs" in {
      val bigint = typeFactory.createSqlType(SqlTypeName.BIGINT)
      val ref = rexBuilder.makeInputRef(bigint, 0)
      val literals = Vector(1L, 2L).map(value => rexBuilder.makeBigintLiteral(BigDecimal.valueOf(value)))
      val directIn = rexBuilder.makeCall(SqlStdOperatorTable.IN, (ref +: literals).asJava)
      directIn.getKind shouldBe SqlKind.IN
      val direct = success(compiler.compile(directIn, rowType, Vector(0)))
      direct.residual.test(Vector[Any](2L)) shouldBe Right(true)
      direct.residual.test(Vector[Any](3L)) shouldBe Right(false)

      val points = ImmutableRangeSet.of[BigDecimal](Range.singleton(BigDecimal.ONE))
      Vector(
        RexUnknownAs.UNKNOWN -> Right(false),
        RexUnknownAs.FALSE -> Right(false),
        RexUnknownAs.TRUE -> Right(true)).foreach { case (nullAs, expectedNull) =>
        val expression = search(ref, bigint, Sarg.of[BigDecimal](nullAs, points))
        val compiled = success(compiler.compile(expression, rowType, Vector(0)))
        compiled.residual.test(Vector[Any](1L)) shouldBe Right(true)
        compiled.residual.test(Vector[Any](2L)) shouldBe Right(false)
        compiled.residual.test(Vector[Any](null)) shouldBe expectedNull
        if (nullAs == RexUnknownAs.TRUE) compiled.pushdown shouldBe None
        else compiled.pushdown should not be empty
      }

      val complementedSarg = Sarg.of[BigDecimal](RexUnknownAs.UNKNOWN, points).negate()
        .asInstanceOf[Sarg[BigDecimal]]
      val complemented = search(ref, bigint, complementedSarg)
      val notIn = success(compiler.compile(complemented, rowType, Vector(0)))
      leaves(notIn.pushdown.value).map(_.function().getClass.getSimpleName).toSet shouldBe Set("NotEqual")
      notIn.residual.test(Vector[Any](1L)) shouldBe Right(false)
      notIn.residual.test(Vector[Any](2L)) shouldBe Right(true)
      notIn.residual.test(Vector[Any](null)) shouldBe Right(false)
    }

    "preserve direct RexCall IN and NOT IN null-member truth tables" in {
      val bigint = typeFactory.createSqlType(SqlTypeName.BIGINT)
      val ref = rexBuilder.makeInputRef(bigint, 0)
      val one = rexBuilder.makeBigintLiteral(BigDecimal.ONE)
      val nullLiteral = rexBuilder.makeNullLiteral(bigint)
      val inWithNull = rexBuilder.makeCall(
        SqlStdOperatorTable.IN,
        Vector[RexNode](ref, one, nullLiteral).asJava)
      inWithNull.getKind shouldBe SqlKind.IN

      val compiledIn = success(compiler.compile(inWithNull, rowType, Vector(0)))
      compiledIn.pushdown shouldBe None
      compiledIn.residual.test(Vector[Any](null)) shouldBe Right(false)
      compiledIn.residual.test(Vector[Any](1L)) shouldBe Right(true)
      compiledIn.residual.test(Vector[Any](2L)) shouldBe Right(false)

      val compiledNotIn = success(compiler.compile(
        rexBuilder.makeCall(SqlStdOperatorTable.NOT, inWithNull),
        rowType,
        Vector(0)))
      compiledNotIn.pushdown shouldBe None
      compiledNotIn.residual.test(Vector[Any](null)) shouldBe Right(false)
      compiledNotIn.residual.test(Vector[Any](1L)) shouldBe Right(false)
      compiledNotIn.residual.test(Vector[Any](2L)) shouldBe Right(false)

      val inWithoutNull = rexBuilder.makeCall(
        SqlStdOperatorTable.IN,
        Vector[RexNode](ref, one).asJava)
      val decisiveNotIn = success(compiler.compile(
        rexBuilder.makeCall(SqlStdOperatorTable.NOT, inWithoutNull),
        rowType,
        Vector(0)))
      decisiveNotIn.residual.test(Vector[Any](2L)) shouldBe Right(true)
    }

    "prove column casts lossless per type using real planner Rex trees" in {
      Vector(
        "cast(tiny as integer) = 2",
        "cast(small as bigint) = 2",
        "cast(integer_value as bigint) = 2",
        "cast(real_value as double) = cast(1.5 as double)",
        "cast(amount as decimal(12, 3)) = cast(1 as decimal(12, 3))",
        "cast(varchar5 as varchar(10)) = 'abc'",
        "cast(varbinary5 as varbinary(10)) = X'01'",
        "cast(fixed_char as char(5)) = cast('abc  ' as char(5))",
        "cast(fixed_binary as binary(5)) = cast(X'010203' as binary(5))",
        "cast(event_time as time(9)) = time '12:34:56.123'",
        "cast(event_ts as timestamp(9)) = timestamp '2026-08-30 12:34:56.123'",
        "cast(observed_at as timestamp(9) with local time zone) = timestamp '2026-08-30 12:34:56.123'").foreach {
        condition => withClue(condition) { compile(condition) }
      }

      Vector(
        "cast(fixed_char as char(2)) = 'ab'",
        "cast(fixed_binary as binary(2)) = X'0102'",
        "cast(varchar5 as varchar(2)) = 'ab'",
        "cast(varbinary5 as varbinary(2)) = X'0102'",
        "cast(event_time9 as time(3)) = time '12:34:56.123'",
        "cast(event_ts9 as timestamp(3)) = timestamp '2026-08-30 12:34:56.123'",
        "cast(observed_at9 as timestamp(3) with local time zone) = timestamp '2026-08-30 12:34:56.123'",
        "cast(name as char(20)) = cast('x' as char(20))",
        "cast(payload as binary(20)) = cast(X'01' as binary(20))").foreach { condition =>
        withClue(condition) { rejected(condition).code shouldBe "UNSUPPORTED_SQL" }
      }
    }

    "evaluate accepted safe casts and preserve source-indexed typed pushdown values" in {
      val fixedChar = compile("cast(fixed_char as char(5)) = cast('abc  ' as char(5))")
      fixedChar.residual.test(Vector[Any]("abc")) shouldBe Right(true)
      val fixedCharLeaf = leaf(fixedChar.pushdown.value)
      fixedCharLeaf.index() shouldBe 15
      fixedCharLeaf.literals().get(0) shouldBe BinaryString.fromString("abc")

      val fixedBinary = compile("cast(fixed_binary as binary(5)) = cast(X'010203' as binary(5))")
      fixedBinary.residual.test(Vector[Any](
        Base64.getEncoder.encodeToString(Array[Byte](1, 2, 3)))) shouldBe Right(true)
      fixedBinary.pushdown shouldBe None

      val decimal = compile("cast(amount as decimal(12, 3)) = cast(1 as decimal(12, 3))")
      decimal.residual.test(Vector[Any](new BigDecimal("1.00"))) shouldBe Right(true)
      val decimalLeaf = leaf(decimal.pushdown.value)
      decimalLeaf.index() shouldBe 3
      decimalLeaf.literals().get(0) shouldBe a[Decimal]
      decimalLeaf.literals().get(0).asInstanceOf[Decimal].toBigDecimal shouldBe new BigDecimal("1.00")

      val timestamp = compile(
        "cast(event_ts as timestamp(9)) = timestamp '2026-08-30 12:34:56.123'")
      timestamp.residual.test(Vector[Any]("2026-08-30T12:34:56.123")) shouldBe Right(true)
      val timestampLeaf = leaf(timestamp.pushdown.value)
      timestampLeaf.index() shouldBe 6
      timestampLeaf.literals().get(0) shouldBe a[Timestamp]
      timestampLeaf.literals().get(0).asInstanceOf[Timestamp].toLocalDateTime shouldBe
        java.time.LocalDateTime.parse("2026-08-30T12:34:56.123")

      val integral = compile("cast(tiny as integer) = 2")
      integral.residual.test(Vector[Any](Byte.box(2.toByte))) shouldBe Right(true)
      val integralLeaf = leaf(integral.pushdown.value)
      integralLeaf.index() shouldBe 8
      integralLeaf.literals().get(0) shouldBe Byte.box(2.toByte)
    }

    "fold only exact real-planner literal casts for fixed and temporal values under UTC" in {
      val char = compile("fixed_char = 'a'")
      char.residual.test(Vector[Any]("a  ")) shouldBe Right(true)
      char.residual.test(Vector[Any]("a b")) shouldBe Right(false)

      val binary = compile("fixed_binary = X'01'")
      binary.pushdown shouldBe None
      binary.residual.test(Vector[Any](Base64.getEncoder.encodeToString(Array[Byte](1, 0, 0)))) shouldBe Right(true)

      val time3 = compile("event_time = time '12:34:56.123'")
      time3.residual.test(Vector[Any]("12:34:56.123")) shouldBe Right(true)
      val time9 = compile("event_time9 = time '12:34:56.123456789'")
      time9.residual.test(Vector[Any]("12:34:56.123456789")) shouldBe Right(true)
      val ts9 = compile("event_ts9 = timestamp '2026-08-30 12:34:56.123456789'")
      ts9.residual.test(Vector[Any]("2026-08-30T12:34:56.123456789")) shouldBe Right(true)

      val ltz3 = compile("observed_at = timestamp '2026-08-30 12:34:56.123'")
      ltz3.residual.test(Vector[Any]("2026-08-30T12:34:56.123Z")) shouldBe Right(true)
      val ltz9 = compile("observed_at9 = timestamp '2026-08-30 12:34:56.123456789'")
      ltz9.residual.test(Vector[Any]("2026-08-30T12:34:56.123456789Z")) shouldBe Right(true)

      Vector(
        "fixed_char = cast('abcd' as char(3))",
        "fixed_binary = cast(X'01020304' as binary(3))",
        "real_value = cast(0.1 as real)").foreach { condition =>
        withClue(condition) { rejected(condition).code shouldBe "UNSUPPORTED_SQL" }
      }

      val tiny = typeFactory.createSqlType(SqlTypeName.TINYINT)
      val integer = typeFactory.createSqlType(SqlTypeName.INTEGER)
      val overflow = rexBuilder.makeCast(tiny, rexBuilder.makeExactLiteral(new BigDecimal("128"), integer))
      compiler.compile(comparison(8, overflow), rowType, Vector(8)).left.value.code shouldBe "UNSUPPORTED_SQL"

      val timestamp3 = typeFactory.createSqlType(SqlTypeName.TIMESTAMP, 3)
      val narrowingTimestamp = rexBuilder.makeCall(
        timestamp3,
        SqlStdOperatorTable.CAST,
        Vector[RexNode](rexBuilder.makeTimestampLiteral(new TimestampString("2026-08-30 12:34:56.1234"), 4)).asJava)
      compiler.compile(comparison(6, narrowingTimestamp), rowType, Vector(6)).left.value.code shouldBe "UNSUPPORTED_SQL"
    }

    "return stable execution errors for malformed residual inputs and preserve short-circuit order" in {
      executionError(compile("id = 1").residual.test(Vector.empty))
      executionError(compile("id = 1").residual.test(Vector[Any](Int.box(1))))
      executionError(compile("payload = X'01'").residual.test(Vector[Any]("%%%")))
      executionError(compile("event_date = date '2026-08-30'").residual.test(Vector[Any]("not-a-date")))
      executionError(compile("event_time = time '12:34:56.123'").residual.test(Vector[Any]("25:00:00")))
      executionError(compile("event_ts = timestamp '2026-08-30 12:34:56.123'").residual.test(Vector[Any]("bad")))
      executionError(compile("observed_at = timestamp '2026-08-30 12:34:56.123'").residual.test(Vector[Any]("bad")))
      executionError(compile("event_time = time '12:34:56.123'").residual.test(Vector[Any]("12:34:56.1234")))
      executionError(compile("fixed_char = 'a'").residual.test(Vector[Any]("abcd")))
      executionError(compile("fixed_binary = X'01'").residual.test(
        Vector[Any](Base64.getEncoder.encodeToString(Array[Byte](1, 0, 0, 0)))))

      val falseAndBad = compile("id = 1 and payload = X'01'")
      falseAndBad.residual.test(Vector[Any](2L, "%%%")) shouldBe Right(false)
      executionError(falseAndBad.residual.test(Vector[Any](1L, "%%%")))
      val trueOrBad = compile("id = 1 or payload = X'01'")
      trueOrBad.residual.test(Vector[Any](1L, "%%%")) shouldBe Right(true)
      executionError(trueOrBad.residual.test(Vector[Any](2L, "%%%")))
    }

    "decode every numeric width explicitly and reject edge or incompatible Number values" in {
      Vector(
        "tiny = 1" -> Byte.box(1.toByte),
        "small = 1" -> Short.box(1.toShort),
        "integer_value = 1" -> Int.box(1),
        "id = 1" -> Long.box(1L),
        "real_value = cast(1.5 as real)" -> Float.box(1.5f),
        "double_value = cast(1.5 as double)" -> Double.box(1.5d),
        "amount = cast(1 as decimal(10, 2))" -> new BigDecimal("1.00")).foreach { case (condition, value) =>
        withClue(condition) { compile(condition).residual.test(Vector[Any](value)) shouldBe Right(true) }
      }

      executionError(compile("real_value = cast(1.5 as real)").residual.test(Vector[Any](Float.NaN)))
      executionError(compile("real_value = cast(1.5 as real)").residual.test(Vector[Any](Float.PositiveInfinity)))
      executionError(compile("double_value = cast(1.5 as double)").residual.test(Vector[Any](Double.NegativeInfinity)))
      compile("real_value = cast(0 as real)").residual.test(Vector[Any](-0.0f)) shouldBe Right(true)
      compile("double_value = cast(0 as double)").residual.test(Vector[Any](-0.0d)) shouldBe Right(true)
      compile("real_value > cast(0 as real)").residual.test(Vector[Any](Float.MaxValue)) shouldBe Right(true)
      compile("double_value < cast(0 as double)").residual.test(Vector[Any](-Double.MaxValue)) shouldBe Right(true)
      executionError(compile("id = 1").residual.test(Vector[Any](new UnexpectedNumber)))
      executionError(compile("tiny = 1").residual.test(Vector[Any](Long.box(1L))))
    }

    "materialize a fresh deep pushdown predicate for every access" in {
      val compiled = compile("id in (1, 2, 3) and deleted = true")
      val first = compound(compiled.pushdown.value)
      first.children().set(0, new org.apache.paimon.predicate.PredicateBuilder(rowType).equal(0, Long.box(99L)))

      val second = compound(compiled.pushdown.value)
      (second eq first) shouldBe false
      leaves(second).flatMap(_.literals().asScala).toSet should contain allOf (Long.box(1L), Long.box(2L), Long.box(3L))
      compiled.residual.test(Vector[Any](2L, true)) shouldBe Right(true)
    }
  }

  private def compile(condition: String): CompiledPredicate = {
    val plan = planned(condition)
    success(compiler.compile(plan.filter.value, rowType, filterSourceIndexes(plan.filter.value)))
  }

  private def compileNode(node: RexNode, required: Vector[Int]): CompiledPredicate =
    success(compiler.compile(node, rowType, required))

  private def rejected(condition: String): EngineError = {
    val plan = planned(condition)
    compiler.compile(plan.filter.value, rowType, plan.requiredSourceFields).left.value
  }

  private def planned(condition: String): PhysicalQuery = {
    val request = QueryRequest(
      protocolVersion = "1",
      queryId = UUID.fromString("00000000-0000-0000-0000-000000000005"),
      attempt = 1,
      tenantId = "tenant-a",
      catalog = tableRef.catalog,
      database = tableRef.database,
      sql = s"select id from ${tableRef.table} where $condition",
      snapshot = None,
      limits = QueryLimits(maxRows = 1000, timeoutMillis = 30000L, maxSplits = 256, parallelism = 4))
    planner.plan(request).fold(error => fail(error.toString), identity)
  }

  private def comparison(sourceIndex: Int, literal: RexNode): RexNode =
    rexBuilder.makeCall(
      SqlStdOperatorTable.EQUALS,
      rexBuilder.makeInputRef(calciteType(rowType.getTypeAt(sourceIndex)), sourceIndex),
      literal)

  private def search(ref: RexNode, valueType: org.apache.calcite.rel.`type`.RelDataType, sarg: Sarg[BigDecimal]): RexNode =
    rexBuilder.makeCall(
      SqlStdOperatorTable.SEARCH,
      ref,
      rexBuilder.makeSearchArgumentLiteral(sarg, valueType))

  private def executionError(result: Either[EngineError, Boolean]): Unit =
    result.left.value.code shouldBe "INTERNAL_EXECUTION_ERROR"

  private def calciteType(dataType: DataType) =
    PaimonCalciteType.toCalcite(dataType, typeFactory).fold(error => fail(error.toString), identity)

  private def success(result: Either[EngineError, CompiledPredicate]): CompiledPredicate =
    result.fold(error => fail(error.toString), identity)

  private def filterSourceIndexes(node: RexNode): Vector[Int] = {
    val indexes = Vector.newBuilder[Int]
    node.accept(new RexVisitorImpl[java.lang.Void](true) {
      override def visitInputRef(inputRef: RexInputRef): java.lang.Void = {
        indexes += inputRef.getIndex
        null
      }
    })
    indexes.result().distinct.sorted
  }

  private def leaf(predicate: Predicate): LeafPredicate = predicate match {
    case value: LeafPredicate => value
    case other                => fail(s"expected leaf predicate, got $other")
  }

  private def compound(predicate: Predicate): CompoundPredicate = predicate match {
    case value: CompoundPredicate => value
    case other                    => fail(s"expected compound predicate, got $other")
  }

  private def leaves(predicate: Predicate): Vector[LeafPredicate] = predicate match {
    case value: LeafPredicate     => Vector(value)
    case value: CompoundPredicate => value.children().asScala.toVector.flatMap(leaves)
  }

  private final class UnexpectedNumber extends Number {
    override def intValue(): Int = 1
    override def longValue(): Long = 1L
    override def floatValue(): Float = 1.0f
    override def doubleValue(): Double = 1.0d
  }
}
