package com.company.paimon.queryserver.paimon

import org.apache.paimon.data.{BinaryString, Decimal, GenericArray, GenericMap, GenericRow, InternalArray, InternalMap, Timestamp}
import org.apache.paimon.types.{DataTypes, RowType}
import org.scalatest.EitherValues
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.math.BigDecimal
import java.time.{Instant, LocalDate, LocalDateTime, LocalTime, ZoneOffset}
import java.util.{Base64, LinkedHashMap}
import scala.collection.immutable.VectorMap

class InternalRowConverterSpec extends AnyWordSpec with Matchers with EitherValues {
  "InternalRowConverter" should {
    "convert booleans and every numeric primitive without widening boxed values" in {
      val rowType = DataTypes.ROW(
        DataTypes.FIELD(0, "bool", DataTypes.BOOLEAN()),
        DataTypes.FIELD(1, "tiny", DataTypes.TINYINT()),
        DataTypes.FIELD(2, "small", DataTypes.SMALLINT()),
        DataTypes.FIELD(3, "integer", DataTypes.INT()),
        DataTypes.FIELD(4, "big", DataTypes.BIGINT()),
        DataTypes.FIELD(5, "float", DataTypes.FLOAT()),
        DataTypes.FIELD(6, "double", DataTypes.DOUBLE()))
      val row = GenericRow.of(
        Boolean.box(true),
        Byte.box(1.toByte),
        Short.box(2.toShort),
        Int.box(3),
        Long.box(4L),
        Float.box(5.5f),
        Double.box(6.25d))

      val converted = InternalRowConverter.convert(row, rowType).value
      converted shouldBe Vector[Any](true, 1.toByte, 2.toShort, 3, 4L, 5.5f, 6.25d)
      converted.map(value => if (value == null) null else value.getClass) shouldBe Vector(
        classOf[java.lang.Boolean],
        classOf[java.lang.Byte],
        classOf[java.lang.Short],
        classOf[java.lang.Integer],
        classOf[java.lang.Long],
        classOf[java.lang.Float],
        classOf[java.lang.Double])
    }

    "convert decimal character binary and null values to exact JSON-safe immutable values" in {
      val decimal = new BigDecimal("12345678.90")
      val binary = Array[Byte](0, 1, -1)
      val rowType = DataTypes.ROW(
        DataTypes.FIELD(0, "decimal", DataTypes.DECIMAL(10, 2)),
        DataTypes.FIELD(1, "char", DataTypes.CHAR(3)),
        DataTypes.FIELD(2, "varchar", DataTypes.VARCHAR(20)),
        DataTypes.FIELD(3, "binary", DataTypes.BINARY(3)),
        DataTypes.FIELD(4, "varbinary", DataTypes.VARBINARY(20)),
        DataTypes.FIELD(5, "nullable", DataTypes.STRING()))
      val row = GenericRow.of(
        Decimal.fromBigDecimal(decimal, 10, 2),
        BinaryString.fromString("abc"),
        BinaryString.fromString("résumé"),
        binary,
        binary.clone(),
        null)

      InternalRowConverter.convert(row, rowType).value shouldBe Vector[Any](
        decimal,
        "abc",
        "résumé",
        Base64.getEncoder.encodeToString(binary),
        Base64.getEncoder.encodeToString(binary),
        null)
    }

    "render date time timestamp and local-zoned timestamp with exact ISO-8601 semantics" in {
      val date = LocalDate.parse("2026-08-30")
      val time = LocalTime.parse("12:34:56.123")
      val timestamp = LocalDateTime.parse("2026-08-30T12:34:56.123456789")
      val instant = timestamp.toInstant(ZoneOffset.ofHours(8))
      val instantValue = Timestamp.fromEpochMillis(instant.toEpochMilli, instant.getNano % 1000000)
      val rowType = DataTypes.ROW(
        DataTypes.FIELD(0, "date", DataTypes.DATE()),
        DataTypes.FIELD(1, "time", DataTypes.TIME(3)),
        DataTypes.FIELD(2, "timestamp", DataTypes.TIMESTAMP(9)),
        DataTypes.FIELD(3, "local_zoned", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9)))
      val row = GenericRow.of(
        Int.box(date.toEpochDay.toInt),
        Int.box((time.toNanoOfDay / 1000000L).toInt),
        Timestamp.fromLocalDateTime(timestamp),
        instantValue)

      InternalRowConverter.convert(row, rowType).value shouldBe Vector[Any](
        "2026-08-30",
        "12:34:56.123",
        "2026-08-30T12:34:56.123456789",
        "2026-08-30T04:34:56.123456789Z")
    }

    "convert arrays and rows recursively into immutable ordered vectors" in {
      val nestedType = DataTypes.ROW(
        DataTypes.FIELD(10, "label", DataTypes.STRING()),
        DataTypes.FIELD(11, "values", DataTypes.ARRAY(DataTypes.INT())))
      val rowType = DataTypes.ROW(
        DataTypes.FIELD(0, "items", DataTypes.ARRAY(nestedType)),
        DataTypes.FIELD(1, "record", nestedType))
      val nested = GenericRow.of(
        BinaryString.fromString("first"),
        new GenericArray(Array(1, 2)))
      val row = GenericRow.of(
        new GenericArray(Array[Object](nested, null)),
        GenericRow.of(BinaryString.fromString("second"), new GenericArray(Array(3, 4))))

      InternalRowConverter.convert(row, rowType).value shouldBe Vector[Any](
        Vector(Vector("first", Vector(1, 2)), null),
        Vector("second", Vector(3, 4)))
    }

    "render VARCHAR and CHAR keyed maps in deterministic key order independent of insertion order" in {
      val mapType = DataTypes.MAP(DataTypes.STRING(), DataTypes.INT())
      val rowType = DataTypes.ROW(DataTypes.FIELD(0, "attributes", mapType))
      val first = linkedMap(
        BinaryString.fromString("z") -> Int.box(1),
        BinaryString.fromString("a") -> Int.box(2))
      val second = linkedMap(
        BinaryString.fromString("a") -> Int.box(2),
        BinaryString.fromString("z") -> Int.box(1))

      val left = InternalRowConverter.convert(GenericRow.of(new GenericMap(first)), rowType).value.head
      val right = InternalRowConverter.convert(GenericRow.of(new GenericMap(second)), rowType).value.head
      left shouldBe VectorMap("a" -> 2, "z" -> 1)
      right shouldBe left
      left.asInstanceOf[scala.collection.immutable.Map[String, Any]].keys.toVector shouldBe Vector("a", "z")

      val charType = DataTypes.ROW(DataTypes.FIELD(
        0,
        "char_map",
        DataTypes.MAP(DataTypes.CHAR(2), DataTypes.STRING())))
      val charMap = linkedMap(BinaryString.fromString("aa") -> BinaryString.fromString("value"))
      InternalRowConverter.convert(GenericRow.of(new GenericMap(charMap)), charType).value.head shouldBe
        VectorMap("aa" -> "value")
    }

    "reject unsupported map keys and unsupported logical roots" in {
      val numericMap = DataTypes.ROW(DataTypes.FIELD(
        0,
        "bad_map",
        DataTypes.MAP(DataTypes.INT(), DataTypes.STRING())))
      val map = linkedMap(Int.box(1) -> BinaryString.fromString("value"))
      InternalRowConverter.convert(GenericRow.of(new GenericMap(map)), numericMap).left.value.code shouldBe
        "UNSUPPORTED_TYPE"

      val variant = DataTypes.ROW(DataTypes.FIELD(0, "variant", DataTypes.VARIANT()))
      InternalRowConverter.convert(GenericRow.of("not-a-variant"), variant).left.value.code shouldBe
        "UNSUPPORTED_TYPE"
      InternalRowConverter.convert(GenericRow.of(null), variant).left.value.code shouldBe
        "UNSUPPORTED_TYPE"
      InternalRowConverter.convert(GenericRow.of(null), numericMap).left.value.code shouldBe
        "UNSUPPORTED_TYPE"
    }

    "reject malformed row array and map internals without throwing" in {
      val wrongWidth = InternalRowConverter.convert(
        GenericRow.of(Int.box(1)),
        DataTypes.ROW(
          DataTypes.FIELD(0, "one", DataTypes.INT()),
          DataTypes.FIELD(1, "two", DataTypes.INT())))
      wrongWidth.left.value.code shouldBe "INTERNAL_EXECUTION_ERROR"

      val badArray = GenericRow.of(new GenericArray(Array[Object](Int.box(1), "wrong")))
      val arrayType = DataTypes.ROW(DataTypes.FIELD(0, "values", DataTypes.ARRAY(DataTypes.INT())))
      InternalRowConverter.convert(badArray, arrayType).left.value.code shouldBe "INTERNAL_EXECUTION_ERROR"

      val malformedMap = new InternalMap {
        override def size(): Int = 2
        override def keyArray(): InternalArray = new GenericArray(Array[Object](BinaryString.fromString("a")))
        override def valueArray(): InternalArray = new GenericArray(Array(1, 2))
      }
      val mapType = DataTypes.ROW(DataTypes.FIELD(
        0,
        "values",
        DataTypes.MAP(DataTypes.STRING(), DataTypes.INT())))
      InternalRowConverter.convert(GenericRow.of(malformedMap), mapType).left.value.code shouldBe
        "INTERNAL_EXECUTION_ERROR"
    }

    "reject null map keys and duplicate rendered keys" in {
      val mapType = DataTypes.ROW(DataTypes.FIELD(
        0,
        "values",
        DataTypes.MAP(DataTypes.STRING(), DataTypes.INT())))
      val nullKey = internalMap(
        Array[Object](null),
        Array[Object](Int.box(1)))
      InternalRowConverter.convert(GenericRow.of(nullKey), mapType).left.value.code shouldBe
        "INTERNAL_EXECUTION_ERROR"

      val duplicate = internalMap(
        Array[Object](BinaryString.fromString("same"), BinaryString.fromString("same")),
        Array[Object](Int.box(1), Int.box(2)))
      InternalRowConverter.convert(GenericRow.of(duplicate), mapType).left.value.code shouldBe
        "INTERNAL_EXECUTION_ERROR"
    }

    "return stable errors rather than throwing for null inputs and incompatible getters" in {
      InternalRowConverter.convert(null, RowType.of()).left.value.code shouldBe "INTERNAL_EXECUTION_ERROR"
      InternalRowConverter.convert(GenericRow.of(), null).left.value.code shouldBe "INTERNAL_EXECUTION_ERROR"
      InternalRowConverter.convert(
        GenericRow.of("wrong"),
        DataTypes.ROW(DataTypes.FIELD(0, "integer", DataTypes.INT()))).left.value.code shouldBe
        "INTERNAL_EXECUTION_ERROR"

      val floating = DataTypes.ROW(
        DataTypes.FIELD(0, "float", DataTypes.FLOAT()),
        DataTypes.FIELD(1, "double", DataTypes.DOUBLE()))
      Vector(
        GenericRow.of(Float.box(Float.NaN), Double.box(1.0d)),
        GenericRow.of(Float.box(1.0f), Double.box(Double.PositiveInfinity))).foreach { row =>
        InternalRowConverter.convert(row, floating).left.value.code shouldBe "INTERNAL_EXECUTION_ERROR"
      }
    }
  }

  private def linkedMap(entries: (Object, Object)*): java.util.Map[Object, Object] = {
    val result = new LinkedHashMap[Object, Object]()
    entries.foreach { case (key, value) => result.put(key, value) }
    result
  }

  private def internalMap(keys: Array[Object], values: Array[Object]): InternalMap = new InternalMap {
    override def size(): Int = keys.length
    override def keyArray(): InternalArray = new GenericArray(keys)
    override def valueArray(): InternalArray = new GenericArray(values)
  }
}
