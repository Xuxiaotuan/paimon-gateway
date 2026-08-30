package com.company.paimon.queryserver.sql

import org.apache.calcite.jdbc.JavaTypeFactoryImpl
import org.apache.calcite.rel.`type`.RelDataType
import org.apache.calcite.sql.`type`.SqlTypeName
import org.apache.paimon.types.{DataType, DataTypes}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class PaimonCalciteTypeSpec extends AnyWordSpec with Matchers {
  private val typeFactory = new JavaTypeFactoryImpl(PaimonCalciteType.TypeSystem)

  "PaimonCalciteType" should {
    "map every supported scalar root without changing nullability" in {
      val cases = Vector(
        DataTypes.BOOLEAN() -> SqlTypeName.BOOLEAN,
        DataTypes.TINYINT() -> SqlTypeName.TINYINT,
        DataTypes.SMALLINT() -> SqlTypeName.SMALLINT,
        DataTypes.INT() -> SqlTypeName.INTEGER,
        DataTypes.BIGINT() -> SqlTypeName.BIGINT,
        DataTypes.FLOAT() -> SqlTypeName.REAL,
        DataTypes.DOUBLE() -> SqlTypeName.DOUBLE,
        DataTypes.DATE() -> SqlTypeName.DATE)

      cases.foreach { case (paimonType, calciteRoot) =>
        val nullable = convert(paimonType)
        nullable.getSqlTypeName shouldBe calciteRoot
        nullable.isNullable shouldBe true

        val required = convert(paimonType.notNull())
        required.getSqlTypeName shouldBe calciteRoot
        required.isNullable shouldBe false
      }
    }

    "preserve decimal precision and scale and character or binary lengths" in {
      val decimal = convert(DataTypes.DECIMAL(38, 18).notNull())
      decimal.getSqlTypeName shouldBe SqlTypeName.DECIMAL
      decimal.getPrecision shouldBe 38
      decimal.getScale shouldBe 18
      decimal.isNullable shouldBe false

      Vector(
        (DataTypes.CHAR(7), SqlTypeName.CHAR, 7),
        (DataTypes.VARCHAR(123), SqlTypeName.VARCHAR, 123),
        (DataTypes.STRING(), SqlTypeName.VARCHAR, Int.MaxValue),
        (DataTypes.BINARY(8), SqlTypeName.BINARY, 8),
        (DataTypes.VARBINARY(456), SqlTypeName.VARBINARY, 456),
        (DataTypes.BYTES(), SqlTypeName.VARBINARY, Int.MaxValue)).foreach {
        case (paimonType, calciteRoot, length) =>
          val converted = convert(paimonType)
          converted.getSqlTypeName shouldBe calciteRoot
          converted.getPrecision shouldBe length
          converted.isNullable shouldBe true
      }
    }

    "preserve temporal precision including local-zoned timestamps" in {
      Vector(
        (DataTypes.TIME(3), SqlTypeName.TIME, 3),
        (DataTypes.TIMESTAMP(6), SqlTypeName.TIMESTAMP, 6),
        (DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9), SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 9)).foreach {
        case (paimonType, calciteRoot, precision) =>
          val converted = convert(paimonType)
          converted.getSqlTypeName shouldBe calciteRoot
          converted.getPrecision shouldBe precision
          converted.isNullable shouldBe true
      }
    }

    "preserve nested array map and row shape with field-level nullability" in {
      val nested = DataTypes.ROW(
        DataTypes.FIELD(0, "id", DataTypes.BIGINT().notNull()),
        DataTypes.FIELD(1, "tags", DataTypes.ARRAY(DataTypes.VARCHAR(20).notNull()).notNull()),
        DataTypes.FIELD(
          2,
          "attributes",
          DataTypes.MAP(
            DataTypes.VARCHAR(10).notNull(),
            DataTypes.ROW(
              DataTypes.FIELD(3, "score", DataTypes.DECIMAL(9, 2)),
              DataTypes.FIELD(4, "seen_at", DataTypes.TIMESTAMP(3).notNull())).notNull())))
        .notNull()

      val row = convert(nested)
      row.getSqlTypeName shouldBe SqlTypeName.ROW
      row.isNullable shouldBe false
      row.getFieldNames should contain theSameElementsInOrderAs Seq("id", "tags", "attributes")

      val id = row.getFieldList.get(0).getType
      id.getSqlTypeName shouldBe SqlTypeName.BIGINT
      id.isNullable shouldBe false

      val tags = row.getFieldList.get(1).getType
      tags.getSqlTypeName shouldBe SqlTypeName.ARRAY
      tags.isNullable shouldBe false
      tags.getComponentType.getSqlTypeName shouldBe SqlTypeName.VARCHAR
      tags.getComponentType.getPrecision shouldBe 20
      tags.getComponentType.isNullable shouldBe false

      val attributes = row.getFieldList.get(2).getType
      attributes.getSqlTypeName shouldBe SqlTypeName.MAP
      attributes.isNullable shouldBe true
      attributes.getKeyType.getSqlTypeName shouldBe SqlTypeName.VARCHAR
      attributes.getKeyType.isNullable shouldBe false
      attributes.getValueType.getSqlTypeName shouldBe SqlTypeName.ROW
      attributes.getValueType.isNullable shouldBe false
      attributes.getValueType.getFieldNames should contain theSameElementsInOrderAs Seq("score", "seen_at")
      attributes.getValueType.getFieldList.get(0).getType.isNullable shouldBe true
      attributes.getValueType.getFieldList.get(1).getType.isNullable shouldBe false
    }

    "return UNSUPPORTED_TYPE for unsupported roots instead of coercing to VARCHAR" in {
      Vector(DataTypes.MULTISET(DataTypes.INT()), DataTypes.VARIANT()).foreach { unsupported =>
        val error = PaimonCalciteType.toCalcite(unsupported, typeFactory).left.getOrElse(fail("expected unsupported type"))
        error.code shouldBe "UNSUPPORTED_TYPE"
      }
    }
  }

  private def convert(dataType: DataType): RelDataType =
    PaimonCalciteType.toCalcite(dataType, typeFactory).fold(error => fail(error.toString), converted => converted)
}
