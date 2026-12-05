package com.company.paimon.queryserver.sql

import com.company.paimon.queryserver.plan.TableRef
import com.company.paimon.queryserver.protocol.{EngineError, QueryIdentity, QueryLimits, QueryRequest}
import org.apache.paimon.types.{DataTypes, RowType}
import org.scalatest.OptionValues
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.nio.charset.StandardCharsets
import java.util.UUID

class SqlPlannerSpec extends AnyWordSpec with Matchers with OptionValues {
  private val identity = QueryIdentity(UUID.fromString("00000000-0000-0000-0000-000000000004"), 2)
  private val usersRef = TableRef("paimon", "default", "users")
  private val usersType = DataTypes.ROW(
    DataTypes.FIELD(0, "id", DataTypes.BIGINT().notNull()),
    DataTypes.FIELD(1, "name", DataTypes.VARCHAR(100)),
    DataTypes.FIELD(2, "active", DataTypes.BOOLEAN().notNull()))
  private val aRef = TableRef("paimon", "default", "a")
  private val bRef = TableRef("paimon", "default", "b")
  private val salesUsersRef = TableRef("paimon", "sales", "users")
  private val quotedUsersRef = TableRef("paimon", "default", "Users")
  private val otherCatalogRef = TableRef("other", "sales", "users")
  private val otherDatabaseRef = TableRef("paimon", "other", "users")
  private val simpleType = DataTypes.ROW(DataTypes.FIELD(0, "id", DataTypes.INT()))
  private val planner = plannerFor(
    ResolvedTable(usersRef, usersType),
    ResolvedTable(aRef, simpleType),
    ResolvedTable(bRef, simpleType),
    ResolvedTable(salesUsersRef, usersType),
    ResolvedTable(quotedUsersRef, usersType),
    ResolvedTable(otherCatalogRef, usersType),
    ResolvedTable(otherDatabaseRef, usersType))

  "SqlPlanner" should {
    "lower a single-table projection filter and literal limit" in {
      val result = planner.plan(request("select id, name from users where id >= 10 limit 20", snapshot = Some(77L)))

      val plan = result.fold(error => fail(error.toString), plannedQuery => plannedQuery)
      plan.identity shouldBe identity
      plan.table shouldBe usersRef
      plan.outputFields.map(_.name) shouldBe Vector("id", "name")
      plan.outputFields.map(_.sourceIndex) shouldBe Vector(0, 1)
      plan.outputFields.map(_.logicalType) shouldBe Vector(DataTypes.BIGINT().notNull(), DataTypes.VARCHAR(100))
      plan.filter.value.toString shouldBe ">=($0, 10)"
      plan.requiredSourceFields shouldBe Vector(0, 1)
      plan.limit shouldBe 20
      plan.requestedSnapshot shouldBe Some(77L)
    }

    "preserve projection aliases and include filter-only columns in required source indexes" in {
      val plan = planned("select name as display_name from users where id >= 10 limit 20")

      plan.outputFields.map(field => field.name -> field.sourceIndex) shouldBe Vector("display_name" -> 1)
      plan.outputFields.head.logicalType shouldBe DataTypes.VARCHAR(100)
      plan.requiredSourceFields shouldBe Vector(0, 1)
    }

    "expand SELECT star in source order" in {
      val plan = planned("select * from users limit 10")

      plan.outputFields.map(_.name) shouldBe Vector("id", "name", "active")
      plan.outputFields.map(_.sourceIndex) shouldBe Vector(0, 1, 2)
      plan.requiredSourceFields shouldBe Vector(0, 1, 2)
    }

    "inject the request maximum when LIMIT is absent" in {
      planned("select name from users").limit shouldBe 1000
    }

    "reject explicit LIMIT ALL without mistaking strings comments or quoted identifiers for syntax" in {
      rejected("select id from users limit all").code shouldBe "UNSUPPORTED_SQL"

      val stringPlan = planned("select id from users where name = 'limit all' limit 1")
      stringPlan.limit shouldBe 1
      val commentPlan = planned("select id /* limit all */ from users limit 1")
      commentPlan.limit shouldBe 1
      val aliasPlan = planned("select id as \"limit all\" from users limit 1")
      aliasPlan.outputFields.map(_.name) shouldBe Vector("limit all")
    }

    "return stable codes for every LIMIT boundary and malformed form" in {
      planned("select name from users limit 1000").limit shouldBe 1000
      rejected("select name from users limit 1001").code shouldBe "UNSUPPORTED_SQL"
      rejected("select name from users limit -1").code shouldBe "INVALID_SQL"
      rejected("select name from users limit 1.5").code shouldBe "UNSUPPORTED_SQL"
      rejected("select name from users limit ?").code shouldBe "UNSUPPORTED_SQL"
      rejected("select name from users limit").code shouldBe "INVALID_SQL"
    }

    "accept exactly 65536 ASCII UTF-8 bytes and reject 65537" in {
      val exact = asciiSql(65536)
      val over = asciiSql(65537)
      exact.getBytes(StandardCharsets.UTF_8).length shouldBe 65536
      over.getBytes(StandardCharsets.UTF_8).length shouldBe 65537

      planned(exact).table shouldBe usersRef
      rejected(over).code shouldBe "INVALID_SQL"
    }

    "measure multibyte SQL at under exact and over UTF-8 byte boundaries" in {
      val under = multibyteSql(65535)
      val exact = multibyteSql(65536)
      val over = multibyteSql(65537)
      under.getBytes(StandardCharsets.UTF_8).length shouldBe 65535
      exact.getBytes(StandardCharsets.UTF_8).length shouldBe 65536
      over.getBytes(StandardCharsets.UTF_8).length shouldBe 65537

      planned(under).table shouldBe usersRef
      planned(exact).table shouldBe usersRef
      rejected(over).code shouldBe "INVALID_SQL"
    }

    "resolve one two and three-part table names to the request context" in {
      Vector(
        "select id from users limit 1",
        "select id from sales.users limit 1",
        "select id from paimon.sales.users limit 1",
        "select id from \"users\" limit 1",
        "select id from \"sales\".\"users\" limit 1",
        "select id from \"paimon\".\"sales\".\"users\" limit 1").foreach { sql =>
        withClue(sql) {
          planned(sql, database = "sales").table shouldBe salesUsersRef
        }
      }

      planned("select id from \"default\".\"users\" limit 1").table shouldBe usersRef
      planned("select id from \"paimon\".\"default\".\"users\" limit 1").table shouldBe usersRef
    }

    "canonicalize mixed-case unquoted context components with Locale.ROOT" in {
      val plan = planned(
        "select name as MixedAlias from PaImOn.SaLeS.UsErS limit 1",
        catalog = "PaImOn",
        database = "SaLeS")

      plan.table shouldBe salesUsersRef
      plan.outputFields.map(_.name) shouldBe Vector("MixedAlias")
    }

    "preserve quoted table and output alias spelling exactly" in {
      val plan = planned("select name as \"Display Name\" from \"Users\" limit 1")

      plan.table shouldBe quotedUsersRef
      plan.outputFields.map(_.name) shouldBe Vector("Display Name")
    }

    "reject qualified names outside the canonical request catalog or database" in {
      Vector(
        "select id from other.sales.users limit 1",
        "select id from paimon.other.users limit 1",
        "select id from \"PAIMON\".\"sales\".\"users\" limit 1",
        "select id from \"paimon\".\"Sales\".\"users\" limit 1").foreach { sql =>
        withClue(sql) {
          rejected(sql, database = "sales").code shouldBe "UNSUPPORTED_SQL"
        }
      }
    }

    "return TABLE_NOT_FOUND for an unresolved table" in {
      rejected("select * from missing").code shouldBe "TABLE_NOT_FOUND"
    }

    "return INVALID_SQL for an unresolved column" in {
      rejected("select missing from users").code shouldBe "INVALID_SQL"
    }

    "return UNSUPPORTED_TYPE when a resolved schema contains an unsupported Paimon root" in {
      val variantRef = TableRef("paimon", "default", "variants")
      val variantPlanner = plannerFor(ResolvedTable(
        variantRef,
        DataTypes.ROW(DataTypes.FIELD(0, "payload", DataTypes.VARIANT()))))

      variantPlanner.plan(request("select payload from variants")).left.getOrElse(fail("expected rejection")).code shouldBe "UNSUPPORTED_TYPE"
    }

    "reject multiple statements as INVALID_SQL" in {
      rejected("select * from users; select * from users").code shouldBe "INVALID_SQL"
    }

    "reject every documented unsupported SQL family" in {
      val unsupported = Vector(
        "select * from a join b on a.id = b.id",
        "with x as (select * from users) select * from x",
        "insert into users values (1, 'a', true)",
        "select id from a union all select id from b",
        "select distinct id from users",
        "select * from users where id in (select id from a)",
        "select row_number() over () from users",
        "select 1")

      unsupported.foreach { sql =>
        withClue(sql) {
          rejected(sql).code shouldBe "UNSUPPORTED_SQL"
        }
      }
    }

    "accept ORDER BY with optional LIMIT and reject OFFSET" in {
      planned("select id from users fetch next 5 rows only").limit shouldBe 5

      val ordered = planned("select id, name from users order by id desc limit 5")
      ordered.limit shouldBe 5
      ordered.orderBy.size shouldBe 1
      ordered.orderBy.head.fieldIndex shouldBe 0
      ordered.orderBy.head.ascending shouldBe false

      val orderedUnbounded = planned("select * from users order by id")
      orderedUnbounded.limit shouldBe 1000
      orderedUnbounded.orderBy.size shouldBe 1

      rejected("select id from users offset 1 rows fetch next 5 rows only").code shouldBe "UNSUPPORTED_SQL"
    }

    "accept COUNT(*) and GROUP BY aggregates" in {
      val countAll = planned("select count(*) as total from users")
      countAll.aggregate.isDefined shouldBe true
      countAll.aggregate.get.groupBySourceIndexes shouldBe Vector.empty
      countAll.outputFields.map(_.name) shouldBe Vector("total")

      val grouped = planned("select active, count(*) as cnt, max(id) as max_id from users group by active order by cnt desc limit 10")
      grouped.aggregate.isDefined shouldBe true
      grouped.aggregate.get.groupBySourceIndexes shouldBe Vector(2)
      grouped.aggregate.get.aggregates.size shouldBe 2
      grouped.orderBy.size shouldBe 1
      grouped.limit shouldBe 10
    }

    "reject computed projections that cannot be represented by source indexes" in {
      rejected("select id + 1 as next_id from users").code shouldBe "UNSUPPORTED_SQL"
    }
  }

  private def planned(sql: String, catalog: String = "paimon", database: String = "default") =
    planner.plan(request(sql, catalog = catalog, database = database)).fold(
      error => fail(error.toString),
      plannedQuery => plannedQuery)

  private def rejected(sql: String, catalog: String = "paimon", database: String = "default"): EngineError =
    planner.plan(request(sql, catalog = catalog, database = database)).left.getOrElse(fail(s"expected rejection for: $sql"))

  private def request(
      sql: String,
      snapshot: Option[Long] = None,
      catalog: String = "paimon",
      database: String = "default"): QueryRequest = QueryRequest(
    protocolVersion = "2",
    queryId = identity.queryId,
    attempt = identity.attempt,
    tenantId = "tenant-a",
    catalog = catalog,
    database = database,
    sql = sql,
    snapshot = snapshot,
    limits = QueryLimits(maxRows = 1000, timeoutMillis = 30000L, maxSplits = 256, parallelism = 4))

  private def plannerFor(tables: ResolvedTable*): SqlPlanner = {
    val byRef = tables.map(table => table.ref -> table).toMap
    new SqlPlanner(new TableMetadataProvider {
      override def resolve(ref: TableRef): Either[EngineError, ResolvedTable] =
        byRef.get(ref).toRight(EngineError("TABLE_NOT_FOUND", s"Table not found: ${ref.table}"))
    })
  }

  private def asciiSql(targetBytes: Int): String = {
    val prefix = "select * from users "
    prefix + (" " * (targetBytes - prefix.getBytes(StandardCharsets.UTF_8).length))
  }

  private def multibyteSql(targetBytes: Int): String = {
    val prefix = "select * from users /*"
    val suffix = "*/"
    val fixedBytes = (prefix + suffix).getBytes(StandardCharsets.UTF_8).length
    val remainingBytes = targetBytes - fixedBytes
    val multibyteCharacters = remainingBytes / 3
    val asciiCharacters = remainingBytes % 3
    prefix + ("界" * multibyteCharacters) + ("x" * asciiCharacters) + suffix
  }
}
