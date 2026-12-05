package com.company.paimon.queryserver.sql

import com.company.paimon.queryserver.plan.{AggOp, AggregatePlan, AggregateSpec, OutputField, PhysicalQuery, SortSpec, TableRef}
import com.company.paimon.queryserver.protocol.{EngineError, QueryIdentity, QueryRequest}
import org.apache.calcite.avatica.util.Casing
import org.apache.calcite.rel.{RelFieldCollation, RelNode}
import org.apache.calcite.rel.core.AggregateCall
import org.apache.calcite.rel.logical.{LogicalAggregate, LogicalFilter, LogicalProject, LogicalSort, LogicalTableScan}
import org.apache.calcite.rex.{RexInputRef, RexLiteral, RexNode, RexVisitorImpl}
import org.apache.calcite.sql.{SqlCall, SqlIdentifier, SqlKind, SqlNode, SqlNodeList, SqlNumericLiteral, SqlOrderBy, SqlSelect}
import org.apache.calcite.sql.parser.{SqlParseException, SqlParser}
import org.apache.calcite.tools.{Frameworks, RelConversionException, ValidationException}
import org.apache.paimon.types.{DataType, DataTypes}

import java.nio.charset.StandardCharsets
import java.util.Locale
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

final class SqlPlanner(metadataProvider: TableMetadataProvider, maxSqlBytes: Int = 64 * 1024) {
  import SqlPlannerInternals._

  require(maxSqlBytes > 0, "maxSqlBytes must be positive")

  private val parserConfig = SqlParser.config()
    .withCaseSensitive(false)
    .withQuotedCasing(Casing.UNCHANGED)
    .withUnquotedCasing(Casing.UNCHANGED)

  def plan(request: QueryRequest): Either[EngineError, PhysicalQuery] = {
    if (request.sql.getBytes(StandardCharsets.UTF_8).length > maxSqlBytes) {
      Left(EngineError.invalidSql(s"SQL text exceeds $maxSqlBytes bytes"))
    } else {
      for {
        parsed <- parseExactlyOne(request.sql)
        query <- inspectQuery(parsed, request, request.sql)
        resolved <- metadataProvider.resolve(query.table)
        defaultSchema <- CalciteSchema.install(resolved)
        rel <- validateAndConvert(request.sql, defaultSchema)
        lowered <- lower(rel, resolved, query.limit)
      } yield PhysicalQuery(
        identity = QueryIdentity(request.queryId, request.attempt),
        table = resolved.ref,
        outputFields = lowered.outputFields,
        filter = lowered.filter,
        requiredSourceFields = lowered.requiredSourceFields,
        limit = lowered.limit,
        requestedSnapshot = request.snapshot,
        orderBy = lowered.orderBy,
        aggregate = lowered.aggregate)
    }
  }

  private def parseExactlyOne(sql: String): Either[EngineError, SqlNode] =
    try {
      val statements = SqlParser.create(sql, parserConfig).parseStmtList()
      if (statements.size() != 1) Left(EngineError.invalidSql("Exactly one SQL statement is required"))
      else Right(statements.get(0))
    } catch {
      case _: SqlParseException => Left(EngineError.invalidSql("SQL could not be parsed"))
    }

  private def inspectQuery(statement: SqlNode, request: QueryRequest, sql: String): Either[EngineError, InspectedQuery] = {
    if (SqlLexical.endsWithLimitAll(sql)) Left(EngineError.unsupportedSql("LIMIT ALL is not supported"))
    else {
      val selected = statement match {
        case select: SqlSelect =>
          if (select.isDistinct) Left(EngineError.unsupportedSql("SELECT DISTINCT is not supported"))
          else if (select.getHaving != null) Left(EngineError.unsupportedSql("HAVING is not supported"))
          else Right(select -> request.limits.maxRows)
        case orderBy: SqlOrderBy => inspectOrderAndLimit(orderBy, request.limits.maxRows)
        case _ => Left(EngineError.unsupportedSql("Only a read-only SELECT query is supported"))
      }

      selected.flatMap { case (select, limit) =>
        if (countSelects(statement) != 1) Left(EngineError.unsupportedSql("Subqueries and set operations are not supported"))
        else tableFrom(select.getFrom, request).map(InspectedQuery(_, limit))
      }
    }
  }

  private def inspectOrderAndLimit(orderBy: SqlOrderBy, maximum: Int): Either[EngineError, (SqlSelect, Int)] = {
    if (orderBy.offset != null) {
      Left(EngineError.unsupportedSql("OFFSET is not supported"))
    } else orderBy.query match {
      case select: SqlSelect =>
        if (select.isDistinct) Left(EngineError.unsupportedSql("SELECT DISTINCT is not supported"))
        else if (select.getHaving != null) Left(EngineError.unsupportedSql("HAVING is not supported"))
        else if (orderBy.fetch == null) Right(select -> maximum)
        else literalLimit(orderBy.fetch, maximum).map(select -> _)
      case _ => Left(EngineError.unsupportedSql("Only a single SELECT query is supported"))
    }
  }

  private def literalLimit(fetch: SqlNode, maximum: Int): Either[EngineError, Int] = fetch match {
    case literal: SqlNumericLiteral if literal.isInteger =>
      try {
        val limit = BigDecimal(literal.toValue).toIntExact
        if (limit < 0) Left(EngineError.unsupportedSql("LIMIT must not be negative"))
        else if (limit > maximum) Left(EngineError.unsupportedSql(s"LIMIT exceeds the maximum of $maximum"))
        else Right(limit)
      } catch {
        case _: ArithmeticException | _: NumberFormatException => Left(EngineError.unsupportedSql("LIMIT must be an integer literal"))
      }
    case _ => Left(EngineError.unsupportedSql("LIMIT must be an integer literal"))
  }

  private def tableFrom(from: SqlNode, request: QueryRequest): Either[EngineError, TableRef] = {
    val identifier = from match {
      case table: SqlIdentifier => Some(table)
      case alias: SqlCall if alias.getKind == SqlKind.AS && alias.operandCount() == 2 =>
        alias.operand[SqlNode](0) match {
          case table: SqlIdentifier => Some(table)
          case _                    => None
        }
      case _ => None
    }

    identifier.toRight(EngineError.unsupportedSql("Exactly one base table is required")).flatMap { table =>
      val requestCatalog = canonicalUnquoted(request.catalog)
      val requestDatabase = canonicalUnquoted(request.database)
      val parts = table.names.asScala.indices.map { index =>
        val raw = table.names.get(index)
        if (table.isComponentQuoted(index)) raw else canonicalUnquoted(raw)
      }.toVector

      parts match {
        case Vector(name) => Right(TableRef(requestCatalog, requestDatabase, name))
        case Vector(database, name) if database == requestDatabase =>
          Right(TableRef(requestCatalog, requestDatabase, name))
        case Vector(catalog, database, name) if catalog == requestCatalog && database == requestDatabase =>
          Right(TableRef(requestCatalog, requestDatabase, name))
        case Vector(_, _) =>
          Left(EngineError.unsupportedSql("Qualified table must use the request database"))
        case Vector(_, _, _) =>
          Left(EngineError.unsupportedSql("Qualified table must use the request catalog and database"))
        case _ => Left(EngineError.unsupportedSql("Table identifiers may have at most three parts"))
      }
    }
  }

  private def canonicalUnquoted(value: String): String = value.toLowerCase(Locale.ROOT)

  private def countSelects(node: SqlNode): Int = node match {
    case null => 0
    case list: SqlNodeList => list.asScala.map(countSelects).sum
    case call: SqlCall =>
      val current = if (call.isInstanceOf[SqlSelect]) 1 else 0
      current + call.getOperandList.asScala.map(countSelects).sum
    case _ => 0
  }

  private def validateAndConvert(sql: String, defaultSchema: org.apache.calcite.schema.SchemaPlus): Either[EngineError, RelNode] = {
    val frameworkConfig = Frameworks.newConfigBuilder()
      .defaultSchema(defaultSchema)
      .parserConfig(parserConfig)
      .typeSystem(PaimonCalciteType.TypeSystem)
      .build()
    val planner = Frameworks.getPlanner(frameworkConfig)
    try {
      val parsed = planner.parse(sql)
      val validated = planner.validate(parsed)
      Right(planner.rel(validated).rel)
    } catch {
      case _: SqlParseException | _: ValidationException => Left(EngineError.invalidSql("SQL validation failed"))
      case _: RelConversionException                     => Left(EngineError.unsupportedSql("SQL could not be lowered"))
      case NonFatal(_)                                   => Left(EngineError.internal("SQL planning failed"))
    } finally {
      planner.close()
    }
  }

  private def lower(rel: RelNode, table: ResolvedTable, inspectedLimit: Int): Either[EngineError, LoweredQuery] = {
    walk(rel, LoweringState()).flatMap { state =>
      for {
        _ <- state.scan.toRight(EngineError.unsupportedSql("Exactly one table scan is required"))
        limit <- effectiveLimit(state.limit, inspectedLimit)
        result <- state.aggregate match {
          case Some(agg) => lowerAggregate(state, agg, table, limit)
          case None      => lowerPlain(state, table, limit)
        }
      } yield result
    }
  }

  private def lowerPlain(
      state: LoweringState,
      table: ResolvedTable,
      limit: Int): Either[EngineError, LoweredQuery] = {
    val sourceFields = table.rowType.getFields.asScala.toVector
    for {
      midMapping <- state.preProject match {
        case Some(proj) => directRefMapping(proj, sourceFields.size)
        case None       => Right(sourceFields.indices.toVector)
      }
      outFields <- state.topProject match {
        case Some(proj) =>
          val names = proj.getRowType.getFieldNames.asScala.toVector
          directRefMapping(proj, midMapping.size).map { topRefs =>
            names.zip(topRefs).map { case (name, midIdx) =>
              val srcIdx = midMapping(midIdx)
              OutputField(name, sourceFields(srcIdx).`type`(), srcIdx)
            }
          }
        case None =>
          state.preProject match {
            case Some(proj) =>
              val names = proj.getRowType.getFieldNames.asScala.toVector
              Right(names.zip(midMapping).map { case (name, srcIdx) =>
                OutputField(name, sourceFields(srcIdx).`type`(), srcIdx)
              })
            case None =>
              Right(sourceFields.zipWithIndex.map { case (field, idx) =>
                OutputField(field.name(), field.`type`(), idx)
              })
          }
      }
      orderBy <- extractSortSpecs(state.sort, idx => midMapping(idx))
    } yield {
      val required = (outFields.map(_.sourceIndex) ++
        state.filter.toVector.flatMap(inputRefs) ++
        orderBy.map(_.fieldIndex)).distinct.sorted
      LoweredQuery(outFields, state.filter, required, limit, orderBy, None)
    }
  }

  private def lowerAggregate(
      state: LoweringState,
      agg: LogicalAggregate,
      table: ResolvedTable,
      limit: Int): Either[EngineError, LoweredQuery] = {
    if (agg.getGroupSets.size() != 1) {
      return Left(EngineError.unsupportedSql("GROUPING SETS, ROLLUP, and CUBE are not supported"))
    }
    val sourceFields = table.rowType.getFields.asScala.toVector
    for {
      inputMap <- state.preProject match {
        case Some(proj) => directRefMapping(proj, sourceFields.size)
        case None       => Right(sourceFields.indices.toVector)
      }
      groupBySourceIndexes = agg.getGroupSet.asList().asScala.toVector.map(i => inputMap(i.intValue()))
      aggCalls <- sequence(agg.getAggCallList.asScala.toVector.zipWithIndex.map { case (call, idx) =>
        lowerAggCall(call, inputMap, sourceFields, agg.getRowType.getFieldNames.get(groupBySourceIndexes.size + idx))
      })
      aggOutputFields = groupBySourceIndexes.zipWithIndex.map { case (srcIdx, pos) =>
        val name = agg.getRowType.getFieldNames.get(pos)
        OutputField(name, sourceFields(srcIdx).`type`(), pos)
      } ++ aggCalls.zipWithIndex.map { case (spec, idx) =>
        OutputField(spec.name, spec.outputType, groupBySourceIndexes.size + idx)
      }
      finalOutputFields <- state.topProject match {
        case Some(proj) =>
          val names = proj.getRowType.getFieldNames.asScala.toVector
          directRefMapping(proj, aggOutputFields.size).map { refs =>
            names.zip(refs).map { case (name, aggIdx) =>
              val base = aggOutputFields(aggIdx)
              OutputField(name, base.logicalType, aggIdx)
            }
          }
        case None => Right(aggOutputFields)
      }
      // Sort on post-aggregate fields (if topProject sits below sort, map through topProject)
      orderBy <- extractSortSpecs(state.sort, idx => idx)
    } yield {
      val aggSources = groupBySourceIndexes ++ aggCalls.flatMap(_.sourceIndex)
      val rawRequired = (aggSources ++ state.filter.toVector.flatMap(inputRefs)).distinct.sorted
      val required = if (rawRequired.isEmpty && sourceFields.nonEmpty) Vector(0) else rawRequired
      LoweredQuery(
        outputFields = finalOutputFields,
        filter = state.filter,
        requiredSourceFields = required,
        limit = limit,
        orderBy = orderBy,
        aggregate = Some(AggregatePlan(groupBySourceIndexes, aggCalls)))
    }
  }

  private def lowerAggCall(
      call: AggregateCall,
      inputMap: Vector[Int],
      sourceFields: Vector[org.apache.paimon.types.DataField],
      name: String): Either[EngineError, AggregateSpec] = {
    if (call.isDistinct || call.filterArg >= 0 || call.hasCollation) {
      return Left(EngineError.unsupportedSql("DISTINCT, FILTER, or WITHIN GROUP aggregates are not supported"))
    }
    val args = call.getArgList.asScala.toVector.map(_.intValue())
    call.getAggregation.getKind match {
      case SqlKind.COUNT if args.isEmpty =>
        Right(AggregateSpec(AggOp.CountStar, None, name, DataTypes.BIGINT().notNull()))
      case SqlKind.COUNT if args.size == 1 =>
        Right(AggregateSpec(AggOp.CountCol, Some(inputMap(args.head)), name, DataTypes.BIGINT().notNull()))
      case SqlKind.SUM if args.size == 1 =>
        val srcIdx = inputMap(args.head)
        val outType = sumOutputType(sourceFields(srcIdx).`type`())
        outType.map(t => AggregateSpec(AggOp.Sum, Some(srcIdx), name, t))
      case SqlKind.MIN if args.size == 1 =>
        val srcIdx = inputMap(args.head)
        Right(AggregateSpec(AggOp.Min, Some(srcIdx), name, sourceFields(srcIdx).`type`().nullable()))
      case SqlKind.MAX if args.size == 1 =>
        val srcIdx = inputMap(args.head)
        Right(AggregateSpec(AggOp.Max, Some(srcIdx), name, sourceFields(srcIdx).`type`().nullable()))
      case other =>
        Left(EngineError.unsupportedSql(s"Unsupported aggregate function: $other"))
    }
  }

  private def sumOutputType(inputType: DataType): Either[EngineError, DataType] =
    inputType.getTypeRoot match {
      case org.apache.paimon.types.DataTypeRoot.TINYINT |
           org.apache.paimon.types.DataTypeRoot.SMALLINT |
           org.apache.paimon.types.DataTypeRoot.INTEGER |
           org.apache.paimon.types.DataTypeRoot.BIGINT =>
        Right(DataTypes.BIGINT())
      case org.apache.paimon.types.DataTypeRoot.FLOAT |
           org.apache.paimon.types.DataTypeRoot.DOUBLE =>
        Right(DataTypes.DOUBLE())
      case org.apache.paimon.types.DataTypeRoot.DECIMAL =>
        Right(inputType.nullable())
      case _ =>
        Left(EngineError.unsupportedSql(s"SUM is not supported on type ${inputType.asSQLString}"))
    }

  private def extractSortSpecs(
      sortOpt: Option[LogicalSort],
      indexMapper: Int => Int): Either[EngineError, Vector[SortSpec]] =
    sortOpt match {
      case None => Right(Vector.empty)
      case Some(sort) =>
        val collations = sort.collation.getFieldCollations.asScala.toVector
        Right(collations.map { fc =>
          val asc = fc.direction != RelFieldCollation.Direction.DESCENDING &&
            fc.direction != RelFieldCollation.Direction.STRICTLY_DESCENDING
          val nullsFirst = fc.nullDirection == RelFieldCollation.NullDirection.FIRST
          SortSpec(indexMapper(fc.getFieldIndex), asc, nullsFirst)
        })
    }

  private def directRefMapping(project: LogicalProject, inputSize: Int): Either[EngineError, Vector[Int]] = {
    val indexes = project.getProjects.asScala.toVector.map {
      case input: RexInputRef => Right(input.getIndex)
      case _                  => Left(EngineError.unsupportedSql("Only direct column projections are supported"))
    }
    sequence(indexes).flatMap { refs =>
      if (refs.exists(i => i < 0 || i >= inputSize)) Left(EngineError.internal("Projection source index is invalid"))
      else Right(refs)
    }
  }

  private def walk(rel: RelNode, state: LoweringState): Either[EngineError, LoweringState] = {
    if (rel.getClass == classOf[LogicalProject]) {
      val project = rel.asInstanceOf[LogicalProject]
      if (state.sort.isEmpty && state.aggregate.isEmpty && state.topProject.isEmpty) {
        // Could be the sole project or a project above sort/aggregate
        walk(project.getInput, state.copy(topProject = Some(project)))
      } else if (state.preProject.isEmpty && state.filter.isEmpty) {
        walk(project.getInput, state.copy(preProject = Some(project)))
      } else {
        Left(EngineError.unsupportedSql("Multiple projection nodes are not supported"))
      }
    } else if (rel.getClass == classOf[LogicalFilter]) {
      if (state.filter.nonEmpty) Left(EngineError.unsupportedSql("Multiple filter nodes are not supported"))
      else {
        val filter = rel.asInstanceOf[LogicalFilter]
        walk(filter.getInput, state.copy(filter = Some(filter.getCondition)))
      }
    } else if (rel.getClass == classOf[LogicalSort]) {
      if (state.sort.nonEmpty) Left(EngineError.unsupportedSql("Multiple sort/limit nodes are not supported"))
      else {
        val sort = rel.asInstanceOf[LogicalSort]
        if (sort.offset != null) {
          Left(EngineError.unsupportedSql("OFFSET is not supported"))
        } else {
          val literalFetch = Option(sort.fetch).collect { case literal: RexLiteral => RexLiteral.intValue(literal) }
          if (sort.fetch != null && literalFetch.isEmpty) {
            Left(EngineError.unsupportedSql("LIMIT must be a literal integer"))
          } else {
            // If we already recorded a single project above sort, keep it as topProject;
            // otherwise any project below sort becomes preProject.
            walk(sort.getInput, state.copy(sort = Some(sort), limit = literalFetch))
          }
        }
      }
    } else if (rel.getClass == classOf[LogicalAggregate]) {
      if (state.aggregate.nonEmpty) Left(EngineError.unsupportedSql("Multiple aggregate nodes are not supported"))
      else if (state.filter.nonEmpty) Left(EngineError.unsupportedSql("HAVING filter is not supported"))
      else {
        val agg = rel.asInstanceOf[LogicalAggregate]
        walk(agg.getInput, state.copy(aggregate = Some(agg)))
      }
    } else if (rel.getClass == classOf[LogicalTableScan]) {
      if (state.scan.nonEmpty || !rel.getInputs.isEmpty) Left(EngineError.unsupportedSql("Exactly one table scan is required"))
      else Right(state.copy(scan = Some(rel.asInstanceOf[LogicalTableScan])))
    } else {
      Left(EngineError.unsupportedSql(s"Unsupported relational node: ${rel.getRelTypeName}"))
    }
  }

  private def effectiveLimit(relLimit: Option[Int], inspectedLimit: Int): Either[EngineError, Int] =
    relLimit match {
      case Some(limit) if limit == inspectedLimit => Right(limit)
      case None                                   => Right(inspectedLimit)
      case _                                      => Left(EngineError.unsupportedSql("Validated LIMIT changed during lowering"))
    }

  private def inputRefs(node: RexNode): Vector[Int] = {
    val indexes = Vector.newBuilder[Int]
    node.accept(new RexVisitorImpl[java.lang.Void](true) {
      override def visitInputRef(inputRef: RexInputRef): java.lang.Void = {
        indexes += inputRef.getIndex
        null
      }
    })
    indexes.result()
  }

  private def sequence[A](values: Vector[Either[EngineError, A]]): Either[EngineError, Vector[A]] =
    values.foldLeft[Either[EngineError, Vector[A]]](Right(Vector.empty)) { (result, value) =>
      for {
        accumulated <- result
        next <- value
      } yield accumulated :+ next
    }
}

private object SqlPlannerInternals {
  final case class InspectedQuery(table: TableRef, limit: Int)
  final case class LoweringState(
      topProject: Option[LogicalProject] = None,
      preProject: Option[LogicalProject] = None,
      filter: Option[RexNode] = None,
      scan: Option[LogicalTableScan] = None,
      sort: Option[LogicalSort] = None,
      aggregate: Option[LogicalAggregate] = None,
      limit: Option[Int] = None)
  final case class LoweredQuery(
      outputFields: Vector[OutputField],
      filter: Option[RexNode],
      requiredSourceFields: Vector[Int],
      limit: Int,
      orderBy: Vector[SortSpec],
      aggregate: Option[AggregatePlan])
}

private object SqlLexical {
  private sealed trait Token
  private final case class Word(value: String) extends Token
  private case object Other extends Token

  def endsWithLimitAll(sql: String): Boolean = {
    val tokens = Vector.newBuilder[Token]
    var index = 0
    while (index < sql.length) {
      val current = sql.charAt(index)
      if (Character.isWhitespace(current) || current == ';') {
        index += 1
      } else if (current == '-' && index + 1 < sql.length && sql.charAt(index + 1) == '-') {
        index = skipLineComment(sql, index + 2)
      } else if (current == '/' && index + 1 < sql.length && sql.charAt(index + 1) == '*') {
        index = skipBlockComment(sql, index + 2)
      } else if (current == '\'' || current == '"') {
        tokens += Other
        index = skipQuoted(sql, index + 1, current)
      } else if (Character.isLetter(current) || current == '_') {
        val start = index
        index += 1
        while (index < sql.length && isWordPart(sql.charAt(index))) index += 1
        tokens += Word(sql.substring(start, index).toUpperCase(Locale.ROOT))
      } else {
        tokens += Other
        index += 1
      }
    }

    tokens.result().takeRight(2) == Vector(Word("LIMIT"), Word("ALL"))
  }

  private def isWordPart(character: Char): Boolean =
    Character.isLetterOrDigit(character) || character == '_' || character == '$'

  private def skipLineComment(sql: String, start: Int): Int = {
    var index = start
    while (index < sql.length && sql.charAt(index) != '\n' && sql.charAt(index) != '\r') index += 1
    index
  }

  private def skipBlockComment(sql: String, start: Int): Int = {
    var index = start
    while (index + 1 < sql.length && !(sql.charAt(index) == '*' && sql.charAt(index + 1) == '/')) index += 1
    math.min(index + 2, sql.length)
  }

  private def skipQuoted(sql: String, start: Int, quote: Char): Int = {
    var index = start
    while (index < sql.length) {
      if (sql.charAt(index) == quote) {
        if (index + 1 < sql.length && sql.charAt(index + 1) == quote) index += 2
        else return index + 1
      } else index += 1
    }
    index
  }
}
