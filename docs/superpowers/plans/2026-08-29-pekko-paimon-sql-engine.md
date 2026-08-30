# Pekko Paimon SQL Engine Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a single-node Scala/Pekko service that executes bounded single-table SQL directly against Paimon, while preserving the Gateway's public API, security, lifecycle, audit, result access, and Flink fallback.

**Architecture:** The Spring Gateway remains the control plane and persists the selected execution backend per attempt. PREVIEW requests can be dispatched asynchronously to an internal Pekko HTTP service; the response body is streamed into the existing result store and published through the existing callback/lifecycle rules. Calcite validates and lowers the supported SQL subset, Paimon's native `Catalog`/`ReadBuilder`/`TableScan`/`TableRead` APIs provide snapshot-correct reads, and Pekko Streams supplies bounded parallelism, backpressure, timeout, and cancellation.

**Tech Stack:** Java 17, Spring Boot 3.2.5, PostgreSQL/Flyway, Scala 2.13.12, SBT 1.9.8, Apache Pekko 1.1.3, Pekko HTTP 1.0.1, Apache Calcite 1.39.0, Apache Paimon 1.2.0, ScalaTest 3.2.18, JUnit 5.

**Spec:** `docs/superpowers/specs/2026-08-29-pekko-paimon-sql-engine-design.md`

## Global Constraints

- Keep Java 17 as the runtime floor.
- Keep the public Gateway submission, status, cancellation, and download contracts backward compatible.
- The first Pekko release supports exactly one read-only table with projection, `WHERE`, and `LIMIT`.
- Reject joins, aggregates, ordering, subqueries, CTEs, set operations, windows, and writes before opening a Paimon split.
- PREVIEW may route to Pekko; EXPORT and RUNTIME_METADATA remain on Flink.
- Use Paimon 1.2.0 native catalog/table APIs; never enumerate warehouse data files directly.
- Never retain a Paimon `InternalRow` beyond the reader pull that produced it; convert it immediately into immutable values.
- Enforce SQL 64 KiB, result 1,000 rows, timeout 30 seconds, split cap 256, split parallelism 4, and four active queries by default.
- Do not call `collect()` or buffer the complete preview result.
- Keep `pekko-reference` untouched and do not add it as a source, binary, submodule, or snapshot dependency.
- The Pekko service must produce one executable JAR and load runtime settings from an external HOCON file (`-Dconfig.file=/absolute/path/application-prod.conf`).
- Existing `readme.md` worktree changes belong to the current task and must be preserved.
- Commit commands below are review checkpoints. Execute them only when commit authorization is active; pushing requires separate explicit authorization.

---

## File Structure

### Gateway additions

- `gateway-api/src/main/java/com/company/paimon/gateway/execution/ExecutionBackend.java`: persisted `FLINK`/`PEKKO` identity.
- `gateway-api/src/main/java/com/company/paimon/gateway/execution/QueryExecutionBackend.java`: submit/cancel boundary implemented by both engines.
- `gateway-api/src/main/java/com/company/paimon/gateway/execution/QueryExecutionRouter.java`: per-intent routing and persisted-backend delegation.
- `gateway-api/src/main/java/com/company/paimon/gateway/execution/QueryExecutionEventService.java`: shared, transactional RUNNING/terminal event application.
- `gateway-api/src/main/java/com/company/paimon/gateway/pekko/PekkoQueryExecutionBackend.java`: asynchronous internal HTTP client.
- `gateway-api/src/main/java/com/company/paimon/gateway/pekko/PekkoQueryProtocol.java`: Java-side protocol records.
- `gateway-api/src/main/java/com/company/paimon/gateway/pekko/PekkoResultPublisher.java`: streamed temporary write and atomic `data.json` publication.
- `gateway-api/src/main/java/com/company/paimon/gateway/pekko/PekkoStatusRecovery.java`: fails abandoned Pekko attempts after a Gateway restart.
- `gateway-api/src/main/resources/db/migration/V12__query_execution_backend.sql`: durable backend identity and filtered recovery index.

### Scala service additions

- `pekko-query-server/build.sbt`, `project/build.properties`, `project/plugins.sbt`: isolated executable SBT build.
- `pekko-query-server/src/main/scala/com/company/paimon/queryserver/Main.scala`: process bootstrap and coordinated shutdown.
- `pekko-query-server/src/main/scala/com/company/paimon/queryserver/config/ServerSettings.scala`: validated external configuration.
- `pekko-query-server/src/main/scala/com/company/paimon/queryserver/protocol/QueryProtocol.scala`: version 1 request/error types and JSON formats.
- `pekko-query-server/src/main/scala/com/company/paimon/queryserver/http/QueryRoutes.scala`: health, execute, and cancel routes.
- `pekko-query-server/src/main/scala/com/company/paimon/queryserver/runtime/QueryRegistry.scala`: admission, active handles, cancellation, deadline.
- `pekko-query-server/src/main/scala/com/company/paimon/queryserver/sql/CalciteSchema.scala`: Paimon metadata exposed to Calcite.
- `pekko-query-server/src/main/scala/com/company/paimon/queryserver/sql/SqlPlanner.scala`: strict parser/validator and relational whitelist.
- `pekko-query-server/src/main/scala/com/company/paimon/queryserver/plan/PhysicalQuery.scala`: immutable local physical plan.
- `pekko-query-server/src/main/scala/com/company/paimon/queryserver/plan/PredicateCompiler.scala`: Paimon pushdown plus exact residual predicate.
- `pekko-query-server/src/main/scala/com/company/paimon/queryserver/paimon/CatalogRegistry.scala`: configured catalog aliases.
- `pekko-query-server/src/main/scala/com/company/paimon/queryserver/paimon/PaimonScanPlanner.scala`: snapshot pinning, projection, limit, split planning.
- `pekko-query-server/src/main/scala/com/company/paimon/queryserver/paimon/InternalRowConverter.scala`: immutable JSON-safe values.
- `pekko-query-server/src/main/scala/com/company/paimon/queryserver/runtime/PaimonQueryExecutor.scala`: split sources and operator pipeline.
- `pekko-query-server/src/main/scala/com/company/paimon/queryserver/runtime/PreviewJsonEncoder.scala`: constant-memory compatible JSON framing.

Files are split by ownership. Calcite code cannot open readers, Paimon code cannot serve HTTP, and Gateway code cannot interpret Paimon rows.

---

### Task 1: Persist execution backend and introduce behavior-preserving routing

**Files:**
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/execution/ExecutionBackend.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/execution/QueryExecutionBackend.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/execution/QueryExecutionRouter.java`
- Create: `gateway-api/src/main/resources/db/migration/V12__query_execution_backend.sql`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/flink/FlinkJobGateway.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/QueryJob.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/QueryJobStore.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/JdbcQueryJobStore.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/QuerySubmissionService.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/QueryCleanupService.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/flink/FlinkStatusRecovery.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/GatewayRuntimeConfiguration.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/execution/QueryExecutionRouterTest.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/job/JdbcQueryJobStoreTest.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/job/QuerySubmissionServiceTest.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/flink/FlinkStatusRecoveryTest.java`

**Interfaces:**
- Consumes: existing `FlinkJobGateway.submit(QueryJob,String,String)` and `cancel(QueryJob)` behavior.
- Produces: `ExecutionBackend`, `QueryExecutionBackend`, and `QueryExecutionRouter.backendForIntent(String)` used by every later Gateway task.

- [ ] **Step 1: Write routing and persistence tests that currently fail**

```java
@Test
void routesOnlyPreviewToPekkoAndUsesPersistedBackendForCancellation() {
    QueryExecutionRouter router = new QueryExecutionRouter(
            ExecutionBackend.PEKKO, Map.of(ExecutionBackend.FLINK, flink, ExecutionBackend.PEKKO, pekko));
    assertEquals(ExecutionBackend.PEKKO, router.backendForIntent("PREVIEW"));
    assertEquals(ExecutionBackend.FLINK, router.backendForIntent("EXPORT"));
    assertEquals(ExecutionBackend.FLINK, router.backendForIntent("RUNTIME_METADATA"));
    router.cancel(jobWithBackend(ExecutionBackend.PEKKO));
    verify(pekko).cancel(any());
    verifyNoInteractions(flink);
}
```

Add a JDBC assertion that a newly claimed job round-trips `execution_backend='PEKKO'`, and a recovery assertion that `FlinkStatusRecovery` requests only `ExecutionBackend.FLINK` reconciliation claims.

- [ ] **Step 2: Run the focused tests and verify the new types/column are missing**

Run: `mvn -q -Dtest=QueryExecutionRouterTest,JdbcQueryJobStoreTest,QuerySubmissionServiceTest,FlinkStatusRecoveryTest test`

Expected: FAIL at test compilation for missing execution classes and backend field.

- [ ] **Step 3: Add the minimal execution boundary and database migration**

```java
public enum ExecutionBackend { FLINK, PEKKO }

public interface QueryExecutionBackend {
    ExecutionBackend type();
    void submit(QueryJob job, String resultPath, String jobToken);
    void cancel(QueryJob job);
}
```

`FlinkJobGateway` extends this interface and returns `ExecutionBackend.FLINK`. `QueryExecutionRouter` selects Pekko only for PREVIEW and delegates submit/cancel by the backend persisted on `QueryJob`.

```sql
ALTER TABLE query_job ADD COLUMN execution_backend VARCHAR(16) NOT NULL DEFAULT 'FLINK';
ALTER TABLE query_job ADD CONSTRAINT ck_query_job_execution_backend
    CHECK (execution_backend IN ('FLINK', 'PEKKO'));
DROP INDEX ix_query_job_reconcilable;
CREATE INDEX ix_query_job_reconcilable
    ON query_job (execution_backend, status, reconcile_after, reconcile_lease_until, updated_at, query_id, attempt);
```

Change `claimReconciliation` to accept `ExecutionBackend backend` and filter in SQL. Construct new jobs with `router.backendForIntent(submission.intent())`; dispatch and cleanup through the router. Preserve compatibility constructors in `QueryJob` that default to FLINK so unrelated existing tests remain readable.

- [ ] **Step 4: Run the focused tests, then the complete Gateway suite**

Run: `mvn -q -Dtest=QueryExecutionRouterTest,JdbcQueryJobStoreTest,QuerySubmissionServiceTest,FlinkStatusRecoveryTest test`

Expected: PASS.

Run: `mvn -q test`

Expected: all existing and new Gateway tests PASS with preview still configured to FLINK.

- [ ] **Step 5: Review and checkpoint**

Run: `git diff --check && git status --short`

Authorized commit command:

```bash
git add gateway-api/src/main/java/com/company/paimon/gateway/execution gateway-api/src/main/java/com/company/paimon/gateway/flink gateway-api/src/main/java/com/company/paimon/gateway/job gateway-api/src/main/java/com/company/paimon/gateway/GatewayRuntimeConfiguration.java gateway-api/src/main/resources/db/migration/V12__query_execution_backend.sql gateway-api/src/test/java/com/company/paimon/gateway/execution gateway-api/src/test/java/com/company/paimon/gateway/flink/FlinkStatusRecoveryTest.java gateway-api/src/test/java/com/company/paimon/gateway/job
git commit -m "refactor: add durable query execution routing"
```

---

### Task 2: Extract shared execution-event handling

**Files:**
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/execution/QueryExecutionEventService.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/QuerySubmissionService.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/RunnerCallbackController.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/GatewayRuntimeConfiguration.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/execution/QueryExecutionEventServiceTest.java`
- Modify test: `gateway-api/src/test/java/com/company/paimon/gateway/job/QueryCallbackTest.java`
- Modify test: `gateway-api/src/test/java/com/company/paimon/gateway/job/QuerySubmissionServiceTest.java`

**Interfaces:**
- Consumes: `QueryJobTransitionService`, `JobTokenService`, `ResultAccessService`, `QueryAuditService`.
- Produces: `QueryExecutionEventService.apply(QueryCallback)` for both Flink callbacks and the Pekko HTTP client.

- [ ] **Step 1: Write event-service tests**

```java
@Test
void finishedEventUsesSyntheticRunningAndPublishesValidatedResult() {
    QueryJobTransitionResult result = events.apply(new QueryCallback(
            job.queryId(), job.attempt(), UUID.randomUUID(), QueryStatus.FINISHED,
            token, output.toUri(), "JSON"));
    assertEquals(QueryStatus.FINISHED, result.job().status());
    assertTrue(result.applied());
    verify(results).recordCompleted(any(QueryJob.class), eq(output.toUri()), eq("JSON"));
}
```

Also cover invalid token, duplicate terminal event, FAILED without result metadata, and transactional audit failure rollback.

- [ ] **Step 2: Run focused tests to prove the service is absent**

Run: `mvn -q -Dtest=QueryExecutionEventServiceTest,QueryCallbackTest,QuerySubmissionServiceTest test`

Expected: FAIL at compilation for missing `QueryExecutionEventService`.

- [ ] **Step 3: Move callback transaction logic without changing semantics**

```java
public final class QueryExecutionEventService {
    public QueryJobTransitionResult apply(QueryCallback callback) {
        return Objects.requireNonNull(transactions.execute(ignored -> applyWithinTransaction(callback)));
    }
}
```

Move token verification, synthetic RUNNING terminal transition, callback audit, and FINISHED result publication from `QuerySubmissionService` into this class. `RunnerCallbackController` calls it directly. Keep `QuerySubmissionService.applyCallback` as a delegating compatibility method until all existing tests and callers have migrated.

- [ ] **Step 4: Run focused and full Gateway tests**

Run: `mvn -q -Dtest=QueryExecutionEventServiceTest,QueryCallbackTest,QuerySubmissionServiceTest test && mvn -q test`

Expected: PASS; callback endpoint behavior and result publication remain unchanged.

- [ ] **Step 5: Review and checkpoint**

Run: `git diff --check`

Authorized commit: `git commit -am "refactor: share query execution event handling"` after staging only the files listed above.

---

### Task 3: Scaffold the executable Scala service and protocol

**Files:**
- Create: `pekko-query-server/build.sbt`
- Create: `pekko-query-server/project/build.properties`
- Create: `pekko-query-server/project/plugins.sbt`
- Create: `pekko-query-server/src/main/resources/application.conf`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/config/ServerSettings.scala`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/protocol/QueryProtocol.scala`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/runtime/QueryExecutor.scala`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/runtime/QueryRegistry.scala`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/http/QueryRoutes.scala`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/Main.scala`
- Test: `pekko-query-server/src/test/scala/com/company/paimon/queryserver/config/ServerSettingsSpec.scala`
- Test: `pekko-query-server/src/test/scala/com/company/paimon/queryserver/http/QueryRoutesSpec.scala`

**Interfaces:**
- Consumes: protocol version 1 from the design document.
- Produces: `QueryExecutor.execute(QueryRequest): Future[QueryHandle]`, `QueryHandle.entity: Source[ByteString, NotUsed]`, and DELETE cancellation route.

- [ ] **Step 1: Write configuration and route tests using a stub executor**

```scala
"POST /internal/v1/queries" should {
  "stream the executor entity" in {
    val executor = stubExecutor(Source.single(ByteString("{\"columns\":[],\"types\":[],\"rows\":[],\"truncated\":false}")))
    Post("/internal/v1/queries", validRequestEntity) ~> routes(executor) ~> check {
      status shouldBe StatusCodes.OK
      contentType.mediaType shouldBe MediaTypes.`application/json`
      responseAs[String] should include ("\"truncated\":false")
    }
  }
}
```

Test invalid protocol version, request over 64 KiB, active-query limit, duplicate query identity, cancellation, and health readiness.

- [ ] **Step 2: Run tests and verify the SBT project is not present**

Run: `sbt test`

Working directory: `pekko-query-server`

Expected: FAIL before implementation because build/source files do not exist.

- [ ] **Step 3: Create the pinned build and protocol types**

```scala
ThisBuild / scalaVersion := "2.13.12"
libraryDependencies ++= Seq(
  "org.apache.pekko" %% "pekko-actor-typed" % "1.1.3",
  "org.apache.pekko" %% "pekko-stream" % "1.1.3",
  "org.apache.pekko" %% "pekko-http" % "1.0.1",
  "org.apache.pekko" %% "pekko-http-spray-json" % "1.0.1",
  "org.apache.calcite" % "calcite-core" % "1.39.0",
  "org.apache.paimon" % "paimon-bundle" % "1.2.0",
  "org.scalatest" %% "scalatest" % "3.2.18" % Test,
  "org.apache.pekko" %% "pekko-http-testkit" % "1.0.1" % Test,
  "org.apache.pekko" %% "pekko-stream-testkit" % "1.1.3" % Test
)
assembly / mainClass := Some("com.company.paimon.queryserver.Main")
```

```scala
final case class QueryLimits(maxRows: Int, timeoutMillis: Long, maxSplits: Int, parallelism: Int)
final case class QueryRequest(
  protocolVersion: String,
  queryId: UUID,
  attempt: Int,
  tenantId: String,
  catalog: String,
  database: String,
  sql: String,
  snapshot: Option[Long],
  limits: QueryLimits)
final case class QueryError(code: String, message: String, correlationId: String)
final case class QueryIdentity(queryId: UUID, attempt: Int)
```

Validate all limits against configured server maxima. `QueryRegistry` uses an atomic admission count and a concurrent map of `QueryIdentity -> QueryHandle`; every terminal path removes the handle exactly once.

- [ ] **Step 4: Implement routes, startup, and external settings**

Expose:

- `GET /health/live`
- `GET /health/ready`
- `POST /internal/v1/queries`
- `DELETE /internal/v1/queries/{queryId}/attempts/{attempt}`

`Main` binds only the configured internal address and registers Coordinated Shutdown. Default configuration uses port 8091 and a named blocking dispatcher. Secrets are absent from the reference `application.conf`.

- [ ] **Step 5: Verify tests and executable JAR**

Run: `sbt clean test assembly`

Expected: tests PASS and `pekko-query-server/target/scala-2.13/pekko-query-server-assembly-1.0.0.jar` contains `com/company/paimon/queryserver/Main$.class`.

- [ ] **Step 6: Review and checkpoint**

Run: `git diff --check`

Authorized commit: stage only `pekko-query-server` and commit `feat: scaffold pekko query server`.

---

### Task 4: Implement Calcite schema validation and strict physical lowering

**Files:**
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/plan/PhysicalQuery.scala`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/sql/TableMetadataProvider.scala`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/sql/CalciteSchema.scala`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/sql/PaimonCalciteType.scala`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/sql/SqlPlanner.scala`
- Test: `pekko-query-server/src/test/scala/com/company/paimon/queryserver/sql/SqlPlannerSpec.scala`
- Test: `pekko-query-server/src/test/scala/com/company/paimon/queryserver/sql/PaimonCalciteTypeSpec.scala`

**Interfaces:**
- Consumes: `TableMetadataProvider.resolve(TableRef): Either[EngineError, ResolvedTable]`.
- Produces: `SqlPlanner.plan(QueryRequest): Either[EngineError, PhysicalQuery]` with one table, output columns, predicate expression, and effective limit.

- [ ] **Step 1: Write supported and rejected SQL tests**

```scala
planner.plan(request("select id, name from users where id >= 10 limit 20")) match {
  case Right(plan) =>
    plan.table shouldBe TableRef("paimon", "default", "users")
    plan.outputFields.map(_.name) shouldBe Vector("id", "name")
    plan.limit shouldBe 20
  case Left(error) => fail(error.toString)
}

Seq(
  "select * from a join b on a.id=b.id",
  "select count(*) from a",
  "select * from a order by id",
  "with x as (select * from a) select * from x",
  "insert into a values (1)"
).foreach(sql => planner.plan(request(sql)).left.value.code shouldBe "UNSUPPORTED_SQL")
```

Also test two statements, unresolved table/column, aliases, `SELECT *`, missing LIMIT injection, limit above 1,000 rejection, and 64 KiB input rejection.

- [ ] **Step 2: Run focused tests and verify failure**

Run: `sbt "testOnly com.company.paimon.queryserver.sql.*"`

Expected: FAIL at compilation for missing planner and type adapter.

- [ ] **Step 3: Define the immutable plan**

```scala
final case class TableRef(catalog: String, database: String, table: String)
final case class OutputField(name: String, logicalType: DataType, sourceIndex: Int)
final case class PhysicalQuery(
  identity: QueryIdentity,
  table: TableRef,
  outputFields: Vector[OutputField],
  filter: Option[RexNode],
  requiredSourceFields: Vector[Int],
  limit: Int,
  requestedSnapshot: Option[Long])
```

Use Calcite only to parse, resolve names/types, normalize expressions, and obtain `RelNode`. Walk the final tree and accept only `LogicalProject`, `LogicalFilter`, `LogicalTableScan`, and `LogicalSort` with empty collation and a literal fetch. Reject every other node class with `UNSUPPORTED_SQL`.

- [ ] **Step 4: Implement Paimon-to-Calcite type mapping**

Map booleans, integral/floating values, decimal precision/scale, char/varchar, binary/varbinary, date, time, timestamp, local-zoned timestamp, arrays, maps, and rows. Tests assert nullability and nested type shape. Unsupported roots return `UNSUPPORTED_TYPE`, not VARCHAR coercion.

- [ ] **Step 5: Run planner tests and full service tests**

Run: `sbt "testOnly com.company.paimon.queryserver.sql.*" test`

Expected: PASS; unsupported relational shapes are rejected during lowering and no `ReadBuilder` or split planner is constructed.

- [ ] **Step 6: Review and checkpoint**

Authorized commit: `feat: add strict calcite query planner` after `git diff --check`.

---

### Task 5: Compile exact predicates and Paimon pushdown

**Files:**
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/plan/PredicateCompiler.scala`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/plan/RowPredicate.scala`
- Test: `pekko-query-server/src/test/scala/com/company/paimon/queryserver/plan/PredicateCompilerSpec.scala`

**Interfaces:**
- Consumes: normalized Calcite `RexNode`, original Paimon `RowType`, and required source indexes.
- Produces: `CompiledPredicate(pushdown: Option[org.apache.paimon.predicate.Predicate], residual: RowPredicate)`.

- [ ] **Step 1: Write truth-table and pushdown tests**

Test `=`, `<>`, `<`, `<=`, `>`, `>=`, `IS NULL`, `IS NOT NULL`, `AND`, `OR`, `NOT`, and literal `IN`, including SQL three-valued null behavior. For every expression, assert both the produced Paimon predicate shape and residual evaluation over immutable test rows.

```scala
val compiled = compiler.compile(rex("id >= 10 and deleted is null"), rowType).value
compiled.pushdown.value.toString should include ("id")
compiled.residual.test(Vector[Any](12, null)) shouldBe true
compiled.residual.test(Vector[Any](9, null)) shouldBe false
compiled.residual.test(Vector[Any](12, true)) shouldBe false
```

- [ ] **Step 2: Run test and verify missing compiler failure**

Run: `sbt "testOnly com.company.paimon.queryserver.plan.PredicateCompilerSpec"`

Expected: FAIL at compilation.

- [ ] **Step 3: Implement typed literals and residual evaluation**

```scala
trait RowPredicate { def test(row: Vector[Any]): Boolean }
final case class CompiledPredicate(
  pushdown: Option[org.apache.paimon.predicate.Predicate],
  residual: RowPredicate)
```

Build Paimon predicates with `PredicateBuilder`. Always run the exact residual predicate because Paimon documents filter pushdown as potentially incomplete. Reject functions, arithmetic, non-literal `IN`, and casts not proven lossless with `UNSUPPORTED_SQL`; do not weaken or approximate them.

- [ ] **Step 4: Run predicate and planner tests**

Run: `sbt "testOnly com.company.paimon.queryserver.plan.*" "testOnly com.company.paimon.queryserver.sql.*"`

Expected: PASS.

- [ ] **Step 5: Review and checkpoint**

Authorized commit: `feat: compile paimon query predicates` after `git diff --check`.

---

### Task 6: Plan snapshot-correct Paimon scans and immutable row conversion

**Files:**
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/paimon/CatalogRegistry.scala`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/paimon/PaimonScanPlanner.scala`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/paimon/PlannedScan.scala`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/paimon/InternalRowConverter.scala`
- Modify: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/config/ServerSettings.scala`
- Test: `pekko-query-server/src/test/scala/com/company/paimon/queryserver/paimon/CatalogRegistrySpec.scala`
- Test: `pekko-query-server/src/test/scala/com/company/paimon/queryserver/paimon/PaimonScanPlannerSpec.scala`
- Test: `pekko-query-server/src/test/scala/com/company/paimon/queryserver/paimon/InternalRowConverterSpec.scala`

**Interfaces:**
- Consumes: `PhysicalQuery` and `CompiledPredicate`.
- Produces: `PlannedScan(snapshotId: Option[Long], readType: RowType, readBuilder: Option[ReadBuilder], splits: Vector[Split], residual: RowPredicate, outputIndexes: Vector[Int])`. Both options are empty only for a never-written table with an already fixed empty split vector.

- [ ] **Step 1: Write real temporary-warehouse tests**

Create append-only and primary-key Paimon fixtures through Paimon's Java batch write API. Commit two snapshots, then assert:

- omitted snapshot pins the latest snapshot ID;
- explicit snapshot reads the older committed state;
- projection includes filter-only columns but output removes them;
- predicates are passed to `ReadBuilder`, and only unfiltered queries pass `limit + 1` because exact residual filtering runs later;
- more than 256 splits returns `SCAN_LIMIT_EXCEEDED`;
- missing alias/table/snapshot maps to the documented error code.

- [ ] **Step 2: Write conversion tests for every supported type**

Expected JSON-safe mapping:

```text
DECIMAL -> java.math.BigDecimal
DATE/TIME/TIMESTAMP -> ISO-8601 String
BINARY/VARBINARY -> base64 String
ARRAY -> immutable Vector
MAP -> insertion-independent JSON object only for string-compatible keys
ROW -> immutable ordered Vector
```

Nulls remain null. Unsupported map keys fail with `UNSUPPORTED_TYPE`.

- [ ] **Step 3: Run Paimon tests and verify implementation is absent**

Run: `sbt "testOnly com.company.paimon.queryserver.paimon.*"`

Expected: FAIL at compilation.

- [ ] **Step 4: Implement configured catalog aliases and snapshot pinning**

Catalog configuration has this exact shape:

```hocon
paimon-query-server.catalogs.local {
  metastore = "filesystem"
  warehouse = "file:///var/lib/paimon/warehouse"
  options = {}
}
```

Create catalogs with `CatalogFactory.createCatalog(CatalogContext.create(options))`. Resolve only configured aliases. For an absent requested snapshot, call `table.latestSnapshot()` once; copy the table with `scan.mode=from-snapshot-full` and `scan.snapshot-id=<id>` before constructing the `ReadBuilder`.

- [ ] **Step 5: Apply pushdown and plan splits**

Use `withProjection(requiredIndexes.toArray)` and `withFilter(predicate)` before `newScan().plan()`.
Apply `withLimit(limit + 1)` only when no `WHERE`/exact residual is present. Filtered scans remain
physically unbounded by the SQL row limit so Task 7 evaluates the exact residual before its global
`take(limit + 1)`. Reject an empty table with a valid empty `PlannedScan`; reject split count above
the request/server cap before opening a reader.

- [ ] **Step 6: Run Paimon and full service tests**

Run: `sbt "testOnly com.company.paimon.queryserver.paimon.*" test`

Expected: PASS with both append-only and primary-key snapshot assertions.

- [ ] **Step 7: Review and checkpoint**

Authorized commit: `feat: plan native paimon snapshot scans` after `git diff --check`.

---

### Task 7: Execute splits with Pekko Streams and constant-memory JSON framing

**Files:**
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/runtime/PaimonSplitSource.scala`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/runtime/PreviewJsonEncoder.scala`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/runtime/PaimonQueryExecutor.scala`
- Modify: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/runtime/QueryRegistry.scala`
- Test: `pekko-query-server/src/test/scala/com/company/paimon/queryserver/runtime/PaimonSplitSourceSpec.scala`
- Test: `pekko-query-server/src/test/scala/com/company/paimon/queryserver/runtime/PreviewJsonEncoderSpec.scala`
- Test: `pekko-query-server/src/test/scala/com/company/paimon/queryserver/runtime/PaimonQueryExecutorSpec.scala`

**Interfaces:**
- Consumes: `PlannedScan`. Exactly two state shapes are valid: (a) `snapshotId=Some(id)` and
  `readBuilder=Some(builder)` with empty or non-empty splits, because predicate pruning may produce
  zero splits; or (b) `snapshotId=None`, `readBuilder=None`, and `splits=Vector.empty` for a
  never-written table. Reject mixed option states and `None`/`None` with non-empty splits as
  `INTERNAL_EXECUTION_ERROR`. Preserve the present builder's single-owner/no-post-plan-mutation
  boundary, and propagate every residual predicate `Left` as an execution failure rather than
  treating it as `false`.
- Produces: `QueryHandle(entity: Source[ByteString, NotUsed], cancel: () => Future[Done])` consumed by HTTP routes.

- [ ] **Step 1: Write stream behavior tests**

Use stream probes and instrumented readers to assert:

- downstream demand controls reader pulls;
- at most configured parallelism readers are open;
- every reader closes on completion, failure, limit, timeout, and cancellation;
- opening attempts are tracked before `newRead`/`createReader`, shared-builder acquisition is serialized, and admission waits for all opening/open resources to close;
- cancellation fails the entity with fixed safe text and cannot complete a valid partial body;
- create/read/batch-release/reader-close failures have fixed safe messages and cleanup failures fail tracked completion;
- the encoder emits exactly the existing `{columns,types,rows,truncated}` JSON shape;
- `maxRows + 1` input emits `maxRows` rows and `truncated=true`;
- the encoder buffers at most one immutable row plus bounded `ByteString` chunks;
- output order is explicitly not asserted across splits.

- [ ] **Step 2: Run runtime tests and verify failure**

Run: `sbt "testOnly com.company.paimon.queryserver.runtime.*"`

Expected: FAIL at compilation.

- [ ] **Step 3: Implement resource-safe split sources**

Validate the two permitted state shapes before execution. Return an empty source for the explicit
never-written-table state. A valid present snapshot/builder with zero predicate-pruned splits also
returns an empty source. For non-empty splits use `Source.unfoldResource` per split. Track an opening
lease before acquisition, serialize the single-owner present
`readBuilder.newRead().createReader(split)` calls on the named blocking dispatcher without mutating
the builder, then iterate acquired readers in parallel. Read pulls one row and converts it
immediately through `InternalRowConverter`. Close best-effort releases the batch and reader; fixed
safe errors wrap third-party failures, and cleanup failures fail tracked completion. Merge split
sources with `flatMapMerge(parallelism, ...)`. Propagate residual predicate `Left` values as stream
failures.

- [ ] **Step 4: Implement the bounded JSON encoder**

`PreviewJsonEncoder` is a custom `GraphStage[FlowShape[Vector[Any], ByteString]]`. It emits the prefix, row commas and JSON bytes incrementally, consumes at most one extra row to decide truncation, cancels upstream at `maxRows + 1`, and emits the suffix:

```json
{"columns":["id"],"types":["INT"],"rows":[[1],[2]],"truncated":true}
```

No `Sink.seq`, `runFold` over rows, `toStrict`, or collection of the complete body is permitted.

- [ ] **Step 5: Wire timeout, KillSwitch, admission, and terminal cleanup**

Build the stream through one `KillSwitches.single`, `completionTimeout`, the residual predicate,
output projection, `take(maxRows + 1)`, and the encoder. Cancellation aborts the entity with a fixed
safe execution failure instead of gracefully completing partial JSON. Register before
materialization and unregister only after tracked opening/open readers finish cleanup for success,
cancellation, timeout, and failure.

- [ ] **Step 6: Run runtime and full service tests**

Run: `sbt "testOnly com.company.paimon.queryserver.runtime.*" test`

Expected: PASS; a slow-consumer test observes no unbounded reader pulls.

- [ ] **Step 7: Review and checkpoint**

Authorized commit: `feat: execute paimon scans with pekko streams` after `git diff --check`.

---

### Task 8: Complete the query-service HTTP vertical slice

**Files:**
- Modify: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/http/QueryRoutes.scala`
- Modify: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/runtime/QueryRegistry.scala`
- Modify: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/Main.scala`
- Modify: `pekko-query-server/build.sbt`
- Create: `pekko-query-server/src/main/scala/com/company/paimon/queryserver/protocol/EngineError.scala`
- Test: `pekko-query-server/src/test/scala/com/company/paimon/queryserver/MainSpec.scala`
- Test: `pekko-query-server/src/test/scala/com/company/paimon/queryserver/http/QueryRoutesSpec.scala`
- Test: `pekko-query-server/src/test/scala/com/company/paimon/queryserver/http/QueryServiceIT.scala`
- Test: `pekko-query-server/src/test/scala/com/company/paimon/queryserver/runtime/QueryRegistrySpec.scala`

**Interfaces:**
- Consumes: `SqlPlanner`, `PredicateCompiler`, `PaimonScanPlanner`, and `PaimonQueryExecutor`.
- Produces: complete version 1 HTTP behavior for the Gateway client.

- [ ] **Step 1: Write service integration tests**

Start the real HTTP route over a temporary Paimon warehouse and assert supported query output,
unsupported JOIN rejection before reader creation, missing table, explicit snapshot, duplicate
identity, overload, malformed request, and real post-header reader failure. Timeout and
client-disconnect HTTP tests use deterministic executor handles to prove handle cancellation and
registry release; Task 7 separately proves real Paimon reader closure for those terminal paths.

- [ ] **Step 2: Run the integration test and verify the stub route is insufficient**

Run: `sbt "testOnly com.company.paimon.queryserver.http.QueryServiceIT"`

Expected: FAIL because routes are not wired to the real planner/executor.

- [ ] **Step 3: Wire the pipeline and stable error mapping**

Map errors detected before response streaming to statuses without leaking causes:

```text
400 INVALID_SQL, UNSUPPORTED_SQL, UNSUPPORTED_TYPE
404 TABLE_NOT_FOUND, SNAPSHOT_NOT_FOUND
409 duplicate QueryIdentity
413 INVALID_REQUEST for an oversized HTTP request envelope
422 SCAN_LIMIT_EXCEEDED
429 OVERLOADED
503 CATALOG_UNAVAILABLE
504 TIMEOUT
500 INTERNAL_EXECUTION_ERROR
```

Every error body is `QueryError(code,safeMessage,correlationId)`. Log stack traces only with the correlation ID. Consume or discard every rejected request/response entity as required by Pekko HTTP streaming semantics.

The production HTTP envelope limit and SQL planner limit are both 64 KiB. The envelope includes
JSON and therefore rejects an oversized SQL request first as `413 INVALID_REQUEST`; HTTP cannot
reach a `413 INVALID_SQL` branch under these limits. A direct planner `INVALID_SQL` remains 400.

Retain `QueryRegistry` through shutdown. HTTP unbind precedes a one-way registry drain, which rejects
new reservations, cancels every current handle, awaits memoized reader/opening cleanup, records
failures safely, and atomically allows catalog closure only after drain completes successfully or
terminally unsuccessfully. The timed `service-stop` phase never invokes `Catalog.close`. After the
actor system has fully terminated, lifecycle completion synchronously closes catalogs exactly once
when allowed and waits for that close before returning or exiting. If the nine-second drain deadline
expires while cleanup is still pending, report the fixed timeout and permanently skip catalog close
so active/opening readers cannot race it; process termination reclaims remaining resources.
Service-owned `reference.conf` defaults give both Pekko phases 15-second budgets, covering only the
ten-second HTTP termination and nine-second drain deadlines even when external config replaces
`application.conf`. Invalid configuration, initialization failure, and bind failure exit nonzero
after lifecycle cleanup; handled SIGTERM waits for ordinary catalog close and exits zero. Package
exactly one SLF4J 2.0-compatible provider and verify its assembly service entry.

After a 200 response has started, timeout or reader failure terminates the entity stream because HTTP status can no longer change. The Gateway maps that failed stream to TIMEOUT or FAILED and removes the temporary result.

- [ ] **Step 4: Run all query-service checks**

Run: `sbt clean test assembly verifyAssemblyContents`

Expected: PASS, executable JAR produced, and exactly one approved SLF4J provider verified.

- [ ] **Step 5: Smoke-start with an external config file**

Run:

```bash
java -Dconfig.file=/absolute/test/application-prod.conf -jar target/scala-2.13/pekko-query-server-assembly-1.0.0.jar
```

Expected: `/health/live` and `/health/ready` return 200; changing the external warehouse/port takes
effect without rebuilding the JAR; handled SIGTERM returns zero. Missing external config, zero
catalogs, and occupied port each return nonzero after cleanup, and no SLF4J NOP-provider warning is
printed.

- [ ] **Step 6: Review and checkpoint**

Generate the scoped Task 8 working-tree review package after `git diff --check`. Do not stage or
commit under the current task authority.

---

### Task 9: Add the asynchronous Gateway Pekko backend and atomic result publication

**Files:**
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/pekko/PekkoQueryProtocol.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/pekko/PekkoResultPublisher.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/pekko/PekkoQueryExecutionBackend.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/pekko/PekkoStatusRecovery.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/GatewayRuntimeConfiguration.java`
- Modify: `gateway-api/src/main/resources/application.yml`
- Modify: `gateway-api/src/test/resources/application.yml`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/pekko/PekkoQueryProtocolTest.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/pekko/PekkoResultPublisherTest.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/pekko/PekkoQueryExecutionBackendTest.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/pekko/PekkoStatusRecoveryTest.java`

**Interfaces:**
- Consumes: `QueryExecutionEventService`, `QueryExecutionRouter`, version 1 internal HTTP API, and `ResultPathFactory`.
- Produces: `QueryExecutionBackend` of type PEKKO that returns from `submit` without blocking the public submission request.

- [ ] **Step 1: Write protocol and async lifecycle tests with WireMock**

Assert the exact JSON request fields, service URI, internal auth header, timeout, 200 streaming, typed non-200 errors, disconnect, cancellation DELETE, duplicate cancel, and active request cleanup. Verify `submit` returns before a delayed response body finishes.

```java
backend.submit(job, resultPrefix, token);
verify(events, timeout(1_000)).apply(argThat(callback -> callback.status() == QueryStatus.RUNNING));
verify(events, timeout(5_000)).apply(argThat(callback ->
        callback.status() == QueryStatus.FINISHED
                && callback.resultPath().toString().endsWith("/data.json")));
```

- [ ] **Step 2: Write result publisher safety tests**

Assert exact issued prefix, no symlink traversal, `.part` temporary file, maximum byte cap, SHA-compatible final bytes, atomic move, cleanup after cancellation/failure, and no overwrite of an already published result.

- [ ] **Step 3: Run focused tests and verify missing backend failure**

Run: `mvn -q -Dtest='com.company.paimon.gateway.pekko.*' test`

Expected: FAIL at compilation.

- [ ] **Step 4: Implement protocol, streaming publication, and async event delivery**

Use Java 17 `HttpClient.sendAsync(..., BodyHandlers.ofInputStream())`. On accepted response headers, apply RUNNING. Copy the `InputStream` on a bounded executor into a temporary file under the exact issued prefix, enforcing a configured 2 MiB preview-byte cap. On successful EOF, atomically move to `data.json` and apply FINISHED with format JSON. Map 504 to TIMEOUT, cancellation to CANCELLED, and other failures to FAILED. Always close the stream and delete the temporary file.

Do not use `BodyHandlers.ofString`, `readAllBytes`, or a byte-array accumulator.

- [ ] **Step 5: Implement cancellation and restart recovery**

Keep active `CompletableFuture`/stream handles keyed by `queryId:attempt`. Cancellation cancels the local copy, sends idempotent DELETE, then lets the existing cleanup path revoke/delete result data. `PekkoStatusRecovery` claims only PEKKO SUBMITTED/RUNNING jobs left from a previous Gateway process and applies deterministic FAILED terminal events; the query server cancels work when the abandoned HTTP entity disconnects.

- [ ] **Step 6: Register configuration with a safe fallback**

```yaml
gateway:
  execution:
    preview-backend: ${GATEWAY_PREVIEW_BACKEND:flink}
pekko-query:
  base-url: ${PEKKO_QUERY_BASE_URL:http://localhost:8091}
  service-token: ${PEKKO_QUERY_SERVICE_TOKEN:}
  timeout: ${PEKKO_QUERY_TIMEOUT:30s}
  max-result-bytes: ${PEKKO_QUERY_MAX_RESULT_BYTES:2097152}
```

Production bean creation rejects PEKKO routing when the base URL is non-absolute or the service token is blank. Test configuration remains FLINK unless a Pekko test explicitly opts in.

- [ ] **Step 7: Run focused and full Gateway suites**

Run: `mvn -q -Dtest='com.company.paimon.gateway.pekko.*' test && mvn -q test`

Expected: PASS with no public API changes.

- [ ] **Step 8: Review and checkpoint**

Authorized commit: `feat: add pekko preview execution backend` after `git diff --check`.

---

### Task 10: End-to-end routing, deployment, and documentation

**Files:**
- Create: `pekko-query-server/Dockerfile`
- Modify: `infra/docker-compose.yml`
- Create: `infra/k8s/pekko-query-server.yaml`
- Modify: `infra/k8s/configmap.yaml`
- Modify: `infra/k8s/kustomization.yaml`
- Modify: `infra/k8s/network-policies.yaml`
- Modify: `infra/scripts/verify-deployment.sh`
- Create: `infra/e2e/pekko-preview.sh`
- Modify: `infra/e2e/full-stack-smoke.sh`
- Modify: `gateway-api/src/test/java/com/company/paimon/gateway/e2e/FullProjectAcceptanceIT.java`
- Modify: `docs/design/02-target-architecture.md`
- Modify: `docs/design/03-query-contracts-and-routing.md`
- Modify: `docs/design/05-execution-control-plane.md`
- Modify: `docs/design/06-results-state-reliability.md`
- Modify: `docs/design/07-deployment-operations.md`
- Modify: `docs/CONFIGURATION.md`
- Modify: `docs/DEPLOYMENT.md`
- Modify: `docs/OPERATIONS.md`
- Modify: `docs/API.md`
- Modify: `docs/README.md`
- Modify: `readme.md`

**Interfaces:**
- Consumes: completed Gateway and query-service JARs.
- Produces: local and Kubernetes deployment with reversible PREVIEW routing and current architecture documentation.

- [ ] **Step 1: Add a no-Flink Pekko preview acceptance test**

The script starts PostgreSQL, Gateway, Pekko Query Server, and a filesystem Paimon fixture; it intentionally does not start Kubernetes or Flink. It submits a supported PREVIEW through the public API, polls FINISHED, downloads JSON, and compares columns/types/rows/truncated. It then verifies JOIN rejection, cancellation cleanup, and service-restart failure.

- [ ] **Step 2: Run the acceptance test before deployment wiring**

Run: `bash infra/e2e/pekko-preview.sh`

Expected: FAIL because the service image/config is not wired.

- [ ] **Step 3: Add container and deployment wiring**

The query-service container runs non-root, mounts external `application-prod.conf`, exposes only 8091 internally, and mounts the Paimon warehouse/filesystem credentials but not the result volume. Gateway owns result publication. Network policy allows Gateway -> query service and query service -> catalog/warehouse endpoints only.

Compose sets `GATEWAY_PREVIEW_BACKEND=pekko`, a test-only service token, and a shared local warehouse fixture. Kubernetes base keeps PREVIEW on FLINK until an environment overlay supplies the Pekko service token and explicitly switches routing.

- [ ] **Step 4: Update architecture and operation documents**

Document both data-flow and layered diagrams, supported SQL matrix, backend persistence, configuration keys, external JAR configuration, health checks, cancellation, error codes, rollback (`preview-backend: flink`), capacity limits, and the fact that EXPORT still requires Flink. Preserve the existing README edits and reconcile them with the new architecture instead of overwriting them.

- [ ] **Step 5: Run deployment and end-to-end checks**

Run:

```bash
bash infra/scripts/verify-deployment.sh
bash infra/e2e/full-stack-smoke.sh
bash infra/e2e/pekko-preview.sh
```

Expected: all PASS. If Docker/Kubernetes prerequisites are unavailable, mark the specific gate `external_blocked`; do not substitute a unit test for end-to-end evidence.

- [ ] **Step 6: Run all project test suites and build artifacts**

Run:

```bash
(cd gateway-api && mvn -q clean test package)
(cd query-runner && mvn -q clean test package)
(cd pekko-query-server && sbt clean test assembly)
(cd web && npm test -- --run && npm run build)
```

Expected: all suites PASS; Gateway, Runner, Pekko assembly JAR, and Web build artifacts exist.

- [ ] **Step 7: Run final static checks and inspect the complete diff**

Run:

```bash
git diff --check
git status --short
git diff --stat
rg -n "T[D]O|T[B]D|FIX[M]E|PLACEHOLD[E]R" gateway-api pekko-query-server infra docs readme.md
```

Expected: no whitespace errors, no implementation placeholders, no changes in the external `pekko-reference` repository, and only task-scoped files in the diff.

- [ ] **Step 8: Write the evidence report**

Create `docs/reports/2026-08-29-pekko-paimon-sql-engine.md` listing exact commands, pass/fail counts, generated artifacts, end-to-end results, unverified external gates, and remaining limitations: single-node, no JOIN/aggregate/order/export, and no distributed recovery.

- [ ] **Step 9: Final review and authorized commit**

Stage only the files listed in this plan, including the approved design, this plan, the existing README update, implementation, tests, deployment, and evidence report.

Authorized commit command:

```bash
git commit -m "feat: add pekko paimon preview engine"
```

Do not push until the user separately authorizes push for this implementation.

---

## Completion Contract

Do not call the project complete unless the evidence report demonstrates all acceptance criteria from the design:

- supported PREVIEW runs through the public Gateway without Flink/Kubernetes;
- selected-snapshot rows and types match real Paimon fixture data;
- unsupported operators fail before split creation;
- backpressure and bounded-memory behavior are tested;
- timeout, cancellation, split, row, parallelism, concurrency, and result-byte limits are enforced;
- partial output is never published;
- Flink fallback and all existing APIs/tests remain working;
- executable JAR uses external configuration;
- `pekko-reference` remains untouched.

Any missing runtime or end-to-end prerequisite is reported as `evidence_incomplete` or `external_blocked`; it is not silently upgraded to a completion claim.
