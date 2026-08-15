# Paimon Gateway MVP Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a safe, observable Paimon query gateway that supports authorized metadata browsing, bounded previews, asynchronous exports, and auditable lifecycle management.

**Architecture:** Implement `gateway-api` as a Spring Boot modular monolith and `query-runner` as an independent Flink Java job. The API owns policy, Query Job state and result authorization; QueryRunner receives only server-issued task descriptors, obtains Catalog properties from Gravitino, then writes results and emits idempotent completion events.

**Tech Stack:** Java 17, Spring Boot 3.2.x, PostgreSQL, Redis, JSqlParser, Fabric8 Kubernetes Client, Apache Flink, Apache Paimon, Apache Gravitino, MinIO/S3, Testcontainers, Vue 3 (after API stabilization).

## Global Constraints

- Java version is 17; do not add a second runtime language for backend services.
- Only `SELECT`/`SHOW`/`DESCRIBE` are executable user statements; only one statement per job.
- Gateway generates object-storage paths and Kubernetes resource names; clients cannot supply them.
- Every status change is idempotent on `(queryId, attempt, eventId)` and terminal states never regress.
- Preview defaults to `LIMIT 100`, caps at 1,000, and has a 30-second timeout; Export is asynchronous and defaults to 30 minutes.
- No new Maven module is introduced until the modular-monolith boundary proves insufficient.

---

### Task 1: Bootstrap the modular-monolith contract

**Files:**
- Create: `gateway-api/pom.xml`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/GatewayApplication.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/common/ApiResponse.java`
- Create: `gateway-api/src/main/resources/application.yml`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/GatewayApplicationTest.java`

**Consumes:** Java 17 and the global constraints.

**Produces:** Spring Boot application with `GET /actuator/health` and a stable `ApiResponse<T>` envelope.

- [ ] **Step 1: Write the failing application-context test**

```java
@SpringBootTest
class GatewayApplicationTest {
  @Test void contextLoads() {}
}
```

- [ ] **Step 2: Run the test to verify the project has no application yet**

Run: `mvn -f gateway-api/pom.xml test -Dtest=GatewayApplicationTest`

Expected: FAIL because the POM and application class do not exist.

- [ ] **Step 3: Create the smallest Spring Boot application and health configuration**

```java
@SpringBootApplication
public class GatewayApplication {
  public static void main(String[] args) {
    SpringApplication.run(GatewayApplication.class, args);
  }
}
```

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info
```

- [ ] **Step 4: Run the test and health endpoint smoke test**

Run: `mvn -f gateway-api/pom.xml test -Dtest=GatewayApplicationTest`

Expected: PASS.

- [ ] **Step 5: Commit the bootstrap**

```bash
git add gateway-api
git commit -m "feat: bootstrap gateway api"
```

### Task 2: Persist Query Job state and enforce transitions

**Files:**
- Create: `gateway-api/src/main/resources/db/migration/V1__query_job.sql`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/job/QueryStatus.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/job/QueryJob.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/job/QueryJobStateMachine.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/job/QueryJobStateMachineTest.java`

**Consumes:** `ApiResponse<T>` from Task 1.

**Produces:** `transition(QueryStatus from, QueryStatus to)` which rejects terminal-state regressions.

- [ ] **Step 1: Write failing transition tests**

```java
@Test void allowsAnalyzingToSubmitted() {
  assertThat(machine.canTransition(ANALYZING, SUBMITTED)).isTrue();
}
@Test void rejectsFinishedToRunning() {
  assertThat(machine.canTransition(FINISHED, RUNNING)).isFalse();
}
```

- [ ] **Step 2: Run the tests**

Run: `mvn -f gateway-api/pom.xml test -Dtest=QueryJobStateMachineTest`

Expected: FAIL because statuses and state machine are absent.

- [ ] **Step 3: Implement the enum and transition map**

```java
enum QueryStatus { CREATED, ANALYZING, REJECTED, SUBMITTED, RUNNING, FINISHED, FAILED, CANCELLED, TIMEOUT, CLEANED }
```

Permit only the transitions documented in `docs/design/03-query-contracts-and-routing.md`; make `FINISHED`, `FAILED`, `CANCELLED`, and `TIMEOUT` terminal except for transition to `CLEANED`.

- [ ] **Step 4: Add the Flyway table and rerun the focused test**

The migration must include `query_id`, `attempt`, `status`, `intent`, `requester_id`, `tenant_id`, `policy_snapshot`, `cr_name`, timestamps, and a unique `(query_id, attempt)` constraint.

Run: `mvn -f gateway-api/pom.xml test -Dtest=QueryJobStateMachineTest`

Expected: PASS.

- [ ] **Step 5: Commit the lifecycle foundation**

```bash
git add gateway-api
git commit -m "feat: add query job state machine"
```

### Task 3: Build SQL parsing, authorization inputs, and risk decisions

**Files:**
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/sql/SqlAnalysis.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/sql/SqlAnalyzer.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/sql/PreviewSqlRewriter.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/policy/TablePolicy.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/sql/SqlAnalyzerTest.java`

**Consumes:** `QueryStatus` from Task 2.

**Produces:** `SqlAnalysis analyze(String sql, QueryIntent intent, List<TablePolicy> policies)` with `allowed`, `rejectionReasons`, `referencedTables`, and `rewrittenSql`.

- [ ] **Step 1: Write failing security tests**

```java
@Test void rejectsMultiStatementSql() {}
@Test void rejectsDeleteStatement() {}
@Test void previewWithoutLimitGetsLimit100() {}
@Test void rejectsLargeTableWithoutRequiredPartitionPredicate() {}
```

- [ ] **Step 2: Run them before implementation**

Run: `mvn -f gateway-api/pom.xml test -Dtest=SqlAnalyzerTest`

Expected: FAIL because `SqlAnalyzer` does not exist.

- [ ] **Step 3: Implement AST-based analysis**

Use JSqlParser. Reject a parse tree containing more than one statement or a statement other than `SELECT`, `SHOW`, or `DESCRIBE`. Extract qualified table identifiers; apply table policies before setting `allowed=true`. Add `LIMIT 100` only after approval and only for Preview.

- [ ] **Step 4: Run the tests**

Run: `mvn -f gateway-api/pom.xml test -Dtest=SqlAnalyzerTest`

Expected: PASS, including a test that verifies user input never becomes a storage path.

- [ ] **Step 5: Commit the SQL gate**

```bash
git add gateway-api
git commit -m "feat: add sql risk analysis"
```

### Task 4: Deliver authorized static metadata through Gravitino

**Files:**
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/metadata/GravitinoClient.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/metadata/MetadataService.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/metadata/MetadataController.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/metadata/MetadataServiceTest.java`

**Consumes:** resource policy scope from Task 3.

**Produces:** `GET /api/metadata/catalogs`, `GET /api/metadata/{catalog}/schemas`, and `GET /api/metadata/{catalog}/{schema}/tables` that return only authorized resources.

- [ ] **Step 1: Write a WireMock-backed failing authorization test**

```java
@Test void filtersCatalogResponseToAllowedResources() {}
@Test void never_returnsCatalogPropertiesToTheBrowser() {}
```

- [ ] **Step 2: Run focused tests**

Run: `mvn -f gateway-api/pom.xml test -Dtest=MetadataServiceTest`

Expected: FAIL because no Gravitino adapter exists.

- [ ] **Step 3: Implement the adapter and cache boundary**

Map Gravitino DTOs to API DTOs; do not expose credentials or raw Catalog properties. Cache only filtered, tenant-scoped representations, not global mutable results.

- [ ] **Step 4: Verify tests**

Run: `mvn -f gateway-api/pom.xml test -Dtest=MetadataServiceTest`

Expected: PASS.

- [ ] **Step 5: Commit trusted metadata**

```bash
git add gateway-api
git commit -m "feat: add authorized gravitino metadata"
```

### Task 5: Create asynchronous Query submission and idempotent callbacks

**Files:**
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/job/QuerySubmissionService.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/job/QueryController.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/job/RunnerCallbackController.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/result/ResultPathFactory.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/job/QuerySubmissionServiceTest.java`

**Consumes:** Tasks 2-3.

**Produces:** `POST /api/queries` returns `202` and `queryId`; `POST /internal/query-events` applies a valid event once.

- [ ] **Step 1: Write failing submission tests**

```java
@Test void acceptedPreviewCreatesAnalyzingThenSubmittedJob() {}
@Test void sameIdempotencyKeyReturnsExistingJob() {}
@Test void duplicateFinishedCallbackDoesNotCreateSecondResult() {}
```

- [ ] **Step 2: Run the tests**

Run: `mvn -f gateway-api/pom.xml test -Dtest=QuerySubmissionServiceTest`

Expected: FAIL because submission and callbacks do not exist.

- [ ] **Step 3: Implement server-owned paths and event identity**

Generate paths as `queries/{tenantId}/{queryId}/{attempt}/`; persist the policy snapshot; call a `FlinkJobGateway` interface only after the database transaction commits. Require callback fields `queryId`, `attempt`, `eventId`, `status`, and a signed Job Token.

- [ ] **Step 4: Verify focused tests**

Run: `mvn -f gateway-api/pom.xml test -Dtest=QuerySubmissionServiceTest`

Expected: PASS.

- [ ] **Step 5: Commit asynchronous task submission**

```bash
git add gateway-api
git commit -m "feat: add asynchronous query submission"
```

### Task 6: Build and test the QueryRunner preview vertical slice

**Files:**
- Create: `query-runner/pom.xml`
- Create: `query-runner/src/main/java/com/company/paimon/runner/QueryRunner.java`
- Create: `query-runner/src/main/java/com/company/paimon/runner/TaskDescriptorClient.java`
- Create: `query-runner/src/main/java/com/company/paimon/runner/PreviewResultWriter.java`
- Test: `query-runner/src/test/java/com/company/paimon/runner/PreviewResultWriterTest.java`

**Consumes:** a submitted Preview job descriptor from Task 5 and Catalog properties from Gravitino.

**Produces:** bounded JSON output and an idempotent `FINISHED` or `FAILED` callback.

- [ ] **Step 1: Write failing bounded-result tests**

```java
@Test void writesNoMoreThanConfiguredMaxRows() {}
@Test void marksTruncatedWhenAdditionalRowsExist() {}
```

- [ ] **Step 2: Run focused tests**

Run: `mvn -f query-runner/pom.xml test -Dtest=PreviewResultWriterTest`

Expected: FAIL because QueryRunner does not exist.

- [ ] **Step 3: Implement two explicit execution paths**

For Preview, process `TableResult` with a bounded iterator and write JSON with `columns`, `types`, `rows`, and `truncated`. Do not assign `executeSql()` to `Table`; that API returns `TableResult`. Read only the server-issued descriptor and register Catalog properties loaded from Gravitino.

- [ ] **Step 4: Run the focused tests and package the jar**

Run: `mvn -f query-runner/pom.xml test -Dtest=PreviewResultWriterTest && mvn -f query-runner/pom.xml package -DskipTests`

Expected: PASS and a runnable fat jar.

- [ ] **Step 5: Commit QueryRunner preview support**

```bash
git add query-runner
git commit -m "feat: add flink query runner preview"
```

### Task 7: Integrate Flink CR orchestration, cancellation, and reconciliation

**Files:**
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/flink/FlinkJobGateway.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/flink/Fabric8FlinkJobGateway.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/flink/FlinkStatusReconciler.java`
- Create: `infra/flink/session-cluster.yaml`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/flink/FlinkStatusReconcilerTest.java`

**Consumes:** submitted jobs from Task 5 and QueryRunner artifact from Task 6.

**Produces:** labeled `FlinkSessionJob` CRs, cancel requests, and reconciliation of lost callbacks.

- [ ] **Step 1: Write failing reconciliation tests**

```java
@Test void mapsFlinkFinishedToFinishedOnce() {}
@Test void mapsExceededDeadlineToTimeout() {}
@Test void ignoresStatusFromAnotherAttempt() {}
```

- [ ] **Step 2: Run the tests**

Run: `mvn -f gateway-api/pom.xml test -Dtest=FlinkStatusReconcilerTest`

Expected: FAIL because the CR adapter is absent.

- [ ] **Step 3: Implement CR labels and status mapping**

Every CR must have `app.kubernetes.io/managed-by=paimon-gateway`, `gateway/query-id`, and `gateway/attempt`. Map only observed CR terminal states through the Task 2 state machine; cancellation must delete the CR and wait for reconciler confirmation.

- [ ] **Step 4: Run unit tests and a disposable-cluster smoke test**

Run: `mvn -f gateway-api/pom.xml test -Dtest=FlinkStatusReconcilerTest`

Expected: PASS. In a non-production Kubernetes namespace, submit one Session Job and observe `SUBMITTED → RUNNING → FINISHED`.

- [ ] **Step 5: Commit operator orchestration**

```bash
git add gateway-api infra
git commit -m "feat: orchestrate flink query jobs"
```

### Task 8: Add Export, result authorization, and end-to-end acceptance

**Files:**
- Create: `query-runner/src/main/java/com/company/paimon/runner/ExportResultWriter.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/result/ResultAccessService.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/job/QueryCleanupService.java`
- Create: `gateway-api/src/test/java/com/company/paimon/gateway/e2e/QueryLifecycleIT.java`
- Create: `infra/e2e/preview-export-cancel.sh`

**Consumes:** Tasks 5-7.

**Produces:** asynchronous CSV/Parquet export, short-lived authorized download URLs, cleanup, and a repeatable MVP acceptance script.

- [ ] **Step 1: Write failing lifecycle integration tests**

```java
@Test void exportReturns202ThenProducesAuthorizedDownload() {}
@Test void cancelledExportHasNoDownloadableResult() {}
@Test void expiredResultIsRejected() {}
```

- [ ] **Step 2: Run the integration suite**

Run: `mvn -f gateway-api/pom.xml verify -Dtest=QueryLifecycleIT`

Expected: FAIL before Export and result access exist.

- [ ] **Step 3: Implement export as a file-system sink and secure access**

Use a dedicated Application Job for Export. Persist size, checksum and expiry only after output validation. Generate a short-lived signed URL or stream through Gateway after a fresh tenant/owner authorization check. Cleanup must delete the CR and the exact task prefix only.

- [ ] **Step 4: Run all unit and integration tests plus the acceptance script**

Run: `mvn -f gateway-api/pom.xml test && mvn -f query-runner/pom.xml test && infra/e2e/preview-export-cancel.sh`

Expected: Preview, Export, rejection, cancel, duplicate callback and cleanup scenarios all PASS.

- [ ] **Step 5: Commit the MVP vertical slice**

```bash
git add gateway-api query-runner infra
git commit -m "feat: complete paimon query gateway mvp"
```

## Plan Self-Review

- **Spec coverage:** Tasks 1-2 establish runtime and lifecycle; Task 3 implements the core security gate; Task 4 covers Gravitino metadata; Tasks 5-7 create the Preview execution path and recovery; Task 8 adds Export, secure result access and end-to-end acceptance. Frontend work intentionally follows API acceptance and is not a blocker for the backend MVP.
- **Completeness scan:** Each task names exact paths, interfaces, test command and expected result.
- **Type consistency:** `queryId`, `attempt`, `QueryStatus`, `QueryIntent`, server-owned result paths and callback `eventId` are consistently used throughout the plan.
