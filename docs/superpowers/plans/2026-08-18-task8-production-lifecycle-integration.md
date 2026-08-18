# Task8 Production Lifecycle Integration Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Integrate Task8's Flink submission, runtime descriptor, shared result storage, durable result access, cleanup, and lifecycle APIs into one production Spring path.

**Architecture:** A production configuration wires one Fabric8 gateway and one absolute result URI contract. Runner terminal callbacks feed durable JDBC result metadata, while signed download and cancellation endpoints always re-check persisted authorization/revocation state.

**Tech Stack:** Java 17, Spring Boot 3.2, Fabric8 Kubernetes Client 6.13, Spring JDBC, Flyway, PostgreSQL/H2 tests, Flink 1.19, JUnit 5.

**Spec:** `docs/superpowers/specs/2026-08-18-task8-production-lifecycle-integration-design.md`

## Global Constraints

- Treat all Task8 fixes as one tightly coupled delivery; do not dispatch subagents or publish partial commits.
- Run every Maven command with `/Users/xujiawei/Library/Java/JavaVirtualMachines/ms-17.0.14/Contents/Home` as `JAVA_HOME`.
- Preserve pre-existing untracked `gateway-api/target/` and `query-runner/target/` directories.
- Do not claim live Kubernetes verification.

---

### Task 1: Runtime protocol and real Fabric8 Spring wiring

**Files:**
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/RuntimeDescriptor.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/RuntimeDescriptorSettings.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/QuerySubmissionService.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/flink/Fabric8FlinkJobGateway.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/GatewayRuntimeConfiguration.java`
- Modify: `query-runner/src/main/java/com/company/paimon/runner/TaskDescriptorClient.java`
- Modify: `query-runner/src/main/java/com/company/paimon/runner/QueryRunner.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/job/QuerySubmissionServiceTest.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/flink/ExportApplicationJobTest.java`
- Test: `query-runner/src/test/java/com/company/paimon/runner/TaskDescriptorClientTest.java`

**Interfaces:**
- Produces: `RuntimeDescriptor` with `intent()`, `metalake()`, `exportFormat()`, and absolute `resultPath()`; production `FlinkJobGateway` bean is `Fabric8FlinkJobGateway`.
- Consumes: configured Gateway URL, namespace, shared result settings, and job token secret.

- [ ] Add failing Gateway tests for descriptor parity, absolute result URI, ApplicationJob storage mount, and real Spring gateway type.
- [ ] Run focused Gateway tests and confirm failures name missing fields/wiring.
- [ ] Add failing Runner test that makes descriptor fetch return invalid JSON and asserts a FAILED callback containing query identity and token.
- [ ] Run the focused Runner test and confirm no callback is currently sent.
- [ ] Implement the descriptor fields, failure callback context, unified gateway interface, and production Spring configuration.
- [ ] Run all Task 1 focused tests until green.

### Task 2: Durable result metadata and shared storage

**Files:**
- Modify: `gateway-api/pom.xml`
- Create: `gateway-api/src/main/resources/db/migration/V2__query_result_lifecycle.sql`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/result/QueryResultRepository.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/result/JdbcQueryResultRepository.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/result/ResultPathFactory.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/result/ResultAccessService.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/QueryCallback.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/QuerySubmissionService.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/result/JdbcResultAccessServiceTest.java`

**Interfaces:**
- Produces: repository operations `save(ResultRecord)`, `findCurrent(UUID,int,Instant)`, and `revoke(UUID,int,Instant)`; `ResultAccessService.recordCompleted(QueryJob, URI, String)`.
- Consumes: FINISHED callback `resultPath` and `resultFormat`, configured base result URI, JDBC datasource, and signing/download settings.

- [ ] Add V2 migration and failing H2/Flyway integration tests for metadata persistence across service instances, durable revocation, expiry, and expected-prefix validation.
- [ ] Run the repository/result tests and confirm missing schema/repository failures.
- [ ] Implement JDBC persistence, absolute URI path validation, checksumming, and callback-driven recording.
- [ ] Run focused persistence and callback tests until green.

### Task 3: Cleanup ordering and lifecycle APIs

**Files:**
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/QueryCleanupService.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/QueryController.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/result/ResultDownloadController.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/job/QueryCleanupServiceTest.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/job/QueryControllerMvcTest.java`

**Interfaces:**
- Produces: `POST /api/queries/{queryId}/cancel`, `GET /api/queries/{queryId}/download`, and `GET /api/query-results/download?token=...`.
- Consumes: trusted request context, authorized job lookup, `ResultAccessService`, and `FlinkJobGateway.cancel(QueryJob)`.

- [ ] Add failing tests proving revocation precedes CR deletion and prefix deletion continues after CR failure.
- [ ] Add failing MVC tests for owner-authorized download/cancel, cross-tenant denial, and signed streaming.
- [ ] Implement ordered cleanup, authorization helpers, and both controllers.
- [ ] Run Task 3 focused tests until green.

### Task 4: Contract-level lifecycle acceptance and delivery

**Files:**
- Rewrite: `gateway-api/src/test/java/com/company/paimon/gateway/e2e/QueryLifecycleIT.java`
- Modify: `infra/e2e/preview-export-cancel.sh`
- Modify: `gateway-api/src/main/resources/application.yml`
- Create: `docs/reports/2026-08-18-task8-production-lifecycle-integration.md`

**Interfaces:**
- Consumes: public/internal HTTP contracts, Spring production service wiring, H2/Flyway, and `Fabric8FlinkJobGateway` with a mock Fabric8 server.
- Produces: repeatable JDK 17 acceptance evidence without direct query-store mutation or direct service/controller invocation.

- [ ] Add/rewrite failing Spring lifecycle tests that submit via HTTP, observe the created Flink CR, fetch the runtime descriptor, send runner callbacks, request/download a result, cancel, and verify persisted revocation/cleanup.
- [ ] Run `mvn -f gateway-api/pom.xml verify -Dtest=QueryLifecycleIT` and confirm it fails against incomplete integration.
- [ ] Complete only the configuration and test-fixture changes needed to make the contract test pass.
- [ ] Run JDK 17 Gateway tests, Runner tests, packages, and `infra/e2e/preview-export-cancel.sh`.
- [ ] Review `git diff --check`, migration contents, final diff, and working-tree scope.
- [ ] Write the report with exact commands/results and the explicit live-Kubernetes external gap.
- [ ] Commit only Task8 source, tests, migration, infra script, design, plan, and report files.
