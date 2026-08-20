package com.company.paimon.gateway.policy;

import com.company.paimon.gateway.GatewayApplication;
import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.flink.FlinkJobGateway;
import com.company.paimon.gateway.job.QueryCallback;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryJobStore;
import com.company.paimon.gateway.job.QueryStatus;
import com.company.paimon.gateway.job.QuerySubmissionService;
import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.job.TrustedRequestContextResolver;
import com.company.paimon.gateway.result.ResultPathFactory;
import com.fasterxml.jackson.databind.JsonNode;
import io.fabric8.kubernetes.client.KubernetesClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(
        classes = GatewayApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.datasource.url=jdbc:h2:mem:policy-audit-it;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "spring.datasource.username=sa",
                "spring.datasource.password=",
                "spring.flyway.enabled=true"
        })
@Import(PolicyAuditIT.TestConfig.class)
class PolicyAuditIT {

    private static Path resultRoot;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private TablePolicyService policies;

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private QueryAuditService audit;

    @Autowired
    private MutableTrustedRequestContextResolver contexts;

    @Autowired
    private QueryJobStore jobs;

    @Autowired
    private QuerySubmissionService submissions;

    @Autowired
    private ResultPathFactory resultPaths;

    @MockBean
    private KubernetesClient kubernetesClient;

    @DynamicPropertySource
    static void resultStorage(DynamicPropertyRegistry properties) throws Exception {
        if (resultRoot == null) {
            resultRoot = Files.createTempDirectory("policy-audit-it-results");
        }
        properties.add("result-storage.base-uri", () -> resultRoot.toUri().toString());
    }

    @BeforeEach
    void clearDatabase() {
        jdbc.update("DELETE FROM query_result_revocation");
        jdbc.update("DELETE FROM query_result");
        jdbc.update("DELETE FROM query_dispatch_outbox");
        jdbc.update("DELETE FROM query_submission_claim");
        jdbc.update("DELETE FROM query_job_transition_event");
        jdbc.update("DELETE FROM query_job");
        jdbc.update("DELETE FROM query_audit_event");
        jdbc.update("DELETE FROM table_policy_version");
        contexts.set(new TrustedRequestContext("tenant-a", "owner-a"));
    }

    @Test
    void flywayCreatesVersionedPolicyAndAppendOnlyAuditSchema() {
        assertThat(tableExists("TABLE_POLICY_VERSION")).isTrue();
        assertThat(tableExists("QUERY_AUDIT_EVENT")).isTrue();

        jdbc.update("""
                        INSERT INTO table_policy_version (
                            tenant_id, qualified_table, version, preview_allowed, export_allowed,
                            requires_partition_predicate, partition_keys_json, active, created_by, created_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                "tenant-a", "sales.reporting.orders", 1L, true, false, false, "[]", true,
                "owner-a", Instant.parse("2026-08-20T01:00:00Z"));

        assertThatThrownBy(() -> jdbc.update("""
                                INSERT INTO table_policy_version (
                                    tenant_id, qualified_table, version, preview_allowed, export_allowed,
                                    requires_partition_predicate, partition_keys_json, active, created_by, created_at)
                                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                """,
                        "tenant-a", "sales.reporting.orders", 1L, false, false, false, "[]", true,
                        "owner-b", Instant.parse("2026-08-20T01:01:00Z")))
                .isInstanceOf(DuplicateKeyException.class);

        jdbc.update("""
                        INSERT INTO query_audit_event (
                            tenant_id, requester_id, event_type, query_id, attempt, source_event_id,
                            sql_sha256, sql_summary, detail, created_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                "tenant-a", "owner-a", "QUERY_SUBMITTED", UUID.randomUUID(), 0, null,
                "0".repeat(64), "SELECT ?", "submitted", Instant.parse("2026-08-20T01:00:00Z"));

        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM query_audit_event", Integer.class)).isEqualTo(1);
    }

    @Test
    void v5RequiresCompleteCallbackIdentityAndScopesUniquenessToItsTuple() {
        UUID eventId = UUID.randomUUID();
        UUID firstQuery = UUID.randomUUID();
        UUID secondQuery = UUID.randomUUID();

        insertCallbackAudit(firstQuery, 0, eventId);
        insertCallbackAudit(secondQuery, 0, eventId);
        insertCallbackAudit(firstQuery, 1, eventId);

        assertThatThrownBy(() -> insertCallbackAudit(firstQuery, 0, eventId))
                .isInstanceOf(DuplicateKeyException.class);
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM query_audit_event WHERE event_type = 'QUERY_CALLBACK'",
                Integer.class)).isEqualTo(3);
        assertThatThrownBy(() -> jdbc.update("""
                                INSERT INTO query_audit_event (
                                    tenant_id, requester_id, event_type, query_id, attempt, callback_event_id,
                                    sql_sha256, sql_summary, detail, created_at)
                                VALUES (?, ?, 'QUERY_CALLBACK', ?, NULL, ?, ?, ?, ?, ?)
                                """,
                        "tenant-a", "owner-a", UUID.randomUUID(), UUID.randomUUID(),
                        "0".repeat(64), "SELECT ?", "RUNNING:ACCEPTED",
                        Instant.parse("2026-08-20T01:00:00Z")))
                .isInstanceOf(DataIntegrityViolationException.class);
        assertThatThrownBy(() -> jdbc.update("""
                                INSERT INTO query_audit_event (
                                    tenant_id, requester_id, event_type, query_id, attempt, callback_event_id,
                                    sql_sha256, sql_summary, detail, created_at)
                                VALUES (?, ?, 'QUERY_CALLBACK', NULL, NULL, ?, ?, ?, ?, ?)
                                """,
                        "tenant-a", "owner-a", UUID.randomUUID(),
                        "0".repeat(64), "SELECT ?", "RUNNING:ACCEPTED",
                        Instant.parse("2026-08-20T01:00:00Z")))
                .isInstanceOf(DataIntegrityViolationException.class);
        assertThatThrownBy(() -> jdbc.update("""
                                INSERT INTO query_audit_event (
                                    tenant_id, requester_id, event_type, query_id, attempt, callback_event_id,
                                    sql_sha256, sql_summary, detail, created_at)
                                VALUES (?, ?, 'QUERY_DOWNLOAD', ?, ?, ?, ?, ?, ?, ?)
                                """,
                        "tenant-a", "owner-a", UUID.randomUUID(), 0, UUID.randomUUID(),
                        "0".repeat(64), "SELECT ?", "SUCCESS",
                        Instant.parse("2026-08-20T01:00:00Z")))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    void callbackAuditApiUsesQueryAttemptEventTupleAndReusedEventIdsRemainIndependent() {
        UUID sharedEventId = UUID.randomUUID();
        UUID firstQueryId = UUID.randomUUID();
        QueryJob firstAttempt = auditJob(firstQueryId, 0);
        QueryJob secondJob = auditJob(UUID.randomUUID(), 0);
        QueryJob retryAttempt = auditJob(firstQueryId, 1);
        for (QueryJob job : List.of(firstAttempt, secondJob, retryAttempt)) {
            audit.recordSubmitted(job, "SELECT id FROM orders WHERE secret = 'tuple-secret'");
            audit.recordCallback(
                    job,
                    new QueryCallback(job.queryId(), job.attempt(), sharedEventId, QueryStatus.RUNNING, "job-token"),
                    true);
        }
        audit.recordCallback(
                firstAttempt,
                new QueryCallback(firstQueryId, 0, sharedEventId, QueryStatus.RUNNING, "job-token"),
                false);

        ResponseEntity<JsonNode> response = rest.getForEntity(
                "/api/audit?eventType=QUERY_CALLBACK&limit=100", JsonNode.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).hasSize(3);
        assertThat(response.getBody()).anySatisfy(event -> {
            assertThat(event.path("queryId").asText()).isEqualTo(firstQueryId.toString());
            assertThat(event.path("attempt").asInt(-1)).isZero();
        });
        assertThat(response.getBody()).anySatisfy(event -> {
            assertThat(event.path("queryId").asText()).isEqualTo(firstQueryId.toString());
            assertThat(event.path("attempt").asInt(-1)).isEqualTo(1);
        });
    }

    @Test
    void callbackEventIdEqualToQueryIdDoesNotCollideWithSubmittedAuditIdentity() {
        QueryJob job = auditJob(UUID.randomUUID(), 0);
        audit.recordSubmitted(job, "SELECT id FROM orders");

        audit.recordCallback(
                job,
                new QueryCallback(job.queryId(), job.attempt(), job.queryId(), QueryStatus.RUNNING, "job-token"),
                true);

        assertThat(audit.find("tenant-a", QueryAuditService.EventType.QUERY_SUBMITTED, job.queryId(), 100))
                .hasSize(1);
        assertThat(audit.find("tenant-a", QueryAuditService.EventType.QUERY_CALLBACK, job.queryId(), 100))
                .hasSize(1);
    }

    @Test
    void policyVersionsCreateUpdateConflictAndDeleteWithoutMutatingHistory() {
        TrustedRequestContext owner = new TrustedRequestContext("tenant-a", "owner-a");
        TablePolicyService.PolicyDefinition initial = new TablePolicyService.PolicyDefinition(
                true, false, true, java.util.List.of("dt"));

        TablePolicyService.VersionedPolicy created = policies.put(
                owner, "sales", "reporting", "orders", 0, initial);

        assertThat(created).isEqualTo(new TablePolicyService.VersionedPolicy(
                "sales.reporting.orders", true, false, true, java.util.List.of("dt"), 1));
        assertThatThrownBy(() -> policies.put(
                owner,
                "sales",
                "reporting",
                "orders",
                0,
                new TablePolicyService.PolicyDefinition(true, true, false, java.util.List.of())))
                .isInstanceOf(TablePolicyService.PolicyVersionConflictException.class);

        TablePolicyService.VersionedPolicy updated = policies.put(
                owner,
                "sales",
                "reporting",
                "orders",
                1,
                new TablePolicyService.PolicyDefinition(true, true, false, java.util.List.of()));

        assertThat(updated.version()).isEqualTo(2);
        assertThat(updated.exportAllowed()).isTrue();
        assertThatThrownBy(() -> policies.delete(owner, "sales", "reporting", "orders", 1))
                .isInstanceOf(TablePolicyService.PolicyVersionConflictException.class);

        TablePolicyService.VersionedPolicy deleted = policies.delete(
                owner, "sales", "reporting", "orders", 2);

        assertThat(deleted.version()).isEqualTo(3);
        assertThat(policies.current("tenant-a")).isEmpty();
        assertThat(jdbc.queryForList("""
                        SELECT version FROM table_policy_version
                        WHERE tenant_id = 'tenant-a' AND qualified_table = 'sales.reporting.orders'
                        ORDER BY version
                        """, Long.class))
                .containsExactly(1L, 2L, 3L);
        assertThat(jdbc.queryForList("""
                        SELECT active FROM table_policy_version
                        WHERE tenant_id = 'tenant-a' AND qualified_table = 'sales.reporting.orders'
                        ORDER BY version
                        """, Boolean.class))
                .containsExactly(true, true, false);
    }

    @Test
    void currentPolicyResolutionIsIsolatedByTrustedTenant() {
        policies.put(
                new TrustedRequestContext("tenant-a", "owner-a"),
                "sales",
                "reporting",
                "orders",
                0,
                new TablePolicyService.PolicyDefinition(true, false, false, java.util.List.of()));
        policies.put(
                new TrustedRequestContext("tenant-b", "owner-b"),
                "sales",
                "reporting",
                "orders",
                0,
                new TablePolicyService.PolicyDefinition(false, true, false, java.util.List.of()));

        assertThat(policies.current("tenant-a"))
                .containsExactly(new TablePolicyService.VersionedPolicy(
                        "sales.reporting.orders", true, false, false, java.util.List.of(), 1));
        assertThat(policies.current("tenant-b"))
                .containsExactly(new TablePolicyService.VersionedPolicy(
                        "sales.reporting.orders", false, true, false, java.util.List.of(), 1));
    }

    @Test
    void concurrentPolicyCreateAllowsExactlyOneVersionWinner() throws Exception {
        TrustedRequestContext owner = new TrustedRequestContext("tenant-a", "owner-a");

        List<PolicyWriteOutcome> outcomes = concurrentPolicyWrites(() -> policies.put(
                owner,
                "sales",
                "reporting",
                "orders",
                0,
                new TablePolicyService.PolicyDefinition(true, false, false, List.of())));

        assertThat(outcomes).extracting(PolicyWriteOutcome::success).containsExactlyInAnyOrder(true, false);
        assertThat(outcomes).filteredOn(PolicyWriteOutcome::success)
                .extracting(outcome -> outcome.policy().version()).containsExactly(1L);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM table_policy_version", Integer.class)).isEqualTo(1);
    }

    @Test
    void concurrentPolicyUpdateAllowsExactlyOneVersionWinner() throws Exception {
        TrustedRequestContext owner = new TrustedRequestContext("tenant-a", "owner-a");
        policies.put(owner, "sales", "reporting", "orders", 0,
                new TablePolicyService.PolicyDefinition(true, false, false, List.of()));

        List<PolicyWriteOutcome> outcomes = concurrentPolicyWrites(() -> policies.put(
                owner,
                "sales",
                "reporting",
                "orders",
                1,
                new TablePolicyService.PolicyDefinition(true, true, false, List.of())));

        assertThat(outcomes).extracting(PolicyWriteOutcome::success).containsExactlyInAnyOrder(true, false);
        assertThat(outcomes).filteredOn(PolicyWriteOutcome::success)
                .extracting(outcome -> outcome.policy().version()).containsExactly(2L);
        assertThat(jdbc.queryForList(
                "SELECT version FROM table_policy_version ORDER BY version", Long.class)).containsExactly(1L, 2L);
    }

    @Test
    void policyApiRequiresNumericIfMatchAndEnforcesOptimisticVersions() {
        Map<String, Object> body = Map.of(
                "previewAllowed", true,
                "exportAllowed", false,
                "requiresPartitionPredicate", true,
                "partitionKeys", List.of("dt"));

        assertThat(putPolicy(null, body).getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(putPolicy("not-a-number", body).getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        ResponseEntity<JsonNode> created = putPolicy("0", body);

        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(created.getBody().path("qualifiedTable").asText()).isEqualTo("sales.reporting.orders");
        assertThat(created.getBody().path("version").asLong()).isEqualTo(1);
        assertThat(created.getBody().path("partitionKeys").get(0).asText()).isEqualTo("dt");
        assertThat(putPolicy("0", body).getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        ResponseEntity<JsonNode> updated = putPolicy("1", Map.of(
                "previewAllowed", true,
                "exportAllowed", true,
                "requiresPartitionPredicate", false,
                "partitionKeys", List.of()));

        assertThat(updated.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(updated.getBody().path("version").asLong()).isEqualTo(2);
        assertThat(updated.getBody().path("exportAllowed").asBoolean()).isTrue();
    }

    @Test
    void policyApiUsesTrustedTenantAndDeletionLeavesOnlyATombstone() {
        ResponseEntity<JsonNode> created = putPolicy("0", Map.of(
                "tenantId", "tenant-b",
                "requesterId", "forged-owner",
                "qualifiedTable", "forged.table.name",
                "previewAllowed", true,
                "exportAllowed", false,
                "requiresPartitionPredicate", false,
                "partitionKeys", List.of()));
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.OK);

        contexts.set(new TrustedRequestContext("tenant-b", "owner-b"));
        ResponseEntity<JsonNode> otherTenant = rest.getForEntity("/api/policies", JsonNode.class);
        assertThat(otherTenant.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(otherTenant.getBody().isArray()).isTrue();
        assertThat(otherTenant.getBody()).isEmpty();

        contexts.set(new TrustedRequestContext("tenant-a", "owner-a"));
        ResponseEntity<JsonNode> ownerPolicies = rest.getForEntity("/api/policies", JsonNode.class);
        assertThat(ownerPolicies.getBody()).hasSize(1);
        assertThat(ownerPolicies.getBody().get(0).path("qualifiedTable").asText())
                .isEqualTo("sales.reporting.orders");

        assertThat(deletePolicy(null).getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(deletePolicy("0").getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        ResponseEntity<JsonNode> deleted = deletePolicy("1");
        assertThat(deleted.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(deleted.getBody().path("version").asLong()).isEqualTo(2);
        assertThat(rest.getForEntity("/api/policies", JsonNode.class).getBody()).isEmpty();
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM table_policy_version WHERE tenant_id = 'tenant-a'",
                Integer.class)).isEqualTo(2);
    }

    @Test
    void auditPersistsOnlySqlHashAndLiteralMaskedSummary() {
        String sql = "SELECT * FROM sales.reporting.orders WHERE email = 'alice@example.com' "
                + "AND amount = 424242 -- super-secret-comment";

        audit.recordRejected(
                new TrustedRequestContext("tenant-a", "owner-a"),
                sql,
                "POLICY_DENIED");

        QueryAuditService.AuditEvent event = audit.find("tenant-a", null, null, 100).get(0);
        assertThat(event.eventType()).isEqualTo(QueryAuditService.EventType.QUERY_REJECTED);
        assertThat(event.sqlSha256())
                .isEqualTo("21c3451246c0240f84575004fdc666e4aeeafb6c6ab0de98d3b6c7805cd573b0");
        assertThat(event.sqlSummary())
                .isEqualTo("SELECT * FROM sales.reporting.orders WHERE email = ? AND amount = ?");
        assertThat(event.detail()).isEqualTo("POLICY_DENIED");

        String storedValues = jdbc.queryForMap("SELECT * FROM query_audit_event").values().toString();
        assertThat(storedValues)
                .doesNotContain(sql)
                .doesNotContain("alice@example.com")
                .doesNotContain("424242")
                .doesNotContain("super-secret-comment");
    }

    @Test
    void auditSummaryIsTruncatedTo256CharactersWithoutRestoringLiterals() {
        String sql = "SELECT " + "long_column_name, ".repeat(30)
                + "id FROM sales.reporting.orders WHERE token = 'browser-secret'";

        audit.recordRejected(
                new TrustedRequestContext("tenant-a", "owner-a"),
                sql,
                "MALFORMED_SQL");

        QueryAuditService.AuditEvent event = audit.find("tenant-a", null, null, 100).get(0);
        assertThat(event.sqlSummary()).hasSize(256).doesNotContain("browser-secret");
        assertThat(event.sqlSha256()).hasSize(64);
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM query_audit_event", Integer.class)).isEqualTo(1);
    }

    @Test
    void auditMasksPostgresqlEscapedAndDollarQuotedLiterals() {
        String sql = "SELECT E'prefix\\'escape-secret', $$dollar-secret$$, $tag$tag-secret$tag$";

        audit.recordRejected(
                new TrustedRequestContext("tenant-a", "owner-a"),
                sql,
                "MALFORMED_SQL");

        QueryAuditService.AuditEvent event = audit.find("tenant-a", null, null, 100).get(0);
        assertThat(event.sqlSummary())
                .isEqualTo("SELECT E?, ?, ?")
                .doesNotContain("escape-secret", "dollar-secret", "tag-secret");
        assertThat(jdbc.queryForMap("SELECT * FROM query_audit_event").values().toString())
                .doesNotContain("escape-secret", "dollar-secret", "tag-secret");
    }

    @Test
    void auditMasksNestedCommentsAndPostgresqlPrefixedNumericLiteralsInStorageAndApi() {
        String sql = "SELECT 0x736563726574, 0b1010_1111, 0o755_123, 1_234.5_6e7_8 "
                + "/* outer-secret /* nested-secret */ trailing-secret */ FROM sales.reporting.orders";

        audit.recordRejected(
                new TrustedRequestContext("tenant-a", "owner-a"),
                sql,
                "MALFORMED_SQL");

        QueryAuditService.AuditEvent stored = audit.find("tenant-a", null, null, 100).get(0);
        assertThat(stored.sqlSummary())
                .isEqualTo("SELECT ?, ?, ?, ? FROM sales.reporting.orders")
                .doesNotContain("736563726574", "1010_1111", "755_123", "1_234", "trailing-secret");
        assertThat(jdbc.queryForMap("SELECT * FROM query_audit_event").values().toString())
                .doesNotContain(sql, "736563726574", "1010_1111", "755_123", "trailing-secret");

        ResponseEntity<JsonNode> response = rest.getForEntity("/api/audit", JsonNode.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody().toString())
                .doesNotContain(sql, "736563726574", "1010_1111", "755_123", "trailing-secret");
    }

    @Test
    void auditApiFiltersWithinTrustedTenantAndHasNoMutationRoute() {
        UUID queryId = UUID.randomUUID();
        insertAuditEvent("tenant-a", "owner-a", "QUERY_SUBMITTED", queryId, 1);
        insertAuditEvent("tenant-a", "owner-a", "QUERY_REJECTED", null, 2);
        insertAuditEvent("tenant-b", "owner-b", "QUERY_SUBMITTED", queryId, 3);

        ResponseEntity<JsonNode> tenantA = rest.getForEntity(
                "/api/audit?eventType=QUERY_SUBMITTED&queryId=" + queryId + "&limit=1",
                JsonNode.class);

        assertThat(tenantA.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(tenantA.getBody()).hasSize(1);
        assertThat(tenantA.getBody().get(0).path("tenantId").asText()).isEqualTo("tenant-a");
        assertThat(tenantA.getBody().get(0).path("requesterId").asText()).isEqualTo("owner-a");
        assertThat(tenantA.getBody().get(0).path("queryId").asText()).isEqualTo(queryId.toString());

        contexts.set(new TrustedRequestContext("tenant-b", "owner-b"));
        ResponseEntity<JsonNode> tenantB = rest.getForEntity(
                "/api/audit?eventType=QUERY_SUBMITTED&queryId=" + queryId,
                JsonNode.class);
        assertThat(tenantB.getBody()).hasSize(1);
        assertThat(tenantB.getBody().get(0).path("tenantId").asText()).isEqualTo("tenant-b");

        int before = jdbc.queryForObject("SELECT COUNT(*) FROM query_audit_event", Integer.class);
        assertThat(rest.exchange("/api/audit", HttpMethod.PUT, HttpEntity.EMPTY, JsonNode.class).getStatusCode())
                .isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);
        assertThat(rest.exchange("/api/audit", HttpMethod.DELETE, HttpEntity.EMPTY, JsonNode.class).getStatusCode())
                .isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM query_audit_event", Integer.class)).isEqualTo(before);
    }

    @Test
    void auditApiAppliesDefaultAndMaximumLimits() {
        for (int index = 0; index < 501; index++) {
            insertAuditEvent("tenant-a", "owner-a", "QUERY_REJECTED", null, index);
        }

        ResponseEntity<JsonNode> defaultLimit = rest.getForEntity("/api/audit", JsonNode.class);
        ResponseEntity<JsonNode> maximumLimit = rest.getForEntity("/api/audit?limit=999", JsonNode.class);

        assertThat(defaultLimit.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(defaultLimit.getBody()).hasSize(100);
        assertThat(maximumLimit.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(maximumLimit.getBody()).hasSize(500);
        assertThat(rest.getForEntity("/api/audit?limit=0", JsonNode.class).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void querySubmissionUsesDatabasePolicyRewrittenSqlAndTrustedVersionedSnapshot() {
        policies.put(
                new TrustedRequestContext("tenant-a", "owner-a"),
                "sales",
                "reporting",
                "orders",
                0,
                new TablePolicyService.PolicyDefinition(true, false, true, List.of("dt")));
        String originalSql = "SELECT id FROM orders WHERE dt = '2026-08-20'";

        ResponseEntity<JsonNode> response = submitQuery("trusted-snapshot", Map.of(
                "tenantId", "tenant-b",
                "requesterId", "forged-owner",
                "intent", "PREVIEW",
                "policySnapshot", "{\"tenantId\":\"tenant-b\",\"version\":999}",
                "catalog", "sales",
                "schema", "reporting",
                "sql", originalSql,
                "exportFormat", "CSV"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(response.getBody().fieldNames()).toIterable().containsExactly("queryId");
        UUID queryId = UUID.fromString(response.getBody().path("queryId").asText());
        QueryJob job = jobs.find(queryId, 0);
        assertThat(job.tenantId()).isEqualTo("tenant-a");
        assertThat(job.requesterId()).isEqualTo("owner-a");
        assertThat(job.sql()).isEqualTo("SELECT id FROM orders WHERE dt = '2026-08-20' LIMIT 100");
        assertThat(job.policySnapshot()).isEqualTo("""
                {"tenantId":"tenant-a","requesterId":"owner-a","policies":[{"qualifiedTable":"sales.reporting.orders","previewAllowed":true,"exportAllowed":false,"requiresPartitionPredicate":true,"partitionKeys":["dt"],"version":1}]}""");
        assertThat(job.policySnapshot()).doesNotContain("tenant-b", "999", "forged-owner");

        List<QueryAuditService.AuditEvent> events = audit.find(
                "tenant-a", QueryAuditService.EventType.QUERY_SUBMITTED, queryId, 100);
        assertThat(events).hasSize(1);
        assertThat(events.get(0).requesterId()).isEqualTo("owner-a");
        assertThat(events.get(0).sqlSummary())
                .isEqualTo("SELECT id FROM orders WHERE dt = ?");
    }

    @Test
    void idempotencyKeyRejectsDifferentOriginalSqlWithoutChangingOriginalAudit() {
        policies.put(
                new TrustedRequestContext("tenant-a", "owner-a"),
                "sales",
                "reporting",
                "orders",
                0,
                new TablePolicyService.PolicyDefinition(true, false, false, List.of()));
        String firstSql = "SELECT id FROM orders WHERE region = 'first-secret'";
        String secondSql = "SELECT id FROM orders WHERE region = 'second-secret'";

        ResponseEntity<JsonNode> first = submitQuery("immutable-key", Map.of(
                "intent", "PREVIEW",
                "catalog", "sales",
                "schema", "reporting",
                "sql", firstSql,
                "exportFormat", "CSV"));
        ResponseEntity<JsonNode> conflict = submitQuery("immutable-key", Map.of(
                "intent", "PREVIEW",
                "catalog", "sales",
                "schema", "reporting",
                "sql", secondSql,
                "exportFormat", "CSV"));

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        List<QueryAuditService.AuditEvent> submitted = audit.find(
                "tenant-a", QueryAuditService.EventType.QUERY_SUBMITTED, null, 100);
        assertThat(submitted).hasSize(1);
        assertThat(submitted.get(0).queryId().toString()).isEqualTo(first.getBody().path("queryId").asText());
        assertThat(submitted.get(0).sqlSha256())
                .isEqualTo("63abd0589c5574db38409242d18abdf38c33e1b5fd4da071ce7dcfcaf8fc86c0");
        assertThat(submitted.get(0).sqlSummary()).doesNotContain("first-secret", "second-secret");
    }

    @Test
    void idempotencyKeyRejectsChangedServerPolicySnapshot() {
        TrustedRequestContext owner = new TrustedRequestContext("tenant-a", "owner-a");
        policies.put(
                owner,
                "sales",
                "reporting",
                "orders",
                0,
                new TablePolicyService.PolicyDefinition(true, false, false, List.of()));
        Map<String, Object> request = Map.of(
                "intent", "PREVIEW",
                "catalog", "sales",
                "schema", "reporting",
                "sql", "SELECT id FROM orders",
                "exportFormat", "CSV");

        ResponseEntity<JsonNode> first = submitQuery("policy-snapshot-key", request);
        policies.put(
                owner,
                "sales",
                "reporting",
                "orders",
                1,
                new TablePolicyService.PolicyDefinition(true, true, false, List.of()));
        ResponseEntity<JsonNode> conflict = submitQuery("policy-snapshot-key", request);

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(audit.find("tenant-a", QueryAuditService.EventType.QUERY_SUBMITTED, null, 100))
                .hasSize(1);
    }

    @Test
    void queryPolicyDenialReturns403AndAuditsWithoutSubmission() {
        policies.put(
                new TrustedRequestContext("tenant-a", "owner-a"),
                "sales",
                "reporting",
                "orders",
                0,
                new TablePolicyService.PolicyDefinition(true, false, false, List.of()));

        ResponseEntity<JsonNode> response = submitQuery("denied-export", Map.of(
                "intent", "EXPORT",
                "policySnapshot", "{\"exportAllowed\":true}",
                "catalog", "sales",
                "schema", "reporting",
                "sql", "SELECT id FROM orders WHERE password = 'audit-secret'",
                "exportFormat", "CSV"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
        assertThat(audit.find("tenant-a", QueryAuditService.EventType.QUERY_SUBMITTED, null, 100)).isEmpty();
        List<QueryAuditService.AuditEvent> rejected = audit.find(
                "tenant-a", QueryAuditService.EventType.QUERY_REJECTED, null, 100);
        assertThat(rejected).hasSize(1);
        assertThat(rejected.get(0).detail()).isEqualTo("POLICY_DENIED");
        assertThat(rejected.get(0).sqlSummary()).doesNotContain("audit-secret");
    }

    @Test
    void malformedIntentAndSqlReturn400AndAreAuditedAsRejections() {
        ResponseEntity<JsonNode> malformedIntent = submitQuery("bad-intent", Map.of(
                "intent", "ADMIN",
                "catalog", "sales",
                "schema", "reporting",
                "sql", "SELECT 'intent-secret'",
                "exportFormat", "CSV"));
        ResponseEntity<JsonNode> malformedSql = submitQuery("bad-sql", Map.of(
                "intent", "PREVIEW",
                "catalog", "sales",
                "schema", "reporting",
                "sql", "SELECT FROM 'sql-secret'",
                "exportFormat", "CSV"));

        assertThat(malformedIntent.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(malformedSql.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        List<QueryAuditService.AuditEvent> rejected = audit.find(
                "tenant-a", QueryAuditService.EventType.QUERY_REJECTED, null, 100);
        assertThat(rejected).hasSize(2);
        assertThat(rejected).extracting(QueryAuditService.AuditEvent::detail)
                .containsExactlyInAnyOrder("MALFORMED_INTENT", "MALFORMED_SQL");
        assertThat(rejected).extracting(QueryAuditService.AuditEvent::sqlSummary)
                .allSatisfy(summary -> assertThat(summary).doesNotContain("intent-secret", "sql-secret"));
    }

    @Test
    void callbackDownloadAndTerminalCancelConflictUseQueryIdentityAndKeepTerminalState() throws Exception {
        policies.put(
                new TrustedRequestContext("tenant-a", "owner-a"),
                "sales",
                "reporting",
                "orders",
                0,
                new TablePolicyService.PolicyDefinition(true, true, false, List.of()));
        String originalSql = "SELECT id FROM orders WHERE region = 'north-secret'";
        ResponseEntity<JsonNode> submittedResponse = submitQuery("audited-lifecycle", Map.of(
                "intent", "EXPORT",
                "catalog", "sales",
                "schema", "reporting",
                "sql", originalSql,
                "exportFormat", "CSV"));
        UUID queryId = UUID.fromString(submittedResponse.getBody().path("queryId").asText());
        QueryJob submitted = jobs.find(queryId, 0);
        String jobToken = submissions.jobToken(submitted);
        UUID runningEventId = UUID.randomUUID();

        contexts.set(new TrustedRequestContext("tenant-b", "forged-callback-owner"));
        ResponseEntity<JsonNode> running = callback(
                queryId, runningEventId, "RUNNING", jobToken, null);
        ResponseEntity<JsonNode> duplicateRunning = callback(
                queryId, runningEventId, "RUNNING", jobToken, null);
        assertThat(running.getBody().path("applied").asBoolean()).isTrue();
        assertThat(duplicateRunning.getBody().path("applied").asBoolean()).isFalse();

        Path output = Path.of(URI.create(resultPaths.resultPath("tenant-a", queryId, 0))).resolve("data.csv");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "id\n1\n");
        callback(queryId, UUID.randomUUID(), "FINISHED", jobToken, output.toUri());

        contexts.set(new TrustedRequestContext("tenant-a", "owner-a"));
        ResponseEntity<JsonNode> grant = rest.getForEntity(
                "/api/queries/" + queryId + "/download", JsonNode.class);
        assertThat(grant.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(grant.getBody().path("downloadUrl").asText()).contains("token=");
        URI download = URI.create(grant.getBody().path("downloadUrl").asText());
        ResponseEntity<String> transfer = rest.getForEntity(
                download.getPath() + "?" + download.getRawQuery(), String.class);
        assertThat(transfer.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(transfer.getBody()).isEqualTo("id\n1\n");
        assertThat(rest.postForEntity(
                "/api/queries/" + queryId + "/cancel", null, Void.class).getStatusCode())
                .isEqualTo(HttpStatus.CONFLICT);

        ResponseEntity<JsonNode> regressive = callback(
                queryId, UUID.randomUUID(), "RUNNING", jobToken, null);
        assertThat(regressive.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(regressive.getBody().path("applied").asBoolean()).isFalse();
        assertThat(jobs.find(queryId, 0).status()).isEqualTo(QueryStatus.FINISHED);

        List<QueryAuditService.AuditEvent> callbacks = audit.find(
                "tenant-a", QueryAuditService.EventType.QUERY_CALLBACK, queryId, 100);
        assertThat(callbacks).hasSize(2);
        assertThat(callbacks).extracting(QueryAuditService.AuditEvent::requesterId)
                .containsOnly("owner-a");
        assertThat(audit.find(
                "tenant-b", QueryAuditService.EventType.QUERY_CALLBACK, queryId, 100)).isEmpty();
        assertThat(audit.find(
                "tenant-a", QueryAuditService.EventType.QUERY_DOWNLOAD, queryId, 100))
                .singleElement().extracting(QueryAuditService.AuditEvent::detail).isEqualTo("SUCCESS");
        assertThat(audit.find(
                "tenant-a", QueryAuditService.EventType.QUERY_CANCELLED, queryId, 100))
                .isEmpty();

        List<QueryAuditService.AuditEvent> allEvents = audit.find("tenant-a", null, queryId, 100);
        assertThat(allEvents).extracting(QueryAuditService.AuditEvent::sqlSha256).containsOnly(
                allEvents.get(0).sqlSha256());
        assertThat(allEvents).extracting(QueryAuditService.AuditEvent::sqlSummary)
                .allSatisfy(summary -> assertThat(summary).doesNotContain("north-secret"));
        String storedValues = jdbc.queryForList(
                "SELECT * FROM query_audit_event WHERE query_id = ?", queryId).toString();
        assertThat(storedValues)
                .doesNotContain(jobToken)
                .doesNotContain("token=")
                .doesNotContain(grant.getBody().path("downloadUrl").asText())
                .doesNotContain("north-secret");
    }

    @Test
    void finishedCallbackAtomicallyBridgesAConsumedRunningCallback() {
        policies.put(
                new TrustedRequestContext("tenant-a", "owner-a"),
                "sales",
                "reporting",
                "orders",
                0,
                new TablePolicyService.PolicyDefinition(true, false, false, List.of()));
        ResponseEntity<JsonNode> submittedResponse = submitQuery("jdbc-out-of-order", Map.of(
                "intent", "PREVIEW",
                "catalog", "sales",
                "schema", "reporting",
                "sql", "SELECT id FROM orders"));
        UUID queryId = UUID.fromString(submittedResponse.getBody().path("queryId").asText());
        QueryJob submitted = jobs.find(queryId, 0);
        String token = submissions.jobToken(submitted);
        UUID finishedEvent = UUID.randomUUID();

        ResponseEntity<JsonNode> finished = callback(queryId, finishedEvent, "FINISHED", token, null);
        assertThat(finished.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(finished.getBody().path("applied").asBoolean()).isTrue();
        assertThat(callback(queryId, finishedEvent, "FINISHED", token, null).getBody()
                .path("applied").asBoolean()).isFalse();
        assertThat(callback(queryId, UUID.randomUUID(), "RUNNING", token, null).getStatusCode())
                .isEqualTo(HttpStatus.OK);
        assertThat(jobs.find(queryId, 0).status()).isEqualTo(QueryStatus.FINISHED);
        assertThat(jdbc.queryForObject("""
                SELECT COUNT(*) FROM query_job_transition_event
                WHERE query_id = ? AND from_status = 'SUBMITTED' AND to_status = 'RUNNING'
                """, Integer.class, queryId)).isOne();
        assertThat(jdbc.queryForObject("""
                SELECT COUNT(*) FROM query_job_transition_event
                WHERE query_id = ? AND from_status = 'RUNNING' AND to_status = 'FINISHED'
                """, Integer.class, queryId)).isOne();
    }

    private ResponseEntity<JsonNode> callback(
            UUID queryId,
            UUID eventId,
            String status,
            String jobToken,
            URI resultPath) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("queryId", queryId);
        body.put("attempt", 0);
        body.put("eventId", eventId);
        body.put("status", status);
        body.put("jobToken", jobToken);
        if (resultPath != null) {
            body.put("resultPath", resultPath);
            body.put("resultFormat", "CSV");
        }
        return rest.postForEntity("/internal/query-events", body, JsonNode.class);
    }

    private ResponseEntity<JsonNode> submitQuery(String idempotencyKey, Map<String, Object> body) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("Idempotency-Key", idempotencyKey);
        return rest.postForEntity("/api/queries", new HttpEntity<>(body, headers), JsonNode.class);
    }

    private void insertAuditEvent(
            String tenantId,
            String requesterId,
            String eventType,
            UUID queryId,
            int sequence) {
        jdbc.update("""
                        INSERT INTO query_audit_event (
                            tenant_id, requester_id, event_type, query_id, attempt, source_event_id,
                            sql_sha256, sql_summary, detail, created_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                tenantId,
                requesterId,
                eventType,
                queryId,
                queryId == null ? null : 0,
                null,
                "0".repeat(64),
                "SELECT ?",
                "test-event",
                Instant.parse("2026-08-20T01:00:00Z").plusSeconds(sequence));
    }

    private void insertCallbackAudit(UUID queryId, int attempt, UUID eventId) {
        jdbc.update("""
                        INSERT INTO query_audit_event (
                            tenant_id, requester_id, event_type, query_id, attempt, callback_event_id,
                            sql_sha256, sql_summary, detail, created_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                "tenant-a",
                "owner-a",
                "QUERY_CALLBACK",
                queryId,
                attempt,
                eventId,
                "0".repeat(64),
                "SELECT ?",
                "RUNNING:ACCEPTED",
                Instant.parse("2026-08-20T01:00:00Z"));
    }

    private ResponseEntity<JsonNode> putPolicy(String ifMatch, Map<String, Object> body) {
        HttpHeaders headers = new HttpHeaders();
        if (ifMatch != null) {
            headers.set("If-Match", ifMatch);
        }
        return rest.exchange(
                "/api/policies/sales/reporting/orders",
                HttpMethod.PUT,
                new HttpEntity<>(body, headers),
                JsonNode.class);
    }

    private ResponseEntity<JsonNode> deletePolicy(String ifMatch) {
        HttpHeaders headers = new HttpHeaders();
        if (ifMatch != null) {
            headers.set("If-Match", ifMatch);
        }
        return rest.exchange(
                "/api/policies/sales/reporting/orders",
                HttpMethod.DELETE,
                new HttpEntity<>(headers),
                JsonNode.class);
    }

    private boolean tableExists(String tableName) {
        return jdbc.queryForObject(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?",
                Integer.class,
                tableName) == 1;
    }

    private static QueryJob auditJob(UUID queryId, int attempt) {
        Instant now = Instant.parse("2026-08-20T01:00:00Z");
        return new QueryJob(
                queryId,
                attempt,
                QueryStatus.SUBMITTED,
                "PREVIEW",
                "owner-a",
                "tenant-a",
                "{}",
                "sales",
                "reporting",
                "SELECT id FROM orders LIMIT 100",
                null,
                now,
                now,
                "CSV");
    }

    private List<PolicyWriteOutcome> concurrentPolicyWrites(
            Callable<TablePolicyService.VersionedPolicy> write) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            Callable<PolicyWriteOutcome> contender = () -> {
                ready.countDown();
                if (!start.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting for concurrent policy write");
                }
                try {
                    return new PolicyWriteOutcome(true, write.call());
                } catch (TablePolicyService.PolicyVersionConflictException conflict) {
                    return new PolicyWriteOutcome(false, null);
                }
            };
            Future<PolicyWriteOutcome> first = executor.submit(contender);
            Future<PolicyWriteOutcome> second = executor.submit(contender);
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            return List.of(first.get(5, TimeUnit.SECONDS), second.get(5, TimeUnit.SECONDS));
        } finally {
            start.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private record PolicyWriteOutcome(boolean success, TablePolicyService.VersionedPolicy policy) {
    }

    @TestConfiguration
    static class TestConfig {

        @Bean
        @Primary
        MutableTrustedRequestContextResolver trustedRequestContextResolver() {
            return new MutableTrustedRequestContextResolver();
        }

        @Bean
        @Primary
        RecordingFlinkJobGateway recordingFlinkJobGateway() {
            return new RecordingFlinkJobGateway();
        }
    }

    static final class MutableTrustedRequestContextResolver implements TrustedRequestContextResolver {
        private TrustedRequestContext context = new TrustedRequestContext("tenant-a", "owner-a");

        void set(TrustedRequestContext context) {
            this.context = context;
        }

        @Override
        public Optional<TrustedRequestContext> resolve() {
            return Optional.ofNullable(context);
        }
    }

    static final class RecordingFlinkJobGateway implements FlinkJobGateway {

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
        }

        @Override
        public void cancel(QueryJob job) {
        }
    }
}
