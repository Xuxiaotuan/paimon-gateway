package com.company.paimon.gateway.job;

import com.company.paimon.gateway.GatewayApplication;
import com.company.paimon.gateway.flink.FlinkJobGateway;
import com.company.paimon.gateway.result.QueryResultRepository;
import com.company.paimon.gateway.result.ResultPathFactory;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jayway.jsonpath.JsonPath;
import io.fabric8.kubernetes.client.KubernetesClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedStatic;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(
        classes = GatewayApplication.class,
        properties = {
                "spring.datasource.url=jdbc:h2:mem:query-operations-mvc;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "spring.datasource.username=sa",
                "spring.datasource.password=",
                "spring.flyway.enabled=true",
                "gateway.auth.enabled=true",
                "gateway.auth.jwt-secret=query-operations-mvc-secret-at-least-32-bytes",
                "gateway.auth.bootstrap.username=owner",
                "gateway.auth.bootstrap.password=owner-password",
                "gateway.auth.bootstrap.tenant-id=tenant-a",
                "gateway.auth.bootstrap.requester-id=owner-a"
        })
@AutoConfigureMockMvc
@Import(QueryOperationsControllerMvcTest.TestConfig.class)
class QueryOperationsControllerMvcTest {

    private static final String SECRET_SQL = "SELECT card_number FROM payments WHERE token = 'sql-secret'";
    private static final String SECRET_POLICY = "{\"credential\":\"policy-secret\"}";
    private static final String SECRET_CR = "cr-secret-name";
    private static Path resultRoot;

    @Autowired
    private MockMvc mvc;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private ObjectMapper json;

    @Autowired
    private ResultPathFactory resultPaths;

    @Autowired
    private Clock clock;

    @SpyBean
    private QueryResultRepository resultRepository;

    @Autowired
    private RecordingFlinkJobGateway flink;

    @MockBean
    private KubernetesClient kubernetesClient;

    @DynamicPropertySource
    static void resultStorage(DynamicPropertyRegistry properties) throws Exception {
        if (resultRoot == null) {
            resultRoot = Files.createTempDirectory("query-operations-mvc-results");
        }
        properties.add("result-storage.base-uri", () -> resultRoot.toUri().toString());
    }

    @BeforeEach
    void clearDatabase() {
        jdbc.update("DELETE FROM runtime_metadata_request");
        jdbc.update("DELETE FROM query_result_revocation");
        jdbc.update("DELETE FROM query_result");
        jdbc.update("DELETE FROM query_dispatch_outbox");
        jdbc.update("DELETE FROM query_submission_claim");
        jdbc.update("DELETE FROM query_job_transition_event");
        jdbc.update("DELETE FROM query_audit_event");
        jdbc.update("DELETE FROM query_job");
        jdbc.update("DELETE FROM table_policy_version");
        flink.clear();
    }

    @Test
    void ownerListUsesDeterministicNewestFirstOrderingAndExcludesInvisibleAndInternalJobs() throws Exception {
        Instant old = clock.instant().minusSeconds(60);
        Instant newest = clock.instant().minusSeconds(10);
        UUID firstTie = UUID.fromString("00000000-0000-0000-0000-000000000001");
        UUID secondTie = UUID.fromString("00000000-0000-0000-0000-000000000002");
        insertJob(UUID.randomUUID(), QueryStatus.SUBMITTED, "PREVIEW", "tenant-a", "owner-a", old);
        insertJob(secondTie, QueryStatus.RUNNING, "EXPORT", "tenant-a", "owner-a", newest);
        insertJob(firstTie, QueryStatus.RUNNING, "PREVIEW", "tenant-a", "owner-a", newest);
        insertJob(UUID.randomUUID(), QueryStatus.RUNNING, "PREVIEW", "tenant-b", "owner-a", newest.plusSeconds(5));
        insertJob(UUID.randomUUID(), QueryStatus.RUNNING, "PREVIEW", "tenant-a", "owner-b", newest.plusSeconds(5));
        insertJob(UUID.randomUUID(), QueryStatus.FINISHED, "RUNTIME_METADATA", "tenant-a", "owner-a",
                newest.plusSeconds(5));

        JsonNode response = body(mvc.perform(get("/api/queries")
                        .header(HttpHeaders.AUTHORIZATION, bearer()))
                .andExpect(status().isOk())
                .andReturn());

        assertThat(response).hasSize(3);
        assertThat(response.get(0).path("queryId").asText()).isEqualTo(firstTie.toString());
        assertThat(response.get(1).path("queryId").asText()).isEqualTo(secondTie.toString());
        assertThat(response.toString()).doesNotContain("tenant-b", "owner-b", "RUNTIME_METADATA");
    }

    @Test
    void listAppliesDefaultAndMaximumLimitsAndRejectsInvalidLimits() throws Exception {
        Instant updatedAt = clock.instant();
        for (int index = 0; index < 501; index++) {
            insertJob(UUID.randomUUID(), QueryStatus.SUBMITTED, "PREVIEW", "tenant-a", "owner-a",
                    updatedAt.minusMillis(index));
        }
        String bearer = bearer();

        assertThat(body(mvc.perform(get("/api/queries").header(HttpHeaders.AUTHORIZATION, bearer))
                .andExpect(status().isOk()).andReturn())).hasSize(100);
        assertThat(body(mvc.perform(get("/api/queries").param("limit", "500")
                .header(HttpHeaders.AUTHORIZATION, bearer)).andExpect(status().isOk()).andReturn())).hasSize(500);
        assertError(get("/api/queries").param("limit", "0").header(HttpHeaders.AUTHORIZATION, bearer),
                400, "BAD_REQUEST");
        assertError(get("/api/queries").param("limit", "501").header(HttpHeaders.AUTHORIZATION, bearer),
                400, "BAD_REQUEST");
        assertError(get("/api/queries").param("limit", "not-a-number")
                .header(HttpHeaders.AUTHORIZATION, bearer), 400, "BAD_REQUEST");
    }

    @Test
    void fiveHundredItemListUsesNoPerItemResultLookupOrSharedFileStatAndIssuesNoTokens() throws Exception {
        Instant now = clock.instant();
        for (int index = 0; index < 500; index++) {
            UUID queryId = insertJob(UUID.randomUUID(), QueryStatus.FINISHED, "EXPORT",
                    "tenant-a", "owner-a", now.minusMillis(index));
            insertResult(queryId, output(queryId, false), now.plusSeconds(60));
        }
        clearInvocations(resultRepository);

        JsonNode response;
        try (MockedStatic<Files> fileStats = mockStatic(Files.class, CALLS_REAL_METHODS)) {
            response = body(mvc.perform(get("/api/queries").param("limit", "500")
                            .header(HttpHeaders.AUTHORIZATION, bearer()))
                    .andExpect(status().isOk())
                    .andReturn());
            fileStats.verifyNoInteractions();
        }

        verify(resultRepository, never()).findCurrent(any(UUID.class), anyInt(), any(Instant.class));
        verify(resultRepository, times(1)).findCurrent(anySet(), any(Instant.class));
        assertThat(response).hasSize(500).allSatisfy(item ->
                assertThat(item.path("downloadable").asBoolean()).isTrue());
        assertSanitized(response.toString());
    }

    @Test
    void detailAndStatusAreOwnerScopedSanitizedProjections() throws Exception {
        UUID queryId = UUID.randomUUID();
        insertJob(queryId, QueryStatus.FAILED, "EXPORT", "tenant-a", "owner-a", clock.instant());
        String bearer = bearer();

        JsonNode detail = body(mvc.perform(get("/api/queries/{queryId}", queryId)
                        .header(HttpHeaders.AUTHORIZATION, bearer))
                .andExpect(status().isOk()).andReturn());
        JsonNode statusBody = body(mvc.perform(get("/api/queries/{queryId}/status", queryId)
                        .header(HttpHeaders.AUTHORIZATION, bearer))
                .andExpect(status().isOk()).andReturn());

        assertThat(detail.fieldNames()).toIterable().containsExactlyInAnyOrderElementsOf(Set.of(
                "queryId", "attempt", "status", "intent", "catalog", "schema", "exportFormat",
                "createdAt", "updatedAt", "terminal", "downloadable", "failureCode"));
        assertThat(detail.path("status").asText()).isEqualTo("FAILED");
        assertThat(detail.path("failureCode").asText()).isEqualTo("FAILED");
        assertThat(detail.path("terminal").asBoolean()).isTrue();
        assertThat(detail.path("downloadable").asBoolean()).isFalse();
        assertThat(statusBody.fieldNames()).toIterable().containsExactlyInAnyOrderElementsOf(Set.of(
                "queryId", "attempt", "status", "updatedAt", "terminal", "downloadable", "failureCode"));
        assertSanitized(detail.toString());
        assertSanitized(statusBody.toString());
    }

    @Test
    void detailAndStatusReturnNotFoundForCrossOwnerAndRuntimeMetadataJobs() throws Exception {
        UUID crossTenant = UUID.randomUUID();
        UUID crossRequester = UUID.randomUUID();
        UUID internal = UUID.randomUUID();
        insertJob(crossTenant, QueryStatus.RUNNING, "PREVIEW", "tenant-b", "owner-a", clock.instant());
        insertJob(crossRequester, QueryStatus.RUNNING, "PREVIEW", "tenant-a", "owner-b", clock.instant());
        insertJob(internal, QueryStatus.RUNNING, "RUNTIME_METADATA", "tenant-a", "owner-a", clock.instant());
        String bearer = bearer();

        for (UUID queryId : List.of(crossTenant, crossRequester, internal)) {
            assertError(get("/api/queries/{queryId}", queryId).header(HttpHeaders.AUTHORIZATION, bearer),
                    404, "NOT_FOUND");
            assertError(get("/api/queries/{queryId}/status", queryId)
                    .header(HttpHeaders.AUTHORIZATION, bearer), 404, "NOT_FOUND");
        }
    }

    @Test
    void downloadableIsConservativeAcrossPendingActiveExpiredRevokedAndUnavailableResults() throws Exception {
        Instant now = clock.instant();
        UUID pending = insertJob(UUID.randomUUID(), QueryStatus.SUBMITTED, "EXPORT", "tenant-a", "owner-a", now);
        UUID active = insertJob(UUID.randomUUID(), QueryStatus.FINISHED, "EXPORT", "tenant-a", "owner-a", now);
        UUID expired = insertJob(UUID.randomUUID(), QueryStatus.FINISHED, "EXPORT", "tenant-a", "owner-a", now);
        UUID revoked = insertJob(UUID.randomUUID(), QueryStatus.FINISHED, "EXPORT", "tenant-a", "owner-a", now);
        UUID unavailable = insertJob(UUID.randomUUID(), QueryStatus.FINISHED, "EXPORT", "tenant-a", "owner-a", now);
        insertResult(pending, output(pending, true), now.plusSeconds(60));
        insertResult(active, output(active, true), now.plusSeconds(60));
        insertResult(expired, output(expired, true), now.minusSeconds(1));
        insertResult(revoked, output(revoked, true), now.plusSeconds(60));
        jdbc.update("INSERT INTO query_result_revocation (query_id, attempt, revoked_at) VALUES (?, 0, ?)",
                revoked, Timestamp.from(now));
        insertResult(unavailable, output(unavailable, false), now.plusSeconds(60));
        String bearer = bearer();

        assertThat(detail(pending, bearer).path("downloadable").asBoolean()).isFalse();
        assertThat(detail(active, bearer).path("downloadable").asBoolean()).isTrue();
        assertThat(detail(expired, bearer).path("downloadable").asBoolean()).isFalse();
        assertThat(detail(revoked, bearer).path("downloadable").asBoolean()).isFalse();
        assertThat(detail(unavailable, bearer).path("downloadable").asBoolean()).isFalse();
    }

    @ParameterizedTest
    @EnumSource(value = QueryStatus.class, names = {
            "REJECTED", "FINISHED", "FAILED", "CANCELLED", "TIMEOUT", "CLEANED"
    })
    void terminalCancellationReturnsConflictWithoutCleanupRevocationOrAudit(QueryStatus terminal) throws Exception {
        UUID queryId = insertJob(UUID.randomUUID(), terminal, "EXPORT", "tenant-a", "owner-a", clock.instant());
        insertSubmittedAudit(queryId);
        Path output = output(queryId, true);
        insertResult(queryId, output, clock.instant().plusSeconds(60));

        assertError(post("/api/queries/{queryId}/cancel", queryId)
                .header(HttpHeaders.AUTHORIZATION, bearer()), 409, "CONFLICT");

        assertThat(flink.cancelled).isEmpty();
        assertThat(output).exists();
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM query_result_revocation WHERE query_id = ?", Integer.class, queryId)).isZero();
        assertThat(jdbc.queryForObject("""
                SELECT COUNT(*) FROM query_audit_event
                WHERE query_id = ? AND event_type = 'QUERY_CANCELLED'
                """, Integer.class, queryId)).isZero();
    }

    @Test
    void nonTerminalCancellationStillRevokesCleansAndAudits() throws Exception {
        UUID queryId = insertJob(UUID.randomUUID(), QueryStatus.SUBMITTED, "EXPORT", "tenant-a", "owner-a",
                clock.instant());
        insertSubmittedAudit(queryId);

        mvc.perform(post("/api/queries/{queryId}/cancel", queryId)
                        .header(HttpHeaders.AUTHORIZATION, bearer()))
                .andExpect(status().isAccepted());

        assertThat(flink.cancelled).containsExactly(queryId);
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM query_result_revocation WHERE query_id = ?", Integer.class, queryId)).isOne();
        assertThat(jdbc.queryForObject("""
                SELECT COUNT(*) FROM query_audit_event
                WHERE query_id = ? AND event_type = 'QUERY_CANCELLED' AND detail = 'SUCCESS'
                """, Integer.class, queryId)).isOne();
    }

    @Test
    void apiErrorsUseStableSanitizedJsonForAllRequiredClientStatuses() throws Exception {
        String bearer = bearer();
        UUID foreign = insertJob(UUID.randomUUID(), QueryStatus.FINISHED, "EXPORT", "tenant-b", "owner-a",
                clock.instant());
        UUID gone = insertJob(UUID.randomUUID(), QueryStatus.FINISHED, "EXPORT", "tenant-a", "owner-a",
                clock.instant());
        UUID terminal = insertJob(UUID.randomUUID(), QueryStatus.FINISHED, "EXPORT", "tenant-a", "owner-a",
                clock.instant());
        insertSubmittedAudit(terminal);

        assertError(get("/api/queries").param("limit", "0").header(HttpHeaders.AUTHORIZATION, bearer),
                400, "BAD_REQUEST");
        assertError(get("/api/queries"), 401, "UNAUTHORIZED");
        mvc.perform(get("/api/queries")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer malformed-token"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string(HttpHeaders.WWW_AUTHENTICATE, "Bearer"))
                .andExpect(jsonPath("$.code").value("UNAUTHORIZED"));
        assertError(post("/api/auth/login").contentType(MediaType.APPLICATION_JSON)
                .content("{\"username\":\"owner\",\"password\":\"wrong\"}"), 401, "UNAUTHORIZED");
        assertError(get("/api/queries/{queryId}/download", foreign)
                .header(HttpHeaders.AUTHORIZATION, bearer), 403, "FORBIDDEN");
        assertError(get("/api/queries/{queryId}", UUID.randomUUID())
                .header(HttpHeaders.AUTHORIZATION, bearer), 404, "NOT_FOUND");
        assertError(post("/api/queries/{queryId}/cancel", terminal)
                .header(HttpHeaders.AUTHORIZATION, bearer), 409, "CONFLICT");
        assertError(get("/api/queries/{queryId}/download", gone)
                .header(HttpHeaders.AUTHORIZATION, bearer), 410, "GONE");

        MvcResult malformed = mvc.perform(post("/api/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"" + SECRET_SQL + " token-secret /secret/path\""))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("BAD_REQUEST"))
                .andReturn();
        assertSanitized(malformed.getResponse().getContentAsString());
    }

    @Test
    void serverErrorsNeverReflectNestedFailureMessages() throws Exception {
        UUID queryId = insertJob(UUID.randomUUID(), QueryStatus.SUBMITTED, "EXPORT", "tenant-a", "owner-a",
                clock.instant());
        insertSubmittedAudit(queryId);
        flink.failureMessage = SECRET_SQL + " token-secret /secret/path";

        MvcResult response = mvc.perform(post("/api/queries/{queryId}/cancel", queryId)
                        .header(HttpHeaders.AUTHORIZATION, bearer()))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.code").value("INTERNAL_ERROR"))
                .andReturn();

        assertSanitized(response.getResponse().getContentAsString());
    }

    private JsonNode detail(UUID queryId, String bearer) throws Exception {
        return body(mvc.perform(get("/api/queries/{queryId}", queryId)
                .header(HttpHeaders.AUTHORIZATION, bearer)).andExpect(status().isOk()).andReturn());
    }

    private JsonNode body(MvcResult result) throws Exception {
        return json.readTree(result.getResponse().getContentAsString());
    }

    private void assertError(
            org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder request,
            int expectedStatus,
            String expectedCode) throws Exception {
        MvcResult result = mvc.perform(request)
                .andExpect(status().is(expectedStatus))
                .andExpect(contentTypeJson())
                .andExpect(jsonPath("$.code").value(expectedCode))
                .andExpect(jsonPath("$.message").isString())
                .andReturn();
        assertThat(body(result).fieldNames()).toIterable().containsExactlyInAnyOrder("code", "message");
        assertSanitized(result.getResponse().getContentAsString());
    }

    private static org.springframework.test.web.servlet.ResultMatcher contentTypeJson() {
        return result -> assertThat(result.getResponse().getContentType())
                .startsWith(MediaType.APPLICATION_JSON_VALUE);
    }

    private static void assertSanitized(String serialized) {
        assertThat(serialized)
                .doesNotContain(SECRET_SQL, "sql-secret", SECRET_POLICY, "policy-secret", SECRET_CR,
                        "token-secret", "/secret/path", "approvedSql", "policySnapshot", "tenantId",
                        "requesterId", "crName", "resultUri", "checksum", "downloadToken", "downloadUrl",
                        "idempotencyKey", "callback", "stackTrace");
        assertThat(serialized.chars()
                .filter(value -> value < 0x20 && value != '\n' && value != '\r' && value != '\t')
                .count())
                .isZero();
    }

    private String bearer() throws Exception {
        MvcResult result = mvc.perform(post("/api/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"owner\",\"password\":\"owner-password\"}"))
                .andExpect(status().isOk())
                .andReturn();
        return "Bearer " + JsonPath.read(result.getResponse().getContentAsString(), "$.accessToken");
    }

    private UUID insertJob(
            UUID queryId,
            QueryStatus status,
            String intent,
            String tenantId,
            String requesterId,
            Instant updatedAt) {
        jdbc.update("""
                        INSERT INTO query_job (
                            query_id, attempt, status, intent, requester_id, tenant_id, policy_snapshot,
                            catalog, schema_name, approved_sql, cr_name, created_at, updated_at, export_format,
                            max_rows_override)
                        VALUES (?, 0, ?, ?, ?, ?, CAST(? AS JSONB), ?, ?, ?, ?, ?, ?, 'CSV', NULL)
                        """,
                queryId, status.name(), intent, requesterId, tenantId, SECRET_POLICY, "sales", "reporting",
                SECRET_SQL, SECRET_CR, Timestamp.from(updatedAt.minusSeconds(30)), Timestamp.from(updatedAt));
        return queryId;
    }

    private Path output(UUID queryId, boolean create) throws Exception {
        Path output = Path.of(URI.create(resultPaths.resultPath("tenant-a", queryId, 0))).resolve("data.csv");
        if (create) {
            Files.createDirectories(output.getParent());
            Files.writeString(output, "id\n1\n");
        }
        return output;
    }

    private void insertResult(UUID queryId, Path output, Instant expiresAt) {
        jdbc.update("""
                        INSERT INTO query_result (
                            query_id, attempt, tenant_id, requester_id, format, result_uri,
                            size_bytes, checksum_sha256, expires_at, created_at)
                        VALUES (?, 0, 'tenant-a', 'owner-a', 'CSV', ?, 5, ?, ?, ?)
                        """,
                queryId, output.toUri().toString(), "a".repeat(64), Timestamp.from(expiresAt),
                Timestamp.from(clock.instant()));
    }

    private void insertSubmittedAudit(UUID queryId) {
        jdbc.update("""
                        INSERT INTO query_audit_event (
                            tenant_id, requester_id, event_type, query_id, attempt, source_event_id,
                            sql_sha256, sql_summary, detail, created_at)
                        VALUES ('tenant-a', 'owner-a', 'QUERY_SUBMITTED', ?, 0, ?, ?, 'SELECT ?', 'SUBMITTED', ?)
                        """,
                queryId, UUID.randomUUID(), "0".repeat(64), Timestamp.from(clock.instant()));
    }

    @TestConfiguration
    static class TestConfig {

        @Bean
        @Primary
        RecordingFlinkJobGateway recordingFlinkJobGateway() {
            return new RecordingFlinkJobGateway();
        }
    }

    static final class RecordingFlinkJobGateway implements FlinkJobGateway {
        private final List<UUID> cancelled = new ArrayList<>();
        private String failureMessage;

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
        }

        @Override
        public void cancel(QueryJob job) {
            cancelled.add(job.queryId());
            if (failureMessage != null) {
                throw new IllegalStateException(failureMessage);
            }
        }

        void clear() {
            cancelled.clear();
            failureMessage = null;
        }
    }
}
