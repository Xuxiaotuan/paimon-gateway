package com.company.paimon.gateway.e2e;

import com.company.paimon.gateway.GatewayApplication;
import com.company.paimon.gateway.flink.FlinkJobGateway;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QuerySubmission;
import com.company.paimon.gateway.job.QuerySubmissionService;
import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.policy.TablePolicyService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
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
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(
        classes = GatewayApplication.class,
        properties = {
                "spring.datasource.url=jdbc:h2:mem:full-project-acceptance;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "spring.datasource.username=sa",
                "spring.datasource.password=",
                "spring.flyway.enabled=true",
                "gateway.auth.enabled=true",
                "gateway.execution.preview-backend=flink",
                "gravitino.metalake=acceptance",
                "flink.recovery-enabled=false",
                "result-access.download-base-uri=http://localhost/api/query-results/download"
        })
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@Import(FullProjectAcceptanceIT.AcceptanceConfiguration.class)
class FullProjectAcceptanceIT {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final WireMockServer GRAVITINO = new WireMockServer(0);
    private static final String BOOTSTRAP_USERNAME = "acceptance-user";
    private static final String BOOTSTRAP_PASSWORD = UUID.randomUUID().toString();
    private static final String JWT_SECRET = "jwt-" + UUID.randomUUID() + UUID.randomUUID();
    private static final String JOB_TOKEN_SECRET = "job-" + UUID.randomUUID() + UUID.randomUUID();
    private static final String RESULT_SIGNING_SECRET = "result-" + UUID.randomUUID() + UUID.randomUUID();
    private static Path resultRoot;

    @Autowired
    private MockMvc mvc;

    @Autowired
    private TablePolicyService policies;

    @Autowired
    private RecordingFlinkJobGateway flink;

    @Autowired
    private QuerySubmissionService submissions;

    @Autowired
    private MutableClock clock;

    @Autowired
    private JdbcTemplate jdbc;

    @DynamicPropertySource
    static void acceptanceProperties(DynamicPropertyRegistry properties) throws Exception {
        if (!GRAVITINO.isRunning()) {
            GRAVITINO.start();
        }
        if (resultRoot == null) {
            resultRoot = Files.createTempDirectory("full-project-acceptance-results");
        }
        properties.add("gravitino.base-url", GRAVITINO::baseUrl);
        properties.add("result-storage.base-uri", () -> resultRoot.toUri().toString());
        properties.add("gateway.auth.jwt-secret", () -> JWT_SECRET);
        properties.add("gateway.auth.bootstrap.username", () -> BOOTSTRAP_USERNAME);
        properties.add("gateway.auth.bootstrap.password", () -> BOOTSTRAP_PASSWORD);
        properties.add("gateway.auth.bootstrap.tenant-id", () -> "tenant-a");
        properties.add("gateway.auth.bootstrap.requester-id", () -> "requester-a");
        properties.add("gateway.job-token-secret", () -> JOB_TOKEN_SECRET);
        properties.add("result-access.signing-secret", () -> RESULT_SIGNING_SECRET);
    }

    @AfterAll
    static void stopExternalBoundary() throws Exception {
        GRAVITINO.stop();
        if (resultRoot != null && Files.exists(resultRoot)) {
            try (var paths = Files.walk(resultRoot)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(path);
                }
            }
        }
    }

    @BeforeEach
    void preparePoliciesAndMetadata() {
        flink.clear();
        policies.put(new TrustedRequestContext("tenant-a", "requester-a"),
                "sales", "reporting", "orders", 0,
                new TablePolicyService.PolicyDefinition(true, true, false, List.of()));
        stubGravitino();
    }

    @Test
    void acceptsTheLocallyTestableProductFlowAcrossRealHttpAndPersistenceBoundaries() throws Exception {
        String accessToken = login();
        HttpHeaders bearer = bearer(accessToken);

        mvc.perform(get("/api/auth/me")
                        .headers(bearer)
                        .header("X-Tenant-Id", "forged-tenant")
                        .header("X-Requester-Id", "forged-requester"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tenantId").value("tenant-a"))
                .andExpect(jsonPath("$.requesterId").value("requester-a"));
        mvc.perform(get("/api/metadata/catalogs"))
                .andExpect(status().isUnauthorized());

        assertMetadataIsFilteredByTrustedTenant(bearer);
        assertRuntimeMetadataMovesFromPendingToReady(bearer);
        UUID hiddenRequester = submitHidden("tenant-a", "requester-b", "hidden-requester");
        UUID hiddenTenant = submitHidden("tenant-b", "requester-a", "hidden-tenant");

        UUID preview = submitViaHttp(
                bearer, "PREVIEW", "acceptance-preview", "SELECT id FROM orders WHERE id = 42");
        assertPersistedBackend(preview, "FLINK");
        assertPreviewLifecycleAndSignedDownload(bearer, preview);

        UUID cancelledExport = submitViaHttp(
                bearer, "EXPORT", "acceptance-export-cancel", "SELECT id FROM orders");
        assertPersistedBackend(cancelledExport, "FLINK");
        assertNonterminalCancellationCleansOnlyItsPrefix(bearer, cancelledExport);

        UUID retriedCleanup = submitViaHttp(
                bearer, "EXPORT", "acceptance-export-retry", "SELECT id FROM orders");
        assertFailedCleanupRemainsDurableAndRecovers(bearer, retriedCleanup);

        JsonNode visibleJobs = json(mvc.perform(get("/api/queries?limit=100").headers(bearer))
                .andExpect(status().isOk())
                .andReturn());
        assertThat(ids(visibleJobs)).contains(preview, cancelledExport, retriedCleanup)
                .doesNotContain(hiddenRequester, hiddenTenant);

        JsonNode audit = json(mvc.perform(get("/api/audit?limit=100").headers(bearer))
                .andExpect(status().isOk())
                .andReturn());
        assertThat(audit).allSatisfy(event -> assertThat(event.path("tenantId").asText()).isEqualTo("tenant-a"));
        assertThat(eventTypes(audit)).contains(
                "QUERY_SUBMITTED", "QUERY_CALLBACK", "QUERY_DOWNLOAD", "QUERY_CANCELLED");
        assertThat(audit).allSatisfy(event ->
                assertThat(event.path("sqlSummary").asText()).doesNotContain("42"));
        assertThat(audit.toString()).doesNotContain(hiddenTenant.toString());
    }

    private void assertMetadataIsFilteredByTrustedTenant(HttpHeaders bearer) throws Exception {
        JsonNode catalogs = json(mvc.perform(get("/api/metadata/catalogs").headers(bearer))
                .andExpect(status().isOk()).andReturn());
        JsonNode schemas = json(mvc.perform(get("/api/metadata/sales/schemas").headers(bearer))
                .andExpect(status().isOk()).andReturn());
        JsonNode tables = json(mvc.perform(get("/api/metadata/sales/reporting/tables").headers(bearer))
                .andExpect(status().isOk()).andReturn());

        assertThat(names(catalogs.path("data"))).containsExactly("sales");
        assertThat(names(schemas.path("data"))).containsExactly("reporting");
        assertThat(names(tables.path("data"))).containsExactly("orders");
        assertThat(catalogs.toString()).doesNotContain("restricted", "credential-value");
    }

    private void assertRuntimeMetadataMovesFromPendingToReady(HttpHeaders bearer) throws Exception {
        MvcResult pendingResult = mvc.perform(get(
                        "/api/metadata/sales/reporting/orders/runtime/snapshots").headers(bearer))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andReturn();
        UUID queryId = UUID.fromString(json(pendingResult).path("queryId").asText());
        assertPersistedBackend(queryId, "FLINK");
        RuntimeDescriptor descriptor = descriptor(queryId, flink.awaitSubmission(queryId).jobToken());
        Path output = writeResult(descriptor.resultPath(), "data.json", """
                {"columns":["snapshot_id"],"types":["BIGINT"],"rows":[[7]],"truncated":false}
                """);
        callback(queryId, descriptor.jobToken(), "RUNNING", null, null);
        callback(queryId, descriptor.jobToken(), "FINISHED", output.toUri(), "JSON");

        mvc.perform(get("/api/metadata/sales/reporting/orders/runtime/snapshots").headers(bearer))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("READY"))
                .andExpect(jsonPath("$.data.rows[0][0]").value(7))
                .andExpect(jsonPath("$.queryId").doesNotExist());
    }

    private void assertPreviewLifecycleAndSignedDownload(HttpHeaders bearer, UUID queryId) throws Exception {
        mvc.perform(get("/api/queries/{queryId}/status", queryId).headers(bearer))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("SUBMITTED"))
                .andExpect(jsonPath("$.downloadable").value(false));

        RuntimeDescriptor descriptor = descriptor(queryId, flink.awaitSubmission(queryId).jobToken());
        Path output = writeResult(descriptor.resultPath(), "data.json", """
                {"columns":["id"],"types":["BIGINT"],"rows":[[1]],"truncated":false}
                """);
        callback(queryId, descriptor.jobToken(), "RUNNING", null, null);
        callback(queryId, descriptor.jobToken(), "FINISHED", output.toUri(), "JSON");

        mvc.perform(get("/api/queries/{queryId}/status", queryId).headers(bearer))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("FINISHED"))
                .andExpect(jsonPath("$.downloadable").value(true));
        JsonNode grant = json(mvc.perform(get("/api/queries/{queryId}/download", queryId).headers(bearer))
                .andExpect(status().isOk()).andReturn());
        URI download = URI.create(grant.path("downloadUrl").asText());
        mvc.perform(get(download.getRawPath() + "?" + download.getRawQuery()).headers(bearer))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.rows[0][0]").value(1));
    }

    private void assertNonterminalCancellationCleansOnlyItsPrefix(HttpHeaders bearer, UUID queryId) throws Exception {
        Path taskPrefix = createPendingOutput(queryId);
        Path adjacent = resultRoot.resolve("keep/adjacent.txt");
        Files.createDirectories(adjacent.getParent());
        Files.writeString(adjacent, "keep");

        mvc.perform(post("/api/queries/{queryId}/cancel", queryId).headers(bearer))
                .andExpect(status().isAccepted());

        assertThat(taskPrefix).doesNotExist();
        assertThat(adjacent).exists();
        assertThat(flink.cancellationAttempts(queryId)).isEqualTo(1);
        mvc.perform(get("/api/queries/{queryId}/status", queryId).headers(bearer))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"));
    }

    private void assertFailedCleanupRemainsDurableAndRecovers(HttpHeaders bearer, UUID queryId) throws Exception {
        Path taskPrefix = createPendingOutput(queryId);
        flink.failNextCancellation(queryId);

        mvc.perform(post("/api/queries/{queryId}/cancel", queryId).headers(bearer))
                .andExpect(status().isInternalServerError());

        assertThat(taskPrefix).doesNotExist();
        assertThat(jdbc.queryForObject(
                "SELECT dispatch_state FROM query_dispatch_outbox WHERE query_id = ? AND attempt = 0",
                String.class, queryId)).isEqualTo("CANCEL_PENDING");
        mvc.perform(get("/api/queries/{queryId}/status", queryId).headers(bearer))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"));

        clock.advance(Duration.ofSeconds(6));
        assertThat(submissions.recoverPendingCancellations(10)).isEqualTo(1);
        assertThat(flink.cancellationAttempts(queryId)).isEqualTo(2);
        assertThat(jdbc.queryForObject(
                "SELECT dispatch_state FROM query_dispatch_outbox WHERE query_id = ? AND attempt = 0",
                String.class, queryId)).isEqualTo("CANCELLED");
    }

    private UUID submitHidden(String tenantId, String requesterId, String key) {
        return submissions.submit(new QuerySubmission(
                tenantId, requesterId, "PREVIEW", "{}", key,
                "sales", "reporting", "SELECT id FROM orders", "CSV")).queryId();
    }

    private UUID submitViaHttp(HttpHeaders bearer, String intent, String key, String sql) throws Exception {
        String request = JSON.writeValueAsString(Map.of(
                "intent", intent,
                "catalog", "sales",
                "schema", "reporting",
                "sql", sql,
                "exportFormat", "CSV"));
        MvcResult result = mvc.perform(post("/api/queries")
                        .headers(bearer)
                        .header("Idempotency-Key", key)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(request))
                .andExpect(status().isAccepted())
                .andReturn();
        return UUID.fromString(json(result).path("queryId").asText());
    }

    private void assertPersistedBackend(UUID queryId, String expected) {
        assertThat(jdbc.queryForObject(
                "SELECT execution_backend FROM query_job WHERE query_id = ? AND attempt = 0",
                String.class,
                queryId)).isEqualTo(expected);
    }

    private Path createPendingOutput(UUID queryId) throws Exception {
        Path prefix = Path.of(URI.create(flink.awaitSubmission(queryId).resultPath()));
        Files.createDirectories(prefix);
        Files.writeString(prefix.resolve("partial.tmp"), "partial");
        return prefix;
    }

    private RuntimeDescriptor descriptor(UUID queryId, String initialJobToken) throws Exception {
        MvcResult result = mvc.perform(get(
                        "/internal/query-jobs/{queryId}/attempts/0/runtime-descriptor", queryId)
                        .header("X-Job-Token", initialJobToken))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode descriptor = json(result);
        return new RuntimeDescriptor(descriptor.path("resultPath").asText(), descriptor.path("jobToken").asText());
    }

    private void callback(UUID queryId, String jobToken, String status, URI resultPath, String format)
            throws Exception {
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("queryId", queryId);
        event.put("attempt", 0);
        event.put("eventId", UUID.randomUUID());
        event.put("status", status);
        event.put("jobToken", jobToken);
        if (resultPath != null) {
            event.put("resultPath", resultPath);
            event.put("resultFormat", format);
        }
        mvc.perform(post("/internal/query-events")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON.writeValueAsBytes(event)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.applied").value(true));
    }

    private static Path writeResult(String resultPath, String fileName, String content) throws Exception {
        Path output = Path.of(URI.create(resultPath)).resolve(fileName);
        Files.createDirectories(output.getParent());
        Files.writeString(output, content);
        return output;
    }

    private String login() throws Exception {
        String request = JSON.writeValueAsString(Map.of(
                "username", BOOTSTRAP_USERNAME,
                "password", BOOTSTRAP_PASSWORD,
                "tenantId", "forged-tenant",
                "requesterId", "forged-requester"));
        MvcResult result = mvc.perform(post("/api/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(request))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tokenType").value("Bearer"))
                .andReturn();
        return json(result).path("accessToken").asText();
    }

    private static HttpHeaders bearer(String accessToken) {
        HttpHeaders headers = new HttpHeaders();
        headers.setBearerAuth(accessToken);
        return headers;
    }

    private static JsonNode json(MvcResult result) throws Exception {
        return JSON.readTree(result.getResponse().getContentAsByteArray());
    }

    private static List<String> names(JsonNode resources) {
        List<String> names = new ArrayList<>();
        resources.forEach(resource -> names.add(resource.path("name").asText()));
        return names;
    }

    private static List<UUID> ids(JsonNode jobs) {
        List<UUID> ids = new ArrayList<>();
        jobs.forEach(job -> ids.add(UUID.fromString(job.path("queryId").asText())));
        return ids;
    }

    private static List<String> eventTypes(JsonNode audit) {
        List<String> eventTypes = new ArrayList<>();
        audit.forEach(event -> eventTypes.add(event.path("eventType").asText()));
        return eventTypes;
    }

    private static void stubGravitino() {
        GRAVITINO.resetAll();
        GRAVITINO.stubFor(com.github.tomakehurst.wiremock.client.WireMock.get(
                        urlEqualTo("/api/metalakes/acceptance/catalogs"))
                .willReturn(aResponse().withHeader("Content-Type", "application/json").withBody("""
                        {"code":0,"identifiers":[
                          {"namespace":["acceptance"],"name":"sales"},
                          {"namespace":["acceptance"],"name":"restricted"}
                        ]}
                        """)));
        GRAVITINO.stubFor(com.github.tomakehurst.wiremock.client.WireMock.get(
                        urlEqualTo("/api/metalakes/acceptance/catalogs/sales/schemas"))
                .willReturn(aResponse().withHeader("Content-Type", "application/json").withBody("""
                        {"code":0,"identifiers":[{"name":"reporting"},{"name":"private"}]}
                        """)));
        GRAVITINO.stubFor(com.github.tomakehurst.wiremock.client.WireMock.get(urlEqualTo(
                        "/api/metalakes/acceptance/catalogs/sales/schemas/reporting/tables"))
                .willReturn(aResponse().withHeader("Content-Type", "application/json").withBody("""
                        {"code":0,"identifiers":[{"name":"orders"},{"name":"payments"}]}
                        """)));
    }

    @TestConfiguration
    static class AcceptanceConfiguration {

        @Bean
        @Primary
        RecordingFlinkJobGateway recordingFlinkJobGateway() {
            return new RecordingFlinkJobGateway();
        }

        @Bean
        @Primary
        MutableClock acceptanceClock() {
            return new MutableClock(Instant.now());
        }
    }

    static final class RecordingFlinkJobGateway implements FlinkJobGateway {
        private final Map<UUID, Submission> submissions = new LinkedHashMap<>();
        private final Map<UUID, Integer> cancellationAttempts = new LinkedHashMap<>();
        private UUID failNextCancellation;

        @Override
        public synchronized void submit(QueryJob job, String resultPath, String jobToken) {
            submissions.put(job.queryId(), new Submission(resultPath, jobToken));
            notifyAll();
        }

        @Override
        public synchronized void cancel(QueryJob job) {
            cancellationAttempts.merge(job.queryId(), 1, Integer::sum);
            if (job.queryId().equals(failNextCancellation)) {
                failNextCancellation = null;
                throw new IllegalStateException("simulated Flink cleanup failure");
            }
        }

        synchronized Submission awaitSubmission(UUID queryId) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            Submission submission;
            while ((submission = submissions.get(queryId)) == null) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    break;
                }
                TimeUnit.NANOSECONDS.timedWait(this, remaining);
            }
            if (submission == null) {
                throw new AssertionError("Missing Flink submission for " + queryId);
            }
            return submission;
        }

        synchronized void failNextCancellation(UUID queryId) {
            failNextCancellation = queryId;
        }

        synchronized int cancellationAttempts(UUID queryId) {
            return cancellationAttempts.getOrDefault(queryId, 0);
        }

        synchronized void clear() {
            submissions.clear();
            cancellationAttempts.clear();
            failNextCancellation = null;
        }
    }

    static final class MutableClock extends Clock {
        private Instant now;

        private MutableClock(Instant now) {
            this.now = now;
        }

        synchronized void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public synchronized Instant instant() {
            return now;
        }
    }

    private record Submission(String resultPath, String jobToken) {
    }

    private record RuntimeDescriptor(String resultPath, String jobToken) {
    }
}
