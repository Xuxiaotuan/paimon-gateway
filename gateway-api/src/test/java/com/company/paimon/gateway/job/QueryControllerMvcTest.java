package com.company.paimon.gateway.job;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.execution.QueryExecutionEventService;
import com.company.paimon.gateway.auth.SecurityConfig;
import com.company.paimon.gateway.flink.FlinkJobGateway;
import com.company.paimon.gateway.policy.TablePolicyService;
import com.company.paimon.gateway.result.ResultPathFactory;
import com.company.paimon.gateway.sql.SqlAnalyzer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jayway.jsonpath.JsonPath;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import javax.sql.DataSource;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest({QueryController.class, RunnerCallbackController.class, RuntimeDescriptorController.class})
@Import({QueryControllerMvcTest.TestConfig.class, SecurityConfig.class})
class QueryControllerMvcTest {

    @Autowired
    private MockMvc mvc;

    @Autowired
    private TestRequestContextResolver contexts;

    @Autowired
    private RecordingFlinkJobGateway flink;

    @Autowired
    private JobTokenService jobTokens;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private TablePolicyService policies;

    @BeforeEach
    void setTrustedContext() {
        TrustedRequestContext context = new TrustedRequestContext("trusted-tenant", "trusted-requester");
        contexts.set(context);
        flink.clear();
        jdbc.update("DELETE FROM query_audit_event");
        jdbc.update("DELETE FROM table_policy_version");
        policies.put(context, "sales", "reporting", "orders", 0,
                new TablePolicyService.PolicyDefinition(true, true, false, List.of()));
    }

    @Test
    void postQueryReturnsAcceptedQueryIdAndUsesTrustedTenantPath() throws Exception {
        MvcResult result = submit("request-key-path", "{\"tenantId\":\"client-tenant\",\"requesterId\":\"client-requester\",\"intent\":\"PREVIEW\",\"policySnapshot\":\"{}\",\"catalog\":\"sales\",\"schema\":\"reporting\",\"sql\":\"SELECT order_id FROM orders LIMIT 10\"}")
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.queryId").isNotEmpty())
                .andReturn();

        String queryId = JsonPath.read(result.getResponse().getContentAsString(), "$.queryId");
        assertThat(flink.submissions).hasSize(1);
        FlinkSubmission submission = flink.submissions.get(0);
        assertThat(submission.queryId()).isEqualTo(UUID.fromString(queryId));
        assertThat(submission.resultPath()).isEqualTo(
                "file:///shared/results/queries/trusted-tenant/" + queryId + "/0/");
        assertThat(submission.requesterId()).isEqualTo("trusted-requester");
    }

    @Test
    void missingTrustedContextIsDeniedWithoutCreatingJob() throws Exception {
        contexts.set(null);

        submit("request-key-missing-context", "{\"intent\":\"PREVIEW\",\"policySnapshot\":\"{}\"}")
                .andExpect(status().isForbidden());

        assertThat(flink.submissions).isEmpty();
    }

    @Test
    void publicQueryEndpointRejectsRuntimeMetadataIntentWithoutCreatingJob() throws Exception {
        submit("request-key-runtime-metadata", "{\"intent\":\"RUNTIME_METADATA\",\"catalog\":\"sales\","
                        + "\"schema\":\"reporting\",\"sql\":\"SELECT * FROM orders$snapshots\"}")
                .andExpect(status().isBadRequest());

        assertThat(flink.submissions).isEmpty();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM query_job", Integer.class)).isZero();
    }

    @Test
    void duplicateCallbackReturnsAppliedFalse() throws Exception {
        String queryId = queryId(submit("request-key-duplicate-callback", "{\"intent\":\"PREVIEW\",\"policySnapshot\":\"{}\",\"catalog\":\"sales\",\"schema\":\"reporting\",\"sql\":\"SELECT order_id FROM orders LIMIT 10\"}").andReturn());
        FlinkSubmission submission = flink.submissions.get(0);
        postCallback(queryId, UUID.randomUUID(), "RUNNING", submission.jobToken()).andExpect(status().isOk());
        UUID finishedEvent = UUID.randomUUID();

        postCallback(queryId, finishedEvent, "FAILED", submission.jobToken())
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.applied").value(true));
        postCallback(queryId, finishedEvent, "FAILED", submission.jobToken())
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.applied").value(false));
    }

    @Test
    void terminalCallbackBridgesMissingRunningEventAtomically() throws Exception {
        String queryId = queryId(submit(
                "request-key-out-of-order",
                "{\"intent\":\"PREVIEW\",\"catalog\":\"sales\",\"schema\":\"reporting\","
                        + "\"sql\":\"SELECT order_id FROM orders LIMIT 10\"}").andReturn());
        String token = flink.submissions.get(0).jobToken();
        UUID finishedEvent = UUID.randomUUID();

        postCallback(queryId, finishedEvent, "FAILED", token)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.applied").value(true));
        postCallback(queryId, finishedEvent, "FAILED", token)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.applied").value(false));
        postCallback(queryId, UUID.randomUUID(), "RUNNING", token)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.applied").value(false));
    }

    @Test
    void missingCallbackTokenIsRejected() throws Exception {
        String queryId = queryId(submit("request-key-missing-token", "{\"intent\":\"PREVIEW\",\"policySnapshot\":\"{}\",\"catalog\":\"sales\",\"schema\":\"reporting\",\"sql\":\"SELECT order_id FROM orders LIMIT 10\"}").andReturn());

        mvc.perform(post("/internal/query-events")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"queryId\":\"" + queryId + "\",\"attempt\":0,\"eventId\":\"" + UUID.randomUUID() + "\",\"status\":\"RUNNING\"}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void invalidCallbackTokenIsRejected() throws Exception {
        String queryId = queryId(submit("request-key-invalid-token", "{\"intent\":\"PREVIEW\",\"policySnapshot\":\"{}\",\"catalog\":\"sales\",\"schema\":\"reporting\",\"sql\":\"SELECT order_id FROM orders LIMIT 10\"}").andReturn());

        postCallback(queryId, UUID.randomUUID(), "RUNNING", "invalid-token")
                .andExpect(status().isUnauthorized());
    }

    @Test
    void runtimeDescriptorRequiresAValidJobTokenAndDoesNotExposeCatalogProperties() throws Exception {
        String queryId = queryId(submit("request-key-runtime", "{\"intent\":\"PREVIEW\",\"policySnapshot\":\"{}\",\"catalog\":\"sales\",\"schema\":\"reporting\",\"sql\":\"SELECT order_id FROM orders LIMIT 10\"}").andReturn());
        String jobToken = flink.submissions.get(0).jobToken();

        MvcResult descriptor = mvc.perform(get("/internal/query-jobs/{queryId}/attempts/{attempt}/runtime-descriptor", queryId, 0)
                        .header("X-Job-Token", jobToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.queryId").value(queryId))
                .andExpect(jsonPath("$.attempt").value(0))
                .andExpect(jsonPath("$.sql").value("SELECT order_id FROM orders LIMIT 10"))
                .andExpect(jsonPath("$.catalog").value("sales"))
                .andExpect(jsonPath("$.schema").value("reporting"))
                .andExpect(jsonPath("$.gravitinoUrl").value("http://localhost:8090"))
                .andExpect(jsonPath("$.intent").value("PREVIEW"))
                .andExpect(jsonPath("$.metalake").value("default"))
                .andExpect(jsonPath("$.exportFormat").value("CSV"))
                .andExpect(jsonPath("$.resultPath").value(
                        "file:///shared/results/queries/trusted-tenant/" + queryId + "/0/"))
                .andExpect(jsonPath("$.maxRows").value(1000))
                .andExpect(jsonPath("$.callbackUrl").value("http://localhost:8080/internal/query-events"))
                .andExpect(jsonPath("$.catalogProperties").doesNotExist())
                .andReturn();
        QueryJob job = flink.submissions.get(0).job();
        String descriptorToken = JsonPath.read(descriptor.getResponse().getContentAsString(), "$.jobToken");
        assertThat(jobTokens.verifies(job, descriptorToken)).isTrue();

        mvc.perform(get("/internal/query-jobs/{queryId}/attempts/{attempt}/runtime-descriptor", queryId, 0)
                        .header("X-Job-Token", "invalid-token"))
                .andExpect(status().isUnauthorized());
    }

    private org.springframework.test.web.servlet.ResultActions submit(String idempotencyKey, String body) throws Exception {
        return mvc.perform(post("/api/queries")
                .header("Idempotency-Key", idempotencyKey)
                .contentType(MediaType.APPLICATION_JSON)
                .content(body));
    }

    private org.springframework.test.web.servlet.ResultActions postCallback(
            String queryId, UUID eventId, String status, String jobToken) throws Exception {
        return mvc.perform(post("/internal/query-events")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"queryId\":\"" + queryId + "\",\"attempt\":0,\"eventId\":\"" + eventId
                        + "\",\"status\":\"" + status + "\",\"jobToken\":\"" + jobToken + "\"}"));
    }

    private String queryId(MvcResult result) throws Exception {
        assertThat(result.getResponse().getStatus()).isEqualTo(202);
        return JsonPath.read(result.getResponse().getContentAsString(), "$.queryId");
    }

    @TestConfiguration
    static class TestConfig {

        @Bean
        @Primary
        TestRequestContextResolver trustedRequestContextResolver() {
            return new TestRequestContextResolver();
        }

        @Bean
        RecordingFlinkJobGateway recordingFlinkJobGateway() {
            return new RecordingFlinkJobGateway();
        }

        @Bean
        DataSource dataSource() {
            DriverManagerDataSource dataSource = new DriverManagerDataSource(
                    "jdbc:h2:mem:query-controller-mvc;MODE=PostgreSQL;DB_CLOSE_DELAY=-1", "sa", "");
            Flyway.configure().dataSource(dataSource).load().migrate();
            return dataSource;
        }

        @Bean
        JdbcTemplate jdbcTemplate(DataSource dataSource) {
            return new JdbcTemplate(dataSource);
        }

        @Bean
        Clock clock() {
            return Clock.fixed(Instant.parse("2026-08-16T02:00:00Z"), ZoneOffset.UTC);
        }

        @Bean
        JobTokenService jobTokenService(Clock clock) {
            return new JobTokenService("mvc-test-secret", clock, Duration.ofHours(24));
        }

        @Bean
        TablePolicyService tablePolicyService(JdbcTemplate jdbc, ObjectMapper json, Clock clock) {
            return new TablePolicyService(jdbc, json, clock);
        }

        @Bean
        QueryAuditService queryAuditService(JdbcTemplate jdbc, Clock clock) {
            return new QueryAuditService(jdbc, clock);
        }

        @Bean
        SqlAnalyzer sqlAnalyzer() {
            return new SqlAnalyzer();
        }

        @Bean
        @Primary
        QuerySubmissionService querySubmissionService(
                RecordingFlinkJobGateway flinkJobGateway, JobTokenService jobTokenService, Clock clock) {
            return new QuerySubmissionService(
                    new InMemoryQueryJobTransitionStore(),
                    flinkJobGateway,
                    new ResultPathFactory(URI.create("file:///shared/results/")),
                    jobTokenService,
                    clock);
        }

        @Bean
        QueryExecutionEventService queryExecutionEventService(QuerySubmissionService submissions) {
            return submissions.executionEvents();
        }
    }

    static final class TestRequestContextResolver implements TrustedRequestContextResolver {
        private TrustedRequestContext context;

        void set(TrustedRequestContext context) {
            this.context = context;
        }

        @Override
        public Optional<TrustedRequestContext> resolve() {
            return Optional.ofNullable(context);
        }
    }

    static final class RecordingFlinkJobGateway implements FlinkJobGateway {
        private final List<FlinkSubmission> submissions = new ArrayList<>();

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
            submissions.add(new FlinkSubmission(job.queryId(), resultPath, job.requesterId(), jobToken, job));
        }

        @Override
        public void cancel(QueryJob job) {
        }

        void clear() {
            submissions.clear();
        }
    }

    private record FlinkSubmission(
            UUID queryId, String resultPath, String requesterId, String jobToken, QueryJob job) {
    }
}
