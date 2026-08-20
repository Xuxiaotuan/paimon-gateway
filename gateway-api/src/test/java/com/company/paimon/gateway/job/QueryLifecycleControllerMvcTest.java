package com.company.paimon.gateway.job;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.auth.SecurityConfig;
import com.company.paimon.gateway.flink.FlinkJobGateway;
import com.company.paimon.gateway.policy.TablePolicyService;
import com.company.paimon.gateway.result.JdbcQueryResultRepository;
import com.company.paimon.gateway.result.QueryResultRepository;
import com.company.paimon.gateway.result.ResultAccessService;
import com.company.paimon.gateway.result.ResultDownloadController;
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
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import javax.sql.DataSource;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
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
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest({
        QueryController.class,
        RunnerCallbackController.class,
        RuntimeDescriptorController.class,
        QueryLifecycleController.class,
        ResultDownloadController.class})
@Import({QueryLifecycleControllerMvcTest.TestConfig.class, SecurityConfig.class})
class QueryLifecycleControllerMvcTest {

    @Autowired
    private MockMvc mvc;

    @Autowired
    private TestRequestContextResolver contexts;

    @Autowired
    private RecordingFlinkJobGateway flink;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private TablePolicyService policies;

    @BeforeEach
    void resetContext() {
        TrustedRequestContext context = new TrustedRequestContext("tenant-a", "owner-a");
        contexts.set(context);
        flink.clear();
        jdbc.update("DELETE FROM query_audit_event");
        jdbc.update("DELETE FROM table_policy_version");
        policies.put(context, "sales", "reporting", "orders", 0,
                new TablePolicyService.PolicyDefinition(true, true, false, List.of()));
    }

    @Test
    void ownerCanRequestGrantAndStreamCompletedExport() throws Exception {
        CompletedExport export = completeExport("download-flow");

        MvcResult grantResult = mvc.perform(get("/api/queries/{queryId}/download", export.queryId()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.downloadUrl").isNotEmpty())
                .andReturn();
        String downloadUrl = JsonPath.read(grantResult.getResponse().getContentAsString(), "$.downloadUrl");
        URI grant = URI.create(downloadUrl);
        String token = grant.getRawQuery().substring("token=".length());

        mvc.perform(get(grant.getPath()).queryParam("token", token))
                .andExpect(status().isOk())
                .andExpect(content().contentType("text/csv"))
                .andExpect(content().string("id\n1\n"));
    }

    @Test
    void crossTenantDownloadIsForbidden() throws Exception {
        CompletedExport export = completeExport("forbidden-flow");
        contexts.set(new TrustedRequestContext("tenant-b", "owner-a"));

        mvc.perform(get("/api/queries/{queryId}/download", export.queryId()))
                .andExpect(status().isForbidden());
    }

    @Test
    void cancellationRevokesExistingGrantAndCallsFlinkGateway() throws Exception {
        CompletedExport export = completeExport("cancel-flow");
        MvcResult grantResult = mvc.perform(get("/api/queries/{queryId}/download", export.queryId())).andReturn();
        URI grant = URI.create(JsonPath.read(grantResult.getResponse().getContentAsString(), "$.downloadUrl"));

        mvc.perform(post("/api/queries/{queryId}/cancel", export.queryId()))
                .andExpect(status().isAccepted());

        assertThat(flink.cancelled).containsExactly(export.queryId());
        assertThat(export.output()).doesNotExist();
        mvc.perform(get(grant.getPath()).queryParam("token", grant.getRawQuery().substring("token=".length())))
                .andExpect(status().isGone());
    }

    private CompletedExport completeExport(String idempotencyKey) throws Exception {
        MvcResult submit = mvc.perform(post("/api/queries")
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"intent":"EXPORT","policySnapshot":"{}","catalog":"sales",
                                 "schema":"reporting","sql":"SELECT id FROM orders","exportFormat":"CSV"}
                                """))
                .andExpect(status().isAccepted())
                .andReturn();
        UUID queryId = UUID.fromString(JsonPath.read(submit.getResponse().getContentAsString(), "$.queryId"));
        FlinkSubmission submission = flink.submissions.get(0);
        Path output = Path.of(URI.create(submission.resultPath())).resolve("data.csv");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "id\n1\n");
        callback(queryId, "RUNNING", submission.jobToken(), null);
        callback(queryId, "FINISHED", submission.jobToken(), output.toUri());
        return new CompletedExport(queryId, output);
    }

    private void callback(UUID queryId, String status, String jobToken, URI resultPath) throws Exception {
        String result = resultPath == null ? "" : ",\"resultPath\":\"" + resultPath + "\",\"resultFormat\":\"CSV\"";
        mvc.perform(post("/internal/query-events")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"queryId\":\"" + queryId + "\",\"attempt\":0,\"eventId\":\""
                                + UUID.randomUUID() + "\",\"status\":\"" + status + "\",\"jobToken\":\""
                                + jobToken + "\"" + result + "}"))
                .andExpect(status().isOk());
    }

    @TestConfiguration
    static class TestConfig {

        @Bean
        TestRequestContextResolver trustedRequestContextResolver() {
            return new TestRequestContextResolver();
        }

        @Bean
        Clock clock() {
            return Clock.fixed(Instant.parse("2026-08-18T12:00:00Z"), ZoneOffset.UTC);
        }

        @Bean
        ResultPathFactory resultPathFactory() throws Exception {
            return new ResultPathFactory(Files.createTempDirectory("lifecycle-mvc-results").toUri());
        }

        @Bean
        DataSource dataSource() {
            DriverManagerDataSource dataSource = new DriverManagerDataSource(
                    "jdbc:h2:mem:lifecycle-mvc;MODE=PostgreSQL;DB_CLOSE_DELAY=-1", "sa", "");
            Flyway.configure().dataSource(dataSource).load().migrate();
            return dataSource;
        }

        @Bean
        JdbcTemplate jdbcTemplate(DataSource dataSource) {
            return new JdbcTemplate(dataSource);
        }

        @Bean
        QueryResultRepository queryResultRepository(JdbcTemplate jdbc) {
            return new JdbcQueryResultRepository(jdbc);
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
        ResultAccessService resultAccessService(
                ResultPathFactory paths, QueryResultRepository results, Clock clock) {
            return new ResultAccessService(paths, results, clock, Duration.ofMinutes(5), "mvc-result-secret",
                    URI.create("http://localhost/api/query-results/download"));
        }

        @Bean
        RecordingFlinkJobGateway flinkJobGateway() {
            return new RecordingFlinkJobGateway();
        }

        @Bean
        InMemoryQueryJobTransitionStore queryJobTransitionStore() {
            return new InMemoryQueryJobTransitionStore();
        }

        @Bean
        QuerySubmissionService querySubmissionService(
                InMemoryQueryJobTransitionStore store, RecordingFlinkJobGateway flink, ResultPathFactory paths,
                Clock clock, ResultAccessService access, QueryAuditService audit) {
            return new QuerySubmissionService(store, flink, paths, new JobTokenService("mvc-job-secret"), clock,
                    RuntimeDescriptorSettings.defaults(), access, audit);
        }

        @Bean
        QueryCleanupService queryCleanupService(
                ResultPathFactory paths, ResultAccessService access, RecordingFlinkJobGateway flink) {
            return new QueryCleanupService(paths, access, flink);
        }

        @Bean
        QueryLifecycleService queryLifecycleService(
                QuerySubmissionService submissions,
                QueryCleanupService cleanup,
                ResultAccessService access,
                QueryAuditService audit) {
            return new QueryLifecycleService(submissions, cleanup, access, audit);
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
        private final List<UUID> cancelled = new ArrayList<>();

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
            submissions.add(new FlinkSubmission(job.queryId(), resultPath, jobToken));
        }

        @Override
        public void cancel(QueryJob job) {
            cancelled.add(job.queryId());
        }

        void clear() {
            submissions.clear();
            cancelled.clear();
        }
    }

    private record FlinkSubmission(UUID queryId, String resultPath, String jobToken) {
    }

    private record CompletedExport(UUID queryId, Path output) {
    }
}
