package com.company.paimon.gateway.job;

import com.company.paimon.gateway.result.ResultPathFactory;
import com.company.paimon.gateway.flink.FlinkJobGateway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import com.company.paimon.gateway.result.JdbcQueryResultRepository;
import com.company.paimon.gateway.result.ResultAccessService;

import static com.company.paimon.gateway.job.QueryStatus.FINISHED;
import static com.company.paimon.gateway.job.QueryStatus.RUNNING;
import static org.assertj.core.api.Assertions.assertThat;

class QuerySubmissionServiceTest {

    @TempDir
    Path resultRoot;

    private final InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore();
    private final RecordingFlinkJobGateway flink = new RecordingFlinkJobGateway();
    private final QuerySubmissionService service = new QuerySubmissionService(
            store,
            flink,
            new ResultPathFactory(URI.create("file:///shared/results/")),
            new JobTokenService("test-signing-secret"),
            Clock.fixed(Instant.parse("2026-08-15T03:00:00Z"), ZoneOffset.UTC));

    @Test
    void acceptedPreviewCreatesAnalyzingThenSubmittedJob() {
        QueryJob job = service.submit(submission("key-1"));

        assertThat(job.status()).isEqualTo(QueryStatus.SUBMITTED);
        assertThat(job.policySnapshot()).isEqualTo("{}");
        assertThat(flink.submissions).containsExactly(new FlinkSubmission(
                job.queryId(), job.attempt(), "file:///shared/results/queries/tenant-a/" + job.queryId() + "/0/"));
        assertThat(store.find(job.queryId(), job.attempt())).isEqualTo(job);
    }

    @Test
    void sameIdempotencyKeyReturnsExistingJob() {
        QuerySubmission submission = submission("key-1");

        QueryJob first = service.submit(submission);
        QueryJob duplicate = service.submit(submission);

        assertThat(duplicate).isEqualTo(first);
        assertThat(flink.submissions).hasSize(1);
    }

    @Test
    void duplicateFinishedCallbackDoesNotCreateSecondResult() {
        QueryJob submitted = service.submit(submission("key-1"));
        service.applyCallback(new QueryCallback(
                submitted.queryId(),
                submitted.attempt(),
                java.util.UUID.randomUUID(),
                RUNNING,
                service.jobToken(submitted)));
        QueryCallback finished = new QueryCallback(
                submitted.queryId(),
                submitted.attempt(),
                java.util.UUID.randomUUID(),
                FINISHED,
                service.jobToken(submitted));

        QueryJobTransitionResult first = service.applyCallback(finished);
        QueryJobTransitionResult duplicate = service.applyCallback(finished);

        assertThat(first.applied()).isTrue();
        assertThat(duplicate.applied()).isFalse();
        assertThat(duplicate.job().status()).isEqualTo(FINISHED);
        assertThat(store.find(submitted.queryId(), submitted.attempt()).status()).isEqualTo(FINISHED);
    }

    @Test
    void validJobTokenReturnsOnlyTheServerIssuedRuntimeDescriptor() {
        QueryJob submitted = service.submit(new QuerySubmission(
                "tenant-a", "requester-a", "PREVIEW", "{}", "key-runtime", "sales", "reporting",
                "SELECT order_id FROM orders LIMIT 10"));

        RuntimeDescriptor descriptor = service.runtimeDescriptor(
                submitted.queryId(), submitted.attempt(), service.jobToken(submitted));

        assertThat(descriptor.queryId()).isEqualTo(submitted.queryId());
        assertThat(descriptor.attempt()).isZero();
        assertThat(descriptor.intent()).isEqualTo("PREVIEW");
        assertThat(descriptor.sql()).isEqualTo("SELECT order_id FROM orders LIMIT 10");
        assertThat(descriptor.catalog()).isEqualTo("sales");
        assertThat(descriptor.schema()).isEqualTo("reporting");
        assertThat(descriptor.gravitinoUrl()).isEqualTo("http://localhost:8090");
        assertThat(descriptor.metalake()).isEqualTo("default");
        assertThat(descriptor.exportFormat()).isEqualTo("CSV");
        assertThat(descriptor.resultPath()).isEqualTo("file:///shared/results/queries/tenant-a/" + submitted.queryId() + "/0/");
        assertThat(descriptor.maxRows()).isEqualTo(100);
        assertThat(descriptor.callbackUrl()).isEqualTo("http://localhost:8080/internal/query-events");
        assertThat(descriptor.jobToken()).isEqualTo(service.jobToken(submitted));
    }

    @Test
    void invalidJobTokenCannotReadRuntimeDescriptor() {
        QueryJob submitted = service.submit(new QuerySubmission(
                "tenant-a", "requester-a", "PREVIEW", "{}", "key-invalid-runtime", "sales", "reporting",
                "SELECT order_id FROM orders LIMIT 10"));

        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                service.runtimeDescriptor(submitted.queryId(), submitted.attempt(), "invalid-token"))
                .isInstanceOf(SecurityException.class)
                .hasMessage("Invalid job token");
    }

    @Test
    void acceptedFinishedCallbackPersistsValidatedResultMetadata() throws Exception {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                "jdbc:h2:mem:callback-result;MODE=PostgreSQL;DB_CLOSE_DELAY=-1", "sa", "");
        Flyway.configure().dataSource(dataSource).load().migrate();
        ResultPathFactory callbackPaths = new ResultPathFactory(resultRoot.toUri());
        ResultAccessService resultAccess = new ResultAccessService(
                callbackPaths,
                new JdbcQueryResultRepository(new JdbcTemplate(dataSource)),
                Clock.fixed(Instant.parse("2026-08-15T03:00:00Z"), ZoneOffset.UTC),
                java.time.Duration.ofMinutes(5),
                "result-secret",
                URI.create("http://gateway.test/api/query-results/download"));
        QuerySubmissionService callbackService = new QuerySubmissionService(
                new InMemoryQueryJobTransitionStore(), flink, callbackPaths,
                new JobTokenService("test-signing-secret"),
                Clock.fixed(Instant.parse("2026-08-15T03:00:00Z"), ZoneOffset.UTC),
                RuntimeDescriptorSettings.defaults(), resultAccess);
        QueryJob submitted = callbackService.submit(new QuerySubmission(
                "tenant-a", "requester-a", "EXPORT", "{}", "key-export", "sales", "reporting",
                "SELECT order_id FROM orders", "PARQUET"));
        callbackService.applyCallback(new QueryCallback(
                submitted.queryId(), 0, UUID.randomUUID(), RUNNING, callbackService.jobToken(submitted)));
        Path output = Path.of(URI.create(callbackPaths.resultPath("tenant-a", submitted.queryId(), 0)))
                .resolve("data.parquet");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "PAR1-result");

        callbackService.applyCallback(new QueryCallback(
                submitted.queryId(), 0, UUID.randomUUID(), FINISHED, callbackService.jobToken(submitted),
                output.toUri(), "PARQUET"));

        assertThat(new JdbcTemplate(dataSource).queryForObject(
                "SELECT format FROM query_result WHERE query_id = ? AND attempt = 0",
                String.class, submitted.queryId())).isEqualTo("PARQUET");
    }

    private static final class RecordingFlinkJobGateway implements FlinkJobGateway {
        private final List<FlinkSubmission> submissions = new ArrayList<>();

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
            submissions.add(new FlinkSubmission(job.queryId(), job.attempt(), resultPath));
        }

        @Override
        public void cancel(QueryJob job) {
        }
    }

    private record FlinkSubmission(java.util.UUID queryId, int attempt, String resultPath) {
    }

    private static QuerySubmission submission(String idempotencyKey) {
        return new QuerySubmission(
                "tenant-a", "requester-a", "PREVIEW", "{}", idempotencyKey, "sales", "reporting",
                "SELECT order_id FROM orders LIMIT 10");
    }
}
