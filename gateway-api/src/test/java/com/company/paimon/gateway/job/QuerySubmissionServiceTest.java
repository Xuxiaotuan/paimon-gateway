package com.company.paimon.gateway.job;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.execution.QueryExecutionBackend;
import com.company.paimon.gateway.execution.QueryExecutionRouter;
import com.company.paimon.gateway.result.ResultPathFactory;
import com.company.paimon.gateway.flink.FlinkJobGateway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZoneId;
import java.net.URI;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import com.company.paimon.gateway.result.JdbcQueryResultRepository;
import com.company.paimon.gateway.result.ResultAccessService;

import static com.company.paimon.gateway.job.QueryStatus.FINISHED;
import static com.company.paimon.gateway.job.QueryStatus.RUNNING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
    void configuredPreviewBackendIsPersistedAndUsedForDispatch() {
        RecordingExecutionBackend flinkBackend = new RecordingExecutionBackend(ExecutionBackend.FLINK);
        RecordingExecutionBackend pekkoBackend = new RecordingExecutionBackend(ExecutionBackend.PEKKO);
        QuerySubmissionService routed = new QuerySubmissionService(
                new InMemoryQueryJobTransitionStore(),
                new QueryExecutionRouter(ExecutionBackend.PEKKO, Map.of(
                        ExecutionBackend.FLINK, flinkBackend,
                        ExecutionBackend.PEKKO, pekkoBackend)),
                new ResultPathFactory(URI.create("file:///shared/results/")),
                new JobTokenService("test-signing-secret"),
                Clock.fixed(Instant.parse("2026-08-15T03:00:00Z"), ZoneOffset.UTC));

        QueryJob job = routed.submit(submission("pekko-preview"));

        assertThat(job.executionBackend()).isEqualTo(ExecutionBackend.PEKKO);
        assertThat(pekkoBackend.submitted).containsExactly(job);
        assertThat(flinkBackend.submitted).isEmpty();
    }

    @Test
    void acceptedSubmissionQueuesDispatchWithoutWaitingForTheBackend() {
        RecordingExecutionBackend backend = new RecordingExecutionBackend(ExecutionBackend.FLINK);
        QueuedExecutor dispatchExecutor = new QueuedExecutor();
        QuerySubmissionService asynchronous = new QuerySubmissionService(
                new InMemoryQueryJobTransitionStore(),
                new QueryExecutionRouter(ExecutionBackend.FLINK, Map.of(ExecutionBackend.FLINK, backend)),
                new ResultPathFactory(URI.create("file:///shared/results/")),
                new JobTokenService("test-signing-secret"),
                Clock.fixed(Instant.parse("2026-08-15T03:00:00Z"), ZoneOffset.UTC),
                dispatchExecutor);

        QueryJob accepted = asynchronous.submit(submission("async-dispatch"));

        assertThat(accepted.status()).isEqualTo(QueryStatus.SUBMITTED);
        assertThat(backend.submitted).isEmpty();
        assertThat(dispatchExecutor.pending()).isEqualTo(1);

        dispatchExecutor.runNext();

        assertThat(backend.submitted).containsExactly(accepted);
    }

    @Test
    void asynchronousDispatchRecordsLowCardinalityMetrics() {
        RecordingExecutionBackend backend = new RecordingExecutionBackend(ExecutionBackend.FLINK);
        QueuedExecutor dispatchExecutor = new QueuedExecutor();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        QuerySubmissionService asynchronous = new QuerySubmissionService(
                new InMemoryQueryJobTransitionStore(),
                new QueryExecutionRouter(ExecutionBackend.FLINK, Map.of(ExecutionBackend.FLINK, backend)),
                new ResultPathFactory(URI.create("file:///shared/results/")),
                new JobTokenService("test-signing-secret"),
                Clock.fixed(Instant.parse("2026-08-15T03:00:00Z"), ZoneOffset.UTC),
                dispatchExecutor,
                new QueryDispatchMetrics(registry));

        asynchronous.submit(submission("async-dispatch-metrics"));

        assertThat(registry.counter(
                "paimon.gateway.query.dispatch.enqueue", "outcome", "queued").count()).isEqualTo(1);
        dispatchExecutor.runNext();
        assertThat(registry.counter(
                "paimon.gateway.query.dispatch.execution", "outcome", "dispatched").count()).isEqualTo(1);
    }

    @Test
    void rejectedDispatchIsObservableAndRemainsRecoverable() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        QuerySubmissionService asynchronous = new QuerySubmissionService(
                new InMemoryQueryJobTransitionStore(),
                new QueryExecutionRouter(ExecutionBackend.FLINK, Map.of(
                        ExecutionBackend.FLINK, new RecordingExecutionBackend(ExecutionBackend.FLINK))),
                new ResultPathFactory(URI.create("file:///shared/results/")),
                new JobTokenService("test-signing-secret"),
                Clock.fixed(Instant.parse("2026-08-15T03:00:00Z"), ZoneOffset.UTC),
                command -> { throw new RejectedExecutionException("queue full"); },
                new QueryDispatchMetrics(registry));

        QueryJob accepted = asynchronous.submit(submission("rejected-dispatch-metrics"));

        assertThat(accepted.status()).isEqualTo(QueryStatus.SUBMITTED);
        assertThat(registry.counter(
                "paimon.gateway.query.dispatch.enqueue", "outcome", "rejected").count()).isEqualTo(1);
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
    void failedExternalDispatchIsRetriedWithTheSameClaim() {
        FailOnceFlinkJobGateway failOnce = new FailOnceFlinkJobGateway();
        QuerySubmissionService retrying = new QuerySubmissionService(
                new InMemoryQueryJobTransitionStore(),
                failOnce,
                new ResultPathFactory(URI.create("file:///shared/results/")),
                new JobTokenService("test-signing-secret"),
                Clock.fixed(Instant.parse("2026-08-15T03:00:00Z"), ZoneOffset.UTC));
        QuerySubmission request = submission("retry-dispatch");

        assertThatThrownBy(() -> retrying.submit(request))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("dispatch failed after claim");
        QueryJob recovered = retrying.submit(request);

        assertThat(failOnce.attemptedQueryIds).containsExactly(recovered.queryId(), recovered.queryId());
        assertThat(failOnce.successfulDispatches).isEqualTo(1);
    }

    @Test
    void submittedAuditIsDurableBeforeExternalDispatchBegins() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                "jdbc:h2:mem:submission-audit-" + UUID.randomUUID()
                        + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "sa",
                "");
        Flyway.configure().dataSource(dataSource).load().migrate();
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        Clock clock = Clock.fixed(Instant.parse("2026-08-15T03:00:00Z"), ZoneOffset.UTC);
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        ResultAccessService access = new ResultAccessService(
                paths,
                new JdbcQueryResultRepository(jdbc),
                clock,
                java.time.Duration.ofMinutes(5),
                "result-secret",
                URI.create("http://gateway.test/api/query-results/download"));
        QueryAuditService audit = new QueryAuditService(jdbc, clock);
        AuditObservingFlinkJobGateway observingGateway = new AuditObservingFlinkJobGateway(jdbc);
        QuerySubmissionService audited = new QuerySubmissionService(
                new InMemoryQueryJobTransitionStore(),
                observingGateway,
                paths,
                new JobTokenService("test-signing-secret"),
                clock,
                RuntimeDescriptorSettings.defaults(),
                access,
                audit);

        QueryJob job = audited.submit(submission("audit-before-dispatch"));

        assertThat(observingGateway.sawSubmittedAudit).isTrue();
        assertThat(audit.find("tenant-a", QueryAuditService.EventType.QUERY_SUBMITTED, job.queryId(), 100))
                .hasSize(1);
    }

    @Test
    void failedSubmittedAuditIsRetriedBeforeAnyExternalDispatch() {
        DriverManagerDataSource dataSource = migratedDataSource("submission-audit-retry");
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        Clock clock = Clock.fixed(Instant.parse("2026-08-15T03:00:00Z"), ZoneOffset.UTC);
        FailOnceAudit audit = new FailOnceAudit(jdbc, clock);
        audit.failSubmitted = true;
        RecordingFlinkJobGateway gateway = new RecordingFlinkJobGateway();
        QuerySubmissionService audited = auditedService(jdbc, clock, audit, gateway);
        QuerySubmission request = submission("audit-retry");

        assertThatThrownBy(() -> audited.submit(request))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("submitted audit unavailable");
        assertThat(gateway.submissions).isEmpty();

        QueryJob recovered = audited.submit(request);

        assertThat(gateway.submissions).hasSize(1);
        assertThat(audit.find("tenant-a", QueryAuditService.EventType.QUERY_SUBMITTED, recovered.queryId(), 100))
                .hasSize(1);
    }

    @Test
    void failedCallbackAuditIsRecoveredByDuplicateDelivery() {
        DriverManagerDataSource dataSource = migratedDataSource("callback-audit-retry");
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        Clock clock = Clock.fixed(Instant.parse("2026-08-15T03:00:00Z"), ZoneOffset.UTC);
        FailOnceAudit audit = new FailOnceAudit(jdbc, clock);
        QuerySubmissionService audited = auditedService(jdbc, clock, audit, new RecordingFlinkJobGateway());
        QueryJob submitted = audited.submit(submission("callback-audit-retry"));
        QueryCallback running = new QueryCallback(
                submitted.queryId(), 0, UUID.randomUUID(), RUNNING, audited.jobToken(submitted));
        audit.failCallback = true;

        assertThatThrownBy(() -> audited.applyCallback(running))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("callback audit unavailable");

        QueryJobTransitionResult replay = audited.applyCallback(running);

        assertThat(replay.applied()).isFalse();
        assertThat(audit.find("tenant-a", QueryAuditService.EventType.QUERY_CALLBACK, submitted.queryId(), 100))
                .singleElement()
                .extracting(QueryAuditService.AuditEvent::detail)
                .isEqualTo("RUNNING:ACCEPTED");
    }

    @Test
    void concurrentRetriesShareOneClaimAndDifferentImmutableSubmissionConflicts() throws Exception {
        RecordingFlinkJobGateway sameGateway = new RecordingFlinkJobGateway();
        QuerySubmissionService sameService = simpleService(new InMemoryQueryJobTransitionStore(), sameGateway);
        List<Object> sameResults = concurrentSubmissions(
                sameService, submission("same-concurrent"), submission("same-concurrent"));

        assertThat(sameResults).allSatisfy(result -> assertThat(result).isInstanceOf(QueryJob.class));
        assertThat((QueryJob) sameResults.get(0)).isEqualTo((QueryJob) sameResults.get(1));
        assertThat(sameGateway.submissions).hasSize(1);

        QuerySubmissionService conflictingService = simpleService(
                new InMemoryQueryJobTransitionStore(), new RecordingFlinkJobGateway());
        QuerySubmission first = submission("conflicting-concurrent");
        QuerySubmission second = new QuerySubmission(
                first.tenantId(), first.requesterId(), first.intent(), first.policySnapshot(),
                first.idempotencyKey(), first.catalog(), first.schema(), "SELECT 2", first.exportFormat(), "SELECT 2");
        List<Object> conflictingResults = concurrentSubmissions(conflictingService, first, second);

        assertThat(conflictingResults).anySatisfy(result -> assertThat(result).isInstanceOf(QueryJob.class));
        assertThat(conflictingResults).anySatisfy(result ->
                assertThat(result).isInstanceOf(QuerySubmissionConflictException.class));
    }

    @Test
    void duplicateTerminalCallbackIsIdempotent() {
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
                QueryStatus.FAILED,
                service.jobToken(submitted));

        QueryJobTransitionResult first = service.applyCallback(finished);
        QueryJobTransitionResult duplicate = service.applyCallback(finished);

        assertThat(first.applied()).isTrue();
        assertThat(duplicate.applied()).isFalse();
        assertThat(duplicate.job().status()).isEqualTo(QueryStatus.FAILED);
        assertThat(store.find(submitted.queryId(), submitted.attempt()).status()).isEqualTo(QueryStatus.FAILED);
    }

    @Test
    void failedCallbackAtomicallyBridgesAConsumedRunningCallback() {
        QueryJob submitted = service.submit(submission("lost-running-callback"));
        QueryCallback finished = new QueryCallback(
                submitted.queryId(), submitted.attempt(), UUID.randomUUID(), QueryStatus.FAILED,
                service.jobToken(submitted));

        QueryJobTransitionResult result = service.applyCallback(finished);
        QueryJobTransitionResult replay = service.applyCallback(finished);

        assertThat(result.applied()).isTrue();
        assertThat(result.job().status()).isEqualTo(QueryStatus.FAILED);
        assertThat(replay.applied()).isFalse();
        assertThat(store.find(submitted.queryId(), submitted.attempt()).status()).isEqualTo(QueryStatus.FAILED);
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
        assertThat(descriptor.maxRows()).isEqualTo(1_000);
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
    void runtimeDescriptorRefreshesCallbackTokenForAFullLifetime() {
        MutableClock clock = new MutableClock(Instant.parse("2026-08-20T03:00:00Z"));
        JobTokenService tokens = new JobTokenService(
                "refreshing-job-token-secret", clock, java.time.Duration.ofHours(24));
        QuerySubmissionService refreshing = new QuerySubmissionService(
                new InMemoryQueryJobTransitionStore(),
                new RecordingFlinkJobGateway(),
                new ResultPathFactory(URI.create("file:///shared/results/")),
                tokens,
                clock);
        QueryJob submitted = refreshing.submit(submission("refresh-callback-token"));
        String launchToken = refreshing.jobToken(submitted);

        clock.advance(java.time.Duration.ofHours(1));
        String callbackToken = refreshing.runtimeDescriptor(
                submitted.queryId(), submitted.attempt(), launchToken).jobToken();

        assertThat(callbackToken).isNotEqualTo(launchToken);
        clock.advance(java.time.Duration.ofHours(23));
        assertThatThrownBy(() -> refreshing.runtimeDescriptor(
                submitted.queryId(), submitted.attempt(), launchToken))
                .isInstanceOf(SecurityException.class)
                .hasMessage("Invalid job token");
        assertThat(refreshing.applyCallback(new QueryCallback(
                submitted.queryId(), submitted.attempt(), UUID.randomUUID(), RUNNING, callbackToken)).applied())
                .isTrue();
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

    @Test
    void duplicateFinishedCallbackRecoversResultPublicationAfterFirstSideEffectFailure() throws Exception {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                "jdbc:h2:mem:callback-replay-" + UUID.randomUUID()
                        + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "sa",
                "");
        Flyway.configure().dataSource(dataSource).load().migrate();
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        Clock clock = Clock.fixed(Instant.parse("2026-08-15T03:00:00Z"), ZoneOffset.UTC);
        ResultPathFactory callbackPaths = new ResultPathFactory(resultRoot.toUri());
        ResultAccessService resultAccess = new ResultAccessService(
                callbackPaths,
                new JdbcQueryResultRepository(jdbc),
                clock,
                java.time.Duration.ofMinutes(5),
                "result-secret",
                URI.create("http://gateway.test/api/query-results/download"));
        QuerySubmissionService callbackService = new QuerySubmissionService(
                new InMemoryQueryJobTransitionStore(), flink, callbackPaths,
                new JobTokenService("test-signing-secret"), clock,
                RuntimeDescriptorSettings.defaults(), resultAccess, new QueryAuditService(jdbc, clock));
        QueryJob submitted = callbackService.submit(new QuerySubmission(
                "tenant-a", "requester-a", "EXPORT", "{}", "callback-replay", "sales", "reporting",
                "SELECT order_id FROM orders", "CSV"));
        callbackService.applyCallback(new QueryCallback(
                submitted.queryId(), 0, UUID.randomUUID(), RUNNING, callbackService.jobToken(submitted)));
        Path output = Path.of(URI.create(callbackPaths.resultPath("tenant-a", submitted.queryId(), 0)))
                .resolve("data.csv");
        QueryCallback finished = new QueryCallback(
                submitted.queryId(), 0, UUID.randomUUID(), FINISHED, callbackService.jobToken(submitted),
                output.toUri(), "CSV");

        assertThatThrownBy(() -> callbackService.applyCallback(finished))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("output must match the issued result URI contract");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "id\n1\n");

        QueryJobTransitionResult replay = callbackService.applyCallback(finished);

        assertThat(replay.applied()).isFalse();
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM query_result WHERE query_id = ? AND attempt = 0",
                Integer.class,
                submitted.queryId())).isOne();
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM query_audit_event WHERE query_id = ? AND attempt = 0 "
                        + "AND event_type = 'QUERY_CALLBACK'",
                Integer.class,
                submitted.queryId())).isEqualTo(2);
    }

    @Test
    void duplicateFinishedCallbackWithAdvancingClockReusesPublishedResult() throws Exception {
        DriverManagerDataSource dataSource = migratedDataSource("callback-production-clock");
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        MutableClock clock = new MutableClock(Instant.parse("2026-08-15T03:00:00Z"));
        ResultPathFactory callbackPaths = new ResultPathFactory(resultRoot.toUri());
        ResultAccessService resultAccess = new ResultAccessService(
                callbackPaths,
                new JdbcQueryResultRepository(jdbc),
                clock,
                java.time.Duration.ofMinutes(5),
                "result-secret",
                URI.create("http://gateway.test/api/query-results/download"));
        QuerySubmissionService callbackService = new QuerySubmissionService(
                new InMemoryQueryJobTransitionStore(), flink, callbackPaths,
                new JobTokenService("test-signing-secret"), clock,
                RuntimeDescriptorSettings.defaults(), resultAccess, new QueryAuditService(jdbc, clock));
        QueryJob submitted = callbackService.submit(new QuerySubmission(
                "tenant-a", "requester-a", "EXPORT", "{}", "production-clock", "sales", "reporting",
                "SELECT order_id FROM orders", "CSV"));
        callbackService.applyCallback(new QueryCallback(
                submitted.queryId(), 0, UUID.randomUUID(), RUNNING, callbackService.jobToken(submitted)));
        Path output = Path.of(URI.create(callbackPaths.resultPath("tenant-a", submitted.queryId(), 0)))
                .resolve("data.csv");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "id\n1\n");
        QueryCallback finished = new QueryCallback(
                submitted.queryId(), 0, UUID.randomUUID(), FINISHED, callbackService.jobToken(submitted),
                output.toUri(), "CSV");

        callbackService.applyCallback(finished);
        java.sql.Timestamp originalExpiry = jdbc.queryForObject(
                "SELECT expires_at FROM query_result WHERE query_id = ? AND attempt = 0",
                java.sql.Timestamp.class,
                submitted.queryId());
        clock.advance(java.time.Duration.ofSeconds(30));
        QueryJobTransitionResult replay = callbackService.applyCallback(finished);

        assertThat(replay.applied()).isFalse();
        assertThat(jdbc.queryForObject(
                "SELECT expires_at FROM query_result WHERE query_id = ? AND attempt = 0",
                java.sql.Timestamp.class,
                submitted.queryId())).isEqualTo(originalExpiry);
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

    private static final class FailOnceFlinkJobGateway implements FlinkJobGateway {
        private final List<UUID> attemptedQueryIds = new ArrayList<>();
        private int successfulDispatches;

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
            attemptedQueryIds.add(job.queryId());
            if (attemptedQueryIds.size() == 1) {
                throw new IllegalStateException("dispatch failed after claim");
            }
            successfulDispatches++;
        }

        @Override
        public void cancel(QueryJob job) {
        }
    }

    private static final class AuditObservingFlinkJobGateway implements FlinkJobGateway {
        private final JdbcTemplate jdbc;
        private boolean sawSubmittedAudit;

        private AuditObservingFlinkJobGateway(JdbcTemplate jdbc) {
            this.jdbc = jdbc;
        }

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
            sawSubmittedAudit = jdbc.queryForObject("""
                    SELECT COUNT(*) FROM query_audit_event
                    WHERE query_id = ? AND event_type = 'QUERY_SUBMITTED'
                    """, Integer.class, job.queryId()) == 1;
        }

        @Override
        public void cancel(QueryJob job) {
        }
    }

    private static final class FailOnceAudit extends QueryAuditService {

        private boolean failSubmitted;
        private boolean failCallback;

        private FailOnceAudit(JdbcTemplate jdbc, Clock clock) {
            super(jdbc, clock);
        }

        @Override
        public void recordSubmitted(QueryJob job, SqlFingerprint fingerprint) {
            if (failSubmitted) {
                failSubmitted = false;
                throw new IllegalStateException("submitted audit unavailable");
            }
            super.recordSubmitted(job, fingerprint);
        }

        @Override
        public void recordCallback(QueryJob job, QueryCallback callback, boolean applied) {
            if (failCallback) {
                failCallback = false;
                throw new IllegalStateException("callback audit unavailable");
            }
            super.recordCallback(job, callback, applied);
        }
    }

    private record FlinkSubmission(java.util.UUID queryId, int attempt, String resultPath) {
    }

    private static QuerySubmission submission(String idempotencyKey) {
        return new QuerySubmission(
                "tenant-a", "requester-a", "PREVIEW", "{}", idempotencyKey, "sales", "reporting",
                "SELECT order_id FROM orders LIMIT 10");
    }

    private DriverManagerDataSource migratedDataSource(String name) {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                "jdbc:h2:mem:" + name + "-" + UUID.randomUUID() + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "sa",
                "");
        Flyway.configure().dataSource(dataSource).load().migrate();
        return dataSource;
    }

    private QuerySubmissionService auditedService(
            JdbcTemplate jdbc, Clock clock, QueryAuditService audit, FlinkJobGateway gateway) {
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        ResultAccessService access = new ResultAccessService(
                paths, new JdbcQueryResultRepository(jdbc), clock, java.time.Duration.ofMinutes(5),
                "result-secret", URI.create("http://gateway.test/api/query-results/download"));
        return new QuerySubmissionService(
                new InMemoryQueryJobTransitionStore(), gateway, paths, new JobTokenService("test-signing-secret"),
                clock, RuntimeDescriptorSettings.defaults(), access, audit);
    }

    private QuerySubmissionService simpleService(
            InMemoryQueryJobTransitionStore localStore, FlinkJobGateway gateway) {
        return new QuerySubmissionService(
                localStore,
                gateway,
                new ResultPathFactory(URI.create("file:///shared/results/")),
                new JobTokenService("test-signing-secret"),
                Clock.fixed(Instant.parse("2026-08-15T03:00:00Z"), ZoneOffset.UTC));
    }

    private List<Object> concurrentSubmissions(
            QuerySubmissionService target, QuerySubmission first, QuerySubmission second) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<Object> firstResult = executor.submit(() -> submitAfterBarrier(target, first, ready, start));
            Future<Object> secondResult = executor.submit(() -> submitAfterBarrier(target, second, ready, start));
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            return List.of(firstResult.get(5, TimeUnit.SECONDS), secondResult.get(5, TimeUnit.SECONDS));
        } finally {
            start.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private Object submitAfterBarrier(
            QuerySubmissionService target,
            QuerySubmission submission,
            CountDownLatch ready,
            CountDownLatch start) throws InterruptedException {
        ready.countDown();
        if (!start.await(5, TimeUnit.SECONDS)) {
            return new IllegalStateException("Timed out waiting for concurrent submission");
        }
        try {
            return target.submit(submission);
        } catch (RuntimeException failure) {
            return failure;
        }
    }

    private static final class RecordingExecutionBackend implements QueryExecutionBackend {
        private final ExecutionBackend type;
        private final List<QueryJob> submitted = new ArrayList<>();

        private RecordingExecutionBackend(ExecutionBackend type) {
            this.type = type;
        }

        @Override
        public ExecutionBackend type() {
            return type;
        }

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
            submitted.add(job);
        }

        @Override
        public void cancel(QueryJob job) {
        }
    }

    private static final class QueuedExecutor implements Executor {
        private final Queue<Runnable> tasks = new ArrayDeque<>();

        @Override
        public void execute(Runnable command) {
            tasks.add(command);
        }

        private int pending() {
            return tasks.size();
        }

        private void runNext() {
            tasks.remove().run();
        }
    }

    private static final class MutableClock extends Clock {
        private Instant now;

        private MutableClock(Instant now) {
            this.now = now;
        }

        private void advance(java.time.Duration duration) {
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
        public Instant instant() {
            return now;
        }
    }
}
