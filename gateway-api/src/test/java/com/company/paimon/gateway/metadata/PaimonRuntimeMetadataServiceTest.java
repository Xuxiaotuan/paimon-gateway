package com.company.paimon.gateway.metadata;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.flink.FlinkJobGateway;
import com.company.paimon.gateway.job.JdbcQueryJobStore;
import com.company.paimon.gateway.job.JobTokenService;
import com.company.paimon.gateway.job.QueryCallback;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryJobStore;
import com.company.paimon.gateway.job.QueryStatus;
import com.company.paimon.gateway.job.QuerySubmissionService;
import com.company.paimon.gateway.job.RuntimeDescriptor;
import com.company.paimon.gateway.job.RuntimeDescriptorSettings;
import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.policy.TablePolicyService;
import com.company.paimon.gateway.result.JdbcQueryResultRepository;
import com.company.paimon.gateway.result.QueryResultRepository;
import com.company.paimon.gateway.result.ResultAccessService;
import com.company.paimon.gateway.result.ResultPathFactory;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

import java.net.URI;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class PaimonRuntimeMetadataServiceTest {

    private static final TrustedRequestContext TENANT_A =
            new TrustedRequestContext("tenant-a", "requester-a");
    private static final TrustedRequestContext TENANT_B =
            new TrustedRequestContext("tenant-b", "requester-b");

    @TempDir
    Path tempDirectory;

    private final ObjectMapper json = new ObjectMapper();
    private Path resultRoot;
    private MutableClock clock;
    private JdbcTemplate jdbc;
    private TablePolicyService policies;
    private QueryJobStore jobs;
    private QueryResultRepository results;
    private ResultPathFactory resultPaths;
    private QuerySubmissionService submissions;
    private RecordingFlinkJobGateway flink;
    private PaimonRuntimeMetadataService service;

    @BeforeEach
    void setUp() throws Exception {
        resultRoot = Files.createDirectory(tempDirectory.resolve("results"));
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                "jdbc:h2:mem:runtime-metadata-" + UUID.randomUUID()
                        + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "sa",
                "");
        Flyway.configure().dataSource(dataSource).load().migrate();
        jdbc = new JdbcTemplate(dataSource);
        clock = new MutableClock(Instant.parse("2026-08-20T04:00:00Z"));
        policies = new TablePolicyService(jdbc, json, clock);
        DataSourceTransactionManager transactionManager = new DataSourceTransactionManager(dataSource);
        jobs = new JdbcQueryJobStore(jdbc, transactionManager);
        results = new JdbcQueryResultRepository(jdbc);
        resultPaths = new ResultPathFactory(resultRoot.toUri());
        flink = new RecordingFlinkJobGateway();
        ResultAccessService resultAccess = new ResultAccessService(
                resultPaths,
                results,
                clock,
                Duration.ofMinutes(10),
                "runtime-result-signing-secret",
                URI.create("http://gateway.test/api/query-results/download"));
        submissions = new QuerySubmissionService(
                jobs,
                flink,
                resultPaths,
                new JobTokenService("runtime-job-token-secret"),
                clock,
                new RuntimeDescriptorSettings(
                        "http://gravitino.test", "metalake-a", 37,
                        "http://gateway.test/internal/query-events"),
                resultAccess,
                new QueryAuditService(jdbc, clock),
                transactionManager);
        service = newService();
    }

    @Test
    void fixedKindsProduceExactQuotedSystemTableSqlAndDescriptorLimits() {
        authorize(TENANT_A, "cat`alog", "sch`ema", "ord`ers", true, true);
        Map<String, String> expectedSql = new LinkedHashMap<>();
        expectedSql.put("snapshots", "SELECT * FROM `cat``alog`.`sch``ema`.`ord``ers$snapshots` LIMIT 1000");
        expectedSql.put("schemas", "SELECT * FROM `cat``alog`.`sch``ema`.`ord``ers$schemas` LIMIT 1000");
        expectedSql.put("options", "SELECT * FROM `cat``alog`.`sch``ema`.`ord``ers$options` LIMIT 1000");
        expectedSql.put("partitions", "SELECT * FROM `cat``alog`.`sch``ema`.`ord``ers$partitions` LIMIT 1000");
        expectedSql.put("files", "SELECT * FROM `cat``alog`.`sch``ema`.`ord``ers$files` LIMIT 100");

        expectedSql.forEach((kind, sql) -> {
            PaimonRuntimeMetadataService.MetadataResult pending =
                    service.fetch(TENANT_A, "CAT`ALOG", "SCH`EMA", "ORD`ERS", kind);
            QueryJob job = jobs.find(pending.queryId(), 0);
            RuntimeDescriptor descriptor = submissions.runtimeDescriptor(
                    job.queryId(), job.attempt(), submissions.jobToken(job));

            assertThat(pending.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
            assertThat(pending.kind()).isEqualTo(kind);
            assertThat(job.intent()).isEqualTo("RUNTIME_METADATA");
            assertThat(job.sql()).isEqualTo(sql);
            assertThat(descriptor.maxRows()).isEqualTo(kind.equals("files") ? 100 : 1000);
        });
    }

    @Test
    void rejectsUnsupportedOrInjectedKindBeforeCreatingAQuery() {
        authorize(TENANT_A, "sales", "reporting", "orders", true, true);

        for (String kind : List.of("SNAPSHOTS", "snapshots$files", "files LIMIT 1", "../options")) {
            assertThatThrownBy(() -> service.fetch(TENANT_A, "sales", "reporting", "orders", kind))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Runtime metadata kind is invalid");
        }

        assertThat(queryCount()).isZero();
        assertThat(flink.submissions()).isEmpty();
    }

    @Test
    void rejectsInjectedSystemTablePathBeforeCreatingAQuery() {
        authorize(TENANT_A, "sales", "reporting", "orders", true, true);

        assertThatThrownBy(() -> service.fetch(
                TENANT_A, "sales", "reporting", "orders$snapshots", "files"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Runtime metadata path is invalid");

        assertThat(queryCount()).isZero();
        assertThat(flink.submissions()).isEmpty();
    }

    @Test
    void deniesMissingOrDisabledTablePolicyBeforeCreatingAQuery() {
        assertThatThrownBy(() -> service.fetch(
                TENANT_A, "sales", "reporting", "orders", "snapshots"))
                .isInstanceOf(SecurityException.class)
                .hasMessage("Runtime metadata access is not authorized");

        authorize(TENANT_A, "sales", "reporting", "orders", false, false);

        assertThatThrownBy(() -> service.fetch(
                TENANT_A, "sales", "reporting", "orders", "snapshots"))
                .isInstanceOf(SecurityException.class)
                .hasMessage("Runtime metadata access is not authorized");
        assertThat(queryCount()).isZero();
        assertThat(flink.submissions()).isEmpty();
    }

    @Test
    void cacheableKindsUseTheirExactTtls() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        Map<String, Duration> expectedTtls = new LinkedHashMap<>();
        expectedTtls.put("snapshots", Duration.ofSeconds(45));
        expectedTtls.put("schemas", Duration.ofMinutes(5));
        expectedTtls.put("options", Duration.ofMinutes(5));
        expectedTtls.put("partitions", Duration.ofMinutes(3));

        for (Map.Entry<String, Duration> expected : expectedTtls.entrySet()) {
            PaimonRuntimeMetadataService.MetadataResult pending = fetch(expected.getKey());
            complete(pending, validResult(expected.getKey()));

            PaimonRuntimeMetadataService.MetadataResult ready = fetch(expected.getKey());

            assertThat(ready.status()).isEqualTo(PaimonRuntimeMetadataService.Status.READY);
            assertThat(ready.cachedAt()).isEqualTo(clock.instant());
            assertThat(ready.expiresAt()).isEqualTo(clock.instant().plus(expected.getValue()));
        }
    }

    @Test
    void concurrentIdenticalMissesShareOneDurablePendingQuery() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<PaimonRuntimeMetadataService.MetadataResult> first =
                    executor.submit(() -> fetchAfterBarrier(ready, start));
            Future<PaimonRuntimeMetadataService.MetadataResult> second =
                    executor.submit(() -> fetchAfterBarrier(ready, start));
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            List<UUID> queryIds = List.of(
                    first.get(5, TimeUnit.SECONDS).queryId(),
                    second.get(5, TimeUnit.SECONDS).queryId());

            assertThat(queryIds.stream().distinct()).hasSize(1);
            assertThat(queryCount()).isOne();
            assertThat(flink.submissions()).hasSize(1);
        } finally {
            start.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void tenantTableAndKindAreIndependentPendingIdentities() {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        authorize(TENANT_A, "sales", "reporting", "audit", true, false);
        authorize(TENANT_B, "sales", "reporting", "orders", true, false);

        UUID tenantAOrdersSnapshots = fetch("snapshots").queryId();
        UUID tenantAOrdersSchemas = fetch("schemas").queryId();
        UUID tenantAAuditSnapshots = service.fetch(
                TENANT_A, "sales", "reporting", "audit", "snapshots").queryId();
        UUID tenantBOrdersSnapshots = service.fetch(
                TENANT_B, "sales", "reporting", "orders", "snapshots").queryId();

        assertThat(Set.of(
                tenantAOrdersSnapshots,
                tenantAOrdersSchemas,
                tenantAAuditSnapshots,
                tenantBOrdersSnapshots)).hasSize(4);
        assertThat(queryCount()).isEqualTo(4);
    }

    @Test
    void finishedJsonBecomesAReusableReadyResult() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult pending = fetch("snapshots");
        complete(pending, """
                {"columns":["snapshot_id"],"types":["BIGINT"],"rows":[[42]],"truncated":false}
                """);

        PaimonRuntimeMetadataService.MetadataResult firstReady = fetch("snapshots");
        PaimonRuntimeMetadataService.MetadataResult cachedReady = fetch("snapshots");

        assertThat(firstReady.status()).isEqualTo(PaimonRuntimeMetadataService.Status.READY);
        assertThat(firstReady.data().path("rows").path(0).path(0).asLong()).isEqualTo(42L);
        assertThat(cachedReady).isEqualTo(firstReady);
        assertThat(flink.submissions()).hasSize(1);
    }

    @Test
    void expiredReusableResultCreatesOneNewPendingQuery() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult first = fetch("snapshots");
        complete(first, validResult("snapshots"));
        assertThat(fetch("snapshots").status()).isEqualTo(PaimonRuntimeMetadataService.Status.READY);

        clock.advance(Duration.ofSeconds(45));
        PaimonRuntimeMetadataService.MetadataResult replacement = fetch("snapshots");

        assertThat(replacement.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(replacement.queryId()).isNotEqualTo(first.queryId());
        assertThat(flink.submissions()).hasSize(2);
    }

    @Test
    void filesReturnsAtMostOneCompletedResultWithoutReusableCache() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult first = fetch("files");
        complete(first, validResult("files"));

        PaimonRuntimeMetadataService.MetadataResult ready = fetch("files");
        PaimonRuntimeMetadataService.MetadataResult next = fetch("files");

        assertThat(ready.status()).isEqualTo(PaimonRuntimeMetadataService.Status.READY);
        assertThat(ready.cachedAt()).isNull();
        assertThat(ready.expiresAt()).isNull();
        assertThat(next.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(next.queryId()).isNotEqualTo(first.queryId());
        assertThat(flink.submissions()).hasSize(2);
    }

    @Test
    void failedPendingStateIsClearedBeforeCreatingOneReplacement() {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult first = fetch("partitions");
        fail(first, QueryStatus.FAILED);

        PaimonRuntimeMetadataService.MetadataResult replacement = fetch("partitions");
        PaimonRuntimeMetadataService.MetadataResult reused = fetch("partitions");

        assertThat(replacement.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(replacement.queryId()).isNotEqualTo(first.queryId());
        assertThat(reused.queryId()).isEqualTo(replacement.queryId());
        assertThat(flink.submissions()).hasSize(2);
    }

    @Test
    void cancelledAndTimedOutPendingStatesEachCreateAReplacement() {
        authorize(TENANT_A, "sales", "reporting", "cancelled_orders", true, false);
        authorize(TENANT_A, "sales", "reporting", "timed_out_orders", true, false);

        PaimonRuntimeMetadataService.MetadataResult cancelled = service.fetch(
                TENANT_A, "sales", "reporting", "cancelled_orders", "snapshots");
        fail(cancelled, QueryStatus.CANCELLED);
        PaimonRuntimeMetadataService.MetadataResult afterCancellation = service.fetch(
                TENANT_A, "sales", "reporting", "cancelled_orders", "snapshots");

        PaimonRuntimeMetadataService.MetadataResult timedOut = service.fetch(
                TENANT_A, "sales", "reporting", "timed_out_orders", "snapshots");
        fail(timedOut, QueryStatus.TIMEOUT);
        PaimonRuntimeMetadataService.MetadataResult afterTimeout = service.fetch(
                TENANT_A, "sales", "reporting", "timed_out_orders", "snapshots");

        assertThat(afterCancellation.queryId()).isNotEqualTo(cancelled.queryId());
        assertThat(afterTimeout.queryId()).isNotEqualTo(timedOut.queryId());
        assertThat(flink.submissions()).hasSize(4);
    }

    @Test
    void pendingIdentitySurvivesServiceRestart() {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult first = fetch("schemas");

        PaimonRuntimeMetadataService restarted = newService();
        PaimonRuntimeMetadataService.MetadataResult afterRestart = restarted.fetch(
                TENANT_A, "sales", "reporting", "orders", "schemas");

        assertThat(afterRestart.queryId()).isEqualTo(first.queryId());
        assertThat(flink.submissions()).hasSize(1);
    }

    @Test
    void expiredFinishedResultRotatesToANewPendingQuery() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult finished = fetch("snapshots");
        complete(finished, validResult("expired"));
        clock.advance(Duration.ofMinutes(10));

        PaimonRuntimeMetadataService.MetadataResult replacement = fetch("snapshots");

        assertThat(replacement.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(replacement.queryId()).isNotEqualTo(finished.queryId());
        assertThat(flink.submissions()).hasSize(2);
    }

    @Test
    void failedFinishedPublicationKeepsThePendingReservation() {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult finished = fetch("snapshots");
        failFinishedPublication(finished);

        PaimonRuntimeMetadataService.MetadataResult duringGrace = fetch("snapshots");
        clock.advance(Duration.ofSeconds(5));
        PaimonRuntimeMetadataService.MetadataResult stillPending = fetch("snapshots");

        assertThat(duringGrace.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(duringGrace.queryId()).isEqualTo(finished.queryId());
        assertThat(stillPending.queryId()).isEqualTo(finished.queryId());
        assertThat(flink.submissions()).hasSize(1);
    }

    @Test
    void resultPublishedDuringFinishedReadRaceKeepsReservationDuringGrace() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult finished = fetch("snapshots");
        complete(finished, validResult("published"));
        QueryResultRepository delayedVisibility = new QueryResultRepository() {
            private boolean firstRead = true;

            @Override
            public ResultRecord save(ResultRecord result) {
                return results.save(result);
            }

            @Override
            public Optional<ResultRecord> findCurrent(UUID queryId, int attempt, Instant now) {
                if (firstRead) {
                    firstRead = false;
                    return Optional.empty();
                }
                return results.findCurrent(queryId, attempt, now);
            }

            @Override
            public Set<ResultKey> findCurrent(Set<ResultKey> queries, Instant now) {
                return results.findCurrent(queries, now);
            }

            @Override
            public void revoke(UUID queryId, int attempt, Instant revokedAt) {
                results.revoke(queryId, attempt, revokedAt);
            }
        };
        PaimonRuntimeMetadataService racingService = new PaimonRuntimeMetadataService(
                jdbc, policies, submissions, jobs, delayedVisibility, resultPaths, json, clock);

        PaimonRuntimeMetadataService.MetadataResult duringGrace = racingService.fetch(
                TENANT_A, "sales", "reporting", "orders", "snapshots");

        assertThat(duringGrace.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(duringGrace.queryId()).isEqualTo(finished.queryId());
        assertThat(flink.submissions()).hasSize(1);
    }

    @Test
    void failedFinishedPublicationRemainsPendingAfterServiceRestart() {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult finished = fetch("schemas");
        failFinishedPublication(finished);
        clock.advance(Duration.ofSeconds(5));

        PaimonRuntimeMetadataService restarted = newService();
        PaimonRuntimeMetadataService.MetadataResult stillPending = restarted.fetch(
                TENANT_A, "sales", "reporting", "orders", "schemas");

        assertThat(stillPending.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(stillPending.queryId()).isEqualTo(finished.queryId());
        assertThat(flink.submissions()).hasSize(1);
    }

    @Test
    void concurrentMalformedFinishedResultRetryCreatesOneReplacement() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult malformed = fetch("snapshots");
        complete(malformed, "not-json");
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<PaimonRuntimeMetadataService.MetadataResult> first =
                    executor.submit(() -> fetchAfterBarrier(ready, start));
            Future<PaimonRuntimeMetadataService.MetadataResult> second =
                    executor.submit(() -> fetchAfterBarrier(ready, start));
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            List<UUID> queryIds = List.of(
                    first.get(5, TimeUnit.SECONDS).queryId(),
                    second.get(5, TimeUnit.SECONDS).queryId());

            assertThat(queryIds.stream().distinct()).containsExactly(queryIds.get(0));
            assertThat(queryIds.get(0)).isNotEqualTo(malformed.queryId());
            assertThat(queryCount()).isEqualTo(2);
            assertThat(flink.submissions()).hasSize(2);
        } finally {
            start.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void cleanedRuntimeMetadataQueryRotatesToANewPendingQuery() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult finished = fetch("snapshots");
        complete(finished, validResult("cleaned"));
        clean(finished);

        PaimonRuntimeMetadataService.MetadataResult replacement = fetch("snapshots");

        assertThat(replacement.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(replacement.queryId()).isNotEqualTo(finished.queryId());
        assertThat(flink.submissions()).hasSize(2);
    }

    @Test
    void malformedAndOversizedFinishedResultsRotateWithoutExposingPayloadDetails() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult malformed = fetch("snapshots");
        complete(malformed, "file:///private/result secret-job-token");

        PaimonRuntimeMetadataService.MetadataResult malformedReplacement = fetch("snapshots");

        PaimonRuntimeMetadataService.MetadataResult oversized = fetch("schemas");
        complete(oversized, "x".repeat(1_048_577));

        PaimonRuntimeMetadataService.MetadataResult oversizedReplacement = fetch("schemas");

        assertThat(malformedReplacement.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(malformedReplacement.queryId()).isNotEqualTo(malformed.queryId());
        assertThat(oversizedReplacement.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(oversizedReplacement.queryId()).isNotEqualTo(oversized.queryId());
        assertThat(json.writeValueAsString(List.of(malformedReplacement, oversizedReplacement)))
                .doesNotContain("private", "secret-job-token", resultRoot.toString());
    }

    @Test
    void resultOverKindRowLimitRotatesToANewPendingQuery() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult finished = fetch("files");
        complete(finished, resultWithShape(1, 101, 1));

        PaimonRuntimeMetadataService.MetadataResult replacement = fetch("files");

        assertThat(replacement.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(replacement.queryId()).isNotEqualTo(finished.queryId());
    }

    @Test
    void resultOverColumnLimitRotatesToANewPendingQuery() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult finished = fetch("snapshots");
        complete(finished, resultWithShape(257, 1, 257));

        PaimonRuntimeMetadataService.MetadataResult replacement = fetch("snapshots");

        assertThat(replacement.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(replacement.queryId()).isNotEqualTo(finished.queryId());
    }

    @Test
    void mismatchedResultRowShapeRotatesToANewPendingQuery() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult finished = fetch("partitions");
        complete(finished, resultWithShape(2, 1, 1));

        PaimonRuntimeMetadataService.MetadataResult replacement = fetch("partitions");

        assertThat(replacement.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(replacement.queryId()).isNotEqualTo(finished.queryId());
    }

    @Test
    void symbolicLinkResultRotatesToANewPendingQuery() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult finished = fetch("snapshots");
        QueryJob job = jobs.find(finished.queryId(), 0);
        String token = submissions.jobToken(job);
        submissions.applyCallback(new QueryCallback(
                job.queryId(), job.attempt(), UUID.randomUUID(), QueryStatus.RUNNING, token));
        Path output = resultOutput(finished);
        Files.createDirectories(output.getParent());
        Path outsideIssuedRoot = resultRoot.resolve("outside-issued-result-root.json");
        Files.writeString(outsideIssuedRoot, validResult("outside"));
        Files.createSymbolicLink(output, outsideIssuedRoot.toAbsolutePath());
        submissions.applyCallback(new QueryCallback(
                job.queryId(), job.attempt(), UUID.randomUUID(), QueryStatus.FINISHED,
                token, output.toUri(), "JSON"));

        PaimonRuntimeMetadataService.MetadataResult replacement = fetch("snapshots");

        assertThat(replacement.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(replacement.queryId()).isNotEqualTo(finished.queryId());
    }

    @Test
    void symbolicLinkQueryDirectoryOutsideTrustedBaseRotatesToANewPendingQuery() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult finished = fetch("snapshots");
        Path output = resultOutput(finished);
        Path queryDirectory = output.getParent().getParent();
        Path outsideQueryDirectory = Files.createDirectory(tempDirectory.resolve("outside-query"));
        Files.createDirectories(queryDirectory.getParent());
        createSymbolicLinkOrSkip(queryDirectory, outsideQueryDirectory);
        complete(finished, validResult("outside-query"));

        PaimonRuntimeMetadataService.MetadataResult replacement = fetch("snapshots");

        assertThat(replacement.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(replacement.queryId()).isNotEqualTo(finished.queryId());
    }

    @Test
    void symbolicLinkAttemptDirectoryOutsideTrustedBaseRotatesToANewPendingQuery() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult finished = fetch("schemas");
        Path output = resultOutput(finished);
        Path attemptDirectory = output.getParent();
        Path outsideAttemptDirectory = Files.createDirectory(tempDirectory.resolve("outside-attempt"));
        Files.createDirectories(attemptDirectory.getParent());
        createSymbolicLinkOrSkip(attemptDirectory, outsideAttemptDirectory);
        complete(finished, validResult("outside-attempt"));

        PaimonRuntimeMetadataService.MetadataResult replacement = fetch("schemas");

        assertThat(replacement.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(replacement.queryId()).isNotEqualTo(finished.queryId());
    }

    @Test
    void sameLengthPostPublicationMutationRotatesToANewPendingQuery() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult finished = fetch("schemas");
        String published = validResult("alpha");
        String mutated = validResult("omega");
        assertThat(mutated.getBytes(java.nio.charset.StandardCharsets.UTF_8))
                .hasSameSizeAs(published.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        complete(finished, published);
        Files.writeString(resultOutput(finished), mutated);

        PaimonRuntimeMetadataService.MetadataResult replacement = fetch("schemas");

        assertThat(replacement.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(replacement.queryId()).isNotEqualTo(finished.queryId());
    }

    @Test
    void postPublicationSizeChangeRotatesToANewPendingQuery() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult finished = fetch("partitions");
        String published = validResult("size-check");
        complete(finished, published);
        Files.writeString(resultOutput(finished), published + " ");

        PaimonRuntimeMetadataService.MetadataResult replacement = fetch("partitions");

        assertThat(replacement.status()).isEqualTo(PaimonRuntimeMetadataService.Status.PENDING);
        assertThat(replacement.queryId()).isNotEqualTo(finished.queryId());
    }

    @Test
    void optionsRedactsSensitiveValuesBeforeReturningOrCaching() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);
        PaimonRuntimeMetadataService.MetadataResult pending = fetch("options");
        complete(pending, """
                {"columns":["key","value"],"types":["STRING","STRING"],"rows":[
                  ["bucket","warehouse-a"],
                  ["s3.access-key","AKIA-RAW-CREDENTIAL"],
                  ["s3.secret-key","raw-secret"],
                  ["endpoint","https://bucket.test/path?X-Amz-Signature=raw-result-signature"]
                ],"truncated":false}
                """);

        JsonNode data = fetch("options").data();
        String serialized = json.writeValueAsString(data);

        assertThat(serialized).contains("warehouse-a", "[REDACTED]");
        assertThat(serialized).doesNotContain(
                "AKIA-RAW-CREDENTIAL", "raw-secret", "raw-result-signature");
        assertThat(json.writeValueAsString(fetch("options").data()))
                .doesNotContain("AKIA-RAW-CREDENTIAL", "raw-secret", "raw-result-signature");
    }

    @Test
    void schemaAndPartitionOptionsCellsAreRedactedBeforeReturningOrCaching() throws Exception {
        authorize(TENANT_A, "sales", "reporting", "orders", true, false);

        for (String kind : List.of("schemas", "partitions")) {
            PaimonRuntimeMetadataService.MetadataResult pending = fetch(kind);
            complete(pending, """
                    {"columns":["id","options"],"types":["BIGINT","STRING"],"rows":[
                      [1,{"access-key":"AKIA-NESTED-CREDENTIAL"}],
                      [2,{"secret-key":"nested-raw-secret"}],
                      [3,"token:nested-raw-token"],
                      [4,"https://bucket.test/path?X-Amz-Signature=nested-signature"]
                    ],"truncated":false}
                    """);

            PaimonRuntimeMetadataService.MetadataResult ready = fetch(kind);
            PaimonRuntimeMetadataService.MetadataResult cached = fetch(kind);

            assertSanitizedOptionsCell(ready.data());
            assertSanitizedOptionsCell(cached.data());
        }
    }

    private PaimonRuntimeMetadataService newService() {
        return new PaimonRuntimeMetadataService(
                jdbc, policies, submissions, jobs, results, resultPaths, json, clock);
    }

    private PaimonRuntimeMetadataService.MetadataResult fetch(String kind) {
        return service.fetch(TENANT_A, "sales", "reporting", "orders", kind);
    }

    private PaimonRuntimeMetadataService.MetadataResult fetchAfterBarrier(
            CountDownLatch ready, CountDownLatch start) throws InterruptedException {
        ready.countDown();
        if (!start.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Timed out waiting for concurrent fetch");
        }
        return fetch("snapshots");
    }

    private void authorize(
            TrustedRequestContext context,
            String catalog,
            String schema,
            String table,
            boolean previewAllowed,
            boolean exportAllowed) {
        policies.put(
                context,
                catalog,
                schema,
                table,
                0,
                new TablePolicyService.PolicyDefinition(
                        previewAllowed, exportAllowed, false, List.of()));
    }

    private void complete(PaimonRuntimeMetadataService.MetadataResult pending, String content) throws Exception {
        QueryJob submitted = jobs.find(pending.queryId(), 0);
        String token = submissions.jobToken(submitted);
        submissions.applyCallback(new QueryCallback(
                submitted.queryId(), submitted.attempt(), UUID.randomUUID(), QueryStatus.RUNNING, token));
        Path output = resultOutput(pending);
        Files.createDirectories(output.getParent());
        Files.writeString(output, content);
        submissions.applyCallback(new QueryCallback(
                submitted.queryId(), submitted.attempt(), UUID.randomUUID(), QueryStatus.FINISHED,
                token, output.toUri(), "JSON"));
    }

    private void fail(PaimonRuntimeMetadataService.MetadataResult pending, QueryStatus terminalStatus) {
        QueryJob submitted = jobs.find(pending.queryId(), 0);
        String token = submissions.jobToken(submitted);
        submissions.applyCallback(new QueryCallback(
                submitted.queryId(), submitted.attempt(), UUID.randomUUID(), QueryStatus.RUNNING, token));
        submissions.applyCallback(new QueryCallback(
                submitted.queryId(), submitted.attempt(), UUID.randomUUID(), terminalStatus, token));
    }

    private Path resultOutput(PaimonRuntimeMetadataService.MetadataResult pending) {
        QueryJob job = jobs.find(pending.queryId(), 0);
        return Path.of(URI.create(resultPaths.resultPath(
                job.tenantId(), job.queryId(), job.attempt()))).resolve("data.json");
    }

    private static void createSymbolicLinkOrSkip(Path link, Path target) throws Exception {
        try {
            Files.createSymbolicLink(link, target.toAbsolutePath());
        } catch (UnsupportedOperationException | SecurityException | FileSystemException unsupported) {
            assumeTrue(false, "Symbolic links are unavailable on this test platform: " + unsupported.getMessage());
        }
    }

    private void failFinishedPublication(PaimonRuntimeMetadataService.MetadataResult pending) {
        QueryJob submitted = jobs.find(pending.queryId(), 0);
        String token = submissions.jobToken(submitted);
        submissions.applyCallback(new QueryCallback(
                submitted.queryId(), submitted.attempt(), UUID.randomUUID(), QueryStatus.RUNNING, token));
        Path missing = resultOutput(pending);
        assertThatThrownBy(() -> submissions.applyCallback(new QueryCallback(
                submitted.queryId(), submitted.attempt(), UUID.randomUUID(), QueryStatus.FINISHED,
                token, missing.toUri(), "JSON")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("output must match the issued result URI contract");
        assertThat(jobs.find(submitted.queryId(), submitted.attempt()).status()).isEqualTo(QueryStatus.RUNNING);
    }

    private void clean(PaimonRuntimeMetadataService.MetadataResult finished) {
        QueryJob job = jobs.find(finished.queryId(), 0);
        submissions.applyCallback(new QueryCallback(
                job.queryId(), job.attempt(), UUID.randomUUID(), QueryStatus.CLEANED, submissions.jobToken(job)));
    }

    private int queryCount() {
        return jdbc.queryForObject("SELECT COUNT(*) FROM query_job", Integer.class);
    }

    private String validResult(String value) {
        return """
                {"columns":["value"],"types":["STRING"],"rows":[["%s"]],"truncated":false}
                """.formatted(value);
    }

    private String resultWithShape(int columnCount, int rowCount, int rowWidth) throws Exception {
        var root = json.createObjectNode();
        var columns = root.putArray("columns");
        var types = root.putArray("types");
        for (int column = 0; column < columnCount; column++) {
            columns.add("column_" + column);
            types.add("STRING");
        }
        var rows = root.putArray("rows");
        for (int rowIndex = 0; rowIndex < rowCount; rowIndex++) {
            var row = rows.addArray();
            for (int column = 0; column < rowWidth; column++) {
                row.add("value");
            }
        }
        root.put("truncated", false);
        return json.writeValueAsString(root);
    }

    private void assertSanitizedOptionsCell(JsonNode data) throws Exception {
        String serialized = json.writeValueAsString(data);
        assertThat(serialized).contains("[REDACTED]");
        assertThat(serialized).doesNotContain(
                "AKIA-NESTED-CREDENTIAL", "nested-raw-secret", "nested-raw-token", "nested-signature");
        for (JsonNode row : data.path("rows")) {
            assertThat(row.path(1).asText()).isEqualTo("[REDACTED]");
        }
    }

    private static final class RecordingFlinkJobGateway implements FlinkJobGateway {
        private final List<QueryJob> submissions = new ArrayList<>();

        @Override
        public synchronized void submit(QueryJob job, String resultPath, String jobToken) {
            submissions.add(job);
        }

        @Override
        public void cancel(QueryJob job) {
        }

        private synchronized List<QueryJob> submissions() {
            return List.copyOf(submissions);
        }
    }

    private static final class MutableClock extends Clock {
        private Instant now;

        private MutableClock(Instant now) {
            this.now = now;
        }

        private void advance(Duration duration) {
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
