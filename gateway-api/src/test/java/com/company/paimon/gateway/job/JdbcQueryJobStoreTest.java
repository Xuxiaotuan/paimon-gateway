package com.company.paimon.gateway.job;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.flink.FlinkJobGateway;
import com.company.paimon.gateway.result.JdbcQueryResultRepository;
import com.company.paimon.gateway.result.QueryResultRepository;
import com.company.paimon.gateway.result.ResultAccessService;
import com.company.paimon.gateway.result.ResultPathFactory;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

class JdbcQueryJobStoreTest {

    @TempDir
    Path resultRoot;

    @Test
    void v5AddsDurableSubmissionAndDispatchStorage() {
        JdbcTemplate jdbc = migratedJdbc("v5-schema");

        assertThat(tableNames(jdbc)).contains("QUERY_SUBMISSION_CLAIM", "QUERY_DISPATCH_OUTBOX");
        assertThat(columnNames(jdbc, "QUERY_JOB"))
                .contains("CATALOG", "SCHEMA_NAME", "APPROVED_SQL", "EXPORT_FORMAT");
        assertThat(columnNames(jdbc, "QUERY_SUBMISSION_CLAIM"))
                .contains("TENANT_ID", "IDEMPOTENCY_KEY", "ORIGINAL_SQL_SHA256", "SUBMISSION_FINGERPRINT_SHA256");
        assertThat(columnNames(jdbc, "QUERY_DISPATCH_OUTBOX"))
                .contains("QUERY_ID", "ATTEMPT", "DISPATCH_STATE", "LEASE_UNTIL");
    }

    @Test
    void v6AddsDurableCancellationAndRetrySchedulingState() {
        JdbcTemplate jdbc = migratedJdbc("v6-schema");

        assertThat(columnNames(jdbc, "QUERY_DISPATCH_OUTBOX"))
                .contains("DISPATCH_ATTEMPT_COUNT", "NEXT_ATTEMPT_AT");
    }

    @Test
    void v10AddsReconciliationIndex() {
        JdbcTemplate jdbc = migratedJdbc("v10-schema");

        assertThat(jdbc.queryForList(
                "SELECT index_name FROM information_schema.indexes WHERE table_name = 'QUERY_JOB'",
                String.class)).contains("IX_QUERY_JOB_RECONCILABLE");
    }

    @Test
    void v11AddsPersistentReconciliationClaimFields() {
        JdbcTemplate jdbc = migratedJdbc("v11-schema");

        assertThat(columnNames(jdbc, "QUERY_JOB"))
                .contains("RECONCILE_AFTER", "RECONCILE_LEASE_UNTIL");
    }

    @Test
    void v12PersistsExecutionBackendForClaimedJobs() {
        TestDatabase database = migratedDatabase("execution-backend");
        QueryJobStore store = new JdbcQueryJobStore(database.jdbc(), database.transactions());
        Instant now = fixedClock().instant();
        QueryJob candidate = new QueryJob(
                UUID.randomUUID(), 0, QueryStatus.ANALYZING, "PREVIEW", "requester-a", "tenant-a", "{}",
                "sales", "reporting", "SELECT id FROM orders", null, now, now, "CSV", null,
                ExecutionBackend.PEKKO);

        QueryJob claimed = store.claimSubmission(
                candidate, "pekko-claim", QueryAuditService.fingerprint("SELECT id FROM orders"), (job, ignored) -> {
                }).job();

        assertThat(claimed.executionBackend()).isEqualTo(ExecutionBackend.PEKKO);
        assertThat(store.find(claimed.queryId(), claimed.attempt()).executionBackend())
                .isEqualTo(ExecutionBackend.PEKKO);
        assertThat(database.jdbc().queryForObject("SELECT execution_backend FROM query_job", String.class))
                .isEqualTo("PEKKO");
    }

    @Test
    void v13AddsLeaseColumnsWithoutAutoClaimingOwnerlessPekkoWork() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                "jdbc:h2:mem:v13-execution-lease-" + UUID.randomUUID()
                        + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "sa",
                "");
        Flyway.configure().dataSource(dataSource).target("12").load().migrate();
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        UUID dispatchedActive = insertLegacyLeaseCandidate(jdbc, "PEKKO", "RUNNING", "DISPATCHED");
        UUID pendingActive = insertLegacyLeaseCandidate(jdbc, "PEKKO", "SUBMITTED", "PENDING");
        UUID flinkActive = insertLegacyLeaseCandidate(jdbc, "FLINK", "RUNNING", "DISPATCHED");
        UUID terminalPekko = insertLegacyLeaseCandidate(jdbc, "PEKKO", "FINISHED", "DISPATCHED");

        Flyway.configure().dataSource(dataSource).load().migrate();

        assertThat(columnNames(jdbc, "QUERY_JOB"))
                .contains("EXECUTION_OWNER", "EXECUTION_LEASE_UNTIL");
        assertThat(jdbc.queryForObject(
                "SELECT execution_owner FROM query_job WHERE query_id = ?",
                String.class,
                dispatchedActive)).isNull();
        assertThat(jdbc.queryForObject(
                "SELECT execution_lease_until FROM query_job WHERE query_id = ?",
                java.sql.Timestamp.class,
                dispatchedActive)).isNull();
        assertThat(jdbc.queryForObject(
                "SELECT execution_owner FROM query_job WHERE query_id = ?",
                String.class,
                pendingActive)).isNull();
        assertThat(jdbc.queryForObject(
                "SELECT execution_owner FROM query_job WHERE query_id = ?",
                String.class,
                flinkActive)).isNull();
        assertThat(jdbc.queryForObject(
                "SELECT execution_owner FROM query_job WHERE query_id = ?",
                String.class,
                terminalPekko)).isNull();
        assertThat(jdbc.queryForList(
                "SELECT index_name FROM information_schema.indexes WHERE table_name = 'QUERY_JOB'",
                String.class)).contains("IX_QUERY_JOB_EXECUTION_LEASE");
        QueryJobStore migratedStore = new JdbcQueryJobStore(
                jdbc, new DataSourceTransactionManager(dataSource));
        assertThat(migratedStore.hasActiveExecutionJobs(ExecutionBackend.PEKKO)).isTrue();
        assertThat(migratedStore.hasOwnerlessActiveExecutionJobs(ExecutionBackend.PEKKO)).isTrue();
    }

    @Test
    void reconciliationClaimsAreActiveDeterministicallyOrderedBoundedAndDeferred() {
        TestDatabase database = migratedDatabase("reconcilable-jobs");
        QueryJobStore store = new JdbcQueryJobStore(database.jdbc(), database.transactions());
        QuerySubmissionService submissions = service(
                store, database, new RecordingGateway(), fixedClock(),
                new QueryAuditService(database.jdbc(), fixedClock()));
        QueryJob newest = submissions.submit(submission("reconcile-newest", "SELECT 1", "SELECT 1"));
        QueryJob oldest = submissions.submit(submission("reconcile-oldest", "SELECT 2", "SELECT 2"));
        QueryJob middle = submissions.submit(submission("reconcile-middle", "SELECT 3", "SELECT 3"));
        QueryJob terminal = submissions.submit(submission("reconcile-terminal", "SELECT 4", "SELECT 4"));
        database.jdbc().update("""
                UPDATE query_job SET status = 'RUNNING', updated_at = ?, reconcile_after = ? WHERE query_id = ?
                """,
                java.sql.Timestamp.from(Instant.parse("2026-08-20T03:00:03Z")),
                java.sql.Timestamp.from(Instant.parse("2026-08-20T03:00:03Z")), newest.queryId());
        database.jdbc().update("""
                UPDATE query_job SET status = 'SUBMITTED', updated_at = ?, reconcile_after = ? WHERE query_id = ?
                """,
                java.sql.Timestamp.from(Instant.parse("2026-08-20T03:00:01Z")),
                java.sql.Timestamp.from(Instant.parse("2026-08-20T03:00:01Z")), oldest.queryId());
        database.jdbc().update("""
                UPDATE query_job SET status = 'RUNNING', updated_at = ?, reconcile_after = ? WHERE query_id = ?
                """,
                java.sql.Timestamp.from(Instant.parse("2026-08-20T03:00:02Z")),
                java.sql.Timestamp.from(Instant.parse("2026-08-20T03:00:02Z")), middle.queryId());
        database.jdbc().update("""
                UPDATE query_job SET status = 'FAILED', updated_at = ?, reconcile_after = ? WHERE query_id = ?
                """,
                java.sql.Timestamp.from(Instant.parse("2026-08-20T03:00:00Z")),
                java.sql.Timestamp.from(Instant.parse("2026-08-20T03:00:00Z")), terminal.queryId());
        Instant now = Instant.parse("2026-08-20T03:00:10Z");
        Instant leaseUntil = now.plusSeconds(30);

        List<QueryJob> first = store.claimReconciliation(ExecutionBackend.FLINK, now, leaseUntil, 2);
        assertThat(first).extracting(QueryJob::queryId)
                .containsExactly(oldest.queryId(), middle.queryId());
        first.forEach(job -> store.deferReconciliation(job, now.plusSeconds(60)));
        assertThat(store.claimReconciliation(ExecutionBackend.FLINK, now, leaseUntil, 500)).extracting(QueryJob::queryId)
                .containsExactly(newest.queryId());
        assertThatThrownBy(() -> store.claimReconciliation(ExecutionBackend.FLINK, now, leaseUntil, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.claimReconciliation(ExecutionBackend.FLINK, now, leaseUntil, 501))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void executionLeaseUsesDatabaseTimeAndCompareAndSetOwnership() {
        TestDatabase database = migratedDatabase("execution-owner-lease");
        QueryJobStore store = new JdbcQueryJobStore(database.jdbc(), database.transactions());
        QuerySubmissionService submissions = service(
                store, database, new RecordingGateway(), fixedClock(),
                new QueryAuditService(database.jdbc(), fixedClock()));
        QueryJob job = submissions.submit(submission("execution-owner", "SELECT 1", "SELECT 1"));
        database.jdbc().update(
                "UPDATE query_job SET execution_backend = 'PEKKO' WHERE query_id = ?",
                job.queryId());
        job = store.find(job.queryId(), job.attempt());

        assertThat(store.claimExecutionLease(job, "gateway-a", Duration.ofSeconds(60))).isTrue();
        assertThat(store.claimExecutionLease(job, "gateway-a", Duration.ofSeconds(60))).isFalse();
        assertThat(store.claimExecutionLease(job, "gateway-b", Duration.ofSeconds(30))).isFalse();
        assertThat(store.renewExecutionLease(job, "gateway-b", Duration.ofSeconds(30))).isFalse();

        Instant databaseNow = database.jdbc().queryForObject(
                "SELECT CURRENT_TIMESTAMP", java.sql.Timestamp.class).toInstant();
        database.jdbc().update(
                "UPDATE query_job SET execution_lease_until = ? WHERE query_id = ?",
                java.sql.Timestamp.from(databaseNow.minusSeconds(1)), job.queryId());

        assertThat(store.claimExecutionLease(job, "gateway-a", Duration.ofSeconds(60))).isFalse();
        assertThat(store.claimExecutionLease(job, "gateway-b", Duration.ofSeconds(30))).isTrue();
        assertThat(store.renewExecutionLease(job, "gateway-a", Duration.ofSeconds(60))).isFalse();
        assertThat(store.renewExecutionLease(job, "gateway-b", Duration.ofSeconds(30))).isTrue();
        store.releaseExecutionLease(job, "gateway-a");
        assertThat(database.jdbc().queryForObject(
                "SELECT execution_owner FROM query_job WHERE query_id = ?",
                String.class,
                job.queryId())).isEqualTo("gateway-b");
        database.jdbc().update(
                "UPDATE query_job SET execution_lease_until = CURRENT_TIMESTAMP + INTERVAL '40' SECOND "
                        + "WHERE query_id = ?",
                job.queryId());
        assertThat(store.claimExpiredExecutionLeases(
                ExecutionBackend.PEKKO, "mixed-config-gateway", Duration.ofSeconds(30), 100)).isEmpty();

        database.jdbc().update(
                "UPDATE query_job SET updated_at = TIMESTAMP WITH TIME ZONE '2099-01-01 00:00:00+00' "
                        + "WHERE query_id = ?",
                job.queryId());
        store.expireExecutionLease(job, "gateway-b");
        assertThat(store.claimExpiredExecutionLeases(
                ExecutionBackend.PEKKO, "gateway-b", Duration.ofSeconds(30), 100)).isEmpty();
        assertThat(store.claimExpiredExecutionLeases(
                ExecutionBackend.PEKKO, "recovery-b", Duration.ofSeconds(30), 100))
                .extracting(QueryJob::queryId)
                .containsExactly(job.queryId());
        store.releaseExecutionLease(job, "recovery-b");
        assertThat(database.jdbc().queryForObject(
                "SELECT execution_owner FROM query_job WHERE query_id = ?",
                String.class,
                job.queryId())).isNull();
        assertThat(store.claimExpiredExecutionLeases(
                ExecutionBackend.PEKKO, "recovery-b", Duration.ofSeconds(30), 100)).isEmpty();
    }

    @Test
    void concurrentReconciliationClaimsAcrossStoreInstancesDoNotDuplicateJobs() throws Exception {
        TestDatabase database = migratedDatabase("concurrent-reconciliation-claims");
        QuerySubmissionService submissions = service(database, new RecordingGateway(), fixedClock());
        for (int index = 0; index < 4; index++) {
            submissions.submit(submission(
                    "reconciliation-claim-" + index, "SELECT " + index, "SELECT " + index));
        }
        QueryJobStore firstStore = new JdbcQueryJobStore(database.jdbc(), database.transactions());
        QueryJobStore secondStore = new JdbcQueryJobStore(database.jdbc(), database.transactions());
        Instant now = Instant.parse("2026-08-20T03:00:01Z");
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<List<QueryJob>> first = executor.submit(
                    () -> claimAfterBarrier(firstStore, now, ready, start));
            Future<List<QueryJob>> second = executor.submit(
                    () -> claimAfterBarrier(secondStore, now, ready, start));
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            List<UUID> firstIds = first.get(5, TimeUnit.SECONDS).stream().map(QueryJob::queryId).toList();
            List<UUID> secondIds = second.get(5, TimeUnit.SECONDS).stream().map(QueryJob::queryId).toList();
            assertThat(firstIds).hasSizeLessThanOrEqualTo(2);
            assertThat(secondIds).hasSizeLessThanOrEqualTo(2);
            assertThat(Collections.disjoint(firstIds, secondIds)).isTrue();
            assertThat(firstIds.size() + secondIds.size()).isBetween(1, 4);
        } finally {
            start.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void failedDispatchIsRecoveredAfterRestartFromDurablePendingClaim() {
        TestDatabase database = migratedDatabase("restart-recovery");
        MutableClock clock = new MutableClock(Instant.parse("2026-08-20T03:00:00Z"));
        FailOnceGateway firstGateway = new FailOnceGateway();
        QuerySubmission request = submission("restart-key", "SELECT id FROM orders", "SELECT 'browser-secret'");
        QuerySubmissionService first = service(database, firstGateway, clock);

        assertThatThrownBy(() -> first.submit(request))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("dispatch unavailable");

        assertThat(database.jdbc().queryForObject("SELECT COUNT(*) FROM query_job", Integer.class)).isOne();
        assertThat(database.jdbc().queryForObject("SELECT COUNT(*) FROM query_submission_claim", Integer.class)).isOne();
        assertThat(database.jdbc().queryForObject(
                "SELECT COUNT(*) FROM query_audit_event WHERE event_type = 'QUERY_SUBMITTED'", Integer.class)).isOne();
        assertThat(database.jdbc().queryForObject(
                "SELECT dispatch_state FROM query_dispatch_outbox", String.class)).isEqualTo("PENDING");
        assertThat(database.jdbc().queryForObject("SELECT approved_sql FROM query_job", String.class))
                .isEqualTo("SELECT id FROM orders")
                .doesNotContain("browser-secret");

        RecordingGateway restartedGateway = new RecordingGateway();
        QuerySubmissionService restarted = service(database, restartedGateway, clock);

        clock.advance(Duration.ofSeconds(5));
        new QueryDispatchRecovery(restarted, 10).recoverAtStartup();
        assertThat(restartedGateway.jobs).hasSize(1);
        assertThat(database.jdbc().queryForObject(
                "SELECT dispatch_state FROM query_dispatch_outbox", String.class)).isEqualTo("DISPATCHED");
        assertThat(restarted.submit(request).queryId()).isEqualTo(restartedGateway.jobs.get(0).queryId());
        assertThat(restartedGateway.jobs).hasSize(1);
        String durableState = database.jdbc().queryForList("SELECT * FROM query_job").toString()
                + database.jdbc().queryForList("SELECT * FROM query_submission_claim")
                + database.jdbc().queryForList("SELECT * FROM query_dispatch_outbox");
        assertThat(durableState)
                .doesNotContain("browser-secret")
                .doesNotContain(restartedGateway.jobTokens.get(0));
    }

    @Test
    void changedImmutableSubmissionConflictsWithDurableTenantClaim() {
        TestDatabase database = migratedDatabase("durable-conflict");
        QuerySubmissionService service = service(database, new RecordingGateway(), fixedClock());
        service.submit(submission("same-key", "SELECT id FROM orders", "SELECT 1"));

        assertThatThrownBy(() -> service.submit(
                submission("same-key", "SELECT amount FROM orders", "SELECT 2")))
                .isInstanceOf(QuerySubmissionConflictException.class);
    }

    @Test
    void submissionAuditFailureRollsBackJobClaimAndOutboxTogether() {
        TestDatabase database = migratedDatabase("atomic-submission");
        Clock clock = fixedClock();
        FailOnceSubmittedAudit audit = new FailOnceSubmittedAudit(database.jdbc(), clock);
        QuerySubmissionService service = service(database, new RecordingGateway(), clock, audit);
        QuerySubmission request = submission("atomic-key", "SELECT id FROM orders", "SELECT 9");

        assertThatThrownBy(() -> service.submit(request))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("audit unavailable");

        assertThat(database.jdbc().queryForObject("SELECT COUNT(*) FROM query_job", Integer.class)).isZero();
        assertThat(database.jdbc().queryForObject("SELECT COUNT(*) FROM query_submission_claim", Integer.class))
                .isZero();
        assertThat(database.jdbc().queryForObject("SELECT COUNT(*) FROM query_dispatch_outbox", Integer.class))
                .isZero();
        assertThat(database.jdbc().queryForObject("SELECT COUNT(*) FROM query_audit_event", Integer.class)).isZero();

        assertThat(service.submit(request).status()).isEqualTo(QueryStatus.SUBMITTED);
    }

    @Test
    void concurrentExactRetriesAcrossServiceInstancesDispatchOnce() throws Exception {
        TestDatabase database = migratedDatabase("concurrent-dispatch");
        Clock clock = fixedClock();
        BarrierGateway gateway = new BarrierGateway();
        QuerySubmissionService firstService = service(database, gateway, clock);
        QuerySubmissionService secondService = service(database, gateway, clock);
        QuerySubmission request = submission("concurrent-key", "SELECT id FROM orders", "SELECT 10");
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<QueryJob> first = executor.submit(() -> firstService.submit(request));
            assertThat(gateway.entered.await(5, TimeUnit.SECONDS)).isTrue();
            Future<QueryJob> second = executor.submit(() -> secondService.submit(request));
            QueryJob secondJob = second.get(5, TimeUnit.SECONDS);
            gateway.release.countDown();
            QueryJob firstJob = first.get(5, TimeUnit.SECONDS);

            assertThat(firstJob.queryId()).isEqualTo(secondJob.queryId());
            assertThat(gateway.jobs).hasSize(1);
        } finally {
            gateway.release.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void recoveryPassIsBounded() {
        TestDatabase database = migratedDatabase("bounded-recovery");
        MutableClock clock = new MutableClock(Instant.parse("2026-08-20T03:00:00Z"));
        for (int index = 0; index < 3; index++) {
            QuerySubmissionService failing = service(database, new FailOnceGateway(), clock);
            int current = index;
            assertThatThrownBy(() -> failing.submit(submission(
                    "bounded-" + current, "SELECT " + current, "SELECT " + current)))
                    .isInstanceOf(IllegalStateException.class);
        }
        RecordingGateway recoveryGateway = new RecordingGateway();
        QuerySubmissionService recovery = service(database, recoveryGateway, clock);

        clock.advance(Duration.ofSeconds(5));
        assertThat(recovery.recoverPendingDispatches(2)).isEqualTo(2);
        assertThat(recoveryGateway.jobs).hasSize(2);
        assertThat(database.jdbc().queryForObject("""
                SELECT COUNT(*) FROM query_dispatch_outbox WHERE dispatch_state = 'PENDING'
                """, Integer.class)).isOne();
    }

    @Test
    void staleDispatchLeaseRecoversCrashAfterExternalCreateBeforeMark() {
        TestDatabase database = migratedDatabase("stale-dispatch-lease");
        Clock clock = fixedClock();
        RecordingGateway initialGateway = new RecordingGateway();
        QuerySubmissionService initial = service(database, initialGateway, clock);
        QueryJob job = initial.submit(submission("stale-lease", "SELECT id FROM orders", "SELECT 11"));
        database.jdbc().update("""
                        UPDATE query_dispatch_outbox
                        SET dispatch_state = 'DISPATCHING', dispatched_at = NULL, lease_until = ?
                        WHERE query_id = ? AND attempt = ?
                        """,
                java.sql.Timestamp.from(clock.instant().minusSeconds(1)), job.queryId(), job.attempt());
        RecordingGateway restartedGateway = new RecordingGateway();

        assertThat(service(database, restartedGateway, clock).recoverPendingDispatches(10)).isOne();
        assertThat(restartedGateway.jobs).singleElement().isEqualTo(job);
        assertThat(database.jdbc().queryForObject(
                "SELECT dispatch_state FROM query_dispatch_outbox", String.class)).isEqualTo("DISPATCHED");
    }

    @Test
    void cancellationClaimCommitsTerminalStateAndPendingCleanupBeforeExternalCleanup() {
        TestDatabase database = migratedDatabase("cancel-before-running");
        Clock clock = fixedClock();
        List<Object> observedAtCleanup = new ArrayList<>();
        FlinkJobGateway gateway = new RecordingGateway() {
            @Override
            public void cancel(QueryJob job) {
                observedAtCleanup.add(database.jdbc().queryForObject(
                        "SELECT status FROM query_job WHERE query_id = ? AND attempt = ?",
                        String.class, job.queryId(), job.attempt()));
                observedAtCleanup.add(dispatchState(database.jdbc(), job.queryId()));
                observedAtCleanup.add(database.jdbc().queryForObject("""
                        SELECT COUNT(*) FROM query_job_transition_event
                        WHERE query_id = ? AND attempt = ?
                          AND from_status = 'SUBMITTED' AND to_status = 'CANCELLED'
                        """, Integer.class, job.queryId(), job.attempt()));
            }
        };
        QuerySubmissionService submissions = service(database, gateway, clock);
        QueryJob submitted = submissions.submit(
                submission("cancel-before-running", "SELECT id FROM orders", "SELECT 12"));

        lifecycle(database, submissions, gateway, clock).cancel(
                submitted.queryId(), submitted.attempt(),
                new TrustedRequestContext("tenant-a", "requester-a"));

        assertThat(observedAtCleanup).containsExactly("CANCELLED", "CANCEL_PENDING", 1);
        assertThat(database.jdbc().queryForObject(
                "SELECT status FROM query_job WHERE query_id = ?", String.class, submitted.queryId()))
                .isEqualTo("CANCELLED");
        assertThat(dispatchState(database.jdbc(), submitted.queryId())).isEqualTo("CANCELLED");
    }

    @Test
    void cancellationCleanupFailureIsRetriedInFullAfterRestartWhileStatusRemainsTerminal() {
        TestDatabase database = migratedDatabase("cancel-cleanup-restart");
        MutableClock clock = new MutableClock(Instant.parse("2026-08-20T03:00:00Z"));
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        QueryResultRepository results = spy(new JdbcQueryResultRepository(database.jdbc()));
        AtomicInteger revokeAttempts = new AtomicInteger();
        doAnswer(invocation -> {
            if (revokeAttempts.getAndIncrement() == 0) {
                throw new IllegalStateException("result revocation unavailable");
            }
            return invocation.callRealMethod();
        }).when(results).revoke(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyInt(),
                org.mockito.ArgumentMatchers.any());
        ResultAccessService access = new ResultAccessService(
                paths, results, clock, Duration.ofMinutes(5), "result-signing-secret",
                URI.create("http://gateway.test/api/query-results/download"));
        CountingCancellationGateway gateway = new CountingCancellationGateway();
        QueryAuditService audit = new QueryAuditService(database.jdbc(), clock);
        QuerySubmissionService submissions = new QuerySubmissionService(
                new JdbcQueryJobStore(database.jdbc(), database.transactions()), gateway, paths,
                new JobTokenService("durable-job-token-secret"), clock,
                RuntimeDescriptorSettings.defaults(), access, audit);
        QueryJob submitted = submissions.submit(
                submission("cancel-cleanup-restart", "SELECT id FROM orders", "SELECT 13"));

        assertThatThrownBy(() -> new QueryLifecycleService(
                submissions, new QueryCleanupService(paths, access, gateway), access, audit).cancel(
                submitted.queryId(), submitted.attempt(),
                new TrustedRequestContext("tenant-a", "requester-a")))
                .isInstanceOf(QueryCleanupService.CancellationException.class)
                .hasRootCauseMessage("result revocation unavailable");
        assertThat(database.jdbc().queryForObject(
                "SELECT status FROM query_job WHERE query_id = ?", String.class, submitted.queryId()))
                .isEqualTo("CANCELLED");
        assertThat(dispatchState(database.jdbc(), submitted.queryId())).isEqualTo("CANCEL_PENDING");
        QueryJobTransitionResult staleFinished = submissions.applyCallback(new QueryCallback(
                submitted.queryId(), submitted.attempt(), UUID.randomUUID(), QueryStatus.FINISHED,
                submissions.jobToken(submitted), URI.create("file:///ignored/data.csv"), "CSV"));
        assertThat(staleFinished.applied()).isFalse();
        assertThat(staleFinished.job().status()).isEqualTo(QueryStatus.CANCELLED);

        clock.advance(Duration.ofSeconds(5));
        QuerySubmissionService restarted = new QuerySubmissionService(
                new JdbcQueryJobStore(database.jdbc(), database.transactions()), gateway, paths,
                new JobTokenService("durable-job-token-secret"), clock,
                RuntimeDescriptorSettings.defaults(), access, audit);
        assertThat(restarted.recoverPendingCancellations(10)).isOne();

        assertThat(revokeAttempts).hasValue(2);
        assertThat(gateway.cancellations).hasValue(1);
        assertThat(dispatchState(database.jdbc(), submitted.queryId())).isEqualTo("CANCELLED");
    }

    @Test
    void terminalObservationRollsBackSyntheticRunningWhenTerminalEventCannotCommit() {
        TestDatabase database = migratedDatabase("atomic-terminal-bridge");
        QuerySubmissionService submissions = service(database, new RecordingGateway(), fixedClock());
        QueryJob submitted = submissions.submit(
                submission("atomic-terminal-bridge", "SELECT id FROM orders", "SELECT 14"));
        database.jdbc().execute("""
                ALTER TABLE query_job_transition_event
                ADD CONSTRAINT ck_test_reject_finished CHECK (to_status <> 'FINISHED')
                """);

        assertThatThrownBy(() -> submissions.applyCallback(new QueryCallback(
                submitted.queryId(), submitted.attempt(), UUID.randomUUID(), QueryStatus.FINISHED,
                submissions.jobToken(submitted), URI.create("file:///ignored/data.json"), "JSON")))
                .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);

        assertThat(database.jdbc().queryForObject(
                "SELECT status FROM query_job WHERE query_id = ?", String.class, submitted.queryId()))
                .isEqualTo("SUBMITTED");
        assertThat(database.jdbc().queryForObject("""
                SELECT COUNT(*) FROM query_job_transition_event
                WHERE query_id = ? AND from_status = 'SUBMITTED' AND to_status = 'RUNNING'
                """, Integer.class, submitted.queryId())).isZero();
    }

    @Test
    void terminalObservationPersistsSyntheticRunningAndTerminalEventsTogether() throws Exception {
        TestDatabase database = migratedDatabase("successful-terminal-bridge");
        QuerySubmissionService submissions = service(database, new RecordingGateway(), fixedClock());
        QueryJob submitted = submissions.submit(
                submission("successful-terminal-bridge", "SELECT id FROM orders", "SELECT 14"));

        Path output = callbackOutput(submitted, "data.json");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "[{}]");
        QueryCallback finished = new QueryCallback(
                submitted.queryId(), submitted.attempt(), UUID.randomUUID(), QueryStatus.FINISHED,
                submissions.jobToken(submitted), output.toUri(), "JSON");
        QueryJobTransitionResult result = submissions.applyCallback(finished);
        QueryJobTransitionResult replay = submissions.applyCallback(finished);

        assertThat(result.applied()).isTrue();
        assertThat(replay.applied()).isFalse();
        assertThat(database.jdbc().queryForObject(
                "SELECT status FROM query_job WHERE query_id = ?", String.class, submitted.queryId()))
                .isEqualTo("FINISHED");
        assertThat(database.jdbc().queryForObject("""
                SELECT COUNT(*) FROM query_job_transition_event
                WHERE query_id = ? AND from_status = 'SUBMITTED' AND to_status = 'RUNNING'
                """, Integer.class, submitted.queryId())).isOne();
        assertThat(database.jdbc().queryForObject("""
                SELECT COUNT(*) FROM query_job_transition_event
                WHERE query_id = ? AND from_status = 'RUNNING' AND to_status = 'FINISHED'
                """, Integer.class, submitted.queryId())).isOne();
        assertThat(database.jdbc().queryForObject(
                "SELECT COUNT(*) FROM query_result WHERE query_id = ? AND attempt = ?",
                Integer.class, submitted.queryId(), submitted.attempt())).isOne();
        assertThat(database.jdbc().queryForObject(
                "SELECT COUNT(*) FROM query_audit_event WHERE callback_event_id = ?",
                Integer.class, finished.eventId())).isOne();
    }

    @Test
    void finishedCallbackRollsBackTerminalTransitionAndAuditWhenResultPublicationFails() throws Exception {
        TestDatabase database = migratedDatabase("atomic-result-publication");
        Clock clock = fixedClock();
        QuerySubmissionService submissions = transactionalService(database, clock);
        QueryJob submitted = submissions.submit(
                submission("atomic-result-publication", "SELECT id FROM orders", "SELECT 21"));
        Path output = callbackOutput(submitted, "data.json");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "[{\"id\":1}]");
        database.jdbc().execute("""
                ALTER TABLE query_result
                ADD CONSTRAINT ck_test_reject_result CHECK (size_bytes < 0)
                """);
        UUID eventId = UUID.randomUUID();

        assertThatThrownBy(() -> submissions.applyCallback(new QueryCallback(
                submitted.queryId(), submitted.attempt(), eventId, QueryStatus.FINISHED,
                submissions.jobToken(submitted), output.toUri(), "JSON")))
                .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);

        assertCallbackRolledBack(database.jdbc(), submitted.queryId(), eventId);
    }

    @Test
    void finishedCallbackRollsBackTerminalTransitionAndResultWhenAuditFails() throws Exception {
        TestDatabase database = migratedDatabase("atomic-callback-audit");
        Clock clock = fixedClock();
        QuerySubmissionService submissions = transactionalService(database, clock);
        QueryJob submitted = submissions.submit(
                submission("atomic-callback-audit", "SELECT id FROM orders", "SELECT 22"));
        Path output = callbackOutput(submitted, "data.json");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "[{\"id\":1}]");
        database.jdbc().execute("""
                ALTER TABLE query_audit_event
                ADD CONSTRAINT ck_test_reject_callback_audit
                CHECK (detail <> 'FINISHED:ACCEPTED')
                """);
        UUID eventId = UUID.randomUUID();

        assertThatThrownBy(() -> submissions.applyCallback(new QueryCallback(
                submitted.queryId(), submitted.attempt(), eventId, QueryStatus.FINISHED,
                submissions.jobToken(submitted), output.toUri(), "JSON")))
                .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);

        assertCallbackRolledBack(database.jdbc(), submitted.queryId(), eventId);
    }

    @Test
    void cancellationDuringExternalCreateSuppressesDispatchAndCompensatesLateCreate() throws Exception {
        TestDatabase database = migratedDatabase("cancel-create-race");
        Clock clock = fixedClock();
        CancellationRaceGateway gateway = new CancellationRaceGateway();
        QuerySubmissionService submissions = service(database, gateway, clock);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<QueryJob> future = executor.submit(() -> submissions.submit(
                    submission("cancel-race", "SELECT id FROM orders", "SELECT 15")));
            assertThat(gateway.claimedBeforeCreate.await(5, TimeUnit.SECONDS)).isTrue();
            UUID queryId = queryId(database.jdbc(), "cancel-race");

            lifecycle(database, submissions, gateway, clock).cancel(
                    queryId, 0, new TrustedRequestContext("tenant-a", "requester-a"));
            gateway.allowCreate.countDown();

            QueryJob submitted = future.get(5, TimeUnit.SECONDS);
            assertThat(submitted.queryId()).isEqualTo(queryId);
            assertThat(gateway.active.get()).isFalse();
            assertThat(gateway.cancellations.get()).isEqualTo(2);
            assertThat(dispatchState(database.jdbc(), queryId)).isEqualTo("CANCELLED");

            RecordingGateway restartedGateway = new RecordingGateway();
            assertThat(service(database, restartedGateway, clock).recoverPendingDispatches(10)).isZero();
            assertThat(restartedGateway.jobs).isEmpty();
        } finally {
            gateway.allowCreate.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void callbackWinningCancellationRaceHasOneTerminalOutcomeAndNoCancellationSideEffects() throws Exception {
        TestDatabase database = migratedDatabase("callback-cancel-race");
        Clock clock = fixedClock();
        CountingCancellationGateway gateway = new CountingCancellationGateway();
        QueryJobStore store = spy(new JdbcQueryJobStore(database.jdbc(), database.transactions()));
        QuerySubmissionService submissions = service(
                store, database, gateway, clock, new QueryAuditService(database.jdbc(), clock));
        QueryJob submitted = submissions.submit(new QuerySubmission(
                "tenant-a", "requester-a", "EXPORT", "{\"version\":7}", "callback-wins",
                "sales", "reporting", "SELECT id FROM orders", "CSV", "SELECT 25"));
        String jobToken = submissions.jobToken(submitted);
        submissions.applyCallback(new QueryCallback(
                submitted.queryId(), submitted.attempt(), UUID.randomUUID(), QueryStatus.RUNNING, jobToken));

        CountDownLatch cancellationReadRunning = new CountDownLatch(1);
        CountDownLatch callbackCommitted = new CountDownLatch(1);
        doAnswer(invocation -> {
            QueryJob found = (QueryJob) invocation.callRealMethod();
            if (Thread.currentThread().getName().equals("callback-winner-cancel")) {
                cancellationReadRunning.countDown();
                if (!callbackCommitted.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting for callback commit");
                }
            }
            return found;
        }).when(store).find(submitted.queryId(), submitted.attempt());

        ExecutorService executor = Executors.newSingleThreadExecutor(
                task -> new Thread(task, "callback-winner-cancel"));
        try {
            Future<Object> cancellation = executor.submit(() -> {
                try {
                    lifecycle(database, submissions, gateway, clock).cancel(
                            submitted.queryId(), submitted.attempt(),
                            new TrustedRequestContext("tenant-a", "requester-a"));
                    return "accepted";
                } catch (RuntimeException failure) {
                    return failure;
                }
            });
            assertThat(cancellationReadRunning.await(5, TimeUnit.SECONDS)).isTrue();

            ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
            Path output = Path.of(URI.create(paths.resultPath(
                    submitted.tenantId(), submitted.queryId(), submitted.attempt()))).resolve("data.csv");
            Files.createDirectories(output.getParent());
            Files.writeString(output, "id\n25\n");
            submissions.applyCallback(new QueryCallback(
                    submitted.queryId(), submitted.attempt(), UUID.randomUUID(), QueryStatus.FINISHED,
                    jobToken, output.toUri(), "CSV"));
            callbackCommitted.countDown();

            assertThat(cancellation.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(QueryLifecycleService.CancellationConflictException.class);
            assertThat(store.find(submitted.queryId(), submitted.attempt()).status()).isEqualTo(QueryStatus.FINISHED);
            assertThat(dispatchState(database.jdbc(), submitted.queryId())).isEqualTo("DISPATCHED");
            assertThat(gateway.cancellations.get()).isZero();
            assertThat(output).exists();
            assertThat(database.jdbc().queryForObject(
                    "SELECT COUNT(*) FROM query_result_revocation WHERE query_id = ? AND attempt = ?",
                    Integer.class, submitted.queryId(), submitted.attempt())).isZero();
            assertThat(database.jdbc().queryForObject("""
                    SELECT COUNT(*) FROM query_audit_event
                    WHERE query_id = ? AND attempt = ? AND event_type = 'QUERY_CANCELLED'
                    """, Integer.class, submitted.queryId(), submitted.attempt())).isZero();
        } finally {
            callbackCommitted.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void failedLateCreateCompensationIsRecoveredAfterRestart() throws Exception {
        TestDatabase database = migratedDatabase("failed-cancel-compensation");
        MutableClock clock = new MutableClock(Instant.parse("2026-08-20T03:00:00Z"));
        FailingCompensationGateway gateway = new FailingCompensationGateway();
        QuerySubmissionService submissions = service(database, gateway, clock);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<QueryJob> future = executor.submit(() -> submissions.submit(
                    submission("failed-compensation", "SELECT id FROM orders", "SELECT 21")));
            assertThat(gateway.claimedBeforeCreate.await(5, TimeUnit.SECONDS)).isTrue();
            UUID queryId = queryId(database.jdbc(), "failed-compensation");

            lifecycle(database, submissions, gateway, clock).cancel(
                    queryId, 0, new TrustedRequestContext("tenant-a", "requester-a"));
            gateway.allowCreate.countDown();

            assertThatThrownBy(() -> future.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(IllegalStateException.class)
                    .hasRootCauseMessage("compensation unavailable");
            assertThat(gateway.active.get()).isTrue();
            assertThat(dispatchState(database.jdbc(), queryId)).isEqualTo("CANCEL_PENDING");

            QuerySubmissionService restarted = service(database, gateway, clock);
            QueryDispatchRecovery recovery = new QueryDispatchRecovery(restarted, 10);
            recovery.recoverAtStartup();
            assertThat(gateway.active.get()).isTrue();
            assertThat(gateway.cancellations.get()).isEqualTo(2);

            clock.advance(Duration.ofSeconds(5));
            recovery.recoverPending();

            assertThat(gateway.active.get()).isFalse();
            assertThat(gateway.cancellations.get()).isEqualTo(3);
            assertThat(dispatchState(database.jdbc(), queryId)).isEqualTo("CANCELLED");
        } finally {
            gateway.allowCreate.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void cancellationRecoveryPassIsBounded() {
        TestDatabase database = migratedDatabase("bounded-cancellation-recovery");
        MutableClock clock = new MutableClock(Instant.parse("2026-08-20T03:00:00Z"));
        QuerySubmissionService initial = service(database, new RecordingGateway(), clock);
        QueryJob first = initial.submit(submission("cancel-bound-1", "SELECT 1", "SELECT 23"));
        QueryJob second = initial.submit(submission("cancel-bound-2", "SELECT 2", "SELECT 24"));
        database.jdbc().update("""
                        UPDATE query_dispatch_outbox
                        SET dispatch_state = 'CANCEL_PENDING', lease_until = NULL, next_attempt_at = ?
                        WHERE query_id IN (?, ?)
                        """,
                java.sql.Timestamp.from(clock.instant()), first.queryId(), second.queryId());
        CountingCancellationGateway gateway = new CountingCancellationGateway();
        QueryDispatchRecovery recovery = new QueryDispatchRecovery(service(database, gateway, clock), 1);

        recovery.recoverAtStartup();

        assertThat(gateway.cancellations.get()).isOne();
        assertThat(database.jdbc().queryForObject(
                "SELECT COUNT(*) FROM query_dispatch_outbox WHERE dispatch_state = 'CANCEL_PENDING'",
                Integer.class)).isOne();

        recovery.recoverPending();

        assertThat(gateway.cancellations.get()).isEqualTo(2);
        assertThat(database.jdbc().queryForObject(
                "SELECT COUNT(*) FROM query_dispatch_outbox WHERE dispatch_state = 'CANCEL_PENDING'",
                Integer.class)).isZero();
    }

    @Test
    void cancellationIdempotentlySuppressesPendingAndDispatchedRowsAcrossRestart() {
        TestDatabase database = migratedDatabase("cancel-pending-dispatched");
        Clock clock = fixedClock();
        FailOnceGateway failingGateway = new FailOnceGateway();
        QuerySubmissionService pendingSubmissions = service(database, failingGateway, clock);
        assertThatThrownBy(() -> pendingSubmissions.submit(
                submission("cancel-pending", "SELECT id FROM orders", "SELECT 16")))
                .isInstanceOf(IllegalStateException.class);
        UUID pendingId = queryId(database.jdbc(), "cancel-pending");

        QueryLifecycleService pendingLifecycle = lifecycle(database, pendingSubmissions, failingGateway, clock);
        pendingLifecycle.cancel(pendingId, 0, new TrustedRequestContext("tenant-a", "requester-a"));
        assertThatThrownBy(() -> pendingLifecycle.cancel(
                pendingId, 0, new TrustedRequestContext("tenant-a", "requester-a")))
                .isInstanceOf(QueryLifecycleService.CancellationConflictException.class);
        assertThat(dispatchState(database.jdbc(), pendingId)).isEqualTo("CANCELLED");

        RecordingGateway restartedGateway = new RecordingGateway();
        assertThat(service(database, restartedGateway, clock).recoverPendingDispatches(1)).isZero();
        assertThat(restartedGateway.jobs).isEmpty();

        RecordingGateway dispatchedGateway = new RecordingGateway();
        QuerySubmissionService dispatchedSubmissions = service(database, dispatchedGateway, clock);
        QueryJob dispatched = dispatchedSubmissions.submit(
                submission("cancel-dispatched", "SELECT amount FROM orders", "SELECT 17"));
        QueryLifecycleService dispatchedLifecycle = lifecycle(
                database, dispatchedSubmissions, dispatchedGateway, clock);
        dispatchedLifecycle.cancel(
                dispatched.queryId(), 0, new TrustedRequestContext("tenant-a", "requester-a"));
        assertThatThrownBy(() -> dispatchedLifecycle.cancel(
                dispatched.queryId(), 0, new TrustedRequestContext("tenant-a", "requester-a")))
                .isInstanceOf(QueryLifecycleService.CancellationConflictException.class);

        assertThat(dispatchState(database.jdbc(), dispatched.queryId())).isEqualTo("CANCELLED");
    }

    @Test
    void cancellationCleansUpUpgradedJobWithoutOutboxRow() throws Exception {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                "jdbc:h2:mem:legacy-job-cancellation-" + UUID.randomUUID()
                        + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "sa",
                "");
        Flyway.configure().dataSource(dataSource).target("4").load().migrate();
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        Clock clock = fixedClock();
        UUID queryId = UUID.randomUUID();
        jdbc.update("""
                        INSERT INTO query_job (
                            query_id, attempt, status, intent, requester_id, tenant_id, policy_snapshot,
                            cr_name, created_at, updated_at, export_format)
                        VALUES (?, 0, 'RUNNING', 'PREVIEW', 'requester-a', 'tenant-a',
                            CAST(? AS JSONB), 'legacy-cr', ?, ?, 'CSV')
                        """,
                queryId, "{\"version\":7}", java.sql.Timestamp.from(clock.instant()),
                java.sql.Timestamp.from(clock.instant()));
        QueryJob legacyJob = new QueryJob(
                queryId, 0, QueryStatus.RUNNING, "PREVIEW", "requester-a", "tenant-a", "{\"version\":7}",
                "legacy", "legacy", "SELECT 1", "legacy-cr", clock.instant(), clock.instant(), "CSV");
        new QueryAuditService(jdbc, clock).recordSubmitted(legacyJob, "SELECT 22");
        Flyway.configure().dataSource(dataSource).load().migrate();
        TestDatabase database = new TestDatabase(jdbc, new DataSourceTransactionManager(dataSource));
        CountingCancellationGateway gateway = new CountingCancellationGateway();
        QuerySubmissionService submissions = service(database, gateway, clock);
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM query_dispatch_outbox WHERE query_id = ? AND attempt = ?",
                Integer.class, legacyJob.queryId(), legacyJob.attempt())).isZero();
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        Path taskPrefix = Path.of(URI.create(
                paths.resultPath(legacyJob.tenantId(), legacyJob.queryId(), legacyJob.attempt())));
        Files.createDirectories(taskPrefix);
        Files.writeString(taskPrefix.resolve("data.csv"), "result");

        lifecycle(database, submissions, gateway, clock).cancel(
                legacyJob.queryId(), legacyJob.attempt(),
                new TrustedRequestContext("tenant-a", "requester-a"));

        assertThat(gateway.cancellations.get()).isOne();
        assertThat(taskPrefix).doesNotExist();
        assertThat(database.jdbc().queryForObject(
                "SELECT COUNT(*) FROM query_result_revocation WHERE query_id = ? AND attempt = ?",
                Integer.class, legacyJob.queryId(), legacyJob.attempt())).isOne();
        assertThat(database.jdbc().queryForObject("""
                SELECT COUNT(*) FROM query_dispatch_outbox
                WHERE query_id = ? AND attempt = ? AND dispatch_state IN ('PENDING', 'DISPATCHING')
                """, Integer.class, legacyJob.queryId(), legacyJob.attempt())).isZero();

        RecordingGateway restartedGateway = new RecordingGateway();
        assertThat(service(database, restartedGateway, clock).recoverPendingDispatches(10)).isZero();
        assertThat(restartedGateway.jobs).isEmpty();
    }

    @Test
    void failedOldestDispatchBacksOffSoNewerEligibleWorkIsNotStarved() {
        TestDatabase database = migratedDatabase("fair-recovery");
        MutableClock clock = new MutableClock(Instant.parse("2026-08-20T03:00:00Z"));
        QuerySubmissionService oldestSubmission = service(database, new FailOnceGateway(), clock);
        assertThatThrownBy(() -> oldestSubmission.submit(
                submission("oldest", "SELECT id FROM orders", "SELECT 18")))
                .isInstanceOf(IllegalStateException.class);
        UUID oldestId = queryId(database.jdbc(), "oldest");
        clock.advance(Duration.ofSeconds(1));
        QuerySubmissionService newerSubmission = service(database, new FailOnceGateway(), clock);
        assertThatThrownBy(() -> newerSubmission.submit(
                submission("newer", "SELECT amount FROM orders", "SELECT 19")))
                .isInstanceOf(IllegalStateException.class);
        UUID newerId = queryId(database.jdbc(), "newer");

        OldestFailsOnceGateway recoveryGateway = new OldestFailsOnceGateway(oldestId);
        QuerySubmissionService recovery = service(database, recoveryGateway, clock);
        clock.advance(Duration.ofSeconds(4));
        assertThat(recovery.recoverPendingDispatches(1)).isZero();
        assertThat(recoveryGateway.attemptedIds).containsExactly(oldestId);

        clock.advance(Duration.ofSeconds(1));
        assertThat(recovery.recoverPendingDispatches(1)).isOne();
        assertThat(recoveryGateway.attemptedIds).containsExactly(oldestId, newerId);

        clock.advance(Duration.ofSeconds(3));
        assertThat(recovery.recoverPendingDispatches(1)).isZero();
        assertThat(recoveryGateway.attemptedIds).containsExactly(oldestId, newerId);

        clock.advance(Duration.ofSeconds(1));
        assertThat(recovery.recoverPendingDispatches(1)).isOne();
        assertThat(recoveryGateway.attemptedIds).containsExactly(oldestId, newerId, oldestId);
        assertThat(database.jdbc().queryForObject(
                "SELECT dispatch_attempt_count FROM query_dispatch_outbox WHERE query_id = ?",
                Integer.class, oldestId)).isEqualTo(3);
    }

    @Test
    void recoveryNeverClaimsTerminalJobs() {
        TestDatabase database = migratedDatabase("terminal-recovery");
        MutableClock clock = new MutableClock(Instant.parse("2026-08-20T03:00:00Z"));
        QuerySubmissionService initial = service(database, new FailOnceGateway(), clock);
        assertThatThrownBy(() -> initial.submit(
                submission("terminal", "SELECT id FROM orders", "SELECT 20")))
                .isInstanceOf(IllegalStateException.class);
        UUID queryId = queryId(database.jdbc(), "terminal");
        database.jdbc().update(
                "UPDATE query_job SET status = 'FAILED' WHERE query_id = ? AND attempt = 0",
                queryId);
        clock.advance(Duration.ofSeconds(5));
        RecordingGateway recoveryGateway = new RecordingGateway();

        assertThat(service(database, recoveryGateway, clock).recoverPendingDispatches(1)).isZero();
        assertThat(recoveryGateway.jobs).isEmpty();
        assertThat(dispatchState(database.jdbc(), queryId)).isEqualTo("PENDING");
    }

    @Test
    void transitionsAndDuplicateEventClaimsSurviveServiceRestart() {
        TestDatabase database = migratedDatabase("durable-transitions");
        Clock clock = fixedClock();
        QuerySubmissionService first = service(database, new RecordingGateway(), clock);
        QueryJob submitted = first.submit(submission("durable-event", "SELECT id FROM orders", "SELECT 12"));
        UUID eventId = UUID.randomUUID();
        QueryCallback running = new QueryCallback(
                submitted.queryId(), submitted.attempt(), eventId, QueryStatus.RUNNING, first.jobToken(submitted));

        QueryJobTransitionResult applied = service(database, new RecordingGateway(), clock).applyCallback(running);
        QueryJobTransitionResult duplicate = service(database, new RecordingGateway(), clock).applyCallback(running);

        assertThat(applied.applied()).isTrue();
        assertThat(duplicate.applied()).isFalse();
        assertThat(duplicate.job().status()).isEqualTo(QueryStatus.RUNNING);
        assertThat(database.jdbc().queryForObject("""
                SELECT COUNT(*) FROM query_job_transition_event
                WHERE query_id = ? AND attempt = ? AND event_id = ?
                """, Integer.class, submitted.queryId(), submitted.attempt(), eventId)).isOne();
    }

    @Test
    void concurrentChangedRequestsYieldOneDurableClaimAndOneConflict() throws Exception {
        TestDatabase database = migratedDatabase("concurrent-conflict");
        Clock clock = fixedClock();
        QuerySubmissionService firstService = service(database, new RecordingGateway(), clock);
        QuerySubmissionService secondService = service(database, new RecordingGateway(), clock);
        QuerySubmission firstRequest = submission("racing-key", "SELECT id FROM orders", "SELECT 13");
        QuerySubmission changedRequest = submission("racing-key", "SELECT amount FROM orders", "SELECT 14");
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<Object> first = executor.submit(
                    () -> submitAfterBarrier(firstService, firstRequest, ready, start));
            Future<Object> changed = executor.submit(
                    () -> submitAfterBarrier(secondService, changedRequest, ready, start));
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            assertThat(List.of(first.get(5, TimeUnit.SECONDS), changed.get(5, TimeUnit.SECONDS)))
                    .anySatisfy(value -> assertThat(value).isInstanceOf(QueryJob.class))
                    .anySatisfy(value -> assertThat(value).isInstanceOf(QuerySubmissionConflictException.class));
            assertThat(database.jdbc().queryForObject(
                    "SELECT COUNT(*) FROM query_submission_claim", Integer.class)).isOne();
        } finally {
            start.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static List<String> tableNames(JdbcTemplate jdbc) {
        return jdbc.queryForList(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'PUBLIC'",
                String.class);
    }

    private static UUID insertLegacyLeaseCandidate(
            JdbcTemplate jdbc, String backend, String status, String dispatchState) {
        UUID queryId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO query_job (
                    query_id, attempt, status, intent, requester_id, tenant_id, policy_snapshot,
                    catalog, schema_name, approved_sql, cr_name, created_at, updated_at,
                    export_format, max_rows_override, reconcile_after, reconcile_lease_until,
                    execution_backend)
                VALUES (?, 0, ?, 'PREVIEW', 'requester-a', 'tenant-a', CAST(? AS JSONB),
                    'sales', 'reporting', 'SELECT 1', NULL, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP,
                    'CSV', NULL, CURRENT_TIMESTAMP, NULL, ?)
                """, queryId, status, "{}", backend);
        jdbc.update("""
                INSERT INTO query_dispatch_outbox (
                    query_id, attempt, dispatch_state, lease_until, created_at, updated_at,
                    dispatched_at, dispatch_attempt_count, next_attempt_at)
                VALUES (?, 0, ?, NULL, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP,
                    CASE WHEN ? = 'DISPATCHED' THEN CURRENT_TIMESTAMP ELSE NULL END,
                    0, CURRENT_TIMESTAMP)
                """, queryId, dispatchState, dispatchState);
        return queryId;
    }

    private static List<String> columnNames(JdbcTemplate jdbc, String table) {
        return jdbc.queryForList(
                "SELECT column_name FROM information_schema.columns WHERE table_schema = 'PUBLIC' AND table_name = ?",
                String.class,
                table);
    }

    private static JdbcTemplate migratedJdbc(String name) {
        return migratedDatabase(name).jdbc();
    }

    private static TestDatabase migratedDatabase(String name) {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                "jdbc:h2:mem:" + name + "-" + UUID.randomUUID() + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "sa",
                "");
        Flyway.configure().dataSource(dataSource).load().migrate();
        return new TestDatabase(
                new JdbcTemplate(dataSource),
                new DataSourceTransactionManager(dataSource));
    }

    private QuerySubmissionService service(TestDatabase database, FlinkJobGateway gateway, Clock clock) {
        return service(database, gateway, clock, new QueryAuditService(database.jdbc(), clock));
    }

    private QuerySubmissionService service(
            TestDatabase database, FlinkJobGateway gateway, Clock clock, QueryAuditService audit) {
        return service(
                new JdbcQueryJobStore(database.jdbc(), database.transactions()),
                database,
                gateway,
                clock,
                audit);
    }

    private QuerySubmissionService transactionalService(TestDatabase database, Clock clock) {
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        return new QuerySubmissionService(
                new JdbcQueryJobStore(database.jdbc(), database.transactions()),
                new RecordingGateway(),
                paths,
                new JobTokenService("durable-job-token-secret"),
                clock,
                RuntimeDescriptorSettings.defaults(),
                new ResultAccessService(
                        paths,
                        new JdbcQueryResultRepository(database.jdbc()),
                        clock,
                        Duration.ofMinutes(5),
                        "result-signing-secret",
                        URI.create("http://gateway.test/api/query-results/download")),
                new QueryAuditService(database.jdbc(), clock),
                database.transactions());
    }

    private Path callbackOutput(QueryJob job, String fileName) {
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        return Path.of(URI.create(paths.resultPath(job.tenantId(), job.queryId(), job.attempt()))).resolve(fileName);
    }

    private static void assertCallbackRolledBack(JdbcTemplate jdbc, UUID queryId, UUID eventId) {
        assertThat(jdbc.queryForObject(
                "SELECT status FROM query_job WHERE query_id = ?", String.class, queryId))
                .isEqualTo("SUBMITTED");
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM query_job_transition_event WHERE query_id = ? AND event_id = ?",
                Integer.class, queryId, eventId)).isZero();
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM query_audit_event WHERE callback_event_id = ?",
                Integer.class, eventId)).isZero();
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM query_result WHERE query_id = ?",
                Integer.class, queryId)).isZero();
    }

    private QuerySubmissionService service(
            QueryJobStore store,
            TestDatabase database,
            FlinkJobGateway gateway,
            Clock clock,
            QueryAuditService audit) {
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        return new QuerySubmissionService(
                store,
                gateway,
                paths,
                new JobTokenService("durable-job-token-secret"),
                clock,
                RuntimeDescriptorSettings.defaults(),
                new ResultAccessService(
                        paths,
                        new JdbcQueryResultRepository(database.jdbc()),
                        clock,
                        Duration.ofMinutes(5),
                        "result-signing-secret",
                        URI.create("http://gateway.test/api/query-results/download")),
                audit);
    }

    private QueryLifecycleService lifecycle(
            TestDatabase database,
            QuerySubmissionService submissions,
            FlinkJobGateway gateway,
            Clock clock) {
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        ResultAccessService access = new ResultAccessService(
                paths,
                new JdbcQueryResultRepository(database.jdbc()),
                clock,
                Duration.ofMinutes(5),
                "result-signing-secret",
                URI.create("http://gateway.test/api/query-results/download"));
        return new QueryLifecycleService(
                submissions,
                new QueryCleanupService(paths, access, gateway),
                access,
                new QueryAuditService(database.jdbc(), clock));
    }

    private static UUID queryId(JdbcTemplate jdbc, String idempotencyKey) {
        return jdbc.queryForObject(
                "SELECT query_id FROM query_submission_claim WHERE idempotency_key = ?",
                UUID.class,
                idempotencyKey);
    }

    private static String dispatchState(JdbcTemplate jdbc, UUID queryId) {
        return jdbc.queryForObject(
                "SELECT dispatch_state FROM query_dispatch_outbox WHERE query_id = ?",
                String.class,
                queryId);
    }

    private static QuerySubmission submission(
            String idempotencyKey, String approvedSql, String originalSql) {
        return new QuerySubmission(
                "tenant-a", "requester-a", "PREVIEW", "{\"version\":7}", idempotencyKey,
                "sales", "reporting", approvedSql, "CSV", originalSql);
    }

    private static Clock fixedClock() {
        return Clock.fixed(Instant.parse("2026-08-20T03:00:00Z"), ZoneOffset.UTC);
    }

    private static Object submitAfterBarrier(
            QuerySubmissionService service,
            QuerySubmission submission,
            CountDownLatch ready,
            CountDownLatch start) throws InterruptedException {
        ready.countDown();
        if (!start.await(5, TimeUnit.SECONDS)) {
            return new IllegalStateException("Timed out waiting for concurrent submission");
        }
        try {
            return service.submit(submission);
        } catch (RuntimeException failure) {
            return failure;
        }
    }

    private static List<QueryJob> claimAfterBarrier(
            QueryJobStore store,
            Instant now,
            CountDownLatch ready,
            CountDownLatch start) throws InterruptedException {
        ready.countDown();
        if (!start.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Timed out waiting for reconciliation claim");
        }
        return store.claimReconciliation(ExecutionBackend.FLINK, now, now.plusSeconds(30), 2);
    }

    private record TestDatabase(JdbcTemplate jdbc, DataSourceTransactionManager transactions) {
    }

    private static class RecordingGateway implements FlinkJobGateway {
        final List<QueryJob> jobs = Collections.synchronizedList(new ArrayList<>());
        final List<String> jobTokens = Collections.synchronizedList(new ArrayList<>());

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
            jobs.add(job);
            jobTokens.add(jobToken);
        }

        @Override
        public void cancel(QueryJob job) {
        }
    }

    private static final class FailOnceGateway extends RecordingGateway {
        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
            throw new IllegalStateException("dispatch unavailable");
        }
    }

    private static final class BarrierGateway extends RecordingGateway {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
            entered.countDown();
            try {
                if (!release.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting to release dispatch");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Dispatch interrupted", interrupted);
            }
            super.submit(job, resultPath, jobToken);
        }
    }

    private static final class CancellationRaceGateway extends RecordingGateway {
        private final CountDownLatch claimedBeforeCreate = new CountDownLatch(1);
        private final CountDownLatch allowCreate = new CountDownLatch(1);
        private final AtomicBoolean active = new AtomicBoolean();
        private final AtomicInteger cancellations = new AtomicInteger();

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
            claimedBeforeCreate.countDown();
            try {
                if (!allowCreate.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting to create external resource");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Dispatch interrupted", interrupted);
            }
            active.set(true);
            super.submit(job, resultPath, jobToken);
        }

        @Override
        public void cancel(QueryJob job) {
            cancellations.incrementAndGet();
            active.set(false);
        }
    }

    private static final class FailingCompensationGateway extends RecordingGateway {
        private final CountDownLatch claimedBeforeCreate = new CountDownLatch(1);
        private final CountDownLatch allowCreate = new CountDownLatch(1);
        private final AtomicBoolean active = new AtomicBoolean();
        private final AtomicBoolean failedCompensation = new AtomicBoolean();
        private final AtomicInteger cancellations = new AtomicInteger();

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
            claimedBeforeCreate.countDown();
            try {
                if (!allowCreate.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting to create external resource");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Dispatch interrupted", interrupted);
            }
            active.set(true);
            super.submit(job, resultPath, jobToken);
        }

        @Override
        public void cancel(QueryJob job) {
            cancellations.incrementAndGet();
            if (active.get() && failedCompensation.compareAndSet(false, true)) {
                throw new IllegalStateException("compensation unavailable");
            }
            active.set(false);
        }
    }

    private static final class CountingCancellationGateway extends RecordingGateway {
        private final AtomicInteger cancellations = new AtomicInteger();

        @Override
        public void cancel(QueryJob job) {
            cancellations.incrementAndGet();
        }
    }

    private static final class OldestFailsOnceGateway extends RecordingGateway {
        private final UUID oldestId;
        private final List<UUID> attemptedIds = new ArrayList<>();
        private boolean failedOldest;

        private OldestFailsOnceGateway(UUID oldestId) {
            this.oldestId = oldestId;
        }

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
            attemptedIds.add(job.queryId());
            if (job.queryId().equals(oldestId) && !failedOldest) {
                failedOldest = true;
                throw new IllegalStateException("oldest dispatch remains unavailable");
            }
            super.submit(job, resultPath, jobToken);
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

    private static final class FailOnceSubmittedAudit extends QueryAuditService {
        private boolean failing = true;

        private FailOnceSubmittedAudit(JdbcTemplate jdbc, Clock clock) {
            super(jdbc, clock);
        }

        @Override
        public void recordSubmitted(QueryJob job, SqlFingerprint fingerprint) {
            if (failing) {
                failing = false;
                throw new IllegalStateException("audit unavailable");
            }
            super.recordSubmitted(job, fingerprint);
        }
    }
}
