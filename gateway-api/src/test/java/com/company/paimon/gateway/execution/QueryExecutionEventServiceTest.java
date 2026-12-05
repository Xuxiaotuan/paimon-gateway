package com.company.paimon.gateway.execution;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.job.InMemoryQueryJobTransitionStore;
import com.company.paimon.gateway.job.JobTokenService;
import com.company.paimon.gateway.job.JdbcQueryJobStore;
import com.company.paimon.gateway.job.QueryCallback;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryJobStateMachine;
import com.company.paimon.gateway.job.QueryJobStore;
import com.company.paimon.gateway.job.QueryJobTransitionResult;
import com.company.paimon.gateway.job.QueryJobTransitionService;
import com.company.paimon.gateway.job.QueryStatus;
import com.company.paimon.gateway.result.ResultAccessService;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionOperations;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class QueryExecutionEventServiceTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-08-29T00:00:00Z"), ZoneOffset.UTC);

    @Test
    void finishedEventUsesSyntheticRunningAndPublishesValidatedResult() {
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore();
        JobTokenService tokens = new JobTokenService("event-service-secret", CLOCK, java.time.Duration.ofHours(1));
        QueryAuditService audit = mock(QueryAuditService.class);
        ResultAccessService results = mock(ResultAccessService.class);
        QueryJob job = submittedJob(store);
        URI output = URI.create("file:///results/data.json");
        QueryCallback callback = new QueryCallback(
                job.queryId(), job.attempt(), UUID.randomUUID(), QueryStatus.FINISHED,
                tokens.issue(job), output, "JSON");
        QueryExecutionEventService events = events(
                store, tokens, results, audit, TransactionOperations.withoutTransaction());

        QueryJobTransitionResult result = events.apply(callback);

        assertThat(result.job().status()).isEqualTo(QueryStatus.FINISHED);
        assertThat(result.applied()).isTrue();
        verify(results).recordCompleted(eq(result.job()), eq(output), eq("JSON"));
    }

    @Test
    void invalidTokenLeavesTheJobUnchanged() {
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore();
        JobTokenService tokens = new JobTokenService("event-service-secret", CLOCK, java.time.Duration.ofHours(1));
        QueryAuditService audit = mock(QueryAuditService.class);
        ResultAccessService results = mock(ResultAccessService.class);
        QueryJob job = submittedJob(store);
        QueryExecutionEventService events = events(
                store, tokens, results, audit, TransactionOperations.withoutTransaction());

        assertThatThrownBy(() -> events.apply(new QueryCallback(
                job.queryId(), job.attempt(), UUID.randomUUID(), QueryStatus.RUNNING, "invalid-token")))
                .isInstanceOf(SecurityException.class)
                .hasMessage("Invalid job token");

        assertThat(store.find(job.queryId(), job.attempt()).status()).isEqualTo(QueryStatus.SUBMITTED);
        verifyNoInteractions(audit, results);
    }

    @Test
    void duplicateTerminalEventIsIdempotent() {
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore();
        JobTokenService tokens = new JobTokenService("event-service-secret", CLOCK, java.time.Duration.ofHours(1));
        QueryJob job = submittedJob(store);
        QueryExecutionEventService events = events(
                store, tokens, null, mock(QueryAuditService.class), TransactionOperations.withoutTransaction());
        QueryCallback callback = new QueryCallback(
                job.queryId(), job.attempt(), UUID.randomUUID(), QueryStatus.FAILED, tokens.issue(job));

        QueryJobTransitionResult first = events.apply(callback);
        QueryJobTransitionResult duplicate = events.apply(callback);

        assertThat(first.applied()).isTrue();
        assertThat(duplicate.applied()).isFalse();
        assertThat(duplicate.job().status()).isEqualTo(QueryStatus.FAILED);
    }

    @Test
    void failedEventDoesNotRequireResultMetadata() {
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore();
        JobTokenService tokens = new JobTokenService("event-service-secret", CLOCK, java.time.Duration.ofHours(1));
        QueryJob job = submittedJob(store);
        QueryExecutionEventService events = events(
                store, tokens, null, mock(QueryAuditService.class), TransactionOperations.withoutTransaction());

        QueryJobTransitionResult result = events.apply(new QueryCallback(
                job.queryId(), job.attempt(), UUID.randomUUID(), QueryStatus.FAILED, tokens.issue(job)));

        assertThat(result.job().status()).isEqualTo(QueryStatus.FAILED);
        assertThat(result.applied()).isTrue();
    }

    @Test
    void auditFailureRollsBackTheCallbackTransition() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                "jdbc:h2:mem:event-service-rollback-" + UUID.randomUUID() + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "sa",
                "");
        Flyway.configure().dataSource(dataSource).load().migrate();
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        DataSourceTransactionManager transactions = new DataSourceTransactionManager(dataSource);
        JdbcQueryJobStore store = new JdbcQueryJobStore(jdbc, transactions);
        JobTokenService tokens = new JobTokenService("event-service-secret", CLOCK, java.time.Duration.ofHours(1));
        QueryAuditService audit = mock(QueryAuditService.class);
        QueryJob job = submittedJob(store);
        QueryCallback callback = new QueryCallback(
                job.queryId(), job.attempt(), UUID.randomUUID(), QueryStatus.RUNNING, tokens.issue(job));
        doThrow(new IllegalStateException("callback audit unavailable"))
                .when(audit).recordCallback(any(QueryJob.class), any(QueryCallback.class), anyBoolean());
        QueryExecutionEventService events = events(store, tokens, null, audit, new TransactionTemplate(transactions));

        assertThatThrownBy(() -> events.apply(callback))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("callback audit unavailable");

        assertThat(store.find(job.queryId(), job.attempt()).status()).isEqualTo(QueryStatus.SUBMITTED);
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM query_job_transition_event WHERE query_id = ? AND event_id = ?",
                Integer.class,
                job.queryId(),
                callback.eventId())).isZero();
    }

    @Test
    void expiredOwnerIsFencedBeforeFinishedAndTheSuccessorAppliesTheAuthoritativeTerminalEvent()
            throws Exception {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                "jdbc:h2:mem:event-service-fencing-" + UUID.randomUUID()
                        + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "sa",
                "");
        Flyway.configure().dataSource(dataSource).load().migrate();
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        DataSourceTransactionManager transactionManager = new DataSourceTransactionManager(dataSource);
        JdbcQueryJobStore store = new JdbcQueryJobStore(jdbc, transactionManager);
        JobTokenService tokens = new JobTokenService("event-service-secret", CLOCK, Duration.ofHours(1));
        ResultAccessService results = mock(ResultAccessService.class);
        QueryJob job = submittedPekkoJob(store);
        assertThat(store.claimExecutionLease(job, "gateway-a", Duration.ofSeconds(60))).isTrue();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        TransactionTemplate delegate = new TransactionTemplate(transactionManager);
        TransactionOperations blockedTransaction = new TransactionOperations() {
            @Override
            public <T> T execute(TransactionCallback<T> action) {
                entered.countDown();
                try {
                    assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
                return delegate.execute(action);
            }
        };
        QueryExecutionEventService gatewayA = events(
                store, tokens, results, mock(QueryAuditService.class), blockedTransaction);
        QueryExecutionEventService gatewayB = events(
                store, tokens, null, mock(QueryAuditService.class), delegate);
        QueryCallback finished = new QueryCallback(
                job.queryId(), job.attempt(), UUID.randomUUID(), QueryStatus.FINISHED,
                tokens.issue(job), URI.create("file:///results/data.json"), "JSON");
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<OwnedQueryExecutionEventResult> staleApply = executor.submit(
                    () -> gatewayA.applyOwned(finished, "gateway-a"));
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            store.expireExecutionLease(job, "gateway-a");
            assertThat(store.claimExecutionLease(job, "gateway-b", Duration.ofSeconds(60))).isTrue();

            release.countDown();

            assertThat(staleApply.get(5, TimeUnit.SECONDS).outcome())
                    .isEqualTo(OwnedQueryExecutionEventResult.Outcome.LOST_OWNERSHIP);
            assertThat(store.find(job.queryId(), job.attempt()).status()).isEqualTo(QueryStatus.SUBMITTED);
            assertThat(jdbc.queryForObject(
                    "SELECT COUNT(*) FROM query_job_transition_event "
                            + "WHERE query_id = ? AND to_status = 'FINISHED'",
                    Integer.class,
                    job.queryId())).isZero();
            verifyNoInteractions(results);

            OwnedQueryExecutionEventResult successor = gatewayB.applyOwned(new QueryCallback(
                    job.queryId(), job.attempt(), UUID.randomUUID(), QueryStatus.FAILED,
                    tokens.issue(job)), "gateway-b");

            assertThat(successor.outcome()).isEqualTo(OwnedQueryExecutionEventResult.Outcome.OWNED);
            assertThat(successor.transition().job().status()).isEqualTo(QueryStatus.FAILED);
            assertThat(jdbc.queryForObject(
                    "SELECT execution_owner FROM query_job WHERE query_id = ?",
                    String.class,
                    job.queryId())).isNull();
        } finally {
            release.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static QueryExecutionEventService events(
            QueryJobStore store,
            JobTokenService tokens,
            ResultAccessService results,
            QueryAuditService audit,
            TransactionOperations transactions) {
        return new QueryExecutionEventService(
                store,
                new QueryJobTransitionService(store, new QueryJobStateMachine(), CLOCK),
                tokens,
                results,
                audit,
                transactions);
    }

    private static QueryJob submittedJob(QueryJobStore store) {
        Instant now = CLOCK.instant();
        QueryJob analyzing = new QueryJob(
                UUID.randomUUID(), 0, QueryStatus.ANALYZING, "PREVIEW", "requester-a", "tenant-a", "{}",
                "sales", "reporting", "SELECT order_id FROM orders", null, now, now, "CSV");
        return store.claimSubmission(
                analyzing,
                "event-service-" + UUID.randomUUID(),
                QueryAuditService.fingerprint("SELECT order_id FROM orders"),
                (job, fingerprint) -> {
                }).job();
    }

    private static QueryJob submittedPekkoJob(QueryJobStore store) {
        Instant now = CLOCK.instant();
        QueryJob analyzing = new QueryJob(
                UUID.randomUUID(), 0, QueryStatus.ANALYZING, "PREVIEW", "requester-a", "tenant-a", "{}",
                "sales", "reporting", "SELECT order_id FROM orders", null, now, now, "CSV", null,
                ExecutionBackend.PEKKO);
        return store.claimSubmission(
                analyzing,
                "event-service-pekko-" + UUID.randomUUID(),
                QueryAuditService.fingerprint("SELECT order_id FROM orders"),
                (job, fingerprint) -> {
                }).job();
    }
}
