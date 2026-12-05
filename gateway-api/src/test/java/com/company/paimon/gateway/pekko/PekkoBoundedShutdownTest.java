package com.company.paimon.gateway.pekko;

import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.execution.OwnedQueryExecutionEventResult;
import com.company.paimon.gateway.execution.QueryExecutionEventService;
import com.company.paimon.gateway.job.JdbcQueryJobStore;
import com.company.paimon.gateway.job.JobTokenService;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryJobStore;
import com.company.paimon.gateway.job.QueryJobTransitionResult;
import com.company.paimon.gateway.job.QueryStatus;
import com.company.paimon.gateway.result.ResultPathFactory;
import com.sun.net.httpserver.HttpServer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PekkoBoundedShutdownTest {

    @TempDir
    Path resultRoot;

    @Test
    void backendCloseDoesNotTouchALockedLeaseAndReturnsBeforeItsDeadline() throws Exception {
        TestDatabase database = database("backend-close-lock");
        QueryJobStore store = database.store();
        QueryJob job = insertJob(database.jdbc(), QueryStatus.SUBMITTED);
        CountDownLatch postEntered = new CountDownLatch(1);
        CountDownLatch releasePost = new CountDownLatch(1);
        List<ExecutorService> executors = new ArrayList<>();
        HttpServer server = stalledServer(postEntered, releasePost, executors);
        PekkoQueryExecutionBackend backend = backend(server, store, job, executors);
        ExecutorService closer = Executors.newSingleThreadExecutor();
        executors.add(closer);
        try {
            backend.submit(job, prefix(job), "bounded-close-job-token");
            assertThat(postEntered.await(2, TimeUnit.SECONDS)).isTrue();

            try (Connection lock = database.dataSource().getConnection()) {
                lock.setAutoCommit(false);
                lockJob(lock, job);
                long started = System.nanoTime();
                Future<?> closing = closer.submit(backend::close);

                closing.get(800, TimeUnit.MILLISECONDS);
                assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofMillis(700));
                assertThat(database.jdbc().queryForObject(
                        "SELECT execution_owner FROM query_job WHERE query_id = ? AND attempt = ?",
                        String.class, job.queryId(), job.attempt())).isEqualTo("backend-close-owner");
                lock.rollback();
            }

            assertThat(awaitClaim(store, "next-backend-owner", Duration.ofSeconds(2))).isTrue();
        } finally {
            releasePost.countDown();
            server.stop(0);
            shutdown(executors);
        }
    }

    @Test
    void recoveryCloseDoesNotTouchALockedLeaseAndLeavesNaturalExpiryRecoverable() throws Exception {
        TestDatabase database = database("recovery-close-lock");
        QueryJobStore store = database.store();
        QueryJob job = insertJob(database.jdbc(), QueryStatus.RUNNING);
        assertThat(store.claimExecutionLease(job, "dead-owner", Duration.ofMillis(100))).isTrue();
        Thread.sleep(150);

        CountDownLatch eventEntered = new CountDownLatch(1);
        CountDownLatch releaseEvent = new CountDownLatch(1);
        QueryExecutionEventService events = mock(QueryExecutionEventService.class);
        when(events.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            eventEntered.countDown();
            assertThat(releaseEvent.await(5, TimeUnit.SECONDS)).isTrue();
            return OwnedQueryExecutionEventResult.owned(new QueryJobTransitionResult(
                    job.withStatus(QueryStatus.FAILED, Instant.now()), true));
        });
        ScheduledExecutorService trigger = Executors.newSingleThreadScheduledExecutor();
        ExecutorService workers = bounded(4, 32);
        ScheduledExecutorService lease = Executors.newSingleThreadScheduledExecutor();
        ExecutorService closer = Executors.newSingleThreadExecutor();
        List<ExecutorService> executors = List.of(trigger, workers, lease, closer);
        PekkoStatusRecovery recovery = new PekkoStatusRecovery(
                store,
                events,
                new JobTokenService("bounded-recovery-secret", Clock.systemUTC(), Duration.ofHours(1)),
                100,
                36,
                25,
                Duration.ofMillis(300),
                Duration.ofMillis(50),
                Duration.ofMillis(20),
                trigger,
                workers,
                lease,
                "recovery-close-owner",
                false);
        try {
            recovery.recoverAtStartup();
            assertThat(eventEntered.await(2, TimeUnit.SECONDS)).isTrue();

            try (Connection lock = database.dataSource().getConnection()) {
                lock.setAutoCommit(false);
                lockJob(lock, job);
                long started = System.nanoTime();
                Future<?> closing = closer.submit(recovery::close);

                closing.get(500, TimeUnit.MILLISECONDS);
                assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofMillis(400));
                assertThat(database.jdbc().queryForObject(
                        "SELECT execution_owner FROM query_job WHERE query_id = ? AND attempt = ?",
                        String.class, job.queryId(), job.attempt())).isEqualTo("recovery-close-owner:recovery");
                lock.rollback();
            }

            releaseEvent.countDown();
            assertThat(awaitClaim(store, "next-recovery-owner", Duration.ofSeconds(2))).isTrue();
        } finally {
            releaseEvent.countDown();
            recovery.close();
            shutdown(executors);
        }
    }

    private PekkoQueryExecutionBackend backend(
            HttpServer server, QueryJobStore store, QueryJob job, List<ExecutorService> executors) {
        ExecutorService copy = bounded(8, 64);
        ExecutorService control = bounded(8, 64);
        ExecutorService event = bounded(4, 32);
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        ScheduledExecutorService retry = Executors.newSingleThreadScheduledExecutor();
        ScheduledExecutorService lease = Executors.newSingleThreadScheduledExecutor();
        executors.addAll(List.of(copy, control, event, timer, retry, lease));
        QueryExecutionEventService events = mock(QueryExecutionEventService.class);
        when(events.applyOwned(any(), anyString())).thenReturn(OwnedQueryExecutionEventResult.owned(
                new QueryJobTransitionResult(job.withStatus(QueryStatus.RUNNING, Instant.now()), true)));
        Duration timeout = Duration.ofMillis(200);
        return new PekkoQueryExecutionBackend(
                HttpClient.newBuilder().connectTimeout(timeout).executor(control).build(),
                URI.create("http://127.0.0.1:" + server.getAddress().getPort()),
                "bounded-close-service-token",
                timeout,
                new PekkoQueryProtocol(1_000, timeout),
                new PekkoResultPublisher(new ResultPathFactory(resultRoot.toUri()), 4_096),
                events,
                store,
                "backend-close-owner",
                Duration.ofMillis(300),
                Duration.ofMillis(50),
                copy,
                control,
                event,
                timer,
                retry,
                lease,
                3,
                Duration.ofMillis(20),
                false);
    }

    private static HttpServer stalledServer(
            CountDownLatch postEntered,
            CountDownLatch releasePost,
            List<ExecutorService> executors) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        ExecutorService serverExecutor = Executors.newCachedThreadPool();
        executors.add(serverExecutor);
        server.setExecutor(serverExecutor);
        server.createContext("/internal/v1/queries", exchange -> {
            if ("DELETE".equals(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
                return;
            }
            exchange.getRequestBody().transferTo(java.io.OutputStream.nullOutputStream());
            postEntered.countDown();
            try {
                releasePost.await(5, TimeUnit.SECONDS);
                exchange.sendResponseHeaders(200, -1);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();
        return server;
    }

    private static void lockJob(Connection connection, QueryJob job) throws Exception {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT query_id FROM query_job WHERE query_id = ? AND attempt = ? FOR UPDATE")) {
            statement.setObject(1, job.queryId());
            statement.setInt(2, job.attempt());
            assertThat(statement.executeQuery().next()).isTrue();
        }
    }

    private static boolean awaitClaim(QueryJobStore store, String owner, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (!store.claimExpiredExecutionLeases(
                    ExecutionBackend.PEKKO, owner, Duration.ofMillis(300), 1).isEmpty()) {
                return true;
            }
            Thread.sleep(20);
        }
        return false;
    }

    private String prefix(QueryJob job) {
        return new ResultPathFactory(resultRoot.toUri())
                .resultPath(job.tenantId(), job.queryId(), job.attempt());
    }

    private static QueryJob insertJob(JdbcTemplate jdbc, QueryStatus status) {
        UUID queryId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO query_job (
                    query_id, attempt, status, intent, requester_id, tenant_id, policy_snapshot,
                    catalog, schema_name, approved_sql, cr_name, created_at, updated_at,
                    export_format, max_rows_override, reconcile_after, reconcile_lease_until,
                    execution_backend)
                VALUES (?, 0, ?, 'PREVIEW', 'requester-a', 'tenant-a', CAST(? AS JSONB),
                    'sales', 'reporting', 'SELECT 1', NULL, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP,
                    'CSV', NULL, CURRENT_TIMESTAMP, NULL, 'PEKKO')
                """, queryId, status.name(), "{}");
        return new QueryJob(
                queryId, 0, status, "PREVIEW", "requester-a", "tenant-a", "{}",
                "sales", "reporting", "SELECT 1", null, Instant.now(), Instant.now(),
                "CSV", null, ExecutionBackend.PEKKO);
    }

    private static TestDatabase database(String name) {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                "jdbc:h2:mem:" + name + "-" + UUID.randomUUID()
                        + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1;LOCK_TIMEOUT=10000",
                "sa",
                "");
        Flyway.configure().dataSource(dataSource).load().migrate();
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        return new TestDatabase(dataSource, jdbc,
                new JdbcQueryJobStore(jdbc, new DataSourceTransactionManager(dataSource)));
    }

    private static ThreadPoolExecutor bounded(int threads, int queueCapacity) {
        return new ThreadPoolExecutor(
                threads, threads, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(queueCapacity), new ThreadPoolExecutor.AbortPolicy());
    }

    private static void shutdown(List<ExecutorService> executors) throws InterruptedException {
        for (ExecutorService executor : executors) {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private record TestDatabase(
            DriverManagerDataSource dataSource, JdbcTemplate jdbc, QueryJobStore store) {
    }
}
