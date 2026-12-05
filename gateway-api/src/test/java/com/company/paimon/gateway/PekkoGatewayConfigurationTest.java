package com.company.paimon.gateway;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.execution.OwnedQueryExecutionEventResult;
import com.company.paimon.gateway.execution.QueryExecutionBackend;
import com.company.paimon.gateway.execution.QueryExecutionEventService;
import com.company.paimon.gateway.execution.QueryExecutionRouter;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryJobStore;
import com.company.paimon.gateway.job.QueryJobTransitionResult;
import com.company.paimon.gateway.job.QueryStatus;
import com.company.paimon.gateway.job.RuntimeDescriptorSettings;
import com.company.paimon.gateway.pekko.PekkoQueryExecutionBackend;
import com.company.paimon.gateway.pekko.PekkoStatusRecovery;
import com.company.paimon.gateway.result.ResultPathFactory;
import com.sun.net.httpserver.HttpServer;
import io.fabric8.kubernetes.client.KubernetesClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

class PekkoGatewayConfigurationTest {

    @TempDir
    Path resultRoot;

    private final ApplicationContextRunner context = new ApplicationContextRunner()
            .withInitializer(started -> started.getBeanFactory()
                    .setConversionService(ApplicationConversionService.getSharedInstance()))
            .withUserConfiguration(GatewayRuntimeConfiguration.class)
            .withPropertyValues(
                    "flink.recovery-enabled=false",
                    "result-storage.base-uri=file:///tmp/paimon-gateway-config-results/",
                    "gateway.execution.preview-backend=flink")
            .withBean(KubernetesClient.class, () -> mock(KubernetesClient.class))
            .withBean(JdbcTemplate.class, () -> mock(JdbcTemplate.class))
            .withBean(PlatformTransactionManager.class, () -> mock(PlatformTransactionManager.class))
            .withBean(QueryAuditService.class, () -> mock(QueryAuditService.class))
            .withBean(RuntimeDescriptorSettings.class, () -> new RuntimeDescriptorSettings(
                    "http://localhost:8090", "default", 100,
                    "http://localhost:8080/internal/query-events"));

    @Test
    void flinkFallbackStartsWithoutAPekkoTokenOrPekkoBeans() {
        AtomicReference<ExecutorService> dispatchExecutor = new AtomicReference<>();
        context.run(started -> {
            assertThat(started).hasNotFailed();
            assertThat(started).doesNotHaveBean(PekkoQueryExecutionBackend.class);
            assertThat(started).doesNotHaveBean(PekkoStatusRecovery.class);
            assertThat(started).doesNotHaveBean("pekkoResultExecutor");
            assertThat(started).doesNotHaveBean("pekkoAbortExecutor");
            assertThat(started).doesNotHaveBean("pekkoEventExecutor");
            assertThat(started.getBean(QueryExecutionRouter.class).backendForIntent("PREVIEW"))
                    .isEqualTo(ExecutionBackend.FLINK);
            assertThat(started.getBeansOfType(QueryExecutionBackend.class)).hasSize(1);
            dispatchExecutor.set(started.getBean("queryDispatchExecutor", ExecutorService.class));
            assertPool(dispatchExecutor.get(), 4, 256);
        });
        assertStopped(dispatchExecutor.get());
    }

    @Test
    void flinkPreviewCanKeepPekkoEnabledForHistoricalAttempts() {
        context.withPropertyValues(
                        "gateway.execution.preview-backend=flink",
                        "pekko.enabled=true",
                        "pekko-query.base-url=http://127.0.0.1:8091",
                        "pekko-query.service-token=test-service-token")
                .run(started -> {
                    assertThat(started).hasNotFailed();
                    assertThat(started).hasSingleBean(PekkoQueryExecutionBackend.class);
                    assertThat(started).hasSingleBean(PekkoStatusRecovery.class);
                    assertThat(started.getBeansOfType(QueryExecutionBackend.class)).hasSize(2);
                    QueryExecutionRouter router = started.getBean(QueryExecutionRouter.class);
                    assertThat(router.backendForIntent("PREVIEW")).isEqualTo(ExecutionBackend.FLINK);
                });
    }

    @Test
    void disabledPekkoFailsFastWhenDurableActivePekkoWorkExists() {
        QueryJobStore store = mock(QueryJobStore.class);
        when(store.hasActiveExecutionJobs(ExecutionBackend.PEKKO)).thenReturn(true);
        context.withAllowBeanDefinitionOverriding(true)
                .withBean("queryJobStore", QueryJobStore.class, () -> store)
                .withPropertyValues("pekko.enabled=false")
                .run(started -> {
                    assertThat(started).hasFailed();
                    assertThat(started.getStartupFailure()).hasMessageContaining("active PEKKO work");
                });
    }

    @Test
    void enabledPekkoFailsFastOnOwnerlessActivePreviewWork() {
        QueryJobStore store = mock(QueryJobStore.class);
        when(store.hasOwnerlessActiveExecutionJobs(ExecutionBackend.PEKKO)).thenReturn(true);
        context.withAllowBeanDefinitionOverriding(true)
                .withBean("queryJobStore", QueryJobStore.class, () -> store)
                .withPropertyValues(
                        "pekko.enabled=true",
                        "pekko-query.base-url=http://127.0.0.1:8091",
                        "pekko-query.service-token=test-service-token")
                .run(started -> {
                    assertThat(started).hasFailed();
                    assertThat(started.getStartupFailure())
                            .hasMessageContaining("ownerless active PEKKO work")
                            .hasMessageContaining("stop submissions");
                });
    }

    @Test
    void pekkoPreviewRequiresPekkoEnabled() {
        context.withPropertyValues(
                        "gateway.execution.preview-backend=pekko",
                        "pekko.enabled=false")
                .run(started -> {
                    assertThat(started).hasFailed();
                    assertThat(started.getStartupFailure()).hasMessageContaining("pekko.enabled=true");
                });
    }

    @Test
    void pekkoSelectionRegistersBothBackendsRecoveryAndIsolatedBoundedShutdownExecutors() {
        AtomicReference<ExecutorService> copyExecutor = new AtomicReference<>();
        AtomicReference<ExecutorService> abortExecutor = new AtomicReference<>();
        AtomicReference<ExecutorService> eventExecutor = new AtomicReference<>();
        AtomicReference<ScheduledExecutorService> scheduler = new AtomicReference<>();
        AtomicReference<ScheduledExecutorService> leaseScheduler = new AtomicReference<>();
        context.withPropertyValues(
                        "gateway.execution.preview-backend=pekko",
                        "pekko.enabled=true",
                        "pekko-query.base-url=http://127.0.0.1:8091",
                        "pekko-query.service-token=test-service-token",
                        "pekko-query.timeout=3s",
                        "pekko-query.max-result-bytes=4096")
                .run(started -> {
                    assertThat(started).hasNotFailed();
                    assertThat(started).hasSingleBean(PekkoQueryExecutionBackend.class);
                    assertThat(started).hasSingleBean(PekkoStatusRecovery.class);
                    assertThat(started.getBeansOfType(QueryExecutionBackend.class)).hasSize(2);
                    assertThat(started.getBean(QueryExecutionRouter.class).backendForIntent("PREVIEW"))
                            .isEqualTo(ExecutionBackend.PEKKO);
                    copyExecutor.set(started.getBean("pekkoResultExecutor", ExecutorService.class));
                    abortExecutor.set(started.getBean("pekkoAbortExecutor", ExecutorService.class));
                    eventExecutor.set(started.getBean("pekkoEventExecutor", ExecutorService.class));
                    scheduler.set(started.getBean(
                            "pekkoOperationTimerScheduler", ScheduledExecutorService.class));
                    leaseScheduler.set(started.getBean("pekkoLeaseScheduler", ScheduledExecutorService.class));
                    assertThat(started.getBean("pekkoProcessGeneration", String.class)).isNotBlank();
                    assertPool(copyExecutor.get(), 8, 64);
                    assertPool(abortExecutor.get(), 8, 64);
                    assertPool(eventExecutor.get(), 4, 32);
                });

        assertStopped(copyExecutor.get());
        assertStopped(abortExecutor.get());
        assertStopped(eventExecutor.get());
        assertThat(scheduler.get()).isNotNull();
        assertThat(scheduler.get().isShutdown()).isTrue();
        assertThat(scheduler.get().isTerminated()).isTrue();
        assertThat(leaseScheduler.get()).isNotNull();
        assertThat(leaseScheduler.get().isShutdown()).isTrue();
        assertThat(leaseScheduler.get().isTerminated()).isTrue();
    }

    @Test
    void springShutdownClosesBackendBeforeWorkersAndDisconnectsAStalledEntity() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        ExecutorService serverExecutor = Executors.newCachedThreadPool();
        CountDownLatch bodyStarted = new CountDownLatch(1);
        CountDownLatch probeDisconnect = new CountDownLatch(1);
        CountDownLatch releaseServer = new CountDownLatch(1);
        CountDownLatch remoteDelete = new CountDownLatch(1);
        CountDownLatch workerStarted = new CountDownLatch(1);
        CountDownLatch workerInterrupted = new CountDownLatch(1);
        CountDownLatch releaseWorker = new CountDownLatch(1);
        server.setExecutor(serverExecutor);
        server.createContext("/internal/v1/queries", exchange -> {
            if ("DELETE".equals(exchange.getRequestMethod())) {
                remoteDelete.countDown();
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
                return;
            }
            exchange.getRequestBody().transferTo(java.io.OutputStream.nullOutputStream());
            exchange.sendResponseHeaders(200, 0);
            try (var body = exchange.getResponseBody()) {
                body.write("{\"value\":\"partial".getBytes(StandardCharsets.UTF_8));
                body.flush();
                bodyStarted.countDown();
                releaseServer.await(10, TimeUnit.SECONDS);
                try {
                    byte[] bytes = "x".repeat(65_536).getBytes(StandardCharsets.UTF_8);
                    for (int index = 0; index < 64; index++) {
                        body.write(bytes);
                        body.flush();
                    }
                } catch (IOException disconnected) {
                    probeDisconnect.countDown();
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        server.start();
        QueryJob job = job();
        QueryExecutionEventService events = authoritativeEvents(job);
        QueryJobStore leases = permissiveLeaseStore();
        AtomicReference<PekkoQueryExecutionBackend> backend = new AtomicReference<>();
        AtomicReference<Path> directory = new AtomicReference<>();
        try {
            context.withAllowBeanDefinitionOverriding(true)
                    .withBean("queryExecutionEventService", QueryExecutionEventService.class, () -> events)
                    .withBean("queryJobStore", QueryJobStore.class, () -> leases)
                    .withPropertyValues(
                            "gateway.execution.preview-backend=pekko",
                            "pekko.enabled=true",
                            "pekko-query.base-url=http://127.0.0.1:" + server.getAddress().getPort(),
                            "pekko-query.service-token=test-service-token",
                            "pekko-query.timeout=5s",
                            "pekko-query.max-result-bytes=8388608",
                            "result-storage.base-uri=" + resultRoot.toUri())
                    .run(started -> {
                        assertThat(started).hasNotFailed();
                        backend.set(started.getBean(PekkoQueryExecutionBackend.class));
                        started.getBean("pekkoResultExecutor", ExecutorService.class).execute(() -> {
                            workerStarted.countDown();
                            try {
                                releaseWorker.await(10, TimeUnit.SECONDS);
                            } catch (InterruptedException interrupted) {
                                workerInterrupted.countDown();
                                Thread.currentThread().interrupt();
                            }
                        });
                        assertThat(workerStarted.await(3, TimeUnit.SECONDS)).isTrue();
                        ResultPathFactory paths = started.getBean(ResultPathFactory.class);
                        String prefix = paths.resultPath(job.tenantId(), job.queryId(), job.attempt());
                        directory.set(Path.of(URI.create(prefix)));
                        backend.get().submit(job, prefix, "job-token-shutdown-context");
                        assertThat(bodyStarted.await(3, TimeUnit.SECONDS)).isTrue();
                        assertThat(await(() -> hasPart(directory.get()))).isTrue();
                    });

            assertThat(remoteDelete.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(workerInterrupted.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(directory.get().resolve("data.json")).doesNotExist();
            assertThat(hasPart(directory.get())).isFalse();
            assertThatThrownBy(() -> backend.get().submit(
                    job, directory.get().toUri().toString(), "job-token-after-context-close"))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Pekko query backend is closed");
            assertThat(await(() -> noLivePekkoWorkerThreads())).isTrue();
            releaseServer.countDown();
            assertThat(probeDisconnect.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            releaseServer.countDown();
            releaseWorker.countDown();
            server.stop(0);
            serverExecutor.shutdownNow();
            assertThat(serverExecutor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void springContextCloseWaitsForInFlightFinishedCommitAndPreservesTheResult() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        byte[] response = "{\"columns\":[\"id\"],\"types\":[\"INT\"],"
                .concat("\"rows\":[[1]],\"truncated\":false}")
                .getBytes(StandardCharsets.UTF_8);
        AtomicInteger deletes = new AtomicInteger();
        server.createContext("/internal/v1/queries", exchange -> {
            exchange.getRequestBody().transferTo(java.io.OutputStream.nullOutputStream());
            if ("DELETE".equals(exchange.getRequestMethod())) {
                deletes.incrementAndGet();
                exchange.sendResponseHeaders(200, -1);
            } else {
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            }
            exchange.close();
        });
        server.start();
        QueryJob job = job();
        QueryExecutionEventService events = mock(QueryExecutionEventService.class);
        CountDownLatch finishedEntered = new CountDownLatch(1);
        CountDownLatch releaseFinished = new CountDownLatch(1);
        org.mockito.Mockito.when(events.applyOwned(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyString()))
                .thenAnswer(invocation -> {
            com.company.paimon.gateway.job.QueryCallback callback = invocation.getArgument(0);
            if (callback.status() == QueryStatus.FINISHED) {
                finishedEntered.countDown();
                assertThat(releaseFinished.await(5, TimeUnit.SECONDS)).isTrue();
            }
            return OwnedQueryExecutionEventResult.owned(
                    new QueryJobTransitionResult(job.withStatus(callback.status(), Instant.now()), true));
        });
        QueryJobStore leases = permissiveLeaseStore();
        AtomicReference<Path> data = new AtomicReference<>();
        ExecutorService contextCloser = Executors.newSingleThreadExecutor();
        try {
            Future<?> contextRun = contextCloser.submit(() -> context.withAllowBeanDefinitionOverriding(true)
                    .withBean("queryExecutionEventService", QueryExecutionEventService.class, () -> events)
                    .withBean("queryJobStore", QueryJobStore.class, () -> leases)
                    .withPropertyValues(
                            "gateway.execution.preview-backend=pekko",
                            "pekko.enabled=true",
                            "pekko-query.base-url=http://127.0.0.1:" + server.getAddress().getPort(),
                            "pekko-query.service-token=test-service-token",
                            "pekko-query.timeout=2s",
                            "pekko-query.max-result-bytes=4096",
                            "result-storage.base-uri=" + resultRoot.toUri())
                    .run(started -> {
                        assertThat(started).hasNotFailed();
                        ResultPathFactory paths = started.getBean(ResultPathFactory.class);
                        String prefix = paths.resultPath(job.tenantId(), job.queryId(), job.attempt());
                        data.set(Path.of(URI.create(prefix)).resolve("data.json"));
                        started.getBean(PekkoQueryExecutionBackend.class)
                                .submit(job, prefix, "job-token-context-finished-race");
                        try {
                            assertThat(finishedEntered.await(3, TimeUnit.SECONDS)).isTrue();
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(interrupted);
                        }
                    }));

            assertThat(finishedEntered.await(3, TimeUnit.SECONDS)).isTrue();
            Thread.sleep(150);
            assertThat(contextRun.isDone()).isFalse();
            releaseFinished.countDown();
            contextRun.get(5, TimeUnit.SECONDS);

            assertThat(data.get()).exists();
            assertThat(deletes).hasValue(0);
        } finally {
            releaseFinished.countDown();
            server.stop(0);
            contextCloser.shutdownNow();
            assertThat(contextCloser.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @ParameterizedTest(name = "rejects Pekko setting: {0}")
    @MethodSource("invalidPekkoSettings")
    void pekkoSelectionRejectsInvalidConnectionAndLimitSettings(String name, String property) {
        context.withPropertyValues(
                        "gateway.execution.preview-backend=pekko",
                        "pekko.enabled=true",
                        "pekko-query.base-url=http://127.0.0.1:8091",
                        "pekko-query.service-token=test-service-token",
                        "pekko-query.timeout=3s",
                        "pekko-query.max-result-bytes=4096",
                        property)
                .run(started -> assertThat(started).hasFailed());
    }

    private static Stream<Arguments> invalidPekkoSettings() {
        return Stream.of(
                Arguments.of("relative base URI", "pekko-query.base-url=/internal-service"),
                Arguments.of("non-http base URI", "pekko-query.base-url=file:///tmp/service"),
                Arguments.of("blank token", "pekko-query.service-token="),
                Arguments.of("zero timeout", "pekko-query.timeout=0ms"),
                Arguments.of("zero max bytes", "pekko-query.max-result-bytes=0"),
                Arguments.of("zero terminal attempts", "pekko-query.terminal-event-attempts=0"),
                Arguments.of("zero terminal retry delay", "pekko-query.terminal-event-retry-delay=0ms"),
                Arguments.of("zero execution lease", "pekko-query.execution-lease-duration=0ms"),
                Arguments.of("too-small execution lease", "pekko-query.execution-lease-duration=4s"),
                Arguments.of("zero execution renewal", "pekko-query.execution-lease-renew-interval=0ms"),
                Arguments.of("renewal not below one third", "pekko-query.execution-lease-renew-interval=30s"),
                Arguments.of("busy recovery interval", "pekko-query.recovery-interval-ms=1"));
    }

    private static QueryJobStore permissiveLeaseStore() {
        QueryJobStore store = mock(QueryJobStore.class);
        when(store.claimExecutionLease(any(), any(), any())).thenReturn(true);
        when(store.renewExecutionLease(any(), any(), any())).thenReturn(true);
        return store;
    }

    private static void assertPool(ExecutorService executor, int threads, int queueCapacity) {
        assertThat(executor).isInstanceOf(ThreadPoolExecutor.class);
        ThreadPoolExecutor bounded = (ThreadPoolExecutor) executor;
        assertThat(bounded.getCorePoolSize()).isEqualTo(threads);
        assertThat(bounded.getMaximumPoolSize()).isEqualTo(threads);
        assertThat(bounded.getQueue().remainingCapacity()).isEqualTo(queueCapacity);
    }

    private static void assertStopped(ExecutorService executor) {
        assertThat(executor).isNotNull();
        assertThat(executor.isShutdown()).isTrue();
        assertThat(executor.isTerminated()).isTrue();
    }

    private static QueryExecutionEventService authoritativeEvents(QueryJob job) {
        QueryExecutionEventService events = mock(QueryExecutionEventService.class);
        when(events.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            com.company.paimon.gateway.job.QueryCallback callback = invocation.getArgument(0);
            return OwnedQueryExecutionEventResult.owned(
                    new QueryJobTransitionResult(job.withStatus(callback.status(), Instant.now()), true));
        });
        return events;
    }

    private static boolean await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return true;
            }
            Thread.sleep(10);
        }
        return condition.getAsBoolean();
    }

    private static boolean hasPart(Path directory) {
        if (directory == null || !Files.exists(directory)) {
            return false;
        }
        try (var children = Files.list(directory)) {
            return children.anyMatch(path -> path.getFileName().toString().endsWith(".part"));
        } catch (IOException failure) {
            return false;
        }
    }

    private static boolean noLivePekkoWorkerThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .noneMatch(thread -> thread.isAlive() && thread.getName().startsWith("pekko-gateway-"));
    }

    private static QueryJob job() {
        Instant now = Instant.parse("2026-08-30T00:00:00Z");
        return new QueryJob(
                UUID.randomUUID(),
                0,
                QueryStatus.SUBMITTED,
                "PREVIEW",
                "requester-a",
                "tenant-a",
                "{}",
                "sales",
                "reporting",
                "SELECT id FROM orders",
                null,
                now,
                now,
                "CSV",
                null,
                ExecutionBackend.PEKKO);
    }
}
