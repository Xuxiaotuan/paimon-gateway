package com.company.paimon.gateway.pekko;

import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.execution.OwnedQueryExecutionEventResult;
import com.company.paimon.gateway.execution.QueryExecutionEventService;
import com.company.paimon.gateway.job.InMemoryQueryJobTransitionStore;
import com.company.paimon.gateway.job.JobTokenService;
import com.company.paimon.gateway.job.QueryCallback;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryJobStateMachine;
import com.company.paimon.gateway.job.QueryJobStore;
import com.company.paimon.gateway.job.QueryJobTransitionResult;
import com.company.paimon.gateway.job.QueryJobTransitionService;
import com.company.paimon.gateway.job.QueryStatus;
import com.company.paimon.gateway.result.ResultPathFactory;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.http.Fault;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.springframework.transaction.support.TransactionOperations;

import java.net.URI;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import com.sun.net.httpserver.HttpServer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.Clock;
import java.time.ZoneOffset;
import java.time.ZoneId;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.delete;
import static com.github.tomakehurst.wiremock.client.WireMock.deleteRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PekkoQueryExecutionBackendTest {

    private static final String SERVICE_TOKEN = "internal-service-token";
    private static final String RESPONSE = "{\"columns\":[\"id\"],\"types\":[\"INT\"],"
            + "\"rows\":[[1]],\"truncated\":false}";

    @TempDir
    Path resultRoot;

    private WireMockServer server;
    private ResultPathFactory resultPaths;
    private final List<ExecutorService> executors = new ArrayList<>();

    @BeforeEach
    void startServer() {
        server = new WireMockServer(0);
        server.start();
        resultPaths = new ResultPathFactory(resultRoot.toUri());
    }

    @AfterEach
    void stopServerAndExecutors() throws Exception {
        if (server != null) {
            server.stop();
        }
        for (ExecutorService executor : executors) {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void submitReturnsBeforeDelayedHeadersAndSendsTheExactVersionTwoRequest() throws Exception {
        QueryJob job = job(UUID.fromString("123e4567-e89b-12d3-a456-426614174000"));
        QueryExecutionEventService events = successfulEvents();
        PekkoQueryExecutionBackend backend = backend(Duration.ofSeconds(3), 4_096, events);
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withFixedDelay(700)
                        .withHeader("Content-Type", "application/json").withBody(RESPONSE)));

        long started = System.nanoTime();
        backend.submit(job, prefix(job), "job-token-must-not-leak");
        long elapsedMillis = Duration.ofNanos(System.nanoTime() - started).toMillis();

        assertThat(elapsedMillis).isLessThan(250);
        verify(events, timeout(3_000)).applyOwned(
                argThat(callback -> callback.status() == QueryStatus.RUNNING), anyString());
        verify(events, timeout(5_000)).applyOwned(
                argThat(callback -> callback.status() == QueryStatus.FINISHED), anyString());
        server.verify(postRequestedFor(urlEqualTo("/internal/v1/queries"))
                .withHeader("Authorization", equalTo("Bearer " + SERVICE_TOKEN))
                .withHeader("Content-Type", equalTo("application/json"))
                .withRequestBody(equalTo("{\"protocolVersion\":\"2\","
                        + "\"queryId\":\"123e4567-e89b-12d3-a456-426614174000\","
                        + "\"attempt\":1,\"tenantId\":\"tenant-a\",\"catalog\":\"sales\","
                        + "\"database\":\"reporting\",\"sql\":\"SELECT id FROM orders\","
                        + "\"snapshot\":null,\"limits\":{\"maxRows\":100,"
                        + "\"timeoutMillis\":3000,\"maxSplits\":256,\"parallelism\":4,"
                        + "\"maxResultBytes\":2097152}}")));
        String servedRequest = server.getAllServeEvents().get(0).getRequest().getBodyAsString();
        assertThat(servedRequest).doesNotContain("job-token-must-not-leak", prefix(job), SERVICE_TOKEN);
    }

    @Test
    void acceptedHeadersApplyRunningAndEofPublishesExactBytesBeforeFinished() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryExecutionEventService events = successfulEvents();
        PekkoQueryExecutionBackend backend = backend(Duration.ofSeconds(3), 4_096, events);
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withHeader("Content-Type", "application/json")
                        .withChunkedDribbleDelay(4, 400).withBody(RESPONSE)));

        backend.submit(job, prefix(job), "job-token-a");

        ArgumentCaptor<QueryCallback> callbacks = ArgumentCaptor.forClass(QueryCallback.class);
        verify(events, timeout(5_000).times(2)).applyOwned(callbacks.capture(), anyString());
        assertThat(callbacks.getAllValues()).extracting(QueryCallback::status)
                .containsExactly(QueryStatus.RUNNING, QueryStatus.FINISHED);
        QueryCallback finished = callbacks.getAllValues().get(1);
        assertThat(finished.eventId()).isEqualTo(deterministicEvent(job, "FINISHED"));
        assertThat(finished.resultPath()).isEqualTo(Path.of(URI.create(prefix(job))).resolve("data.json").toUri());
        assertThat(finished.resultFormat()).isEqualTo("JSON");
        assertThat(Files.readString(Path.of(finished.resultPath()), StandardCharsets.UTF_8)).isEqualTo(RESPONSE);
    }

    @Test
    void retriesTheSameFinishedEventAfterTransientDeliveryFailuresWithoutRepublishing() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryExecutionEventService events = successfulEvents();
        AtomicInteger finishedAttempts = new AtomicInteger();
        when(events.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            QueryCallback callback = invocation.getArgument(0);
            if (callback.status() == QueryStatus.FINISHED && finishedAttempts.incrementAndGet() < 3) {
                throw new IllegalStateException("transient event-store failure");
            }
            return ownedApplied(callback);
        });
        PekkoQueryExecutionBackend backend = backend(
                Duration.ofSeconds(3), 4_096, events, 4, Duration.ofMillis(20));
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withBody(RESPONSE)));

        backend.submit(job, prefix(job), "job-token-retry");

        assertThat(await(() -> finishedAttempts.get() == 3)).isTrue();
        ArgumentCaptor<QueryCallback> callbacks = ArgumentCaptor.forClass(QueryCallback.class);
        verify(events, atLeastOnce()).applyOwned(callbacks.capture(), anyString());
        assertThat(callbacks.getAllValues().stream()
                .filter(callback -> callback.status() == QueryStatus.FINISHED)
                .map(QueryCallback::eventId)
                .toList())
                .containsExactly(
                        deterministicEvent(job, "FINISHED"),
                        deterministicEvent(job, "FINISHED"),
                        deterministicEvent(job, "FINISHED"));
        assertThat(Files.readString(
                Path.of(URI.create(prefix(job))).resolve("data.json"), StandardCharsets.UTF_8))
                .isEqualTo(RESPONSE);
        server.verify(1, postRequestedFor(urlEqualTo("/internal/v1/queries")));
    }

    @Test
    void exhaustedFinishedDeliveryCompensatesThePublishedFileAndDeliversFailed() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryExecutionEventService events = successfulEvents();
        AtomicInteger finishedAttempts = new AtomicInteger();
        AtomicInteger failedAttempts = new AtomicInteger();
        when(events.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            QueryCallback callback = invocation.getArgument(0);
            if (callback.status() == QueryStatus.FINISHED) {
                finishedAttempts.incrementAndGet();
                throw new IllegalStateException("persistent event-store failure");
            }
            if (callback.status() == QueryStatus.FAILED) {
                if (failedAttempts.incrementAndGet() < 4) {
                    throw new IllegalStateException("failed compensation still unavailable");
                }
            }
            return ownedApplied(callback);
        });
        PekkoQueryExecutionBackend backend = backend(
                Duration.ofSeconds(3), 4_096, events, 3, Duration.ofMillis(20));
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withBody(RESPONSE)));

        backend.submit(job, prefix(job), "job-token-compensate");

        assertThat(await(() -> failedAttempts.get() == 4)).isTrue();
        assertThat(finishedAttempts).hasValue(3);
        assertThat(Path.of(URI.create(prefix(job))).resolve("data.json")).doesNotExist();
        ArgumentCaptor<QueryCallback> callbacks = ArgumentCaptor.forClass(QueryCallback.class);
        verify(events, atLeastOnce()).applyOwned(callbacks.capture(), anyString());
        assertThat(callbacks.getAllValues().stream()
                .filter(callback -> callback.status() == QueryStatus.FAILED)
                .map(QueryCallback::eventId)
                .toList())
                .containsExactly(
                        deterministicEvent(job, "FAILED"),
                        deterministicEvent(job, "FAILED"),
                        deterministicEvent(job, "FAILED"),
                        deterministicEvent(job, "FAILED"));
    }

    @Test
    void persistentRunningDeliveryFailureDeletesRemoteAndReliablyCompensatesFailed() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryExecutionEventService events = successfulEvents();
        AtomicInteger runningAttempts = new AtomicInteger();
        AtomicInteger failedAttempts = new AtomicInteger();
        when(events.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            QueryCallback callback = invocation.getArgument(0);
            if (callback.status() == QueryStatus.RUNNING) {
                runningAttempts.incrementAndGet();
                throw new IllegalStateException("running event unavailable");
            }
            if (callback.status() == QueryStatus.FAILED && failedAttempts.incrementAndGet() < 4) {
                throw new IllegalStateException("failed compensation unavailable");
            }
            return ownedApplied(callback);
        });
        PekkoQueryExecutionBackend backend = backend(
                Duration.ofSeconds(3), 4_096, events, 2, Duration.ofMillis(20));
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withBody(RESPONSE)));
        stubDelete(job);

        backend.submit(job, prefix(job), "job-token-running-compensation");

        assertThat(await(() -> failedAttempts.get() == 4)).isTrue();
        assertThat(runningAttempts).hasValue(2);
        assertThat(requestCount("DELETE", identityPath(job))).isEqualTo(1);
        assertThat(Path.of(URI.create(prefix(job))).resolve("data.json")).doesNotExist();
        assertNoParts(Path.of(URI.create(prefix(job))));
        verify(events, never()).applyOwned(
                argThat(callback -> callback.status() == QueryStatus.FINISHED), anyString());
    }

    @Test
    void publishedTerminalRetriesDoNotRaceTheExecutionTimerOrDeleteRemoteWork() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryExecutionEventService events = successfulEvents();
        AtomicInteger finishedAttempts = new AtomicInteger();
        when(events.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            QueryCallback callback = invocation.getArgument(0);
            if (callback.status() == QueryStatus.FINISHED && finishedAttempts.incrementAndGet() < 3) {
                throw new IllegalStateException("transient event-store failure");
            }
            return ownedApplied(callback);
        });
        PekkoQueryExecutionBackend backend = backend(
                Duration.ofMillis(150), 4_096, events, 4, Duration.ofMillis(100));
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withBody(RESPONSE)));

        backend.submit(job, prefix(job), "job-token-terminal-timer");

        assertThat(await(() -> finishedAttempts.get() == 3)).isTrue();
        assertThat(requestCount("DELETE", identityPath(job))).isZero();
        assertThat(Path.of(URI.create(prefix(job))).resolve("data.json")).exists();
    }

    @Test
    void typedTimeoutAndOtherNonSuccessResponsesMapWithoutLeakingBodies() {
        QueryExecutionEventService events = successfulEvents();
        PekkoQueryExecutionBackend backend = backend(Duration.ofSeconds(3), 4_096, events);
        QueryJob timeoutJob = job(UUID.randomUUID());
        QueryJob failedJob = job(UUID.randomUUID());
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .withRequestBody(matchingJsonPath("$.queryId", equalTo(timeoutJob.queryId().toString())))
                .willReturn(aResponse().withStatus(504).withHeader("Content-Type", "application/json")
                        .withBody("{\"code\":\"TIMEOUT\",\"message\":\"safe\","
                                + "\"correlationId\":\"timeout-correlation\"}")));
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .withRequestBody(matchingJsonPath("$.queryId", equalTo(failedJob.queryId().toString())))
                .willReturn(aResponse().withStatus(400).withHeader("Content-Type", "application/json")
                        .withBody("{\"code\":\"INVALID_SQL\","
                                + "\"message\":\"secret-body-file:///private/token\","
                                + "\"correlationId\":\"failed-correlation\"}")));

        backend.submit(timeoutJob, prefix(timeoutJob), "job-token-timeout");
        verify(events, timeout(3_000)).applyOwned(
                argThat(callback -> callback.queryId().equals(timeoutJob.queryId())
                        && callback.status() == QueryStatus.TIMEOUT), anyString());
        backend.submit(failedJob, prefix(failedJob), "job-token-failed");
        verify(events, timeout(3_000)).applyOwned(
                argThat(callback -> callback.queryId().equals(failedJob.queryId())
                        && callback.status() == QueryStatus.FAILED), anyString());

        verify(events, never()).applyOwned(
                argThat(callback -> callback.status() == QueryStatus.FINISHED), anyString());
    }

    @Test
    void disconnectTimeoutMalformedAndBoundedBodiesFailWithoutPublishing() throws Exception {
        QueryExecutionEventService events = successfulEvents();
        QueryJob disconnected = job(UUID.randomUUID());
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withFault(Fault.RANDOM_DATA_THEN_CLOSE)));
        backend(Duration.ofSeconds(2), 4_096, events).submit(disconnected, prefix(disconnected), "job-token-a");
        verify(events, timeout(3_000)).applyOwned(
                argThat(callback -> callback.queryId().equals(disconnected.queryId())
                        && callback.status() == QueryStatus.FAILED), anyString());

        server.resetAll();
        QueryJob timedOut = job(UUID.randomUUID());
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withFixedDelay(600).withBody(RESPONSE)));
        backend(Duration.ofMillis(120), 4_096, events).submit(timedOut, prefix(timedOut), "job-token-b");
        verify(events, timeout(3_000)).applyOwned(
                argThat(callback -> callback.queryId().equals(timedOut.queryId())
                        && callback.status() == QueryStatus.TIMEOUT), anyString());

        server.resetAll();
        QueryJob malformed = job(UUID.randomUUID());
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withBody("{\"rows\":[")));
        backend(Duration.ofSeconds(2), 4_096, events).submit(malformed, prefix(malformed), "job-token-c");
        verify(events, timeout(3_000)).applyOwned(
                argThat(callback -> callback.queryId().equals(malformed.queryId())
                        && callback.status() == QueryStatus.FAILED), anyString());

        server.resetAll();
        QueryJob oversizedResponse = job(UUID.randomUUID());
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withBody("{\"value\":\"" + "x".repeat(200) + "\"}")));
        backend(Duration.ofSeconds(2), 64, events).submit(
                oversizedResponse, prefix(oversizedResponse), "job-token-d");
        verify(events, timeout(3_000)).applyOwned(
                argThat(callback -> callback.queryId().equals(oversizedResponse.queryId())
                        && callback.status() == QueryStatus.FAILED), anyString());

        server.resetAll();
        QueryJob oversizedError = job(UUID.randomUUID());
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(500).withBody("{\"code\":\"INTERNAL_EXECUTION_ERROR\","
                        + "\"message\":\"" + "s".repeat(70_000) + "\",\"correlationId\":\"c\"}")));
        backend(Duration.ofSeconds(2), 4_096, events).submit(
                oversizedError, prefix(oversizedError), "job-token-e");
        verify(events, timeout(3_000)).applyOwned(
                argThat(callback -> callback.queryId().equals(oversizedError.queryId())
                        && callback.status() == QueryStatus.FAILED), anyString());

        for (QueryJob job : List.of(disconnected, timedOut, malformed, oversizedResponse, oversizedError)) {
            Path directory = Path.of(URI.create(prefix(job)));
            assertThat(directory.resolve("data.json")).doesNotExist();
            assertNoParts(directory);
        }
    }

    @Test
    void wholeOperationTimeoutClosesAStalledAcceptedEntityCleansPartAndDeletesRemote() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryExecutionEventService events = successfulEvents();
        CountDownLatch running = new CountDownLatch(1);
        when(events.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            QueryCallback callback = invocation.getArgument(0);
            if (callback.status() == QueryStatus.RUNNING) {
                running.countDown();
            }
            return ownedApplied(callback);
        });
        CountDownLatch bodyStarted = new CountDownLatch(1);
        CountDownLatch releaseBody = new CountDownLatch(1);
        CountDownLatch remoteDelete = new CountDownLatch(1);
        HttpServer stalledServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        ExecutorService serverExecutor = Executors.newCachedThreadPool();
        stalledServer.setExecutor(serverExecutor);
        stalledServer.createContext("/internal/v1/queries", exchange -> {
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
                releaseBody.await(5, TimeUnit.SECONDS);
                body.write("\"}".getBytes(StandardCharsets.UTF_8));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        stalledServer.start();
        try {
            URI baseUri = URI.create("http://127.0.0.1:" + stalledServer.getAddress().getPort());
            PekkoQueryExecutionBackend backend = backend(baseUri, Duration.ofMillis(300), 1_000_000, events);
            backend.submit(job, prefix(job), "job-token-stalled-entity");

            assertThat(bodyStarted.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(running.await(2, TimeUnit.SECONDS)).isTrue();
            verify(events, timeout(3_000).times(1)).applyOwned(
                    argThat(callback -> callback.status() == QueryStatus.TIMEOUT), anyString());
            assertThat(remoteDelete.await(2, TimeUnit.SECONDS)).isTrue();
            Path directory = Path.of(URI.create(prefix(job)));
            assertThat(await(() -> !hasPart(directory))).isTrue();
            assertThat(directory.resolve("data.json")).doesNotExist();
            verify(events, times(1)).applyOwned(
                    argThat(callback -> callback.status() == QueryStatus.TIMEOUT), anyString());
            verify(events, never()).applyOwned(
                    argThat(callback -> callback.status() == QueryStatus.FINISHED), anyString());
        } finally {
            releaseBody.countDown();
            stalledServer.stop(0);
            serverExecutor.shutdownNow();
            assertThat(serverExecutor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void saturatedProductionCopyPoolCannotDelayTimeoutAbortOrKeepRenewingTheLease() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryJobStore store = mock(QueryJobStore.class);
        when(store.claimExecutionLease(any(), anyString(), any())).thenReturn(true);
        AtomicInteger renewals = new AtomicInteger();
        when(store.renewExecutionLease(any(), anyString(), any())).thenAnswer(ignored -> {
            renewals.incrementAndGet();
            return true;
        });
        QueryExecutionEventService events = successfulEvents();
        CountDownLatch running = new CountDownLatch(1);
        when(events.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            QueryCallback callback = invocation.getArgument(0);
            if (callback.status() == QueryStatus.RUNNING) {
                running.countDown();
            }
            return ownedApplied(callback);
        });
        ThreadPoolExecutor copyExecutor = boundedExecutor(8, 64);
        ThreadPoolExecutor controlExecutor = boundedExecutor(8, 64);
        ThreadPoolExecutor eventExecutor = boundedExecutor(4, 32);
        CountDownLatch releaseCopyPool = saturate(copyExecutor, 8, 64);
        CountDownLatch bodyStarted = new CountDownLatch(1);
        CountDownLatch releaseServer = new CountDownLatch(1);
        CountDownLatch disconnected = new CountDownLatch(1);
        CountDownLatch remoteDelete = new CountDownLatch(1);
        HttpServer stalledServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        ExecutorService serverExecutor = Executors.newCachedThreadPool();
        stalledServer.setExecutor(serverExecutor);
        stalledServer.createContext("/internal/v1/queries", exchange -> {
            if ("DELETE".equals(exchange.getRequestMethod())) {
                remoteDelete.countDown();
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
                return;
            }
            exchange.getRequestBody().transferTo(java.io.OutputStream.nullOutputStream());
            exchange.sendResponseHeaders(200, 0);
            try (var body = exchange.getResponseBody()) {
                body.write("{\"partial\":\"".getBytes(StandardCharsets.UTF_8));
                body.flush();
                bodyStarted.countDown();
                releaseServer.await(5, TimeUnit.SECONDS);
                byte[] bytes = "x".repeat(65_536).getBytes(StandardCharsets.UTF_8);
                for (int index = 0; index < 64; index++) {
                    body.write(bytes);
                    body.flush();
                }
            } catch (java.io.IOException closedByTimeout) {
                disconnected.countDown();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        stalledServer.start();
        try {
            PekkoQueryExecutionBackend backend = backendWithExecutors(
                    URI.create("http://127.0.0.1:" + stalledServer.getAddress().getPort()),
                    Duration.ofMillis(350), events, store, copyExecutor, controlExecutor, eventExecutor);
            backend.submit(job, prefix(job), "job-token-copy-saturation");

            assertThat(bodyStarted.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(running.await(2, TimeUnit.SECONDS)).isTrue();
            verify(events, timeout(3_000).times(1)).applyOwned(
                    argThat(callback -> callback.status() == QueryStatus.TIMEOUT), anyString());
            assertThat(remoteDelete.await(2, TimeUnit.SECONDS)).isTrue();
            Thread.sleep(100);
            int renewalsAfterTimeout = renewals.get();
            Thread.sleep(200);
            assertThat(renewals).hasValue(renewalsAfterTimeout);
            releaseServer.countDown();
            assertThat(disconnected.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(backend.activeOperationCount()).isZero();
            verify(events, never()).applyOwned(
                    argThat(callback -> callback.status() == QueryStatus.FAILED
                            || callback.status() == QueryStatus.FINISHED), anyString());
        } finally {
            releaseCopyPool.countDown();
            releaseServer.countDown();
            stalledServer.stop(0);
            serverExecutor.shutdownNow();
            assertThat(serverExecutor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void rejectedTimeoutEventSubmissionRetriesWithoutRenewingUntilExactlyOneTimeoutWins() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryJobStore store = mock(QueryJobStore.class);
        when(store.claimExecutionLease(any(), anyString(), any())).thenReturn(true);
        AtomicInteger renewals = new AtomicInteger();
        when(store.renewExecutionLease(any(), anyString(), any())).thenAnswer(ignored -> {
            renewals.incrementAndGet();
            return true;
        });
        QueryExecutionEventService events = successfulEvents();
        CountDownLatch running = new CountDownLatch(1);
        when(events.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            QueryCallback callback = invocation.getArgument(0);
            if (callback.status() == QueryStatus.RUNNING) {
                running.countDown();
            }
            return ownedApplied(callback);
        });
        ThreadPoolExecutor copyExecutor = boundedExecutor(8, 64);
        ThreadPoolExecutor controlExecutor = boundedExecutor(8, 64);
        ThreadPoolExecutor eventExecutor = boundedExecutor(1, 1);
        PekkoQueryExecutionBackend backend = backendWithExecutors(
                URI.create(server.baseUrl()), Duration.ofSeconds(1), events, store,
                copyExecutor, controlExecutor, eventExecutor);
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200)
                        .withChunkedDribbleDelay(20, 5_000)
                        .withBody("{\"value\":\"" + "x".repeat(200_000) + "\"}")));
        stubDelete(job);

        backend.submit(job, prefix(job), "job-token-event-rejection");
        assertThat(running.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(await(() -> eventExecutor.getActiveCount() == 0)).isTrue();
        CountDownLatch releaseEvents = saturate(eventExecutor, 1, 1);
        try {
            Thread.sleep(1_300);
            verify(events, never()).applyOwned(
                    argThat(callback -> callback.status() == QueryStatus.TIMEOUT), anyString());
            int renewalsAfterDeadline = renewals.get();
            Thread.sleep(150);
            assertThat(renewals).hasValue(renewalsAfterDeadline);

            releaseEvents.countDown();
            verify(events, timeout(3_000).times(1)).applyOwned(
                    argThat(callback -> callback.status() == QueryStatus.TIMEOUT), anyString());
            verify(events, never()).applyOwned(
                    argThat(callback -> callback.status() == QueryStatus.FAILED
                            || callback.status() == QueryStatus.FINISHED), anyString());
            assertThat(await(() -> backend.activeOperationCount() == 0)).isTrue();
        } finally {
            releaseEvents.countDown();
        }
    }

    @Test
    void blockedRecoveryEventCannotDelayAnotherOperationsEntityTimeout() throws Exception {
        QueryJob stale = job(UUID.randomUUID()).withStatus(QueryStatus.RUNNING, Instant.now());
        QueryJobStore recoveryStore = mock(QueryJobStore.class);
        when(recoveryStore.claimExpiredExecutionLeases(any(), anyString(), any(), anyInt()))
                .thenReturn(List.of(stale), List.of());
        when(recoveryStore.renewExecutionLease(any(), anyString(), any())).thenReturn(true);
        QueryExecutionEventService recoveryEvents = mock(QueryExecutionEventService.class);
        CountDownLatch recoveryEntered = new CountDownLatch(1);
        CountDownLatch releaseRecovery = new CountDownLatch(1);
        when(recoveryEvents.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            recoveryEntered.countDown();
            assertThat(releaseRecovery.await(5, TimeUnit.SECONDS)).isTrue();
            QueryCallback callback = invocation.getArgument(0);
            return ownedApplied(callback);
        });
        ScheduledExecutorService recoveryTrigger = Executors.newSingleThreadScheduledExecutor();
        ExecutorService recoveryWorker = Executors.newSingleThreadExecutor();
        ScheduledExecutorService recoveryLease = Executors.newSingleThreadScheduledExecutor();
        executors.add(recoveryTrigger);
        executors.add(recoveryWorker);
        executors.add(recoveryLease);
        JobTokenService recoveryTokens = new JobTokenService(
                "recovery-separation-secret", Clock.systemUTC(), Duration.ofHours(1));
        PekkoStatusRecovery recovery = new PekkoStatusRecovery(
                recoveryStore, recoveryEvents, recoveryTokens, 10, 36, 100,
                Duration.ofSeconds(30), Duration.ofSeconds(5), Duration.ofMillis(20),
                recoveryTrigger, recoveryWorker, recoveryLease, "recovery-isolation", false);

        QueryJob job = job(UUID.randomUUID());
        QueryExecutionEventService events = successfulEvents();
        CountDownLatch running = new CountDownLatch(1);
        when(events.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            QueryCallback callback = invocation.getArgument(0);
            if (callback.status() == QueryStatus.RUNNING) {
                running.countDown();
            }
            return ownedApplied(callback);
        });
        CountDownLatch releaseBody = new CountDownLatch(1);
        HttpServer stalledServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        ExecutorService serverExecutor = Executors.newCachedThreadPool();
        stalledServer.setExecutor(serverExecutor);
        stalledServer.createContext("/internal/v1/queries", exchange -> {
            if ("DELETE".equals(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
                return;
            }
            exchange.getRequestBody().transferTo(java.io.OutputStream.nullOutputStream());
            exchange.sendResponseHeaders(200, 0);
            try (var body = exchange.getResponseBody()) {
                body.write("{\"partial\":".getBytes(StandardCharsets.UTF_8));
                body.flush();
                releaseBody.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        stalledServer.start();
        try {
            recovery.recoverAtStartup();
            assertThat(recoveryEntered.await(2, TimeUnit.SECONDS)).isTrue();
            PekkoQueryExecutionBackend backend = backend(
                    URI.create("http://127.0.0.1:" + stalledServer.getAddress().getPort()),
                    Duration.ofMillis(300), 1_000_000, events);
            backend.submit(job, prefix(job), "job-token-isolated-timeout");

            assertThat(running.await(2, TimeUnit.SECONDS)).isTrue();
            verify(events, timeout(2_000)).applyOwned(
                    argThat(callback -> callback.status() == QueryStatus.TIMEOUT), anyString());
            assertThat(recoveryEntered.getCount()).isZero();
        } finally {
            releaseRecovery.countDown();
            releaseBody.countDown();
            recovery.close();
            stalledServer.stop(0);
            serverExecutor.shutdownNow();
            assertThat(serverExecutor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void timeoutAfterAtomicMoveWaitsForCopyReapDeletesPublishedFileAndEmitsOnlyTimeout() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryExecutionEventService events = successfulEvents();
        CountDownLatch moved = new CountDownLatch(1);
        CountDownLatch releaseMove = new CountDownLatch(1);
        PekkoResultPublisher publisher = new PekkoResultPublisher(
                resultPaths, 4_096, PekkoResultPublisher.Strategy.FILE_KEY_FALLBACK, (point, ignored) -> {
            if (point == PekkoResultPublisher.RacePoint.AFTER_ATOMIC_MOVE) {
                moved.countDown();
                boolean interrupted = false;
                while (true) {
                    try {
                        if (releaseMove.await(5, TimeUnit.SECONDS)) {
                            break;
                        }
                    } catch (InterruptedException expectedDuringTimeout) {
                        interrupted = true;
                    }
                }
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
                });
        PekkoQueryExecutionBackend backend = backend(
                Duration.ofMillis(200), events, publisher, 3, Duration.ofMillis(20));
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withBody(RESPONSE)));
        stubDelete(job);
        try {
            backend.submit(job, prefix(job), "job-token-after-move-timeout");
            assertThat(moved.await(3, TimeUnit.SECONDS)).isTrue();

            Thread.sleep(300);
            verify(events, never()).applyOwned(
                    argThat(callback -> callback.status() == QueryStatus.TIMEOUT), anyString());
            releaseMove.countDown();

            verify(events, timeout(3_000).times(1)).applyOwned(
                    argThat(callback -> callback.status() == QueryStatus.TIMEOUT), anyString());
            Path directory = Path.of(URI.create(prefix(job)));
            assertThat(await(() -> !Files.exists(directory.resolve("data.json")) && !hasPart(directory))).isTrue();
            verify(events, never()).applyOwned(
                    argThat(callback -> callback.status() == QueryStatus.FAILED
                            || callback.status() == QueryStatus.FINISHED), anyString());
        } finally {
            releaseMove.countDown();
        }
    }

    @Test
    void stalledNonSuccessEntityTimesOutWithoutFailedWinningTheTerminalRace() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryExecutionEventService events = successfulEvents();
        PekkoQueryExecutionBackend backend = backend(Duration.ofMillis(250), 1_000_000, events);
        String response = "{\"code\":\"INTERNAL_EXECUTION_ERROR\",\"message\":\""
                + "x".repeat(200_000) + "\",\"correlationId\":\"stalled\"}";
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(500).withChunkedDribbleDelay(20, 5_000).withBody(response)));
        stubDelete(job);

        backend.submit(job, prefix(job), "job-token-stalled-error");

        verify(events, timeout(3_000).times(1)).applyOwned(
                argThat(callback -> callback.status() == QueryStatus.TIMEOUT), anyString());
        assertThat(await(() -> requestCount("DELETE", identityPath(job)) == 1)).isTrue();
        Path directory = Path.of(URI.create(prefix(job)));
        assertThat(directory.resolve("data.json")).doesNotExist();
        assertNoParts(directory);
        verify(events, never()).applyOwned(
                argThat(callback -> callback.status() == QueryStatus.FAILED
                        || callback.status() == QueryStatus.FINISHED), anyString());
    }

    @Test
    void closeWaitsForAnInFlightFinishedApplyAndNeverDeletesItsCommittedResult() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryExecutionEventService events = successfulEvents();
        CountDownLatch finishedEntered = new CountDownLatch(1);
        CountDownLatch releaseFinished = new CountDownLatch(1);
        when(events.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            QueryCallback callback = invocation.getArgument(0);
            if (callback.status() == QueryStatus.FINISHED) {
                finishedEntered.countDown();
                assertThat(releaseFinished.await(5, TimeUnit.SECONDS)).isTrue();
            }
            return ownedApplied(callback);
        });
        PekkoQueryExecutionBackend backend = backend(Duration.ofSeconds(2), 4_096, events);
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withBody(RESPONSE)));
        stubDelete(job);
        ExecutorService closer = Executors.newSingleThreadExecutor();
        executors.add(closer);
        try {
            backend.submit(job, prefix(job), "job-token-close-finished-race");
            assertThat(finishedEntered.await(3, TimeUnit.SECONDS)).isTrue();

            Future<?> close = closer.submit(backend::close);
            Thread.sleep(150);
            assertThat(close.isDone()).isFalse();
            releaseFinished.countDown();
            close.get(3, TimeUnit.SECONDS);

            assertThat(Path.of(URI.create(prefix(job))).resolve("data.json")).exists();
            verify(events, times(1)).applyOwned(
                    argThat(callback -> callback.status() == QueryStatus.FINISHED), anyString());
            verify(events, never()).applyOwned(
                    argThat(callback -> callback.status() == QueryStatus.FAILED
                            || callback.status() == QueryStatus.TIMEOUT), anyString());
        } finally {
            releaseFinished.countDown();
        }
    }

    @Test
    void shutdownBeforeTerminalPersistenceLeavesTheLeaseForNaturalExpiryAndPeriodicRecovery() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        MutableClock databaseClock = new MutableClock(job.updatedAt());
        InMemoryQueryJobTransitionStore sharedStore = new InMemoryQueryJobTransitionStore(databaseClock);
        sharedStore.save(job);
        QueryExecutionEventService unavailableEvents = mock(QueryExecutionEventService.class);
        CountDownLatch runningAttempted = new CountDownLatch(1);
        when(unavailableEvents.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            runningAttempted.countDown();
            throw new IllegalStateException("event store unavailable until shutdown");
        });
        PekkoQueryExecutionBackend backend = backend(
                Duration.ofSeconds(3), unavailableEvents, new PekkoResultPublisher(resultPaths, 4_096),
                10, Duration.ofMillis(500), sharedStore, "stopping-gateway",
                Duration.ofSeconds(3), Duration.ofMillis(500));
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withBody(RESPONSE)));
        stubDelete(job);

        backend.submit(job, prefix(job), "job-token-unresolved-shutdown");
        assertThat(runningAttempted.await(3, TimeUnit.SECONDS)).isTrue();
        backend.close();
        assertThat(sharedStore.find(job.queryId(), job.attempt()).status()).isEqualTo(QueryStatus.SUBMITTED);
        assertThat(sharedStore.claimExpiredExecutionLeases(
                ExecutionBackend.PEKKO, "too-early-recovery", Duration.ofSeconds(3), 1)).isEmpty();
        databaseClock.advance(Duration.ofSeconds(4));

        Clock nextStartupClock = Clock.fixed(job.updatedAt().plusSeconds(60), ZoneOffset.UTC);
        JobTokenService tokens = new JobTokenService(
                "next-startup-recovery-token", nextStartupClock, Duration.ofHours(1));
        QueryExecutionEventService recoveredEvents = QueryExecutionEventService.withoutAudit(
                sharedStore,
                new QueryJobTransitionService(sharedStore, new QueryJobStateMachine(), nextStartupClock),
                tokens,
                null,
                TransactionOperations.withoutTransaction());
        ScheduledExecutorService recoveryScheduler = Executors.newSingleThreadScheduledExecutor();
        ScheduledExecutorService recoveryWorkers = Executors.newSingleThreadScheduledExecutor();
        ScheduledExecutorService recoveryLeaseScheduler = Executors.newSingleThreadScheduledExecutor();
        executors.add(recoveryScheduler);
        executors.add(recoveryWorkers);
        executors.add(recoveryLeaseScheduler);
        PekkoStatusRecovery recovery = new PekkoStatusRecovery(
                sharedStore,
                recoveredEvents,
                tokens,
                100,
                36,
                25,
                Duration.ofSeconds(3),
                Duration.ofMillis(500),
                Duration.ofMillis(10),
                recoveryScheduler,
                recoveryWorkers,
                recoveryLeaseScheduler,
                "next-gateway",
                false);

        recovery.recoverAtStartup();
        recovery.startupCompletion().get(5, TimeUnit.SECONDS);

        assertThat(await(() -> sharedStore.find(job.queryId(), job.attempt()).status() == QueryStatus.FAILED))
                .isTrue();
        recovery.close();
    }

    @Test
    void publisherIdentitySwapNeverEmitsFinishedOrTouchesTheOutsideDirectory() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryExecutionEventService events = successfulEvents();
        String prefix = prefix(job);
        Path directory = Path.of(URI.create(prefix));
        Path displaced = directory.resolveSibling(directory.getFileName() + ".backend-displaced");
        Path outside = Files.createTempDirectory("pekko-backend-swap-outside-");
        Path sentinel = Files.writeString(outside.resolve("sentinel"), "keep");
        PekkoResultPublisher publisher = new PekkoResultPublisher(resultPaths, 4_096, (point, ignored) -> {
            if (point == PekkoResultPublisher.RacePoint.BEFORE_WRITE_CHUNK) {
                Files.move(directory, displaced);
                Files.createSymbolicLink(directory, outside);
            }
        });
        PekkoQueryExecutionBackend backend = backend(
                Duration.ofSeconds(2), events, publisher, 4, Duration.ofMillis(20));
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withBody(RESPONSE)));
        try {
            backend.submit(job, prefix, "job-token-publisher-race");

            verify(events, timeout(3_000)).applyOwned(
                    argThat(callback -> callback.status() == QueryStatus.FAILED), anyString());
            verify(events, never()).applyOwned(
                    argThat(callback -> callback.status() == QueryStatus.FINISHED), anyString());
            assertThat(Files.readString(sentinel)).isEqualTo("keep");
            assertThat(outside.resolve("data.json")).doesNotExist();
            assertThat(hasPart(displaced)).isTrue();
        } finally {
            if (Files.isSymbolicLink(directory)) {
                Files.delete(directory);
            }
            if (Files.exists(displaced)) {
                Files.move(displaced, directory);
            }
            deleteParts(directory);
            Files.deleteIfExists(sentinel);
            Files.deleteIfExists(outside);
        }
    }

    @Test
    void closeCancelsAStalledEntityCleansLocalStateAndRejectsNewSubmissions() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryExecutionEventService events = successfulEvents();
        PekkoQueryExecutionBackend backend = backend(Duration.ofSeconds(2), 1_000_000, events);
        String response = "{\"value\":\"" + "x".repeat(200_000) + "\"}";
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withChunkedDribbleDelay(20, 10_000)
                        .withBody(response)));
        stubDelete(job);
        backend.submit(job, prefix(job), "job-token-shutdown");
        verify(events, timeout(2_000)).applyOwned(
                argThat(callback -> callback.status() == QueryStatus.RUNNING), anyString());
        Path directory = Path.of(URI.create(prefix(job)));
        assertThat(await(() -> hasPart(directory))).isTrue();

        backend.close();

        assertThat(await(() -> requestCount("DELETE", identityPath(job)) == 1)).isTrue();
        assertThat(await(() -> !hasPart(directory))).isTrue();
        assertThat(directory.resolve("data.json")).doesNotExist();
        assertThat(backend.activeOperationCount()).isZero();
        verify(events, never()).applyOwned(
                argThat(callback -> isTerminal(callback.status())), anyString());
        assertThatThrownBy(() -> backend.submit(job, prefix(job), "job-token-after-close"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Pekko query backend is closed");
    }

    @Test
    void cancelBeforeHeadersStopsThePostSendsExactDeleteAndEmitsNoTerminalCallback() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryExecutionEventService events = successfulEvents();
        PekkoQueryExecutionBackend backend = backend(Duration.ofSeconds(3), 4_096, events);
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withFixedDelay(2_000).withBody(RESPONSE)));
        stubDelete(job);

        backend.submit(job, prefix(job), "job-token-cancel");
        assertThat(await(() -> requestCount("POST", "/internal/v1/queries") == 1)).isTrue();
        backend.cancel(job);

        server.verify(deleteRequestedFor(urlEqualTo(identityPath(job)))
                .withHeader("Authorization", equalTo("Bearer " + SERVICE_TOKEN)));
        Thread.sleep(200);
        verify(events, never()).applyOwned(
                argThat(callback -> isTerminal(callback.status())), anyString());
        assertNoParts(Path.of(URI.create(prefix(job))));
    }

    @Test
    void cancelDuringCopyClosesTheStreamCleansThePartAndSuppressesTerminalCallbacks() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryExecutionEventService events = successfulEvents();
        PekkoQueryExecutionBackend backend = backend(Duration.ofSeconds(5), 1_000_000, events);
        String response = "{\"value\":\"" + "x".repeat(200_000) + "\"}";
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withChunkedDribbleDelay(40, 4_000).withBody(response)));
        stubDelete(job);

        backend.submit(job, prefix(job), "job-token-copy-cancel");
        verify(events, timeout(2_000)).applyOwned(
                argThat(callback -> callback.status() == QueryStatus.RUNNING), anyString());
        Path directory = Path.of(URI.create(prefix(job)));
        assertThat(await(() -> hasPart(directory))).isTrue();

        backend.cancel(job);

        assertThat(directory.resolve("data.json")).doesNotExist();
        assertNoParts(directory);
        verify(events, never()).applyOwned(
                argThat(callback -> isTerminal(callback.status())), anyString());
        server.verify(deleteRequestedFor(urlEqualTo(identityPath(job))));
    }

    @Test
    void cancelAfterCompletionAndDuplicateCancelRemainIdempotentAndLeaveActiveStateClean() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryExecutionEventService events = successfulEvents();
        PekkoQueryExecutionBackend backend = backend(Duration.ofSeconds(3), 4_096, events);
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withBody(RESPONSE)));
        stubDelete(job);

        backend.submit(job, prefix(job), "job-token-complete");
        verify(events, timeout(3_000)).applyOwned(
                argThat(callback -> callback.status() == QueryStatus.FINISHED), anyString());

        backend.cancel(job);
        backend.cancel(job);

        server.verify(2, deleteRequestedFor(urlEqualTo(identityPath(job))));
        verify(events, never()).applyOwned(
                argThat(callback -> callback.status() == QueryStatus.CANCELLED), anyString());

        Files.delete(Path.of(URI.create(prefix(job))).resolve("data.json"));
        backend.submit(job, prefix(job), "job-token-resubmit");
        assertThat(await(() -> requestCount("POST", "/internal/v1/queries") == 2)).isTrue();
        verify(events, timeout(3_000).atLeast(2)).applyOwned(
                argThat(callback -> callback.status() == QueryStatus.FINISHED), anyString());
    }

    @Test
    void executionLeaseIsClaimedBeforeHttpAndDuplicateDispatchFromTheSameOwnerDoesNotPostTwice() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        MutableClock databaseClock = new MutableClock(job.updatedAt());
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore(databaseClock);
        store.save(job);
        PekkoQueryExecutionBackend backend = backend(
                Duration.ofSeconds(2), successfulEvents(), new PekkoResultPublisher(resultPaths, 4_096),
                4, Duration.ofMillis(20), store, "gateway-generation-a",
                Duration.ofSeconds(1), Duration.ofMillis(100));
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withFixedDelay(500).withBody(RESPONSE)));

        backend.submit(job, prefix(job), "job-token-owner-a");
        backend.submit(job, prefix(job), "job-token-owner-a");

        assertThat(await(() -> requestCount("POST", "/internal/v1/queries") == 1)).isTrue();
        Thread.sleep(150);
        assertThat(requestCount("POST", "/internal/v1/queries")).isOne();
    }

    @Test
    void blockedFinishedDeliveryKeepsRenewingSoAnotherReplicaCannotClaim() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        MutableClock databaseClock = new MutableClock(job.updatedAt());
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore(databaseClock);
        store.save(job);
        CountDownLatch finishedEntered = new CountDownLatch(1);
        CountDownLatch releaseFinished = new CountDownLatch(1);
        QueryExecutionEventService events = successfulEvents();
        when(events.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            QueryCallback callback = invocation.getArgument(0);
            if (callback.status() == QueryStatus.FINISHED) {
                finishedEntered.countDown();
                assertThat(releaseFinished.await(5, TimeUnit.SECONDS)).isTrue();
            }
            return OwnedQueryExecutionEventResult.owned(new QueryJobTransitionResult(
                    job.withStatus(callback.status(), databaseClock.instant()), true));
        });
        PekkoQueryExecutionBackend backend = backend(
                Duration.ofSeconds(2), events, new PekkoResultPublisher(resultPaths, 4_096),
                4, Duration.ofMillis(20), store, "gateway-generation-a",
                Duration.ofMillis(300), Duration.ofMillis(50));
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withBody(RESPONSE)));
        try {
            backend.submit(job, prefix(job), "job-token-owner-renew");
            assertThat(finishedEntered.await(3, TimeUnit.SECONDS)).isTrue();

            databaseClock.advance(Duration.ofMillis(250));
            Thread.sleep(120);
            databaseClock.advance(Duration.ofMillis(100));

            assertThat(store.claimExpiredExecutionLeases(
                    ExecutionBackend.PEKKO, "gateway-generation-b", Duration.ofMillis(100), 10)).isEmpty();
            releaseFinished.countDown();
            assertThat(await(() -> Files.exists(
                    Path.of(URI.create(prefix(job))).resolve("data.json")))).isTrue();
        } finally {
            releaseFinished.countDown();
        }
    }

    @Test
    void authoritativeCompetingTerminalDeletesPublishedResultWhenFinishedWasNotApplied() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        CountDownLatch finishedObserved = new CountDownLatch(1);
        QueryExecutionEventService events = successfulEvents();
        when(events.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            QueryCallback callback = invocation.getArgument(0);
            if (callback.status() == QueryStatus.FINISHED) {
                finishedObserved.countDown();
                return OwnedQueryExecutionEventResult.owned(
                        new QueryJobTransitionResult(job.withStatus(QueryStatus.FAILED, Instant.now()), false));
            }
            return OwnedQueryExecutionEventResult.owned(
                    new QueryJobTransitionResult(job.withStatus(callback.status(), Instant.now()), true));
        });
        PekkoQueryExecutionBackend backend = backend(Duration.ofSeconds(2), 4_096, events);
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withBody(RESPONSE)));

        backend.submit(job, prefix(job), "job-token-competing-terminal");

        assertThat(finishedObserved.await(3, TimeUnit.SECONDS)).isTrue();
        Path directory = Path.of(URI.create(prefix(job)));
        assertThat(await(() -> !Files.exists(directory.resolve("data.json")))).isTrue();
        assertNoParts(directory);
        verify(events, never()).applyOwned(
                argThat(callback -> callback.status() == QueryStatus.FAILED
                        || callback.status() == QueryStatus.TIMEOUT), anyString());
    }

    @Test
    void failedLeaseRenewalStopsCopyAndSuppressesEveryLaterTerminalEvent() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryJobStore store = mock(QueryJobStore.class);
        when(store.claimExecutionLease(any(), any(), any())).thenReturn(true);
        when(store.renewExecutionLease(any(), any(), any())).thenReturn(false);
        when(store.find(job.queryId(), job.attempt())).thenReturn(job);
        QueryExecutionEventService events = successfulEvents();
        PekkoQueryExecutionBackend backend = backend(
                Duration.ofSeconds(2), events, new PekkoResultPublisher(resultPaths, 1_000_000),
                4, Duration.ofMillis(20), store, "gateway-losing-lease",
                Duration.ofMillis(600), Duration.ofMillis(100));
        String response = "{\"value\":\"" + "x".repeat(200_000) + "\"}";
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withChunkedDribbleDelay(40, 4_000).withBody(response)));

        backend.submit(job, prefix(job), "job-token-lease-loss");

        Path directory = Path.of(URI.create(prefix(job)));
        verify(store, timeout(2_000)).renewExecutionLease(any(), any(), any());
        assertThat(await(() -> !hasPart(directory))).isTrue();
        Thread.sleep(150);
        assertThat(directory.resolve("data.json")).doesNotExist();
        verify(events, never()).applyOwned(
                argThat(callback -> isTerminal(callback.status())), anyString());
        assertThat(requestCount("DELETE", identityPath(job))).isZero();
    }

    @Test
    void explicitOwnedEventFenceStopsTheBackendWithoutGuessingFromTransitionApplied() throws Exception {
        QueryJob job = job(UUID.randomUUID());
        QueryJobStore store = mock(QueryJobStore.class);
        when(store.claimExecutionLease(any(), any(), any())).thenReturn(true);
        when(store.renewExecutionLease(any(), any(), any())).thenReturn(true);
        QueryExecutionEventService events = mock(QueryExecutionEventService.class);
        when(events.applyOwned(any(), eq("gateway-fenced")))
                .thenReturn(OwnedQueryExecutionEventResult.lostOwnership());
        PekkoQueryExecutionBackend backend = backend(
                Duration.ofSeconds(2), events, new PekkoResultPublisher(resultPaths, 4_096),
                4, Duration.ofMillis(20), store, "gateway-fenced",
                Duration.ofSeconds(30), Duration.ofSeconds(5));
        server.stubFor(post(urlEqualTo("/internal/v1/queries"))
                .willReturn(aResponse().withStatus(200).withBody(RESPONSE)));

        backend.submit(job, prefix(job), "job-token-owned-fence");

        verify(events, timeout(2_000)).applyOwned(
                argThat(callback -> callback.status() == QueryStatus.RUNNING), eq("gateway-fenced"));
        verify(events, never()).apply(any());
        Thread.sleep(100);
        Path directory = Path.of(URI.create(prefix(job)));
        assertThat(directory.resolve("data.json")).doesNotExist();
        assertNoParts(directory);
        assertThat(requestCount("DELETE", identityPath(job))).isZero();
    }

    private PekkoQueryExecutionBackend backend(
            Duration requestTimeout, long maxResultBytes, QueryExecutionEventService events) {
        return backend(requestTimeout, maxResultBytes, events, 4, Duration.ofMillis(20));
    }

    private PekkoQueryExecutionBackend backendWithExecutors(
            URI baseUri,
            Duration requestTimeout,
            QueryExecutionEventService events,
            QueryJobStore store,
            ExecutorService copyExecutor,
            ExecutorService controlExecutor,
            ExecutorService eventExecutor) {
        ScheduledExecutorService operationTimer = Executors.newSingleThreadScheduledExecutor();
        ScheduledExecutorService retryScheduler = Executors.newSingleThreadScheduledExecutor();
        ScheduledExecutorService leaseScheduler = Executors.newSingleThreadScheduledExecutor();
        executors.add(copyExecutor);
        executors.add(controlExecutor);
        executors.add(eventExecutor);
        executors.add(operationTimer);
        executors.add(retryScheduler);
        executors.add(leaseScheduler);
        HttpClient client = HttpClient.newBuilder()
                .connectTimeout(requestTimeout)
                .executor(controlExecutor)
                .build();
        return new PekkoQueryExecutionBackend(
                client,
                baseUri,
                SERVICE_TOKEN,
                requestTimeout,
                new PekkoQueryProtocol(100, requestTimeout),
                new PekkoResultPublisher(resultPaths, 1_000_000),
                events,
                store,
                "saturation-test-generation",
                Duration.ofSeconds(2),
                Duration.ofMillis(50),
                copyExecutor,
                controlExecutor,
                eventExecutor,
                operationTimer,
                retryScheduler,
                leaseScheduler,
                4,
                Duration.ofMillis(25),
                false);
    }

    private static ThreadPoolExecutor boundedExecutor(int threads, int queueCapacity) {
        return new ThreadPoolExecutor(
                threads, threads, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(queueCapacity), new ThreadPoolExecutor.AbortPolicy());
    }

    private static CountDownLatch saturate(
            ThreadPoolExecutor executor, int threads, int queueCapacity) throws InterruptedException {
        CountDownLatch started = new CountDownLatch(threads);
        CountDownLatch release = new CountDownLatch(1);
        Runnable blocker = () -> {
            started.countDown();
            try {
                release.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        };
        for (int index = 0; index < threads; index++) {
            executor.execute(blocker);
        }
        assertThat(started.await(3, TimeUnit.SECONDS)).isTrue();
        for (int index = 0; index < queueCapacity; index++) {
            executor.execute(() -> {
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
        }
        assertThat(executor.getQueue()).hasSize(queueCapacity);
        return release;
    }

    private PekkoQueryExecutionBackend backend(
            URI baseUri, Duration requestTimeout, long maxResultBytes, QueryExecutionEventService events) {
        ExecutorService executor = boundedExecutor(8, 64);
        ScheduledExecutorService operationTimer = Executors.newSingleThreadScheduledExecutor();
        executors.add(executor);
        executors.add(operationTimer);
        HttpClient client = HttpClient.newBuilder().connectTimeout(requestTimeout).executor(executor).build();
        return backend(
                baseUri, requestTimeout, events, new PekkoResultPublisher(resultPaths, maxResultBytes),
                4, Duration.ofMillis(20), executor, operationTimer, client);
    }

    private PekkoQueryExecutionBackend backend(
            Duration requestTimeout,
            long maxResultBytes,
            QueryExecutionEventService events,
            int terminalAttempts,
            Duration terminalRetryDelay) {
        ExecutorService executor = boundedExecutor(8, 64);
        executors.add(executor);
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        executors.add(scheduler);
        HttpClient client = HttpClient.newBuilder().connectTimeout(requestTimeout).executor(executor).build();
        return backend(
                URI.create(server.baseUrl()),
                requestTimeout,
                events,
                new PekkoResultPublisher(resultPaths, maxResultBytes),
                terminalAttempts,
                terminalRetryDelay,
                executor,
                scheduler,
                client);
    }

    private PekkoQueryExecutionBackend backend(
            Duration requestTimeout,
            QueryExecutionEventService events,
            PekkoResultPublisher publisher,
            int terminalAttempts,
            Duration terminalRetryDelay) {
        ExecutorService executor = boundedExecutor(8, 64);
        executors.add(executor);
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        executors.add(scheduler);
        HttpClient client = HttpClient.newBuilder().connectTimeout(requestTimeout).executor(executor).build();
        return backend(
                URI.create(server.baseUrl()),
                requestTimeout,
                events,
                publisher,
                terminalAttempts,
                terminalRetryDelay,
                executor,
                scheduler,
                client);
    }

    private PekkoQueryExecutionBackend backend(
            URI baseUri,
            Duration requestTimeout,
            QueryExecutionEventService events,
            PekkoResultPublisher publisher,
            int terminalAttempts,
            Duration terminalRetryDelay,
            ExecutorService executor,
            ScheduledExecutorService scheduler,
            HttpClient ignoredSharedClient) {
        QueryJobStore leaseStore = mock(QueryJobStore.class);
        when(leaseStore.claimExecutionLease(any(), any(), any())).thenReturn(true);
        when(leaseStore.renewExecutionLease(any(), any(), any())).thenReturn(true);
        ExecutorService controlExecutor = boundedExecutor(8, 64);
        ExecutorService eventExecutor = boundedExecutor(4, 32);
        ScheduledExecutorService leaseScheduler = Executors.newSingleThreadScheduledExecutor();
        ScheduledExecutorService retryScheduler = Executors.newSingleThreadScheduledExecutor();
        executors.add(controlExecutor);
        executors.add(eventExecutor);
        executors.add(leaseScheduler);
        executors.add(retryScheduler);
        HttpClient client = HttpClient.newBuilder()
                .connectTimeout(requestTimeout)
                .executor(controlExecutor)
                .build();
        return new PekkoQueryExecutionBackend(
                client,
                baseUri,
                SERVICE_TOKEN,
                requestTimeout,
                new PekkoQueryProtocol(100, requestTimeout),
                publisher,
                events,
                leaseStore,
                "test-process-generation",
                Duration.ofSeconds(30),
                Duration.ofSeconds(5),
                executor,
                controlExecutor,
                eventExecutor,
                scheduler,
                retryScheduler,
                leaseScheduler,
                terminalAttempts,
                terminalRetryDelay,
                false);
    }

    private PekkoQueryExecutionBackend backend(
            Duration requestTimeout,
            QueryExecutionEventService events,
            PekkoResultPublisher publisher,
            int terminalAttempts,
            Duration terminalRetryDelay,
            QueryJobStore leaseStore,
            String processOwner,
            Duration leaseDuration,
            Duration renewInterval) {
        ExecutorService executor = boundedExecutor(8, 64);
        ExecutorService controlExecutor = boundedExecutor(8, 64);
        ExecutorService eventExecutor = boundedExecutor(4, 32);
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        ScheduledExecutorService retryScheduler = Executors.newSingleThreadScheduledExecutor();
        ScheduledExecutorService leaseScheduler = Executors.newSingleThreadScheduledExecutor();
        executors.add(executor);
        executors.add(controlExecutor);
        executors.add(eventExecutor);
        executors.add(scheduler);
        executors.add(retryScheduler);
        executors.add(leaseScheduler);
        HttpClient client = HttpClient.newBuilder()
                .connectTimeout(requestTimeout).executor(controlExecutor).build();
        return new PekkoQueryExecutionBackend(
                client, URI.create(server.baseUrl()), SERVICE_TOKEN, requestTimeout,
                new PekkoQueryProtocol(100, requestTimeout), publisher, events,
                leaseStore, processOwner, leaseDuration, renewInterval,
                executor, controlExecutor, eventExecutor,
                scheduler, retryScheduler, leaseScheduler,
                terminalAttempts, terminalRetryDelay, false);
    }

    private void stubDelete(QueryJob job) {
        server.stubFor(delete(urlEqualTo(identityPath(job))).willReturn(aResponse().withStatus(200)));
    }

    private String prefix(QueryJob job) {
        return resultPaths.resultPath(job.tenantId(), job.queryId(), job.attempt());
    }

    private static String identityPath(QueryJob job) {
        return "/internal/v1/queries/" + job.queryId() + "/attempts/" + (job.attempt() + 1);
    }

    private int requestCount(String method, String path) {
        return server.getAllServeEvents().stream()
                .filter(event -> event.getRequest().getMethod().getName().equals(method))
                .filter(event -> event.getRequest().getUrl().equals(path))
                .toList()
                .size();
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
        if (!Files.exists(directory)) {
            return false;
        }
        try (var children = Files.list(directory)) {
            return children.anyMatch(path -> path.getFileName().toString().endsWith(".part"));
        } catch (Exception failure) {
            return false;
        }
    }

    private static void assertNoParts(Path directory) throws Exception {
        if (!Files.exists(directory)) {
            return;
        }
        try (var children = Files.list(directory)) {
            assertThat(children.filter(path -> path.getFileName().toString().endsWith(".part"))).isEmpty();
        }
    }

    private static void deleteParts(Path directory) throws Exception {
        if (!Files.exists(directory)) {
            return;
        }
        try (var children = Files.list(directory)) {
            for (Path part : children
                    .filter(path -> path.getFileName().toString().endsWith(".part"))
                    .toList()) {
                Files.deleteIfExists(part);
            }
        }
    }

    private static boolean isTerminal(QueryStatus status) {
        return status == QueryStatus.FINISHED
                || status == QueryStatus.FAILED
                || status == QueryStatus.TIMEOUT
                || status == QueryStatus.CANCELLED;
    }

    private static QueryExecutionEventService successfulEvents() {
        return mock(QueryExecutionEventService.class, invocation -> {
            if (!invocation.getMethod().getName().equals("applyOwned")) {
                return org.mockito.Answers.RETURNS_DEFAULTS.answer(invocation);
            }
            QueryCallback callback = invocation.getArgument(0);
            if (callback == null) {
                return null;
            }
            return ownedApplied(callback);
        });
    }

    private static OwnedQueryExecutionEventResult ownedApplied(QueryCallback callback) {
        return OwnedQueryExecutionEventResult.owned(applied(callback));
    }

    private static QueryJobTransitionResult applied(QueryCallback callback) {
        QueryJob authoritative = job(callback.queryId()).withStatus(callback.status(), Instant.now());
        return new QueryJobTransitionResult(authoritative, true);
    }

    private static UUID deterministicEvent(QueryJob job, String terminal) {
        return UUID.nameUUIDFromBytes(
                (job.queryId() + ":" + job.attempt() + ":PEKKO_" + terminal)
                        .getBytes(StandardCharsets.UTF_8));
    }

    private static QueryJob job(UUID queryId) {
        Instant now = Instant.parse("2026-08-30T00:00:00Z");
        return new QueryJob(
                queryId,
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

    private static final class MutableClock extends Clock {
        private volatile Instant instant;

        private MutableClock(Instant instant) {
            this.instant = instant;
        }

        private void advance(Duration duration) {
            instant = instant.plus(duration);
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
            return instant;
        }
    }
}
