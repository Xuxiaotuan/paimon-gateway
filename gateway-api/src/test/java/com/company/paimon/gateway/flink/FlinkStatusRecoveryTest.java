package com.company.paimon.gateway.flink;

import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.job.InMemoryQueryJobTransitionStore;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryJobStore;
import com.company.paimon.gateway.job.QueryJobStateMachine;
import com.company.paimon.gateway.job.QueryJobTransitionService;
import com.company.paimon.gateway.job.QueryStatus;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class FlinkStatusRecoveryTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-08-20T05:00:00Z"), ZoneOffset.UTC);

    @Test
    void recoversTerminalResourcesAfterRestartAndIsolatesReadFailuresAndMissingResources() {
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore();
        QueryJob finished = job(QueryStatus.SUBMITTED, "PREVIEW");
        QueryJob readFailure = job(QueryStatus.RUNNING, "EXPORT");
        QueryJob failed = job(QueryStatus.RUNNING, "EXPORT");
        QueryJob missing = job(QueryStatus.SUBMITTED, "PREVIEW");
        QueryJob wrongAttempt = job(QueryStatus.RUNNING, "PREVIEW");
        for (QueryJob job : java.util.List.of(finished, readFailure, failed, missing, wrongAttempt)) {
            store.save(job);
        }
        RecordingGateway gateway = new RecordingGateway();
        gateway.resources.put(identity(finished), resource(finished, "FINISHED"));
        gateway.failures.put(identity(readFailure), new IllegalStateException("temporary Kubernetes failure"));
        gateway.resources.put(identity(failed), resource(failed, "FAILED"));
        gateway.resources.put(identity(wrongAttempt), resource(
                new QueryJob(wrongAttempt.queryId(), 1, wrongAttempt.status(), wrongAttempt.intent(),
                        wrongAttempt.requesterId(), wrongAttempt.tenantId(), wrongAttempt.policySnapshot(),
                        wrongAttempt.catalog(), wrongAttempt.schema(), wrongAttempt.sql(), wrongAttempt.crName(),
                        wrongAttempt.createdAt(), wrongAttempt.updatedAt()),
                "FINISHED"));
        FlinkStatusReconciler reconciler = new FlinkStatusReconciler(new QueryJobTransitionService(
                store, new QueryJobStateMachine(), CLOCK));
        FlinkStatusRecovery recovery = new FlinkStatusRecovery(store, gateway, reconciler, 5, 1_000, CLOCK);

        assertThat(recovery.recover()).isEqualTo(2);
        assertThat(store.find(finished.queryId(), 0).status()).isEqualTo(QueryStatus.FINISHED);
        assertThat(store.find(failed.queryId(), 0).status()).isEqualTo(QueryStatus.FAILED);
        assertThat(store.find(readFailure.queryId(), 0).status()).isEqualTo(QueryStatus.RUNNING);
        assertThat(store.find(missing.queryId(), 0).status()).isEqualTo(QueryStatus.SUBMITTED);
        assertThat(store.find(wrongAttempt.queryId(), 0).status()).isEqualTo(QueryStatus.RUNNING);

        FlinkStatusRecovery restarted = new FlinkStatusRecovery(store, gateway, reconciler, 5, 1_000, CLOCK);
        assertThat(restarted.recover()).isZero();
    }

    @Test
    void missingOldestResourceIsDeferredSoNextBatchReachesTerminalJob() {
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore();
        QueryJob missing = job(QueryStatus.SUBMITTED, "PREVIEW", Instant.parse("2026-08-20T04:54:00Z"));
        QueryJob terminal = job(QueryStatus.RUNNING, "PREVIEW", Instant.parse("2026-08-20T04:55:00Z"));
        store.save(missing);
        store.save(terminal);
        RecordingGateway gateway = new RecordingGateway();
        gateway.resources.put(identity(terminal), resource(terminal, "FINISHED"));
        FlinkStatusRecovery recovery = new FlinkStatusRecovery(
                store, gateway, reconciler(store, CLOCK), 1, 1_000, CLOCK);

        assertThat(recovery.recover()).isZero();
        assertThat(recovery.recover()).isOne();

        assertThat(store.find(missing.queryId(), 0).status()).isEqualTo(QueryStatus.SUBMITTED);
        assertThat(store.find(terminal.queryId(), 0).status()).isEqualTo(QueryStatus.FINISHED);
    }

    @Test
    void startupAndScheduledRecoveryAreSingleFlightAndReleaseAfterItemFailure() throws Exception {
        MutableClock clock = new MutableClock(Instant.parse("2026-08-20T05:00:00Z"));
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore();
        QueryJob job = job(QueryStatus.RUNNING, "PREVIEW");
        store.save(job);
        BlockingGateway gateway = new BlockingGateway();
        FlinkStatusRecovery recovery = new FlinkStatusRecovery(
                store, gateway, reconciler(store, clock), 1, 1_000, clock);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> startup = executor.submit(recovery::recoverAtStartup);
            assertThat(gateway.entered.await(5, TimeUnit.SECONDS)).isTrue();

            recovery.recoverScheduled();
            assertThat(gateway.calls).hasValue(1);
            gateway.release.countDown();
            startup.get(5, TimeUnit.SECONDS);

            clock.advance(Duration.ofSeconds(1));
            assertThat(recovery.recover()).isZero();
            assertThat(gateway.calls).hasValue(2);
        } finally {
            gateway.release.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void validatesRecoveryBounds() {
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore();
        RecordingGateway gateway = new RecordingGateway();
        FlinkStatusReconciler reconciler = new FlinkStatusReconciler(new QueryJobTransitionService(
                store, new QueryJobStateMachine(), CLOCK));

        assertThatThrownBy(() -> new FlinkStatusRecovery(store, gateway, reconciler, 0, 1_000, CLOCK))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("batchSize");
        assertThatThrownBy(() -> new FlinkStatusRecovery(store, gateway, reconciler, 501, 1_000, CLOCK))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("batchSize");
        assertThatThrownBy(() -> new FlinkStatusRecovery(store, gateway, reconciler, 100, 999, CLOCK))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("interval");
    }

    @Test
    void claimsOnlyFlinkBackendReconciliation() {
        QueryJobStore store = mock(QueryJobStore.class);
        when(store.claimReconciliation(eq(ExecutionBackend.FLINK), any(), any(), eq(5))).thenReturn(List.of());
        FlinkStatusRecovery recovery = new FlinkStatusRecovery(
                store,
                mock(FlinkJobGateway.class),
                new FlinkStatusReconciler(new QueryJobTransitionService(store, new QueryJobStateMachine(), CLOCK)),
                5,
                1_000,
                CLOCK);

        recovery.recover();

        verify(store).claimReconciliation(eq(ExecutionBackend.FLINK), any(), any(), eq(5));
    }

    private static QueryJob job(QueryStatus status, String intent) {
        return job(status, intent, Instant.parse("2026-08-20T04:55:00Z"));
    }

    private static QueryJob job(QueryStatus status, String intent, Instant createdAt) {
        return new QueryJob(UUID.randomUUID(), 0, status, intent, "requester", "tenant", "{}",
                "sales", "reporting", "SELECT id FROM orders", null, createdAt, createdAt);
    }

    private static FlinkStatusReconciler reconciler(InMemoryQueryJobTransitionStore store, Clock clock) {
        return new FlinkStatusReconciler(new QueryJobTransitionService(
                store, new QueryJobStateMachine(), clock));
    }

    private static GenericKubernetesResource resource(QueryJob job, String state) {
        GenericKubernetesResource resource = new GenericKubernetesResource();
        resource.setApiVersion("flink.apache.org/v1beta1");
        resource.setKind("EXPORT".equals(job.intent()) ? "FlinkDeployment" : "FlinkSessionJob");
        resource.setMetadata(new ObjectMetaBuilder()
                .withName("query-" + job.queryId() + "-" + job.attempt())
                .withUid("uid-" + job.queryId() + "-" + job.attempt())
                .withLabels(Map.of(
                        "gateway/query-id", job.queryId().toString(),
                        "gateway/attempt", String.valueOf(job.attempt())))
                .build());
        resource.setAdditionalProperty("status", Map.of("jobStatus", Map.of("state", state)));
        return resource;
    }

    private static String identity(QueryJob job) {
        return job.queryId() + "/" + job.attempt();
    }

    private static final class RecordingGateway implements FlinkJobGateway {
        private final Map<String, GenericKubernetesResource> resources = new HashMap<>();
        private final Map<String, RuntimeException> failures = new HashMap<>();

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
        }

        @Override
        public void cancel(QueryJob job) {
        }

        @Override
        public Optional<GenericKubernetesResource> resource(QueryJob job) {
            RuntimeException failure = failures.get(identity(job));
            if (failure != null) {
                throw failure;
            }
            return Optional.ofNullable(resources.get(identity(job)));
        }
    }

    private static final class BlockingGateway implements FlinkJobGateway {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final AtomicInteger calls = new AtomicInteger();

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
        }

        @Override
        public void cancel(QueryJob job) {
        }

        @Override
        public Optional<GenericKubernetesResource> resource(QueryJob job) {
            calls.incrementAndGet();
            entered.countDown();
            try {
                if (!release.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting to release recovery read");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Recovery read interrupted", interrupted);
            }
            throw new IllegalStateException("simulated Kubernetes read failure");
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
