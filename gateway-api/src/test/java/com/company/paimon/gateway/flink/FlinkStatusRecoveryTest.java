package com.company.paimon.gateway.flink;

import com.company.paimon.gateway.job.InMemoryQueryJobTransitionStore;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryJobStateMachine;
import com.company.paimon.gateway.job.QueryJobTransitionService;
import com.company.paimon.gateway.job.QueryStatus;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
        FlinkStatusRecovery recovery = new FlinkStatusRecovery(store, gateway, reconciler, 5, 1_000);

        assertThat(recovery.recover()).isEqualTo(2);
        assertThat(store.find(finished.queryId(), 0).status()).isEqualTo(QueryStatus.FINISHED);
        assertThat(store.find(failed.queryId(), 0).status()).isEqualTo(QueryStatus.FAILED);
        assertThat(store.find(readFailure.queryId(), 0).status()).isEqualTo(QueryStatus.RUNNING);
        assertThat(store.find(missing.queryId(), 0).status()).isEqualTo(QueryStatus.SUBMITTED);
        assertThat(store.find(wrongAttempt.queryId(), 0).status()).isEqualTo(QueryStatus.RUNNING);

        FlinkStatusRecovery restarted = new FlinkStatusRecovery(store, gateway, reconciler, 5, 1_000);
        assertThat(restarted.recover()).isZero();
    }

    @Test
    void validatesRecoveryBounds() {
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore();
        RecordingGateway gateway = new RecordingGateway();
        FlinkStatusReconciler reconciler = new FlinkStatusReconciler(new QueryJobTransitionService(
                store, new QueryJobStateMachine(), CLOCK));

        assertThatThrownBy(() -> new FlinkStatusRecovery(store, gateway, reconciler, 0, 1_000))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("batchSize");
        assertThatThrownBy(() -> new FlinkStatusRecovery(store, gateway, reconciler, 501, 1_000))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("batchSize");
        assertThatThrownBy(() -> new FlinkStatusRecovery(store, gateway, reconciler, 100, 999))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("interval");
    }

    private static QueryJob job(QueryStatus status, String intent) {
        Instant createdAt = Instant.parse("2026-08-20T04:55:00Z");
        return new QueryJob(UUID.randomUUID(), 0, status, intent, "requester", "tenant", "{}",
                "sales", "reporting", "SELECT id FROM orders", null, createdAt, createdAt);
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
}
