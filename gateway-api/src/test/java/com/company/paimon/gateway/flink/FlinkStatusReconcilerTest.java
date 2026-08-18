package com.company.paimon.gateway.flink;

import com.company.paimon.gateway.job.InMemoryQueryJobTransitionStore;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryJobStateMachine;
import com.company.paimon.gateway.job.QueryJobTransitionService;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.net.URI;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static com.company.paimon.gateway.job.QueryStatus.FINISHED;
import static com.company.paimon.gateway.job.QueryStatus.RUNNING;
import static com.company.paimon.gateway.job.QueryStatus.TIMEOUT;
import static org.assertj.core.api.Assertions.assertThat;

class FlinkStatusReconcilerTest {

    private final InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore();
    private final FlinkStatusReconciler reconciler = new FlinkStatusReconciler(new QueryJobTransitionService(
            store,
            new QueryJobStateMachine(),
            Clock.fixed(Instant.parse("2026-08-18T08:00:00Z"), ZoneOffset.UTC)));

    @Test
    void mapsFlinkFinishedToFinishedOnce() {
        QueryJob job = job(0);
        store.save(job);
        GenericKubernetesResource sessionJob = sessionJob(job, "FINISHED", null);

        assertThat(reconciler.reconcile(job, sessionJob).orElseThrow().job().status()).isEqualTo(FINISHED);
        assertThat(reconciler.reconcile(job, sessionJob)).isEmpty();
        assertThat(store.find(job.queryId(), job.attempt()).status()).isEqualTo(FINISHED);
    }

    @Test
    void mapsExceededDeadlineToTimeout() {
        QueryJob job = job(0);
        store.save(job);

        assertThat(reconciler.reconcile(job, sessionJob(job, "FAILED", "ExceededDeadline: execution timeout"))
                .orElseThrow().job().status()).isEqualTo(TIMEOUT);
    }

    @Test
    void ignoresStatusFromAnotherAttempt() {
        QueryJob job = job(1);
        store.save(job);
        QueryJob staleAttempt = job(job.queryId(), 0);

        assertThat(reconciler.reconcile(job, sessionJob(staleAttempt, "FINISHED", null))).isEmpty();
        assertThat(store.find(job.queryId(), job.attempt()).status()).isEqualTo(RUNNING);
    }

    @Test
    void createsSessionJobWithGatewayOwnershipLabels() {
        QueryJob job = job(0);

        GenericKubernetesResource sessionJob = Fabric8FlinkJobGateway.sessionJob(
                job, URI.create("http://gateway.internal/"), "descriptor-token");

        assertThat(sessionJob.getMetadata().getLabels()).containsEntry("app.kubernetes.io/managed-by", "paimon-gateway")
                .containsEntry("gateway/query-id", job.queryId().toString())
                .containsEntry("gateway/attempt", "0");
        List<?> arguments = sessionJob.get("spec", "job", "args");
        assertThat(arguments).isEqualTo(List.of(
                        "--descriptor-url=http://gateway.internal/internal/query-jobs/" + job.queryId()
                                + "/attempts/0/runtime-descriptor",
                        "--job-token=descriptor-token",
                        "--callback-url=http://gateway.internal/internal/query-events",
                        "--query-id=" + job.queryId(),
                        "--attempt=0"));
    }

    private QueryJob job(int attempt) {
        return job(UUID.randomUUID(), attempt);
    }

    private QueryJob job(UUID queryId, int attempt) {
        Instant createdAt = Instant.parse("2026-08-18T07:55:00Z");
        return new QueryJob(queryId, attempt, RUNNING, "PREVIEW", "requester", "tenant", "{}",
                "sales", "reporting", "SELECT order_id FROM orders LIMIT 10", null, createdAt, createdAt);
    }

    private GenericKubernetesResource sessionJob(QueryJob job, String state, String error) {
        GenericKubernetesResource resource = new GenericKubernetesResource();
        resource.setApiVersion("flink.apache.org/v1beta1");
        resource.setKind("FlinkSessionJob");
        resource.setMetadata(new ObjectMetaBuilder()
                .withName("query-" + job.queryId() + "-" + job.attempt())
                .withUid("session-job-" + job.queryId() + "-" + job.attempt())
                .withLabels(Map.of("gateway/query-id", job.queryId().toString(), "gateway/attempt", String.valueOf(job.attempt())))
                .build());
        resource.setAdditionalProperty("status", Map.of("jobStatus", error == null
                ? Map.of("state", state)
                : Map.of("state", state, "error", error)));
        return resource;
    }
}
