package com.company.paimon.gateway.flink;

import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryStatus;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ExportApplicationJobTest {

    @Test
    void exportUsesDedicatedApplicationJob() {
        QueryJob export = new QueryJob(UUID.randomUUID(), 0, QueryStatus.SUBMITTED, "EXPORT", "owner-a", "tenant-a",
                "{}", "sales", "reporting", "SELECT id FROM orders", null, Instant.EPOCH, Instant.EPOCH);

        GenericKubernetesResource resource = Fabric8FlinkJobGateway.applicationJob(
                export, URI.create("http://gateway.example"), "job-token",
                URI.create("file:///results/"), "paimon-query-results");

        assertThat(resource.getKind()).isEqualTo("FlinkDeployment");
        assertThat(resource.getMetadata().getLabels()).containsEntry("gateway/query-id", export.queryId().toString());
        Map<?, ?> spec = (Map<?, ?>) resource.getAdditionalProperties().get("spec");
        Map<?, ?> job = (Map<?, ?>) spec.get("job");
        assertThat(job.get("entryClass")).isEqualTo("com.company.paimon.runner.QueryRunner");
        Map<?, ?> podTemplate = (Map<?, ?>) spec.get("podTemplate");
        assertThat(podTemplate).extracting("spec").asString().contains("paimon-query-results", "/results");
    }
}
