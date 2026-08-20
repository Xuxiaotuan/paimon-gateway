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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExportApplicationJobTest {

    @Test
    void exportUsesDedicatedApplicationJob() {
        QueryJob export = new QueryJob(UUID.randomUUID(), 0, QueryStatus.SUBMITTED, "EXPORT", "owner-a", "tenant-a",
                "{\"access-key\":\"credential-sentinel\"}", "sales", "reporting",
                "SELECT credential_sql_sentinel FROM orders", null, Instant.EPOCH, Instant.EPOCH);

        GenericKubernetesResource resource = Fabric8FlinkJobGateway.applicationJob(
                export, URI.create("http://gateway.example"), "job-token",
                URI.create("file:///results/"), "paimon-query-results",
                "registry.example/paimon-runner:2.0.0",
                URI.create("local:///opt/flink/usrlib/configured-runner.jar"),
                "flink-runtime");

        assertThat(resource.getKind()).isEqualTo("FlinkDeployment");
        assertThat(resource.getMetadata().getLabels()).containsEntry("gateway/query-id", export.queryId().toString());
        Map<?, ?> spec = (Map<?, ?>) resource.getAdditionalProperties().get("spec");
        assertThat(spec.get("image")).isEqualTo("registry.example/paimon-runner:2.0.0");
        assertThat(spec.get("serviceAccount")).isEqualTo("flink-runtime");
        assertThat(spec.get("flinkVersion")).isEqualTo("v1_19");
        Map<?, ?> job = (Map<?, ?>) spec.get("job");
        assertThat(job.get("jarURI")).isEqualTo("local:///opt/flink/usrlib/configured-runner.jar");
        assertThat(job.get("entryClass")).isEqualTo("com.company.paimon.runner.QueryRunner");
        Map<?, ?> podTemplate = (Map<?, ?>) spec.get("podTemplate");
        Map<?, ?> podMetadata = (Map<?, ?>) podTemplate.get("metadata");
        assertThat(podMetadata).isNotNull();
        Map<?, ?> podLabels = (Map<?, ?>) podMetadata.get("labels");
        assertThat(podLabels).isNotNull();
        assertThat(podLabels.get("paimon.company.com/runtime")).isEqualTo("flink");
        assertThat(podTemplate).extracting("spec").asString()
                .contains("paimon-query-results", "/results", "runAsNonRoot", "RuntimeDefault",
                        "allowPrivilegeEscalation", "ALL");
        assertThat(spec).extracting("jobManager", "taskManager").asString()
                .contains("cpu", "memory");
        assertThat(resource.toString())
                .doesNotContain("credential_sql_sentinel", "credential-sentinel", "access-key");
    }

    @Test
    void rejectsInvalidDeployableConfiguration() {
        assertThatThrownBy(() -> new Fabric8FlinkJobGateway(
                org.mockito.Mockito.mock(io.fabric8.kubernetes.client.KubernetesClient.class),
                "paimon-gateway",
                URI.create("http://gateway.example"),
                URI.create("file:///results/"),
                "paimon-query-results",
                "runner image with spaces",
                URI.create("local:///opt/flink/usrlib/runner.jar"),
                "paimon-query-session",
                "flink"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("runnerImage");
        assertThatThrownBy(() -> new Fabric8FlinkJobGateway(
                org.mockito.Mockito.mock(io.fabric8.kubernetes.client.KubernetesClient.class),
                "paimon-gateway",
                URI.create("http://gateway.example"),
                URI.create("file:///results/"),
                "paimon-query-results",
                "registry.example/runner:1.0",
                URI.create("file:///opt/flink/usrlib/runner.jar"),
                "paimon-query-session",
                "flink"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("runnerJarUri");
        assertThatThrownBy(() -> new Fabric8FlinkJobGateway(
                org.mockito.Mockito.mock(io.fabric8.kubernetes.client.KubernetesClient.class),
                "paimon-gateway",
                URI.create("http://gateway.example"),
                URI.create("file:///results/"),
                "paimon-query-results",
                "registry.example/runner:1.0",
                URI.create("local:///opt/flink/usrlib/runner.jar"),
                "Invalid_Session",
                "flink"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sessionDeploymentName");
        assertThatThrownBy(() -> new Fabric8FlinkJobGateway(
                org.mockito.Mockito.mock(io.fabric8.kubernetes.client.KubernetesClient.class),
                "paimon-gateway",
                URI.create("http://gateway.example"),
                URI.create("file:///results/"),
                "paimon-query-results",
                "registry.example/runner:1.0",
                URI.create("local:///opt/flink/usrlib/runner.jar"),
                "paimon-query-session",
                "Invalid_Service_Account"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("serviceAccount");
    }
}
