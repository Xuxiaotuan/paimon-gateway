package com.company.paimon.gateway.flink;

import com.company.paimon.gateway.job.QueryJob;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.base.ResourceDefinitionContext;

import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class Fabric8FlinkJobGateway implements FlinkJobGateway {

    private static final ResourceDefinitionContext FLINK_SESSION_JOB = new ResourceDefinitionContext.Builder()
            .withGroup("flink.apache.org")
            .withVersion("v1beta1")
            .withKind("FlinkSessionJob")
            .withPlural("flinksessionjobs")
            .withNamespaced(true)
            .build();
    private static final ResourceDefinitionContext FLINK_APPLICATION_JOB = new ResourceDefinitionContext.Builder()
            .withGroup("flink.apache.org")
            .withVersion("v1beta1")
            .withKind("FlinkDeployment")
            .withPlural("flinkdeployments")
            .withNamespaced(true)
            .build();
    private static final String MANAGED_BY_LABEL = "app.kubernetes.io/managed-by";
    private static final String QUERY_ID_LABEL = "gateway/query-id";
    private static final String ATTEMPT_LABEL = "gateway/attempt";

    private final KubernetesClient client;
    private final String namespace;
    private final URI gatewayBaseUri;
    private final URI resultBaseUri;
    private final String resultClaimName;

    public Fabric8FlinkJobGateway(
            KubernetesClient client, String namespace, URI gatewayBaseUri, URI resultBaseUri, String resultClaimName) {
        this.client = Objects.requireNonNull(client, "client");
        this.namespace = requireText(namespace, "namespace");
        this.gatewayBaseUri = Objects.requireNonNull(gatewayBaseUri, "gatewayBaseUri");
        this.resultBaseUri = Objects.requireNonNull(resultBaseUri, "resultBaseUri");
        if (!"file".equals(resultBaseUri.getScheme())) {
            throw new IllegalArgumentException("The shared result base URI must use the file scheme");
        }
        this.resultClaimName = requireText(resultClaimName, "resultClaimName");
    }

    @Override
    public void submit(QueryJob job, String resultPath, String jobToken) {
        Objects.requireNonNull(job, "job");
        requireText(resultPath, "resultPath");
        requireText(jobToken, "jobToken");
        boolean export = "EXPORT".equals(job.intent());
        client.genericKubernetesResources(export ? FLINK_APPLICATION_JOB : FLINK_SESSION_JOB)
                .inNamespace(namespace)
                .resource(export
                        ? applicationJob(job, gatewayBaseUri, jobToken, resultBaseUri, resultClaimName)
                        : sessionJob(job, gatewayBaseUri, jobToken))
                .createOrReplace();
    }

    @Override
    public void cancel(QueryJob job) {
        Objects.requireNonNull(job, "job");
        client.genericKubernetesResources("EXPORT".equals(job.intent()) ? FLINK_APPLICATION_JOB : FLINK_SESSION_JOB)
                .inNamespace(namespace)
                .withName(crName(job))
                .delete();
    }

    static GenericKubernetesResource sessionJob(QueryJob job, URI gatewayBaseUri, String jobToken) {
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(gatewayBaseUri, "gatewayBaseUri");
        requireText(jobToken, "jobToken");
        GenericKubernetesResource resource = new GenericKubernetesResource();
        resource.setApiVersion("flink.apache.org/v1beta1");
        resource.setKind("FlinkSessionJob");
        resource.setMetadata(new ObjectMetaBuilder()
                .withName(crName(job))
                .withLabels(Map.of(
                        MANAGED_BY_LABEL, "paimon-gateway",
                        QUERY_ID_LABEL, job.queryId().toString(),
                        ATTEMPT_LABEL, String.valueOf(job.attempt())))
                .build());
        resource.setAdditionalProperty("spec", Map.of(
                "deploymentName", "paimon-query-session",
                "job", Map.of(
                        "jarURI", "local:///opt/flink/lib/paimon-query-runner.jar",
                        "entryClass", "com.company.paimon.runner.QueryRunner",
                        "args", List.of(
                                "--descriptor-url=" + descriptorUri(job, gatewayBaseUri),
                                "--job-token=" + jobToken,
                                "--callback-url=" + callbackUri(gatewayBaseUri),
                                "--query-id=" + job.queryId(),
                                "--attempt=" + job.attempt()),
                        "upgradeMode", "stateless")));
        return resource;
    }

    static GenericKubernetesResource applicationJob(
            QueryJob job, URI gatewayBaseUri, String jobToken, URI resultBaseUri, String resultClaimName) {
        Objects.requireNonNull(job, "job");
        if (!"EXPORT".equals(job.intent())) {
            throw new IllegalArgumentException("Application jobs are reserved for EXPORT");
        }
        Objects.requireNonNull(gatewayBaseUri, "gatewayBaseUri");
        requireText(jobToken, "jobToken");
        if (!"file".equals(Objects.requireNonNull(resultBaseUri, "resultBaseUri").getScheme())) {
            throw new IllegalArgumentException("The shared result base URI must use the file scheme");
        }
        requireText(resultClaimName, "resultClaimName");
        String mountPath = Path.of(resultBaseUri).toString();
        GenericKubernetesResource resource = new GenericKubernetesResource();
        resource.setApiVersion("flink.apache.org/v1beta1");
        resource.setKind("FlinkDeployment");
        resource.setMetadata(new ObjectMetaBuilder()
                .withName(crName(job))
                .withLabels(Map.of(
                        MANAGED_BY_LABEL, "paimon-gateway",
                        QUERY_ID_LABEL, job.queryId().toString(),
                        ATTEMPT_LABEL, String.valueOf(job.attempt())))
                .build());
        resource.setAdditionalProperty("spec", Map.of(
                "image", "your-registry/flink-paimon-query:1.0.0",
                "flinkVersion", "v1_19",
                "podTemplate", Map.of("spec", Map.of(
                        "containers", List.of(Map.of(
                                "name", "flink-main-container",
                                "volumeMounts", List.of(Map.of("name", "query-results", "mountPath", mountPath)))),
                        "volumes", List.of(Map.of(
                                "name", "query-results",
                                "persistentVolumeClaim", Map.of("claimName", resultClaimName))))),
                "job", Map.of(
                        "jarURI", "local:///opt/flink/lib/paimon-query-runner.jar",
                        "entryClass", "com.company.paimon.runner.QueryRunner",
                        "args", List.of(
                                "--descriptor-url=" + descriptorUri(job, gatewayBaseUri),
                                "--job-token=" + jobToken,
                                "--callback-url=" + callbackUri(gatewayBaseUri),
                                "--query-id=" + job.queryId(),
                                "--attempt=" + job.attempt()),
                        "upgradeMode", "stateless")));
        return resource;
    }


    private static URI descriptorUri(QueryJob job, URI gatewayBaseUri) {
        return gatewayBaseUri.resolve("/internal/query-jobs/" + job.queryId()
                + "/attempts/" + job.attempt() + "/runtime-descriptor");
    }

    private static URI callbackUri(URI gatewayBaseUri) {
        return gatewayBaseUri.resolve("/internal/query-events");
    }

    private static String crName(QueryJob job) {
        return job.crName() == null || job.crName().isBlank()
                ? "query-" + job.queryId() + "-" + job.attempt()
                : job.crName();
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }
}
