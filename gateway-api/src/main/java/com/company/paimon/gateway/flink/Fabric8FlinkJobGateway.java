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
import java.util.Optional;
import java.util.regex.Pattern;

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
    private static final String RUNTIME_LABEL = "paimon.company.com/runtime";
    private static final String QUERY_ID_LABEL = "gateway/query-id";
    private static final String ATTEMPT_LABEL = "gateway/attempt";
    private static final Pattern IMAGE_REFERENCE = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._/:@-]{0,511}");
    private static final Pattern DNS_LABEL = Pattern.compile("[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?");

    private final KubernetesClient client;
    private final String namespace;
    private final URI gatewayBaseUri;
    private final URI resultBaseUri;
    private final String resultClaimName;
    private final String runnerImage;
    private final URI runnerJarUri;
    private final String sessionDeploymentName;
    private final String serviceAccount;

    public Fabric8FlinkJobGateway(
            KubernetesClient client,
            String namespace,
            URI gatewayBaseUri,
            URI resultBaseUri,
            String resultClaimName,
            String runnerImage,
            URI runnerJarUri,
            String sessionDeploymentName,
            String serviceAccount) {
        this.client = Objects.requireNonNull(client, "client");
        this.namespace = requireText(namespace, "namespace");
        this.gatewayBaseUri = Objects.requireNonNull(gatewayBaseUri, "gatewayBaseUri");
        this.resultBaseUri = Objects.requireNonNull(resultBaseUri, "resultBaseUri");
        if (!"file".equals(resultBaseUri.getScheme())) {
            throw new IllegalArgumentException("The shared result base URI must use the file scheme");
        }
        this.resultClaimName = requireText(resultClaimName, "resultClaimName");
        this.runnerImage = requireImage(runnerImage);
        this.runnerJarUri = requireRunnerJarUri(runnerJarUri);
        this.sessionDeploymentName = requireDnsLabel(sessionDeploymentName, "sessionDeploymentName");
        this.serviceAccount = requireDnsLabel(serviceAccount, "serviceAccount");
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
                        ? applicationJob(job, gatewayBaseUri, jobToken, resultBaseUri, resultClaimName,
                                runnerImage, runnerJarUri, serviceAccount)
                        : sessionJob(job, gatewayBaseUri, jobToken, sessionDeploymentName, runnerJarUri))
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

    @Override
    public Optional<GenericKubernetesResource> resource(QueryJob job) {
        Objects.requireNonNull(job, "job");
        GenericKubernetesResource resource = client.genericKubernetesResources(
                        "EXPORT".equals(job.intent()) ? FLINK_APPLICATION_JOB : FLINK_SESSION_JOB)
                .inNamespace(namespace)
                .withName(crName(job))
                .get();
        return Optional.ofNullable(resource);
    }

    static GenericKubernetesResource sessionJob(
            QueryJob job,
            URI gatewayBaseUri,
            String jobToken,
            String sessionDeploymentName,
            URI runnerJarUri) {
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(gatewayBaseUri, "gatewayBaseUri");
        requireText(jobToken, "jobToken");
        requireDnsLabel(sessionDeploymentName, "sessionDeploymentName");
        requireRunnerJarUri(runnerJarUri);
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
                "deploymentName", sessionDeploymentName,
                "job", Map.of(
                        "jarURI", runnerJarUri.toString(),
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
            QueryJob job,
            URI gatewayBaseUri,
            String jobToken,
            URI resultBaseUri,
            String resultClaimName,
            String runnerImage,
            URI runnerJarUri,
            String serviceAccount) {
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
        requireImage(runnerImage);
        requireRunnerJarUri(runnerJarUri);
        requireDnsLabel(serviceAccount, "serviceAccount");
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
                "image", runnerImage,
                "flinkVersion", "v1_19",
                "serviceAccount", serviceAccount,
                "jobManager", Map.of("resource", Map.of("cpu", 1, "memory", "1024m")),
                "taskManager", Map.of("resource", Map.of("cpu", 1, "memory", "2048m")),
                "podTemplate", Map.of(
                        "metadata", Map.of("labels", Map.of(RUNTIME_LABEL, "flink")),
                        "spec", Map.of(
                                "securityContext", Map.of(
                                        "runAsNonRoot", true,
                                        "seccompProfile", Map.of("type", "RuntimeDefault")),
                                "containers", List.of(Map.of(
                                        "name", "flink-main-container",
                                        "securityContext", Map.of(
                                                "allowPrivilegeEscalation", false,
                                                "capabilities", Map.of("drop", List.of("ALL"))),
                                        "volumeMounts", List.of(
                                                Map.of("name", "query-results", "mountPath", mountPath)))),
                                "volumes", List.of(Map.of(
                                        "name", "query-results",
                                        "persistentVolumeClaim", Map.of("claimName", resultClaimName))))),
                "job", Map.of(
                        "jarURI", runnerJarUri.toString(),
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

    private static String requireImage(String value) {
        String image = requireText(value, "runnerImage");
        if (!IMAGE_REFERENCE.matcher(image).matches()) {
            throw new IllegalArgumentException("runnerImage is not a valid image reference");
        }
        return image;
    }

    private static URI requireRunnerJarUri(URI value) {
        URI uri = Objects.requireNonNull(value, "runnerJarUri");
        if (!uri.isAbsolute()
                || !"local".equals(uri.getScheme())
                || uri.getPath() == null
                || !uri.getPath().startsWith("/")
                || !uri.getPath().endsWith(".jar")
                || uri.getRawQuery() != null
                || uri.getRawFragment() != null
                || uri.getRawUserInfo() != null) {
            throw new IllegalArgumentException("runnerJarUri must be an absolute local URI ending in .jar");
        }
        return uri;
    }

    private static String requireDnsLabel(String value, String name) {
        String label = requireText(value, name);
        if (!DNS_LABEL.matcher(label).matches()) {
            throw new IllegalArgumentException(name + " must be a DNS label");
        }
        return label;
    }
}
