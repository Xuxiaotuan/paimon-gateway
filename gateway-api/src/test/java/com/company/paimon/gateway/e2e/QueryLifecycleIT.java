package com.company.paimon.gateway.e2e;

import com.company.paimon.gateway.GatewayApplication;
import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.job.TrustedRequestContextResolver;
import com.company.paimon.gateway.policy.TablePolicyService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
import io.fabric8.kubernetes.client.ConfigBuilder;
import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.deleteRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        classes = GatewayApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.datasource.url=jdbc:h2:mem:lifecycle-it;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "spring.datasource.username=sa",
                "spring.datasource.password=",
                "spring.flyway.enabled=true",
                "flink.namespace=paimon-gateway",
                "gravitino.metalake=production",
                "result-access.download-base-uri=http://localhost/api/query-results/download"
        })
@Import(QueryLifecycleIT.ExternalBoundaryConfiguration.class)
class QueryLifecycleIT {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final WireMockServer KUBERNETES = new WireMockServer(0);
    private static Path resultRoot;

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private TablePolicyService policies;

    @DynamicPropertySource
    static void externalProperties(DynamicPropertyRegistry properties) throws Exception {
        if (!KUBERNETES.isRunning()) {
            KUBERNETES.start();
        }
        if (resultRoot == null) {
            resultRoot = Files.createTempDirectory("query-lifecycle-it-results");
        }
        properties.add("result-storage.base-uri", () -> resultRoot.toUri().toString());
    }

    @AfterAll
    static void stopKubernetesApi() {
        KUBERNETES.stop();
    }

    @BeforeEach
    void stubKubernetesApi() {
        jdbc.update("DELETE FROM query_audit_event");
        jdbc.update("DELETE FROM table_policy_version");
        policies.put(new TrustedRequestContext("tenant-a", "owner-a"),
                "sales", "reporting", "orders", 0,
                new TablePolicyService.PolicyDefinition(true, true, false, List.of()));
        KUBERNETES.resetAll();
        KUBERNETES.stubFor(com.github.tomakehurst.wiremock.client.WireMock.post(
                        urlPathEqualTo("/apis/flink.apache.org/v1beta1/namespaces/paimon-gateway/flinkdeployments"))
                .willReturn(aResponse().withStatus(201).withHeader("Content-Type", "application/json")
                        .withBody("""
                                {"apiVersion":"flink.apache.org/v1beta1","kind":"FlinkDeployment",
                                 "metadata":{"name":"accepted","namespace":"paimon-gateway","resourceVersion":"1"},
                                 "spec":{}}
                                """)));
        KUBERNETES.stubFor(com.github.tomakehurst.wiremock.client.WireMock.delete(
                        urlPathMatching("/apis/flink.apache.org/v1beta1/namespaces/paimon-gateway/flinkdeployments/.*"))
                .willReturn(aResponse().withStatus(200).withHeader("Content-Type", "application/json")
                        .withBody("{\"kind\":\"Status\",\"apiVersion\":\"v1\",\"status\":\"Success\"}")));
    }

    @Test
    void exportTraversesHttpServiceDescriptorFabric8AndAuthorizedDownloadContracts() throws Exception {
        Submitted submitted = submitExport("e2e-export");
        JsonNode cr = createdApplicationJob();
        assertThat(cr.path("kind").asText()).isEqualTo("FlinkDeployment");
        assertThat(cr.at("/metadata/labels/gateway~1query-id").asText()).isEqualTo(submitted.queryId().toString());
        String jobToken = argument(cr, "--job-token=");

        JsonNode descriptor = descriptor(submitted.queryId(), jobToken);
        assertThat(descriptor.path("intent").asText()).isEqualTo("EXPORT");
        assertThat(descriptor.path("metalake").asText()).isEqualTo("production");
        assertThat(descriptor.path("exportFormat").asText()).isEqualTo("CSV");
        assertThat(descriptor.path("resultPath").asText()).startsWith(resultRoot.toUri().toString());

        Path output = Path.of(URI.create(descriptor.path("resultPath").asText())).resolve("data.csv");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "id\n1\n");
        callback(submitted.queryId(), jobToken, "RUNNING", null);
        callback(submitted.queryId(), jobToken, "FINISHED", output.toUri());

        ResponseEntity<JsonNode> grantResponse = rest.getForEntity(
                "/api/queries/{queryId}/download", JsonNode.class, submitted.queryId());
        assertThat(grantResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        URI grant = URI.create(grantResponse.getBody().path("downloadUrl").asText());
        ResponseEntity<String> download = rest.getForEntity(grant.getPath() + "?" + grant.getRawQuery(), String.class);

        assertThat(download.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(download.getHeaders().getContentType()).isEqualTo(MediaType.parseMediaType("text/csv"));
        assertThat(download.getBody()).isEqualTo("id\n1\n");
    }

    @Test
    void terminalCancellationPreservesPublishedResultAndSkipsFabric8Delete() throws Exception {
        Submitted submitted = submitExport("e2e-cancel");
        JsonNode cr = createdApplicationJob();
        String jobToken = argument(cr, "--job-token=");
        JsonNode descriptor = descriptor(submitted.queryId(), jobToken);
        Path output = Path.of(URI.create(descriptor.path("resultPath").asText())).resolve("data.csv");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "id\n2\n");
        callback(submitted.queryId(), jobToken, "RUNNING", null);
        callback(submitted.queryId(), jobToken, "FINISHED", output.toUri());
        URI grant = URI.create(rest.getForObject(
                "/api/queries/{queryId}/download", JsonNode.class, submitted.queryId()).path("downloadUrl").asText());

        ResponseEntity<Void> cancellation = rest.postForEntity(
                "/api/queries/{queryId}/cancel", null, Void.class, submitted.queryId());

        assertThat(cancellation.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        KUBERNETES.verify(0, deleteRequestedFor(urlPathMatching(
                "/apis/flink.apache.org/v1beta1/namespaces/paimon-gateway/flinkdeployments/query-"
                        + submitted.queryId() + "-0")));
        assertThat(output).exists();
        assertThat(rest.getForEntity(grant.getPath() + "?" + grant.getRawQuery(), String.class).getStatusCode())
                .isEqualTo(HttpStatus.OK);
    }

    @Test
    void nonTerminalCancellationUsesFabric8Delete() {
        Submitted submitted = submitExport("e2e-nonterminal-cancel");

        ResponseEntity<Void> cancellation = rest.postForEntity(
                "/api/queries/{queryId}/cancel", null, Void.class, submitted.queryId());

        assertThat(cancellation.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        KUBERNETES.verify(deleteRequestedFor(urlPathMatching(
                "/apis/flink.apache.org/v1beta1/namespaces/paimon-gateway/flinkdeployments/query-"
                        + submitted.queryId() + "-0")));
    }

    private Submitted submitExport(String idempotencyKey) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", idempotencyKey);
        ResponseEntity<JsonNode> response = rest.postForEntity("/api/queries", new HttpEntity<>(Map.of(
                "intent", "EXPORT",
                "policySnapshot", "{}",
                "catalog", "sales",
                "schema", "reporting",
                "sql", "SELECT id FROM orders",
                "exportFormat", "CSV"), headers), JsonNode.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        return new Submitted(UUID.fromString(response.getBody().path("queryId").asText()));
    }

    private JsonNode descriptor(UUID queryId, String jobToken) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Job-Token", jobToken);
        ResponseEntity<JsonNode> response = rest.exchange(
                "/internal/query-jobs/{queryId}/attempts/0/runtime-descriptor",
                HttpMethod.GET, new HttpEntity<>(headers), JsonNode.class, queryId);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        return response.getBody();
    }

    private void callback(UUID queryId, String jobToken, String status, URI resultPath) {
        java.util.LinkedHashMap<String, Object> callback = new java.util.LinkedHashMap<>();
        callback.put("queryId", queryId);
        callback.put("attempt", 0);
        callback.put("eventId", UUID.randomUUID());
        callback.put("status", status);
        callback.put("jobToken", jobToken);
        if (resultPath != null) {
            callback.put("resultPath", resultPath);
            callback.put("resultFormat", "CSV");
        }
        ResponseEntity<JsonNode> response = rest.postForEntity("/internal/query-events", callback, JsonNode.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    }

    private JsonNode createdApplicationJob() throws Exception {
        List<com.github.tomakehurst.wiremock.verification.LoggedRequest> requests = KUBERNETES.findAll(
                postRequestedFor(urlPathEqualTo(
                        "/apis/flink.apache.org/v1beta1/namespaces/paimon-gateway/flinkdeployments")));
        assertThat(requests).hasSize(1);
        return JSON.readTree(requests.get(0).getBodyAsString());
    }

    private static String argument(JsonNode cr, String prefix) {
        for (JsonNode argument : cr.at("/spec/job/args")) {
            if (argument.asText().startsWith(prefix)) {
                return argument.asText().substring(prefix.length());
            }
        }
        throw new AssertionError("Missing CR argument " + prefix);
    }

    @TestConfiguration
    static class ExternalBoundaryConfiguration {

        @Bean
        KubernetesClient kubernetesClient() {
            return new KubernetesClientBuilder().withConfig(new ConfigBuilder(new Config())
                    .withAutoConfigure(false)
                    .withMasterUrl(KUBERNETES.baseUrl())
                    .withNamespace("paimon-gateway")
                    .withOauthToken("test-token")
                    .withClientCertFile(null)
                    .withClientCertData(null)
                    .withClientKeyFile(null)
                    .withClientKeyData(null)
                    .withClientKeyPassphrase(null)
                    .withCaCertFile(null)
                    .withCaCertData(null)
                    .withTrustCerts(true)
                    .build()).build();
        }

        @Bean
        TrustedRequestContextResolver trustedRequestContextResolver() {
            return () -> Optional.of(new TrustedRequestContext("tenant-a", "owner-a"));
        }
    }

    private record Submitted(UUID queryId) {
    }
}
