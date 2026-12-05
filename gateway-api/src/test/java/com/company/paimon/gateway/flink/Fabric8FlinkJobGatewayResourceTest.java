package com.company.paimon.gateway.flink;

import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryStatus;
import com.github.tomakehurst.wiremock.WireMockServer;
import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.ConfigBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.time.Instant;
import java.util.UUID;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.assertj.core.api.Assertions.assertThat;

class Fabric8FlinkJobGatewayResourceTest {

    @Test
    void readsExpectedNamespacedResourceKindAndNameWithoutMutation() {
        WireMockServer server = new WireMockServer(0);
        server.start();
        try (KubernetesClient client = client(server)) {
            Fabric8FlinkJobGateway gateway = gateway(client);
            QueryJob preview = job("PREVIEW", "preview-runtime-cr");
            QueryJob export = job("EXPORT", "export-runtime-cr");
            stubResource(server, "flinksessionjobs", preview, "FlinkSessionJob");
            stubResource(server, "flinkdeployments", export, "FlinkDeployment");

            assertThat(gateway.resource(preview)).get()
                    .extracting(resource -> resource.getMetadata().getName())
                    .isEqualTo("preview-runtime-cr");
            assertThat(gateway.resource(export)).get()
                    .extracting(resource -> resource.getMetadata().getName())
                    .isEqualTo("export-runtime-cr");

            server.verify(getRequestedFor(urlPathEqualTo(path("flinksessionjobs", "preview-runtime-cr"))));
            server.verify(getRequestedFor(urlPathEqualTo(path("flinkdeployments", "export-runtime-cr"))));
            server.verify(0, postRequestedFor(urlPathEqualTo(
                    "/apis/flink.apache.org/v1beta1/namespaces/runtime/flinksessionjobs")));
            server.verify(0, postRequestedFor(urlPathEqualTo(
                    "/apis/flink.apache.org/v1beta1/namespaces/runtime/flinkdeployments")));
        } finally {
            server.stop();
        }
    }

    @Test
    void missingExpectedResourceIsEmpty() {
        WireMockServer server = new WireMockServer(0);
        server.start();
        try (KubernetesClient client = client(server)) {
            QueryJob preview = job("PREVIEW", "missing-runtime-cr");
            server.stubFor(com.github.tomakehurst.wiremock.client.WireMock.get(
                            urlPathEqualTo(path("flinksessionjobs", "missing-runtime-cr")))
                    .willReturn(aResponse().withStatus(404).withHeader("Content-Type", "application/json")
                            .withBody("{\"kind\":\"Status\",\"code\":404}")));

            assertThat(gateway(client).resource(preview)).isEmpty();
        } finally {
            server.stop();
        }
    }

    private static void stubResource(
            WireMockServer server, String plural, QueryJob job, String kind) {
        server.stubFor(com.github.tomakehurst.wiremock.client.WireMock.get(urlPathEqualTo(path(plural, job.crName())))
                .willReturn(aResponse().withStatus(200).withHeader("Content-Type", "application/json")
                        .withBody("{\"apiVersion\":\"flink.apache.org/v1beta1\",\"kind\":\"" + kind
                                + "\",\"metadata\":{\"name\":\"" + job.crName()
                                + "\",\"namespace\":\"runtime\",\"resourceVersion\":\"1\"}}")));
    }

    private static String path(String plural, String name) {
        return "/apis/flink.apache.org/v1beta1/namespaces/runtime/" + plural + "/" + name;
    }

    private static KubernetesClient client(WireMockServer server) {
        return new KubernetesClientBuilder().withConfig(new ConfigBuilder(new Config())
                .withAutoConfigure(false)
                .withMasterUrl(server.baseUrl())
                .withNamespace("runtime")
                .withOauthToken("test-token")
                .withTrustCerts(true)
                .build()).build();
    }

    private static Fabric8FlinkJobGateway gateway(KubernetesClient client) {
        return new Fabric8FlinkJobGateway(
                client,
                "runtime",
                URI.create("http://gateway.internal"),
                URI.create("file:///results/"),
                "query-results",
                "registry.example/runner:1.0.0",
                URI.create("local:///opt/flink/usrlib/runner.jar"),
                "paimon-query-session",
                "flink-runtime");
    }

    private static QueryJob job(String intent, String crName) {
        return new QueryJob(UUID.randomUUID(), 0, QueryStatus.RUNNING, intent, "requester", "tenant", "{}",
                "sales", "reporting", "SELECT id FROM orders", crName, Instant.EPOCH, Instant.EPOCH);
    }
}
