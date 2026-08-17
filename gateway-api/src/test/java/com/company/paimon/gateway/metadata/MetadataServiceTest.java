package com.company.paimon.gateway.metadata;

import com.company.paimon.gateway.policy.TablePolicy;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.assertj.core.api.Assertions.assertThat;

class MetadataServiceTest {

    private WireMockServer gravitino;

    @BeforeEach
    void startGravitino() {
        gravitino = new WireMockServer();
        gravitino.start();
    }

    @AfterEach
    void stopGravitino() {
        gravitino.stop();
    }

    @Test
    void filtersCatalogResponseToAllowedResources() {
        stubCatalogs();
        stubSchemas();
        stubTables();
        MetadataService service = serviceFor("tenant-a", List.of(policy("sales.reporting.orders")));

        assertThat(service.catalogs("tenant-a")).extracting(MetadataService.Catalog::name)
                .containsExactly("sales");
        assertThat(service.schemas("tenant-a", "sales")).extracting(MetadataService.Schema::name)
                .containsExactly("reporting");
        assertThat(service.tables("tenant-a", "sales", "reporting"))
                .extracting(MetadataService.Table::name)
                .containsExactly("orders");
        assertThat(service.catalogs("tenant-without-policy")).isEmpty();

        gravitino.verify(1, getRequestedFor(urlEqualTo("/api/metalakes/main/catalogs")));
        gravitino.verify(1, getRequestedFor(urlEqualTo("/api/metalakes/main/catalogs/sales/schemas")));
        gravitino.verify(1, getRequestedFor(urlEqualTo("/api/metalakes/main/catalogs/sales/schemas/reporting/tables")));
    }

    @Test
    void neverReturnsCatalogPropertiesToTheBrowser() throws Exception {
        stubCatalogs();
        MetadataService service = serviceFor("tenant-a", List.of(policy("sales.reporting.orders")));

        String responseBody = new ObjectMapper().writeValueAsString(service.catalogs("tenant-a"));

        assertThat(responseBody).isEqualTo("[{\"name\":\"sales\"}]");
        assertThat(responseBody).doesNotContain("properties", "password", "secret-value", "restricted");
    }

    @Test
    void evictsOldestEntryWhenCacheReachesMaximumSize() {
        stubCatalogs();
        MetadataService service = new MetadataService(
                new GravitinoClient(gravitino.baseUrl(), "main"),
                tenantId -> List.of(policy("sales.reporting.orders")),
                new MetadataCache(1, Duration.ofMinutes(1), Clock.fixed(Instant.EPOCH, ZoneOffset.UTC)));

        service.catalogs("tenant-a");
        service.catalogs("tenant-b");
        service.catalogs("tenant-a");

        gravitino.verify(3, getRequestedFor(urlEqualTo("/api/metalakes/main/catalogs")));
    }

    @Test
    void reloadsExpiredEntries() {
        stubCatalogs();
        MutableClock clock = new MutableClock(Instant.EPOCH);
        MetadataService service = new MetadataService(
                new GravitinoClient(gravitino.baseUrl(), "main"),
                tenantId -> List.of(policy("sales.reporting.orders")),
                new MetadataCache(1, Duration.ofSeconds(1), clock));

        service.catalogs("tenant-a");
        clock.advance(Duration.ofSeconds(2));
        service.catalogs("tenant-a");

        gravitino.verify(2, getRequestedFor(urlEqualTo("/api/metalakes/main/catalogs")));
    }

    private MetadataService serviceFor(String tenantId, List<TablePolicy> policies) {
        return new MetadataService(
                new GravitinoClient(gravitino.baseUrl(), "main"),
                requestedTenant -> requestedTenant.equals(tenantId) ? policies : List.of());
    }

    private TablePolicy policy(String qualifiedTable) {
        return new TablePolicy(qualifiedTable, true, false, false, List.of());
    }

    private void stubCatalogs() {
        gravitino.stubFor(get(urlPathEqualTo("/api/metalakes/main/catalogs"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("""
                                {"code":0,"catalogs":[
                                  {"name":"sales","properties":{"password":"secret-value"}},
                                  {"name":"restricted","properties":{"access-key":"do-not-return"}}
                                ]}
                                """)));
    }

    private void stubSchemas() {
        gravitino.stubFor(get(urlEqualTo("/api/metalakes/main/catalogs/sales/schemas"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("""
                                {"code":0,"identifiers":[
                                  {"namespace":["main","sales"],"name":"reporting"},
                                  {"namespace":["main","sales"],"name":"private"}
                                ]}
                                """)));
    }

    private void stubTables() {
        gravitino.stubFor(get(urlEqualTo("/api/metalakes/main/catalogs/sales/schemas/reporting/tables"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("""
                                {"code":0,"identifiers":[
                                  {"namespace":["main","sales","reporting"],"name":"orders"},
                                  {"namespace":["main","sales","reporting"],"name":"payments"}
                                ]}
                                """)));
    }

    private static final class MutableClock extends Clock {
        private Instant instant;

        private MutableClock(Instant instant) {
            this.instant = instant;
        }

        private void advance(Duration duration) {
            instant = instant.plus(duration);
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return instant;
        }
    }
}
