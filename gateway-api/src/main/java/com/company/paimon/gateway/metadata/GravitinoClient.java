package com.company.paimon.gateway.metadata;

import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

@Component
public final class GravitinoClient {

    private final RestClient restClient;
    private final String metalake;

    @Autowired
    public GravitinoClient(
            @Value("${gravitino.base-url:http://localhost:8090}") String baseUrl,
            @Value("${gravitino.metalake:default}") String metalake) {
        this(RestClient.builder().baseUrl(baseUrl).build(), metalake);
    }

    private GravitinoClient(RestClient restClient, String metalake) {
        this.restClient = Objects.requireNonNull(restClient, "restClient");
        this.metalake = Objects.requireNonNull(metalake, "metalake");
    }

    List<String> listCatalogs() {
        JsonNode response = restClient.get()
                .uri(uriBuilder -> uriBuilder.pathSegment("api", "metalakes", metalake, "catalogs")
                        .queryParam("details", true)
                        .build())
                .retrieve()
                .body(JsonNode.class);
        return names(response, "catalogs");
    }

    List<String> listSchemas(String catalog) {
        JsonNode response = restClient.get()
                .uri(uriBuilder -> uriBuilder.pathSegment(
                                "api", "metalakes", metalake, "catalogs", catalog, "schemas")
                        .build())
                .retrieve()
                .body(JsonNode.class);
        return names(response, "identifiers");
    }

    List<String> listTables(String catalog, String schema) {
        JsonNode response = restClient.get()
                .uri(uriBuilder -> uriBuilder.pathSegment(
                                "api", "metalakes", metalake, "catalogs", catalog, "schemas", schema, "tables")
                        .build())
                .retrieve()
                .body(JsonNode.class);
        return names(response, "identifiers");
    }

    private List<String> names(JsonNode response, String field) {
        if (response == null || !response.path(field).isArray()) {
            return List.of();
        }
        List<String> names = new ArrayList<>();
        for (JsonNode resource : response.path(field)) {
            JsonNode name = resource.path("name");
            if (name.isTextual()) {
                names.add(name.asText());
            }
        }
        return List.copyOf(names);
    }
}
