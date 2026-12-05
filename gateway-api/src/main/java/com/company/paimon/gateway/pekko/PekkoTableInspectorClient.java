package com.company.paimon.gateway.pekko;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;

public final class PekkoTableInspectorClient {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final HttpClient client;
    private final URI baseUri;
    private final String authorization;
    private final Duration timeout;

    public PekkoTableInspectorClient(HttpClient client, URI baseUri, String serviceToken, Duration timeout) {
        this.client = Objects.requireNonNull(client, "client");
        this.baseUri = Objects.requireNonNull(baseUri, "baseUri");
        if (serviceToken == null || serviceToken.isBlank()) {
            throw new IllegalArgumentException("serviceToken must not be blank");
        }
        this.authorization = "Bearer " + serviceToken;
        this.timeout = Objects.requireNonNull(timeout, "timeout");
    }

    public JsonNode inspect(String catalog, String database, String table) {
        String encodedPath = String.format(
                "/internal/v1/catalogs/%s/databases/%s/tables/%s/inspect",
                encode(catalog), encode(database), encode(table));
        return getJson(encodedPath, "Table not found in Pekko query server");
    }

    public JsonNode runtimeMetadata(String catalog, String database, String table, String kind) {
        String encodedPath = String.format(
                "/internal/v1/catalogs/%s/databases/%s/tables/%s/runtime/%s",
                encode(catalog), encode(database), encode(table), encode(kind));
        return getJson(encodedPath, "Table or runtime metadata not found in Pekko query server");
    }

    private JsonNode getJson(String encodedPath, String notFoundMessage) {
        URI uri = baseUri.resolve(encodedPath);
        HttpRequest request = HttpRequest.newBuilder(uri)
                .timeout(timeout)
                .header("Authorization", authorization)
                .GET()
                .build();
        try {
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 404) {
                throw new IllegalArgumentException(notFoundMessage);
            }
            if (response.statusCode() != 200) {
                throw new IllegalStateException("Pekko table inspector returned HTTP " + response.statusCode());
            }
            return JSON.readTree(response.body());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Pekko table inspection interrupted", interrupted);
        } catch (IOException failure) {
            throw new IllegalStateException("Unable to inspect table via Pekko query server", failure);
        }
    }

    private static String encode(String segment) {
        return URLEncoder.encode(Objects.requireNonNull(segment, "segment"), StandardCharsets.UTF_8)
                .replace("+", "%20");
    }
}
