package com.company.paimon.runner;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public final class TaskDescriptorClient {

    private final HttpClient httpClient;
    private final ObjectMapper json;

    public TaskDescriptorClient(HttpClient httpClient, ObjectMapper json) {
        this.httpClient = Objects.requireNonNull(httpClient, "httpClient");
        this.json = Objects.requireNonNull(json, "json");
    }

    public TaskDescriptor fetch(URI descriptorUrl, String jobToken) throws IOException, InterruptedException {
        if (jobToken == null || jobToken.isBlank()) {
            throw new IllegalArgumentException("jobToken must not be blank");
        }
        return json.readValue(get(descriptorUrl, jobToken), TaskDescriptor.class);
    }

    public Map<String, String> loadCatalogProperties(TaskDescriptor descriptor) throws IOException, InterruptedException {
        Objects.requireNonNull(descriptor, "descriptor");
        URI catalogUrl = URI.create(trimTrailingSlash(descriptor.gravitinoUrl())
                + "/api/metalakes/" + descriptor.metalake() + "/catalogs/" + descriptor.catalog());
        JsonNode properties = json.readTree(get(catalogUrl, null)).path("catalog").path("properties");
        if (!properties.isObject()) {
            throw new IOException("Gravitino catalog response does not contain properties");
        }
        Map<String, String> values = new LinkedHashMap<>();
        properties.fields().forEachRemaining(entry -> values.put(entry.getKey(), entry.getValue().asText()));
        values.putIfAbsent("type", "paimon");
        return Map.copyOf(values);
    }

    public void callback(TaskDescriptor descriptor, String status) throws IOException, InterruptedException {
        Objects.requireNonNull(descriptor, "descriptor");
        callback(descriptor.callbackUrl(), descriptor.queryId(), descriptor.attempt(), descriptor.jobToken(), status,
                null, null, UUID.randomUUID());
    }

    public void callback(TaskDescriptor descriptor, String status, URI resultPath, String resultFormat)
            throws IOException, InterruptedException {
        Objects.requireNonNull(descriptor, "descriptor");
        UUID eventId = UUID.randomUUID();
        IOException lastFailure = null;
        for (int deliveryAttempt = 1; deliveryAttempt <= 3; deliveryAttempt++) {
            try {
                callback(descriptor.callbackUrl(), descriptor.queryId(), descriptor.attempt(), descriptor.jobToken(),
                        status, Objects.requireNonNull(resultPath, "resultPath"),
                        requireText(resultFormat, "resultFormat"), eventId);
                return;
            } catch (CallbackRejectedException failure) {
                lastFailure = failure;
                if (!failure.isTransient() || deliveryAttempt == 3) {
                    throw failure;
                }
            } catch (IOException failure) {
                lastFailure = failure;
                if (deliveryAttempt == 3) {
                    throw failure;
                }
            }
            Thread.sleep(100L * deliveryAttempt);
        }
        throw lastFailure;
    }

    public void callback(
            URI callbackUrl, UUID queryId, int attempt, String jobToken, String status)
            throws IOException, InterruptedException {
        callback(callbackUrl, queryId, attempt, jobToken, status, null, null, UUID.randomUUID());
    }

    private void callback(
            URI callbackUrl, UUID queryId, int attempt, String jobToken, String status,
            URI resultPath, String resultFormat, UUID eventId) throws IOException, InterruptedException {
        if (!"RUNNING".equals(status) && !"FINISHED".equals(status) && !"FAILED".equals(status)) {
            throw new IllegalArgumentException("status must be RUNNING, FINISHED or FAILED");
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("queryId", Objects.requireNonNull(queryId, "queryId"));
        payload.put("attempt", attempt);
        payload.put("eventId", Objects.requireNonNull(eventId, "eventId"));
        payload.put("status", status);
        payload.put("jobToken", requireText(jobToken, "jobToken"));
        if (resultPath != null) {
            payload.put("resultPath", resultPath);
            payload.put("resultFormat", resultFormat);
        }
        String body = json.writeValueAsString(payload);
        HttpRequest request = HttpRequest.newBuilder(Objects.requireNonNull(callbackUrl, "callbackUrl"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new CallbackRejectedException(response.statusCode(), callbackUrl);
        }
    }

    private String get(URI url, String jobToken) throws IOException, InterruptedException {
        HttpRequest.Builder request = HttpRequest.newBuilder(url).GET();
        if (jobToken != null) {
            request.header("X-Job-Token", jobToken);
        }
        return requireSuccess(httpClient.send(request.build(), HttpResponse.BodyHandlers.ofString()), url);
    }

    private static String requireSuccess(HttpResponse<String> response, URI url) throws IOException {
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException("HTTP " + response.statusCode() + " from " + url);
        }
        return response.body();
    }

    public static final class CallbackRejectedException extends IOException {
        private final int statusCode;

        private CallbackRejectedException(int statusCode, URI url) {
            super("HTTP " + statusCode + " from " + url);
            this.statusCode = statusCode;
        }

        public boolean isTransient() {
            return statusCode == 408 || statusCode == 429 || statusCode >= 500;
        }
    }

    private static String trimTrailingSlash(String value) {
        return value.endsWith("/") ? value.substring(0, value.length() - 1) : value;
    }

    public record TaskDescriptor(
            UUID queryId,
            int attempt,
            String intent,
            String sql,
            String catalog,
            String schema,
            String gravitinoUrl,
            String metalake,
            String exportFormat,
            String resultPath,
            int maxRows,
            URI callbackUrl,
            String jobToken) {

        public TaskDescriptor {
            Objects.requireNonNull(queryId, "queryId");
            if (attempt < 0) {
                throw new IllegalArgumentException("attempt must not be negative");
            }
            requireText(intent, "intent");
            requireText(sql, "sql");
            requireText(catalog, "catalog");
            requireText(schema, "schema");
            requireText(gravitinoUrl, "gravitinoUrl");
            requireText(metalake, "metalake");
            exportFormat = exportFormat == null || exportFormat.isBlank()
                    ? "CSV"
                    : exportFormat.toUpperCase(java.util.Locale.ROOT);
            if (!exportFormat.equals("CSV") && !exportFormat.equals("PARQUET")) {
                throw new IllegalArgumentException("exportFormat must be CSV or PARQUET");
            }
            requireText(resultPath, "resultPath");
            if (maxRows < 1) {
                throw new IllegalArgumentException("maxRows must be positive");
            }
            Objects.requireNonNull(callbackUrl, "callbackUrl");
            requireText(jobToken, "jobToken");
        }

        private static void requireText(String value, String name) {
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException(name + " must not be blank");
            }
        }
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }
}
