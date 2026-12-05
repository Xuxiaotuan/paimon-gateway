package com.company.paimon.runner;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PreviewResultWriterTest {

    private final ObjectMapper json = new ObjectMapper();

    @Test
    void writesNoMoreThanConfiguredMaxRows() throws Exception {
        TableResult tableResult = tableResult(Row.of(1L, "one"), Row.of(2L, "two"), Row.of(3L, "three"));
        Path resultPath = Files.createTempDirectory("preview-result").resolve("data.json");

        new PreviewResultWriter(json).write(tableResult, resultPath, 2);

        JsonNode result = json.readTree(Files.readString(resultPath));
        assertEquals(List.of("id", "name"), json.convertValue(result.path("columns"), List.class));
        assertEquals(2, result.path("rows").size());
        assertTrue(result.path("truncated").asBoolean());
    }

    @Test
    void marksTruncatedWhenAdditionalRowsExist() throws Exception {
        TableResult tableResult = tableResult(Row.of(1L, "one"), Row.of(2L, "two"));
        Path resultPath = Files.createTempDirectory("preview-result").resolve("data.json");

        new PreviewResultWriter(json).write(tableResult, resultPath, 1);

        JsonNode result = json.readTree(Files.readString(resultPath));
        assertEquals(1, result.path("rows").size());
        assertTrue(result.path("truncated").asBoolean());
    }

    @Test
    void leavesTruncatedFalseWhenAllRowsFit() throws Exception {
        TableResult tableResult = tableResult(Row.of(1L, "one"));
        Path resultPath = Files.createTempDirectory("preview-result").resolve("data.json");

        new PreviewResultWriter(json).write(tableResult, resultPath, 1);

        JsonNode result = json.readTree(Files.readString(resultPath));
        assertFalse(result.path("truncated").asBoolean());
    }

    @Test
    void readsDescriptorCatalogPropertiesAndSendsTerminalCallback() throws Exception {
        List<String> requests = new ArrayList<>();
        try (LocalServer server = new LocalServer(exchange -> respond(exchange, requests))) {
            TaskDescriptorClient client = new TaskDescriptorClient(HttpClient.newHttpClient(), json);
            URI descriptorUri = server.uri("/internal/query-descriptors/job-1");

            TaskDescriptorClient.TaskDescriptor descriptor = client.fetch(descriptorUri, "descriptor-token");
            Map<String, String> properties = client.loadCatalogProperties(descriptor);
            client.callback(descriptor, "FINISHED", URI.create("file:///results/data.json"), "JSON");

            assertEquals("SELECT 1", descriptor.sql());
            assertEquals(Map.of("warehouse", "file:///warehouse", "type", "paimon"), properties);
            assertEquals(List.of("GET /internal/query-descriptors/job-1", "GET /api/metalakes/default/catalogs/paimon", "POST /internal/query-events"), requests);
        }
    }

    private static TableResult tableResult(Row... rows) throws IOException {
        TableResult result = mock(TableResult.class);
        when(result.getResolvedSchema()).thenReturn(ResolvedSchema.of(List.of(
                Column.physical("id", DataTypes.BIGINT()),
                Column.physical("name", DataTypes.STRING()))));
        when(result.collect()).thenAnswer(invocation -> CloseableIterator.adapterForIterator(List.of(rows).iterator()));
        return result;
    }

    private void respond(HttpExchange exchange, List<String> requests) throws IOException {
        requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath());
        String body = switch (exchange.getRequestURI().getPath()) {
            case "/internal/query-descriptors/job-1" -> {
                assertEquals("descriptor-token", exchange.getRequestHeaders().getFirst("X-Job-Token"));
                yield """
                        {"queryId":"00000000-0000-0000-0000-000000000001","attempt":0,"intent":"PREVIEW","sql":"SELECT 1","catalog":"paimon","schema":"default","gravitinoUrl":"%s","metalake":"default","resultPath":"file:///tmp/results/data.json","maxRows":100,"callbackUrl":"%s/internal/query-events","jobToken":"signed-token"}
                        """.formatted(exchange.getLocalAddress().toString().replace("/", "http://"), exchange.getLocalAddress().toString().replace("/", "http://"));
            }
            case "/api/metalakes/default/catalogs/paimon" -> "{" + "\"catalog\":{\"properties\":{\"warehouse\":\"file:///warehouse\"}}}";
            case "/internal/query-events" -> {
                JsonNode callback = json.readTree(exchange.getRequestBody());
                assertEquals("FINISHED", callback.path("status").asText());
                assertEquals("signed-token", callback.path("jobToken").asText());
                assertEquals("file:///results/data.json", callback.path("resultPath").asText());
                assertEquals("JSON", callback.path("resultFormat").asText());
                assertTrue(callback.path("eventId").isTextual());
                yield "{\"applied\":true}";
            }
            default -> throw new AssertionError("Unexpected request " + exchange.getRequestURI());
        };
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }

    private static final class LocalServer implements AutoCloseable {
        private final HttpServer server;

        private LocalServer(com.sun.net.httpserver.HttpHandler handler) throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", handler);
            server.start();
        }

        private URI uri(String path) {
            return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + path);
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
