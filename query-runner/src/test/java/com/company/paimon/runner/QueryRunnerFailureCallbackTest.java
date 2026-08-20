package com.company.paimon.runner;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class QueryRunnerFailureCallbackTest {

    private final ObjectMapper json = new ObjectMapper();

    @Test
    void descriptorFetchFailureSendsFailedCallbackFromLaunchContext() throws Exception {
        UUID queryId = UUID.fromString("00000000-0000-0000-0000-000000000008");
        List<String> requestSequence = new ArrayList<>();
        List<JsonNode> callbacks = new ArrayList<>();
        try (LocalServer server = new LocalServer(exchange -> respond(exchange, requestSequence, callbacks))) {
            QueryRunner.LaunchContext launch = new QueryRunner.LaunchContext(
                    server.uri("/descriptor"), server.uri("/internal/query-events"), queryId, 2, "job-token");
            TaskDescriptorClient client = new TaskDescriptorClient(HttpClient.newHttpClient(), json);

            assertThrows(IOException.class, () -> QueryRunner.run(launch, client));

            assertEquals(List.of("RUNNING", "DESCRIPTOR", "FAILED"), requestSequence);
            assertEquals(2, callbacks.size());
            assertEquals(queryId.toString(), callbacks.get(0).path("queryId").asText());
            assertEquals(2, callbacks.get(0).path("attempt").asInt());
            assertEquals("job-token", callbacks.get(0).path("jobToken").asText());
            assertEquals("FAILED", callbacks.get(1).path("status").asText());
            assertEquals("job-token", callbacks.get(1).path("jobToken").asText());
        }
    }

    @Test
    void successfulExecutionSendsRunningBeforeDescriptorAndFinishedWithRefreshedToken() throws Exception {
        UUID queryId = UUID.fromString("00000000-0000-0000-0000-000000000009");
        List<String> requestSequence = new ArrayList<>();
        List<JsonNode> callbacks = new ArrayList<>();
        try (LocalServer server = new LocalServer(exchange -> {
            byte[] body;
            if (exchange.getRequestURI().getPath().equals("/descriptor")) {
                requestSequence.add("DESCRIPTOR");
                body = json.writeValueAsBytes(Map.ofEntries(
                        Map.entry("queryId", queryId),
                        Map.entry("attempt", 3),
                        Map.entry("intent", "PREVIEW"),
                        Map.entry("sql", "SELECT 1"),
                        Map.entry("catalog", "sales"),
                        Map.entry("schema", "reporting"),
                        Map.entry("gravitinoUrl", "http://gravitino.test"),
                        Map.entry("metalake", "metalake-a"),
                        Map.entry("exportFormat", "CSV"),
                        Map.entry("resultPath", "file:///results/query/3/"),
                        Map.entry("maxRows", 100),
                        Map.entry("callbackUrl", callbackUri(exchange)),
                        Map.entry("jobToken", "refreshed-token")));
            } else if (exchange.getRequestURI().getPath().equals("/internal/query-events")) {
                JsonNode callback = json.readTree(exchange.getRequestBody());
                callbacks.add(callback);
                requestSequence.add(callback.path("status").asText());
                body = "{\"applied\":true}".getBytes(StandardCharsets.UTF_8);
            } else {
                throw new AssertionError("Unexpected request " + exchange.getRequestURI());
            }
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        })) {
            QueryRunner.LaunchContext launch = new QueryRunner.LaunchContext(
                    server.uri("/descriptor"), server.uri("/internal/query-events"), queryId, 3, "launch-token");
            TaskDescriptorClient client = new TaskDescriptorClient(HttpClient.newHttpClient(), json);

            QueryRunner.run(launch, client,
                    descriptor -> new QueryRunner.ResultOutput(Path.of("/results/query/3/data.json"), "JSON"));

            assertEquals(List.of("RUNNING", "DESCRIPTOR", "FINISHED"), requestSequence);
            assertEquals("launch-token", callbacks.get(0).path("jobToken").asText());
            assertEquals("refreshed-token", callbacks.get(1).path("jobToken").asText());
            assertEquals("file:///results/query/3/data.json", callbacks.get(1).path("resultPath").asText());
        }
    }

    private void respond(
            HttpExchange exchange, List<String> requestSequence, List<JsonNode> callbacks) throws IOException {
        byte[] body;
        if (exchange.getRequestURI().getPath().equals("/descriptor")) {
            assertEquals("job-token", exchange.getRequestHeaders().getFirst("X-Job-Token"));
            requestSequence.add("DESCRIPTOR");
            body = "not-json".getBytes(StandardCharsets.UTF_8);
        } else if (exchange.getRequestURI().getPath().equals("/internal/query-events")) {
            JsonNode callback = json.readTree(exchange.getRequestBody());
            callbacks.add(callback);
            requestSequence.add(callback.path("status").asText());
            body = "{\"applied\":true}".getBytes(StandardCharsets.UTF_8);
        } else {
            throw new AssertionError("Unexpected request " + exchange.getRequestURI());
        }
        exchange.sendResponseHeaders(200, body.length);
        exchange.getResponseBody().write(body);
        exchange.close();
    }

    private static URI callbackUri(HttpExchange exchange) {
        return URI.create("http://127.0.0.1:" + exchange.getLocalAddress().getPort() + "/internal/query-events");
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
