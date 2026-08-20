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
import java.util.concurrent.atomic.AtomicInteger;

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

    @Test
    void retriesFinishedCallbackWithStableEventIdAfterTransientFailure() throws Exception {
        UUID queryId = UUID.fromString("00000000-0000-0000-0000-000000000010");
        List<JsonNode> finishedCallbacks = new ArrayList<>();
        AtomicInteger callbackCount = new AtomicInteger();
        try (LocalServer server = new LocalServer(exchange -> {
            if (exchange.getRequestURI().getPath().equals("/descriptor")) {
                respondWithDescriptor(exchange, queryId, 4);
                return;
            }
            JsonNode callback = json.readTree(exchange.getRequestBody());
            if ("FINISHED".equals(callback.path("status").asText())) {
                finishedCallbacks.add(callback);
            }
            int status = callbackCount.incrementAndGet() == 2 ? 503 : 200;
            byte[] body = "{}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        })) {
            QueryRunner.run(launch(server, queryId, 4), new TaskDescriptorClient(HttpClient.newHttpClient(), json),
                    descriptor -> new QueryRunner.ResultOutput(Path.of("/results/query/4/data.json"), "JSON"));
        }

        assertEquals(2, finishedCallbacks.size());
        assertEquals(finishedCallbacks.get(0).path("eventId"), finishedCallbacks.get(1).path("eventId"));
    }

    @Test
    void replaysCommittedFinishedCallbackWithSamePayloadAfterResponseLoss() throws Exception {
        UUID queryId = UUID.fromString("00000000-0000-0000-0000-000000000011");
        List<JsonNode> finishedCallbacks = new ArrayList<>();
        AtomicInteger finishedCount = new AtomicInteger();
        try (LocalServer server = new LocalServer(exchange -> {
            if (exchange.getRequestURI().getPath().equals("/descriptor")) {
                respondWithDescriptor(exchange, queryId, 5);
                return;
            }
            JsonNode callback = json.readTree(exchange.getRequestBody());
            if (!"FINISHED".equals(callback.path("status").asText())) {
                respondOk(exchange);
                return;
            }
            finishedCallbacks.add(callback);
            if (finishedCount.incrementAndGet() == 1) {
                exchange.sendResponseHeaders(200, 64);
                exchange.getResponseBody().write('{');
                exchange.close();
                return;
            }
            respondOk(exchange);
        })) {
            QueryRunner.run(launch(server, queryId, 5), new TaskDescriptorClient(HttpClient.newHttpClient(), json),
                    descriptor -> new QueryRunner.ResultOutput(Path.of("/results/query/5/data.json"), "JSON"));
        }

        assertEquals(2, finishedCallbacks.size());
        assertEquals(finishedCallbacks.get(0), finishedCallbacks.get(1));
        assertEquals(finishedCallbacks.get(0).path("eventId"), finishedCallbacks.get(1).path("eventId"));
    }

    @Test
    void reportsFailedAfterFinishedIsRejectedForAllBoundedAttempts() throws Exception {
        UUID queryId = UUID.fromString("00000000-0000-0000-0000-000000000012");
        List<String> statuses = new ArrayList<>();
        try (LocalServer server = new LocalServer(exchange -> {
            if (exchange.getRequestURI().getPath().equals("/descriptor")) {
                respondWithDescriptor(exchange, queryId, 6);
                return;
            }
            String status = json.readTree(exchange.getRequestBody()).path("status").asText();
            statuses.add(status);
            if ("FINISHED".equals(status)) {
                byte[] body = "unavailable".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(503, body.length);
                exchange.getResponseBody().write(body);
                exchange.close();
            } else {
                respondOk(exchange);
            }
        })) {
            assertThrows(TaskDescriptorClient.CallbackRejectedException.class,
                    () -> QueryRunner.run(launch(server, queryId, 6),
                            new TaskDescriptorClient(HttpClient.newHttpClient(), json),
                            descriptor -> new QueryRunner.ResultOutput(
                                    Path.of("/results/query/6/data.json"), "JSON")));
        }

        assertEquals(List.of("RUNNING", "FINISHED", "FINISHED", "FINISHED", "FAILED"), statuses);
    }

    @Test
    void doesNotReportFailedWhenAllFinishedResponsesAreAmbiguous() throws Exception {
        UUID queryId = UUID.fromString("00000000-0000-0000-0000-000000000013");
        List<String> statuses = new ArrayList<>();
        try (LocalServer server = new LocalServer(exchange -> {
            if (exchange.getRequestURI().getPath().equals("/descriptor")) {
                respondWithDescriptor(exchange, queryId, 7);
                return;
            }
            String status = json.readTree(exchange.getRequestBody()).path("status").asText();
            statuses.add(status);
            if ("FINISHED".equals(status)) {
                exchange.sendResponseHeaders(200, 64);
                exchange.getResponseBody().write('{');
                exchange.close();
            } else {
                respondOk(exchange);
            }
        })) {
            assertThrows(IOException.class,
                    () -> QueryRunner.run(launch(server, queryId, 7),
                            new TaskDescriptorClient(HttpClient.newHttpClient(), json),
                            descriptor -> new QueryRunner.ResultOutput(
                                    Path.of("/results/query/7/data.json"), "JSON")));
        }

        assertEquals(List.of("RUNNING", "FINISHED", "FINISHED", "FINISHED"), statuses);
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

    private QueryRunner.LaunchContext launch(LocalServer server, UUID queryId, int attempt) {
        return new QueryRunner.LaunchContext(
                server.uri("/descriptor"), server.uri("/internal/query-events"), queryId, attempt, "launch-token");
    }

    private void respondWithDescriptor(HttpExchange exchange, UUID queryId, int attempt) throws IOException {
        byte[] body = json.writeValueAsBytes(Map.ofEntries(
                Map.entry("queryId", queryId),
                Map.entry("attempt", attempt),
                Map.entry("intent", "PREVIEW"),
                Map.entry("sql", "SELECT 1"),
                Map.entry("catalog", "sales"),
                Map.entry("schema", "reporting"),
                Map.entry("gravitinoUrl", "http://gravitino.test"),
                Map.entry("metalake", "metalake-a"),
                Map.entry("exportFormat", "CSV"),
                Map.entry("resultPath", "file:///results/query/" + attempt + "/"),
                Map.entry("maxRows", 100),
                Map.entry("callbackUrl", callbackUri(exchange)),
                Map.entry("jobToken", "refreshed-token")));
        exchange.sendResponseHeaders(200, body.length);
        exchange.getResponseBody().write(body);
        exchange.close();
    }

    private static void respondOk(HttpExchange exchange) throws IOException {
        byte[] body = "{}".getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(200, body.length);
        exchange.getResponseBody().write(body);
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
