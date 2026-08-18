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
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class QueryRunnerFailureCallbackTest {

    private final ObjectMapper json = new ObjectMapper();

    @Test
    void descriptorFetchFailureSendsFailedCallbackFromLaunchContext() throws Exception {
        UUID queryId = UUID.fromString("00000000-0000-0000-0000-000000000008");
        AtomicReference<JsonNode> callback = new AtomicReference<>();
        try (LocalServer server = new LocalServer(exchange -> respond(exchange, callback))) {
            QueryRunner.LaunchContext launch = new QueryRunner.LaunchContext(
                    server.uri("/descriptor"), server.uri("/internal/query-events"), queryId, 2, "job-token");
            TaskDescriptorClient client = new TaskDescriptorClient(HttpClient.newHttpClient(), json);

            assertThrows(IOException.class, () -> QueryRunner.run(launch, client));

            assertEquals("FAILED", callback.get().path("status").asText());
            assertEquals(queryId.toString(), callback.get().path("queryId").asText());
            assertEquals(2, callback.get().path("attempt").asInt());
            assertEquals("job-token", callback.get().path("jobToken").asText());
        }
    }

    private void respond(HttpExchange exchange, AtomicReference<JsonNode> callback) throws IOException {
        byte[] body;
        if (exchange.getRequestURI().getPath().equals("/descriptor")) {
            assertEquals("job-token", exchange.getRequestHeaders().getFirst("X-Job-Token"));
            body = "not-json".getBytes(StandardCharsets.UTF_8);
        } else if (exchange.getRequestURI().getPath().equals("/internal/query-events")) {
            callback.set(json.readTree(exchange.getRequestBody()));
            body = "{\"applied\":true}".getBytes(StandardCharsets.UTF_8);
        } else {
            throw new AssertionError("Unexpected request " + exchange.getRequestURI());
        }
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
