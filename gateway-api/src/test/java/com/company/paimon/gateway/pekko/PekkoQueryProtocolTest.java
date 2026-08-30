package com.company.paimon.gateway.pekko;

import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryStatus;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PekkoQueryProtocolTest {

    private static final UUID QUERY_ID = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");

    @Test
    void encodesExactVersionTwoFieldOrderEscapingNullSnapshotAndResultBudget() {
        PekkoQueryProtocol protocol = new PekkoQueryProtocol(100, Duration.ofSeconds(30), 2_097_152L);
        QueryJob job = job("SELECT \"quoted\"\nFROM orders WHERE path = '\\tmp'", null);

        String json = protocol.encode(job);

        assertThat(json).isEqualTo("{\"protocolVersion\":\"2\","
                + "\"queryId\":\"123e4567-e89b-12d3-a456-426614174000\","
                + "\"attempt\":1,"
                + "\"tenantId\":\"tenant-a\","
                + "\"catalog\":\"sales\","
                + "\"database\":\"reporting\","
                + "\"sql\":\"SELECT \\\"quoted\\\"\\nFROM orders WHERE path = '\\\\tmp'\","
                + "\"snapshot\":null,"
                + "\"limits\":{\"maxRows\":100,\"timeoutMillis\":30000,"
                + "\"maxSplits\":256,\"parallelism\":4,\"maxResultBytes\":2097152}}" );
        assertThat(json).doesNotContain("job-token", "service-token", "result", "file:");
    }

    @Test
    void usesThePersistedJobOverrideForMaxRowsWithoutBroadeningTheRequest() {
        PekkoQueryProtocol protocol = new PekkoQueryProtocol(100, Duration.ofMillis(1_234), 2_097_152L);

        String json = protocol.encode(job("SELECT id FROM orders", 17));

        assertThat(json).contains("\"maxRows\":17", "\"timeoutMillis\":1234")
                .doesNotContain("maxRowsOverride", "resultPath", "jobToken", "engineVersion");
    }

    @Test
    void parsesOnlyABoundedTypedErrorDocument() {
        PekkoQueryProtocol protocol = new PekkoQueryProtocol(100, Duration.ofSeconds(30), 2_097_152L);
        byte[] typed = "{\"code\":\"TIMEOUT\",\"message\":\"Query timed out\","
                .concat("\"correlationId\":\"correlation-a\"}")
                .getBytes(StandardCharsets.UTF_8);

        PekkoQueryProtocol.QueryError error = protocol.decodeError(
                new ByteArrayInputStream(typed), typed.length);

        assertThat(error).isEqualTo(new PekkoQueryProtocol.QueryError(
                "TIMEOUT", "Query timed out", "correlation-a"));
        assertThatThrownBy(() -> protocol.decodeError(new ByteArrayInputStream(typed), typed.length - 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Pekko query error response is invalid");
    }

    @Test
    void rejectsInvalidConfiguredLimitsBeforeEncoding() {
        assertThatThrownBy(() -> new PekkoQueryProtocol(0, Duration.ofSeconds(30), 2_097_152L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("previewDefaultMaxRows must be positive");
        assertThatThrownBy(() -> new PekkoQueryProtocol(100, Duration.ZERO, 2_097_152L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("timeout must be positive and representable in milliseconds");
        assertThatThrownBy(() -> new PekkoQueryProtocol(100, Duration.ofSeconds(30), 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("maxResultBytes must be positive");
    }

    private static QueryJob job(String sql, Integer maxRowsOverride) {
        Instant now = Instant.parse("2026-08-30T00:00:00Z");
        return new QueryJob(
                QUERY_ID,
                0,
                QueryStatus.SUBMITTED,
                "PREVIEW",
                "requester-a",
                "tenant-a",
                "{}",
                "sales",
                "reporting",
                sql,
                null,
                now,
                now,
                "CSV",
                maxRowsOverride,
                ExecutionBackend.PEKKO);
    }
}
