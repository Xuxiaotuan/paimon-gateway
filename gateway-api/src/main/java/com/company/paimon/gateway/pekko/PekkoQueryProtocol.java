package com.company.paimon.gateway.pekko;

import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.company.paimon.gateway.job.QueryJob;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;

public final class PekkoQueryProtocol {

    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    private static final int MAX_SPLITS = 256;
    private static final int PARALLELISM = 4;

    private final int previewDefaultMaxRows;
    private final long timeoutMillis;
    private final long maxResultBytes;

    public PekkoQueryProtocol(int previewDefaultMaxRows, Duration timeout) {
        this(previewDefaultMaxRows, timeout, 2_097_152L);
    }

    public PekkoQueryProtocol(int previewDefaultMaxRows, Duration timeout, long maxResultBytes) {
        if (previewDefaultMaxRows <= 0) {
            throw new IllegalArgumentException("previewDefaultMaxRows must be positive");
        }
        this.previewDefaultMaxRows = previewDefaultMaxRows;
        Objects.requireNonNull(timeout, "timeout");
        try {
            this.timeoutMillis = timeout.toMillis();
        } catch (ArithmeticException invalidTimeout) {
            throw new IllegalArgumentException(
                    "timeout must be positive and representable in milliseconds", invalidTimeout);
        }
        if (timeout.isNegative() || timeout.isZero() || timeoutMillis <= 0) {
            throw new IllegalArgumentException("timeout must be positive and representable in milliseconds");
        }
        if (maxResultBytes <= 0) {
            throw new IllegalArgumentException("maxResultBytes must be positive");
        }
        this.maxResultBytes = maxResultBytes;
    }

    public String encode(QueryJob job) {
        Objects.requireNonNull(job, "job");
        QueryRequest request = new QueryRequest(
                "2",
                job.queryId(),
                wireAttempt(job),
                job.tenantId(),
                job.catalog(),
                job.schema(),
                job.sql(),
                job.requestedSnapshot(),
                new QueryLimits(
                        job.maxRowsOverride() == null ? previewDefaultMaxRows : job.maxRowsOverride(),
                        timeoutMillis,
                        MAX_SPLITS,
                        PARALLELISM,
                        maxResultBytes));
        try {
            return JSON.writeValueAsString(request);
        } catch (JsonProcessingException failure) {
            throw new IllegalStateException("Unable to encode Pekko query request", failure);
        }
    }

    public QueryError decodeError(InputStream input, long maxBytes) {
        Objects.requireNonNull(input, "input");
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("maxBytes must be positive");
        }
        try (InputStream bounded = new BoundedInputStream(input, maxBytes)) {
            QueryError error = JSON.readValue(bounded, QueryError.class);
            if (isBlank(error.code()) || isBlank(error.message()) || isBlank(error.correlationId())) {
                throw new IOException("missing query error field");
            }
            return error;
        } catch (IOException | RuntimeException failure) {
            throw new IllegalArgumentException("Pekko query error response is invalid");
        }
    }

    static int wireAttempt(QueryJob job) {
        Objects.requireNonNull(job, "job");
        try {
            return Math.addExact(job.attempt(), 1);
        } catch (ArithmeticException invalidAttempt) {
            throw new IllegalArgumentException("query attempt cannot be represented by protocol version 1");
        }
    }

    @JsonPropertyOrder({"protocolVersion", "queryId", "attempt", "tenantId", "catalog", "database", "sql",
            "snapshot", "limits"})
    public record QueryRequest(
            String protocolVersion,
            UUID queryId,
            int attempt,
            String tenantId,
            String catalog,
            String database,
            String sql,
            Long snapshot,
            QueryLimits limits) {
    }

    @JsonPropertyOrder({"maxRows", "timeoutMillis", "maxSplits", "parallelism", "maxResultBytes"})
    public record QueryLimits(
            int maxRows, long timeoutMillis, int maxSplits, int parallelism, long maxResultBytes) {
    }

    @JsonPropertyOrder({"code", "message", "correlationId"})
    public record QueryError(String code, String message, String correlationId) {
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private static final class BoundedInputStream extends FilterInputStream {

        private final long maximum;
        private long consumed;

        private BoundedInputStream(InputStream input, long maximum) {
            super(input);
            this.maximum = maximum;
        }

        @Override
        public int read() throws IOException {
            int value = super.read();
            if (value >= 0) {
                counted(1);
            }
            return value;
        }

        @Override
        public int read(byte[] bytes, int offset, int length) throws IOException {
            int count = super.read(bytes, offset, length);
            if (count > 0) {
                counted(count);
            }
            return count;
        }

        private void counted(int count) throws IOException {
            consumed += count;
            if (consumed > maximum) {
                throw new IOException("query error response exceeded its limit");
            }
        }
    }
}
