package com.company.paimon.gateway.job;

import com.company.paimon.gateway.execution.ExecutionBackend;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record QueryJob(
        UUID queryId,
        int attempt,
        QueryStatus status,
        String intent,
        String requesterId,
        String tenantId,
        String policySnapshot,
        String catalog,
        String schema,
        String sql,
        String crName,
        Instant createdAt,
        Instant updatedAt,
        String exportFormat,
        Integer maxRowsOverride,
        ExecutionBackend executionBackend,
        Long requestedSnapshot) {

    public QueryJob {
        Objects.requireNonNull(queryId, "queryId");
        if (attempt < 0) {
            throw new IllegalArgumentException("attempt must not be negative");
        }
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(intent, "intent");
        Objects.requireNonNull(requesterId, "requesterId");
        Objects.requireNonNull(tenantId, "tenantId");
        Objects.requireNonNull(policySnapshot, "policySnapshot");
        requireText(catalog, "catalog");
        requireText(schema, "schema");
        requireText(sql, "sql");
        Objects.requireNonNull(createdAt, "createdAt");
        Objects.requireNonNull(updatedAt, "updatedAt");
        Objects.requireNonNull(executionBackend, "executionBackend");
        exportFormat = normalizeExportFormat(exportFormat);
        if (maxRowsOverride != null && maxRowsOverride < 1) {
            throw new IllegalArgumentException("maxRowsOverride must be positive");
        }
        if (requestedSnapshot != null && requestedSnapshot < 1L) {
            throw new IllegalArgumentException("requestedSnapshot must be positive");
        }
    }

    public QueryJob(
            UUID queryId,
            int attempt,
            QueryStatus status,
            String intent,
            String requesterId,
            String tenantId,
            String policySnapshot,
            String catalog,
            String schema,
            String sql,
            String crName,
            Instant createdAt,
            Instant updatedAt,
            String exportFormat,
            Integer maxRowsOverride,
            ExecutionBackend executionBackend) {
        this(queryId, attempt, status, intent, requesterId, tenantId, policySnapshot, catalog, schema, sql,
                crName, createdAt, updatedAt, exportFormat, maxRowsOverride, executionBackend, null);
    }

    public QueryJob(
            UUID queryId,
            int attempt,
            QueryStatus status,
            String intent,
            String requesterId,
            String tenantId,
            String policySnapshot,
            String catalog,
            String schema,
            String sql,
            String crName,
            Instant createdAt,
            Instant updatedAt,
            String exportFormat,
            Integer maxRowsOverride) {
        this(queryId, attempt, status, intent, requesterId, tenantId, policySnapshot, catalog, schema, sql,
                crName, createdAt, updatedAt, exportFormat, maxRowsOverride, ExecutionBackend.FLINK);
    }

    public QueryJob(
            UUID queryId,
            int attempt,
            QueryStatus status,
            String intent,
            String requesterId,
            String tenantId,
            String policySnapshot,
            String catalog,
            String schema,
            String sql,
            String crName,
            Instant createdAt,
            Instant updatedAt,
            String exportFormat) {
        this(queryId, attempt, status, intent, requesterId, tenantId, policySnapshot, catalog, schema, sql,
                crName, createdAt, updatedAt, exportFormat, null);
    }

    public QueryJob(
            UUID queryId, int attempt, QueryStatus status, String intent, String requesterId, String tenantId,
            String policySnapshot, String catalog, String schema, String sql, String crName,
            Instant createdAt, Instant updatedAt) {
        this(queryId, attempt, status, intent, requesterId, tenantId, policySnapshot, catalog, schema, sql,
                crName, createdAt, updatedAt, "CSV");
    }

    public QueryJob withStatus(QueryStatus status, Instant updatedAt) {
        return new QueryJob(
                queryId,
                attempt,
                status,
                intent,
                requesterId,
                tenantId,
                policySnapshot,
                catalog,
                schema,
                sql,
                crName,
                createdAt,
                updatedAt,
                exportFormat,
                maxRowsOverride,
                executionBackend,
                requestedSnapshot);
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }

    private static String normalizeExportFormat(String value) {
        String normalized = value == null || value.isBlank() ? "CSV" : value.toUpperCase(java.util.Locale.ROOT);
        if (!normalized.equals("CSV") && !normalized.equals("PARQUET")) {
            throw new IllegalArgumentException("exportFormat must be CSV or PARQUET");
        }
        return normalized;
    }
}
