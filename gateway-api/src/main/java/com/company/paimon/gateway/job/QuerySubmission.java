package com.company.paimon.gateway.job;

import java.util.Objects;
import java.util.UUID;

public record QuerySubmission(
        String tenantId,
        String requesterId,
        String intent,
        String policySnapshot,
        String idempotencyKey,
        String catalog,
        String schema,
        String sql,
        String exportFormat,
        String originalSql,
        UUID queryId,
        Integer maxRowsOverride,
        Long requestedSnapshot) {

    public QuerySubmission {
        requireText(tenantId, "tenantId");
        requireText(requesterId, "requesterId");
        requireText(intent, "intent");
        Objects.requireNonNull(policySnapshot, "policySnapshot");
        requireText(idempotencyKey, "idempotencyKey");
        requireText(catalog, "catalog");
        requireText(schema, "schema");
        requireText(sql, "sql");
        requireText(originalSql, "originalSql");
        exportFormat = normalizeExportFormat(exportFormat);
        if (maxRowsOverride != null && maxRowsOverride < 1) {
            throw new IllegalArgumentException("maxRowsOverride must be positive");
        }
        if (requestedSnapshot != null && requestedSnapshot < 1L) {
            throw new IllegalArgumentException("requestedSnapshot must be positive");
        }
    }

    public QuerySubmission(
            String tenantId,
            String requesterId,
            String intent,
            String policySnapshot,
            String idempotencyKey,
            String catalog,
            String schema,
            String sql,
            String exportFormat,
            String originalSql,
            UUID queryId,
            Integer maxRowsOverride) {
        this(tenantId, requesterId, intent, policySnapshot, idempotencyKey, catalog, schema, sql,
                exportFormat, originalSql, queryId, maxRowsOverride, null);
    }

    public QuerySubmission(
            String tenantId,
            String requesterId,
            String intent,
            String policySnapshot,
            String idempotencyKey,
            String catalog,
            String schema,
            String sql,
            String exportFormat,
            String originalSql) {
        this(tenantId, requesterId, intent, policySnapshot, idempotencyKey, catalog, schema, sql,
                exportFormat, originalSql, null, null);
    }

    public QuerySubmission(
            String tenantId,
            String requesterId,
            String intent,
            String policySnapshot,
            String idempotencyKey,
            String catalog,
            String schema,
            String sql,
            String exportFormat) {
        this(tenantId, requesterId, intent, policySnapshot, idempotencyKey, catalog, schema, sql, exportFormat, sql);
    }

    public QuerySubmission(
            String tenantId, String requesterId, String intent, String policySnapshot, String idempotencyKey,
            String catalog, String schema, String sql) {
        this(tenantId, requesterId, intent, policySnapshot, idempotencyKey, catalog, schema, sql, "CSV", sql);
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
