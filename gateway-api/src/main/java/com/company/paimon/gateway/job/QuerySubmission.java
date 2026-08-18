package com.company.paimon.gateway.job;

import java.util.Objects;

public record QuerySubmission(
        String tenantId,
        String requesterId,
        String intent,
        String policySnapshot,
        String idempotencyKey,
        String catalog,
        String schema,
        String sql) {

    public QuerySubmission {
        requireText(tenantId, "tenantId");
        requireText(requesterId, "requesterId");
        requireText(intent, "intent");
        Objects.requireNonNull(policySnapshot, "policySnapshot");
        requireText(idempotencyKey, "idempotencyKey");
        requireText(catalog, "catalog");
        requireText(schema, "schema");
        requireText(sql, "sql");
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }
}
