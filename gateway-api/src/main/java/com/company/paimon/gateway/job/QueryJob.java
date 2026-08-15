package com.company.paimon.gateway.job;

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
        String crName,
        Instant createdAt,
        Instant updatedAt) {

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
        Objects.requireNonNull(createdAt, "createdAt");
        Objects.requireNonNull(updatedAt, "updatedAt");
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
                crName,
                createdAt,
                updatedAt);
    }
}
