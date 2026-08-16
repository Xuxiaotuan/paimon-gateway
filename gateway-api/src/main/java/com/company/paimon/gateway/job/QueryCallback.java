package com.company.paimon.gateway.job;

import java.util.Objects;
import java.util.UUID;

public record QueryCallback(UUID queryId, int attempt, UUID eventId, QueryStatus status, String jobToken) {

    public QueryCallback {
        Objects.requireNonNull(queryId, "queryId");
        if (attempt < 0) {
            throw new IllegalArgumentException("attempt must not be negative");
        }
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(status, "status");
        if (jobToken == null || jobToken.isBlank()) {
            throw new IllegalArgumentException("jobToken must not be blank");
        }
    }
}
