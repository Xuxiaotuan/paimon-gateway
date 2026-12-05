package com.company.paimon.gateway.job;

import java.util.Objects;
import java.util.UUID;

public record QueryJobTransition(
        UUID queryId,
        int attempt,
        UUID eventId,
        QueryStatus fromStatus,
        QueryStatus toStatus) {

    public QueryJobTransition {
        Objects.requireNonNull(queryId, "queryId");
        if (attempt < 0) {
            throw new IllegalArgumentException("attempt must not be negative");
        }
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(fromStatus, "fromStatus");
        Objects.requireNonNull(toStatus, "toStatus");
    }
}
