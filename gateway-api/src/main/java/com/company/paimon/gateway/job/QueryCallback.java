package com.company.paimon.gateway.job;

import java.net.URI;
import java.util.Objects;
import java.util.UUID;

public record QueryCallback(
        UUID queryId,
        int attempt,
        UUID eventId,
        QueryStatus status,
        String jobToken,
        URI resultPath,
        String resultFormat) {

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
        boolean hasResultPath = resultPath != null;
        boolean hasResultFormat = resultFormat != null && !resultFormat.isBlank();
        if (status == QueryStatus.FINISHED && (!hasResultPath || !hasResultFormat)) {
            throw new IllegalArgumentException("FINISHED callback requires resultPath and resultFormat");
        }
        if (status != QueryStatus.FINISHED && (hasResultPath || resultFormat != null)) {
            throw new IllegalArgumentException("Only FINISHED callbacks may include resultPath and resultFormat");
        }
    }

    public QueryCallback(UUID queryId, int attempt, UUID eventId, QueryStatus status, String jobToken) {
        this(queryId, attempt, eventId, status, jobToken, null, null);
    }
}
