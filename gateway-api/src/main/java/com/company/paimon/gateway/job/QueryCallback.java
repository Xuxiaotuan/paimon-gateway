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
        if ((resultPath == null) != (resultFormat == null || resultFormat.isBlank())) {
            throw new IllegalArgumentException("resultPath and resultFormat must be provided together");
        }
    }

    public QueryCallback(UUID queryId, int attempt, UUID eventId, QueryStatus status, String jobToken) {
        this(queryId, attempt, eventId, status, jobToken, null, null);
    }
}
