package com.company.paimon.gateway.result;

import java.net.URI;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

public interface QueryResultRepository {

    ResultRecord save(ResultRecord result);

    Optional<ResultRecord> findCurrent(UUID queryId, int attempt, Instant now);

    Set<ResultKey> findCurrent(Set<ResultKey> queries, Instant now);

    void revoke(UUID queryId, int attempt, Instant revokedAt);

    record ResultRecord(
            UUID queryId,
            int attempt,
            String tenantId,
            String requesterId,
            String format,
            URI resultUri,
            long size,
            String checksum,
            Instant expiresAt,
            Instant createdAt) {
    }

    record ResultKey(UUID queryId, int attempt) {
        public ResultKey {
            Objects.requireNonNull(queryId, "queryId");
            if (attempt < 0) {
                throw new IllegalArgumentException("attempt must not be negative");
            }
        }
    }
}
