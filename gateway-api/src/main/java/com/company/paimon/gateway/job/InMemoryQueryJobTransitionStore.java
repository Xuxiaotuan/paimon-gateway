package com.company.paimon.gateway.job;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.UUID;

public final class InMemoryQueryJobTransitionStore implements QueryJobTransitionStore {

    private final Map<QueryJobIdentity, QueryJob> jobs = new HashMap<>();
    private final Map<QueryJobEventIdentity, QueryJobTransitionResult> events = new HashMap<>();
    private final Map<QueryJobIdempotencyIdentity, QueryJobIdentity> idempotencyKeys = new HashMap<>();

    public synchronized void save(QueryJob job) {
        jobs.put(QueryJobIdentity.from(job), job);
    }

    public synchronized QueryJob findByIdempotencyKey(String tenantId, String idempotencyKey) {
        QueryJobIdentity identity = idempotencyKeys.get(new QueryJobIdempotencyIdentity(tenantId, idempotencyKey));
        return identity == null ? null : jobs.get(identity);
    }

    public synchronized void save(QueryJob job, String idempotencyKey) {
        save(job);
        idempotencyKeys.put(new QueryJobIdempotencyIdentity(job.tenantId(), idempotencyKey), QueryJobIdentity.from(job));
    }

    public synchronized QueryJob find(UUID queryId, int attempt) {
        QueryJob job = jobs.get(new QueryJobIdentity(queryId, attempt));
        if (job == null) {
            throw new NoSuchElementException("Query job not found: " + queryId + "/" + attempt);
        }
        return job;
    }

    @Override
    public synchronized QueryJobTransitionResult claimAndApply(
            QueryJobTransition transition,
            QueryJobStateMachine stateMachine,
            Instant updatedAt) {
        Objects.requireNonNull(transition, "transition");
        Objects.requireNonNull(stateMachine, "stateMachine");
        Objects.requireNonNull(updatedAt, "updatedAt");

        QueryJobEventIdentity eventIdentity = QueryJobEventIdentity.from(transition);
        QueryJobTransitionResult existingResult = events.get(eventIdentity);
        if (existingResult != null) {
            return new QueryJobTransitionResult(existingResult.job(), false);
        }

        QueryJobIdentity jobIdentity = QueryJobIdentity.from(transition);
        QueryJob job = find(transition.queryId(), transition.attempt());
        if (job.status() != transition.fromStatus()) {
            throw new IllegalStateException("Query job status does not match transition source");
        }

        QueryJob updatedJob = job.withStatus(
                stateMachine.transition(transition.fromStatus(), transition.toStatus()),
                updatedAt);
        QueryJobTransitionResult result = new QueryJobTransitionResult(updatedJob, true);
        jobs.put(jobIdentity, updatedJob);
        events.put(eventIdentity, result);
        return result;
    }

    private record QueryJobIdentity(UUID queryId, int attempt) {
        private static QueryJobIdentity from(QueryJob job) {
            return new QueryJobIdentity(job.queryId(), job.attempt());
        }

        private static QueryJobIdentity from(QueryJobTransition transition) {
            return new QueryJobIdentity(transition.queryId(), transition.attempt());
        }
    }

    private record QueryJobEventIdentity(UUID queryId, int attempt, UUID eventId) {
        private static QueryJobEventIdentity from(QueryJobTransition transition) {
            return new QueryJobEventIdentity(transition.queryId(), transition.attempt(), transition.eventId());
        }
    }

    private record QueryJobIdempotencyIdentity(String tenantId, String idempotencyKey) {
    }
}
