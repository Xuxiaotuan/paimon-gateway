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
    private final Map<QueryJobIdempotencyIdentity, ClaimedSubmission> idempotencyClaims = new HashMap<>();
    private final Map<QueryJobIdentity, Boolean> dispatchedJobs = new HashMap<>();

    public synchronized void save(QueryJob job) {
        jobs.put(QueryJobIdentity.from(job), job);
    }

    public synchronized SubmissionClaim claimSubmission(
            QueryJob candidate,
            String idempotencyKey,
            String originalSqlSha256) {
        Objects.requireNonNull(candidate, "candidate");
        Objects.requireNonNull(idempotencyKey, "idempotencyKey");
        QueryJobIdempotencyIdentity claimIdentity = new QueryJobIdempotencyIdentity(
                candidate.tenantId(), idempotencyKey);
        SubmissionIdentity submissionIdentity = SubmissionIdentity.from(candidate, originalSqlSha256);
        ClaimedSubmission existing = idempotencyClaims.get(claimIdentity);
        if (existing != null) {
            if (!existing.submissionIdentity().equals(submissionIdentity)) {
                throw new QuerySubmissionConflictException(
                        "Idempotency key is already bound to a different query submission");
            }
            return new SubmissionClaim(jobs.get(existing.jobIdentity()), false);
        }
        QueryJobIdentity jobIdentity = QueryJobIdentity.from(candidate);
        save(candidate);
        idempotencyClaims.put(claimIdentity, new ClaimedSubmission(jobIdentity, submissionIdentity));
        dispatchedJobs.put(jobIdentity, false);
        return new SubmissionClaim(candidate, true);
    }

    public synchronized boolean isDispatched(QueryJob job) {
        return Boolean.TRUE.equals(dispatchedJobs.get(QueryJobIdentity.from(job)));
    }

    public synchronized void markDispatched(QueryJob job) {
        QueryJobIdentity identity = QueryJobIdentity.from(job);
        if (!dispatchedJobs.containsKey(identity)) {
            throw new IllegalStateException("Query submission has not been claimed");
        }
        dispatchedJobs.put(identity, true);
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
            throw new InvalidQueryJobTransitionException("Query job status does not match transition source");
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

    public record SubmissionClaim(QueryJob job, boolean created) {
        public SubmissionClaim {
            Objects.requireNonNull(job, "job");
        }
    }

    private record ClaimedSubmission(QueryJobIdentity jobIdentity, SubmissionIdentity submissionIdentity) {
    }

    private record SubmissionIdentity(
            String requesterId,
            String intent,
            String policySnapshot,
            String catalog,
            String schema,
            String sql,
            String exportFormat,
            String originalSqlSha256) {

        private static SubmissionIdentity from(QueryJob job, String originalSqlSha256) {
            return new SubmissionIdentity(
                    job.requesterId(),
                    job.intent(),
                    job.policySnapshot(),
                    job.catalog(),
                    job.schema(),
                    job.sql(),
                    job.exportFormat(),
                    Objects.requireNonNull(originalSqlSha256, "originalSqlSha256"));
        }
    }
}
