package com.company.paimon.gateway.job;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.execution.ExecutionBackend;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.UUID;

public final class InMemoryQueryJobTransitionStore implements QueryJobStore {

    private final Map<QueryJobIdentity, QueryJob> jobs = new HashMap<>();
    private final Map<QueryJobEventIdentity, QueryJobTransitionResult> events = new HashMap<>();
    private final Map<QueryJobIdempotencyIdentity, ClaimedSubmission> idempotencyClaims = new HashMap<>();
    private final Map<QueryJobIdentity, DispatchState> dispatches = new HashMap<>();
    private final Map<QueryJobIdentity, Instant> reconciliationAfter = new HashMap<>();
    private final Map<QueryJobIdentity, Instant> reconciliationLeases = new HashMap<>();
    private final Map<QueryJobIdentity, ExecutionLease> executionLeases = new HashMap<>();
    private final Clock databaseClock;

    public InMemoryQueryJobTransitionStore() {
        this(Clock.systemUTC());
    }

    public InMemoryQueryJobTransitionStore(Clock databaseClock) {
        this.databaseClock = Objects.requireNonNull(databaseClock, "databaseClock");
    }

    public synchronized void save(QueryJob job) {
        QueryJobIdentity identity = QueryJobIdentity.from(job);
        jobs.put(identity, job);
        reconciliationAfter.putIfAbsent(identity, job.updatedAt());
    }

    public synchronized SubmissionClaim claimSubmission(
            QueryJob candidate,
            String idempotencyKey,
            QueryAuditService.SqlFingerprint originalSql,
            SubmissionAudit audit) {
        Objects.requireNonNull(candidate, "candidate");
        Objects.requireNonNull(idempotencyKey, "idempotencyKey");
        Objects.requireNonNull(originalSql, "originalSql");
        Objects.requireNonNull(audit, "audit");
        QueryJobIdempotencyIdentity claimIdentity = new QueryJobIdempotencyIdentity(
                candidate.tenantId(), idempotencyKey);
        SubmissionIdentity submissionIdentity = SubmissionIdentity.from(candidate, originalSql.sha256());
        ClaimedSubmission existing = idempotencyClaims.get(claimIdentity);
        if (existing != null) {
            if (!existing.submissionIdentity().equals(submissionIdentity)) {
                throw new QuerySubmissionConflictException(
                        "Idempotency key is already bound to a different query submission");
            }
            QueryJob claimed = jobs.get(existing.jobIdentity());
            audit.record(claimed, originalSql);
            return new SubmissionClaim(claimed, false);
        }
        QueryJob submitted = candidate.withStatus(QueryStatus.SUBMITTED, candidate.updatedAt());
        QueryJobIdentity jobIdentity = QueryJobIdentity.from(candidate);
        save(submitted);
        idempotencyClaims.put(claimIdentity, new ClaimedSubmission(jobIdentity, submissionIdentity));
        dispatches.put(jobIdentity, DispatchState.PENDING);
        audit.record(submitted, originalSql);
        return new SubmissionClaim(submitted, true);
    }

    @Override
    public synchronized java.util.List<QueryJob> pendingDispatches(Instant now, int limit) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        return dispatches.entrySet().stream()
                .filter(entry -> entry.getValue() == DispatchState.PENDING)
                .limit(limit)
                .map(entry -> jobs.get(entry.getKey()))
                .toList();
    }

    @Override
    public synchronized java.util.List<QueryJob> pendingCancellations(Instant now, int limit) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        return dispatches.entrySet().stream()
                .filter(entry -> entry.getValue() == DispatchState.CANCEL_PENDING)
                .limit(limit)
                .map(entry -> jobs.get(entry.getKey()))
                .toList();
    }

    @Override
    public synchronized boolean claimDispatch(QueryJob job, Instant now, Instant leaseUntil) {
        QueryJobIdentity identity = QueryJobIdentity.from(job);
        if (dispatches.get(identity) != DispatchState.PENDING) {
            return false;
        }
        dispatches.put(identity, DispatchState.DISPATCHING);
        return true;
    }

    @Override
    public synchronized DispatchMarkResult markDispatched(
            QueryJob job, Instant dispatchedAt, Instant cancellationLeaseUntil) {
        QueryJobIdentity identity = QueryJobIdentity.from(job);
        DispatchState state = dispatches.get(identity);
        if (state == DispatchState.CANCELLED) {
            dispatches.put(identity, DispatchState.CANCELLING);
            return DispatchMarkResult.CANCEL_PENDING;
        }
        if (state == DispatchState.CANCEL_PENDING) {
            dispatches.put(identity, DispatchState.CANCELLING);
            return DispatchMarkResult.CANCEL_PENDING;
        }
        if (state != DispatchState.DISPATCHING) {
            throw new IllegalStateException("Query dispatch claim is no longer held");
        }
        dispatches.put(identity, DispatchState.DISPATCHED);
        return DispatchMarkResult.DISPATCHED;
    }

    @Override
    public synchronized void releaseDispatch(QueryJob job, Instant updatedAt, Instant nextAttemptAt) {
        QueryJobIdentity identity = QueryJobIdentity.from(job);
        if (dispatches.get(identity) == DispatchState.DISPATCHING) {
            dispatches.put(identity, DispatchState.PENDING);
        }
    }

    @Override
    public synchronized CancellationClaimResult claimCancellation(
            QueryJob job, QueryJobStateMachine stateMachine, Instant cancelledAt) {
        Objects.requireNonNull(stateMachine, "stateMachine");
        Objects.requireNonNull(cancelledAt, "cancelledAt");
        QueryJobIdentity identity = QueryJobIdentity.from(job);
        QueryJob current = find(job.queryId(), job.attempt());
        if (current.status().isTerminal()) {
            return CancellationClaimResult.TERMINAL;
        }
        QueryStatus cancelled = stateMachine.transition(current.status(), QueryStatus.CANCELLED);
        QueryJob updated = current.withStatus(cancelled, cancelledAt);
        jobs.put(identity, updated);
        events.put(new QueryJobEventIdentity(current.queryId(), current.attempt(), cancellationEventId(current)),
                new QueryJobTransitionResult(updated, true));
        dispatches.put(identity, DispatchState.CANCEL_PENDING);
        return CancellationClaimResult.CLAIMED;
    }

    @Override
    public synchronized boolean claimCancellation(QueryJob job, Instant now, Instant leaseUntil) {
        QueryJobIdentity identity = QueryJobIdentity.from(job);
        if (dispatches.get(identity) != DispatchState.CANCEL_PENDING) {
            return false;
        }
        dispatches.put(identity, DispatchState.CANCELLING);
        return true;
    }

    @Override
    public synchronized void completeCancellation(QueryJob job, Instant cancelledAt) {
        QueryJobIdentity identity = QueryJobIdentity.from(job);
        DispatchState state = dispatches.get(identity);
        if (state == DispatchState.CANCEL_PENDING || state == DispatchState.CANCELLING) {
            dispatches.put(identity, DispatchState.CANCELLED);
        }
    }

    @Override
    public synchronized void releaseCancellation(QueryJob job, Instant updatedAt, Instant nextAttemptAt) {
        QueryJobIdentity identity = QueryJobIdentity.from(job);
        if (dispatches.get(identity) == DispatchState.CANCELLING) {
            dispatches.put(identity, DispatchState.CANCEL_PENDING);
        }
    }

    public synchronized QueryJob find(UUID queryId, int attempt) {
        QueryJob job = jobs.get(new QueryJobIdentity(queryId, attempt));
        if (job == null) {
            throw new NoSuchElementException("Query job not found: " + queryId + "/" + attempt);
        }
        return job;
    }

    @Override
    public synchronized List<QueryJob> listOwned(String tenantId, String requesterId, int limit) {
        if (limit <= 0 || limit > 500) {
            throw new IllegalArgumentException("limit must be between 1 and 500");
        }
        return jobs.values().stream()
                .filter(job -> job.tenantId().equals(tenantId))
                .filter(job -> job.requesterId().equals(requesterId))
                .filter(job -> !"RUNTIME_METADATA".equals(job.intent()))
                .sorted(Comparator.comparing(QueryJob::updatedAt).reversed()
                        .thenComparing(QueryJob::queryId)
                        .thenComparingInt(QueryJob::attempt))
                .limit(limit)
                .toList();
    }

    @Override
    public synchronized QueryJob findOwned(
            UUID queryId, int attempt, String tenantId, String requesterId) {
        QueryJob job = find(queryId, attempt);
        if (!job.tenantId().equals(tenantId)
                || !job.requesterId().equals(requesterId)
                || "RUNTIME_METADATA".equals(job.intent())) {
            throw new NoSuchElementException("Query job was not found");
        }
        return job;
    }

    @Override
    public synchronized List<QueryJob> claimReconciliation(
            ExecutionBackend backend, Instant now, Instant leaseUntil, int limit) {
        Objects.requireNonNull(backend, "backend");
        Objects.requireNonNull(now, "now");
        Objects.requireNonNull(leaseUntil, "leaseUntil");
        if (!leaseUntil.isAfter(now)) {
            throw new IllegalArgumentException("leaseUntil must be after now");
        }
        if (limit <= 0 || limit > 500) {
            throw new IllegalArgumentException("limit must be between 1 and 500");
        }
        List<QueryJob> claimed = jobs.entrySet().stream()
                .filter(entry -> entry.getValue().executionBackend() == backend)
                .filter(entry -> entry.getValue().status() == QueryStatus.SUBMITTED
                        || entry.getValue().status() == QueryStatus.RUNNING)
                .filter(entry -> !reconciliationAfter.get(entry.getKey()).isAfter(now))
                .filter(entry -> reconciliationLeases.get(entry.getKey()) == null
                        || !reconciliationLeases.get(entry.getKey()).isAfter(now))
                .sorted(Comparator.comparing((Map.Entry<QueryJobIdentity, QueryJob> entry) ->
                                reconciliationAfter.get(entry.getKey()))
                        .thenComparing(entry -> entry.getValue().updatedAt())
                        .thenComparing(entry -> entry.getValue().queryId())
                        .thenComparingInt(entry -> entry.getValue().attempt()))
                .limit(limit)
                .map(Map.Entry::getValue)
                .toList();
        claimed.forEach(job -> reconciliationLeases.put(QueryJobIdentity.from(job), leaseUntil));
        return claimed;
    }

    @Override
    public synchronized void deferReconciliation(QueryJob job, Instant nextAttemptAt) {
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(nextAttemptAt, "nextAttemptAt");
        QueryJobIdentity identity = QueryJobIdentity.from(job);
        QueryJob current = jobs.get(identity);
        if (current != null && (current.status() == QueryStatus.SUBMITTED || current.status() == QueryStatus.RUNNING)) {
            reconciliationAfter.put(identity, nextAttemptAt);
            reconciliationLeases.remove(identity);
        }
    }

    @Override
    public synchronized boolean claimExecutionLease(QueryJob job, String owner, Duration leaseDuration) {
        Objects.requireNonNull(job, "job");
        requireOwner(owner);
        requirePositiveDuration(leaseDuration);
        QueryJobIdentity identity = QueryJobIdentity.from(job);
        QueryJob current = jobs.get(identity);
        if (current == null || current.executionBackend() != job.executionBackend()
                || (current.status() != QueryStatus.SUBMITTED && current.status() != QueryStatus.RUNNING)) {
            return false;
        }
        Instant now = databaseClock.instant();
        ExecutionLease lease = executionLeases.get(identity);
        if (lease != null && (lease.owner().equals(owner) || lease.leaseUntil().isAfter(now))) {
            return false;
        }
        executionLeases.put(identity, new ExecutionLease(owner, now.plus(leaseDuration)));
        return true;
    }

    @Override
    public synchronized boolean renewExecutionLease(QueryJob job, String owner, Duration leaseDuration) {
        Objects.requireNonNull(job, "job");
        requireOwner(owner);
        requirePositiveDuration(leaseDuration);
        QueryJobIdentity identity = QueryJobIdentity.from(job);
        QueryJob current = jobs.get(identity);
        ExecutionLease lease = executionLeases.get(identity);
        Instant now = databaseClock.instant();
        if (current == null || (current.status() != QueryStatus.SUBMITTED && current.status() != QueryStatus.RUNNING)
                || lease == null || !lease.owner().equals(owner) || !lease.leaseUntil().isAfter(now)) {
            return false;
        }
        executionLeases.put(identity, new ExecutionLease(owner, now.plus(leaseDuration)));
        return true;
    }

    @Override
    public synchronized boolean lockValidExecutionLease(QueryJob job, String owner) {
        Objects.requireNonNull(job, "job");
        requireOwner(owner);
        QueryJob current = jobs.get(QueryJobIdentity.from(job));
        ExecutionLease lease = executionLeases.get(QueryJobIdentity.from(job));
        return current != null
                && current.executionBackend() == job.executionBackend()
                && lease != null
                && lease.owner().equals(owner)
                && lease.leaseUntil().isAfter(databaseClock.instant());
    }

    @Override
    public synchronized void releaseExecutionLease(QueryJob job, String owner) {
        Objects.requireNonNull(job, "job");
        requireOwner(owner);
        QueryJobIdentity identity = QueryJobIdentity.from(job);
        ExecutionLease lease = executionLeases.get(identity);
        if (lease != null && lease.owner().equals(owner)) {
            executionLeases.remove(identity);
        }
    }

    @Override
    public synchronized void expireExecutionLease(QueryJob job, String owner) {
        Objects.requireNonNull(job, "job");
        requireOwner(owner);
        QueryJobIdentity identity = QueryJobIdentity.from(job);
        ExecutionLease lease = executionLeases.get(identity);
        if (lease != null && lease.owner().equals(owner)) {
            executionLeases.put(identity, new ExecutionLease(owner, databaseClock.instant()));
        }
    }

    @Override
    public synchronized List<QueryJob> claimExpiredExecutionLeases(
            ExecutionBackend backend, String owner, Duration leaseDuration, int limit) {
        Objects.requireNonNull(backend, "backend");
        requireOwner(owner);
        requirePositiveDuration(leaseDuration);
        if (limit <= 0 || limit > 500) {
            throw new IllegalArgumentException("limit must be between 1 and 500");
        }
        Instant now = databaseClock.instant();
        List<QueryJob> claimed = executionLeases.entrySet().stream()
                .filter(entry -> !entry.getValue().leaseUntil().isAfter(now))
                .filter(entry -> !entry.getValue().owner().equals(owner))
                .filter(entry -> {
                    QueryJob current = jobs.get(entry.getKey());
                    return current != null && current.executionBackend() == backend
                            && (current.status() == QueryStatus.SUBMITTED
                            || current.status() == QueryStatus.RUNNING);
                })
                .sorted(Comparator.comparing((Map.Entry<QueryJobIdentity, ExecutionLease> entry) ->
                                entry.getValue().leaseUntil())
                        .thenComparing(entry -> entry.getKey().queryId())
                        .thenComparingInt(entry -> entry.getKey().attempt()))
                .limit(limit)
                .map(entry -> jobs.get(entry.getKey()))
                .toList();
        claimed.forEach(job -> executionLeases.put(
                QueryJobIdentity.from(job), new ExecutionLease(owner, now.plus(leaseDuration))));
        return claimed;
    }

    @Override
    public synchronized boolean hasActiveExecutionJobs(ExecutionBackend backend) {
        Objects.requireNonNull(backend, "backend");
        return jobs.values().stream().anyMatch(job -> job.executionBackend() == backend
                && (job.status() == QueryStatus.SUBMITTED || job.status() == QueryStatus.RUNNING));
    }

    @Override
    public synchronized boolean hasOwnerlessActiveExecutionJobs(ExecutionBackend backend) {
        Objects.requireNonNull(backend, "backend");
        return jobs.entrySet().stream().anyMatch(entry -> entry.getValue().executionBackend() == backend
                && (entry.getValue().status() == QueryStatus.SUBMITTED
                || entry.getValue().status() == QueryStatus.RUNNING)
                && !executionLeases.containsKey(entry.getKey()));
    }

    private static void requireOwner(String owner) {
        if (owner == null || owner.isBlank()) {
            throw new IllegalArgumentException("owner must not be blank");
        }
    }

    private static void requirePositiveDuration(Duration leaseDuration) {
        Objects.requireNonNull(leaseDuration, "leaseDuration");
        if (leaseDuration.isZero() || leaseDuration.isNegative()) {
            throw new IllegalArgumentException("leaseDuration must be positive");
        }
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
            throw new InvalidQueryJobTransitionException(
                    "Query job status does not match transition source", job.status());
        }

        QueryJob updatedJob = job.withStatus(
                stateMachine.transition(transition.fromStatus(), transition.toStatus()),
                updatedAt);
        QueryJobTransitionResult result = new QueryJobTransitionResult(updatedJob, true);
        jobs.put(jobIdentity, updatedJob);
        events.put(eventIdentity, result);
        return result;
    }

    @Override
    public synchronized QueryJobTransitionResult claimAndApplyTerminal(
            UUID queryId,
            int attempt,
            UUID terminalEventId,
            QueryStatus terminalStatus,
            UUID syntheticRunningEventId,
            QueryJobStateMachine stateMachine,
            Instant updatedAt) {
        Objects.requireNonNull(queryId, "queryId");
        Objects.requireNonNull(terminalEventId, "terminalEventId");
        Objects.requireNonNull(terminalStatus, "terminalStatus");
        Objects.requireNonNull(syntheticRunningEventId, "syntheticRunningEventId");
        Objects.requireNonNull(stateMachine, "stateMachine");
        Objects.requireNonNull(updatedAt, "updatedAt");
        QueryJobIdentity jobIdentity = new QueryJobIdentity(queryId, attempt);
        QueryJob current = find(queryId, attempt);
        QueryJobEventIdentity terminalIdentity = new QueryJobEventIdentity(queryId, attempt, terminalEventId);
        if (events.containsKey(terminalIdentity) || current.status().isTerminal()) {
            return new QueryJobTransitionResult(current, false);
        }

        QueryJob running = current;
        QueryJobEventIdentity runningIdentity = new QueryJobEventIdentity(queryId, attempt, syntheticRunningEventId);
        if (current.status() == QueryStatus.SUBMITTED) {
            QueryStatus runningStatus = stateMachine.transition(QueryStatus.SUBMITTED, QueryStatus.RUNNING);
            running = current.withStatus(runningStatus, updatedAt);
        } else if (current.status() != QueryStatus.RUNNING) {
            throw new InvalidQueryJobTransitionException(
                    "Query job cannot accept a terminal runtime observation", current.status());
        }
        QueryStatus next = stateMachine.transition(QueryStatus.RUNNING, terminalStatus);
        QueryJob terminal = running.withStatus(next, updatedAt);
        if (current.status() == QueryStatus.SUBMITTED) {
            events.put(runningIdentity, new QueryJobTransitionResult(running, true));
        }
        events.put(terminalIdentity, new QueryJobTransitionResult(terminal, true));
        jobs.put(jobIdentity, terminal);
        return new QueryJobTransitionResult(terminal, true);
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

    private static UUID cancellationEventId(QueryJob job) {
        return UUID.nameUUIDFromBytes((job.queryId() + ":" + job.attempt() + ":CANCELLED")
                .getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private record ClaimedSubmission(QueryJobIdentity jobIdentity, SubmissionIdentity submissionIdentity) {
    }

    private record ExecutionLease(String owner, Instant leaseUntil) {
    }

    private enum DispatchState {
        PENDING,
        DISPATCHING,
        DISPATCHED,
        CANCEL_PENDING,
        CANCELLING,
        CANCELLED
    }

    private record SubmissionIdentity(
            String requesterId,
            String intent,
            String policySnapshot,
            String catalog,
            String schema,
            String sql,
            String exportFormat,
            Integer maxRowsOverride,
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
                    job.maxRowsOverride(),
                    Objects.requireNonNull(originalSqlSha256, "originalSqlSha256"));
        }
    }
}
