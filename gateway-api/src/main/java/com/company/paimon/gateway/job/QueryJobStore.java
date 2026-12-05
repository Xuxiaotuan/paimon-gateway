package com.company.paimon.gateway.job;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.execution.ExecutionBackend;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

public interface QueryJobStore extends QueryJobTransitionStore {

    SubmissionClaim claimSubmission(
            QueryJob candidate,
            String idempotencyKey,
            QueryAuditService.SqlFingerprint originalSql,
            SubmissionAudit audit);

    QueryJob find(UUID queryId, int attempt);

    List<QueryJob> listOwned(String tenantId, String requesterId, int limit);

    QueryJob findOwned(UUID queryId, int attempt, String tenantId, String requesterId);

    List<QueryJob> claimReconciliation(ExecutionBackend backend, Instant now, Instant leaseUntil, int limit);

    void deferReconciliation(QueryJob job, Instant nextAttemptAt);

    boolean claimExecutionLease(QueryJob job, String owner, Duration leaseDuration);

    boolean renewExecutionLease(QueryJob job, String owner, Duration leaseDuration);

    boolean lockValidExecutionLease(QueryJob job, String owner);

    void releaseExecutionLease(QueryJob job, String owner);

    void expireExecutionLease(QueryJob job, String owner);

    List<QueryJob> claimExpiredExecutionLeases(
            ExecutionBackend backend, String owner, Duration leaseDuration, int limit);

    boolean hasActiveExecutionJobs(ExecutionBackend backend);

    boolean hasOwnerlessActiveExecutionJobs(ExecutionBackend backend);

    List<QueryJob> pendingDispatches(Instant now, int limit);

    List<QueryJob> pendingCancellations(Instant now, int limit);

    boolean claimDispatch(QueryJob job, Instant now, Instant leaseUntil);

    DispatchMarkResult markDispatched(QueryJob job, Instant dispatchedAt, Instant cancellationLeaseUntil);

    void releaseDispatch(QueryJob job, Instant updatedAt, Instant nextAttemptAt);

    CancellationClaimResult claimCancellation(
            QueryJob job, QueryJobStateMachine stateMachine, Instant cancelledAt);

    boolean claimCancellation(QueryJob job, Instant now, Instant leaseUntil);

    void completeCancellation(QueryJob job, Instant cancelledAt);

    void releaseCancellation(QueryJob job, Instant updatedAt, Instant nextAttemptAt);

    enum DispatchMarkResult {
        DISPATCHED,
        CANCEL_PENDING
    }

    enum CancellationClaimResult {
        CLAIMED,
        TERMINAL
    }

    record SubmissionClaim(QueryJob job, boolean created) {
        public SubmissionClaim {
            Objects.requireNonNull(job, "job");
        }
    }

    @FunctionalInterface
    interface SubmissionAudit {
        void record(QueryJob job, QueryAuditService.SqlFingerprint originalSql);
    }
}
