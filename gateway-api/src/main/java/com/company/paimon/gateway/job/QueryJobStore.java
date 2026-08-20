package com.company.paimon.gateway.job;

import com.company.paimon.gateway.audit.QueryAuditService;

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

    List<QueryJob> claimReconciliation(Instant now, Instant leaseUntil, int limit);

    void deferReconciliation(QueryJob job, Instant nextAttemptAt);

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
