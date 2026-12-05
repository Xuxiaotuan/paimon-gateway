package com.company.paimon.gateway.execution;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.job.JobTokenService;
import com.company.paimon.gateway.job.QueryCallback;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryJobStore;
import com.company.paimon.gateway.job.QueryJobTransition;
import com.company.paimon.gateway.job.QueryJobTransitionResult;
import com.company.paimon.gateway.job.QueryJobTransitionService;
import com.company.paimon.gateway.job.QueryStatus;
import com.company.paimon.gateway.result.ResultAccessService;
import org.springframework.transaction.support.TransactionOperations;

import java.util.Objects;

/** Applies authenticated runtime execution events within their existing transaction boundary. */
public final class QueryExecutionEventService {

    private final QueryJobStore store;
    private final QueryJobTransitionService transitions;
    private final JobTokenService jobTokens;
    private final ResultAccessService resultAccess;
    private final CallbackAudit audit;
    private final TransactionOperations transactions;

    public QueryExecutionEventService(
            QueryJobStore store,
            QueryJobTransitionService transitions,
            JobTokenService jobTokens,
            ResultAccessService resultAccess,
            QueryAuditService audit,
            TransactionOperations transactions) {
        this(store, transitions, jobTokens, resultAccess, Objects.requireNonNull(audit, "audit")::recordCallback,
                transactions);
    }

    public static QueryExecutionEventService withoutAudit(
            QueryJobStore store,
            QueryJobTransitionService transitions,
            JobTokenService jobTokens,
            ResultAccessService resultAccess,
            TransactionOperations transactions) {
        return new QueryExecutionEventService(
                store, transitions, jobTokens, resultAccess, (job, callback, applied) -> {
                }, transactions);
    }

    private QueryExecutionEventService(
            QueryJobStore store,
            QueryJobTransitionService transitions,
            JobTokenService jobTokens,
            ResultAccessService resultAccess,
            CallbackAudit audit,
            TransactionOperations transactions) {
        this.store = Objects.requireNonNull(store, "store");
        this.transitions = Objects.requireNonNull(transitions, "transitions");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.resultAccess = resultAccess;
        this.audit = Objects.requireNonNull(audit, "audit");
        this.transactions = Objects.requireNonNull(transactions, "transactions");
    }

    public QueryJobTransitionResult apply(QueryCallback callback) {
        Objects.requireNonNull(callback, "callback");
        return Objects.requireNonNull(
                transactions.execute(ignored -> applyWithinTransaction(callback)),
                "callback transaction result");
    }

    public OwnedQueryExecutionEventResult applyOwned(QueryCallback callback, String executionOwner) {
        Objects.requireNonNull(callback, "callback");
        if (executionOwner == null || executionOwner.isBlank()) {
            throw new IllegalArgumentException("executionOwner must not be blank");
        }
        return Objects.requireNonNull(
                transactions.execute(ignored -> applyOwnedWithinTransaction(callback, executionOwner)),
                "owned callback transaction result");
    }

    private QueryJobTransitionResult applyWithinTransaction(QueryCallback callback) {
        QueryJob job = store.find(callback.queryId(), callback.attempt());
        verifyToken(job, callback);
        return applyAuthorized(job, callback);
    }

    private OwnedQueryExecutionEventResult applyOwnedWithinTransaction(
            QueryCallback callback, String executionOwner) {
        QueryJob job = store.find(callback.queryId(), callback.attempt());
        verifyToken(job, callback);
        if (!store.lockValidExecutionLease(job, executionOwner)) {
            return OwnedQueryExecutionEventResult.lostOwnership();
        }
        QueryJobTransitionResult result = applyAuthorized(job, callback);
        if (isRuntimeTerminal(callback.status())) {
            store.releaseExecutionLease(job, executionOwner);
        }
        return OwnedQueryExecutionEventResult.owned(result);
    }

    private QueryJobTransitionResult applyAuthorized(QueryJob job, QueryCallback callback) {
        QueryJobTransitionResult result = isRuntimeTerminal(callback.status())
                ? transitions.transitionTerminal(
                        callback.queryId(), callback.attempt(), callback.eventId(), callback.status())
                : transitions.transition(new QueryJobTransition(
                        callback.queryId(), callback.attempt(), callback.eventId(), job.status(), callback.status()));
        audit.record(result.job(), callback, result.applied());
        if (callback.status() == QueryStatus.FINISHED && result.job().status() == QueryStatus.FINISHED) {
            if (resultAccess == null) {
                throw new IllegalStateException("Result access service is not configured");
            }
            resultAccess.recordCompleted(result.job(), callback.resultPath(), callback.resultFormat());
        }
        return result;
    }

    private void verifyToken(QueryJob job, QueryCallback callback) {
        if (!jobTokens.verifies(job, callback.jobToken())) {
            throw new SecurityException("Invalid job token");
        }
    }

    private static boolean isRuntimeTerminal(QueryStatus status) {
        return status == QueryStatus.FINISHED
                || status == QueryStatus.FAILED
                || status == QueryStatus.CANCELLED
                || status == QueryStatus.TIMEOUT;
    }

    @FunctionalInterface
    private interface CallbackAudit {
        void record(QueryJob job, QueryCallback callback, boolean applied);
    }
}
