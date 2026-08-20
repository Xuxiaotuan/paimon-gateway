package com.company.paimon.gateway.job;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.result.ResultPathFactory;
import com.company.paimon.gateway.flink.FlinkJobGateway;
import com.company.paimon.gateway.result.ResultAccessService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionOperations;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import static com.company.paimon.gateway.job.QueryStatus.ANALYZING;

public final class QuerySubmissionService {

    private static final Logger LOG = LoggerFactory.getLogger(QuerySubmissionService.class);
    private static final Duration DISPATCH_LEASE = Duration.ofSeconds(30);
    private static final Duration DISPATCH_RETRY_DELAY = Duration.ofSeconds(5);

    private final QueryJobStore store;
    private final QueryJobStateMachine stateMachine;
    private final QueryJobTransitionService transitions;
    private final FlinkJobGateway flinkJobGateway;
    private final ResultPathFactory resultPaths;
    private final JobTokenService jobTokens;
    private final Clock clock;
    private final RuntimeDescriptorSettings runtimeDescriptorSettings;
    private final ResultAccessService resultAccess;
    private final SubmissionAudit submissionAudit;
    private final CallbackAudit callbackAudit;
    private final TransactionOperations callbackTransactions;

    public QuerySubmissionService(
            QueryJobStore store,
            FlinkJobGateway flinkJobGateway,
            ResultPathFactory resultPaths,
            JobTokenService jobTokens,
            Clock clock) {
        this(store, flinkJobGateway, resultPaths, jobTokens, clock, RuntimeDescriptorSettings.defaults());
    }

    public QuerySubmissionService(
            QueryJobStore store,
            FlinkJobGateway flinkJobGateway,
            ResultPathFactory resultPaths,
            JobTokenService jobTokens,
            Clock clock,
            RuntimeDescriptorSettings runtimeDescriptorSettings) {
        this.store = Objects.requireNonNull(store, "store");
        this.stateMachine = new QueryJobStateMachine();
        this.transitions = new QueryJobTransitionService(store, stateMachine, clock);
        this.flinkJobGateway = Objects.requireNonNull(flinkJobGateway, "flinkJobGateway");
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.runtimeDescriptorSettings = Objects.requireNonNull(runtimeDescriptorSettings, "runtimeDescriptorSettings");
        this.resultAccess = null;
        this.submissionAudit = (job, fingerprint) -> {
        };
        this.callbackAudit = (job, callback, applied) -> {
        };
        this.callbackTransactions = TransactionOperations.withoutTransaction();
    }

    public QuerySubmissionService(
            QueryJobStore store,
            FlinkJobGateway flinkJobGateway,
            ResultPathFactory resultPaths,
            JobTokenService jobTokens,
            Clock clock,
            RuntimeDescriptorSettings runtimeDescriptorSettings,
            ResultAccessService resultAccess) {
        this.store = Objects.requireNonNull(store, "store");
        this.stateMachine = new QueryJobStateMachine();
        this.transitions = new QueryJobTransitionService(store, stateMachine, clock);
        this.flinkJobGateway = Objects.requireNonNull(flinkJobGateway, "flinkJobGateway");
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.runtimeDescriptorSettings = Objects.requireNonNull(runtimeDescriptorSettings, "runtimeDescriptorSettings");
        this.resultAccess = Objects.requireNonNull(resultAccess, "resultAccess");
        this.submissionAudit = (job, fingerprint) -> {
        };
        this.callbackAudit = (job, callback, applied) -> {
        };
        this.callbackTransactions = TransactionOperations.withoutTransaction();
    }

    public QuerySubmissionService(
            QueryJobStore store,
            FlinkJobGateway flinkJobGateway,
            ResultPathFactory resultPaths,
            JobTokenService jobTokens,
            Clock clock,
            RuntimeDescriptorSettings runtimeDescriptorSettings,
            ResultAccessService resultAccess,
            QueryAuditService audit) {
        this.store = Objects.requireNonNull(store, "store");
        this.stateMachine = new QueryJobStateMachine();
        this.transitions = new QueryJobTransitionService(store, stateMachine, clock);
        this.flinkJobGateway = Objects.requireNonNull(flinkJobGateway, "flinkJobGateway");
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.runtimeDescriptorSettings = Objects.requireNonNull(runtimeDescriptorSettings, "runtimeDescriptorSettings");
        this.resultAccess = Objects.requireNonNull(resultAccess, "resultAccess");
        QueryAuditService requiredAudit = Objects.requireNonNull(audit, "audit");
        this.submissionAudit = requiredAudit::recordSubmitted;
        this.callbackAudit = requiredAudit::recordCallback;
        this.callbackTransactions = TransactionOperations.withoutTransaction();
    }

    public QuerySubmissionService(
            QueryJobStore store,
            FlinkJobGateway flinkJobGateway,
            ResultPathFactory resultPaths,
            JobTokenService jobTokens,
            Clock clock,
            RuntimeDescriptorSettings runtimeDescriptorSettings,
            ResultAccessService resultAccess,
            QueryAuditService audit,
            PlatformTransactionManager transactionManager) {
        this.store = Objects.requireNonNull(store, "store");
        this.stateMachine = new QueryJobStateMachine();
        this.transitions = new QueryJobTransitionService(store, stateMachine, clock);
        this.flinkJobGateway = Objects.requireNonNull(flinkJobGateway, "flinkJobGateway");
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.runtimeDescriptorSettings = Objects.requireNonNull(runtimeDescriptorSettings, "runtimeDescriptorSettings");
        this.resultAccess = Objects.requireNonNull(resultAccess, "resultAccess");
        QueryAuditService requiredAudit = Objects.requireNonNull(audit, "audit");
        this.submissionAudit = requiredAudit::recordSubmitted;
        this.callbackAudit = requiredAudit::recordCallback;
        this.callbackTransactions = new TransactionTemplate(
                Objects.requireNonNull(transactionManager, "transactionManager"));
    }

    public QueryJob submit(QuerySubmission submission) {
        Objects.requireNonNull(submission, "submission");
        Instant now = clock.instant();
        QueryJob analyzing = new QueryJob(
                submission.queryId() == null ? UUID.randomUUID() : submission.queryId(),
                0, ANALYZING, submission.intent(), submission.requesterId(), submission.tenantId(),
                submission.policySnapshot(), submission.catalog(), submission.schema(), submission.sql(), null, now, now,
                submission.exportFormat(), submission.maxRowsOverride());
        QueryAuditService.SqlFingerprint fingerprint = QueryAuditService.fingerprint(submission.originalSql());
        QueryJobStore.SubmissionClaim claim = store.claimSubmission(
                analyzing,
                submission.idempotencyKey(),
                fingerprint,
                submissionAudit::record);
        QueryJob submitted = claim.job();
        dispatch(submitted);
        return submitted;
    }

    public int recoverPendingDispatches(int limit) {
        List<QueryJob> pending = store.pendingDispatches(clock.instant(), limit);
        int dispatched = 0;
        for (QueryJob job : pending) {
            try {
                if (dispatch(job)) {
                    dispatched++;
                }
            } catch (RuntimeException failure) {
                LOG.warn("Query dispatch recovery failed for query {}/{}; retry was scheduled ({})",
                        job.queryId(), job.attempt(), failure.getClass().getSimpleName());
            }
        }
        return dispatched;
    }

    public int recoverPendingCancellations(int limit) {
        List<QueryJob> pending = store.pendingCancellations(clock.instant(), limit);
        int cancelled = 0;
        for (QueryJob job : pending) {
            Instant now = clock.instant();
            if (!store.claimCancellation(job, now, now.plus(DISPATCH_LEASE))) {
                continue;
            }
            try {
                compensateCancellation(job);
                cancelled++;
            } catch (RuntimeException failure) {
                LOG.warn("Query cancellation recovery failed for query {}/{}; retry was scheduled ({})",
                        job.queryId(), job.attempt(), failure.getClass().getSimpleName());
            }
        }
        return cancelled;
    }

    public QueryJobTransitionResult applyCallback(QueryCallback callback) {
        Objects.requireNonNull(callback, "callback");
        return Objects.requireNonNull(
                callbackTransactions.execute(status -> applyCallbackWithinTransaction(callback)),
                "callback transaction result");
    }

    private QueryJobTransitionResult applyCallbackWithinTransaction(QueryCallback callback) {
        QueryJob job = store.find(callback.queryId(), callback.attempt());
        if (!jobTokens.verifies(job, callback.jobToken())) {
            throw new SecurityException("Invalid job token");
        }
        QueryJobTransitionResult result = isRuntimeTerminal(callback.status())
                ? transitions.transitionTerminal(
                        callback.queryId(), callback.attempt(), callback.eventId(), callback.status())
                : transitions.transition(new QueryJobTransition(
                        callback.queryId(), callback.attempt(), callback.eventId(), job.status(), callback.status()));
        callbackAudit.record(result.job(), callback, result.applied());
        if (callback.status() == QueryStatus.FINISHED && result.job().status() == QueryStatus.FINISHED) {
            if (resultAccess == null) {
                throw new IllegalStateException("Result access service is not configured");
            }
            resultAccess.recordCompleted(result.job(), callback.resultPath(), callback.resultFormat());
        }
        return result;
    }

    private static boolean isRuntimeTerminal(QueryStatus status) {
        return status == QueryStatus.FINISHED
                || status == QueryStatus.FAILED
                || status == QueryStatus.CANCELLED
                || status == QueryStatus.TIMEOUT;
    }

    public String jobToken(QueryJob job) {
        return jobTokens.issue(Objects.requireNonNull(job, "job"));
    }

    public QueryJob findAuthorized(UUID queryId, int attempt, TrustedRequestContext context) {
        Objects.requireNonNull(context, "context");
        QueryJob job = store.find(Objects.requireNonNull(queryId, "queryId"), attempt);
        if (!job.tenantId().equals(context.tenantId()) || !job.requesterId().equals(context.requesterId())) {
            throw new SecurityException("Query access is not authorized");
        }
        return job;
    }

    public List<QueryJob> listOwned(TrustedRequestContext context, int limit) {
        Objects.requireNonNull(context, "context");
        return store.listOwned(context.tenantId(), context.requesterId(), limit);
    }

    public QueryJob findOwned(UUID queryId, int attempt, TrustedRequestContext context) {
        Objects.requireNonNull(context, "context");
        return store.findOwned(
                Objects.requireNonNull(queryId, "queryId"), attempt, context.tenantId(), context.requesterId());
    }

    public QueryJobStore.CancellationClaimResult claimCancellation(QueryJob job) {
        return store.claimCancellation(
                Objects.requireNonNull(job, "job"), stateMachine, clock.instant());
    }

    void completeCancellation(QueryJob job) {
        store.completeCancellation(Objects.requireNonNull(job, "job"), clock.instant());
    }

    void releaseCancellation(QueryJob job) {
        Instant failedAt = clock.instant();
        store.releaseCancellation(
                Objects.requireNonNull(job, "job"), failedAt, failedAt.plus(DISPATCH_RETRY_DELAY));
    }

    public RuntimeDescriptor runtimeDescriptor(UUID queryId, int attempt, String jobToken) {
        QueryJob job = store.find(Objects.requireNonNull(queryId, "queryId"), attempt);
        if (!jobTokens.verifies(job, Objects.requireNonNull(jobToken, "jobToken"))) {
            throw new SecurityException("Invalid job token");
        }
        return new RuntimeDescriptor(
                job.queryId(),
                job.attempt(),
                job.intent(),
                job.sql(),
                job.catalog(),
                job.schema(),
                runtimeDescriptorSettings.gravitinoUrl(),
                runtimeDescriptorSettings.metalake(),
                job.exportFormat(),
                resultPaths.resultPath(job.tenantId(), job.queryId(), job.attempt()),
                job.maxRowsOverride() == null ? runtimeDescriptorSettings.maxRows() : job.maxRowsOverride(),
                runtimeDescriptorSettings.callbackUrl(),
                jobTokens.issue(job));
    }

    private boolean dispatch(QueryJob job) {
        Instant now = clock.instant();
        if (!store.claimDispatch(job, now, now.plus(DISPATCH_LEASE))) {
            return false;
        }
        QueryJobStore.DispatchMarkResult marked;
        try {
            flinkJobGateway.submit(
                    job,
                    resultPaths.resultPath(job.tenantId(), job.queryId(), job.attempt()),
                    jobTokens.issue(job));
            Instant dispatchedAt = clock.instant();
            marked = store.markDispatched(job, dispatchedAt, dispatchedAt.plus(DISPATCH_LEASE));
        } catch (RuntimeException failure) {
            Instant failedAt = clock.instant();
            store.releaseDispatch(job, failedAt, failedAt.plus(DISPATCH_RETRY_DELAY));
            throw failure;
        }
        if (marked == QueryJobStore.DispatchMarkResult.CANCEL_PENDING) {
            compensateCancellation(job);
            return false;
        }
        return true;
    }

    private void compensateCancellation(QueryJob job) {
        try {
            if (resultAccess == null) {
                flinkJobGateway.cancel(job);
            } else {
                new QueryCleanupService(resultPaths, resultAccess, flinkJobGateway).cancel(job);
            }
            store.completeCancellation(job, clock.instant());
        } catch (RuntimeException failure) {
            Instant failedAt = clock.instant();
            store.releaseCancellation(job, failedAt, failedAt.plus(DISPATCH_RETRY_DELAY));
            throw failure;
        }
    }

    @FunctionalInterface
    private interface SubmissionAudit {
        void record(QueryJob job, QueryAuditService.SqlFingerprint fingerprint);
    }

    @FunctionalInterface
    private interface CallbackAudit {
        void record(QueryJob job, QueryCallback callback, boolean applied);
    }
}
