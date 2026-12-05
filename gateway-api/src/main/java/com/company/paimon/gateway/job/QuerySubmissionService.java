package com.company.paimon.gateway.job;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.execution.QueryExecutionEventService;
import com.company.paimon.gateway.execution.QueryExecutionRouter;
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
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Executor;

import static com.company.paimon.gateway.job.QueryStatus.ANALYZING;

public final class QuerySubmissionService {

    private static final Logger LOG = LoggerFactory.getLogger(QuerySubmissionService.class);
    private static final Duration DISPATCH_LEASE = Duration.ofSeconds(30);
    private static final Duration DISPATCH_RETRY_DELAY = Duration.ofSeconds(5);

    private final QueryJobStore store;
    private final QueryJobStateMachine stateMachine;
    private final QueryExecutionRouter executionRouter;
    private final ResultPathFactory resultPaths;
    private final JobTokenService jobTokens;
    private final Clock clock;
    private final RuntimeDescriptorSettings runtimeDescriptorSettings;
    private final ResultAccessService resultAccess;
    private final SubmissionAudit submissionAudit;
    private final QueryExecutionEventService executionEvents;
    private final Executor dispatchExecutor;
    private final QueryDispatchMetrics dispatchMetrics;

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
            QueryExecutionRouter executionRouter,
            ResultPathFactory resultPaths,
            JobTokenService jobTokens,
            Clock clock) {
        this.store = Objects.requireNonNull(store, "store");
        this.stateMachine = new QueryJobStateMachine();
        this.executionRouter = Objects.requireNonNull(executionRouter, "executionRouter");
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.runtimeDescriptorSettings = RuntimeDescriptorSettings.defaults();
        this.resultAccess = null;
        this.submissionAudit = (job, fingerprint) -> {
        };
        this.executionEvents = eventsWithoutAudit();
        this.dispatchExecutor = null;
        this.dispatchMetrics = QueryDispatchMetrics.noop();
    }

    QuerySubmissionService(
            QueryJobStore store,
            QueryExecutionRouter executionRouter,
            ResultPathFactory resultPaths,
            JobTokenService jobTokens,
            Clock clock,
            Executor dispatchExecutor) {
        this.store = Objects.requireNonNull(store, "store");
        this.stateMachine = new QueryJobStateMachine();
        this.executionRouter = Objects.requireNonNull(executionRouter, "executionRouter");
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.runtimeDescriptorSettings = RuntimeDescriptorSettings.defaults();
        this.resultAccess = null;
        this.submissionAudit = (job, fingerprint) -> {
        };
        this.executionEvents = eventsWithoutAudit();
        this.dispatchExecutor = Objects.requireNonNull(dispatchExecutor, "dispatchExecutor");
        this.dispatchMetrics = QueryDispatchMetrics.noop();
    }

    QuerySubmissionService(
            QueryJobStore store,
            QueryExecutionRouter executionRouter,
            ResultPathFactory resultPaths,
            JobTokenService jobTokens,
            Clock clock,
            Executor dispatchExecutor,
            QueryDispatchMetrics dispatchMetrics) {
        this.store = Objects.requireNonNull(store, "store");
        this.stateMachine = new QueryJobStateMachine();
        this.executionRouter = Objects.requireNonNull(executionRouter, "executionRouter");
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.runtimeDescriptorSettings = RuntimeDescriptorSettings.defaults();
        this.resultAccess = null;
        this.submissionAudit = (job, fingerprint) -> {
        };
        this.executionEvents = eventsWithoutAudit();
        this.dispatchExecutor = Objects.requireNonNull(dispatchExecutor, "dispatchExecutor");
        this.dispatchMetrics = Objects.requireNonNull(dispatchMetrics, "dispatchMetrics");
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
        this.executionRouter = legacyRouter(flinkJobGateway);
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.runtimeDescriptorSettings = Objects.requireNonNull(runtimeDescriptorSettings, "runtimeDescriptorSettings");
        this.resultAccess = null;
        this.submissionAudit = (job, fingerprint) -> {
        };
        this.executionEvents = eventsWithoutAudit();
        this.dispatchExecutor = null;
        this.dispatchMetrics = QueryDispatchMetrics.noop();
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
        this.executionRouter = legacyRouter(flinkJobGateway);
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.runtimeDescriptorSettings = Objects.requireNonNull(runtimeDescriptorSettings, "runtimeDescriptorSettings");
        this.resultAccess = Objects.requireNonNull(resultAccess, "resultAccess");
        this.submissionAudit = (job, fingerprint) -> {
        };
        this.executionEvents = eventsWithoutAudit();
        this.dispatchExecutor = null;
        this.dispatchMetrics = QueryDispatchMetrics.noop();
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
        this.executionRouter = legacyRouter(flinkJobGateway);
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.runtimeDescriptorSettings = Objects.requireNonNull(runtimeDescriptorSettings, "runtimeDescriptorSettings");
        this.resultAccess = Objects.requireNonNull(resultAccess, "resultAccess");
        QueryAuditService requiredAudit = Objects.requireNonNull(audit, "audit");
        this.submissionAudit = requiredAudit::recordSubmitted;
        this.executionEvents = new QueryExecutionEventService(
                store,
                new QueryJobTransitionService(store, stateMachine, clock),
                this.jobTokens,
                this.resultAccess,
                requiredAudit,
                TransactionOperations.withoutTransaction());
        this.dispatchExecutor = null;
        this.dispatchMetrics = QueryDispatchMetrics.noop();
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
        this.executionRouter = legacyRouter(flinkJobGateway);
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.runtimeDescriptorSettings = Objects.requireNonNull(runtimeDescriptorSettings, "runtimeDescriptorSettings");
        this.resultAccess = Objects.requireNonNull(resultAccess, "resultAccess");
        QueryAuditService requiredAudit = Objects.requireNonNull(audit, "audit");
        this.submissionAudit = requiredAudit::recordSubmitted;
        this.executionEvents = new QueryExecutionEventService(
                store,
                new QueryJobTransitionService(store, stateMachine, clock),
                this.jobTokens,
                this.resultAccess,
                requiredAudit,
                new TransactionTemplate(Objects.requireNonNull(transactionManager, "transactionManager")));
        this.dispatchExecutor = null;
        this.dispatchMetrics = QueryDispatchMetrics.noop();
    }

    public QuerySubmissionService(
            QueryJobStore store,
            QueryExecutionRouter executionRouter,
            ResultPathFactory resultPaths,
            JobTokenService jobTokens,
            Clock clock,
            RuntimeDescriptorSettings runtimeDescriptorSettings,
            ResultAccessService resultAccess,
            QueryAuditService audit,
            QueryExecutionEventService executionEvents) {
        this.store = Objects.requireNonNull(store, "store");
        this.stateMachine = new QueryJobStateMachine();
        this.executionRouter = Objects.requireNonNull(executionRouter, "executionRouter");
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.runtimeDescriptorSettings = Objects.requireNonNull(runtimeDescriptorSettings, "runtimeDescriptorSettings");
        this.resultAccess = Objects.requireNonNull(resultAccess, "resultAccess");
        this.submissionAudit = Objects.requireNonNull(audit, "audit")::recordSubmitted;
        this.executionEvents = Objects.requireNonNull(executionEvents, "executionEvents");
        this.dispatchExecutor = null;
        this.dispatchMetrics = QueryDispatchMetrics.noop();
    }

    public QuerySubmissionService(
            QueryJobStore store,
            QueryExecutionRouter executionRouter,
            ResultPathFactory resultPaths,
            JobTokenService jobTokens,
            Clock clock,
            RuntimeDescriptorSettings runtimeDescriptorSettings,
            ResultAccessService resultAccess,
            QueryAuditService audit,
            QueryExecutionEventService executionEvents,
            Executor dispatchExecutor,
            QueryDispatchMetrics dispatchMetrics) {
        this.store = Objects.requireNonNull(store, "store");
        this.stateMachine = new QueryJobStateMachine();
        this.executionRouter = Objects.requireNonNull(executionRouter, "executionRouter");
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.runtimeDescriptorSettings = Objects.requireNonNull(runtimeDescriptorSettings, "runtimeDescriptorSettings");
        this.resultAccess = Objects.requireNonNull(resultAccess, "resultAccess");
        this.submissionAudit = Objects.requireNonNull(audit, "audit")::recordSubmitted;
        this.executionEvents = Objects.requireNonNull(executionEvents, "executionEvents");
        this.dispatchExecutor = Objects.requireNonNull(dispatchExecutor, "dispatchExecutor");
        this.dispatchMetrics = Objects.requireNonNull(dispatchMetrics, "dispatchMetrics");
    }

    public QuerySubmissionService(
            QueryJobStore store,
            QueryExecutionRouter executionRouter,
            ResultPathFactory resultPaths,
            JobTokenService jobTokens,
            Clock clock,
            RuntimeDescriptorSettings runtimeDescriptorSettings,
            ResultAccessService resultAccess,
            QueryAuditService audit,
            PlatformTransactionManager transactionManager) {
        this.store = Objects.requireNonNull(store, "store");
        this.stateMachine = new QueryJobStateMachine();
        this.executionRouter = Objects.requireNonNull(executionRouter, "executionRouter");
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.runtimeDescriptorSettings = Objects.requireNonNull(runtimeDescriptorSettings, "runtimeDescriptorSettings");
        this.resultAccess = Objects.requireNonNull(resultAccess, "resultAccess");
        QueryAuditService requiredAudit = Objects.requireNonNull(audit, "audit");
        this.submissionAudit = requiredAudit::recordSubmitted;
        this.executionEvents = new QueryExecutionEventService(
                store,
                new QueryJobTransitionService(store, stateMachine, clock),
                this.jobTokens,
                this.resultAccess,
                requiredAudit,
                new TransactionTemplate(Objects.requireNonNull(transactionManager, "transactionManager")));
        this.dispatchExecutor = null;
        this.dispatchMetrics = QueryDispatchMetrics.noop();
    }

    public QueryJob submit(QuerySubmission submission) {
        Objects.requireNonNull(submission, "submission");
        Instant now = clock.instant();
        QueryJob analyzing = new QueryJob(
                submission.queryId() == null ? UUID.randomUUID() : submission.queryId(),
                0, ANALYZING, submission.intent(), submission.requesterId(), submission.tenantId(),
                submission.policySnapshot(), submission.catalog(), submission.schema(), submission.sql(), null, now, now,
                submission.exportFormat(), submission.maxRowsOverride(),
                executionRouter.backendForIntent(submission.intent()),
                submission.requestedSnapshot());
        QueryAuditService.SqlFingerprint fingerprint = QueryAuditService.fingerprint(submission.originalSql());
        QueryJobStore.SubmissionClaim claim = store.claimSubmission(
                analyzing,
                submission.idempotencyKey(),
                fingerprint,
                submissionAudit::record);
        QueryJob submitted = claim.job();
        if (dispatchExecutor == null) {
            dispatch(submitted);
        } else {
            scheduleDispatch(submitted);
        }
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
        return executionEvents.apply(callback);
    }

    QueryExecutionEventService executionEvents() {
        return executionEvents;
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
            executionRouter.submit(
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

    private void scheduleDispatch(QueryJob job) {
        try {
            dispatchExecutor.execute(() -> {
                try {
                    if (dispatch(job)) {
                        dispatchMetrics.dispatched();
                    } else {
                        dispatchMetrics.skipped();
                    }
                } catch (RuntimeException failure) {
                    dispatchMetrics.failed();
                    LOG.warn("Query dispatch failed for query {}/{}; durable recovery will retry ({})",
                            job.queryId(), job.attempt(), failure.getClass().getSimpleName());
                }
            });
            dispatchMetrics.queued();
        } catch (RuntimeException rejected) {
            dispatchMetrics.rejected();
            LOG.warn("Query dispatch could not be queued for query {}/{}; durable recovery will retry ({})",
                    job.queryId(), job.attempt(), rejected.getClass().getSimpleName());
        }
    }

    private void compensateCancellation(QueryJob job) {
        try {
            if (resultAccess == null) {
                executionRouter.cancel(job);
            } else {
                new QueryCleanupService(resultPaths, resultAccess, executionRouter).cancel(job);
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

    private QueryExecutionEventService eventsWithoutAudit() {
        return QueryExecutionEventService.withoutAudit(
                store,
                new QueryJobTransitionService(store, stateMachine, clock),
                jobTokens,
                resultAccess,
                TransactionOperations.withoutTransaction());
    }

    private static QueryExecutionRouter legacyRouter(FlinkJobGateway flinkJobGateway) {
        FlinkJobGateway requiredFlink = Objects.requireNonNull(flinkJobGateway, "flinkJobGateway");
        return new QueryExecutionRouter(ExecutionBackend.FLINK, Map.of(ExecutionBackend.FLINK, requiredFlink));
    }
}
