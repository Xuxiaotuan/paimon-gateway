package com.company.paimon.gateway.job;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.result.QueryResultRepository.ResultKey;
import com.company.paimon.gateway.result.ResultAccessService;

import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

public final class QueryLifecycleService {

    private final QuerySubmissionService submissions;
    private final QueryCleanupService cleanup;
    private final ResultAccessService results;
    private final LifecycleAudit audit;

    public QueryLifecycleService(
            QuerySubmissionService submissions, QueryCleanupService cleanup, ResultAccessService results) {
        this(submissions, cleanup, results, new LifecycleAudit() {
            @Override
            public void cancelled(QueryJob job, QueryAuditService.CancellationOutcome outcome) {
            }
        });
    }

    public QueryLifecycleService(
            QuerySubmissionService submissions,
            QueryCleanupService cleanup,
            ResultAccessService results,
            QueryAuditService audit) {
        this(submissions, cleanup, results, new LifecycleAudit() {
            @Override
            public void cancelled(QueryJob job, QueryAuditService.CancellationOutcome outcome) {
                audit.recordCancelled(job, outcome);
            }
        });
        Objects.requireNonNull(audit, "audit");
    }

    private QueryLifecycleService(
            QuerySubmissionService submissions,
            QueryCleanupService cleanup,
            ResultAccessService results,
            LifecycleAudit audit) {
        this.submissions = Objects.requireNonNull(submissions, "submissions");
        this.cleanup = Objects.requireNonNull(cleanup, "cleanup");
        this.results = Objects.requireNonNull(results, "results");
        this.audit = Objects.requireNonNull(audit, "audit");
    }

    public ResultAccessService.DownloadGrant authorizeDownload(
            UUID queryId, int attempt, TrustedRequestContext context) {
        QueryJob job = submissions.findAuthorized(queryId, attempt, context);
        ResultAccessService.DownloadGrant grant = results.authorizeDownload(
                job.queryId(), job.attempt(), context.tenantId(), context.requesterId());
        return grant;
    }

    public List<QuerySummary> list(TrustedRequestContext context, int limit) {
        Objects.requireNonNull(context, "context");
        if (limit <= 0 || limit > 500) {
            throw new IllegalArgumentException("limit must be between 1 and 500");
        }
        List<QueryJob> jobs = submissions.listOwned(context, limit);
        Set<ResultKey> finished = jobs.stream()
                .filter(job -> job.status() == QueryStatus.FINISHED)
                .map(QueryLifecycleService::resultKey)
                .collect(Collectors.toUnmodifiableSet());
        Set<ResultKey> downloadable = results.downloadableCandidates(finished);
        return jobs.stream().map(job -> summary(job, downloadable.contains(resultKey(job)))).toList();
    }

    public QuerySummary detail(UUID queryId, int attempt, TrustedRequestContext context) {
        return summary(owned(queryId, attempt, context));
    }

    public QueryStatusResponse status(UUID queryId, int attempt, TrustedRequestContext context) {
        QueryJob job = owned(queryId, attempt, context);
        return new QueryStatusResponse(
                job.queryId(),
                job.attempt(),
                job.status(),
                job.updatedAt(),
                job.status().isTerminal(),
                downloadable(job),
                failureCode(job.status()));
    }

    public void cancel(UUID queryId, int attempt, TrustedRequestContext context) {
        QueryJob job = submissions.findAuthorized(queryId, attempt, context);
        if (job.status().isTerminal()) {
            throw new CancellationConflictException();
        }
        QueryJobStore.CancellationClaimResult claim;
        try {
            claim = submissions.claimCancellation(job);
        } catch (RuntimeException failure) {
            audit.cancelled(job, QueryAuditService.CancellationOutcome.FAILED);
            throw failure;
        }
        if (claim == QueryJobStore.CancellationClaimResult.TERMINAL) {
            throw new CancellationConflictException();
        }
        try {
            cleanup.cancel(job);
            submissions.completeCancellation(job);
            audit.cancelled(job, QueryAuditService.CancellationOutcome.SUCCESS);
        } catch (QueryCleanupService.CancellationException failure) {
            submissions.releaseCancellation(job);
            QueryAuditService.CancellationOutcome outcome = switch (failure.outcome()) {
                case FAILED -> QueryAuditService.CancellationOutcome.FAILED;
                case PARTIAL_FAILURE -> QueryAuditService.CancellationOutcome.PARTIAL_FAILURE;
            };
            audit.cancelled(job, outcome);
            throw failure;
        }
    }

    private QueryJob owned(UUID queryId, int attempt, TrustedRequestContext context) {
        if (attempt < 0) {
            throw new IllegalArgumentException("attempt must not be negative");
        }
        return submissions.findOwned(queryId, attempt, Objects.requireNonNull(context, "context"));
    }

    private QuerySummary summary(QueryJob job) {
        return summary(job, downloadable(job));
    }

    private QuerySummary summary(QueryJob job, boolean downloadable) {
        return new QuerySummary(
                job.queryId(),
                job.attempt(),
                job.status(),
                job.intent(),
                job.catalog(),
                job.schema(),
                job.exportFormat(),
                job.createdAt(),
                job.updatedAt(),
                job.status().isTerminal(),
                downloadable,
                failureCode(job.status()));
    }

    private boolean downloadable(QueryJob job) {
        return job.status() == QueryStatus.FINISHED && results.isDownloadable(job.queryId(), job.attempt());
    }

    private static ResultKey resultKey(QueryJob job) {
        return new ResultKey(job.queryId(), job.attempt());
    }

    private static String failureCode(QueryStatus status) {
        return switch (status) {
            case REJECTED, FAILED, CANCELLED, TIMEOUT, CLEANED -> status.name();
            default -> null;
        };
    }

    public record QuerySummary(
            UUID queryId,
            int attempt,
            QueryStatus status,
            String intent,
            String catalog,
            String schema,
            String exportFormat,
            java.time.Instant createdAt,
            java.time.Instant updatedAt,
            boolean terminal,
            boolean downloadable,
            String failureCode) {
    }

    public record QueryStatusResponse(
            UUID queryId,
            int attempt,
            QueryStatus status,
            java.time.Instant updatedAt,
            boolean terminal,
            boolean downloadable,
            String failureCode) {
    }

    public static final class CancellationConflictException extends IllegalStateException {
        public CancellationConflictException() {
            super("Terminal query jobs cannot be cancelled");
        }
    }

    private interface LifecycleAudit {
        void cancelled(QueryJob job, QueryAuditService.CancellationOutcome outcome);
    }
}
