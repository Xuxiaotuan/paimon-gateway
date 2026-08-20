package com.company.paimon.gateway.job;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.result.ResultAccessService;

import java.util.Objects;
import java.util.UUID;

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

    public void cancel(UUID queryId, int attempt, TrustedRequestContext context) {
        QueryJob job = submissions.findAuthorized(queryId, attempt, context);
        try {
            submissions.cancelDispatch(job);
        } catch (RuntimeException failure) {
            audit.cancelled(job, QueryAuditService.CancellationOutcome.FAILED);
            throw failure;
        }
        try {
            cleanup.cancel(job);
            audit.cancelled(job, QueryAuditService.CancellationOutcome.SUCCESS);
        } catch (QueryCleanupService.CancellationException failure) {
            QueryAuditService.CancellationOutcome outcome = switch (failure.outcome()) {
                case FAILED -> QueryAuditService.CancellationOutcome.FAILED;
                case PARTIAL_FAILURE -> QueryAuditService.CancellationOutcome.PARTIAL_FAILURE;
            };
            audit.cancelled(job, outcome);
            throw failure;
        }
    }

    private interface LifecycleAudit {
        void cancelled(QueryJob job, QueryAuditService.CancellationOutcome outcome);
    }
}
