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
            public void downloaded(QueryJob job) {
            }

            @Override
            public void cancelled(QueryJob job) {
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
            public void downloaded(QueryJob job) {
                audit.recordDownload(job);
            }

            @Override
            public void cancelled(QueryJob job) {
                audit.recordCancelled(job);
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
        audit.downloaded(job);
        return grant;
    }

    public void cancel(UUID queryId, int attempt, TrustedRequestContext context) {
        QueryJob job = submissions.findAuthorized(queryId, attempt, context);
        cleanup.cancel(job);
        audit.cancelled(job);
    }

    private interface LifecycleAudit {
        void downloaded(QueryJob job);

        void cancelled(QueryJob job);
    }
}
