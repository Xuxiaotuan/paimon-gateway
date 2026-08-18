package com.company.paimon.gateway.job;

import com.company.paimon.gateway.result.ResultAccessService;

import java.util.Objects;
import java.util.UUID;

public final class QueryLifecycleService {

    private final QuerySubmissionService submissions;
    private final QueryCleanupService cleanup;
    private final ResultAccessService results;

    public QueryLifecycleService(
            QuerySubmissionService submissions, QueryCleanupService cleanup, ResultAccessService results) {
        this.submissions = Objects.requireNonNull(submissions, "submissions");
        this.cleanup = Objects.requireNonNull(cleanup, "cleanup");
        this.results = Objects.requireNonNull(results, "results");
    }

    public ResultAccessService.DownloadGrant authorizeDownload(
            UUID queryId, int attempt, TrustedRequestContext context) {
        QueryJob job = submissions.findAuthorized(queryId, attempt, context);
        return results.authorizeDownload(job.queryId(), job.attempt(), context.tenantId(), context.requesterId());
    }

    public void cancel(UUID queryId, int attempt, TrustedRequestContext context) {
        cleanup.cancel(submissions.findAuthorized(queryId, attempt, context));
    }
}
