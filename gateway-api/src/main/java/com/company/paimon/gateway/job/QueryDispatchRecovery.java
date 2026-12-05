package com.company.paimon.gateway.job;

import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.Objects;

public final class QueryDispatchRecovery {

    private final QuerySubmissionService submissions;
    private final int batchSize;

    public QueryDispatchRecovery(QuerySubmissionService submissions, int batchSize) {
        this.submissions = Objects.requireNonNull(submissions, "submissions");
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        this.batchSize = batchSize;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void recoverAtStartup() {
        recoverPending();
    }

    @Scheduled(fixedDelayString = "${query-dispatch.recovery-interval-ms:30000}")
    public void recoverPending() {
        submissions.recoverPendingDispatches(batchSize);
        submissions.recoverPendingCancellations(batchSize);
    }
}
