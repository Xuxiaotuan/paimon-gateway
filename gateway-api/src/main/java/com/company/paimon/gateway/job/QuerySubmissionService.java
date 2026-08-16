package com.company.paimon.gateway.job;

import com.company.paimon.gateway.result.ResultPathFactory;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

import static com.company.paimon.gateway.job.QueryStatus.ANALYZING;
import static com.company.paimon.gateway.job.QueryStatus.SUBMITTED;

@Service
public final class QuerySubmissionService {

    private final InMemoryQueryJobTransitionStore store;
    private final QueryJobTransitionService transitions;
    private final FlinkJobGateway flinkJobGateway;
    private final ResultPathFactory resultPaths;
    private final JobTokenService jobTokens;
    private final Clock clock;

    public QuerySubmissionService() {
        this(new InMemoryQueryJobTransitionStore(), (job, resultPath, jobToken) -> { }, new ResultPathFactory(),
                new JobTokenService("local-development-job-token-secret"), Clock.systemUTC());
    }

    public QuerySubmissionService(
            InMemoryQueryJobTransitionStore store,
            FlinkJobGateway flinkJobGateway,
            ResultPathFactory resultPaths,
            JobTokenService jobTokens,
            Clock clock) {
        this.store = Objects.requireNonNull(store, "store");
        this.transitions = new QueryJobTransitionService(store, new QueryJobStateMachine(), clock);
        this.flinkJobGateway = Objects.requireNonNull(flinkJobGateway, "flinkJobGateway");
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public synchronized QueryJob submit(QuerySubmission submission) {
        Objects.requireNonNull(submission, "submission");
        QueryJob existing = store.findByIdempotencyKey(submission.tenantId(), submission.idempotencyKey());
        if (existing != null) {
            return existing;
        }

        Instant now = clock.instant();
        QueryJob analyzing = new QueryJob(
                UUID.randomUUID(), 0, ANALYZING, submission.intent(), submission.requesterId(), submission.tenantId(),
                submission.policySnapshot(), null, now, now);
        store.save(analyzing, submission.idempotencyKey());
        QueryJob submitted = transitions.transition(new QueryJobTransition(
                analyzing.queryId(), analyzing.attempt(), UUID.randomUUID(), ANALYZING, SUBMITTED)).job();

        // Saving and transitioning complete before this external gateway is invoked.
        flinkJobGateway.submit(submitted, resultPaths.resultPath(submitted.tenantId(), submitted.queryId(), submitted.attempt()),
                jobTokens.issue(submitted));
        return submitted;
    }

    public QueryJobTransitionResult applyCallback(QueryCallback callback) {
        Objects.requireNonNull(callback, "callback");
        QueryJob job = store.find(callback.queryId(), callback.attempt());
        if (!jobTokens.verifies(job, callback.jobToken())) {
            throw new SecurityException("Invalid job token");
        }
        return transitions.transition(new QueryJobTransition(
                callback.queryId(), callback.attempt(), callback.eventId(), job.status(), callback.status()));
    }

    public String jobToken(QueryJob job) {
        return jobTokens.issue(Objects.requireNonNull(job, "job"));
    }
}
