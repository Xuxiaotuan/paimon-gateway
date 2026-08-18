package com.company.paimon.gateway.job;

import com.company.paimon.gateway.result.ResultPathFactory;
import org.springframework.beans.factory.annotation.Autowired;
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
    private final RuntimeDescriptorSettings runtimeDescriptorSettings;

    public QuerySubmissionService() {
        this(RuntimeDescriptorSettings.defaults());
    }

    @Autowired
    public QuerySubmissionService(RuntimeDescriptorSettings runtimeDescriptorSettings) {
        this(new InMemoryQueryJobTransitionStore(), (job, resultPath, jobToken) -> { }, new ResultPathFactory(),
                new JobTokenService("local-development-job-token-secret"), Clock.systemUTC(), runtimeDescriptorSettings);
    }

    public QuerySubmissionService(
            InMemoryQueryJobTransitionStore store,
            FlinkJobGateway flinkJobGateway,
            ResultPathFactory resultPaths,
            JobTokenService jobTokens,
            Clock clock) {
        this(store, flinkJobGateway, resultPaths, jobTokens, clock, RuntimeDescriptorSettings.defaults());
    }

    public QuerySubmissionService(
            InMemoryQueryJobTransitionStore store,
            FlinkJobGateway flinkJobGateway,
            ResultPathFactory resultPaths,
            JobTokenService jobTokens,
            Clock clock,
            RuntimeDescriptorSettings runtimeDescriptorSettings) {
        this.store = Objects.requireNonNull(store, "store");
        this.transitions = new QueryJobTransitionService(store, new QueryJobStateMachine(), clock);
        this.flinkJobGateway = Objects.requireNonNull(flinkJobGateway, "flinkJobGateway");
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.runtimeDescriptorSettings = Objects.requireNonNull(runtimeDescriptorSettings, "runtimeDescriptorSettings");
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
                submission.policySnapshot(), submission.catalog(), submission.schema(), submission.sql(), null, now, now);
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

    public RuntimeDescriptor runtimeDescriptor(UUID queryId, int attempt, String jobToken) {
        QueryJob job = store.find(Objects.requireNonNull(queryId, "queryId"), attempt);
        if (!jobTokens.verifies(job, Objects.requireNonNull(jobToken, "jobToken"))) {
            throw new SecurityException("Invalid job token");
        }
        return new RuntimeDescriptor(
                job.queryId(),
                job.attempt(),
                job.sql(),
                job.catalog(),
                job.schema(),
                runtimeDescriptorSettings.gravitinoUrl(),
                resultPaths.resultPath(job.tenantId(), job.queryId(), job.attempt()),
                runtimeDescriptorSettings.maxRows(),
                runtimeDescriptorSettings.callbackUrl(),
                jobTokens.issue(job));
    }
}
