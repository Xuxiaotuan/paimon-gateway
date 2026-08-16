package com.company.paimon.gateway.job;

import com.company.paimon.gateway.result.ResultPathFactory;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import static com.company.paimon.gateway.job.QueryStatus.FINISHED;
import static com.company.paimon.gateway.job.QueryStatus.RUNNING;
import static org.assertj.core.api.Assertions.assertThat;

class QuerySubmissionServiceTest {

    private final InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore();
    private final RecordingFlinkJobGateway flink = new RecordingFlinkJobGateway();
    private final QuerySubmissionService service = new QuerySubmissionService(
            store,
            flink,
            new ResultPathFactory(),
            new JobTokenService("test-signing-secret"),
            Clock.fixed(Instant.parse("2026-08-15T03:00:00Z"), ZoneOffset.UTC));

    @Test
    void acceptedPreviewCreatesAnalyzingThenSubmittedJob() {
        QueryJob job = service.submit(new QuerySubmission("tenant-a", "requester-a", "PREVIEW", "{}", "key-1"));

        assertThat(job.status()).isEqualTo(QueryStatus.SUBMITTED);
        assertThat(job.policySnapshot()).isEqualTo("{}");
        assertThat(flink.submissions).containsExactly(new FlinkSubmission(
                job.queryId(), job.attempt(), "queries/tenant-a/" + job.queryId() + "/0/"));
        assertThat(store.find(job.queryId(), job.attempt())).isEqualTo(job);
    }

    @Test
    void sameIdempotencyKeyReturnsExistingJob() {
        QuerySubmission submission = new QuerySubmission("tenant-a", "requester-a", "PREVIEW", "{}", "key-1");

        QueryJob first = service.submit(submission);
        QueryJob duplicate = service.submit(submission);

        assertThat(duplicate).isEqualTo(first);
        assertThat(flink.submissions).hasSize(1);
    }

    @Test
    void duplicateFinishedCallbackDoesNotCreateSecondResult() {
        QueryJob submitted = service.submit(new QuerySubmission("tenant-a", "requester-a", "PREVIEW", "{}", "key-1"));
        service.applyCallback(new QueryCallback(
                submitted.queryId(),
                submitted.attempt(),
                java.util.UUID.randomUUID(),
                RUNNING,
                service.jobToken(submitted)));
        QueryCallback finished = new QueryCallback(
                submitted.queryId(),
                submitted.attempt(),
                java.util.UUID.randomUUID(),
                FINISHED,
                service.jobToken(submitted));

        QueryJobTransitionResult first = service.applyCallback(finished);
        QueryJobTransitionResult duplicate = service.applyCallback(finished);

        assertThat(first.applied()).isTrue();
        assertThat(duplicate.applied()).isFalse();
        assertThat(duplicate.job().status()).isEqualTo(FINISHED);
        assertThat(store.find(submitted.queryId(), submitted.attempt()).status()).isEqualTo(FINISHED);
    }

    private static final class RecordingFlinkJobGateway implements FlinkJobGateway {
        private final List<FlinkSubmission> submissions = new ArrayList<>();

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
            submissions.add(new FlinkSubmission(job.queryId(), job.attempt(), resultPath));
        }
    }

    private record FlinkSubmission(java.util.UUID queryId, int attempt, String resultPath) {
    }
}
