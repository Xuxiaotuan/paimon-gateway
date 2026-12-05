package com.company.paimon.gateway.execution;

import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryStatus;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueryExecutionRouterTest {

    @Test
    void routesOnlyPreviewToPekkoAndUsesPersistedBackendForCancellation() {
        RecordingBackend flink = new RecordingBackend(ExecutionBackend.FLINK);
        RecordingBackend pekko = new RecordingBackend(ExecutionBackend.PEKKO);
        QueryExecutionRouter router = new QueryExecutionRouter(
                ExecutionBackend.PEKKO,
                Map.of(ExecutionBackend.FLINK, flink, ExecutionBackend.PEKKO, pekko));
        QueryJob pekkoJob = job(ExecutionBackend.PEKKO);

        assertThat(router.backendForIntent("PREVIEW")).isEqualTo(ExecutionBackend.PEKKO);
        assertThat(router.backendForIntent("EXPORT")).isEqualTo(ExecutionBackend.FLINK);
        assertThat(router.backendForIntent("RUNTIME_METADATA")).isEqualTo(ExecutionBackend.FLINK);

        router.cancel(pekkoJob);

        assertThat(pekko.cancelled).containsExactly(pekkoJob);
        assertThat(flink.cancelled).isEmpty();
    }

    @Test
    void flinkRollbackStillCancelsHistoricalPekkoAttemptsThroughTheirPersistedBackend() {
        RecordingBackend flink = new RecordingBackend(ExecutionBackend.FLINK);
        RecordingBackend pekko = new RecordingBackend(ExecutionBackend.PEKKO);
        QueryExecutionRouter router = new QueryExecutionRouter(
                ExecutionBackend.FLINK,
                Map.of(ExecutionBackend.FLINK, flink, ExecutionBackend.PEKKO, pekko));
        QueryJob historicalPekko = job(ExecutionBackend.PEKKO);

        assertThat(router.backendForIntent("PREVIEW")).isEqualTo(ExecutionBackend.FLINK);
        router.cancel(historicalPekko);

        assertThat(pekko.cancelled).containsExactly(historicalPekko);
        assertThat(flink.cancelled).isEmpty();
    }

    @Test
    void rejectsAnUnregisteredPreviewBackendAtConfigurationTime() {
        RecordingBackend flink = new RecordingBackend(ExecutionBackend.FLINK);

        assertThatThrownBy(() -> new QueryExecutionRouter(
                ExecutionBackend.PEKKO, Map.of(ExecutionBackend.FLINK, flink)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("PEKKO");
    }

    private static QueryJob job(ExecutionBackend backend) {
        Instant now = Instant.parse("2026-08-29T00:00:00Z");
        return new QueryJob(UUID.randomUUID(), 0, QueryStatus.RUNNING, "PREVIEW", "requester", "tenant", "{}",
                "sales", "reporting", "SELECT id FROM orders", null, now, now, "CSV", null, backend);
    }

    private static final class RecordingBackend implements QueryExecutionBackend {
        private final ExecutionBackend type;
        private final List<QueryJob> cancelled = new ArrayList<>();

        private RecordingBackend(ExecutionBackend type) {
            this.type = type;
        }

        @Override
        public ExecutionBackend type() {
            return type;
        }

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
        }

        @Override
        public void cancel(QueryJob job) {
            cancelled.add(job);
        }
    }
}
