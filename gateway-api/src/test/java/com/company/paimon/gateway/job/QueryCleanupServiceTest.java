package com.company.paimon.gateway.job;

import com.company.paimon.gateway.flink.FlinkJobGateway;
import com.company.paimon.gateway.result.QueryResultRepository;
import com.company.paimon.gateway.result.ResultAccessService;
import com.company.paimon.gateway.result.ResultPathFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueryCleanupServiceTest {

    @TempDir
    Path resultRoot;

    @Test
    void cancellationRevokesAccessBeforeDeletingFlinkResource() {
        List<String> operations = new ArrayList<>();
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        QueryJob job = job();
        ResultAccessService access = access(paths, operations);
        FlinkJobGateway flink = gateway(operations, false);

        new QueryCleanupService(paths, access, flink).cancel(job);

        assertThat(operations).containsExactly("revoke", "cancel-cr");
    }

    @Test
    void crDeletionFailureStillDeletesOnlyTheTaskPrefix() throws Exception {
        List<String> operations = new ArrayList<>();
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        QueryJob job = job();
        Path taskPrefix = Path.of(URI.create(paths.resultPath(job.tenantId(), job.queryId(), job.attempt())));
        Path taskOutput = taskPrefix.resolve("data.csv");
        Path adjacent = resultRoot.resolve("keep/data.csv");
        Files.createDirectories(taskOutput.getParent());
        Files.createDirectories(adjacent.getParent());
        Files.writeString(taskOutput, "delete");
        Files.writeString(adjacent, "keep");

        assertThatThrownBy(() -> new QueryCleanupService(paths, access(paths, operations), gateway(operations, true))
                .cancel(job))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Flink CR deletion failed");

        assertThat(operations).containsExactly("revoke", "cancel-cr");
        assertThat(taskPrefix).doesNotExist();
        assertThat(adjacent).exists();
    }

    @Test
    void revocationFailureIsClassifiedBeforeAnyExternalCancellation() {
        List<String> operations = new ArrayList<>();
        ResultPathFactory paths = new ResultPathFactory(resultRoot.toUri());
        QueryResultRepository repository = new QueryResultRepository() {
            @Override
            public ResultRecord save(ResultRecord result) {
                return result;
            }

            @Override
            public Optional<ResultRecord> findCurrent(UUID queryId, int attempt, Instant now) {
                return Optional.empty();
            }

            @Override
            public Set<ResultKey> findCurrent(Set<ResultKey> queries, Instant now) {
                return Set.of();
            }

            @Override
            public void revoke(UUID queryId, int attempt, Instant revokedAt) {
                operations.add("revoke-failed");
                throw new IllegalStateException("revocation unavailable");
            }
        };
        ResultAccessService access = new ResultAccessService(
                paths, repository, Clock.systemUTC(), Duration.ofMinutes(5),
                "cleanup-secret", URI.create("http://gateway.test/api/query-results/download"));

        assertThatThrownBy(() -> new QueryCleanupService(paths, access, gateway(operations, false)).cancel(job()))
                .isInstanceOfSatisfying(QueryCleanupService.CancellationException.class, failure ->
                        assertThat(failure.outcome()).isEqualTo(QueryCleanupService.CancellationOutcome.FAILED));

        assertThat(operations).containsExactly("revoke-failed");
    }

    private static ResultAccessService access(ResultPathFactory paths, List<String> operations) {
        QueryResultRepository repository = new QueryResultRepository() {
            @Override
            public ResultRecord save(ResultRecord result) {
                return result;
            }

            @Override
            public Optional<ResultRecord> findCurrent(UUID queryId, int attempt, Instant now) {
                return Optional.empty();
            }

            @Override
            public Set<ResultKey> findCurrent(Set<ResultKey> queries, Instant now) {
                return Set.of();
            }

            @Override
            public void revoke(UUID queryId, int attempt, Instant revokedAt) {
                operations.add("revoke");
            }
        };
        return new ResultAccessService(paths, repository, Clock.systemUTC(), Duration.ofMinutes(5),
                "cleanup-secret", URI.create("http://gateway.test/api/query-results/download"));
    }

    private static FlinkJobGateway gateway(List<String> operations, boolean fail) {
        return new FlinkJobGateway() {
            @Override
            public void submit(QueryJob job, String resultPath, String jobToken) {
            }

            @Override
            public void cancel(QueryJob job) {
                operations.add("cancel-cr");
                if (fail) {
                    throw new IllegalStateException("Flink CR deletion failed");
                }
            }
        };
    }

    private static QueryJob job() {
        Instant now = Instant.parse("2026-08-18T11:00:00Z");
        return new QueryJob(UUID.randomUUID(), 0, QueryStatus.RUNNING, "EXPORT", "owner-a", "tenant-a", "{}",
                "sales", "reporting", "SELECT id FROM orders", null, now, now, "CSV");
    }
}
