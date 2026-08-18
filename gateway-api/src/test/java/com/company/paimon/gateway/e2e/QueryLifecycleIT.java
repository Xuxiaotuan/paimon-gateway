package com.company.paimon.gateway.e2e;

import com.company.paimon.gateway.job.QueryCleanupService;
import com.company.paimon.gateway.job.QueryCallback;
import com.company.paimon.gateway.job.QueryController;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryStatus;
import com.company.paimon.gateway.job.QuerySubmissionService;
import com.company.paimon.gateway.job.InMemoryQueryJobTransitionStore;
import com.company.paimon.gateway.job.JobTokenService;
import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.result.ResultAccessService;
import com.company.paimon.gateway.result.ResultPathFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueryLifecycleIT {

    @TempDir
    Path resultRoot;

    @Test
    void exportReturns202ThenProducesAuthorizedDownload() throws Exception {
        MutableClock clock = new MutableClock(Instant.parse("2026-08-18T00:00:00Z"));
        ResultAccessService access = new ResultAccessService(resultRoot, clock, Duration.ofMinutes(5), "test-secret");
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore();
        QuerySubmissionService submissions = new QuerySubmissionService(store, (job, path, token) -> { }, new ResultPathFactory(),
                new JobTokenService("job-secret"), clock);
        QueryController controller = new QueryController(submissions,
                () -> java.util.Optional.of(new TrustedRequestContext("tenant-a", "owner-a")));

        var response = controller.submit("export-1", new QueryController.SubmitQueryRequest(
                "EXPORT", "{}", "sales", "reporting", "SELECT id FROM orders"));
        QueryJob submitted = store.find(response.getBody().get("queryId"), 0);
        submissions.applyCallback(new QueryCallback(submitted.queryId(), 0, UUID.randomUUID(), QueryStatus.RUNNING,
                submissions.jobToken(submitted)));
        QueryJob job = submissions.applyCallback(new QueryCallback(submitted.queryId(), 0, UUID.randomUUID(), QueryStatus.FINISHED,
                submissions.jobToken(submitted))).job();
        Path output = output(job);
        Files.createDirectories(output.getParent());
        Files.writeString(output, "id,name\n1,Ada\n");

        ResultAccessService.ResultMetadata result = access.recordCompleted(job, output);
        ResultAccessService.DownloadGrant grant = access.authorizeDownload(job.queryId(), 0, "tenant-a", "owner-a");

        assertThat(response.getStatusCode().value()).isEqualTo(202);
        assertThat(result.size()).isEqualTo(14);
        assertThat(result.checksum()).hasSize(64);
        assertThat(grant.expiresAt()).isEqualTo(Instant.parse("2026-08-18T00:05:00Z"));
        assertThat(access.download(grant.url())).isEqualTo(output);
        assertThatThrownBy(() -> access.authorizeDownload(job.queryId(), 0, "tenant-b", "owner-a"))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void cancelledExportHasNoDownloadableResult() throws Exception {
        MutableClock clock = new MutableClock(Instant.parse("2026-08-18T00:00:00Z"));
        ResultAccessService access = new ResultAccessService(resultRoot, clock, Duration.ofMinutes(5), "test-secret");
        QueryJob job = job(QueryStatus.FINISHED);
        Path output = output(job);
        Files.createDirectories(output.getParent());
        Files.writeString(output, "id\n1\n");
        access.recordCompleted(job, output);
        AtomicBoolean crDeleted = new AtomicBoolean();

        new QueryCleanupService(resultRoot, access, ignored -> crDeleted.set(true)).cancel(job);

        assertThat(crDeleted).isTrue();
        assertThat(Files.exists(output.getParent())).isFalse();
        assertThatThrownBy(() -> access.authorizeDownload(job.queryId(), 0, "tenant-a", "owner-a"))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void expiredResultIsRejected() throws Exception {
        MutableClock clock = new MutableClock(Instant.parse("2026-08-18T00:00:00Z"));
        ResultAccessService access = new ResultAccessService(resultRoot, clock, Duration.ofMinutes(5), "test-secret");
        QueryJob job = job(QueryStatus.FINISHED);
        Path output = output(job);
        Files.createDirectories(output.getParent());
        Files.writeString(output, "id\n1\n");
        access.recordCompleted(job, output);
        ResultAccessService.DownloadGrant grant = access.authorizeDownload(job.queryId(), 0, "tenant-a", "owner-a");
        clock.advance(Duration.ofMinutes(6));

        assertThatThrownBy(() -> access.download(grant.url()))
                .isInstanceOf(SecurityException.class)
                .hasMessage("Download URL has expired");
    }

    private Path output(QueryJob job) {
        String prefix = new ResultPathFactory().resultPath(job.tenantId(), job.queryId(), job.attempt());
        return resultRoot.resolve(prefix).resolve("data.csv");
    }

    private static QueryJob job(QueryStatus status) {
        Instant now = Instant.parse("2026-08-18T00:00:00Z");
        return new QueryJob(UUID.randomUUID(), 0, status, "EXPORT", "owner-a", "tenant-a", "{}",
                "sales", "reporting", "SELECT id FROM orders", null, now, now);
    }

    private static final class MutableClock extends Clock {
        private Instant instant;

        private MutableClock(Instant instant) {
            this.instant = instant;
        }

        void advance(Duration duration) {
            instant = instant.plus(duration);
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return instant;
        }
    }
}
