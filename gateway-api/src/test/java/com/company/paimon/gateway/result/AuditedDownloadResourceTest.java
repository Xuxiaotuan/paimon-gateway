package com.company.paimon.gateway.result;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryStatus;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AuditedDownloadResourceTest {

    @TempDir
    Path root;

    @Test
    void auditsSuccessfulCompletedTransferAndFailedOpenWithoutSensitiveDetails() throws Exception {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                "jdbc:h2:mem:download-audit-" + UUID.randomUUID()
                        + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "sa",
                "");
        Flyway.configure().dataSource(dataSource).load().migrate();
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        QueryAuditService audit = new QueryAuditService(
                jdbc, Clock.fixed(Instant.parse("2026-08-20T03:00:00Z"), ZoneOffset.UTC));
        QueryJob job = job();
        audit.recordSubmitted(job, "SELECT id FROM orders WHERE secret = 'download-secret'");
        Path output = root.resolve("data.csv");
        Files.writeString(output, "id\n1\n");
        ResultAccessService.ValidatedDownload download = new ResultAccessService.ValidatedDownload(
                output, job.queryId(), job.attempt(), job.tenantId(), job.requesterId(), Files.size(output));

        try (var input = new AuditedDownloadResource(download, audit).getInputStream()) {
            assertThat(input.readAllBytes()).isEqualTo(Files.readAllBytes(output));
        }
        Files.delete(output);
        assertThatThrownBy(() -> new AuditedDownloadResource(download, audit).getInputStream())
                .isInstanceOf(IOException.class);

        assertThat(audit.find("tenant-a", QueryAuditService.EventType.QUERY_DOWNLOAD, job.queryId(), 100))
                .extracting(QueryAuditService.AuditEvent::detail)
                .containsExactly("FAILED", "SUCCESS");
        assertThat(jdbc.queryForList("SELECT detail FROM query_audit_event").toString())
                .doesNotContain("download-secret", output.toString(), "token=", "signature");
    }

    private static QueryJob job() {
        Instant now = Instant.parse("2026-08-20T03:00:00Z");
        return new QueryJob(
                UUID.randomUUID(), 0, QueryStatus.FINISHED, "EXPORT", "owner-a", "tenant-a", "{}",
                "sales", "reporting", "SELECT id FROM orders", null, now, now, "CSV");
    }
}
