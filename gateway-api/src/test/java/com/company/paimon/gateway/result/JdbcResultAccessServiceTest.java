package com.company.paimon.gateway.result;

import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryStatus;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import javax.sql.DataSource;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcResultAccessServiceTest {

    private static final Instant NOW = Instant.parse("2026-08-18T10:00:00Z");

    @TempDir
    Path resultRoot;

    private DataSource dataSource;
    private ResultPathFactory paths;

    @BeforeEach
    void migrateDatabase() {
        dataSource = new DriverManagerDataSource(
                "jdbc:h2:mem:results-" + UUID.randomUUID() + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1", "sa", "");
        Flyway.configure().dataSource(dataSource).load().migrate();
        paths = new ResultPathFactory(resultRoot.toUri());
    }

    @Test
    void completedMetadataRemainsDownloadableAfterServiceRestart() throws Exception {
        QueryJob job = finishedJob();
        Path output = output(job, "data.csv");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "id\n1\n");
        ResultAccessService first = service();

        ResultAccessService.ResultMetadata metadata = first.recordCompleted(job, output.toUri(), "CSV");
        ResultAccessService restarted = service();
        ResultAccessService.DownloadGrant grant = restarted.authorizeDownload(
                job.queryId(), job.attempt(), job.tenantId(), job.requesterId());

        assertThat(metadata.resultUri()).isEqualTo(output.toUri());
        assertThat(metadata.size()).isEqualTo(5);
        assertThat(metadata.checksum()).hasSize(64);
        assertThat(grant.url().toString()).startsWith("http://gateway.test/api/query-results/download?token=");
        assertThat(restarted.download(grant.url()).output()).isEqualTo(output);
    }

    @Test
    void revocationFromAnotherServiceInvalidatesAnExistingGrant() throws Exception {
        QueryJob job = finishedJob();
        Path output = output(job, "data.csv");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "id\n1\n");
        ResultAccessService issuer = service();
        issuer.recordCompleted(job, output.toUri(), "CSV");
        ResultAccessService.DownloadGrant grant = issuer.authorizeDownload(
                job.queryId(), job.attempt(), job.tenantId(), job.requesterId());

        service().revoke(job.queryId(), job.attempt());

        assertThatThrownBy(() -> issuer.download(grant.url()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Result is unavailable");
    }

    @Test
    void revocationTombstoneRejectsLateResultPublication() throws Exception {
        QueryJob job = finishedJob();
        Path output = output(job, "data.csv");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "id\n1\n");
        ResultAccessService access = service();
        access.revoke(job.queryId(), job.attempt());

        assertThatThrownBy(() -> access.recordCompleted(job, output.toUri(), "CSV"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Result access was revoked");
        assertThat(new JdbcTemplate(dataSource).queryForObject(
                "SELECT count(*) FROM query_result", Integer.class)).isZero();
    }

    @Test
    void revocationRejectsReplayOfPreviouslyPublishedResult() throws Exception {
        QueryJob job = finishedJob();
        Path output = output(job, "data.csv");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "id\n1\n");
        ResultAccessService access = service();
        access.recordCompleted(job, output.toUri(), "CSV");
        access.revoke(job.queryId(), job.attempt());

        assertThatThrownBy(() -> access.recordCompleted(job, output.toUri(), "CSV"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Result access was revoked");
    }

    @Test
    void completedOutputMustMatchIssuedPrefixAndFormat() throws Exception {
        QueryJob job = finishedJob();
        Path outside = resultRoot.resolve("other/data.csv");
        Files.createDirectories(outside.getParent());
        Files.writeString(outside, "id\n1\n");

        assertThatThrownBy(() -> service().recordCompleted(job, outside.toUri(), "CSV"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("output must match the issued result URI contract");
    }

    @Test
    void repeatedPublicationIsIdempotentButConflictingPublicationFailsClosed() throws Exception {
        QueryJob job = finishedJob();
        Path csv = output(job, "data.csv");
        Path parquet = output(job, "data.parquet");
        Files.createDirectories(csv.getParent());
        Files.writeString(csv, "id\n1\n");
        Files.writeString(parquet, "different-result");
        ResultAccessService access = service();

        ResultAccessService.ResultMetadata first = access.recordCompleted(job, csv.toUri(), "CSV");
        ResultAccessService.ResultMetadata replay = access.recordCompleted(job, csv.toUri(), "CSV");

        assertThat(replay).isEqualTo(first);
        assertThatThrownBy(() -> access.recordCompleted(job, parquet.toUri(), "PARQUET"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Conflicting result publication");
        assertThat(new JdbcTemplate(dataSource).queryForObject(
                "SELECT COUNT(*) FROM query_result WHERE query_id = ? AND attempt = ?",
                Integer.class,
                job.queryId(),
                job.attempt())).isOne();
    }

    @Test
    void repeatedPublicationWithAdvancingClockReusesOriginalTimestamps() throws Exception {
        QueryJob job = finishedJob();
        Path csv = output(job, "data.csv");
        Files.createDirectories(csv.getParent());
        Files.writeString(csv, "id\n1\n");
        MutableClock clock = new MutableClock(NOW);
        ResultAccessService access = service(clock);

        ResultAccessService.ResultMetadata first = access.recordCompleted(job, csv.toUri(), "CSV");
        Instant storedCreatedAt = new JdbcTemplate(dataSource).queryForObject(
                "SELECT created_at FROM query_result WHERE query_id = ? AND attempt = ?",
                java.sql.Timestamp.class,
                job.queryId(),
                job.attempt()).toInstant();
        clock.advance(Duration.ofMinutes(2));

        ResultAccessService.ResultMetadata replay = access.recordCompleted(job, csv.toUri(), "CSV");

        assertThat(replay).isEqualTo(first);
        assertThat(new JdbcTemplate(dataSource).queryForObject(
                "SELECT created_at FROM query_result WHERE query_id = ? AND attempt = ?",
                java.sql.Timestamp.class,
                job.queryId(),
                job.attempt()).toInstant()).isEqualTo(storedCreatedAt);
    }

    @Test
    void downloadRejectsContentMutationWithSameSize() throws Exception {
        QueryJob job = finishedJob();
        Path output = output(job, "data.csv");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "id\n1\n");
        ResultAccessService access = service();
        access.recordCompleted(job, output.toUri(), "CSV");
        ResultAccessService.DownloadGrant grant = access.authorizeDownload(
                job.queryId(), job.attempt(), job.tenantId(), job.requesterId());

        Files.writeString(output, "id\n2\n");

        assertThatThrownBy(() -> access.download(grant.url()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Result is unavailable");
    }

    @Test
    void downloadRejectsTruncatedOrReplacedFile() throws Exception {
        QueryJob job = finishedJob();
        Path output = output(job, "data.csv");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "id\n1\n");
        ResultAccessService access = service();
        access.recordCompleted(job, output.toUri(), "CSV");
        ResultAccessService.DownloadGrant grant = access.authorizeDownload(
                job.queryId(), job.attempt(), job.tenantId(), job.requesterId());

        Files.delete(output);
        Files.writeString(output, "x");

        assertThatThrownBy(() -> access.download(grant.url()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Result is unavailable");
    }

    @Test
    void downloadRejectsSymlinkReplacement() throws Exception {
        QueryJob job = finishedJob();
        Path output = output(job, "data.csv");
        Files.createDirectories(output.getParent());
        Files.writeString(output, "id\n1\n");
        ResultAccessService access = service();
        access.recordCompleted(job, output.toUri(), "CSV");
        ResultAccessService.DownloadGrant grant = access.authorizeDownload(
                job.queryId(), job.attempt(), job.tenantId(), job.requesterId());
        Path replacement = resultRoot.resolve("replacement.csv");
        Files.writeString(replacement, "id\n1\n");
        Files.delete(output);
        Files.createSymbolicLink(output, replacement);

        assertThatThrownBy(() -> access.download(grant.url()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Result is unavailable");
    }

    @Test
    void downloadRejectsStoredPathOutsideIssuedResultContract() throws Exception {
        QueryJob job = finishedJob();
        Path outside = Files.createTempFile(resultRoot.getParent(), "outside-result-", ".csv");
        Files.writeString(outside, "id\n1\n");
        new JdbcQueryResultRepository(new JdbcTemplate(dataSource)).save(new QueryResultRepository.ResultRecord(
                job.queryId(), job.attempt(), job.tenantId(), job.requesterId(), "CSV", outside.toUri(),
                Files.size(outside), "0".repeat(64), NOW.plus(Duration.ofMinutes(5)), NOW));
        ResultAccessService access = service();
        ResultAccessService.DownloadGrant grant = access.authorizeDownload(
                job.queryId(), job.attempt(), job.tenantId(), job.requesterId());

        assertThatThrownBy(() -> access.download(grant.url()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Result is unavailable");
    }

    @Test
    void batchCurrentResultLookupUsesOneParameterizedQuery() {
        UUID active = UUID.randomUUID();
        UUID expired = UUID.randomUUID();
        UUID revoked = UUID.randomUUID();
        UUID missing = UUID.randomUUID();
        JdbcTemplate setup = new JdbcTemplate(dataSource);
        insertResult(setup, active, NOW.plusSeconds(60));
        insertResult(setup, expired, NOW.minusSeconds(1));
        insertResult(setup, revoked, NOW.plusSeconds(60));
        setup.update("INSERT INTO query_result_revocation (query_id, attempt, revoked_at) VALUES (?, 0, ?)",
                revoked, java.sql.Timestamp.from(NOW));
        CountingJdbcTemplate counting = new CountingJdbcTemplate(dataSource);
        QueryResultRepository repository = new JdbcQueryResultRepository(counting);
        Set<QueryResultRepository.ResultKey> requested = Set.of(
                new QueryResultRepository.ResultKey(active, 0),
                new QueryResultRepository.ResultKey(expired, 0),
                new QueryResultRepository.ResultKey(revoked, 0),
                new QueryResultRepository.ResultKey(missing, 0));

        Set<QueryResultRepository.ResultKey> current = repository.findCurrent(requested, NOW);

        assertThat(current).containsExactly(new QueryResultRepository.ResultKey(active, 0));
        assertThat(counting.queryCount).isOne();
        assertThat(counting.lastSql).doesNotContain(
                active.toString(), expired.toString(), revoked.toString(), missing.toString());
        assertThat(counting.lastArguments).hasSize(9).contains(active, expired, revoked, missing);
    }

    @Test
    void emptyBatchCurrentResultLookupSkipsDatabase() {
        CountingJdbcTemplate counting = new CountingJdbcTemplate(dataSource);
        QueryResultRepository repository = new JdbcQueryResultRepository(counting);

        assertThat(repository.findCurrent(Set.of(), NOW)).isEmpty();
        assertThat(counting.queryCount).isZero();
    }

    private ResultAccessService service() {
        return service(Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private ResultAccessService service(Clock clock) {
        return new ResultAccessService(
                paths,
                new JdbcQueryResultRepository(new JdbcTemplate(dataSource)),
                clock,
                Duration.ofMinutes(5),
                "test-signing-secret",
                URI.create("http://gateway.test/api/query-results/download"));
    }

    private Path output(QueryJob job, String fileName) {
        return Path.of(URI.create(paths.resultPath(job.tenantId(), job.queryId(), job.attempt()))).resolve(fileName);
    }

    private static QueryJob finishedJob() {
        return new QueryJob(
                UUID.randomUUID(), 0, QueryStatus.FINISHED, "EXPORT", "owner-a", "tenant-a", "{}",
                "sales", "reporting", "SELECT id FROM orders", null, NOW, NOW, "CSV");
    }

    private static void insertResult(JdbcTemplate jdbc, UUID queryId, Instant expiresAt) {
        jdbc.update("""
                        INSERT INTO query_result (
                            query_id, attempt, tenant_id, requester_id, format, result_uri,
                            size_bytes, checksum_sha256, expires_at, created_at)
                        VALUES (?, 0, 'tenant-a', 'owner-a', 'CSV', ?, 1, ?, ?, ?)
                        """,
                queryId,
                "file:///results/" + queryId + "/data.csv",
                "a".repeat(64),
                java.sql.Timestamp.from(expiresAt),
                java.sql.Timestamp.from(NOW));
    }

    private static final class CountingJdbcTemplate extends JdbcTemplate {
        private int queryCount;
        private String lastSql;
        private Object[] lastArguments;

        private CountingJdbcTemplate(DataSource dataSource) {
            super(dataSource);
        }

        @Override
        public <T> List<T> query(String sql, RowMapper<T> rowMapper, Object... args) {
            queryCount++;
            lastSql = sql;
            lastArguments = args.clone();
            return super.query(sql, rowMapper, args);
        }
    }

    private static final class MutableClock extends Clock {
        private Instant now;

        private MutableClock(Instant now) {
            this.now = now;
        }

        private void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
