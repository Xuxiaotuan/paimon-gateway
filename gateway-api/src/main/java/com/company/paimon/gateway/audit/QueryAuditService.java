package com.company.paimon.gateway.audit;

import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryCallback;
import com.company.paimon.gateway.result.ResultAccessService;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

@Service
public class QueryAuditService {

    private static final int MAX_SUMMARY_LENGTH = 256;
    private static final int MAX_QUERY_LIMIT = 500;

    private final JdbcTemplate jdbc;
    private final Clock clock;

    public QueryAuditService(JdbcTemplate jdbc, Clock clock) {
        this.jdbc = Objects.requireNonNull(jdbc, "jdbc");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public void recordRejected(TrustedRequestContext context, String sql, String detail) {
        Objects.requireNonNull(context, "context");
        record(context.tenantId(), context.requesterId(), EventType.QUERY_REJECTED, null, null, null, sql, detail);
    }

    public void recordSubmitted(QueryJob job, String originalSql) {
        recordSubmitted(job, fingerprint(originalSql));
    }

    public void recordSubmitted(QueryJob job, SqlFingerprint fingerprint) {
        Objects.requireNonNull(job, "job");
        insert(
                job.tenantId(),
                job.requesterId(),
                EventType.QUERY_SUBMITTED,
                job.queryId(),
                job.attempt(),
                job.queryId(),
                Objects.requireNonNull(fingerprint, "fingerprint"),
                "SUBMITTED");
    }

    public static SqlFingerprint fingerprint(String sql) {
        requireText(sql, "sql");
        return new SqlFingerprint(sha256(sql), maskedSummary(sql));
    }

    public void recordCallback(QueryJob job, QueryCallback callback, boolean applied) {
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(callback, "callback");
        recordFingerprint(
                job,
                EventType.QUERY_CALLBACK,
                callback.eventId(),
                callback.status().name() + ":ACCEPTED");
    }

    public void recordDownload(ResultAccessService.ValidatedDownload download, DownloadOutcome outcome) {
        Objects.requireNonNull(download, "download");
        recordFingerprint(
                download.tenantId(),
                download.requesterId(),
                download.queryId(),
                download.attempt(),
                EventType.QUERY_DOWNLOAD,
                null,
                Objects.requireNonNull(outcome, "outcome").name());
    }

    public void recordCancelled(QueryJob job, CancellationOutcome outcome) {
        recordFingerprint(
                Objects.requireNonNull(job, "job"),
                EventType.QUERY_CANCELLED,
                null,
                Objects.requireNonNull(outcome, "outcome").name());
    }

    public List<AuditEvent> find(String tenantId, EventType eventType, UUID queryId, int limit) {
        requireText(tenantId, "tenantId");
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        StringBuilder sql = new StringBuilder("""
                SELECT audit_id, tenant_id, requester_id, event_type, query_id,
                       attempt, sql_sha256, sql_summary, detail, created_at
                FROM query_audit_event
                WHERE tenant_id = ?
                """);
        List<Object> arguments = new ArrayList<>();
        arguments.add(tenantId);
        if (eventType != null) {
            sql.append(" AND event_type = ?");
            arguments.add(eventType.name());
        }
        if (queryId != null) {
            sql.append(" AND query_id = ?");
            arguments.add(queryId);
        }
        sql.append(" ORDER BY created_at DESC, audit_id DESC LIMIT ?");
        arguments.add(Math.min(limit, MAX_QUERY_LIMIT));
        return jdbc.query(sql.toString(), this::auditEvent, arguments.toArray());
    }

    private void record(
            String tenantId,
            String requesterId,
            EventType eventType,
            UUID queryId,
            Integer attempt,
            UUID sourceEventId,
            String sql,
            String detail) {
        requireText(sql, "sql");
        requireText(detail, "detail");
        insert(
                tenantId,
                requesterId,
                eventType,
                queryId,
                attempt,
                sourceEventId,
                fingerprint(sql),
                detail);
    }

    private void recordFingerprint(
            QueryJob job,
            EventType eventType,
            UUID sourceEventId,
            String detail) {
        recordFingerprint(
                job.tenantId(), job.requesterId(), job.queryId(), job.attempt(), eventType, sourceEventId, detail);
    }

    private void recordFingerprint(
            String tenantId,
            String requesterId,
            UUID queryId,
            int attempt,
            EventType eventType,
            UUID sourceEventId,
            String detail) {
        List<SqlFingerprint> fingerprints = jdbc.query("""
                        SELECT sql_sha256, sql_summary
                        FROM query_audit_event
                        WHERE tenant_id = ? AND query_id = ? AND attempt = ?
                          AND event_type = 'QUERY_SUBMITTED'
                        ORDER BY audit_id
                        LIMIT 1
                        """,
                (resultSet, rowNumber) -> new SqlFingerprint(
                        resultSet.getString("sql_sha256"), resultSet.getString("sql_summary")),
                tenantId,
                queryId,
                attempt);
        if (fingerprints.isEmpty()) {
            throw new IllegalStateException("Submitted query audit event is missing");
        }
        insert(
                tenantId,
                requesterId,
                eventType,
                queryId,
                attempt,
                sourceEventId,
                fingerprints.get(0),
                detail);
    }

    private void insert(
            String tenantId,
            String requesterId,
            EventType eventType,
            UUID queryId,
            Integer attempt,
            UUID sourceEventId,
            SqlFingerprint fingerprint,
            String detail) {
        try {
            jdbc.update("""
                            INSERT INTO query_audit_event (
                                tenant_id, requester_id, event_type, query_id, attempt,
                                source_event_id, callback_event_id,
                                sql_sha256, sql_summary, detail, created_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                    tenantId,
                    requesterId,
                    eventType.name(),
                    queryId,
                    attempt,
                    eventType == EventType.QUERY_SUBMITTED ? sourceEventId : null,
                    eventType == EventType.QUERY_CALLBACK ? sourceEventId : null,
                    fingerprint.sha256(),
                    fingerprint.summary(),
                    detail,
                    Timestamp.from(clock.instant()));
        } catch (DuplicateKeyException duplicate) {
            if (sourceEventId == null) {
                throw duplicate;
            }
        }
    }

    private AuditEvent auditEvent(ResultSet resultSet, int rowNumber) throws SQLException {
        return new AuditEvent(
                resultSet.getLong("audit_id"),
                resultSet.getString("tenant_id"),
                resultSet.getString("requester_id"),
                EventType.valueOf(resultSet.getString("event_type")),
                resultSet.getObject("query_id", UUID.class),
                resultSet.getObject("attempt", Integer.class),
                resultSet.getString("sql_sha256"),
                resultSet.getString("sql_summary"),
                resultSet.getString("detail"),
                resultSet.getTimestamp("created_at").toInstant());
    }

    private static String sha256(String sql) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(sql.getBytes(StandardCharsets.UTF_8)));
        } catch (GeneralSecurityException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    private static String maskedSummary(String sql) {
        StringBuilder masked = new StringBuilder(sql.length());
        for (int index = 0; index < sql.length();) {
            char current = sql.charAt(index);
            if (current == '-' && index + 1 < sql.length() && sql.charAt(index + 1) == '-') {
                index = skipLineComment(sql, index + 2);
                masked.append(' ');
            } else if (current == '/' && index + 1 < sql.length() && sql.charAt(index + 1) == '*') {
                index = skipBlockComment(sql, index + 2);
                masked.append(' ');
            } else if (current == '\'') {
                index = skipQuotedLiteral(sql, index + 1);
                masked.append('?');
            } else if (current == '$') {
                int end = dollarQuotedLiteralEnd(sql, index);
                if (end > index) {
                    index = end;
                    masked.append('?');
                } else {
                    masked.append(current);
                    index++;
                }
            } else if (Character.isDigit(current) && startsNumber(sql, index)) {
                index = skipNumber(sql, index);
                masked.append('?');
            } else {
                masked.append(current);
                index++;
            }
        }
        String normalized = masked.toString().trim().replaceAll("\\s+", " ");
        return normalized.length() <= MAX_SUMMARY_LENGTH
                ? normalized
                : normalized.substring(0, MAX_SUMMARY_LENGTH);
    }

    private static int skipLineComment(String sql, int index) {
        while (index < sql.length() && sql.charAt(index) != '\n' && sql.charAt(index) != '\r') {
            index++;
        }
        return index;
    }

    private static int skipBlockComment(String sql, int index) {
        int depth = 1;
        while (index < sql.length() && depth > 0) {
            if (index + 1 < sql.length() && sql.charAt(index) == '/' && sql.charAt(index + 1) == '*') {
                depth++;
                index += 2;
            } else if (index + 1 < sql.length()
                    && sql.charAt(index) == '*' && sql.charAt(index + 1) == '/') {
                depth--;
                index += 2;
            } else {
                index++;
            }
        }
        return index;
    }

    private static int skipQuotedLiteral(String sql, int index) {
        while (index < sql.length()) {
            if (sql.charAt(index) == '\\' && index + 1 < sql.length()) {
                index += 2;
            } else if (sql.charAt(index) != '\'') {
                index++;
            } else if (index + 1 < sql.length() && sql.charAt(index + 1) == '\'') {
                index += 2;
            } else {
                return index + 1;
            }
        }
        return index;
    }

    private static int dollarQuotedLiteralEnd(String sql, int index) {
        int tagEnd = sql.indexOf('$', index + 1);
        if (tagEnd < 0) {
            return -1;
        }
        for (int tagIndex = index + 1; tagIndex < tagEnd; tagIndex++) {
            char tagCharacter = sql.charAt(tagIndex);
            if (!Character.isLetterOrDigit(tagCharacter) && tagCharacter != '_') {
                return -1;
            }
        }
        String delimiter = sql.substring(index, tagEnd + 1);
        int literalEnd = sql.indexOf(delimiter, tagEnd + 1);
        return literalEnd < 0 ? sql.length() : literalEnd + delimiter.length();
    }

    private static boolean startsNumber(String sql, int index) {
        if (index == 0) {
            return true;
        }
        char previous = sql.charAt(index - 1);
        return !Character.isLetterOrDigit(previous) && previous != '_' && previous != '$';
    }

    private static int skipNumber(String sql, int index) {
        while (index < sql.length()) {
            char current = sql.charAt(index);
            if (Character.isLetterOrDigit(current) || current == '_' || current == '.') {
                index++;
            } else if ((current == '+' || current == '-')
                    && index > 0
                    && (sql.charAt(index - 1) == 'e' || sql.charAt(index - 1) == 'E'
                        || sql.charAt(index - 1) == 'p' || sql.charAt(index - 1) == 'P')) {
                index++;
            } else {
                break;
            }
        }
        return index;
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }

    public enum EventType {
        QUERY_REJECTED,
        QUERY_SUBMITTED,
        QUERY_CALLBACK,
        QUERY_DOWNLOAD,
        QUERY_CANCELLED
    }

    public enum DownloadOutcome {
        SUCCESS,
        FAILED
    }

    public enum CancellationOutcome {
        SUCCESS,
        FAILED,
        PARTIAL_FAILURE
    }

    public record AuditEvent(
            long auditId,
            String tenantId,
            String requesterId,
            EventType eventType,
            UUID queryId,
            Integer attempt,
            String sqlSha256,
            String sqlSummary,
            String detail,
            Instant createdAt) {
    }

    public record SqlFingerprint(String sha256, String summary) {
        public SqlFingerprint {
            requireText(sha256, "sha256");
            Objects.requireNonNull(summary, "summary");
        }
    }
}
