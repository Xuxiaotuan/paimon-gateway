package com.company.paimon.gateway.job;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.UUID;

import static com.company.paimon.gateway.job.QueryStatus.ANALYZING;
import static com.company.paimon.gateway.job.QueryStatus.SUBMITTED;

public final class JdbcQueryJobStore implements QueryJobStore {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;

    public JdbcQueryJobStore(JdbcTemplate jdbc, PlatformTransactionManager transactionManager) {
        this.jdbc = Objects.requireNonNull(jdbc, "jdbc");
        this.transactions = new TransactionTemplate(
                Objects.requireNonNull(transactionManager, "transactionManager"));
    }

    @Override
    public SubmissionClaim claimSubmission(
            QueryJob candidate,
            String idempotencyKey,
            QueryAuditService.SqlFingerprint originalSql,
            SubmissionAudit audit) {
        Objects.requireNonNull(candidate, "candidate");
        requireText(idempotencyKey, "idempotencyKey");
        Objects.requireNonNull(originalSql, "originalSql");
        Objects.requireNonNull(audit, "audit");
        try {
            return transactions.execute(status -> createOrLoad(candidate, idempotencyKey, originalSql, audit));
        } catch (DuplicateKeyException concurrentClaim) {
            return transactions.execute(status -> loadClaim(candidate, idempotencyKey, originalSql));
        }
    }

    @Override
    public QueryJob find(UUID queryId, int attempt) {
        return findOptional(queryId, attempt).stream().findFirst()
                .orElseThrow(() -> new NoSuchElementException("Query job not found: " + queryId + "/" + attempt));
    }

    @Override
    public List<QueryJob> listOwned(String tenantId, String requesterId, int limit) {
        requireText(tenantId, "tenantId");
        requireText(requesterId, "requesterId");
        if (limit <= 0 || limit > 500) {
            throw new IllegalArgumentException("limit must be between 1 and 500");
        }
        return jdbc.query("""
                        SELECT query_id, attempt, status, intent, requester_id, tenant_id, policy_snapshot,
                               catalog, schema_name, approved_sql, cr_name, created_at, updated_at, export_format,
                               max_rows_override
                        FROM query_job
                        WHERE tenant_id = ? AND requester_id = ? AND intent <> 'RUNTIME_METADATA'
                        ORDER BY updated_at DESC, query_id, attempt
                        LIMIT ?
                        """, this::job, tenantId, requesterId, limit);
    }

    @Override
    public QueryJob findOwned(UUID queryId, int attempt, String tenantId, String requesterId) {
        Objects.requireNonNull(queryId, "queryId");
        requireText(tenantId, "tenantId");
        requireText(requesterId, "requesterId");
        return jdbc.query("""
                        SELECT query_id, attempt, status, intent, requester_id, tenant_id, policy_snapshot,
                               catalog, schema_name, approved_sql, cr_name, created_at, updated_at, export_format,
                               max_rows_override
                        FROM query_job
                        WHERE query_id = ? AND attempt = ? AND tenant_id = ? AND requester_id = ?
                          AND intent <> 'RUNTIME_METADATA'
                        """, this::job, queryId, attempt, tenantId, requesterId).stream().findFirst()
                .orElseThrow(() -> new NoSuchElementException("Query job was not found"));
    }

    @Override
    public List<QueryJob> reconcilable(int limit) {
        if (limit <= 0 || limit > 500) {
            throw new IllegalArgumentException("limit must be between 1 and 500");
        }
        return jdbc.query("""
                        SELECT query_id, attempt, status, intent, requester_id, tenant_id, policy_snapshot,
                               catalog, schema_name, approved_sql, cr_name, created_at, updated_at, export_format,
                               max_rows_override
                        FROM query_job
                        WHERE status IN ('SUBMITTED', 'RUNNING')
                        ORDER BY updated_at, query_id, attempt
                        LIMIT ?
                        """, this::job, limit);
    }

    @Override
    public List<QueryJob> pendingDispatches(Instant now, int limit) {
        Objects.requireNonNull(now, "now");
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        return jdbc.query("""
                        SELECT j.query_id, j.attempt, j.status, j.intent, j.requester_id, j.tenant_id,
                               j.policy_snapshot, j.catalog, j.schema_name, j.approved_sql, j.cr_name,
                               j.created_at, j.updated_at, j.export_format, j.max_rows_override
                        FROM query_dispatch_outbox d
                        JOIN query_job j ON j.query_id = d.query_id AND j.attempt = d.attempt
                        WHERE j.status IN ('SUBMITTED', 'RUNNING')
                          AND ((d.dispatch_state = 'PENDING' AND d.next_attempt_at <= ?)
                           OR (d.dispatch_state = 'DISPATCHING' AND d.lease_until <= ?))
                        ORDER BY CASE
                                     WHEN d.dispatch_state = 'PENDING' THEN d.next_attempt_at
                                     ELSE d.lease_until
                                 END,
                                 d.updated_at, d.created_at, d.query_id, d.attempt
                        LIMIT ?
                        """, this::job, timestamp(now), timestamp(now), limit);
    }

    @Override
    public List<QueryJob> pendingCancellations(Instant now, int limit) {
        Objects.requireNonNull(now, "now");
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        return jdbc.query("""
                        SELECT j.query_id, j.attempt, j.status, j.intent, j.requester_id, j.tenant_id,
                               j.policy_snapshot, j.catalog, j.schema_name, j.approved_sql, j.cr_name,
                               j.created_at, j.updated_at, j.export_format, j.max_rows_override
                        FROM query_dispatch_outbox d
                        JOIN query_job j ON j.query_id = d.query_id AND j.attempt = d.attempt
                        WHERE d.dispatch_state = 'CANCEL_PENDING'
                          AND d.next_attempt_at <= ?
                          AND (d.lease_until IS NULL OR d.lease_until <= ?)
                        ORDER BY d.next_attempt_at, d.updated_at, d.created_at, d.query_id, d.attempt
                        LIMIT ?
                        """, this::job, timestamp(now), timestamp(now), limit);
    }

    @Override
    public boolean claimDispatch(QueryJob job, Instant now, Instant leaseUntil) {
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(now, "now");
        Objects.requireNonNull(leaseUntil, "leaseUntil");
        return jdbc.update("""
                        UPDATE query_dispatch_outbox
                        SET dispatch_state = 'DISPATCHING', lease_until = ?, updated_at = ?,
                            dispatch_attempt_count = dispatch_attempt_count + 1
                        WHERE query_id = ? AND attempt = ?
                          AND ((dispatch_state = 'PENDING' AND next_attempt_at <= ?)
                               OR (dispatch_state = 'DISPATCHING' AND lease_until <= ?))
                          AND EXISTS (
                              SELECT 1 FROM query_job j
                              WHERE j.query_id = query_dispatch_outbox.query_id
                                AND j.attempt = query_dispatch_outbox.attempt
                                AND j.status IN ('SUBMITTED', 'RUNNING'))
                        """,
                timestamp(leaseUntil), timestamp(now), job.queryId(), job.attempt(),
                timestamp(now), timestamp(now)) == 1;
    }

    @Override
    public DispatchMarkResult markDispatched(
            QueryJob job, Instant dispatchedAt, Instant cancellationLeaseUntil) {
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(dispatchedAt, "dispatchedAt");
        Objects.requireNonNull(cancellationLeaseUntil, "cancellationLeaseUntil");
        int updated = jdbc.update("""
                        UPDATE query_dispatch_outbox
                        SET dispatch_state = 'DISPATCHED', lease_until = NULL,
                            dispatched_at = ?, updated_at = ?
                        WHERE query_id = ? AND attempt = ? AND dispatch_state = 'DISPATCHING'
                """,
                timestamp(dispatchedAt), timestamp(dispatchedAt), job.queryId(), job.attempt());
        if (updated == 1) {
            return DispatchMarkResult.DISPATCHED;
        }
        int cancellationPending = jdbc.update("""
                        UPDATE query_dispatch_outbox
                        SET dispatch_state = 'CANCEL_PENDING', lease_until = ?, next_attempt_at = ?, updated_at = ?,
                            dispatch_attempt_count = dispatch_attempt_count + 1
                        WHERE query_id = ? AND attempt = ? AND dispatch_state = 'CANCELLED'
                        """,
                timestamp(cancellationLeaseUntil), timestamp(dispatchedAt), timestamp(dispatchedAt),
                job.queryId(), job.attempt());
        if (cancellationPending == 1) {
            return DispatchMarkResult.CANCEL_PENDING;
        }
        String state = dispatchState(job);
        if ("CANCEL_PENDING".equals(state)) {
            return DispatchMarkResult.CANCEL_PENDING;
        }
        throw new IllegalStateException("Query dispatch claim is no longer held");
    }

    @Override
    public void releaseDispatch(QueryJob job, Instant updatedAt, Instant nextAttemptAt) {
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(updatedAt, "updatedAt");
        Objects.requireNonNull(nextAttemptAt, "nextAttemptAt");
        jdbc.update("""
                        UPDATE query_dispatch_outbox
                        SET dispatch_state = 'PENDING', lease_until = NULL, updated_at = ?, next_attempt_at = ?
                        WHERE query_id = ? AND attempt = ? AND dispatch_state = 'DISPATCHING'
                        """,
                timestamp(updatedAt), timestamp(nextAttemptAt), job.queryId(), job.attempt());
    }

    @Override
    public CancellationClaimResult claimCancellation(QueryJob job, Instant cancelledAt) {
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(cancelledAt, "cancelledAt");
        return transactions.execute(status -> {
            QueryJob current = lockJob(job.queryId(), job.attempt());
            if (current.status().isTerminal()) {
                return CancellationClaimResult.TERMINAL;
            }
            jdbc.update("""
                            UPDATE query_dispatch_outbox
                            SET dispatch_state = 'CANCELLED', lease_until = NULL, next_attempt_at = ?, updated_at = ?
                            WHERE query_id = ? AND attempt = ?
                              AND dispatch_state IN ('PENDING', 'DISPATCHING', 'DISPATCHED')
                            """,
                    timestamp(cancelledAt), timestamp(cancelledAt), job.queryId(), job.attempt());
            return CancellationClaimResult.CLAIMED;
        });
    }

    @Override
    public boolean claimCancellation(QueryJob job, Instant now, Instant leaseUntil) {
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(now, "now");
        Objects.requireNonNull(leaseUntil, "leaseUntil");
        return jdbc.update("""
                        UPDATE query_dispatch_outbox
                        SET lease_until = ?, updated_at = ?,
                            dispatch_attempt_count = dispatch_attempt_count + 1
                        WHERE query_id = ? AND attempt = ? AND dispatch_state = 'CANCEL_PENDING'
                          AND next_attempt_at <= ?
                          AND (lease_until IS NULL OR lease_until <= ?)
                        """,
                timestamp(leaseUntil), timestamp(now), job.queryId(), job.attempt(),
                timestamp(now), timestamp(now)) == 1;
    }

    @Override
    public void completeCancellation(QueryJob job, Instant cancelledAt) {
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(cancelledAt, "cancelledAt");
        jdbc.update("""
                        UPDATE query_dispatch_outbox
                        SET dispatch_state = 'CANCELLED', lease_until = NULL,
                            next_attempt_at = ?, updated_at = ?
                        WHERE query_id = ? AND attempt = ? AND dispatch_state = 'CANCEL_PENDING'
                        """,
                timestamp(cancelledAt), timestamp(cancelledAt), job.queryId(), job.attempt());
    }

    @Override
    public void releaseCancellation(QueryJob job, Instant updatedAt, Instant nextAttemptAt) {
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(updatedAt, "updatedAt");
        Objects.requireNonNull(nextAttemptAt, "nextAttemptAt");
        jdbc.update("""
                        UPDATE query_dispatch_outbox
                        SET lease_until = NULL, next_attempt_at = ?, updated_at = ?
                        WHERE query_id = ? AND attempt = ? AND dispatch_state = 'CANCEL_PENDING'
                        """,
                timestamp(nextAttemptAt), timestamp(updatedAt), job.queryId(), job.attempt());
    }

    @Override
    public QueryJobTransitionResult claimAndApply(
            QueryJobTransition transition,
            QueryJobStateMachine stateMachine,
            Instant updatedAt) {
        Objects.requireNonNull(transition, "transition");
        Objects.requireNonNull(stateMachine, "stateMachine");
        Objects.requireNonNull(updatedAt, "updatedAt");
        return transactions.execute(status -> applyTransition(transition, stateMachine, updatedAt));
    }

    private SubmissionClaim createOrLoad(
            QueryJob candidate,
            String idempotencyKey,
            QueryAuditService.SqlFingerprint originalSql,
            SubmissionAudit audit) {
        List<ClaimedJob> existing = claimed(candidate.tenantId(), idempotencyKey, false);
        if (!existing.isEmpty()) {
            return matching(existing.get(0), candidate, originalSql);
        }

        QueryJob submitted = candidate.withStatus(SUBMITTED, candidate.updatedAt());
        jdbc.update("""
                        INSERT INTO query_job (
                            query_id, attempt, status, intent, requester_id, tenant_id, policy_snapshot,
                            catalog, schema_name, approved_sql, cr_name, created_at, updated_at, export_format,
                            max_rows_override)
                        VALUES (?, ?, ?, ?, ?, ?, CAST(? AS JSONB), ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                submitted.queryId(), submitted.attempt(), submitted.status().name(), submitted.intent(),
                submitted.requesterId(), submitted.tenantId(), submitted.policySnapshot(), submitted.catalog(),
                submitted.schema(), submitted.sql(), submitted.crName(), timestamp(submitted.createdAt()),
                timestamp(submitted.updatedAt()), submitted.exportFormat(), submitted.maxRowsOverride());
        jdbc.update("""
                        INSERT INTO query_job_transition_event (
                            query_id, attempt, event_id, from_status, to_status, created_at)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                submitted.queryId(), submitted.attempt(), submissionEventId(submitted),
                ANALYZING.name(), SUBMITTED.name(), timestamp(submitted.updatedAt()));
        jdbc.update("""
                        INSERT INTO query_submission_claim (
                            tenant_id, idempotency_key, query_id, attempt, original_sql_sha256,
                            submission_fingerprint_sha256, created_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                submitted.tenantId(), idempotencyKey, submitted.queryId(), submitted.attempt(),
                originalSql.sha256(), submissionFingerprint(submitted, originalSql.sha256()),
                timestamp(submitted.createdAt()));
        jdbc.update("""
                        INSERT INTO query_dispatch_outbox (
                            query_id, attempt, dispatch_state, lease_until, created_at, updated_at, dispatched_at,
                            dispatch_attempt_count, next_attempt_at)
                        VALUES (?, ?, 'PENDING', NULL, ?, ?, NULL, 0, ?)
                        """,
                submitted.queryId(), submitted.attempt(), timestamp(submitted.createdAt()),
                timestamp(submitted.updatedAt()), timestamp(submitted.createdAt()));
        audit.record(submitted, originalSql);
        return new SubmissionClaim(submitted, true);
    }

    private SubmissionClaim loadClaim(
            QueryJob candidate,
            String idempotencyKey,
            QueryAuditService.SqlFingerprint originalSql) {
        List<ClaimedJob> existing = claimed(candidate.tenantId(), idempotencyKey, true);
        if (existing.isEmpty()) {
            throw new IllegalStateException("Concurrent query submission claim was not committed");
        }
        return matching(existing.get(0), candidate, originalSql);
    }

    private SubmissionClaim matching(
            ClaimedJob claimed,
            QueryJob candidate,
            QueryAuditService.SqlFingerprint originalSql) {
        if (!claimed.submissionFingerprintSha256().equals(submissionFingerprint(candidate, originalSql.sha256()))) {
            throw new QuerySubmissionConflictException(
                    "Idempotency key is already bound to a different query submission");
        }
        return new SubmissionClaim(claimed.job(), false);
    }

    private List<ClaimedJob> claimed(String tenantId, String idempotencyKey, boolean lock) {
        return jdbc.query("""
                        SELECT j.query_id, j.attempt, j.status, j.intent, j.requester_id, j.tenant_id,
                               j.policy_snapshot, j.catalog, j.schema_name, j.approved_sql, j.cr_name,
                               j.created_at, j.updated_at, j.export_format, j.max_rows_override,
                               c.submission_fingerprint_sha256
                        FROM query_submission_claim c
                        JOIN query_job j ON j.query_id = c.query_id AND j.attempt = c.attempt
                        WHERE c.tenant_id = ? AND c.idempotency_key = ?
                        """ + (lock ? " FOR UPDATE" : ""),
                (resultSet, rowNumber) -> new ClaimedJob(
                        job(resultSet, rowNumber), resultSet.getString("submission_fingerprint_sha256")),
                tenantId,
                idempotencyKey);
    }

    private QueryJobTransitionResult applyTransition(
            QueryJobTransition transition,
            QueryJobStateMachine stateMachine,
            Instant updatedAt) {
        QueryJob current = lockJob(transition.queryId(), transition.attempt());
        List<StoredTransition> existing = jdbc.query("""
                        SELECT to_status, created_at
                        FROM query_job_transition_event
                        WHERE query_id = ? AND attempt = ? AND event_id = ?
                        """,
                (resultSet, rowNumber) -> new StoredTransition(
                        QueryStatus.valueOf(resultSet.getString("to_status")),
                        resultSet.getTimestamp("created_at").toInstant()),
                transition.queryId(), transition.attempt(), transition.eventId());
        if (!existing.isEmpty()) {
            StoredTransition stored = existing.get(0);
            return new QueryJobTransitionResult(current.withStatus(stored.toStatus(), stored.createdAt()), false);
        }
        if (current.status() != transition.fromStatus()) {
            throw new InvalidQueryJobTransitionException(
                    "Query job status does not match transition source", current.status());
        }
        QueryStatus next = stateMachine.transition(transition.fromStatus(), transition.toStatus());
        jdbc.update("""
                        INSERT INTO query_job_transition_event (
                            query_id, attempt, event_id, from_status, to_status, created_at)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                transition.queryId(), transition.attempt(), transition.eventId(),
                transition.fromStatus().name(), next.name(), timestamp(updatedAt));
        jdbc.update("""
                        UPDATE query_job SET status = ?, updated_at = ?
                        WHERE query_id = ? AND attempt = ?
                        """,
                next.name(), timestamp(updatedAt), transition.queryId(), transition.attempt());
        return new QueryJobTransitionResult(current.withStatus(next, updatedAt), true);
    }

    private QueryJob lockJob(UUID queryId, int attempt) {
        return jdbc.query("""
                        SELECT query_id, attempt, status, intent, requester_id, tenant_id, policy_snapshot,
                               catalog, schema_name, approved_sql, cr_name, created_at, updated_at, export_format,
                               max_rows_override
                        FROM query_job
                        WHERE query_id = ? AND attempt = ?
                        FOR UPDATE
                        """, this::job, queryId, attempt).stream().findFirst()
                .orElseThrow(() -> new NoSuchElementException("Query job not found: " + queryId + "/" + attempt));
    }

    private List<QueryJob> findOptional(UUID queryId, int attempt) {
        return jdbc.query("""
                        SELECT query_id, attempt, status, intent, requester_id, tenant_id, policy_snapshot,
                               catalog, schema_name, approved_sql, cr_name, created_at, updated_at, export_format,
                               max_rows_override
                        FROM query_job
                        WHERE query_id = ? AND attempt = ?
                """, this::job, queryId, attempt);
    }

    private String dispatchState(QueryJob job) {
        return jdbc.query("""
                        SELECT dispatch_state
                        FROM query_dispatch_outbox
                        WHERE query_id = ? AND attempt = ?
                        """,
                (resultSet, rowNumber) -> resultSet.getString("dispatch_state"),
                job.queryId(), job.attempt()).stream().findFirst().orElse(null);
    }

    private QueryJob job(ResultSet resultSet, int rowNumber) throws SQLException {
        return new QueryJob(
                resultSet.getObject("query_id", UUID.class),
                resultSet.getInt("attempt"),
                QueryStatus.valueOf(resultSet.getString("status")),
                resultSet.getString("intent"),
                resultSet.getString("requester_id"),
                resultSet.getString("tenant_id"),
                jsonDocument(resultSet.getString("policy_snapshot")),
                resultSet.getString("catalog"),
                resultSet.getString("schema_name"),
                resultSet.getString("approved_sql"),
                resultSet.getString("cr_name"),
                resultSet.getTimestamp("created_at").toInstant(),
                resultSet.getTimestamp("updated_at").toInstant(),
                resultSet.getString("export_format"),
                resultSet.getObject("max_rows_override", Integer.class));
    }

    private static String submissionFingerprint(QueryJob job, String originalSqlSha256) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            update(digest, job.tenantId());
            update(digest, job.requesterId());
            update(digest, job.intent());
            update(digest, job.policySnapshot());
            update(digest, job.catalog());
            update(digest, job.schema());
            update(digest, job.sql());
            update(digest, job.exportFormat());
            if (job.maxRowsOverride() != null) {
                update(digest, Integer.toString(job.maxRowsOverride()));
            }
            update(digest, originalSqlSha256);
            return java.util.HexFormat.of().formatHex(digest.digest());
        } catch (GeneralSecurityException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    private static void update(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }

    private static UUID submissionEventId(QueryJob job) {
        return UUID.nameUUIDFromBytes((job.queryId() + ":" + job.attempt() + ":SUBMITTED")
                .getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private static Timestamp timestamp(Instant value) {
        return Timestamp.from(value);
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }

    private static String jsonDocument(String stored) {
        if (stored != null && stored.startsWith("\"") && stored.endsWith("\"")) {
            try {
                return JSON.readValue(stored, String.class);
            } catch (JsonProcessingException exception) {
                throw new IllegalStateException("Unable to read policy snapshot", exception);
            }
        }
        return stored;
    }

    private record ClaimedJob(QueryJob job, String submissionFingerprintSha256) {
    }

    private record StoredTransition(QueryStatus toStatus, Instant createdAt) {
    }
}
