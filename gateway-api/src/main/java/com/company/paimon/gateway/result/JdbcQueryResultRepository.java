package com.company.paimon.gateway.result;

import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.net.URI;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

public final class JdbcQueryResultRepository implements QueryResultRepository {

    private final JdbcTemplate jdbc;

    public JdbcQueryResultRepository(JdbcTemplate jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc, "jdbc");
    }

    @Override
    public ResultRecord save(ResultRecord result) {
        Objects.requireNonNull(result, "result");
        try {
            int inserted = jdbc.update("""
                            INSERT INTO query_result (
                                query_id, attempt, tenant_id, requester_id, format, result_uri,
                                size_bytes, checksum_sha256, expires_at, created_at)
                            SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                            WHERE NOT EXISTS (
                                SELECT 1 FROM query_result_revocation
                                WHERE query_id = ? AND attempt = ?)
                            """,
                    result.queryId(), result.attempt(), result.tenantId(), result.requesterId(), result.format(),
                    result.resultUri().toString(), result.size(), result.checksum(), timestamp(result.expiresAt()),
                    timestamp(result.createdAt()), result.queryId(), result.attempt());
            if (inserted != 1) {
                throw new IllegalStateException("Result access was revoked");
            }
            return result;
        } catch (DuplicateKeyException duplicate) {
            if (isRevoked(result.queryId(), result.attempt())) {
                throw new IllegalStateException("Result access was revoked", duplicate);
            }
            Optional<ResultRecord> stored = findStored(result.queryId(), result.attempt());
            if (stored.filter(existing -> samePublication(existing, result)).isPresent()) {
                return stored.get();
            }
            throw new IllegalStateException("Conflicting result publication", duplicate);
        }
    }

    @Override
    public Optional<ResultRecord> findCurrent(UUID queryId, int attempt, Instant now) {
        Objects.requireNonNull(queryId, "queryId");
        Objects.requireNonNull(now, "now");
        return jdbc.query("""
                        SELECT r.query_id, r.attempt, r.tenant_id, r.requester_id, r.format, r.result_uri,
                               r.size_bytes, r.checksum_sha256, r.expires_at, r.created_at
                        FROM query_result r
                        WHERE r.query_id = ? AND r.attempt = ? AND r.expires_at > ?
                          AND NOT EXISTS (
                              SELECT 1 FROM query_result_revocation v
                              WHERE v.query_id = r.query_id AND v.attempt = r.attempt)
                        """,
                (resultSet, rowNumber) -> record(resultSet), queryId, attempt, timestamp(now)).stream().findFirst();
    }

    @Override
    public Set<ResultKey> findCurrent(Set<ResultKey> queries, Instant now) {
        Objects.requireNonNull(queries, "queries");
        Objects.requireNonNull(now, "now");
        if (queries.isEmpty()) {
            return Set.of();
        }
        List<ResultKey> ordered = queries.stream()
                .map(query -> Objects.requireNonNull(query, "query"))
                .sorted(Comparator.comparing(ResultKey::queryId).thenComparingInt(ResultKey::attempt))
                .toList();
        String identities = ordered.stream()
                .map(query -> "(r.query_id = ? AND r.attempt = ?)")
                .collect(Collectors.joining(" OR "));
        List<Object> parameters = new ArrayList<>(1 + ordered.size() * 2);
        parameters.add(timestamp(now));
        for (ResultKey query : ordered) {
            parameters.add(query.queryId());
            parameters.add(query.attempt());
        }
        return new LinkedHashSet<>(jdbc.query("""
                        SELECT r.query_id, r.attempt
                        FROM query_result r
                        WHERE r.expires_at > ?
                          AND NOT EXISTS (
                              SELECT 1 FROM query_result_revocation v
                              WHERE v.query_id = r.query_id AND v.attempt = r.attempt)
                          AND (
                        """ + identities + ")",
                (resultSet, rowNumber) -> new ResultKey(
                        resultSet.getObject("query_id", UUID.class), resultSet.getInt("attempt")),
                parameters.toArray()));
    }

    private Optional<ResultRecord> findStored(UUID queryId, int attempt) {
        return jdbc.query("""
                        SELECT query_id, attempt, tenant_id, requester_id, format, result_uri,
                               size_bytes, checksum_sha256, expires_at, created_at
                        FROM query_result
                        WHERE query_id = ? AND attempt = ?
                        """,
                (resultSet, rowNumber) -> record(resultSet), queryId, attempt).stream().findFirst();
    }

    private boolean isRevoked(UUID queryId, int attempt) {
        return Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS (
                    SELECT 1 FROM query_result_revocation WHERE query_id = ? AND attempt = ?)
                """, Boolean.class, queryId, attempt));
    }

    @Override
    public void revoke(UUID queryId, int attempt, Instant revokedAt) {
        Objects.requireNonNull(queryId, "queryId");
        Objects.requireNonNull(revokedAt, "revokedAt");
        try {
            jdbc.update("INSERT INTO query_result_revocation (query_id, attempt, revoked_at) VALUES (?, ?, ?)",
                    queryId, attempt, timestamp(revokedAt));
        } catch (DuplicateKeyException ignored) {
            // Revocation is intentionally idempotent.
        }
    }

    private static ResultRecord record(ResultSet resultSet) throws SQLException {
        return new ResultRecord(
                resultSet.getObject("query_id", UUID.class),
                resultSet.getInt("attempt"),
                resultSet.getString("tenant_id"),
                resultSet.getString("requester_id"),
                resultSet.getString("format"),
                URI.create(resultSet.getString("result_uri")),
                resultSet.getLong("size_bytes"),
                resultSet.getString("checksum_sha256"),
                resultSet.getTimestamp("expires_at").toInstant(),
                resultSet.getTimestamp("created_at").toInstant());
    }

    private static Timestamp timestamp(Instant instant) {
        return Timestamp.from(instant);
    }

    private static boolean samePublication(ResultRecord first, ResultRecord second) {
        return first.queryId().equals(second.queryId())
                && first.attempt() == second.attempt()
                && first.tenantId().equals(second.tenantId())
                && first.requesterId().equals(second.requesterId())
                && first.format().equals(second.format())
                && first.resultUri().equals(second.resultUri())
                && first.size() == second.size()
                && first.checksum().equals(second.checksum());
    }
}
