package com.company.paimon.gateway.metadata;

import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryJobStore;
import com.company.paimon.gateway.job.QueryStatus;
import com.company.paimon.gateway.job.QuerySubmission;
import com.company.paimon.gateway.job.QuerySubmissionService;
import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.policy.TablePolicyService;
import com.company.paimon.gateway.result.QueryResultRepository;
import com.company.paimon.gateway.result.ResultPathFactory;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.UUID;

@Service
public final class PaimonRuntimeMetadataService {

    private static final int MAX_RESULT_BYTES = 1_048_576;
    private static final int MAX_COLUMNS = 256;
    private static final Duration RESULT_PUBLICATION_GRACE = Duration.ofSeconds(2);
    private static final String REDACTED = "[REDACTED]";

    private final JdbcTemplate jdbc;
    private final TablePolicyService policies;
    private final QuerySubmissionService submissions;
    private final QueryJobStore jobs;
    private final QueryResultRepository results;
    private final ResultPathFactory resultPaths;
    private final ObjectMapper json;
    private final Clock clock;

    public PaimonRuntimeMetadataService(
            JdbcTemplate jdbc,
            TablePolicyService policies,
            QuerySubmissionService submissions,
            QueryJobStore jobs,
            QueryResultRepository results,
            ResultPathFactory resultPaths,
            ObjectMapper json,
            Clock clock) {
        this.jdbc = Objects.requireNonNull(jdbc, "jdbc");
        this.policies = Objects.requireNonNull(policies, "policies");
        this.submissions = Objects.requireNonNull(submissions, "submissions");
        this.jobs = Objects.requireNonNull(jobs, "jobs");
        this.results = Objects.requireNonNull(results, "results");
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.json = Objects.requireNonNull(json, "json");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public MetadataResult fetch(
            TrustedRequestContext context,
            String catalog,
            String schema,
            String table,
            String requestedKind) {
        Objects.requireNonNull(context, "context");
        Kind kind = Kind.parse(requestedKind);
        requireRuntimePathSegment(catalog);
        requireRuntimePathSegment(schema);
        requireRuntimePathSegment(table);
        List<TablePolicyService.VersionedPolicy> currentPolicies = policies.current(context.tenantId());
        QualifiedTable authorizedTable = authorizedTable(currentPolicies, catalog, schema, table);
        RequestKey key = new RequestKey(
                context.tenantId(), authorizedTable.catalog(), authorizedTable.schema(), authorizedTable.table(), kind);
        Instant now = clock.instant();
        StoredRequest request = find(key);
        if (request == null) {
            request = insertReservation(key, context, currentPolicies, now);
        }
        if (request.hasCurrentCache(now)) {
            return ready(kind, validateAndSanitize(parse(request.cacheJson()), kind),
                    request.cachedAt(), request.expiresAt());
        }
        if (request.queryId() == null) {
            request = replaceReservation(key, request, context, currentPolicies, now);
        }
        return resolve(key, request, kind, context, currentPolicies);
    }

    private MetadataResult resolve(
            RequestKey key,
            StoredRequest request,
            Kind kind,
            TrustedRequestContext context,
            List<TablePolicyService.VersionedPolicy> currentPolicies) {
        QueryJob job = findOrSubmit(key, request, kind);
        if (job.status() == QueryStatus.FINISHED) {
            try {
                JsonNode data = loadResult(key, request, kind);
                if (kind.ttl() == null) {
                    clearCompletedReservation(key, request);
                    return ready(kind, data, null, null);
                }
                Instant cachedAt = clock.instant();
                Instant expiresAt = cachedAt.plus(kind.ttl());
                cacheCompleted(key, request, data, cachedAt, expiresAt);
                return ready(kind, data, cachedAt, expiresAt);
            } catch (ResultUnavailableException unavailable) {
                if (unavailable.isMissingPublication() && withinPublicationGrace(job)) {
                    return pending(kind, job.queryId());
                }
                return rotateAndSubmit(key, request, kind, context, currentPolicies);
            }
        }
        if (isFailedTerminal(job.status())) {
            return rotateAndSubmit(key, request, kind, context, currentPolicies);
        }
        return pending(kind, job.queryId());
    }

    private MetadataResult rotateAndSubmit(
            RequestKey key,
            StoredRequest request,
            Kind kind,
            TrustedRequestContext context,
            List<TablePolicyService.VersionedPolicy> currentPolicies) {
        StoredRequest replacement = replaceQueryReservation(
                key, request, context, currentPolicies, clock.instant());
        QueryJob replacementJob = findOrSubmit(key, replacement, kind);
        return pending(kind, replacementJob.queryId());
    }

    private boolean withinPublicationGrace(QueryJob job) {
        return clock.instant().isBefore(job.updatedAt().plus(RESULT_PUBLICATION_GRACE));
    }

    private QueryJob findOrSubmit(RequestKey key, StoredRequest request, Kind kind) {
        try {
            return jobs.find(request.queryId(), request.attempt());
        } catch (NoSuchElementException missing) {
            String sql = kind.sql(key.catalog(), key.schema(), key.table());
            return submissions.submit(new QuerySubmission(
                    key.tenantId(),
                    request.requesterId(),
                    "RUNTIME_METADATA",
                    request.policySnapshot(),
                    idempotencyKey(key, request.generation()),
                    key.catalog(),
                    key.schema(),
                    sql,
                    "CSV",
                    sql,
                    request.queryId(),
                    kind.maxRows()));
        }
    }

    private JsonNode loadResult(RequestKey key, StoredRequest request, Kind kind) {
        QueryResultRepository.ResultRecord result = results.findCurrent(
                        request.queryId(), request.attempt(), clock.instant())
                .orElseThrow(ResultUnavailableException::missingPublication);
        URI issuedRootUri = URI.create(resultPaths.resultPath(
                key.tenantId(), request.queryId(), request.attempt()));
        URI expected = issuedRootUri.resolve("data.json");
        if (!result.tenantId().equals(key.tenantId())
                || !result.requesterId().equals(request.requesterId())
                || !"JSON".equals(result.format())
                || !expected.equals(result.resultUri())
                || result.size() > MAX_RESULT_BYTES) {
            throw new ResultUnavailableException();
        }
        try {
            Path logicalBase = Path.of(resultPaths.baseUri()).toAbsolutePath().normalize();
            Path issuedRoot = Path.of(issuedRootUri).toAbsolutePath().normalize();
            Path output = Path.of(expected).toAbsolutePath().normalize();
            if (!issuedRoot.startsWith(logicalBase)
                    || issuedRoot.equals(logicalBase)
                    || !output.getParent().equals(issuedRoot)) {
                throw new ResultUnavailableException();
            }
            rejectSymbolicLinkComponents(logicalBase, issuedRoot);
            if (Files.isSymbolicLink(output)
                    || !Files.isRegularFile(output, LinkOption.NOFOLLOW_LINKS)) {
                throw new ResultUnavailableException();
            }
            Path realBase = logicalBase.toRealPath();
            Path expectedRealRoot = realBase.resolve(logicalBase.relativize(issuedRoot)).normalize();
            Path realRoot = issuedRoot.toRealPath();
            Path realOutput = output.toRealPath();
            if (!expectedRealRoot.startsWith(realBase)
                    || !realRoot.equals(expectedRealRoot)
                    || !realOutput.startsWith(realRoot)
                    || Files.size(realOutput) != result.size()) {
                throw new ResultUnavailableException();
            }
            byte[] content;
            try (InputStream input = Files.newInputStream(output, LinkOption.NOFOLLOW_LINKS)) {
                content = input.readNBytes(MAX_RESULT_BYTES + 1);
            }
            if (Files.isSymbolicLink(output)
                    || !output.toRealPath().equals(realOutput)
                    || content.length > MAX_RESULT_BYTES
                    || content.length != result.size()
                    || !checksumMatches(content, result.checksum())) {
                throw new ResultUnavailableException();
            }
            JsonNode parsed = json.reader()
                    .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readTree(content);
            return validateAndSanitize(parsed, kind);
        } catch (ResultUnavailableException failure) {
            throw failure;
        } catch (IOException | RuntimeException failure) {
            throw new ResultUnavailableException(failure);
        }
    }

    private static void rejectSymbolicLinkComponents(Path logicalBase, Path issuedRoot) {
        Path current = logicalBase;
        for (Path component : logicalBase.relativize(issuedRoot)) {
            current = current.resolve(component);
            if (Files.isSymbolicLink(current)) {
                throw new ResultUnavailableException();
            }
        }
    }

    private JsonNode validateAndSanitize(JsonNode value, Kind kind) {
        if (value == null || !value.isObject()) {
            throw new ResultUnavailableException();
        }
        JsonNode columns = value.get("columns");
        JsonNode types = value.get("types");
        JsonNode rows = value.get("rows");
        JsonNode truncated = value.get("truncated");
        if (columns == null || !columns.isArray() || columns.isEmpty() || columns.size() > MAX_COLUMNS
                || types == null || !types.isArray() || types.size() != columns.size()
                || rows == null || !rows.isArray() || rows.size() > kind.maxRows()
                || truncated == null || !truncated.isBoolean()) {
            throw new ResultUnavailableException();
        }
        for (int index = 0; index < columns.size(); index++) {
            if (!columns.get(index).isTextual() || !types.get(index).isTextual()) {
                throw new ResultUnavailableException();
            }
        }

        int optionKeyIndex = kind == Kind.options ? columnIndex(columns, "key", "option_key") : -1;
        int optionValueIndex = kind == Kind.options ? columnIndex(columns, "value", "option_value") : -1;
        ObjectNode safe = json.createObjectNode();
        safe.set("columns", columns.deepCopy());
        safe.set("types", types.deepCopy());
        ArrayNode safeRows = safe.putArray("rows");
        for (JsonNode row : rows) {
            if (!row.isArray() || row.size() != columns.size()) {
                throw new ResultUnavailableException();
            }
            boolean sensitiveOption = optionKeyIndex >= 0
                    && row.get(optionKeyIndex).isTextual()
                    && isSensitive(row.get(optionKeyIndex).asText());
            ArrayNode safeRow = safeRows.addArray();
            for (int index = 0; index < row.size(); index++) {
                JsonNode cell = row.get(index);
                String column = columns.get(index).asText();
                if (column.equalsIgnoreCase("options")
                        || isSensitive(column)
                        || (sensitiveOption && index == optionValueIndex)
                        || containsCredentialUri(cell)) {
                    safeRow.add(REDACTED);
                } else {
                    safeRow.add(cell.deepCopy());
                }
            }
        }
        safe.put("truncated", truncated.asBoolean());
        return safe;
    }

    private StoredRequest insertReservation(
            RequestKey key,
            TrustedRequestContext context,
            List<TablePolicyService.VersionedPolicy> currentPolicies,
            Instant now) {
        StoredRequest candidate = new StoredRequest(
                key,
                0,
                UUID.randomUUID(),
                0,
                context.requesterId(),
                policies.snapshot(context, currentPolicies),
                null,
                null,
                null);
        try {
            jdbc.update("""
                            INSERT INTO runtime_metadata_request (
                                tenant_id, catalog_name, schema_name, table_name, metadata_kind, generation,
                                query_id, attempt, requester_id, policy_snapshot, cache_json,
                                cached_at, expires_at, updated_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, ?)
                            """,
                    key.tenantId(), key.catalog(), key.schema(), key.table(), key.kind().name(),
                    candidate.generation(), candidate.queryId(), candidate.attempt(), candidate.requesterId(),
                    candidate.policySnapshot(), timestamp(now));
            return candidate;
        } catch (DuplicateKeyException concurrent) {
            StoredRequest existing = find(key);
            if (existing == null) {
                throw concurrent;
            }
            return existing;
        }
    }

    private StoredRequest replaceReservation(
            RequestKey key,
            StoredRequest existing,
            TrustedRequestContext context,
            List<TablePolicyService.VersionedPolicy> currentPolicies,
            Instant now) {
        UUID queryId = UUID.randomUUID();
        int updated = jdbc.update("""
                        UPDATE runtime_metadata_request
                        SET generation = generation + 1, query_id = ?, attempt = 0, requester_id = ?,
                            policy_snapshot = ?, cache_json = NULL, cached_at = NULL, expires_at = NULL,
                            updated_at = ?
                        WHERE tenant_id = ? AND catalog_name = ? AND schema_name = ? AND table_name = ?
                          AND metadata_kind = ? AND query_id IS NULL
                          AND (expires_at IS NULL OR expires_at <= ?)
                        """,
                queryId,
                context.requesterId(),
                policies.snapshot(context, currentPolicies),
                timestamp(now),
                key.tenantId(), key.catalog(), key.schema(), key.table(), key.kind().name(), timestamp(now));
        if (updated == 0) {
            StoredRequest winner = find(key);
            if (winner == null) {
                throw new IllegalStateException("Runtime metadata reservation is unavailable");
            }
            return winner;
        }
        return findRequired(key);
    }

    private StoredRequest replaceQueryReservation(
            RequestKey key,
            StoredRequest current,
            TrustedRequestContext context,
            List<TablePolicyService.VersionedPolicy> currentPolicies,
            Instant now) {
        UUID queryId = UUID.randomUUID();
        int updated = jdbc.update("""
                        UPDATE runtime_metadata_request
                        SET generation = generation + 1, query_id = ?, attempt = 0, requester_id = ?,
                            policy_snapshot = ?, cache_json = NULL, cached_at = NULL, expires_at = NULL,
                            updated_at = ?
                        WHERE tenant_id = ? AND catalog_name = ? AND schema_name = ? AND table_name = ?
                          AND metadata_kind = ? AND query_id = ? AND attempt = ?
                        """,
                queryId,
                context.requesterId(),
                policies.snapshot(context, currentPolicies),
                timestamp(now),
                key.tenantId(), key.catalog(), key.schema(), key.table(), key.kind().name(),
                current.queryId(), current.attempt());
        if (updated == 0) {
            return findRequired(key);
        }
        return findRequired(key);
    }

    private void cacheCompleted(
            RequestKey key,
            StoredRequest completed,
            JsonNode data,
            Instant cachedAt,
            Instant expiresAt) {
        try {
            jdbc.update("""
                            UPDATE runtime_metadata_request
                            SET query_id = NULL, attempt = NULL, cache_json = ?, cached_at = ?, expires_at = ?,
                                updated_at = ?
                            WHERE tenant_id = ? AND catalog_name = ? AND schema_name = ? AND table_name = ?
                              AND metadata_kind = ? AND query_id = ? AND attempt = ?
                            """,
                    json.writeValueAsString(data), timestamp(cachedAt), timestamp(expiresAt), timestamp(cachedAt),
                    key.tenantId(), key.catalog(), key.schema(), key.table(), key.kind().name(),
                    completed.queryId(), completed.attempt());
        } catch (JsonProcessingException failure) {
            throw new ResultUnavailableException(failure);
        }
    }

    private void clearCompletedReservation(RequestKey key, StoredRequest completed) {
        Instant now = clock.instant();
        jdbc.update("""
                        UPDATE runtime_metadata_request
                        SET query_id = NULL, attempt = NULL, cache_json = NULL, cached_at = NULL, expires_at = NULL,
                            updated_at = ?
                        WHERE tenant_id = ? AND catalog_name = ? AND schema_name = ? AND table_name = ?
                          AND metadata_kind = ? AND query_id = ? AND attempt = ?
                        """,
                timestamp(now), key.tenantId(), key.catalog(), key.schema(), key.table(), key.kind().name(),
                completed.queryId(), completed.attempt());
    }

    private StoredRequest find(RequestKey key) {
        return jdbc.query("""
                        SELECT generation, query_id, attempt, requester_id, policy_snapshot,
                               cache_json, cached_at, expires_at
                        FROM runtime_metadata_request
                        WHERE tenant_id = ? AND catalog_name = ? AND schema_name = ? AND table_name = ?
                          AND metadata_kind = ?
                        """,
                (resultSet, rowNumber) -> storedRequest(key, resultSet),
                key.tenantId(), key.catalog(), key.schema(), key.table(), key.kind().name())
                .stream().findFirst().orElse(null);
    }

    private StoredRequest findRequired(RequestKey key) {
        StoredRequest request = find(key);
        if (request == null) {
            throw new IllegalStateException("Runtime metadata reservation is unavailable");
        }
        return request;
    }

    private StoredRequest storedRequest(RequestKey key, ResultSet resultSet) throws SQLException {
        Timestamp cachedAt = resultSet.getTimestamp("cached_at");
        Timestamp expiresAt = resultSet.getTimestamp("expires_at");
        return new StoredRequest(
                key,
                resultSet.getLong("generation"),
                resultSet.getObject("query_id", UUID.class),
                resultSet.getObject("attempt", Integer.class),
                resultSet.getString("requester_id"),
                resultSet.getString("policy_snapshot"),
                resultSet.getString("cache_json"),
                cachedAt == null ? null : cachedAt.toInstant(),
                expiresAt == null ? null : expiresAt.toInstant());
    }

    private JsonNode parse(String stored) {
        try {
            return json.reader()
                    .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readTree(stored.getBytes(StandardCharsets.UTF_8));
        } catch (IOException failure) {
            throw new ResultUnavailableException(failure);
        }
    }

    private static QualifiedTable authorizedTable(
            List<TablePolicyService.VersionedPolicy> policies,
            String catalog,
            String schema,
            String table) {
        requireText(catalog, "catalog");
        requireText(schema, "schema");
        requireText(table, "table");
        for (TablePolicyService.VersionedPolicy policy : policies) {
            if (!policy.previewAllowed() && !policy.exportAllowed()) {
                continue;
            }
            String[] segments = policy.qualifiedTable().split("\\.", -1);
            if (segments.length == 3
                    && segments[0].equalsIgnoreCase(catalog)
                    && segments[1].equalsIgnoreCase(schema)
                    && segments[2].equalsIgnoreCase(table)) {
                return new QualifiedTable(segments[0], segments[1], segments[2]);
            }
        }
        throw new SecurityException("Runtime metadata access is not authorized");
    }

    private static int columnIndex(JsonNode columns, String... candidates) {
        for (int index = 0; index < columns.size(); index++) {
            for (String candidate : candidates) {
                if (columns.get(index).asText().equalsIgnoreCase(candidate)) {
                    return index;
                }
            }
        }
        return -1;
    }

    private static boolean containsCredentialUri(JsonNode cell) {
        if (!cell.isTextual()) {
            return false;
        }
        String value = cell.asText();
        String lower = value.toLowerCase(Locale.ROOT);
        if (lower.contains("password=") || lower.contains("token=")
                || lower.contains("secret=") || lower.contains("credential=")
                || lower.contains("signature=") || lower.contains("access_key=")
                || lower.contains("access-key=") || lower.contains("accesskey=")
                || lower.contains("?sig=") || lower.contains("&sig=")) {
            return true;
        }
        if (!value.contains("://")) {
            return false;
        }
        try {
            return URI.create(value).getUserInfo() != null;
        } catch (IllegalArgumentException ignored) {
            return false;
        }
    }

    private static boolean isSensitive(String value) {
        String normalized = value.toLowerCase(Locale.ROOT).replace('_', '-');
        return normalized.contains("password")
                || normalized.contains("secret")
                || normalized.contains("credential")
                || normalized.contains("token")
                || normalized.contains("private-key")
                || normalized.contains("access-key")
                || normalized.contains("access.key")
                || normalized.contains("secret.key");
    }

    private static boolean isFailedTerminal(QueryStatus status) {
        return status == QueryStatus.FAILED
                || status == QueryStatus.CANCELLED
                || status == QueryStatus.TIMEOUT
                || status == QueryStatus.CLEANED;
    }

    private static MetadataResult pending(Kind kind, UUID queryId) {
        return new MetadataResult(Status.PENDING, kind.name(), null, queryId, null, null);
    }

    private static MetadataResult ready(Kind kind, JsonNode data, Instant cachedAt, Instant expiresAt) {
        return new MetadataResult(Status.READY, kind.name(), data, null, cachedAt, expiresAt);
    }

    private static String idempotencyKey(RequestKey key, long generation) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            for (String value : List.of(
                    key.tenantId(), key.catalog(), key.schema(), key.table(), key.kind().name(),
                    Long.toString(generation))) {
                byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
                digest.update(java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
                digest.update(bytes);
            }
            return "runtime-metadata:" + HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("SHA-256 is unavailable", failure);
        }
    }

    private static boolean checksumMatches(byte[] content, String expected) {
        try {
            String actual = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content));
            return MessageDigest.isEqual(
                    actual.getBytes(StandardCharsets.US_ASCII),
                    expected.getBytes(StandardCharsets.US_ASCII));
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("SHA-256 is unavailable", failure);
        }
    }

    private static Timestamp timestamp(Instant instant) {
        return Timestamp.from(instant);
    }

    private static String quote(String identifier) {
        return "`" + identifier.replace("`", "``") + "`";
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }

    private static void requireRuntimePathSegment(String value) {
        if (value == null || value.isBlank()
                || value.indexOf('.') >= 0
                || value.indexOf('$') >= 0
                || value.indexOf('/') >= 0
                || value.indexOf('\\') >= 0
                || value.chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Runtime metadata path is invalid");
        }
    }

    public enum Kind {
        snapshots("snapshots", Duration.ofSeconds(45), 1000),
        schemas("schemas", Duration.ofMinutes(5), 1000),
        options("options", Duration.ofMinutes(5), 1000),
        partitions("partitions", Duration.ofMinutes(3), 1000),
        files("files", null, 100);

        private final String suffix;
        private final Duration ttl;
        private final int maxRows;

        Kind(String suffix, Duration ttl, int maxRows) {
            this.suffix = suffix;
            this.ttl = ttl;
            this.maxRows = maxRows;
        }

        static Kind parse(String value) {
            try {
                return Kind.valueOf(Objects.requireNonNull(value, "kind"));
            } catch (IllegalArgumentException | NullPointerException failure) {
                throw new IllegalArgumentException("Runtime metadata kind is invalid");
            }
        }

        private String sql(String catalog, String schema, String table) {
            return "SELECT * FROM " + quote(catalog) + "." + quote(schema) + "."
                    + quote(table + "$" + suffix) + " LIMIT " + maxRows;
        }

        private Duration ttl() {
            return ttl;
        }

        private int maxRows() {
            return maxRows;
        }
    }

    public enum Status {
        READY,
        PENDING
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record MetadataResult(
            Status status,
            String kind,
            JsonNode data,
            UUID queryId,
            @JsonFormat(shape = JsonFormat.Shape.STRING)
            Instant cachedAt,
            @JsonFormat(shape = JsonFormat.Shape.STRING)
            Instant expiresAt) {
    }

    public static final class ResultUnavailableException extends RuntimeException {

        private final boolean missingPublication;

        public ResultUnavailableException() {
            this(false, null);
        }

        private ResultUnavailableException(Throwable cause) {
            this(false, cause);
        }

        private ResultUnavailableException(boolean missingPublication, Throwable cause) {
            super("Runtime metadata result is unavailable", cause);
            this.missingPublication = missingPublication;
        }

        private static ResultUnavailableException missingPublication() {
            return new ResultUnavailableException(true, null);
        }

        private boolean isMissingPublication() {
            return missingPublication;
        }
    }

    private record QualifiedTable(String catalog, String schema, String table) {
    }

    private record RequestKey(String tenantId, String catalog, String schema, String table, Kind kind) {
    }

    private record StoredRequest(
            RequestKey key,
            long generation,
            UUID queryId,
            Integer attempt,
            String requesterId,
            String policySnapshot,
            String cacheJson,
            Instant cachedAt,
            Instant expiresAt) {

        private boolean hasCurrentCache(Instant now) {
            return cacheJson != null && expiresAt != null && now.isBefore(expiresAt);
        }
    }
}
