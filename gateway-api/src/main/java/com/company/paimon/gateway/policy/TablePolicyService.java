package com.company.paimon.gateway.policy;

import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.metadata.MetadataService;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

@Service
public class TablePolicyService implements MetadataService.TenantPolicyResolver {

    private static final TypeReference<List<String>> STRING_LIST = new TypeReference<>() {
    };

    private final JdbcTemplate jdbc;
    private final ObjectMapper json;
    private final Clock clock;

    public TablePolicyService(JdbcTemplate jdbc, ObjectMapper json, Clock clock) {
        this.jdbc = Objects.requireNonNull(jdbc, "jdbc");
        this.json = Objects.requireNonNull(json, "json");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    @Transactional
    public VersionedPolicy put(
            TrustedRequestContext actor,
            String catalog,
            String schema,
            String table,
            long expectedVersion,
            PolicyDefinition definition) {
        Objects.requireNonNull(actor, "actor");
        Objects.requireNonNull(definition, "definition");
        String qualifiedTable = qualifiedTable(catalog, schema, table);
        StoredPolicy latest = latest(actor.tenantId(), qualifiedTable);
        if (!matchesForPut(latest, expectedVersion)) {
            throw conflict();
        }
        long version = latest == null ? 1 : latest.version() + 1;
        VersionedPolicy policy = new VersionedPolicy(
                qualifiedTable,
                definition.previewAllowed(),
                definition.exportAllowed(),
                definition.requiresPartitionPredicate(),
                definition.partitionKeys(),
                version);
        insert(actor, policy, true);
        return policy;
    }

    @Transactional
    public VersionedPolicy delete(
            TrustedRequestContext actor,
            String catalog,
            String schema,
            String table,
            long expectedVersion) {
        Objects.requireNonNull(actor, "actor");
        String qualifiedTable = qualifiedTable(catalog, schema, table);
        StoredPolicy latest = latest(actor.tenantId(), qualifiedTable);
        if (latest == null || !latest.active() || latest.version() != expectedVersion) {
            throw conflict();
        }
        VersionedPolicy tombstone = new VersionedPolicy(
                latest.qualifiedTable(),
                latest.previewAllowed(),
                latest.exportAllowed(),
                latest.requiresPartitionPredicate(),
                latest.partitionKeys(),
                latest.version() + 1);
        insert(actor, tombstone, false);
        return tombstone;
    }

    public List<VersionedPolicy> current(String tenantId) {
        requireText(tenantId, "tenantId");
        return jdbc.query("""
                        SELECT p.qualified_table, p.version, p.preview_allowed, p.export_allowed,
                               p.requires_partition_predicate, p.partition_keys_json, p.active
                        FROM table_policy_version p
                        JOIN (
                            SELECT qualified_table, MAX(version) AS version
                            FROM table_policy_version
                            WHERE tenant_id = ?
                            GROUP BY qualified_table
                        ) latest
                          ON latest.qualified_table = p.qualified_table AND latest.version = p.version
                        WHERE p.tenant_id = ? AND p.active = TRUE
                        ORDER BY p.qualified_table
                        """,
                (resultSet, rowNumber) -> storedPolicy(resultSet).versioned(),
                tenantId,
                tenantId);
    }

    @Override
    public List<TablePolicy> resolve(String tenantId) {
        return current(tenantId).stream().map(VersionedPolicy::tablePolicy).toList();
    }

    public String snapshot(TrustedRequestContext context, List<VersionedPolicy> policies) {
        Objects.requireNonNull(context, "context");
        List<VersionedPolicy> orderedPolicies = policies.stream()
                .sorted(Comparator.comparing(VersionedPolicy::qualifiedTable))
                .toList();
        try {
            return json.writeValueAsString(
                    new PolicySnapshot(context.tenantId(), context.requesterId(), orderedPolicies));
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Unable to serialize policy snapshot", exception);
        }
    }

    private StoredPolicy latest(String tenantId, String qualifiedTable) {
        return jdbc.query("""
                        SELECT qualified_table, version, preview_allowed, export_allowed,
                               requires_partition_predicate, partition_keys_json, active
                        FROM table_policy_version
                        WHERE tenant_id = ? AND qualified_table = ?
                        ORDER BY version DESC
                        LIMIT 1
                        FOR UPDATE
                        """,
                (resultSet, rowNumber) -> storedPolicy(resultSet),
                tenantId,
                qualifiedTable).stream().findFirst().orElse(null);
    }

    private void insert(TrustedRequestContext actor, VersionedPolicy policy, boolean active) {
        try {
            jdbc.update("""
                            INSERT INTO table_policy_version (
                                tenant_id, qualified_table, version, preview_allowed, export_allowed,
                                requires_partition_predicate, partition_keys_json, active, created_by, created_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                    actor.tenantId(),
                    policy.qualifiedTable(),
                    policy.version(),
                    policy.previewAllowed(),
                    policy.exportAllowed(),
                    policy.requiresPartitionPredicate(),
                    writePartitionKeys(policy.partitionKeys()),
                    active,
                    actor.requesterId(),
                    Timestamp.from(clock.instant()));
        } catch (DuplicateKeyException duplicate) {
            throw conflict();
        }
    }

    private StoredPolicy storedPolicy(ResultSet resultSet) throws SQLException {
        return new StoredPolicy(
                resultSet.getString("qualified_table"),
                resultSet.getBoolean("preview_allowed"),
                resultSet.getBoolean("export_allowed"),
                resultSet.getBoolean("requires_partition_predicate"),
                readPartitionKeys(resultSet.getString("partition_keys_json")),
                resultSet.getLong("version"),
                resultSet.getBoolean("active"));
    }

    private String writePartitionKeys(List<String> partitionKeys) {
        try {
            return json.writeValueAsString(partitionKeys);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Unable to serialize partition keys", exception);
        }
    }

    private List<String> readPartitionKeys(String partitionKeys) {
        try {
            return json.readValue(partitionKeys, STRING_LIST);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Unable to read partition keys", exception);
        }
    }

    private static boolean matchesForPut(StoredPolicy latest, long expectedVersion) {
        if (expectedVersion < 0) {
            return false;
        }
        if (latest == null || !latest.active()) {
            return expectedVersion == 0;
        }
        return latest.version() == expectedVersion;
    }

    private static String qualifiedTable(String catalog, String schema, String table) {
        requirePathSegment(catalog, "catalog");
        requirePathSegment(schema, "schema");
        requirePathSegment(table, "table");
        return String.join(".", catalog, schema, table);
    }

    private static void requirePathSegment(String value, String name) {
        requireText(value, name);
        if (value.indexOf('.') >= 0) {
            throw new IllegalArgumentException(name + " must be one path segment");
        }
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }

    private static PolicyVersionConflictException conflict() {
        return new PolicyVersionConflictException("Policy version does not match");
    }

    public record PolicyDefinition(
            boolean previewAllowed,
            boolean exportAllowed,
            boolean requiresPartitionPredicate,
            List<String> partitionKeys) {

        public PolicyDefinition {
            partitionKeys = List.copyOf(Objects.requireNonNull(partitionKeys, "partitionKeys"));
            if (requiresPartitionPredicate && partitionKeys.isEmpty()) {
                throw new IllegalArgumentException(
                        "partitionKeys are required when a partition predicate is required");
            }
        }
    }

    public record VersionedPolicy(
            String qualifiedTable,
            boolean previewAllowed,
            boolean exportAllowed,
            boolean requiresPartitionPredicate,
            List<String> partitionKeys,
            long version) {

        public VersionedPolicy {
            Objects.requireNonNull(qualifiedTable, "qualifiedTable");
            partitionKeys = List.copyOf(Objects.requireNonNull(partitionKeys, "partitionKeys"));
        }

        TablePolicy tablePolicy() {
            return new TablePolicy(
                    qualifiedTable,
                    previewAllowed,
                    exportAllowed,
                    requiresPartitionPredicate,
                    partitionKeys);
        }
    }

    public static final class PolicyVersionConflictException extends RuntimeException {

        public PolicyVersionConflictException(String message) {
            super(message);
        }
    }

    private record StoredPolicy(
            String qualifiedTable,
            boolean previewAllowed,
            boolean exportAllowed,
            boolean requiresPartitionPredicate,
            List<String> partitionKeys,
            long version,
            boolean active) {

        private VersionedPolicy versioned() {
            return new VersionedPolicy(
                    qualifiedTable,
                    previewAllowed,
                    exportAllowed,
                    requiresPartitionPredicate,
                    partitionKeys,
                    version);
        }
    }

    private record PolicySnapshot(
            String tenantId,
            String requesterId,
            List<VersionedPolicy> policies) {
    }
}
