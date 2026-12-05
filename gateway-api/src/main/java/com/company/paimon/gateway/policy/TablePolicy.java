package com.company.paimon.gateway.policy;

import com.company.paimon.gateway.sql.QueryIntent;

import java.util.List;
import java.util.Objects;

public record TablePolicy(
        String qualifiedTable,
        boolean previewAllowed,
        boolean exportAllowed,
        boolean requiresPartitionPredicate,
        List<String> partitionKeys) {

    public TablePolicy {
        Objects.requireNonNull(qualifiedTable, "qualifiedTable");
        partitionKeys = List.copyOf(partitionKeys);
        if (requiresPartitionPredicate && partitionKeys.isEmpty()) {
            throw new IllegalArgumentException("partitionKeys are required when a partition predicate is required");
        }
    }

    public boolean allows(QueryIntent intent) {
        return switch (intent) {
            case PREVIEW -> previewAllowed;
            case EXPORT -> exportAllowed;
            case RUNTIME_METADATA -> false;
        };
    }
}
