package com.company.paimon.gateway.metadata;

import com.company.paimon.gateway.policy.TablePolicy;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

@Service
public final class MetadataService {

    private final GravitinoClient gravitinoClient;
    private final TenantPolicyResolver policyResolver;
    private final MetadataCache filteredCache;
    private final boolean policyFallback;

    @Autowired
    public MetadataService(
            GravitinoClient gravitinoClient,
            TenantPolicyResolver policyResolver,
            @Value("${metadata.cache.max-size:256}") int cacheMaxSize,
            @Value("${metadata.cache.ttl:PT5M}") java.time.Duration cacheTtl,
            @Value("${metadata.policy-fallback:false}") boolean policyFallback) {
        this(gravitinoClient, policyResolver, new MetadataCache(cacheMaxSize, cacheTtl, java.time.Clock.systemUTC()), policyFallback);
    }

    MetadataService(GravitinoClient gravitinoClient, TenantPolicyResolver policyResolver) {
        this(gravitinoClient, policyResolver, new MetadataCache(256, java.time.Duration.ofMinutes(5), java.time.Clock.systemUTC()), false);
    }

    MetadataService(GravitinoClient gravitinoClient, TenantPolicyResolver policyResolver, MetadataCache filteredCache) {
        this(gravitinoClient, policyResolver, filteredCache, false);
    }

    MetadataService(GravitinoClient gravitinoClient, TenantPolicyResolver policyResolver, MetadataCache filteredCache, boolean policyFallback) {
        this.gravitinoClient = Objects.requireNonNull(gravitinoClient, "gravitinoClient");
        this.policyResolver = Objects.requireNonNull(policyResolver, "policyResolver");
        this.filteredCache = Objects.requireNonNull(filteredCache, "filteredCache");
        this.policyFallback = policyFallback;
    }

    public List<Catalog> catalogs(String tenantId) {
        PolicyScope scope = scopeFor(tenantId);
        if (scope.tables().isEmpty()) {
            return List.of();
        }
        CacheKey cacheKey = new CacheKey(tenantId, scope.cacheScope(), "catalogs");
        return cached(cacheKey, () -> {
            List<String> discovered = safeDiscover(() -> gravitinoClient.listCatalogs());
            java.util.LinkedHashSet<String> merged = new java.util.LinkedHashSet<>();
            discovered.stream().filter(scope::allowsCatalog).forEach(merged::add);
            if (policyFallback) {
                scope.tables().stream().map(QualifiedTable::catalog).distinct().sorted().forEach(merged::add);
            }
            return merged.stream().map(Catalog::new).toList();
        });
    }

    public List<Schema> schemas(String tenantId, String catalog) {
        PolicyScope scope = scopeFor(tenantId);
        if (!scope.allowsCatalog(catalog)) {
            return List.of();
        }
        CacheKey cacheKey = new CacheKey(tenantId, scope.cacheScope(), "schemas:" + catalog);
        return cached(cacheKey, () -> {
            List<String> discovered = safeDiscover(() -> gravitinoClient.listSchemas(catalog));
            java.util.LinkedHashSet<String> merged = new java.util.LinkedHashSet<>();
            discovered.stream().filter(schema -> scope.allowsSchema(catalog, schema)).forEach(merged::add);
            if (policyFallback) {
                scope.tables().stream()
                        .filter(t -> t.catalog().equalsIgnoreCase(catalog))
                        .map(QualifiedTable::schema)
                        .distinct()
                        .sorted()
                        .forEach(merged::add);
            }
            return merged.stream().map(Schema::new).toList();
        });
    }

    public List<Table> tables(String tenantId, String catalog, String schema) {
        PolicyScope scope = scopeFor(tenantId);
        if (!scope.allowsSchema(catalog, schema)) {
            return List.of();
        }
        CacheKey cacheKey = new CacheKey(tenantId, scope.cacheScope(), "tables:" + catalog + ":" + schema);
        return cached(cacheKey, () -> {
            List<String> discovered = safeDiscover(() -> gravitinoClient.listTables(catalog, schema));
            java.util.LinkedHashSet<String> merged = new java.util.LinkedHashSet<>();
            discovered.stream().filter(table -> scope.allowsTable(catalog, schema, table)).forEach(merged::add);
            if (policyFallback) {
                scope.tables().stream()
                        .filter(t -> t.catalog().equalsIgnoreCase(catalog) && t.schema().equalsIgnoreCase(schema))
                        .map(QualifiedTable::table)
                        .distinct()
                        .sorted()
                        .forEach(merged::add);
            }
            return merged.stream().map(Table::new).toList();
        });
    }

    private List<String> safeDiscover(java.util.function.Supplier<List<String>> call) {
        if (!policyFallback) {
            return call.get();
        }
        try {
            return call.get();
        } catch (RuntimeException ignored) {
            return List.of();
        }
    }

    @SuppressWarnings("unchecked")
    private <T> List<T> cached(CacheKey cacheKey, java.util.function.Supplier<List<T>> loader) {
        return filteredCache.getOrLoad(cacheKey, () -> List.copyOf(loader.get()));
    }

    private PolicyScope scopeFor(String tenantId) {
        Objects.requireNonNull(tenantId, "tenantId");
        return new PolicyScope(policyResolver.resolve(tenantId));
    }

    public record Catalog(String name) {
    }

    public record Schema(String name) {
    }

    public record Table(String name) {
    }

    @FunctionalInterface
    public interface TenantPolicyResolver {
        List<TablePolicy> resolve(String tenantId);
    }

    private record CacheKey(String tenantId, List<String> scope, String resource) {
        private CacheKey {
            scope = List.copyOf(scope);
        }
    }

    private record PolicyScope(List<QualifiedTable> tables, List<String> cacheScope) {
        private PolicyScope(List<TablePolicy> policies) {
            this(authorizedTables(policies), cacheScope(authorizedTables(policies)));
        }

        private static List<QualifiedTable> authorizedTables(List<TablePolicy> policies) {
            if (policies == null) {
                return List.of();
            }
            List<QualifiedTable> tables = new ArrayList<>();
            for (TablePolicy policy : policies) {
                if (policy != null && (policy.previewAllowed() || policy.exportAllowed())) {
                    QualifiedTable.parse(policy.qualifiedTable()).ifPresent(tables::add);
                }
            }
            return List.copyOf(tables);
        }

        private static List<String> cacheScope(List<QualifiedTable> tables) {
            return tables.stream()
                    .map(QualifiedTable::normalized)
                    .sorted(Comparator.naturalOrder())
                    .toList();
        }

        private boolean allowsCatalog(String catalog) {
            return tables.stream().anyMatch(table -> table.catalog().equalsIgnoreCase(catalog));
        }

        private boolean allowsSchema(String catalog, String schema) {
            return tables.stream().anyMatch(table -> table.catalog().equalsIgnoreCase(catalog)
                    && table.schema().equalsIgnoreCase(schema));
        }

        private boolean allowsTable(String catalog, String schema, String tableName) {
            return tables.stream().anyMatch(table -> table.catalog().equalsIgnoreCase(catalog)
                    && table.schema().equalsIgnoreCase(schema)
                    && table.table().equalsIgnoreCase(tableName));
        }
    }

    private record QualifiedTable(String catalog, String schema, String table) {
        private static java.util.Optional<QualifiedTable> parse(String qualifiedTable) {
            if (qualifiedTable == null) {
                return java.util.Optional.empty();
            }
            String[] segments = qualifiedTable.split("\\.", -1);
            if (segments.length != 3 || segments[0].isBlank() || segments[1].isBlank() || segments[2].isBlank()) {
                return java.util.Optional.empty();
            }
            return java.util.Optional.of(new QualifiedTable(segments[0], segments[1], segments[2]));
        }

        private String normalized() {
            return String.join(".", catalog, schema, table).toLowerCase(Locale.ROOT);
        }
    }
}
