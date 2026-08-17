package com.company.paimon.gateway.metadata;

import com.company.paimon.gateway.policy.TablePolicy;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Objects;

@Component
public final class ConfiguredTenantPolicyResolver implements MetadataService.TenantPolicyResolver {

    private final MetadataPolicyProperties properties;

    public ConfiguredTenantPolicyResolver(MetadataPolicyProperties properties) {
        this.properties = Objects.requireNonNull(properties, "properties");
    }

    @Override
    public List<TablePolicy> resolve(String tenantId) {
        return properties.getTenantPolicies().getOrDefault(tenantId, List.of());
    }
}
