package com.company.paimon.gateway.metadata;

import com.company.paimon.gateway.policy.TablePolicy;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

@Component
@ConfigurationProperties(prefix = "metadata")
public final class MetadataPolicyProperties {

    private Map<String, List<TablePolicy>> tenantPolicies = Map.of();

    public Map<String, List<TablePolicy>> getTenantPolicies() {
        return tenantPolicies;
    }

    public void setTenantPolicies(Map<String, List<TablePolicy>> tenantPolicies) {
        this.tenantPolicies = tenantPolicies == null ? Map.of() : Map.copyOf(tenantPolicies);
    }
}
