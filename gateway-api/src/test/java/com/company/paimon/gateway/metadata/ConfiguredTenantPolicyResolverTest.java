package com.company.paimon.gateway.metadata;

import com.company.paimon.gateway.policy.TablePolicy;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ConfiguredTenantPolicyResolverTest {

    @Test
    void deniesTenantWithoutConfiguredPolicies() {
        ConfiguredTenantPolicyResolver resolver = new ConfiguredTenantPolicyResolver(new MetadataPolicyProperties());

        assertThat(resolver.resolve("tenant-without-policy")).isEmpty();
    }

    @Test
    void returnsOnlyPoliciesConfiguredForTheRequestedTenant() {
        MetadataPolicyProperties properties = new MetadataPolicyProperties();
        TablePolicy orders = new TablePolicy("sales.reporting.orders", true, false, false, List.of());
        properties.setTenantPolicies(Map.of("tenant-a", List.of(orders)));
        ConfiguredTenantPolicyResolver resolver = new ConfiguredTenantPolicyResolver(properties);

        assertThat(resolver.resolve("tenant-a")).containsExactly(orders);
        assertThat(resolver.resolve("tenant-b")).isEmpty();
    }
}
