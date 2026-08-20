package com.company.paimon.gateway.auth;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.nio.charset.StandardCharsets;

@ConfigurationProperties("gateway.auth")
public record AuthProperties(boolean enabled, String jwtSecret, BootstrapIdentity bootstrap) {

    public AuthProperties {
        if (enabled) {
            requireText(jwtSecret, "gateway.auth.jwt-secret");
            if (jwtSecret.getBytes(StandardCharsets.UTF_8).length < 32) {
                throw new IllegalArgumentException(
                        "gateway.auth.jwt-secret must contain at least 32 UTF-8 bytes when auth is enabled");
            }
            if (bootstrap == null) {
                throw new IllegalArgumentException("gateway.auth.bootstrap must be configured when auth is enabled");
            }
            bootstrap.validate();
        }
    }

    public record BootstrapIdentity(String username, String password, String tenantId, String requesterId) {

        private void validate() {
            requireText(username, "gateway.auth.bootstrap.username");
            requireText(password, "gateway.auth.bootstrap.password");
            requireText(tenantId, "gateway.auth.bootstrap.tenant-id");
            requireText(requesterId, "gateway.auth.bootstrap.requester-id");
        }
    }

    private static void requireText(String value, String property) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(property + " must be configured when auth is enabled");
        }
    }
}
