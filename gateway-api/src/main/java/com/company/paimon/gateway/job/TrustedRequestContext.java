package com.company.paimon.gateway.job;

public record TrustedRequestContext(String tenantId, String requesterId) {

    public TrustedRequestContext {
        requireText(tenantId, "tenantId");
        requireText(requesterId, "requesterId");
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }
}
