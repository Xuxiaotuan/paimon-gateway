package com.company.paimon.gateway.job;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public final class RuntimeDescriptorSettings {

    private final String gravitinoUrl;
    private final String metalake;
    private final int maxRows;
    private final String callbackUrl;

    public RuntimeDescriptorSettings(
            @Value("${gravitino.base-url:http://localhost:8090}") String gravitinoUrl,
            @Value("${gravitino.metalake:default}") String metalake,
            @Value("${runtime-descriptor.max-rows:1000}") int maxRows,
            @Value("${runtime-descriptor.callback-url:http://localhost:8080/internal/query-events}") String callbackUrl) {
        this.gravitinoUrl = requireText(gravitinoUrl, "gravitinoUrl");
        this.metalake = requireText(metalake, "metalake");
        if (maxRows <= 0) {
            throw new IllegalArgumentException("maxRows must be positive");
        }
        this.maxRows = maxRows;
        this.callbackUrl = requireText(callbackUrl, "callbackUrl");
    }

    static RuntimeDescriptorSettings defaults() {
        return new RuntimeDescriptorSettings(
                "http://localhost:8090", "default", 1_000, "http://localhost:8080/internal/query-events");
    }

    String gravitinoUrl() {
        return gravitinoUrl;
    }

    String metalake() {
        return metalake;
    }

    int maxRows() {
        return maxRows;
    }

    String callbackUrl() {
        return callbackUrl;
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }
}
