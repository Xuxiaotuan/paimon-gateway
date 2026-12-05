package com.company.paimon.gateway.auth;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;

class AuthPropertiesStartupValidationTest {

    private final ApplicationContextRunner context = new ApplicationContextRunner()
            .withUserConfiguration(AuthPropertiesConfiguration.class)
            .withPropertyValues(
                    "gateway.auth.enabled=true",
                    "gateway.auth.bootstrap.username=test-user",
                    "gateway.auth.bootstrap.password=test-password",
                    "gateway.auth.bootstrap.tenant-id=trusted-tenant",
                    "gateway.auth.bootstrap.requester-id=trusted-requester");

    @Test
    void contextStartupRejectsMissingJwtSecretWhenAuthenticationIsEnabled() {
        context.run(result -> {
            assertThat(result).hasFailed();
            assertThat(result.getStartupFailure()).hasStackTraceContaining(
                    "gateway.auth.jwt-secret must be configured when auth is enabled");
        });
    }

    @Test
    void contextStartupRejectsShortJwtSecretWhenAuthenticationIsEnabled() {
        context.withPropertyValues("gateway.auth.jwt-secret=short").run(result -> {
            assertThat(result).hasFailed();
            assertThat(result.getStartupFailure()).hasStackTraceContaining(
                    "gateway.auth.jwt-secret must contain at least 32 UTF-8 bytes when auth is enabled");
        });
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(AuthProperties.class)
    static class AuthPropertiesConfiguration {
    }
}
