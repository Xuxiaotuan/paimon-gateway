package com.company.paimon.gateway.job;

import com.company.paimon.gateway.GatewayApplication;
import io.fabric8.kubernetes.client.KubernetesClient;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(classes = {GatewayApplication.class, TrustedRequestContextResolverContextTest.AuthenticationResolverConfiguration.class})
class TrustedRequestContextResolverContextTest {

    @MockBean
    private KubernetesClient kubernetesClient;

    @Autowired
    private TrustedRequestContextResolver resolver;

    @Test
    void contextStartsWithAuthenticationResolver() {
        assertThat(resolver).isInstanceOf(AuthenticationTrustedRequestContextResolver.class);
    }

    @TestConfiguration
    static class AuthenticationResolverConfiguration {

        @Bean
        TrustedRequestContextResolver authenticationTrustedRequestContextResolver() {
            return new AuthenticationTrustedRequestContextResolver();
        }
    }

    static final class AuthenticationTrustedRequestContextResolver implements TrustedRequestContextResolver {

        @Override
        public Optional<TrustedRequestContext> resolve() {
            return Optional.empty();
        }
    }
}
