package com.company.paimon.gateway.job;

import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.context.annotation.Bean;

@AutoConfiguration
class TrustedRequestContextResolverConfiguration {

    @Bean
    @ConditionalOnMissingBean(TrustedRequestContextResolver.class)
    TrustedRequestContextResolver defaultTrustedRequestContextResolver() {
        return new DefaultTrustedRequestContextResolver();
    }
}
