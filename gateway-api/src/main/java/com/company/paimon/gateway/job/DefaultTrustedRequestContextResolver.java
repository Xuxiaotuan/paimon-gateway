package com.company.paimon.gateway.job;

import org.springframework.stereotype.Component;

import java.util.Optional;

@Component
public final class DefaultTrustedRequestContextResolver implements TrustedRequestContextResolver {

    @Override
    public Optional<TrustedRequestContext> resolve() {
        return Optional.empty();
    }
}
