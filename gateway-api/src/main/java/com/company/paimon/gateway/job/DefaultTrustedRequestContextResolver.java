package com.company.paimon.gateway.job;

import java.util.Optional;

public final class DefaultTrustedRequestContextResolver implements TrustedRequestContextResolver {

    @Override
    public Optional<TrustedRequestContext> resolve() {
        return Optional.empty();
    }
}
