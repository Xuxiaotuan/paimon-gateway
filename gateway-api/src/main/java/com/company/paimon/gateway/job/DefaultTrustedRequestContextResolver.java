package com.company.paimon.gateway.job;

import java.util.Optional;

import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;

public final class DefaultTrustedRequestContextResolver implements TrustedRequestContextResolver {

    @Override
    public Optional<TrustedRequestContext> resolve() {
        Authentication authentication = SecurityContextHolder.getContext().getAuthentication();
        if (authentication != null && authentication.getPrincipal() instanceof TrustedRequestContext context) {
            return Optional.of(context);
        }
        return Optional.empty();
    }
}
