package com.company.paimon.gateway.job;

import java.util.Optional;

public interface TrustedRequestContextResolver {

    Optional<TrustedRequestContext> resolve();
}
