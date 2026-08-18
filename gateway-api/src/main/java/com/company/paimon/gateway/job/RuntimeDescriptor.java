package com.company.paimon.gateway.job;

import java.util.UUID;

public record RuntimeDescriptor(
        UUID queryId,
        int attempt,
        String sql,
        String catalog,
        String schema,
        String gravitinoUrl,
        String resultPath,
        int maxRows,
        String callbackUrl,
        String jobToken) {
}
