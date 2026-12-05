package com.company.paimon.gateway.job;

import java.util.UUID;

public record RuntimeDescriptor(
        UUID queryId,
        int attempt,
        String intent,
        String sql,
        String catalog,
        String schema,
        String gravitinoUrl,
        String metalake,
        String exportFormat,
        String resultPath,
        int maxRows,
        String callbackUrl,
        String jobToken) {
}
