package com.company.paimon.gateway.result;

import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

public final class ResultPathFactory {

    private static final Pattern TENANT_ID = Pattern.compile("[A-Za-z0-9_-]+");

    public String resultPath(String tenantId, UUID queryId, int attempt) {
        Objects.requireNonNull(tenantId, "tenantId");
        Objects.requireNonNull(queryId, "queryId");
        if (!TENANT_ID.matcher(tenantId).matches()) {
            throw new IllegalArgumentException("tenantId contains unsafe path characters");
        }
        if (attempt < 0) {
            throw new IllegalArgumentException("attempt must not be negative");
        }
        return "queries/" + tenantId + "/" + queryId + "/" + attempt + "/";
    }
}
