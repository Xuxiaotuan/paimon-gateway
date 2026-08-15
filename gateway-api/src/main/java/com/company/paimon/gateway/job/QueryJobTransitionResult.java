package com.company.paimon.gateway.job;

import java.util.Objects;

public record QueryJobTransitionResult(QueryJob job, boolean applied) {

    public QueryJobTransitionResult {
        Objects.requireNonNull(job, "job");
    }
}
