package com.company.paimon.gateway.execution;

import com.company.paimon.gateway.job.QueryJobTransitionResult;

import java.util.Objects;

/** Distinguishes an authoritative owned event result from a database-fenced stale owner. */
public record OwnedQueryExecutionEventResult(Outcome outcome, QueryJobTransitionResult transition) {

    public OwnedQueryExecutionEventResult {
        Objects.requireNonNull(outcome, "outcome");
        if ((outcome == Outcome.OWNED) != (transition != null)) {
            throw new IllegalArgumentException("transition must be present exactly when ownership is valid");
        }
    }

    public static OwnedQueryExecutionEventResult owned(QueryJobTransitionResult transition) {
        return new OwnedQueryExecutionEventResult(Outcome.OWNED, Objects.requireNonNull(transition, "transition"));
    }

    public static OwnedQueryExecutionEventResult lostOwnership() {
        return new OwnedQueryExecutionEventResult(Outcome.LOST_OWNERSHIP, null);
    }

    public enum Outcome {
        OWNED,
        LOST_OWNERSHIP
    }
}
