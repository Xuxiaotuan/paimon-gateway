package com.company.paimon.gateway.job;

import java.time.Instant;

public interface QueryJobTransitionStore {

    /**
     * Atomically claims the event identity and, when it has not been claimed,
     * validates and applies the requested status transition.
     */
    QueryJobTransitionResult claimAndApply(
            QueryJobTransition transition,
            QueryJobStateMachine stateMachine,
            Instant updatedAt);
}
