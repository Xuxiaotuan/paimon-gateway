package com.company.paimon.gateway.job;

import java.time.Instant;
import java.util.UUID;

public interface QueryJobTransitionStore {

    /**
     * Atomically claims the event identity and, when it has not been claimed,
     * validates and applies the requested status transition.
     */
    QueryJobTransitionResult claimAndApply(
            QueryJobTransition transition,
            QueryJobStateMachine stateMachine,
            Instant updatedAt);

    /** Atomically bridges SUBMITTED through RUNNING before applying a terminal observation. */
    QueryJobTransitionResult claimAndApplyTerminal(
            UUID queryId,
            int attempt,
            UUID terminalEventId,
            QueryStatus terminalStatus,
            UUID syntheticRunningEventId,
            QueryJobStateMachine stateMachine,
            Instant updatedAt);
}
