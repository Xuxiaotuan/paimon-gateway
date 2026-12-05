package com.company.paimon.gateway.job;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.Objects;
import java.util.UUID;

public final class QueryJobTransitionService {

    private final QueryJobTransitionStore store;
    private final QueryJobStateMachine stateMachine;
    private final Clock clock;

    public QueryJobTransitionService(QueryJobTransitionStore store, QueryJobStateMachine stateMachine, Clock clock) {
        this.store = Objects.requireNonNull(store, "store");
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public QueryJobTransitionResult transition(QueryJobTransition transition) {
        return store.claimAndApply(transition, stateMachine, clock.instant());
    }

    public QueryJobTransitionResult transitionTerminal(
            UUID queryId, int attempt, UUID terminalEventId, QueryStatus terminalStatus) {
        Objects.requireNonNull(queryId, "queryId");
        Objects.requireNonNull(terminalEventId, "terminalEventId");
        if (attempt < 0) {
            throw new IllegalArgumentException("attempt must not be negative");
        }
        if (terminalStatus != QueryStatus.FINISHED
                && terminalStatus != QueryStatus.FAILED
                && terminalStatus != QueryStatus.CANCELLED
                && terminalStatus != QueryStatus.TIMEOUT) {
            throw new IllegalArgumentException("terminalStatus must be a runtime terminal status");
        }
        UUID runningEventId = UUID.nameUUIDFromBytes(
                (queryId + ":" + attempt + ":SYNTHETIC_RUNNING").getBytes(StandardCharsets.UTF_8));
        return store.claimAndApplyTerminal(
                queryId, attempt, terminalEventId, terminalStatus, runningEventId, stateMachine, clock.instant());
    }
}
