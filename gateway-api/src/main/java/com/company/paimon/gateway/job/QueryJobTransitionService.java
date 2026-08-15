package com.company.paimon.gateway.job;

import java.time.Clock;
import java.util.Objects;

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
}
