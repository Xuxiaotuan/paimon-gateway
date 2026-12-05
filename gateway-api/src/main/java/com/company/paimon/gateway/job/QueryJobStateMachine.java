package com.company.paimon.gateway.job;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

import static com.company.paimon.gateway.job.QueryStatus.ANALYZING;
import static com.company.paimon.gateway.job.QueryStatus.CANCELLED;
import static com.company.paimon.gateway.job.QueryStatus.CLEANED;
import static com.company.paimon.gateway.job.QueryStatus.CREATED;
import static com.company.paimon.gateway.job.QueryStatus.FAILED;
import static com.company.paimon.gateway.job.QueryStatus.FINISHED;
import static com.company.paimon.gateway.job.QueryStatus.REJECTED;
import static com.company.paimon.gateway.job.QueryStatus.RUNNING;
import static com.company.paimon.gateway.job.QueryStatus.SUBMITTED;
import static com.company.paimon.gateway.job.QueryStatus.TIMEOUT;

public final class QueryJobStateMachine {

    private static final Map<QueryStatus, Set<QueryStatus>> TRANSITIONS = transitions();

    public boolean canTransition(QueryStatus from, QueryStatus to) {
        return TRANSITIONS.getOrDefault(from, Set.of()).contains(to);
    }

    public QueryStatus transition(QueryStatus from, QueryStatus to) {
        if (!canTransition(from, to)) {
            throw new InvalidQueryJobTransitionException(
                    "Invalid query job transition: " + from + " -> " + to, from);
        }
        return to;
    }

    private static Map<QueryStatus, Set<QueryStatus>> transitions() {
        Map<QueryStatus, Set<QueryStatus>> transitions = new EnumMap<>(QueryStatus.class);
        transitions.put(CREATED, EnumSet.of(ANALYZING));
        transitions.put(ANALYZING, EnumSet.of(REJECTED, SUBMITTED));
        transitions.put(SUBMITTED, EnumSet.of(RUNNING, CANCELLED));
        transitions.put(RUNNING, EnumSet.of(FINISHED, FAILED, CANCELLED, TIMEOUT));
        transitions.put(FINISHED, EnumSet.of(CLEANED));
        transitions.put(FAILED, EnumSet.of(CLEANED));
        transitions.put(CANCELLED, EnumSet.of(CLEANED));
        transitions.put(TIMEOUT, EnumSet.of(CLEANED));
        return Map.copyOf(transitions);
    }
}
