package com.company.paimon.gateway.job;

import org.junit.jupiter.api.Test;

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
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueryJobStateMachineTest {

    private final QueryJobStateMachine machine = new QueryJobStateMachine();

    @Test
    void allowsAnalyzingToSubmitted() {
        assertThat(machine.canTransition(ANALYZING, SUBMITTED)).isTrue();
    }

    @Test
    void rejectsFinishedToRunning() {
        assertThat(machine.canTransition(FINISHED, RUNNING)).isFalse();
    }

    @Test
    void transitionRejectsTerminalStatusRegression() {
        assertThatThrownBy(() -> machine.transition(FINISHED, RUNNING))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void permitsOnlyDocumentedLifecycleTransitions() {
        assertThat(machine.canTransition(CREATED, ANALYZING)).isTrue();
        assertThat(machine.canTransition(ANALYZING, REJECTED)).isTrue();
        assertThat(machine.canTransition(SUBMITTED, RUNNING)).isTrue();
        assertThat(machine.canTransition(SUBMITTED, CANCELLED)).isTrue();
        assertThat(machine.canTransition(RUNNING, FINISHED)).isTrue();
        assertThat(machine.canTransition(RUNNING, FAILED)).isTrue();
        assertThat(machine.canTransition(RUNNING, CANCELLED)).isTrue();
        assertThat(machine.canTransition(RUNNING, TIMEOUT)).isTrue();
    }

    @Test
    void permitsTerminalStatusesToBeCleaned() {
        assertThat(machine.canTransition(FINISHED, CLEANED)).isTrue();
        assertThat(machine.canTransition(FAILED, CLEANED)).isTrue();
        assertThat(machine.canTransition(CANCELLED, CLEANED)).isTrue();
        assertThat(machine.canTransition(TIMEOUT, CLEANED)).isTrue();
        assertThat(machine.canTransition(REJECTED, CLEANED)).isFalse();
    }
}
