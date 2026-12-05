package com.company.paimon.gateway.job;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

import static com.company.paimon.gateway.job.QueryStatus.ANALYZING;
import static com.company.paimon.gateway.job.QueryStatus.CLEANED;
import static com.company.paimon.gateway.job.QueryStatus.FINISHED;
import static com.company.paimon.gateway.job.QueryStatus.RUNNING;
import static com.company.paimon.gateway.job.QueryStatus.SUBMITTED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueryJobTransitionServiceTest {

    private final InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore();
    private final QueryJobTransitionService service = new QueryJobTransitionService(
            store,
            new QueryJobStateMachine(),
            Clock.fixed(Instant.parse("2026-08-15T02:45:00Z"), ZoneOffset.UTC));

    @Test
    void appliesValidTransitionOnce() {
        QueryJob job = job(ANALYZING);
        store.save(job);
        QueryJobTransition transition = transition(job, ANALYZING, SUBMITTED);

        QueryJobTransitionResult result = service.transition(transition);

        assertThat(result.applied()).isTrue();
        assertThat(result.job().status()).isEqualTo(SUBMITTED);
        assertThat(result.job().updatedAt()).isEqualTo(Instant.parse("2026-08-15T02:45:00Z"));
    }

    @Test
    void duplicateEventReturnsOriginalResultWithoutApplyingAgain() {
        QueryJob job = job(ANALYZING);
        store.save(job);
        QueryJobTransition transition = transition(job, ANALYZING, SUBMITTED);

        QueryJobTransitionResult first = service.transition(transition);
        QueryJobTransitionResult duplicate = service.transition(transition);

        assertThat(first.applied()).isTrue();
        assertThat(duplicate.applied()).isFalse();
        assertThat(duplicate.job()).isEqualTo(first.job());
        assertThat(store.find(job.queryId(), job.attempt()).status()).isEqualTo(SUBMITTED);
    }

    @Test
    void rejectsProhibitedTransitionWithoutChangingJob() {
        QueryJob job = job(FINISHED);
        store.save(job);

        assertThatThrownBy(() -> service.transition(transition(job, FINISHED, RUNNING)))
                .isInstanceOf(IllegalStateException.class);

        assertThat(store.find(job.queryId(), job.attempt())).isEqualTo(job);
    }

    @Test
    void cleanedJobCannotTransitionFurther() {
        QueryJob job = job(CLEANED);
        store.save(job);

        assertThatThrownBy(() -> service.transition(transition(job, CLEANED, RUNNING)))
                .isInstanceOf(IllegalStateException.class);

        assertThat(store.find(job.queryId(), job.attempt())).isEqualTo(job);
    }

    @Test
    void inMemoryCancellationClaimObservesCallbackTerminalStateInsteadOfStaleJob() {
        QueryJob running = job(RUNNING);
        store.save(running);
        service.transition(transition(running, RUNNING, FINISHED));

        QueryJobStore.CancellationClaimResult claim = store.claimCancellation(
                running, new QueryJobStateMachine(), Instant.parse("2026-08-15T02:46:00Z"));

        assertThat(claim).isEqualTo(QueryJobStore.CancellationClaimResult.TERMINAL);
        assertThat(store.find(running.queryId(), running.attempt()).status()).isEqualTo(FINISHED);
    }

    private QueryJob job(QueryStatus status) {
        Instant createdAt = Instant.parse("2026-08-15T02:40:00Z");
        return new QueryJob(
                UUID.randomUUID(),
                0,
                status,
                "PREVIEW",
                "requester",
                "tenant",
                "{}",
                "sales",
                "reporting",
                "SELECT order_id FROM orders LIMIT 10",
                null,
                createdAt,
                createdAt);
    }

    private QueryJobTransition transition(QueryJob job, QueryStatus from, QueryStatus to) {
        return new QueryJobTransition(job.queryId(), job.attempt(), UUID.randomUUID(), from, to);
    }
}
