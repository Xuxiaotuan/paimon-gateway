package com.company.paimon.gateway.pekko;

import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.execution.QueryExecutionEventService;
import com.company.paimon.gateway.job.InMemoryQueryJobTransitionStore;
import com.company.paimon.gateway.job.JobTokenService;
import com.company.paimon.gateway.job.QueryCallback;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryJobStore;
import com.company.paimon.gateway.job.QueryJobStateMachine;
import com.company.paimon.gateway.job.QueryJobTransitionService;
import com.company.paimon.gateway.job.QueryStatus;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionOperations;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PekkoStatusRecoveryTest {

    private static final Instant STARTUP = Instant.parse("2026-08-30T00:00:00Z");
    private static final Clock TOKEN_CLOCK = Clock.fixed(STARTUP, ZoneOffset.UTC);

    @Test
    void rollingReplicaIgnoresOwnerlessDelayedDispatchAndEveryUnexpiredPersistedLease() throws Exception {
        MutableClock databaseClock = new MutableClock(STARTUP);
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore(databaseClock);
        QueryJob delayedOwnerless = job(QueryStatus.SUBMITTED, ExecutionBackend.PEKKO, STARTUP.minusSeconds(600));
        QueryJob gatewayAWithLongerConfiguration = job(
                QueryStatus.RUNNING, ExecutionBackend.PEKKO, STARTUP.minusSeconds(600));
        store.save(delayedOwnerless);
        store.save(gatewayAWithLongerConfiguration);
        assertThat(store.claimExecutionLease(
                gatewayAWithLongerConfiguration, "gateway-a", Duration.ofSeconds(60))).isTrue();
        databaseClock.advance(Duration.ofSeconds(31));
        ScheduledExecutorService control = scheduler();
        ScheduledExecutorService workers = scheduler();
        ScheduledExecutorService leases = scheduler();
        PekkoStatusRecovery recovery = recovery(
                store, events(store, tokens()), tokens(), 100, control, workers, leases, "gateway-b");
        try {
            recovery.recoverAtStartup();
            recovery.startupCompletion().get(5, TimeUnit.SECONDS);
            Thread.sleep(100);

            assertThat(store.find(delayedOwnerless.queryId(), 0).status()).isEqualTo(QueryStatus.SUBMITTED);
            assertThat(store.find(gatewayAWithLongerConfiguration.queryId(), 0).status())
                    .isEqualTo(QueryStatus.RUNNING);
        } finally {
            recovery.close();
            shutdown(control, workers, leases);
        }
    }

    @Test
    void periodicRecoveryClaimsReleasedLeaseAndDrainsMoreThanOneBatch() throws Exception {
        MutableClock databaseClock = new MutableClock(STARTUP);
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore(databaseClock);
        List<QueryJob> candidates = new ArrayList<>();
        for (int index = 0; index < 101; index++) {
            QueryJob candidate = job(QueryStatus.SUBMITTED, ExecutionBackend.PEKKO, STARTUP.minusSeconds(index));
            candidates.add(candidate);
            store.save(candidate);
            assertThat(store.claimExecutionLease(candidate, "stopped-gateway", Duration.ofSeconds(60))).isTrue();
        }
        ScheduledExecutorService control = scheduler();
        ScheduledExecutorService workers = scheduler();
        ScheduledExecutorService leases = scheduler();
        PekkoStatusRecovery recovery = recovery(
                store, events(store, tokens()), tokens(), 100, control, workers, leases, "gateway-b");
        try {
            recovery.recoverAtStartup();
            recovery.startupCompletion().get(5, TimeUnit.SECONDS);
            assertThat(candidates).allSatisfy(candidate -> assertThat(
                    store.find(candidate.queryId(), 0).status()).isEqualTo(QueryStatus.SUBMITTED));

            candidates.forEach(candidate -> store.expireExecutionLease(candidate, "stopped-gateway"));

            assertThat(await(() -> candidates.stream().allMatch(candidate ->
                    store.find(candidate.queryId(), 0).status() == QueryStatus.FAILED))).isTrue();
        } finally {
            recovery.close();
            shutdown(control, workers, leases);
        }
    }

    @Test
    void capacityPermitsBoundClaimsAndRenewalsToTheProductionExecutorAndEventuallyDrain101()
            throws Exception {
        MutableClock databaseClock = new MutableClock(STARTUP);
        InMemoryQueryJobTransitionStore delegateStore = new InMemoryQueryJobTransitionStore(databaseClock);
        List<QueryJob> candidates = new ArrayList<>();
        for (int index = 0; index < 101; index++) {
            QueryJob candidate = job(QueryStatus.SUBMITTED, ExecutionBackend.PEKKO, STARTUP.minusSeconds(index));
            candidates.add(candidate);
            delegateStore.save(candidate);
            assertThat(delegateStore.claimExecutionLease(
                    candidate, "stopped-gateway", Duration.ofSeconds(60))).isTrue();
            delegateStore.expireExecutionLease(candidate, "stopped-gateway");
        }
        JobTokenService tokens = tokens();
        QueryExecutionEventService delegateEvents = events(delegateStore, tokens);
        QueryExecutionEventService blockingEvents = mock(QueryExecutionEventService.class);
        AtomicInteger enteredCount = new AtomicInteger();
        CountDownLatch firstFourEntered = new CountDownLatch(4);
        CountDownLatch releaseFirstFour = new CountDownLatch(1);
        when(blockingEvents.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            if (enteredCount.incrementAndGet() <= 4) {
                firstFourEntered.countDown();
                assertThat(releaseFirstFour.await(5, TimeUnit.SECONDS)).isTrue();
            }
            return delegateEvents.applyOwned(invocation.getArgument(0), invocation.getArgument(1));
        });
        ScheduledExecutorService trigger = scheduler();
        ThreadPoolExecutor workers = productionRecoveryExecutor();
        ScheduledExecutorService leases = scheduler();
        PekkoStatusRecovery recovery = recovery(
                delegateStore, blockingEvents, tokens, 100, 36, trigger, workers, leases, "gateway-b");
        try {
            recovery.recoverAtStartup();
            assertThat(firstFourEntered.await(3, TimeUnit.SECONDS)).isTrue();

            List<QueryJob> notClaimedByRecovery = delegateStore.claimExpiredExecutionLeases(
                    ExecutionBackend.PEKKO, "capacity-observer", Duration.ofMillis(300), 500);
            assertThat(notClaimedByRecovery).hasSize(66);
            notClaimedByRecovery.forEach(candidate ->
                    delegateStore.expireExecutionLease(candidate, "capacity-observer"));
            assertThat(candidates.stream().filter(candidate ->
                    delegateStore.find(candidate.queryId(), 0).status() == QueryStatus.FAILED)).isEmpty();

            releaseFirstFour.countDown();
            boolean drained = await(() -> candidates.stream().allMatch(candidate ->
                    delegateStore.find(candidate.queryId(), 0).status() == QueryStatus.FAILED));
            long failed = candidates.stream().filter(candidate ->
                    delegateStore.find(candidate.queryId(), 0).status() == QueryStatus.FAILED).count();
            assertThat(drained)
                    .withFailMessage("failed=%s activeOperations=%s poolActive=%s poolQueue=%s completedTasks=%s",
                            failed, recovery.activeOperationCount(), workers.getActiveCount(),
                            workers.getQueue().size(), workers.getCompletedTaskCount())
                    .isTrue();
        } finally {
            releaseFirstFour.countDown();
            recovery.close();
            shutdown(trigger, workers, leases);
        }
    }

    @Test
    void rejectedClaimedOperationDropsRenewalAndActiveOwnershipForNaturalExpiry() throws Exception {
        MutableClock databaseClock = new MutableClock(STARTUP);
        InMemoryQueryJobTransitionStore delegateStore = new InMemoryQueryJobTransitionStore(databaseClock);
        QueryJob stale = job(QueryStatus.RUNNING, ExecutionBackend.PEKKO, STARTUP.minusSeconds(60));
        delegateStore.save(stale);
        assertThat(delegateStore.claimExecutionLease(
                stale, "dead-gateway", Duration.ofSeconds(1))).isTrue();
        delegateStore.expireExecutionLease(stale, "dead-gateway");
        QueryExecutionEventService events = mock(QueryExecutionEventService.class);
        ScheduledExecutorService trigger = scheduler();
        ExecutorService workers = new RejectAfterFirstExecutor();
        ScheduledExecutorService leases = scheduler();
        PekkoStatusRecovery recovery = recovery(
                delegateStore, events, tokens(), 100, 36, trigger, workers, leases, "gateway-b");
        try {
            recovery.recoverAtStartup();
            recovery.startupCompletion().get(3, TimeUnit.SECONDS);
            Thread.sleep(100);

            verify(events, never()).applyOwned(any(), anyString());
            assertThat(recovery.activeOperationCount()).isZero();
            assertThat(delegateStore.claimExpiredExecutionLeases(
                    ExecutionBackend.PEKKO, "gateway-c:recovery", Duration.ofSeconds(1), 10)).isEmpty();

            databaseClock.advance(Duration.ofSeconds(1));
            assertThat(delegateStore.claimExpiredExecutionLeases(
                    ExecutionBackend.PEKKO, "gateway-c:recovery", Duration.ofSeconds(1), 10))
                    .extracting(QueryJob::queryId)
                    .containsExactly(stale.queryId());
        } finally {
            recovery.close();
            shutdown(trigger, workers, leases);
        }
    }

    @Test
    void transientExecutorSaturationRetriesTheClaimedOperationWithoutLosingIt() throws Exception {
        MutableClock databaseClock = new MutableClock(STARTUP);
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore(databaseClock);
        QueryJob stale = job(QueryStatus.RUNNING, ExecutionBackend.PEKKO, STARTUP.minusSeconds(60));
        store.save(stale);
        assertThat(store.claimExecutionLease(stale, "dead-gateway", Duration.ofSeconds(1))).isTrue();
        store.expireExecutionLease(stale, "dead-gateway");
        JobTokenService tokens = tokens();
        ScheduledExecutorService trigger = scheduler();
        ExecutorService workers = new RejectSecondSubmissionOnceExecutor();
        ScheduledExecutorService leases = scheduler();
        PekkoStatusRecovery recovery = recovery(
                store, events(store, tokens), tokens, 100, 36, trigger, workers, leases, "gateway-b");
        try {
            recovery.recoverAtStartup();

            assertThat(await(() -> store.find(stale.queryId(), 0).status() == QueryStatus.FAILED)).isTrue();
            assertThat(recovery.activeOperationCount()).isZero();
        } finally {
            recovery.close();
            shutdown(trigger, workers, leases);
        }
    }

    @Test
    void transientEventFailureRetriesWithTheSameIdentityAndFreshValidTokensWhileRenewingOwnership()
            throws Exception {
        MutableClock databaseClock = new MutableClock(STARTUP);
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore(databaseClock);
        QueryJob stale = job(QueryStatus.RUNNING, ExecutionBackend.PEKKO, STARTUP.minusSeconds(60));
        store.save(stale);
        assertThat(store.claimExecutionLease(stale, "dead-gateway", Duration.ofSeconds(1))).isTrue();
        store.expireExecutionLease(stale, "dead-gateway");
        JobTokenService tokens = tokens();
        QueryExecutionEventService delegate = events(store, tokens);
        QueryExecutionEventService flaky = mock(QueryExecutionEventService.class);
        when(flaky.applyOwned(any(), anyString()))
                .thenThrow(new IllegalStateException("database unavailable"))
                .thenAnswer(invocation -> delegate.applyOwned(
                        invocation.getArgument(0), invocation.getArgument(1)));
        ScheduledExecutorService control = scheduler();
        ScheduledExecutorService workers = scheduler();
        ScheduledExecutorService leases = scheduler();
        PekkoStatusRecovery recovery = recovery(
                store, flaky, tokens, 5, control, workers, leases, "gateway-b");
        try {
            recovery.recoverAtStartup();
            assertThat(await(() -> store.find(stale.queryId(), 0).status() == QueryStatus.FAILED)).isTrue();

            ArgumentCaptor<QueryCallback> callbacks = ArgumentCaptor.forClass(QueryCallback.class);
            verify(flaky, times(2)).applyOwned(callbacks.capture(), anyString());
            assertThat(callbacks.getAllValues()).extracting(QueryCallback::eventId).containsOnly(
                    UUID.nameUUIDFromBytes((stale.queryId() + ":0:PEKKO_RECOVERY_FAILED")
                            .getBytes(StandardCharsets.UTF_8)));
            assertThat(callbacks.getAllValues()).allSatisfy(callback ->
                    assertThat(tokens.verifies(stale, callback.jobToken())).isTrue());
        } finally {
            recovery.close();
            shutdown(control, workers, leases);
        }
    }

    @Test
    void transientExecutorRejectionAfterAnEventFailureKeepsRetryingUntilFailedIsDurable()
            throws Exception {
        MutableClock databaseClock = new MutableClock(STARTUP);
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore(databaseClock);
        QueryJob stale = job(QueryStatus.RUNNING, ExecutionBackend.PEKKO, STARTUP.minusSeconds(60));
        store.save(stale);
        assertThat(store.claimExecutionLease(stale, "dead-gateway", Duration.ofSeconds(1))).isTrue();
        store.expireExecutionLease(stale, "dead-gateway");
        JobTokenService tokens = tokens();
        QueryExecutionEventService delegate = events(store, tokens);
        QueryExecutionEventService failsOnce = mock(QueryExecutionEventService.class);
        when(failsOnce.applyOwned(any(), anyString()))
                .thenThrow(new IllegalStateException("database unavailable"))
                .thenAnswer(invocation -> delegate.applyOwned(
                        invocation.getArgument(0), invocation.getArgument(1)));
        ScheduledExecutorService trigger = scheduler();
        RejectThirdSubmissionOnceExecutor workers = new RejectThirdSubmissionOnceExecutor();
        ScheduledExecutorService leases = scheduler();
        PekkoStatusRecovery recovery = new PekkoStatusRecovery(
                store, failsOnce, tokens, 5, 36, 1_000,
                Duration.ofMillis(300), Duration.ofMillis(50), Duration.ofMillis(250),
                trigger, workers, leases, "gateway-b", false);
        try {
            recovery.recoverAtStartup();

            assertThat(workers.awaitRejection()).isTrue();
            databaseClock.advance(Duration.ofMillis(250));
            Thread.sleep(120);
            databaseClock.advance(Duration.ofMillis(100));
            assertThat(store.claimExpiredExecutionLeases(
                    ExecutionBackend.PEKKO, "gateway-c:recovery", Duration.ofMillis(300), 10)).isEmpty();

            assertThat(await(() -> store.find(stale.queryId(), 0).status() == QueryStatus.FAILED)).isTrue();
            assertThat(recovery.activeOperationCount()).isZero();
        } finally {
            recovery.close();
            shutdown(trigger, workers, leases);
        }
    }

    @Test
    void blockedRecoveryEventKeepsLeaseAliveAndPreventsACompetingClaim() throws Exception {
        MutableClock databaseClock = new MutableClock(STARTUP);
        InMemoryQueryJobTransitionStore store = new InMemoryQueryJobTransitionStore(databaseClock);
        QueryJob stale = job(QueryStatus.RUNNING, ExecutionBackend.PEKKO, STARTUP.minusSeconds(60));
        store.save(stale);
        assertThat(store.claimExecutionLease(stale, "dead-gateway", Duration.ofSeconds(1))).isTrue();
        store.expireExecutionLease(stale, "dead-gateway");
        JobTokenService tokens = tokens();
        QueryExecutionEventService delegate = events(store, tokens);
        QueryExecutionEventService blocking = mock(QueryExecutionEventService.class);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        when(blocking.applyOwned(any(), anyString())).thenAnswer(invocation -> {
            entered.countDown();
            assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            return delegate.applyOwned(invocation.getArgument(0), invocation.getArgument(1));
        });
        ScheduledExecutorService control = scheduler();
        ScheduledExecutorService workers = scheduler();
        ScheduledExecutorService leases = scheduler();
        PekkoStatusRecovery recovery = recovery(
                store, blocking, tokens, 5, control, workers, leases, "gateway-b");
        try {
            recovery.recoverAtStartup();
            assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
            databaseClock.advance(Duration.ofMillis(250));
            Thread.sleep(120);
            databaseClock.advance(Duration.ofMillis(100));

            assertThat(store.claimExpiredExecutionLeases(
                    ExecutionBackend.PEKKO, "gateway-c", Duration.ofMillis(300), 10)).isEmpty();
            release.countDown();
            assertThat(await(() -> store.find(stale.queryId(), 0).status() == QueryStatus.FAILED)).isTrue();
        } finally {
            release.countDown();
            recovery.close();
            shutdown(control, workers, leases);
        }
    }

    @Test
    void usesAnApplicationReadyEntrypointWithoutSpringScheduledAnnotations() {
        assertThat(PekkoStatusRecovery.class.getDeclaredMethods())
                .noneMatch(method -> method.isAnnotationPresent(Scheduled.class));
        assertThat(PekkoStatusRecovery.class.getDeclaredMethods())
                .extracting(Method::getName)
                .contains("recoverAtStartup", "close");
    }

    private static PekkoStatusRecovery recovery(
            QueryJobStore store,
            QueryExecutionEventService events,
            JobTokenService tokens,
            int batchSize,
            int executorCapacity,
            ScheduledExecutorService control,
            ExecutorService workers,
            ScheduledExecutorService leases,
            String processOwner) {
        return new PekkoStatusRecovery(
                store, events, tokens, batchSize, executorCapacity, 25,
                Duration.ofMillis(300), Duration.ofMillis(50), Duration.ofMillis(10),
                control, workers, leases, processOwner, false);
    }

    private static PekkoStatusRecovery recovery(
            QueryJobStore store,
            QueryExecutionEventService events,
            JobTokenService tokens,
            int batchSize,
            ScheduledExecutorService control,
            ExecutorService workers,
            ScheduledExecutorService leases,
            String processOwner) {
        return recovery(store, events, tokens, batchSize, 36, control, workers, leases, processOwner);
    }

    private static ScheduledExecutorService scheduler() {
        ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(1);
        scheduler.setRemoveOnCancelPolicy(true);
        return scheduler;
    }

    private static ThreadPoolExecutor productionRecoveryExecutor() {
        return new ThreadPoolExecutor(
                4, 4, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(32),
                new ThreadPoolExecutor.AbortPolicy());
    }

    private static void shutdown(ExecutorService... executors) throws InterruptedException {
        for (ExecutorService executor : executors) {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static boolean await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return true;
            }
            Thread.sleep(10);
        }
        return condition.getAsBoolean();
    }

    private static JobTokenService tokens() {
        return new JobTokenService("recovery-job-token-secret", TOKEN_CLOCK, Duration.ofHours(1));
    }

    private static QueryExecutionEventService events(
            InMemoryQueryJobTransitionStore store, JobTokenService tokens) {
        return QueryExecutionEventService.withoutAudit(
                store,
                new QueryJobTransitionService(store, new QueryJobStateMachine(), TOKEN_CLOCK),
                tokens,
                null,
                TransactionOperations.withoutTransaction());
    }

    private static QueryJob job(QueryStatus status, ExecutionBackend backend, Instant updatedAt) {
        return new QueryJob(
                UUID.randomUUID(), 0, status, "PREVIEW", "requester-a", "tenant-a", "{}",
                "sales", "reporting", "SELECT id FROM orders", null,
                updatedAt, updatedAt, "CSV", null, backend);
    }

    private static final class MutableClock extends Clock {
        private volatile Instant instant;

        private MutableClock(Instant instant) {
            this.instant = instant;
        }

        private void advance(Duration duration) {
            instant = instant.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return instant;
        }
    }

    private static final class RejectAfterFirstExecutor extends ThreadPoolExecutor {
        private final AtomicInteger submissions = new AtomicInteger();

        private RejectAfterFirstExecutor() {
            super(4, 4, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(32), new AbortPolicy());
        }

        @Override
        public void execute(Runnable command) {
            if (submissions.incrementAndGet() > 1) {
                shutdown();
                throw new RejectedExecutionException("deterministic shutdown race");
            }
            super.execute(command);
        }
    }

    private static final class RejectSecondSubmissionOnceExecutor extends ThreadPoolExecutor {
        private final AtomicInteger submissions = new AtomicInteger();

        private RejectSecondSubmissionOnceExecutor() {
            super(4, 4, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(32), new AbortPolicy());
        }

        @Override
        public void execute(Runnable command) {
            if (submissions.incrementAndGet() == 2) {
                throw new RejectedExecutionException("deterministic transient saturation");
            }
            super.execute(command);
        }
    }

    private static final class RejectThirdSubmissionOnceExecutor extends ThreadPoolExecutor {
        private final AtomicInteger submissions = new AtomicInteger();
        private final CountDownLatch rejectionObserved = new CountDownLatch(1);

        private RejectThirdSubmissionOnceExecutor() {
            super(4, 4, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(32), new AbortPolicy());
        }

        @Override
        public void execute(Runnable command) {
            if (submissions.incrementAndGet() == 3) {
                rejectionObserved.countDown();
                throw new RejectedExecutionException("deterministic delayed-delivery saturation");
            }
            super.execute(command);
        }

        private boolean awaitRejection() throws InterruptedException {
            return rejectionObserved.await(3, TimeUnit.SECONDS);
        }
    }
}
