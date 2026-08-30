package com.company.paimon.gateway.pekko;

import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.execution.OwnedQueryExecutionEventResult;
import com.company.paimon.gateway.execution.QueryExecutionEventService;
import com.company.paimon.gateway.job.JobTokenService;
import com.company.paimon.gateway.job.QueryCallback;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryJobStore;
import com.company.paimon.gateway.job.QueryJobTransitionResult;
import com.company.paimon.gateway.job.QueryStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** Periodically converts only expired, persistently owned PEKKO work into deterministic failures. */
public final class PekkoStatusRecovery implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(PekkoStatusRecovery.class);

    private final QueryJobStore store;
    private final QueryExecutionEventService events;
    private final JobTokenService jobTokens;
    private final int batchSize;
    private final long intervalMillis;
    private final Duration leaseDuration;
    private final long renewIntervalMillis;
    private final long retryDelayMillis;
    private final ScheduledExecutorService triggerScheduler;
    private final ExecutorService recoveryExecutor;
    private final ScheduledExecutorService leaseScheduler;
    private final String recoveryOwner;
    private final Semaphore capacity;
    private final ConcurrentHashMap<QueryIdentity, RecoveryOperation> active = new ConcurrentHashMap<>();
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicBoolean scanQueuedOrRunning = new AtomicBoolean();
    private final CompletableFuture<Void> startupCompletion = new CompletableFuture<>();
    private final AtomicReference<ScheduledFuture<?>> scanTask = new AtomicReference<>();

    public PekkoStatusRecovery(
            QueryJobStore store,
            QueryExecutionEventService events,
            JobTokenService jobTokens,
            int batchSize,
            int executorCapacity,
            long intervalMs,
            Duration leaseDuration,
            Duration renewInterval,
            Duration retryDelay,
            ScheduledExecutorService triggerScheduler,
            ExecutorService recoveryExecutor,
            ScheduledExecutorService leaseScheduler,
            String processOwner) {
        this(store, events, jobTokens, batchSize, executorCapacity, intervalMs, leaseDuration, renewInterval,
                retryDelay, triggerScheduler, recoveryExecutor, leaseScheduler, processOwner, true);
    }

    PekkoStatusRecovery(
            QueryJobStore store,
            QueryExecutionEventService events,
            JobTokenService jobTokens,
            int batchSize,
            int executorCapacity,
            long intervalMs,
            Duration leaseDuration,
            Duration renewInterval,
            Duration retryDelay,
            ScheduledExecutorService triggerScheduler,
            ExecutorService recoveryExecutor,
            ScheduledExecutorService leaseScheduler,
            String processOwner,
            boolean enforceProductionMinimums) {
        this.store = Objects.requireNonNull(store, "store");
        this.events = Objects.requireNonNull(events, "events");
        this.jobTokens = Objects.requireNonNull(jobTokens, "jobTokens");
        if (batchSize < 1 || batchSize > 500) {
            throw new IllegalArgumentException("batchSize must be between 1 and 500");
        }
        if (executorCapacity < 1) {
            throw new IllegalArgumentException("executorCapacity must be positive");
        }
        if (intervalMs <= 0) {
            throw new IllegalArgumentException("recovery interval must be positive");
        }
        if (enforceProductionMinimums && intervalMs < 100) {
            throw new IllegalArgumentException("recovery interval must be at least 100 milliseconds");
        }
        this.batchSize = batchSize;
        this.intervalMillis = intervalMs;
        this.leaseDuration = requirePositive(leaseDuration, "leaseDuration");
        positiveMillis(this.leaseDuration, "leaseDuration");
        if (enforceProductionMinimums && this.leaseDuration.compareTo(Duration.ofSeconds(5)) < 0) {
            throw new IllegalArgumentException("leaseDuration must be at least 5 seconds");
        }
        Duration requiredRenewInterval = requirePositive(renewInterval, "renewInterval");
        if (requiredRenewInterval.compareTo(this.leaseDuration.dividedBy(3)) >= 0) {
            throw new IllegalArgumentException("renewInterval must be less than one third of leaseDuration");
        }
        this.renewIntervalMillis = positiveMillis(requiredRenewInterval, "renewInterval");
        this.retryDelayMillis = positiveMillis(requirePositive(retryDelay, "retryDelay"), "retryDelay");
        this.triggerScheduler = Objects.requireNonNull(triggerScheduler, "triggerScheduler");
        this.recoveryExecutor = Objects.requireNonNull(recoveryExecutor, "recoveryExecutor");
        this.leaseScheduler = Objects.requireNonNull(leaseScheduler, "leaseScheduler");
        this.capacity = new Semaphore(executorCapacity);
        String owner = requireOwner(processOwner);
        this.recoveryOwner = requireOwner(owner + ":recovery");
    }

    @EventListener(ApplicationReadyEvent.class)
    public void recoverAtStartup() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        try {
            scanTask.set(triggerScheduler.scheduleWithFixedDelay(
                    this::triggerScan, 0, intervalMillis, TimeUnit.MILLISECONDS));
        } catch (RejectedExecutionException shutdown) {
            startupCompletion.complete(null);
        }
    }

    CompletableFuture<Void> startupCompletion() {
        return startupCompletion;
    }

    int activeOperationCount() {
        return active.size();
    }

    private void triggerScan() {
        if (closed.get() || !scanQueuedOrRunning.compareAndSet(false, true)) {
            return;
        }
        if (!capacity.tryAcquire()) {
            scanQueuedOrRunning.set(false);
            return;
        }
        if (!submitRecovery(() -> {
            try {
                scanSafely();
            } finally {
                scanQueuedOrRunning.set(false);
                capacity.release();
            }
        })) {
            scanQueuedOrRunning.set(false);
            capacity.release();
        }
    }

    private boolean submitRecovery(Runnable work) {
        if (closed.get()) {
            return false;
        }
        try {
            recoveryExecutor.execute(work);
            return true;
        } catch (RejectedExecutionException shutdown) {
            startupCompletion.complete(null);
            return false;
        }
    }

    private void scanSafely() {
        if (closed.get()) {
            return;
        }
        try {
            drainExpiredLeases();
        } catch (RuntimeException failure) {
            LOG.warn("Pekko execution-lease recovery scan failed ({})",
                    failure.getClass().getSimpleName());
        } finally {
            startupCompletion.complete(null);
        }
    }

    private void drainExpiredLeases() {
        while (!closed.get()) {
            int reserved = Math.min(batchSize, capacity.availablePermits());
            if (reserved == 0 || !capacity.tryAcquire(reserved)) {
                return;
            }
            List<QueryJob> batch;
            try {
                batch = store.claimExpiredExecutionLeases(
                        ExecutionBackend.PEKKO, recoveryOwner, leaseDuration, reserved);
            } catch (RuntimeException failure) {
                capacity.release(reserved);
                throw failure;
            }
            if (batch.size() < reserved) {
                capacity.release(reserved - batch.size());
            }
            for (QueryJob job : batch) {
                QueryIdentity identity = QueryIdentity.from(job);
                RecoveryOperation operation = new RecoveryOperation(identity, job);
                if (active.putIfAbsent(identity, operation) == null) {
                    operation.start();
                } else {
                    operation.releaseCapacity();
                }
            }
            if (batch.size() < reserved) {
                return;
            }
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        cancel(scanTask.getAndSet(null));
        for (RecoveryOperation operation : active.values().toArray(RecoveryOperation[]::new)) {
            operation.shutdown();
        }
        startupCompletion.complete(null);
    }

    private final class RecoveryOperation {
        private final QueryIdentity identity;
        private final QueryJob job;
        private final AtomicBoolean done = new AtomicBoolean();
        private final AtomicBoolean capacityHeld = new AtomicBoolean(true);
        private final AtomicBoolean eventInFlight = new AtomicBoolean();
        private final AtomicReference<ScheduledFuture<?>> deliveryTask = new AtomicReference<>();
        private final AtomicReference<ScheduledFuture<?>> renewalTask = new AtomicReference<>();
        private int rejectedSubmissions;
        private int failedAttempts;

        private RecoveryOperation(QueryIdentity identity, QueryJob job) {
            this.identity = identity;
            this.job = job;
        }

        private void start() {
            if (done.get() || closed.get()) {
                shutdown();
                return;
            }
            cancel(deliveryTask.getAndSet(null));
            if (!submitRecovery(this::deliver)) {
                if (closed.get() || recoveryExecutor.isShutdown()) {
                    shutdown();
                } else {
                    rejectedSubmissions++;
                    scheduleStart(backoffMillis(rejectedSubmissions));
                }
                return;
            }
            rejectedSubmissions = 0;
            try {
                ScheduledFuture<?> renewal = leaseScheduler.scheduleWithFixedDelay(
                        this::renew, renewIntervalMillis, renewIntervalMillis, TimeUnit.MILLISECONDS);
                renewalTask.set(renewal);
                if (done.get()) {
                    cancel(renewalTask.getAndSet(null));
                }
            } catch (RejectedExecutionException shutdown) {
                shutdown();
            }
        }

        private void scheduleStart(long delayMillis) {
            if (done.get() || closed.get()) {
                shutdown();
                return;
            }
            try {
                ScheduledFuture<?> retry = triggerScheduler.schedule(this::start, delayMillis, TimeUnit.MILLISECONDS);
                deliveryTask.set(retry);
                if (done.get()) {
                    cancel(deliveryTask.getAndSet(null));
                }
            } catch (RejectedExecutionException shutdown) {
                shutdown();
            }
        }

        private void deliver() {
            if (done.get() || closed.get()) {
                return;
            }
            eventInFlight.set(true);
            try {
                OwnedQueryExecutionEventResult owned = Objects.requireNonNull(events.applyOwned(new QueryCallback(
                                job.queryId(), job.attempt(), eventId(job), QueryStatus.FAILED, jobTokens.issue(job)),
                        recoveryOwner), "owned event result");
                if (owned.outcome() == OwnedQueryExecutionEventResult.Outcome.LOST_OWNERSHIP) {
                    loseOwnership();
                    return;
                }
                QueryJobTransitionResult result = Objects.requireNonNull(
                        owned.transition(), "event transition result");
                if (!result.job().status().isTerminal()) {
                    throw new IllegalStateException("Recovery event did not establish an authoritative terminal state");
                }
                complete();
            } catch (RuntimeException failure) {
                failedAttempts++;
                LOG.warn("Pekko recovery retained query {}/{} for retry {} ({})",
                        job.queryId(), job.attempt(), failedAttempts, failure.getClass().getSimpleName());
                scheduleDelivery(backoffMillis(failedAttempts));
            } finally {
                eventInFlight.set(false);
            }
        }

        private void renew() {
            if (done.get() || closed.get()) {
                return;
            }
            try {
                if (store.renewExecutionLease(job, recoveryOwner, leaseDuration)) {
                    return;
                }
                if (eventInFlight.get()
                        && store.find(job.queryId(), job.attempt()).status().isTerminal()) {
                    return;
                }
            } catch (RuntimeException failure) {
                LOG.warn("Pekko recovery lease renewal failed for query {}/{} ({})",
                        job.queryId(), job.attempt(), failure.getClass().getSimpleName());
            }
            loseOwnership();
        }

        private void scheduleDelivery(long delayMillis) {
            if (done.get() || closed.get()) {
                return;
            }
            try {
                deliveryTask.set(triggerScheduler.schedule(this::submitDelivery, delayMillis, TimeUnit.MILLISECONDS));
            } catch (RejectedExecutionException shutdown) {
                shutdown();
            }
        }

        private void submitDelivery() {
            if (submitRecovery(this::deliver)) {
                rejectedSubmissions = 0;
                return;
            }
            if (closed.get() || recoveryExecutor.isShutdown()) {
                shutdown();
                return;
            }
            rejectedSubmissions++;
            scheduleDelivery(backoffMillis(rejectedSubmissions));
        }

        private void complete() {
            if (!done.compareAndSet(false, true)) {
                return;
            }
            cancel(deliveryTask.getAndSet(null));
            cancel(renewalTask.getAndSet(null));
            active.remove(identity, this);
            releaseCapacity();
        }

        private void loseOwnership() {
            if (!done.compareAndSet(false, true)) {
                return;
            }
            cancel(deliveryTask.getAndSet(null));
            cancel(renewalTask.getAndSet(null));
            active.remove(identity, this);
            releaseCapacity();
        }

        private void shutdown() {
            if (!done.compareAndSet(false, true)) {
                return;
            }
            cancel(deliveryTask.getAndSet(null));
            cancel(renewalTask.getAndSet(null));
            active.remove(identity, this);
            releaseCapacity();
        }

        private void releaseCapacity() {
            if (capacityHeld.compareAndSet(true, false)) {
                capacity.release();
            }
        }
    }

    private long backoffMillis(int failedAttempt) {
        int shift = Math.min(Math.max(0, failedAttempt - 1), 20);
        long multiplier = 1L << shift;
        long delay;
        try {
            delay = Math.multiplyExact(retryDelayMillis, multiplier);
        } catch (ArithmeticException overflow) {
            delay = intervalMillis;
        }
        return Math.min(delay, intervalMillis);
    }

    private static Duration requirePositive(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    private static long positiveMillis(Duration value, String name) {
        try {
            long millis = value.toMillis();
            if (millis <= 0) {
                throw new IllegalArgumentException(name + " must be representable in positive milliseconds");
            }
            return millis;
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException(name + " must be representable in positive milliseconds", overflow);
        }
    }

    private static String requireOwner(String owner) {
        if (owner == null || owner.isBlank() || owner.length() > 128) {
            throw new IllegalArgumentException("process owner must contain between 1 and 128 characters");
        }
        return owner;
    }

    private static void cancel(ScheduledFuture<?> future) {
        if (future != null) {
            future.cancel(false);
        }
    }

    private static UUID eventId(QueryJob job) {
        return UUID.nameUUIDFromBytes(
                (job.queryId() + ":" + job.attempt() + ":PEKKO_RECOVERY_FAILED")
                        .getBytes(StandardCharsets.UTF_8));
    }

    private record QueryIdentity(UUID queryId, int attempt) {
        private static QueryIdentity from(QueryJob job) {
            return new QueryIdentity(job.queryId(), job.attempt());
        }
    }
}
