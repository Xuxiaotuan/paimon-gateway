package com.company.paimon.gateway.flink;

import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryJobStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

public final class FlinkStatusRecovery {

    private static final Logger LOG = LoggerFactory.getLogger(FlinkStatusRecovery.class);

    private final QueryJobStore store;
    private final FlinkJobGateway flink;
    private final FlinkStatusReconciler reconciler;
    private final int batchSize;
    private final Clock clock;
    private final Duration deferDelay;
    private final AtomicBoolean recovering = new AtomicBoolean();

    public FlinkStatusRecovery(
            QueryJobStore store,
            FlinkJobGateway flink,
            FlinkStatusReconciler reconciler,
            int batchSize,
            long intervalMs,
            Clock clock) {
        this.store = Objects.requireNonNull(store, "store");
        this.flink = Objects.requireNonNull(flink, "flink");
        this.reconciler = Objects.requireNonNull(reconciler, "reconciler");
        if (batchSize < 1 || batchSize > 500) {
            throw new IllegalArgumentException("batchSize must be between 1 and 500");
        }
        if (intervalMs < 1_000) {
            throw new IllegalArgumentException("recovery interval must be at least 1000ms");
        }
        this.batchSize = batchSize;
        this.clock = Objects.requireNonNull(clock, "clock");
        this.deferDelay = Duration.ofMillis(intervalMs);
    }

    @EventListener(ApplicationReadyEvent.class)
    public void recoverAtStartup() {
        recover();
    }

    @Scheduled(fixedDelayString = "${flink.recovery-interval-ms:30000}")
    public void recoverScheduled() {
        recover();
    }

    public int recover() {
        if (!recovering.compareAndSet(false, true)) {
            return 0;
        }
        try {
            Instant now = clock.instant();
            int applied = 0;
            for (QueryJob job : store.claimReconciliation(ExecutionBackend.FLINK, now, now.plusSeconds(30), batchSize)) {
                try {
                    if (flink.resource(job).flatMap(resource -> reconciler.reconcile(job, resource)).isPresent()) {
                        applied++;
                    }
                } catch (RuntimeException failure) {
                    LOG.warn("Flink status recovery failed for query {}/{} ({})",
                            job.queryId(), job.attempt(), failure.getClass().getSimpleName());
                } finally {
                    defer(job);
                }
            }
            return applied;
        } finally {
            recovering.set(false);
        }
    }

    private void defer(QueryJob job) {
        try {
            store.deferReconciliation(job, clock.instant().plus(deferDelay));
        } catch (RuntimeException failure) {
            LOG.warn("Flink status recovery defer failed for query {}/{} ({})",
                    job.queryId(), job.attempt(), failure.getClass().getSimpleName());
        }
    }
}
