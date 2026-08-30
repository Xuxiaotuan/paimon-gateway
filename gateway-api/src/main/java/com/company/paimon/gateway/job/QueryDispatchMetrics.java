package com.company.paimon.gateway.job;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

import java.util.Objects;

public final class QueryDispatchMetrics {

    private final Counter queued;
    private final Counter rejected;
    private final Counter dispatched;
    private final Counter skipped;
    private final Counter failed;

    public QueryDispatchMetrics(MeterRegistry registry) {
        MeterRegistry requiredRegistry = Objects.requireNonNull(registry, "registry");
        this.queued = enqueueCounter(requiredRegistry, "queued");
        this.rejected = enqueueCounter(requiredRegistry, "rejected");
        this.dispatched = executionCounter(requiredRegistry, "dispatched");
        this.skipped = executionCounter(requiredRegistry, "skipped");
        this.failed = executionCounter(requiredRegistry, "failed");
    }

    private QueryDispatchMetrics() {
        this.queued = null;
        this.rejected = null;
        this.dispatched = null;
        this.skipped = null;
        this.failed = null;
    }

    public static QueryDispatchMetrics noop() {
        return new QueryDispatchMetrics();
    }

    void queued() {
        increment(queued);
    }

    void rejected() {
        increment(rejected);
    }

    void dispatched() {
        increment(dispatched);
    }

    void skipped() {
        increment(skipped);
    }

    void failed() {
        increment(failed);
    }

    private static Counter enqueueCounter(MeterRegistry registry, String outcome) {
        return Counter.builder("paimon.gateway.query.dispatch.enqueue")
                .description("Initial query dispatch enqueue outcomes")
                .tag("outcome", outcome)
                .register(registry);
    }

    private static Counter executionCounter(MeterRegistry registry, String outcome) {
        return Counter.builder("paimon.gateway.query.dispatch.execution")
                .description("Asynchronous query dispatch execution outcomes")
                .tag("outcome", outcome)
                .register(registry);
    }

    private static void increment(Counter counter) {
        if (counter != null) {
            counter.increment();
        }
    }
}
