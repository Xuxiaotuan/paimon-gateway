package com.company.paimon.gateway.execution;

import com.company.paimon.gateway.job.QueryJob;

import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;

public final class QueryExecutionRouter {

    private final ExecutionBackend previewBackend;
    private final Map<ExecutionBackend, QueryExecutionBackend> backends;

    public QueryExecutionRouter(
            ExecutionBackend previewBackend, Map<ExecutionBackend, QueryExecutionBackend> backends) {
        this.previewBackend = Objects.requireNonNull(previewBackend, "previewBackend");
        Objects.requireNonNull(backends, "backends");
        EnumMap<ExecutionBackend, QueryExecutionBackend> configured = new EnumMap<>(ExecutionBackend.class);
        backends.forEach((backend, implementation) -> {
            ExecutionBackend requiredBackend = Objects.requireNonNull(backend, "backend");
            QueryExecutionBackend requiredImplementation = Objects.requireNonNull(implementation, "implementation");
            if (requiredImplementation.type() != requiredBackend) {
                throw new IllegalArgumentException("Execution backend registration does not match " + requiredBackend);
            }
            configured.put(requiredBackend, requiredImplementation);
        });
        this.backends = Map.copyOf(configured);
        backend(ExecutionBackend.FLINK);
        backend(previewBackend);
    }

    public ExecutionBackend backendForIntent(String intent) {
        return "PREVIEW".equals(Objects.requireNonNull(intent, "intent")) ? previewBackend : ExecutionBackend.FLINK;
    }

    public void submit(QueryJob job, String resultPath, String jobToken) {
        Objects.requireNonNull(job, "job");
        backend(job.executionBackend()).submit(job, resultPath, jobToken);
    }

    public void cancel(QueryJob job) {
        Objects.requireNonNull(job, "job");
        backend(job.executionBackend()).cancel(job);
    }

    private QueryExecutionBackend backend(ExecutionBackend type) {
        QueryExecutionBackend backend = backends.get(type);
        if (backend == null) {
            throw new IllegalArgumentException("No QueryExecutionBackend is registered for " + type);
        }
        return backend;
    }
}
