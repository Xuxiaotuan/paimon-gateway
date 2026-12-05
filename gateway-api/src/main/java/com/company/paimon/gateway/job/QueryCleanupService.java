package com.company.paimon.gateway.job;

import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.execution.QueryExecutionRouter;
import com.company.paimon.gateway.flink.FlinkJobGateway;
import com.company.paimon.gateway.result.ResultAccessService;
import com.company.paimon.gateway.result.ResultPathFactory;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Map;
import java.util.Objects;

/** Revokes result access, cancels the persisted execution backend, and deletes only the issued task prefix. */
public final class QueryCleanupService {

    private final ResultPathFactory resultPaths;
    private final ResultAccessService access;
    private final QueryExecutionRouter executionRouter;

    public QueryCleanupService(ResultPathFactory resultPaths, ResultAccessService access, FlinkJobGateway flink) {
        this(resultPaths, access, new QueryExecutionRouter(
                ExecutionBackend.FLINK, Map.of(ExecutionBackend.FLINK, Objects.requireNonNull(flink, "flink"))));
    }

    public QueryCleanupService(
            ResultPathFactory resultPaths, ResultAccessService access, QueryExecutionRouter executionRouter) {
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.access = Objects.requireNonNull(access, "access");
        this.executionRouter = Objects.requireNonNull(executionRouter, "executionRouter");
    }

    public void cancel(QueryJob job) {
        Objects.requireNonNull(job, "job");
        try {
            access.revoke(job.queryId(), job.attempt());
        } catch (RuntimeException revokeFailure) {
            throw new CancellationException(CancellationOutcome.FAILED, revokeFailure);
        }

        RuntimeException failure = null;
        try {
            executionRouter.cancel(job);
        } catch (RuntimeException crFailure) {
            failure = crFailure;
        }

        try {
            deleteResultPrefix(job);
        } catch (RuntimeException cleanupFailure) {
            if (failure == null) {
                failure = cleanupFailure;
            } else {
                failure.addSuppressed(cleanupFailure);
            }
        }

        if (failure != null) {
            throw new CancellationException(CancellationOutcome.PARTIAL_FAILURE, failure);
        }
    }

    public void cleanup(QueryJob job) {
        cancel(job);
    }

    private void deleteResultPrefix(QueryJob job) {
        URI prefixUri = URI.create(resultPaths.resultPath(job.tenantId(), job.queryId(), job.attempt()));
        if (!"file".equals(prefixUri.getScheme())) {
            throw new IllegalStateException("No cleanup adapter for result URI scheme: " + prefixUri.getScheme());
        }
        Path root = Path.of(resultPaths.baseUri()).toAbsolutePath().normalize();
        Path prefix = Path.of(prefixUri).toAbsolutePath().normalize();
        if (!prefix.startsWith(root) || prefix.equals(root)) {
            throw new IllegalArgumentException("result prefix escapes result root");
        }
        if (!Files.exists(prefix)) {
            return;
        }
        try (var paths = Files.walk(prefix)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.delete(path);
                } catch (IOException exception) {
                    throw new IllegalStateException("Unable to delete task result prefix", exception);
                }
            });
        } catch (IOException exception) {
            throw new IllegalStateException("Unable to list task result prefix", exception);
        }
    }

    public enum CancellationOutcome {
        FAILED,
        PARTIAL_FAILURE
    }

    public static final class CancellationException extends IllegalStateException {

        private final CancellationOutcome outcome;

        private CancellationException(CancellationOutcome outcome, RuntimeException cause) {
            super(cause.getMessage(), cause);
            this.outcome = Objects.requireNonNull(outcome, "outcome");
        }

        public CancellationOutcome outcome() {
            return outcome;
        }
    }
}
