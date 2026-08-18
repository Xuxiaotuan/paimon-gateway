package com.company.paimon.gateway.job;

import com.company.paimon.gateway.result.ResultAccessService;
import com.company.paimon.gateway.result.ResultPathFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Objects;
import java.util.function.Consumer;

/** Cancels a task and removes only its server-owned result prefix. */
public final class QueryCleanupService {

    private final Path resultRoot;
    private final ResultAccessService access;
    private final Consumer<QueryJob> crDeleter;

    public QueryCleanupService(Path resultRoot, ResultAccessService access, Consumer<QueryJob> crDeleter) {
        this.resultRoot = Objects.requireNonNull(resultRoot, "resultRoot").toAbsolutePath().normalize();
        this.access = Objects.requireNonNull(access, "access");
        this.crDeleter = Objects.requireNonNull(crDeleter, "crDeleter");
    }

    public void cancel(QueryJob job) {
        Objects.requireNonNull(job, "job");
        crDeleter.accept(job);
        access.revoke(job.queryId(), job.attempt());
        deleteResultPrefix(job);
    }

    public void cleanup(QueryJob job) {
        cancel(job);
    }

    private void deleteResultPrefix(QueryJob job) {
        Path prefix = resultRoot.resolve(new ResultPathFactory().resultPath(job.tenantId(), job.queryId(), job.attempt())).normalize();
        if (!prefix.startsWith(resultRoot)) {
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
}
