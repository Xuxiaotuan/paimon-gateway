package com.company.paimon.gateway.flink;

import com.company.paimon.gateway.job.InvalidQueryJobTransitionException;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryJobTransition;
import com.company.paimon.gateway.job.QueryJobTransitionResult;
import com.company.paimon.gateway.job.QueryJobTransitionService;
import com.company.paimon.gateway.job.QueryStatus;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public final class FlinkStatusReconciler {

    private final QueryJobTransitionService transitions;

    public FlinkStatusReconciler(QueryJobTransitionService transitions) {
        this.transitions = Objects.requireNonNull(transitions, "transitions");
    }

    public Optional<QueryJobTransitionResult> reconcile(QueryJob job, GenericKubernetesResource sessionJob) {
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(sessionJob, "sessionJob");
        if (!belongsTo(job, sessionJob)) {
            return Optional.empty();
        }
        Optional<QueryStatus> terminalStatus = terminalStatus(sessionJob);
        if (terminalStatus.isEmpty()) {
            return Optional.empty();
        }
        QueryJob source = advanceSubmittedJob(job, sessionJob);
        if (source == null) {
            return Optional.empty();
        }
        try {
            UUID eventId = eventId(sessionJob, terminalStatus.get());
            QueryJobTransitionResult result = transitions.transition(new QueryJobTransition(
                    source.queryId(), source.attempt(), eventId, source.status(), terminalStatus.get()));
            return result.applied() ? Optional.of(result) : Optional.empty();
        } catch (InvalidQueryJobTransitionException race) {
            if (race.isPermanentTerminalRegression()) {
                return Optional.empty();
            }
            throw race;
        }
    }

    private QueryJob advanceSubmittedJob(QueryJob job, GenericKubernetesResource resource) {
        if (job.status() != QueryStatus.SUBMITTED) {
            return job;
        }
        try {
            QueryJobTransitionResult running = transitions.transition(new QueryJobTransition(
                    job.queryId(), job.attempt(), eventId(resource, QueryStatus.RUNNING),
                    QueryStatus.SUBMITTED, QueryStatus.RUNNING));
            return running.job();
        } catch (InvalidQueryJobTransitionException race) {
            if (race.currentStatus() == QueryStatus.RUNNING) {
                return job.withStatus(QueryStatus.RUNNING, job.updatedAt());
            }
            if (race.isPermanentTerminalRegression()) {
                return null;
            }
            throw race;
        }
    }

    private boolean belongsTo(QueryJob job, GenericKubernetesResource sessionJob) {
        if (sessionJob.getMetadata() == null || sessionJob.getMetadata().getLabels() == null) {
            return false;
        }
        Map<String, String> labels = sessionJob.getMetadata().getLabels();
        return job.queryId().toString().equals(labels.get("gateway/query-id"))
                && String.valueOf(job.attempt()).equals(labels.get("gateway/attempt"));
    }

    private Optional<QueryStatus> terminalStatus(GenericKubernetesResource sessionJob) {
        Object status = sessionJob.getAdditionalProperties().get("status");
        if (!(status instanceof Map<?, ?> statusFields)) {
            return Optional.empty();
        }
        Object jobStatus = statusFields.get("jobStatus");
        if (!(jobStatus instanceof Map<?, ?> jobStatusFields)) {
            return Optional.empty();
        }
        Object state = jobStatusFields.get("state");
        if (!(state instanceof String flinkState)) {
            return Optional.empty();
        }
        return switch (flinkState) {
            case "FINISHED" -> Optional.of(QueryStatus.FINISHED);
            case "CANCELED" -> Optional.of(QueryStatus.CANCELLED);
            case "FAILED" -> jobStatusFields.get("error") instanceof String error && error.contains("ExceededDeadline")
                    ? Optional.of(QueryStatus.TIMEOUT)
                    : Optional.of(QueryStatus.FAILED);
            default -> Optional.empty();
        };
    }

    private UUID eventId(GenericKubernetesResource sessionJob, QueryStatus status) {
        String uid = sessionJob.getMetadata().getUid();
        if (uid == null || uid.isBlank()) {
            uid = sessionJob.getMetadata().getName();
        }
        return UUID.nameUUIDFromBytes((uid + ":" + status).getBytes(StandardCharsets.UTF_8));
    }
}
