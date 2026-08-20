package com.company.paimon.gateway.flink;

import com.company.paimon.gateway.job.QueryJob;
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
        QueryJobTransitionResult result = transitions.transitionTerminal(
                job.queryId(), job.attempt(), eventId(sessionJob, terminalStatus.get()), terminalStatus.get());
        return result.applied() ? Optional.of(result) : Optional.empty();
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
