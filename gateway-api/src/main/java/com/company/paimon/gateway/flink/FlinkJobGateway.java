package com.company.paimon.gateway.flink;

import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.execution.QueryExecutionBackend;
import com.company.paimon.gateway.job.QueryJob;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;

import java.util.Optional;

public interface FlinkJobGateway extends QueryExecutionBackend {

    @Override
    default ExecutionBackend type() {
        return ExecutionBackend.FLINK;
    }

    void submit(QueryJob job, String resultPath, String jobToken);

    void cancel(QueryJob job);

    default Optional<GenericKubernetesResource> resource(QueryJob job) {
        return Optional.empty();
    }
}
