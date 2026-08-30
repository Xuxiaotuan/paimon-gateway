package com.company.paimon.gateway.execution;

import com.company.paimon.gateway.job.QueryJob;

public interface QueryExecutionBackend {

    ExecutionBackend type();

    void submit(QueryJob job, String resultPath, String jobToken);

    void cancel(QueryJob job);
}
