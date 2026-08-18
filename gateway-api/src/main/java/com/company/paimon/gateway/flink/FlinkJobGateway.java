package com.company.paimon.gateway.flink;

import com.company.paimon.gateway.job.QueryJob;

public interface FlinkJobGateway {

    void submit(QueryJob job, String resultPath, String jobToken);

    void cancel(QueryJob job);
}
