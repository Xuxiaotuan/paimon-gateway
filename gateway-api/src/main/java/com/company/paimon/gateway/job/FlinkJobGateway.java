package com.company.paimon.gateway.job;

public interface FlinkJobGateway {

    void submit(QueryJob job, String resultPath, String jobToken);
}
