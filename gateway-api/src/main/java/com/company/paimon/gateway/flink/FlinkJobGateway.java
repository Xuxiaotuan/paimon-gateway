package com.company.paimon.gateway.flink;

import com.company.paimon.gateway.job.QueryJob;

public interface FlinkJobGateway extends com.company.paimon.gateway.job.FlinkJobGateway {

    void cancel(QueryJob job);
}
