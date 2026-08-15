package com.company.paimon.gateway.job;

public enum QueryStatus {
    CREATED,
    ANALYZING,
    REJECTED,
    SUBMITTED,
    RUNNING,
    FINISHED,
    FAILED,
    CANCELLED,
    TIMEOUT,
    CLEANED
}
