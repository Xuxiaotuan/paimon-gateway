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
    CLEANED;

    public boolean isTerminal() {
        return switch (this) {
            case REJECTED, FINISHED, FAILED, CANCELLED, TIMEOUT, CLEANED -> true;
            default -> false;
        };
    }
}
