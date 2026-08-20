package com.company.paimon.gateway.job;

public final class InvalidQueryJobTransitionException extends IllegalStateException {

    private final QueryStatus currentStatus;

    public InvalidQueryJobTransitionException(String message) {
        this(message, null);
    }

    public InvalidQueryJobTransitionException(String message, QueryStatus currentStatus) {
        super(message);
        this.currentStatus = currentStatus;
    }

    public QueryStatus currentStatus() {
        return currentStatus;
    }

    public boolean isPermanentTerminalRegression() {
        return currentStatus != null && switch (currentStatus) {
            case REJECTED, FINISHED, FAILED, CANCELLED, TIMEOUT, CLEANED -> true;
            default -> false;
        };
    }
}
