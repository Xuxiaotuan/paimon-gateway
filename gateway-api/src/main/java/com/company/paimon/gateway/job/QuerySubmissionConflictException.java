package com.company.paimon.gateway.job;

public final class QuerySubmissionConflictException extends RuntimeException {

    public QuerySubmissionConflictException(String message) {
        super(message);
    }
}
