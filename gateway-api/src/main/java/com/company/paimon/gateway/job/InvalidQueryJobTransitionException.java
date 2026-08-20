package com.company.paimon.gateway.job;

public final class InvalidQueryJobTransitionException extends IllegalStateException {

    public InvalidQueryJobTransitionException(String message) {
        super(message);
    }
}
