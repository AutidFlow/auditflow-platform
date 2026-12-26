package com.auditflow.common.rules;

/** A rule condition we will not run. The message says why, to the person who wrote it. */
public final class InvalidConditionException extends Exception {

    InvalidConditionException(String message) {
        super(message);
    }
}
