package com.auditflow.gateway.controllers;

import com.auditflow.common.web.ApiError;
import com.auditflow.common.web.ApiErrorHandler;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.transaction.TransactionException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** The gateway's own failures, on top of the ones every service has. */
@RestControllerAdvice
public class GatewayErrors extends ApiErrorHandler {

    /**
     * Thrown once part of the answer has left. There is no status left to
     * change, and an error message would only end up at the bottom of the
     * file. The container cuts the connection instead, so the client sees a
     * download that failed rather than one that is short.
     */
    static final class CutShort extends RuntimeException {
        CutShort(Throwable cause) {
            super("response cut short", cause);
        }
    }

    @ExceptionHandler(CutShort.class)
    public void cutShort(CutShort e) {
        throw e;
    }

    /** From {@code @PreAuthorize}; the filter chain answers its own refusals. */
    @ExceptionHandler(AccessDeniedException.class)
    public ResponseEntity<ApiError> forbidden(AccessDeniedException e) {
        return ResponseEntity.status(HttpStatus.FORBIDDEN).body(ApiError.of("forbidden", "you are not allowed to do that"));
    }

    /** A statement ran into its time limit, which is there so that one customer cannot slow down the rest. */
    @ExceptionHandler(QueryTimeoutException.class)
    public ResponseEntity<ApiError> tooSlow(QueryTimeoutException e) {
        log.warn("statement timed out");
        return unavailable("timeout", "that took too long; try a shorter time range or a narrower filter", 5);
    }

    /** A mandatory support receipt is part of authorization. The console must discard the open view. */
    static final class SupportUnavailable extends RuntimeException {
        SupportUnavailable(DataAccessException failure) {
            super("Support access could not be recorded", failure);
        }
    }

    @ExceptionHandler(SupportUnavailable.class)
    public ResponseEntity<ApiError> supportUnavailable(SupportUnavailable failure) {
        log.error("Support access could not be recorded");
        return unavailable("authority_unavailable", "current access could not be verified", 5);
    }

    @ExceptionHandler({DataAccessResourceFailureException.class, TransactionException.class})
    public ResponseEntity<ApiError> noDatabase(RuntimeException e) {
        log.error("database unavailable: {}", e.getClass().getSimpleName());
        return unavailable("unavailable", "the database cannot be reached right now; try again in a moment", 5);
    }

    /** Text Postgres cannot hold, such as a NUL character, or a value longer than its column. */
    @ExceptionHandler(DataIntegrityViolationException.class)
    public ResponseEntity<ApiError> unusableValue(DataIntegrityViolationException e) {
        log.warn("value refused by the database");
        return ResponseEntity.badRequest().body(ApiError.of("bad_request", "a value in the request cannot be used"));
    }

    /** A driver message can include the affected row or a parameter. Keep those out of service logs. */
    @ExceptionHandler(DataAccessException.class)
    public ResponseEntity<ApiError> databaseError(DataAccessException e) {
        log.error("database operation failed: {}", e.getClass().getSimpleName());
        return ResponseEntity.internalServerError().body(ApiError.of("internal", "something went wrong on our side"));
    }
}
