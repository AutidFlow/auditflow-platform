package com.auditflow.ingestion.api;

import com.auditflow.common.web.ApiError;
import com.auditflow.common.web.ApiErrorHandler;
import com.auditflow.ingestion.intake.RefusedException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** The failures only ingestion has: a refused request, as a status, an error code and a count. */
@RestControllerAdvice
class IngestionErrors extends ApiErrorHandler {

    private final IngestionMetrics metrics;

    IngestionErrors(IngestionMetrics metrics) {
        this.metrics = metrics;
    }

    @ExceptionHandler(RefusedException.class)
    ResponseEntity<ApiError> refused(RefusedException refusal) {
        metrics.refused(refusal);
        return switch (refusal.reason()) {
            case MALFORMED -> answer(HttpStatus.BAD_REQUEST, "bad_request", refusal);
            case TOO_LARGE -> answer(HttpStatus.CONTENT_TOO_LARGE, "too_large", refusal);
            case TENANT_MISMATCH -> answer(HttpStatus.FORBIDDEN, "forbidden", refusal);
            case RATE_LIMITED -> answer(HttpStatus.TOO_MANY_REQUESTS, "rate_limited", refusal);
            case NOT_STORED -> answer(HttpStatus.SERVICE_UNAVAILABLE, "unavailable", refusal);
        };
    }

    private static ResponseEntity<ApiError> answer(HttpStatus status, String error, RefusedException refusal) {
        ResponseEntity.BodyBuilder answer = ResponseEntity.status(status);
        if (refusal.retryAfterSeconds() > 0) {
            answer.header(HttpHeaders.RETRY_AFTER, Long.toString(refusal.retryAfterSeconds()));
        }
        return answer.body(ApiError.of(error, refusal.getMessage()));
    }
}
