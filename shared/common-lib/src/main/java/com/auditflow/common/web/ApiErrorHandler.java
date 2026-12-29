package com.auditflow.common.web;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.ErrorResponse;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.context.request.async.AsyncRequestNotUsableException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.resource.NoResourceFoundException;

import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Turns every failure that reaches Spring MVC into an {@link ApiError}.
 * Each web service extends it with a {@code @RestControllerAdvice} of its
 * own that adds the failures only it can have.
 *
 * <p>What it will not do is tell a caller about our insides. An exception
 * nobody planned for is logged here and answered with "something went
 * wrong"; its message stays in the log.
 *
 * <p>Failures answered before any controller runs - no token, too many
 * requests - are written by the filters concerned, in the same shape.
 */
public abstract class ApiErrorHandler {

    protected final Logger log = LoggerFactory.getLogger(getClass());

    /** Controllers throw these with a status and a reason; the reason becomes the message. */
    @ExceptionHandler(ResponseStatusException.class)
    public ResponseEntity<ApiError> statusException(ResponseStatusException e) {
        HttpStatusCode status = e.getStatusCode();
        ResponseEntity.BodyBuilder response = ResponseEntity.status(status);
        if (status.value() == 429) {
            response.header(HttpHeaders.RETRY_AFTER, "2");
        }
        return response.body(ApiError.of(code(status), e.getReason() == null ? phrase(status) : e.getReason()));
    }

    /** {@code @Valid} on a request body: which fields, and what is wrong with each. */
    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiError> validation(MethodArgumentNotValidException e) {
        Map<String, String> fields = new LinkedHashMap<>();
        for (FieldError error : e.getBindingResult().getFieldErrors()) {
            fields.putIfAbsent(error.getField(), error.getDefaultMessage());
        }
        return ResponseEntity.badRequest().body(new ApiError("validation", "some fields are invalid", fields));
    }

    /** Unparsable JSON, or a value of the wrong kind. What was sent is not repeated back. */
    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ApiError> unreadable(HttpMessageNotReadableException e) {
        return ResponseEntity.badRequest().body(ApiError.of("bad_request", "the request body could not be read"));
    }

    /** A query parameter that is not what it should be: a date that is not a date. */
    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    public ResponseEntity<ApiError> mismatch(MethodArgumentTypeMismatchException e) {
        return ResponseEntity.badRequest().body(ApiError.of("bad_request",
                "'" + e.getName() + "' is not a valid " + describe(e.getRequiredType())));
    }

    /** A static file that does not exist, or a path nothing handles. */
    @ExceptionHandler(NoResourceFoundException.class)
    public ResponseEntity<ApiError> notFound(NoResourceFoundException e) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(ApiError.of("not_found", "no such path"));
    }

    /**
     * Everything else. Two families are not our fault: Spring's own
     * request-level failures (a wrong method, a missing parameter, a
     * Content-Type we do not take) carry their status as an
     * {@link ErrorResponse} and keep it; and a client that went away
     * mid-response cannot be answered, so that is rethrown for the
     * container to log quietly rather than counted as a 500.
     */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiError> anythingElse(Exception e) throws Exception {
        if (e instanceof AsyncRequestNotUsableException || e.getClass().getSimpleName().equals("ClientAbortException")) {
            log.debug("client went away: {}", e.toString());
            throw e;
        }
        if (e instanceof ErrorResponse spring) {
            HttpStatusCode status = spring.getStatusCode();
            String detail = spring.getBody().getDetail();
            return ResponseEntity.status(status).headers(spring.getHeaders())
                    .body(ApiError.of(code(status), detail == null ? phrase(status) : detail));
        }
        log.error("unhandled error", e);
        return ResponseEntity.internalServerError()
                .body(ApiError.of("internal", "something went wrong on our side"));
    }

    /** Not our fault for long: says when to come back. */
    protected static ResponseEntity<ApiError> unavailable(String error, String message, int retryAfterSeconds) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header(HttpHeaders.RETRY_AFTER, Integer.toString(retryAfterSeconds))
                .body(ApiError.of(error, message));
    }

    private static String code(HttpStatusCode status) {
        return switch (status.value()) {
            case 401 -> "unauthenticated";
            case 413 -> "too_large";
            case 429 -> "rate_limited";
            default -> phrase(status).toLowerCase(Locale.ROOT).replace(' ', '_');
        };
    }

    private static String phrase(HttpStatusCode status) {
        HttpStatus known = HttpStatus.resolve(status.value());
        return known == null ? "error " + status.value() : known.getReasonPhrase();
    }

    private static String describe(Class<?> type) {
        if (type == null) {
            return "value";
        }
        if (type == Instant.class) {
            return "timestamp (use ISO-8601, e.g. 2026-09-01T00:00:00Z)";
        }
        if (type.isEnum()) {
            return "value (one of " + Arrays.toString(type.getEnumConstants()) + ")";
        }
        if (type == Integer.class || type == int.class || type == Long.class || type == long.class) {
            return "whole number";
        }
        return type == Boolean.class || type == boolean.class ? "boolean (true or false)" : "value";
    }
}
