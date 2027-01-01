package com.auditflow.gateway.controllers;

import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.util.Arrays;
import java.util.Locale;

/** Query parameters that need more checking than their type. Every refusal is a 400 that says what would do. */
final class Params {

    static final int DEFAULT_LIMIT = 100;
    static final int MAX_LIMIT = 1000;

    private Params() {
    }

    static int limit(Integer requested) {
        if (requested == null) {
            return DEFAULT_LIMIT;
        }
        if (requested < 1 || requested > MAX_LIMIT) {
            throw badRequest("limit must be between 1 and " + MAX_LIMIT);
        }
        return requested;
    }

    /** The name of one of these, in any case; null when absent. */
    static String oneOf(String name, String value, Enum<?>... allowed) {
        String wanted = text(name, value, 32);
        if (wanted == null) {
            return null;
        }
        String constant = wanted.toUpperCase(Locale.ROOT);
        if (Arrays.stream(allowed).noneMatch(e -> e.name().equals(constant))) {
            throw badRequest("'" + name + "' must be one of " + Arrays.toString(allowed));
        }
        return constant;
    }

    /** Trimmed; null when absent or blank. */
    static String text(String name, String value, int maxLength) {
        if (value == null || value.isBlank()) {
            return null;
        }
        if (value.length() > maxLength) {
            throw badRequest("'" + name + "' is longer than " + maxLength + " characters");
        }
        return value.trim();
    }

    static ResponseStatusException badRequest(String message) {
        return new ResponseStatusException(HttpStatus.BAD_REQUEST, message);
    }
}
