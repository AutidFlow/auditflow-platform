package com.auditflow.ingestion.intake;

import com.auditflow.common.web.ApiError;

import java.util.Map;

/**
 * What stands where a request should have an event: an event, or something
 * that could not be read as one. The second kind is passed on instead of
 * thrown, so that one bad element of a batch gets an answer of its own and
 * the rest of the batch is still stored.
 */
public sealed interface Submission permits IngestEventRequest, Submission.Unreadable {

    /** @param problem why, in words for whoever sent it */
    record Unreadable(ApiError problem) implements Submission {
    }

    /** The problem of an event whose {@code fields} are wrong: field name to what is wrong with it. */
    static ApiError invalid(Map<String, String> fields) {
        return new ApiError("validation", "some fields are invalid", fields);
    }
}
