package com.auditflow.ingestion.intake;

import com.auditflow.common.web.ApiError;
import com.fasterxml.jackson.annotation.JsonUnwrapped;
import org.jspecify.annotations.Nullable;

import java.util.List;

/**
 * What became of the events of one request, and the body a batch is answered
 * with. Kafka and the ledger have every accepted one.
 */
public record Receipt(int accepted, List<Rejection> rejected) {

    /**
     * An event that was not stored, and will not be if it is sent again as it is.
     *
     * @param index   where it stood in the request, from 0
     * @param eventId the id it was sent with, or null when that is missing or not a valid id
     */
    public record Rejection(int index, @Nullable String eventId, @JsonUnwrapped ApiError problem) {
    }
}
