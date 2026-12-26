package com.auditflow.ingestion.api;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.json.AuditJson;
import com.auditflow.common.web.ApiError;
import com.auditflow.ingestion.intake.IngestEventRequest;
import com.auditflow.ingestion.intake.EventIntake;
import com.auditflow.ingestion.intake.RefusedException;
import com.auditflow.ingestion.intake.RefusedException.Reason;
import com.auditflow.ingestion.intake.Source;
import com.auditflow.ingestion.intake.Submission;
import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.exc.InputCoercionException;
import tools.jackson.databind.DatabindException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.MappingIterator;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.cfg.CoercionAction;
import tools.jackson.databind.cfg.CoercionInputShape;
import tools.jackson.databind.cfg.EnumFeature;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * Reads the events out of a request body, one at a time. Never as a tree
 * first: 4 MB of {@code {},{},{}} is hundreds of megabytes of nodes before
 * anybody has counted them.
 */
final class EventReader {

    /** More than any valid event takes, even one with every character escaped. */
    static final int MAX_EVENT_BYTES = 128 * 1024;
    static final int MAX_BATCH_BYTES = 4 * 1024 * 1024;
    static final int MAX_BATCH_EVENTS = EventIntake.MAX_BATCH_EVENTS;

    private static final ObjectReader EVENTS = AuditJson.mapper().rebuild()
            // Otherwise "type": 2 is whichever constant happens to be third,
            .enable(EnumFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            // and "occurredAt": "" is a time that was left out, not one that got lost.
            .withCoercionConfigDefaults(defaults ->
                    defaults.setCoercion(CoercionInputShape.EmptyString, CoercionAction.Fail))
            // An event is followed by the next one.
            .disable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build()
            .readerFor(IngestEventRequest.class);

    private EventReader() {
    }

    static List<Submission> one(InputStream body) {
        return read(body, 1, false, "send one event, as a JSON object");
    }

    static List<Submission> batch(InputStream body) {
        return read(body, MAX_BATCH_EVENTS, true, "send a JSON array of 1 to " + MAX_BATCH_EVENTS + " events");
    }

    /** @throws RefusedException saying what is {@code expected}, when the body is anything else */
    private static List<Submission> read(InputStream body, int most, boolean inArray, String expected) {
        List<Submission> events = new ArrayList<>();
        try (JsonParser json = EVENTS.createParser(body)) {
            if (inArray) {
                if (json.nextToken() != JsonToken.START_ARRAY) {
                    throw malformed(expected);
                }
                json.clearCurrentToken();
            }
            MappingIterator<IngestEventRequest> elements = EVENTS.readValues(json);
            while (elements.hasNextValue()) {
                if (events.size() == most) {
                    throw malformed(expected);
                }
                events.add(next(elements));
            }
            if (events.isEmpty() || json.nextToken() != null) {
                throw malformed(expected);
            }
            return events;
        } catch (JacksonException e) {
            throw malformed(expected);
        }
    }

    /**
     * A type error can stop binding before Jackson reaches customerId or sourceId.
     * Recheck the buffered bytes only on that error path. No unbounded JSON tree.
     */
    static void verifyOwnership(InputStream body, Source source, int events) {
        try (JsonParser parser = EVENTS.createParser(body)) {
            boolean array = parser.nextToken() == JsonToken.START_ARRAY;
            for (int i = 0; i < events; i++) {
                if (array) {
                    parser.nextToken();
                }
                if (parser.currentToken() == JsonToken.START_OBJECT) {
                    while (parser.nextToken() == JsonToken.PROPERTY_NAME) {
                        String field = parser.currentName();
                        JsonToken value = parser.nextToken();
                        if (value == JsonToken.VALUE_STRING) {
                            if ("customerId".equals(field)) {
                                source.checkOwnership(parser.getString(), null, events);
                            } else if ("sourceId".equals(field)) {
                                source.checkOwnership(null, parser.getString(), events);
                            }
                        }
                        parser.skipChildren();
                    }
                } else {
                    parser.skipChildren();
                }
            }
        } catch (JacksonException bad) {
            throw malformed("invalid event ownership");
        }
    }

    private static RefusedException malformed(String expected) {
        return new RefusedException(Reason.MALFORMED, 1, 0, expected);
    }

    private static Submission next(MappingIterator<IngestEventRequest> elements) {
        try {
            return elements.nextValue();
        } catch (DatabindException | InputCoercionException e) {
            // JSON, but not an event. The iterator goes on with the next element.
            return new Submission.Unreadable(problem(e.getPath()));
        }
    }

    private static ApiError problem(List<JacksonException.Reference> path) {
        if (path.isEmpty()) {
            return ApiError.of("validation", "an event is a JSON object");
        }
        String field = path.get(0).getPropertyName();
        return Submission.invalid(Map.of(field, switch (field) {
            case "type" -> "must be one of " + Arrays.toString(EventType.values());
            case "occurredAt" -> "must be an ISO-8601 time, for example 2026-09-01T12:00:00Z";
            default -> "must be text";
        }));
    }
}
