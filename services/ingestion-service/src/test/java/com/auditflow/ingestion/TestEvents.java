package com.auditflow.ingestion;

import com.auditflow.common.json.AuditJson;
import com.auditflow.ingestion.intake.IngestEventRequest;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Events as a source would send them: valid, except for the fields a test names. */
public final class TestEvents {

    private TestEvents() {
    }

    /** @param fields name, value, name, value; a null value leaves the field out */
    public static Map<String, Object> event(String eventId, String customerId, Object... fields) {
        Map<String, Object> event = new HashMap<>();
        event.put("eventId", eventId);
        event.put("customerId", customerId);
        event.put("type", "DATABASE_QUERY");
        event.put("resource", "customers");
        event.put("action", "SELECT");
        for (int i = 0; i < fields.length; i += 2) {
            event.put((String) fields[i], fields[i + 1]);
        }
        event.values().removeIf(Objects::isNull);
        return event;
    }

    public static IngestEventRequest request(String eventId, String customerId, Object... fields) {
        return AuditJson.mapper().convertValue(event(eventId, customerId, fields), IngestEventRequest.class);
    }

    public static String json(Object value) {
        return AuditJson.mapper().writeValueAsString(value);
    }
}
