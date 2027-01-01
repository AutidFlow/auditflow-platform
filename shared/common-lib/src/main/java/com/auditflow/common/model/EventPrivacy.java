package com.auditflow.common.model;

import com.auditflow.common.sql.SqlRedactor;

import java.util.Objects;

/** Apply the same minimization to historical records, retries and new traffic. */
public final class EventPrivacy {

    private EventPrivacy() {
    }

    public static AuditEvent minimize(AuditEvent event) {
        String query = SqlRedactor.ANY.redact(event.getQuery());
        if (event.getRawLog() == null && Objects.equals(query, event.getQuery())) {
            return event;
        }
        return event.toBuilder().rawLog(null).query(query).build();
    }
}
