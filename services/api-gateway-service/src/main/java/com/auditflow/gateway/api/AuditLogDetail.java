package com.auditflow.gateway.api;

import java.util.List;

/** One event in full, and the alerts it raised, newest first. */
public record AuditLogDetail(AuditLogRow event, EventContext context, List<AlertRow> alerts) {
}
