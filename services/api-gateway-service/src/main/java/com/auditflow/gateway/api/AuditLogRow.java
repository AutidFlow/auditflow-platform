package com.auditflow.gateway.api;

import java.time.Instant;

/**
 * One event, as every list shows it.
 *
 * @param controls the controls it is evidence for: {@code SOC2:CC6.1,HIPAA:164.312(d)}
 */
public record AuditLogRow(String eventId, String userId, String sessionId, Instant occurredAt,
                          String eventType, String resource, String action, String riskLevel,
                          boolean anomalous, String controls) {
}
