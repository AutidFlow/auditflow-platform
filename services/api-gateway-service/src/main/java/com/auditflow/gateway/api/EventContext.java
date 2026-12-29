package com.auditflow.gateway.api;

import java.time.Instant;
import java.util.Map;

/**
 * What is known about an event beyond its row in a list. Any of it may be
 * null: sources differ in what they send, and events from before a field
 * was kept do not have it.
 *
 * @param query          the statement that ran, with every literal in it replaced
 * @param tags           what the source attached, and {@code risk.reason}: why the
 *                       event has the risk level it has
 * @param recordedAt     when AuditFlow stored it, as opposed to when it happened
 * @param evidenceKey    the object in the evidence bucket that holds the original
 * @param evidenceSha256 of the event's own line in that object
 * @param sourceId       source recorded at intake, null on legacy events
 */
public record EventContext(String ipAddress, String userAgent, String location, String query,
                           Map<String, String> tags, Instant recordedAt,
                           String evidenceKey, String evidenceSha256, String sourceId) {
}
