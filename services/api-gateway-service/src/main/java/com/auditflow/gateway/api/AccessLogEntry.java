package com.auditflow.gateway.api;

import java.time.Instant;
import java.util.Map;

/**
 * Someone looked at this customer's data, or changed what watches it.
 *
 * @param at       when first
 * @param lastAt   when last; the same as {@code at} unless {@code times} is more than one
 * @param operator one of AuditFlow's own people rather than the customer's
 * @param action   {@code VIEWED}, {@code REPORT_DOWNLOADED}, {@code RULE_CREATED},
 *                 {@code RULE_CHANGED} or {@code RULE_DELETED}
 * @param reason   what an operator said they needed it for
 * @param detail   for a rule, {@code {"field": [before, after]}}; for a report, what was in it
 */
public record AccessLogEntry(String entryId, Instant at, Instant lastAt, int times, String actor, boolean operator,
                             String action, String target, String reason, Map<String, Object> detail) {
}
