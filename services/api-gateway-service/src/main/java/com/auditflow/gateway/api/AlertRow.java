package com.auditflow.gateway.api;

import java.time.Instant;

/**
 * One alert.
 *
 * @param ruleId           null once the rule has been deleted
 * @param ruleName         what the rule was called when it fired
 * @param ruleChannels     where it was to be sent, comma-separated
 * @param notifiedChannels channels with a confirmed success receipt
 * @param delivery         {@code PENDING}, {@code SENT}, {@code PARTIAL}, {@code FAILED}, or
 *                         {@code SUPPRESSED} when the rule had notified moments before
 * @param evidenceKey      object that contained the verified line at match time, null for legacy alerts
 * @param evidenceSha256   SHA-256 of that line, excluding the newline
 * @param event            what raised it, null unless the stored event still matches that reference
 */
public record AlertRow(String alertId, String ruleId, String ruleName, String eventId, Instant triggeredAt,
                       String ruleChannels, String notifiedChannels, String delivery, Instant deliveredAt,
                       String evidenceKey, String evidenceSha256, AuditLogRow event) {

    public boolean isEvidenceVerified() {
        return evidenceKey != null && evidenceSha256 != null;
    }

    /** Event and alert details are read in separate tenant transactions. */
    public boolean references(EventContext context) {
        return isEvidenceVerified() && evidenceKey.equals(context.evidenceKey())
                && evidenceSha256.equals(context.evidenceSha256());
    }
}
