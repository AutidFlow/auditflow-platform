package com.auditflow.alerting.delivery;

import com.auditflow.alerting.recording.Alert;

import java.net.URI;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * What people are told: that something happened, and where to look. Not who
 * did it or to what. A user id, an address, a resource and a query are
 * personal data, and a chat channel or a mailbox is no place for them. They
 * are one click away, behind sign-in.
 *
 * <p>The name of the rule and the action were chosen by a customer and by
 * whoever caused the event. Here they are made to stay on their line, so
 * that neither can add a line that looks like one of ours. What else is
 * dangerous depends on the channel, and is its {@link Notifier}'s to undo.
 */
record AlertMessage(String subject, List<String> details, String link) {

    private static final DateTimeFormatter WHEN =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss 'UTC'").withZone(ZoneOffset.UTC);

    /** Line breaks of every kind, and the invisible characters that reorder or hide what follows them. */
    private static final Pattern NOT_ON_A_LINE = Pattern.compile("[\\p{Cc}\\p{Cf}\\p{Z}]+");

    static AlertMessage about(Alert alert, URI consoleOrigin) {
        List<String> details = new ArrayList<>();
        details.add("Customer: " + alert.customerId());
        if (alert.eventType() != null) {
            details.add("Event: " + alert.eventType() + (alert.action() == null ? "" : " " + alert.action()));
        }
        details.add("When: " + WHEN.format(alert.occurredAt()));
        if (alert.suppressed() > 0) {
            details.add("Suppressed since the previous notification: " + alert.suppressed());
        }
        return new AlertMessage(
                oneLine("[AuditFlow] " + alert.ruleName() + (alert.risk() == null ? "" : " (" + alert.risk() + " risk)")),
                details.stream().map(AlertMessage::oneLine).toList(),
                consoleOrigin.resolve("/alerts/" + alert.alertId()).toASCIIString());
    }

    private static String oneLine(String text) {
        return NOT_ON_A_LINE.matcher(text).replaceAll(" ").strip();
    }
}
