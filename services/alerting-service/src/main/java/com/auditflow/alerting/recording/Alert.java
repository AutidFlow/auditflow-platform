package com.auditflow.alerting.recording;

import java.time.Instant;
import java.util.List;

/**
 * One alert to send, claimed for the length of a lease.
 *
 * @param channels   the channels its rule named when it fired
 * @param notified   those of them that took the message on an earlier attempt
 * @param attempt    which attempt this claim is for, from 1
 * @param eventType  null, like action and risk, when the event is no longer stored
 * @param occurredAt when the event happened
 * @param suppressed how many alerts of the same rule were held back since the last one anybody was told about
 * @param slow       whether the last attempt for this customer kept its sender waiting
 * @param hanging    whether it did so and no answer came at all
 */
public record Alert(String alertId, String customerId, String ruleName,
                    List<String> channels, List<String> notified, int attempt,
                    String eventType, String action, String risk, Instant occurredAt, long suppressed,
                    boolean slow, boolean hanging) {

    /** The channels still to be told. */
    public List<String> owed() {
        return channels.stream().distinct().filter(channel -> !notified.contains(channel)).toList();
    }
}
