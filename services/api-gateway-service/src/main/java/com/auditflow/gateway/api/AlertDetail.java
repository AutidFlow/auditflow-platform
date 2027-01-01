package com.auditflow.gateway.api;

import java.util.List;

/**
 * One alert and how its delivery went.
 *
 * @param context             the rest of what is known about {@code alert.event()}; null when that is
 * @param undeliveredChannels configured channels without a success receipt. Actual delivery can be uncertain.
 */
public record AlertDetail(AlertRow alert, EventContext context, List<String> configuredChannels,
                          List<String> notifiedChannels, List<String> undeliveredChannels) {
}
