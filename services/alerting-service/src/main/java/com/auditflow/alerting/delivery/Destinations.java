package com.auditflow.alerting.delivery;

import com.auditflow.common.model.Identifiers;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiPredicate;
import java.util.function.Function;

/**
 * An exact customer entry and current approval are both required at send time.
 * No approval result is cached, even between retries of the same alert.
 *
 * <p>The entries are secrets. A webhook lets anyone post to that Slack
 * channel. So whatever is wrong with one is reported by its position and
 * its customer, never by its text.
 */
final class Destinations<T> {

    private final Map<String, T> own = new HashMap<>();
    private final BiPredicate<String, T> approved;

    /**
     * @param setting    what to call these in an error
     * @param byCustomer {@code customer=destination[,customer=destination...]}, only the first {@code =} splits;
     *                   blank for none
     * @param approved   verifies that this customer still approves this exact destination
     * @param reader     turns the text of one into a T, or says why not without quoting it
     * @throws IllegalArgumentException on an entry that cannot be used: at startup, not when the alert is due
     */
    Destinations(String setting, String byCustomer, Function<String, T> reader, BiPredicate<String, T> approved) {
        int position = 0;
        for (String entry : byCustomer.split(",")) {
            position++;
            if (entry.isBlank()) {
                continue;
            }
            String where = setting + ", entry " + position;
            int separator = entry.indexOf('=');
            String customerId = entry.substring(0, Math.max(separator, 0)).trim();
            if (!Identifiers.isValid(customerId)) {
                throw new IllegalArgumentException(where + ": not customer=destination");
            }
            T destination = read(where + " (" + customerId + ")", entry.substring(separator + 1).trim(), reader);
            if (own.putIfAbsent(customerId, destination) != null) {
                throw new IllegalArgumentException(where + ": customer " + customerId + " is listed twice");
            }
        }
        this.approved = approved;
    }

    Optional<T> of(String customerId) {
        return Optional.ofNullable(own.get(customerId)).filter(destination -> approved.test(customerId, destination));
    }

    private static <T> T read(String where, String destination, Function<String, T> reader) {
        try {
            return reader.apply(destination);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(where + ": " + e.getMessage());
        }
    }
}
