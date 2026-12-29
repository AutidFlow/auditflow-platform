package com.auditflow.common.model;

import java.util.regex.Pattern;

/**
 * What a customer id or an event id may look like. Sources choose both,
 * and both end up in object keys, HTTP headers, file names, log lines and
 * reports. One narrow shape, checked where they come in, means none of
 * those places has to wonder about a slash, a quote or a line break.
 */
public final class Identifiers {

    /** For {@code @Pattern}; the length matches the VARCHAR(64) columns. */
    public static final String REGEX = "[A-Za-z0-9][A-Za-z0-9._:@+-]{0,63}";

    /** For the message that goes with it. */
    public static final String DESCRIPTION =
            "1 to 64 letters, digits or . _ : @ + - and start with a letter or digit";

    private static final Pattern PATTERN = Pattern.compile(REGEX);

    private Identifiers() {
    }

    public static boolean isValid(String id) {
        return id != null && PATTERN.matcher(id).matches();
    }
}
