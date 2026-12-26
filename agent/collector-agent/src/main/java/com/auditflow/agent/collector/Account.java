package com.auditflow.agent.collector;

import java.util.regex.Pattern;

/**
 * Who a row of the log is about, from its {@code user_host}:
 * {@code account[login] @ host [address]}.
 *
 * <p>The login is what the client called itself. The account it was given
 * nearly always has the same name. Where it does not, because it is an
 * anonymous or a proxied one, the login is the one that says who it was.
 *
 * @param user    see {@link #fitting}
 * @param address null when the client did not come over the network
 */
record Account(String user, String address) {

    /** The user of a row that names nobody. */
    static final String UNKNOWN = "unknown";

    /** What ingestion takes. */
    private static final int MAX_LENGTH = 64;
    private static final int HASH_BYTES = 8;

    /** Control characters, invisible ones, half surrogate pairs, and what changes the direction of text. */
    private static final Pattern UNFIT = Pattern.compile("[\\p{C}\\p{Zl}\\p{Zp}]");
    private static final Pattern ALTERED = Pattern.compile("(?s).*~[0-9a-f]{" + 2 * HASH_BYTES + "}");
    private static final Pattern ADDRESS = Pattern.compile("(?=.*[.:])[0-9A-Fa-f.:]{2,39}");

    static Account of(String userHost) {
        if (userHost == null) {
            return new Account(UNKNOWN, null);
        }
        // Read from the end. A login name can hold anything, also something
        // that looks like the rest of this text; what follows it cannot.
        int end = userHost.lastIndexOf("] @ ");
        if (end < 0) {
            return new Account(fitting(userHost), null);
        }
        String address = userHost.substring(userHost.lastIndexOf('[') + 1).replace("]", "");
        return new Account(fitting(login(userHost.substring(0, end))),
                ADDRESS.matcher(address).matches() ? address : null);
    }

    /** @param names {@code account[login}, where either can be empty */
    private static String login(String names) {
        int middle = names.length() / 2;
        // the same name twice, which tells the bracket between them from one in the name
        if (names.length() % 2 == 1 && names.charAt(middle) == '['
                && names.startsWith(names.substring(middle + 1))) {
            return names.substring(middle + 1);
        }
        int bracket = names.indexOf('[');
        String login = names.substring(bracket + 1);
        return login.isEmpty() && bracket > 0 ? names.substring(0, bracket) : login;
    }

    /**
     * The name itself when it is one that ingestion takes. Otherwise it gets
     * cleaned and shortened, and a hash of the original at its end, so that
     * two users never become one. That also goes for a name that only looks
     * as if this had happened to it.
     */
    static String fitting(String name) {
        if (name == null || name.isEmpty()) {
            return UNKNOWN;
        }
        if (name.length() <= MAX_LENGTH && !UNFIT.matcher(name).find() && name.equals(name.strip())
                && !name.equals(UNKNOWN) && !ALTERED.matcher(name).matches()) {
            return name;
        }
        String hash = "~" + Hash.of(HASH_BYTES, name);
        String clean = UNFIT.matcher(name.strip()).replaceAll("_");
        int length = Math.min(clean.length(), MAX_LENGTH - hash.length());
        if (length > 0 && Character.isHighSurrogate(clean.charAt(length - 1))) {
            length--;
        }
        return clean.substring(0, length) + hash;
    }
}
