package com.auditflow.agent.collector;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.model.AuditEvent;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Turns the rows of one read into audit events. It takes them in the order
 * they were logged, because it takes more than one of them to tell a login.
 *
 * <p>MySQL logs that somebody connects <em>before</em> it looks at the
 * password. If the password is wrong, a second row says so. If the account
 * is locked, or the database does not exist, nothing follows at all. So the
 * first row by itself is a {@code LOGIN_ATTEMPT}. It becomes a
 * {@code LOGIN_SUCCESS} once the session does something, and a
 * {@code LOGIN_FAILURE} when it is refused. Taken for a success right away,
 * somebody guessing passwords would look like a thousand logins.
 *
 * <p>Whether both rows are in one read depends on when it happens. An event ID
 * must always stand for the same content, so an outcome that both rows
 * make has an ID of its own.
 */
final class LogInterpreter {

    static final String LOGIN_ATTEMPT = "LOGIN_ATTEMPT";
    static final String LOGIN_SUCCESS = "LOGIN_SUCCESS";
    static final String LOGIN_FAILURE = "LOGIN_FAILURE";

    /** As in {@code root@10.0.0.1 on shop using SSL/TLS}. The names in it are the client's choice, the end is not. */
    private static final Pattern ATTEMPT = Pattern.compile("(?s).* using (?:\\S+|Named Pipe|Shared Memory)");

    /** What the protocol does around the statements. One that is prepared gets reported when it is executed. */
    private static final Set<String> CHATTER = Set.of("Init DB", "Quit", "Ping", "Statistics", "Prepare", "Long Data",
            "Fetch", "Close stmt", "Reset stmt", "Reset Connection", "Set option");

    private final Supplier<AuditEvent.Builder> newEvent;
    private final List<AuditEvent> events = new ArrayList<>();
    /** By session, the index in {@link #events} of a login that is still an attempt. */
    private final Map<Long, Integer> attempts = new HashMap<>();
    private Silence silence = Silence.NONE;

    /** @param newEvent starts an event, with everything on it that is the same for each of them */
    LogInterpreter(Supplier<AuditEvent.Builder> newEvent) {
        this.newEvent = newEvent;
    }

    List<AuditEvent> events() {
        return events;
    }

    /**
     * What can take sessions out of the log, or date their rows in another time zone.
     *
     * @param latest  the latest time of a statement that can have done it to its own session, or null
     * @param lasting whether a routine, trigger or event can do it later
     * @param zoned   the latest time of a statement that can have set a time zone, or null
     * @param zonedLasting whether a routine, trigger or event can set one later
     */
    record Silence(Instant latest, boolean lasting, Instant zoned, boolean zonedLasting) {

        static final Silence NONE = new Silence(null, false, null, false);

        static Silence of(LogRow row, StatementClassifier.Finding found) {
            return new Silence(found.silence() ? row.time() : null, found.lasting(),
                    row.zoned() ? row.time() : null, row.zoned() && (row.defines() || found.defines()));
        }

        Silence and(Silence other) {
            return new Silence(later(latest, other.latest), lasting || other.lasting, later(zoned, other.zoned),
                    zonedLasting || other.zonedLasting);
        }

        private static Instant later(Instant one, Instant other) {
            return one == null || other != null && other.isAfter(one) ? other : one;
        }
    }

    Silence silence() {
        return silence;
    }

    void add(LogRow row) {
        if (row.own()) {
            return;
        }
        String command = row.command();
        boolean connects = command.equals("Connect") || command.equals("Change user");
        boolean refused = connects ? !row.text().isEmpty() && !ATTEMPT.matcher(row.text()).matches()
                : command.equals("Init DB") && row.text().contains("'@'");
        if (connects && !refused) {
            attempts.put(row.threadId(), events.size());
            report(row, EventType.AUTH_EVENT, LOGIN_ATTEMPT, null);
        } else if (connects || refused && attempts.containsKey(row.threadId())) {
            loginFailed(row);
        } else {
            loginSucceeded(row);
            if (refused || !CHATTER.contains(command)) {
                reportUse(row);
            }
        }
    }

    private void loginFailed(LogRow row) {
        AuditEvent failure = event(row, EventType.AUTH_EVENT, LOGIN_FAILURE, null);
        Integer attempt = attempts.remove(row.threadId());
        if (attempt == null) {
            events.add(failure);
        } else if (row.command().equals("Init DB")) {
            // By itself this row is reported as something else
            events.set(attempt, failure.toBuilder().eventId(outcomeId(events.get(attempt), row)).build());
        } else {
            events.set(attempt, failure);
        }
    }

    private static String outcomeId(AuditEvent attempt, LogRow row) {
        return "mysql-" + Hash.of(16, attempt.getEventId(), "|", row.id());
    }

    /** Whatever a session does shows that its login went well. */
    private void loginSucceeded(LogRow row) {
        Integer index = attempts.get(row.threadId());
        if (index == null || row.userHost().startsWith("mysql.session[")) {
            // that user is MySQL itself, looking up who wants to log in over the X Protocol
            return;
        }
        attempts.remove(row.threadId());
        AuditEvent attempt = events.get(index);
        // Such a login starts with a row that names nobody. If all that
        // follows is its end, nothing tells whether it was refused.
        boolean refusedPerhaps = attempt.getUserId().equals(Account.UNKNOWN) && row.command().equals("Quit");
        Account account = Account.of(row.userHost());
        events.set(index, attempt.toBuilder()
                .eventId(outcomeId(attempt, row))
                .userId(account.user())
                .ipAddress(account.address())
                .action(refusedPerhaps ? LOGIN_ATTEMPT : LOGIN_SUCCESS)
                .build());
    }

    private void reportUse(LogRow row) {
        if (row.command().equals("Query") || row.command().equals("Execute")) {
            StatementClassifier.classify(row.text(), row.cut()).ifPresent(found -> {
                silence = silence.and(Silence.of(row, found));
                report(row, found.type(), found.action(), found.query());
            });
        } else {
            // The arguments of other protocol commands are not necessarily SQL.
            // A SQL redactor cannot recognise their secrets.
            report(row, EventType.DATABASE_QUERY, StatementClassifier.OTHER, null);
        }
    }

    private void report(LogRow row, EventType type, String action, String query) {
        events.add(event(row, type, action, query));
    }

    private AuditEvent event(LogRow row, EventType type, String action, String query) {
        Account account = Account.of(row.userHost());
        return newEvent.get()
                .eventId(row.id())
                .timestamp(row.time())
                .userId(account.user())
                .ipAddress(account.address())
                .type(type)
                .action(action)
                .query(query)
                .build();
    }
}
