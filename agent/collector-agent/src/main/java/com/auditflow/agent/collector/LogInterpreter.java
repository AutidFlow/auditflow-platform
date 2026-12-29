package com.auditflow.agent.collector;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.model.AuditEvent;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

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
 * <p>A client can connect and wait, so what tells the outcome can come in a
 * later read. The attempt is delivered by then and stays as it is. The
 * success becomes an event of its own, dated when it showed.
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

    /** Nothing ever answers a login to a locked account. Of too many, the latest are kept. */
    static final int MAX_OPEN = 10_000;

    private final Supplier<AuditEvent.Builder> newEvent;
    private final List<AuditEvent> events = new ArrayList<>();
    /** By session, the index in {@link #events} of a login that is still an attempt. */
    private final Map<Long, Integer> attempts = new HashMap<>();

    /** By session, logins of earlier reads that are still attempts, and those that a database refused. */
    private final Map<Long, OpenLogin> earlier;
    private final Instant startedAt;
    private Traces traces = Traces.NONE;

    /**
     * @param newEvent   starts an event, with everything on it that is the same for each of them
     * @param openLogins what {@link #openLogins} said after the read before this one
     * @param startedAt  when the server started, and with that counted its sessions from one again; null when not known
     */
    LogInterpreter(Supplier<AuditEvent.Builder> newEvent, Map<Long, OpenLogin> openLogins, Instant startedAt) {
        this.newEvent = newEvent;
        this.earlier = new HashMap<>(openLogins);
        this.startedAt = startedAt;
    }

    List<AuditEvent> events() {
        return events;
    }

    /** Of the statements in these rows. */
    Traces traces() {
        return traces;
    }

    Map<Long, OpenLogin> openLogins() {
        Map<Long, OpenLogin> open = new HashMap<>(earlier);
        attempts.forEach((session, index) -> {
            AuditEvent attempt = events.get(index);
            open.put(session, new OpenLogin(attempt.getEventId(), attempt.getTimestamp(),
                    attempt.getUserId().equals(Account.UNKNOWN), false));
        });
        if (open.size() <= MAX_OPEN) {
            return open;
        }
        return open.entrySet().stream()
                .sorted(Comparator.comparing((Map.Entry<Long, OpenLogin> login) -> login.getValue().time()).reversed())
                .limit(MAX_OPEN).collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    void add(LogRow row) {
        if (row.own()) {
            if (row.command().equals("Connect")) {
                // From here on the number is that of the collector. What it does says nothing about who had it before
                attempts.remove(row.threadId());
                earlier.remove(row.threadId());
            }
            return;
        }
        String command = row.command();
        boolean connects = command.equals("Connect") || command.equals("Change user");
        boolean refused = refused(command, row.text());
        if (connects && !refused) {
            earlier.remove(row.threadId());
            attempts.put(row.threadId(), events.size());
            report(row, EventType.AUTH_EVENT, LOGIN_ATTEMPT, null);
        } else if (connects || refused && awaitsOutcome(row)) {
            loginFailed(row);
        } else {
            loginSucceeded(row);
            if (refused || !CHATTER.contains(command)) {
                reportUse(row);
            }
        }
    }

    /** Whether the server says no to somebody who connects, changes the user or opens a database. */
    static boolean refused(String command, String text) {
        return command.equals("Connect") || command.equals("Change user")
                ? !text.isEmpty() && !ATTEMPT.matcher(text).matches()
                : command.equals("Init DB") && text.contains("'@'");
    }

    private boolean awaitsOutcome(LogRow row) {
        OpenLogin login = earlier.get(row.threadId());
        // A refusal counts unless a restart is known to lie between. Only a success needs the proof that none does.
        // A second refusal shows that the session is logged in, except when its login named nobody
        return attempts.containsKey(row.threadId()) || login != null && (!login.refused() || login.unnamed())
                && (startedAt == null || !login.time().isBefore(startedAt) || row.time().isBefore(startedAt));
    }

    private void loginFailed(LogRow row) {
        AuditEvent failure = event(row, EventType.AUTH_EVENT, LOGIN_FAILURE, null);
        OpenLogin login = earlier.remove(row.threadId());
        boolean unnamed = login != null && login.unnamed();
        Integer attempt = attempts.remove(row.threadId());
        String attemptId = login == null ? null : login.eventId();
        if (attempt != null) {
            unnamed = events.get(attempt).getUserId().equals(Account.UNKNOWN);
            attemptId = events.get(attempt).getEventId();
        }
        if (row.command().equals("Init DB")) {
            // By itself this row is reported as something else
            failure = failure.toBuilder().eventId(outcomeId(attemptId, row)).build();
            // Somebody who is logged in gets the same row. Whatever follows then tells
            earlier.put(row.threadId(), new OpenLogin(failure.getEventId(), row.time(), unnamed, true));
        }
        if (attempt == null) {
            events.add(failure);
        } else {
            events.set(attempt, failure);
        }
    }

    private static String outcomeId(String attemptId, LogRow row) {
        return "mysql-" + Hash.of(16, attemptId, "|", row.id());
    }

    /** Whatever a session does shows that its login went well. */
    private void loginSucceeded(LogRow row) {
        if (row.userHost().startsWith("mysql.session[")) {
            // that user is MySQL itself, looking up who wants to log in over the X Protocol
            return;
        }
        Integer index = attempts.get(row.threadId());
        if (index == null) {
            earlierLoginSucceeded(row);
            return;
        }
        attempts.remove(row.threadId());
        AuditEvent attempt = events.get(index);
        // Such a login starts with a row that names nobody. If all that
        // follows is its end, nothing tells whether it was refused.
        boolean refusedPerhaps = attempt.getUserId().equals(Account.UNKNOWN) && row.command().equals("Quit");
        Account account = Account.of(row.userHost());
        // The attempt can have been delivered under its own id, by an agent that stopped before it could commit
        events.set(index, attempt.toBuilder()
                .eventId(outcomeId(attempt.getEventId(), row))
                .userId(account.user())
                .ipAddress(account.address())
                .action(refusedPerhaps ? LOGIN_ATTEMPT : LOGIN_SUCCESS)
                .build());
    }

    private void earlierLoginSucceeded(LogRow row) {
        OpenLogin login = earlier.remove(row.threadId());
        if (login == null || login.unnamed() && row.command().equals("Quit") || !ofThisServerRun(login)) {
            return;
        }
        events.add(event(row, EventType.AUTH_EVENT, LOGIN_SUCCESS, null).toBuilder()
                .eventId("mysql-" + Hash.of(16, login.eventId(), "|", row.id(), "|later")).build());
    }

    /** After a restart the same number is another session, and of earlier restarts nothing is known. */
    private boolean ofThisServerRun(OpenLogin login) {
        return startedAt != null && !login.time().isBefore(startedAt);
    }

    private void reportUse(LogRow row) {
        if (row.command().equals("Query") || row.command().equals("Execute")) {
            StatementClassifier.classify(row.text(), row.cut()).ifPresent(found -> {
                traces = traces.and(Traces.of(row, found, startedAt));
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
