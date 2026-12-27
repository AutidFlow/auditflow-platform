package com.auditflow.agent.collector;

import com.auditflow.agent.SourceBinding;
import com.auditflow.agent.collector.CoverageClaim.Reason;
import com.auditflow.agent.collector.LogInterpreter.Silence;
import com.auditflow.common.enums.EventType;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.sql.SqlRedactor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Reads the general query log of a MySQL server and turns it into audit
 * events. The server has to write that log to a table:
 * {@code general_log=ON} and {@code log_output=TABLE}.
 *
 * <p>{@link #collect()}, deliver the events, record their
 * {@link #coverage(List) coverage}, {@link #commit()}. What was not
 * committed is collected again and has the same event ids then, so a crash
 * anywhere in between costs a repetition and nothing else.
 *
 * <p>The log is read by position, in the order it was written: see
 * {@link Checkpoint}. That it was emptied or replaced shows by the last row
 * read, which is not where it was.
 *
 * <p>All this ever does is read, in a read-only session, and all its account
 * needs in enrolled mode is {@code SELECT} on {@code mysql.general_log}.
 * The isolated demo also reads a fixture marker provisioned by Compose.
 */
@Component
public class MySqlGeneralLogCollector implements CommittableCollector {

    private static final Logger log = LoggerFactory.getLogger(MySqlGeneralLogCollector.class);

    private static final String INSTANCE = "SELECT @@global.server_uuid";
    private static final String FIXTURE = """
            SELECT @@global.server_uuid, customer_id, mysql_instance
            FROM auditflow_fixture.synthetic_source LIMIT 2""";
    /** In bytes. The log itself cuts what is longer. */
    private static final long LONGEST_STATEMENT = (1 << 24) - 1;
    /** All of a statement. As latin1 any bytes are text, and case does not matter. */
    private static final String WHOLE = "CONVERT(argument USING latin1)";
    private static final String NAMES = names("sql|_log|_off");
    /**
     * Whether it can define a routine. {@code created_at} is no CREATE, so what can follow the word is spelled out. A
     * regular expression would be shorter, but MySQL gives up on one in a long text, and the page could never be read.
     */
    private static final String DEFINES = contains("PROCEDURE", "FUNCTION", "TRIGGER", "EVENT", "LIBRARY") + " AND "
            + contains(Stream.concat(ended("CREATE", ""), ended("ALTER", "")).toArray(String[]::new));
    /** Whether it can set a time zone. The first condition spares a long statement the others. */
    private static final String ZONED = "(" + names("time|_zone") + " AND "
            + contains(ended("SET", "@`\"").toArray(String[]::new)) + ")";
    /** In another character set, or with a picture in it. Then MySQL cannot search it for a name with accents. */
    private static final String UNREADABLE = "(CONVERT(argument USING utf8mb4) IS NULL)";
    /** See {@link LogRow.Cut}. MySQL stops at the first case that applies, so only a long statement is searched. */
    private static final String ROWS = """
            SELECT event_time, UNIX_TIMESTAMP(event_time) AS written, user_host, thread_id, @@global.server_uuid AS instance_id,
                   thread_id = CONNECTION_ID() AS ours, command_type, LEFT(argument, ?) AS argument,
                   CASE WHEN LENGTH(argument) < ? THEN 'NO'
                        WHEN LENGTH(argument) < """ + LONGEST_STATEMENT + " AND NOT " + NAMES + " THEN 'HARMLESS'"
            + " WHEN " + DEFINES + " THEN 'LASTING' WHEN LENGTH(argument) < " + LONGEST_STATEMENT
            + " THEN 'SILENCING' ELSE 'UNKNOWN' END AS cut, " + ZONED + " AS zoned, " + UNREADABLE + " AS unreadable, ("
            + ZONED + " OR " + UNREADABLE + ") AND " + DEFINES + " AS defines FROM mysql.general_log";
    private static final String READ = ROWS + " LIMIT ?, ?";
    /** The rows that can be about leaving the log or about a time zone. {@link StatementClassifier} knows better. */
    private static final String SILENCING = ROWS + " WHERE command_type IN ('Query', 'Execute') AND (LENGTH(argument) >= "
            + LONGEST_STATEMENT + " OR " + NAMES + " OR " + ZONED + " OR " + UNREADABLE + ")";
    private static final String COUNT = "SELECT COUNT(*) FROM mysql.general_log";
    private static final String TIMES =
            "SELECT event_time, UNIX_TIMESTAMP(event_time) AS written FROM mysql.general_log";
    /** From the driver, when it connects. The rest of what it sends is chatter to anybody. */
    private static final String DRIVER = "SET character_set_results = NULL";

    private static final Set<String> OWN =
            Stream.of(INSTANCE, FIXTURE, READ, SILENCING, COUNT, TIMES, DRIVER, LogSettings.CLOCK, LogSettings.SETTINGS,
                            LogSettings.START, LogSettings.LAST_CHANGE,
                            "SET net_write_timeout=600", "SET net_write_timeout = 600")
                    .map(SqlRedactor.MYSQL::redact).collect(Collectors.toUnmodifiableSet());

    /** Room on a page for our own rows. Reading one writes 22 with the driver's, and a page has to get past them. */
    private static final int OWN_ROWS = 64;

    /**
     * Looking at a statement takes several times its size in memory. On a
     * small heap one huge statement would stop the agent at its row for good,
     * and hide everything after it, so only as much is read as there is room
     * for.
     */
    private static final long MAX_STATEMENT = Math.min(LONGEST_STATEMENT, Runtime.getRuntime().maxMemory() / 16);

    /** A row says when it was written in the time zone of its session. From +14:00 to -13:59 is the most it can be off. */
    private static final Duration ZONES = Duration.ofHours(28);
    /** Rows of busy sessions are a little out of order. Two time zones are at least a minute apart. */
    private static final Duration DISORDER = Duration.ofSeconds(30);
    /** After a longer one, a row that is off by a minute is within the disorder that is allowed. */
    private static final Duration SILENCE = Duration.ofMinutes(1).minus(DISORDER);
    /** The registry takes no claim that is further ahead of its own clock. */
    private static final Duration AHEAD = Duration.ofMinutes(5);

    private static String contains(String... words) {
        return Stream.of(words).map(word -> WHOLE + " LIKE '%" + word + "%' ESCAPE '|'")
                .collect(Collectors.joining(" OR ", "(", ")"));
    }

    /** MySQL finds a variable whatever accents its letters have. */
    private static String names(String variable) {
        return "(" + contains(variable) + " OR COALESCE(CONVERT(argument USING utf8mb4) COLLATE utf8mb4_general_ci LIKE '%"
                + variable + "%' ESCAPE '|', FALSE))";
    }

    /** The word with each character that can end it in SQL. The last two are spaces in some character sets. */
    private static Stream<String> ended(String word, String others) {
        return (" \t\n\u000b\f\r/*#-\u00a0\u00ff" + others).chars().mapToObj(next -> word + (char) next);
    }

    private final DataSource database;
    private final ConfirmedCoverage confirmed;
    private final Path checkpoint;
    private final boolean local;
    private SourceBinding binding;
    private CheckpointStore store;
    private final String resourceName;
    private final int batchSize;
    private final Duration startupLookback;

    /** How far the log is delivered; null until the server was reached for the first time. */
    private Checkpoint settled;
    private Checkpoint collected;
    private List<AuditEvent> pending;
    private boolean behind;
    /** Why the pending page does not continue what was proven before it. Empty when it does. */
    private List<Reason> breaks;
    /** Where the losses behind {@link #breaks} can start. Only matters when it is before what is confirmed. */
    private Instant brokenFrom;
    /** The registry has less than the checkpoint, or nothing. It was restored from a backup. */
    private boolean forgotten;
    /** By the clock of the database, a time after the last row of the pending page was written. */
    private Instant readBy;
    /** What the first page after a start without a proven checkpoint is; null for any other. */
    private Reason opening;

    public MySqlGeneralLogCollector(DataSource database,
                                    SourceBinding binding,
                                    @Value("${agent.resource-name}") String resourceName,
                                    @Value("${agent.batch-size:2000}") int batchSize,
                                    @Value("${agent.checkpoint-file:}") String checkpointFile,
                                    @Value("${agent.startup-lookback:PT0S}") Duration startupLookback,
                                    ConfirmedCoverage confirmed) {
        if (batchSize < 1 || batchSize > 10_000 || startupLookback.isNegative()) {
            throw new IllegalStateException("agent.batch-size must be 1 to 10000 and agent.startup-lookback nonnegative");
        }
        if (resourceName.isBlank() || resourceName.length() > 512 || resourceName.matches("(?s).*[\\p{C}\\p{Zl}\\p{Zp}].*")) {
            throw new IllegalStateException("agent.resource-name must be a single line of 1 to 512 characters");
        }
        this.database = database;
        this.local = binding.instance() == null;
        this.binding = binding;
        this.checkpoint = checkpointFile.isBlank() ? null : Path.of(checkpointFile);
        this.resourceName = resourceName;
        this.batchSize = batchSize;
        this.startupLookback = startupLookback;
        this.confirmed = confirmed;
    }

    /** What happened since the last commit, or the next part of it: see {@link #isBehind()}. */
    @Override
    public List<AuditEvent> collect() {
        // Pin verification and all reads of this page to the same physical session.
        try (var connection = database.getConnection()) {
            JdbcTemplate jdbc = new JdbcTemplate(new SingleConnectionDataSource(connection, true));
            jdbc.setFetchSize(Integer.MIN_VALUE);
            binding = binding.onServer(local ? fixtureInstance(jdbc) : jdbc.queryForObject(INSTANCE, String.class));
            if (store == null) {
                store = new CheckpointStore(checkpoint, binding);
            }
            return collectPage(jdbc);
        } catch (SQLException unavailable) {
            throw new IllegalStateException("Cannot verify the MySQL instance");
        }
    }

    private String fixtureInstance(JdbcTemplate jdbc) {
        // Require one marker on every poll, even after a UUID was pinned or
        // a previous page was held for a delivery retry.
        try {
            return jdbc.queryForObject(FIXTURE, (row, index) -> {
                String actual = row.getString(1);
                if (!binding.customer().equals(row.getString(2)) || !actual.equals(row.getString(3))) {
                    throw new IllegalStateException("Synthetic MySQL fixture does not match the configured source");
                }
                return actual;
            });
        } catch (DataAccessException missingOrAmbiguous) {
            throw new IllegalStateException("Cannot verify a unique synthetic MySQL fixture");
        }
    }

    private List<AuditEvent> collectPage(JdbcTemplate jdbc) {
        // Do not re-interpret a partly delivered page. A rotation, or even a
        // later row resolving a login, could change it between attempts.
        if (pending != null) {
            return pending;
        }
        LogSettings settings = LogSettings.of(jdbc);
        try {
            // Keep a new start only with its page. After a failure in between,
            // the log can be another one, and nothing would show it.
            Checkpoint from = settled == null ? start(jdbc, settings.now()) : settled;
            pending = collect(jdbc, settings, from);
        } catch (DataAccessException e) {
            if (!(e.getMostSpecificCause() instanceof SQLException sql)
                    || sql.getSQLState() == null || !sql.getSQLState().startsWith("42")) {
                throw e;
            }
            // The server answered, and the answer is no: a grant, the account or the table is gone.
            Checkpoint from = settled != null ? settled
                    : store.load().orElse(new Checkpoint(0, null, settings.now(), null, null));
            Page page = new Page(from);
            page.readBy = settings.now();
            LogState state = new LogState(false, "mysql.general_log is unreadable", null, null,
                    LogState.run(silentRun(from), false, settings.startedAt()),
                    from.log() == null ? null : from.log().lasting(),
                    LogState.run(zonedRun(from), false, settings.startedAt()),
                    from.log() == null ? null : from.log().zonedLasting());
            pending = finish(page, settings, state, from, false);
            settled = from;
        }
        return pending;
    }

    private List<AuditEvent> collect(JdbcTemplate jdbc, LogSettings settings, Checkpoint from) {
        LogState known = from.log();
        Silence earlier = known == null || known.lasting() == null || known.zonedLasting() == null ? silence(jdbc) : Silence.NONE;
        if (known != null) {
            earlier = earlier.and(new Silence(null, Boolean.TRUE.equals(known.lasting()), null, Boolean.TRUE.equals(known.zonedLasting())));
        }
        Page page = read(jdbc, from);
        boolean rotated = !page.matches;
        if (rotated) {
            // Replaying retained rows is safe. Guessing a new offset can lose evidence.
            page = read(jdbc, new Checkpoint(0, null, from.since(), from.log(), null));
        }
        page.readBy = LogSettings.clock(jdbc);
        Silence silence = earlier.and(page.interpreter.silence());
        Instant silentRun = LogState.run(silentRun(from), thisRun(silence.latest(), settings), settings.startedAt());
        LogState state = new LogState(settings.toTable() && !settings.silent() && settings.startedAt() != null
                && silentRun == null && !silence.lasting(), settings.text()
                + (silentRun == null ? "" : ", a statement tried to set sql_log_off")
                + (silence.lasting() ? ", a routine, trigger or event can set sql_log_off" : ""),
                settings.changedAt(), settings.startedAt(), silentRun, silence.lasting(),
                LogState.run(zonedRun(from), thisRun(silence.zoned(), settings), settings.startedAt()), silence.zonedLasting());
        List<AuditEvent> events = finish(page, settings, state, from, rotated);
        settled = from;
        return events;
    }

    /** What the rows that no page has can say about it. One that was already read by the last release is one of them. */
    private Silence silence(JdbcTemplate jdbc) {
        return jdbc.query(SILENCING, rows -> {
            Silence found = Silence.NONE;
            while (rows.next()) {
                LogRow row = row(rows);
                found = StatementClassifier.classify(row.text(), row.cut()).map(it -> Silence.of(row, it))
                        .orElse(Silence.NONE).and(found);
            }
            return found;
        }, MAX_STATEMENT, MAX_STATEMENT);
    }

    private static Instant silentRun(Checkpoint from) {
        return from.log() == null ? null : from.log().silentRun();
    }

    private static Instant zonedRun(Checkpoint from) {
        return from.log() == null ? null : from.log().zonedRun();
    }

    /** Whether there is such a row and it can have been written since the server started. If in doubt, it was. */
    private static boolean thisRun(Instant written, LogSettings settings) {
        return written != null && (settings.startedAt() == null || written.isAfter(settings.startedAt().minus(ZONES)));
    }

    /**
     * Without a checkpoint only the registry can tell a first enrollment from
     * a loss. Either way the proof starts once the first page is read. What
     * the log holds from before is delivered, but nobody watched it, so
     * nothing shows that it is whole.
     *
     * <p>The same goes for a checkpoint of the last release. Its position is
     * good, but it can come after a replaced log that was never claimed.
     *
     * <p>After a loss, a look-back can only add to the replay. It takes one
     * when the checkpoint was lost again with a backlog still to deliver:
     * what is confirmed then reaches past rows that were never read.
     */
    private Checkpoint start(JdbcTemplate jdbc, Instant now) {
        Checkpoint saved = store.load().orElse(null);
        if (saved != null && !(saved.log().recording() && saved.log().startedAt() == null)) {
            return saved;
        }
        Instant through = confirmed.confirmedThrough().orElse(null);
        opening = through == null ? Reason.FIRST_ENROLLMENT : Reason.CHECKPOINT_LOST;
        if (saved != null) {
            return saved;
        }
        if (through == null && startupLookback.isZero()) {
            return new Checkpoint(jdbc.queryForObject(COUNT, Long.class), null, now, null, null);
        }
        Instant since = now.minus(startupLookback);
        if (through != null && through.minus(ZONES).isBefore(since)) {
            since = through.minus(ZONES);
        }
        Instant first = since;
        // Stream just the times to locate the first row to replay.
        long offset = jdbc.query(TIMES, rows -> {
            long before = 0;
            while (rows.next() && LogSettings.instant(rows.getBigDecimal("written")).isBefore(first)) {
                before++;
            }
            return before;
        });
        return new Checkpoint(offset, null, now, null, null);
    }

    private Page read(JdbcTemplate jdbc, Checkpoint start) {
        boolean overlap = start.position() > 0;
        // Verify the anchor in the same read as the next page so rotation
        // between two queries cannot silently skip the new table's first rows.
        return jdbc.query(READ, rows -> {
            Page page = new Page(start);
            if (overlap) {
                if (!rows.next()) {
                    page.matches = false;
                    return page;
                }
                page.last = row(rows).id();
                if (start.lastRow() != null && !start.lastRow().equals(page.last)) {
                    page.matches = false;
                    return page;
                }
            }
            int watched = 0;
            while (watched < batchSize && rows.next()) {
                LogRow row = row(rows);
                if (!row.own()) {
                    watched++;
                }
                page.interpreter.add(row);
                page.times.add(row.time());
                page.count++;
                page.last = row.id();
            }
            page.more = watched == batchSize && rows.next() || page.count >= batchSize + OWN_ROWS;
            return page;
        }, MAX_STATEMENT, MAX_STATEMENT, overlap ? start.position() - 1 : 0L, batchSize + OWN_ROWS + (overlap ? 1 : 0));
    }

    private LogRow row(ResultSet rows) throws SQLException {
        if (!binding.instance().equals(rows.getString("instance_id"))) {
            throw new IllegalStateException("MySQL identity changed while collecting");
        }
        byte[] bytes = rows.getBytes("argument");
        String text = bytes == null ? "" : new String(bytes, StandardCharsets.UTF_8);
        long thread = rows.getLong("thread_id");
        String id = LogRow.id(rows.getTimestamp("event_time").toInstant(), thread, text.trim());
        id = "mysql-" + Hash.of(16, binding.source(), "|", binding.instance(), "|", id);
        String command = rows.getString("command_type");
        boolean ours = rows.getBoolean("ours") && (!command.equals("Query") && !command.equals("Execute")
                || OWN.contains(SqlRedactor.MYSQL.redact(text)));
        LogRow.Cut cut = LogRow.Cut.valueOf(rows.getString("cut"));
        boolean whole = cut == LogRow.Cut.NO;
        boolean hidden = !whole && rows.getBoolean("unreadable") && !StatementClassifier.startsHarmless(text);
        if (hidden && cut == LogRow.Cut.HARMLESS) {
            cut = rows.getBoolean("defines") ? LogRow.Cut.LASTING : LogRow.Cut.SILENCING;
        }
        return new LogRow(id, LogSettings.instant(rows.getBigDecimal("written")),
                rows.getString("user_host"), thread, ours, command, text, cut,
                whole ? StatementClassifier.canSetTimeZone(text) : hidden || rows.getBoolean("zoned"), !whole && rows.getBoolean("defines"));
    }

    private final class Page {
        private final LogInterpreter interpreter = new LogInterpreter(MySqlGeneralLogCollector.this::newEvent);
        private final List<Instant> times = new ArrayList<>();
        private final long start;
        private Instant highest;
        private String last;
        private int count;
        private boolean more;
        private boolean matches = true;
        private Instant readBy;

        Page(Checkpoint at) {
            start = at.position();
            last = at.lastRow();
            highest = at.highest();
        }

        /**
         * Whether a row was dated in another time zone. The clock of the server can also have jumped.
         *
         * @param zoned whether a session can have a time zone of its own. After a silence its rows look right
         */
        boolean misdated(boolean zoned) {
            boolean found = false;
            for (Instant time : times) {
                if (time.isAfter(readBy.plus(DISORDER))) {
                    found = true; // and nothing to compare the next one with
                } else {
                    found |= highest != null && time.isBefore(highest.minus(DISORDER)) || zoned && silentUntil(time);
                    highest = highest == null || time.isAfter(highest) ? time : highest;
                }
            }
            return found || zoned && !more && silentUntil(readBy);
        }

        private boolean silentUntil(Instant time) {
            return highest != null && time.isAfter(highest.plus(SILENCE));
        }
    }

    private List<AuditEvent> finish(Page page, LogSettings settings, LogState state, Checkpoint from, boolean rotated) {
        List<AuditEvent> events = page.interpreter.events();
        if (rotated || state.isNewsAfter(from.log())) {
            String description = (rotated ? "Log replaced or truncated. " : "") + state.settings();
            if (!state.recording() || rotated) {
                log.error("MySQL audit coverage interrupted. {}", description);
            } else {
                log.info("MySQL audit settings changed. {}", description);
            }
            String id = Hash.of(16, binding.source(), "|", binding.instance(), "|",
                    resourceName, "|", settings.now().toString(), "|", description);
            events.add(newEvent().eventId("mysql-state-" + id)
                    .timestamp(settings.now()).type(EventType.PERMISSION_CHANGE)
                    .userId(state.changedAfter(from.log()) ? Account.fitting(settings.changedBy()) : Account.UNKNOWN)
                    .action(StatementClassifier.AUDIT_CONFIG_CHANGE).query(description).build());
        }
        behind = page.more;
        readBy = page.readBy;
        breaks = new ArrayList<>();
        if (opening != null) {
            breaks.add(opening);
        }
        // Between two polls the log can have been off and on again
        if (from.log() != null && opening == null && state.recording() && !state.continues(from.log())) {
            breaks.add(Reason.RECORDING_OFF);
        }
        if (rotated) {
            breaks.add(Reason.LOG_REPLACED);
        }
        // Such a row was written after what was proven, whatever it says. The gap of a log that is off already
        // starts there, and the rows of a replay are from before
        if (page.misdated(state.zoned()) && opening == null && state.recording()) {
            breaks.add(Reason.TIMES_UNCERTAIN);
        }
        Instant since;
        forgotten = false;
        if (!breaks.isEmpty()) {
            // Nobody can say when a log was replaced or came back on, only that it
            // was before the page was read. So were the rows that an enrollment
            // skips. A gap that ends earlier could be hiding a part of it.
            since = readBy;
            Instant through = confirmed.confirmedThrough().orElse(null);
            forgotten = opening == null && (through == null || through.isBefore(from.since()));
            brokenFrom = brokenFrom(since, from.since(), through);
        } else if (!state.recording() && (from.log() == null || from.log().recording())) {
            // Nor when it went off. The rows of this page do not tell, because a session chooses how they are dated.
            Instant proven = from.since().isBefore(readBy) ? from.since() : readBy;
            since = brokenFrom(proven, from.since(), confirmed.confirmedThrough().orElse(null));
        } else {
            // Nothing is proven until it is on again, so the time stays where it went off
            since = behind || !state.recording() ? from.since() : settings.now();
        }
        collected = new Checkpoint(page.start + page.count, page.last, since, state, page.highest);
        return List.copyOf(events);
    }

    /**
     * The registry starts a gap where the last period ends, or at the start of
     * the claim if that is earlier. The last period can end in the future, if
     * the clock of the server was ahead and has been corrected. Then the loss
     * is inside it, but not before the time at which it was confirmed.
     */
    private Instant brokenFrom(Instant usually, Instant settledSince, Instant through) {
        return through == null || !through.isAfter(readBy) ? usually
                : Stream.of(readBy, settledSince, through.minus(AHEAD)).min(Comparator.naturalOrder()).get();
    }

    @Override
    public List<CoverageClaim> coverage(List<Instant> refused) {
        Instant since = collected.since();
        boolean recording = collected.log().recording();
        boolean first = breaks.contains(Reason.FIRST_ENROLLMENT);
        List<CoverageClaim> claims = new ArrayList<>();
        if (forgotten) {
            // First what the registry lost, up to the checkpoint. It must not pass for a part of the break
            claims.add(new CoverageClaim(settled.since(), settled.since(), null));
        }
        for (Reason reason : breaks) {
            // Repeated after a refusal, a first enrollment would read as a loss
            if (reason != Reason.FIRST_ENROLLMENT || refused.isEmpty()) {
                claims.add(new CoverageClaim(brokenFrom, since, reason));
            }
        }
        if (!recording) {
            // The same time until it is on again, so the registry sees one gap that is still open
            claims.add(new CoverageClaim(since, since, Reason.RECORDING_OFF));
        } else if (breaks.isEmpty() && (!behind || !refused.isEmpty())) {
            // A page of a backlog proves nothing yet, and intake limits how often a source may claim.
            // The clock of a server can step back
            Instant from = since.isBefore(settled.since()) ? since : settled.since();
            claims.add(new CoverageClaim(from, refused.isEmpty() ? since : from, null));
        }
        if (!refused.isEmpty()) {
            // The gaps before these two enclose all the others. A time after
            // the page was read comes from the time zone of a session. The
            // event is not from the future, and the registry takes no such time.
            List<Instant> times = refused.stream().map(at -> at.isAfter(readBy) ? readBy : at).sorted().toList();
            Instant earliest = times.get(0);
            Instant latest = times.get(times.size() - 1);
            if (earliest.isBefore(latest)) {
                claims.add(new CoverageClaim(earliest, earliest, Reason.EVENTS_REFUSED));
            }
            // Nothing is proven while the log is off, nor before a first enrollment
            boolean proven = recording && !first && since.isAfter(latest);
            claims.add(new CoverageClaim(latest, proven ? since : latest, Reason.EVENTS_REFUSED));
        }
        return claims;
    }

    @Override
    public void commit() {
        if (pending != null) {
            store.save(collected);
            settled = collected;
            pending = null;
            opening = null;
        }
    }

    @Override
    public String sourceName() {
        return "mysql-general-log:" + resourceName;
    }

    @Override
    public boolean isBehind() {
        return behind;
    }

    private AuditEvent.Builder newEvent() {
        return AuditEvent.builder().customerId(binding.customer()).sourceId(binding.source()).resource(resourceName);
    }
}
