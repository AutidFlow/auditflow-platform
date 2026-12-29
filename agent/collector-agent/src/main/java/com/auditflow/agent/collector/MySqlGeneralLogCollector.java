package com.auditflow.agent.collector;

import com.auditflow.agent.SourceBinding;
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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Reads the general query log of a MySQL server and turns it into audit
 * events. The server has to write that log to a table:
 * {@code general_log=ON} and {@code log_output=TABLE}.
 *
 * <p>{@link #collect()}, deliver the events, {@link #commit()}. What was not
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
    private static final String READ = """
            SELECT event_time, UNIX_TIMESTAMP(event_time) AS written, user_host, thread_id, @@global.server_uuid AS instance_id,
                   thread_id = CONNECTION_ID() AS ours, USER() AS reader, command_type, LEFT(argument, ?) AS argument
            FROM mysql.general_log LIMIT ?, ?""";
    private static final String COUNT = "SELECT COUNT(*) FROM mysql.general_log";
    private static final String TIMES =
            "SELECT event_time, UNIX_TIMESTAMP(event_time) AS written FROM mysql.general_log";
    /** From the driver, when it connects. The rest of what it sends is chatter to anybody. */
    private static final String DRIVER = "SET character_set_results = NULL";

    private static final Set<String> OWN =
            Stream.of(INSTANCE, FIXTURE, READ, COUNT, TIMES, DRIVER, LogSettings.SETTINGS, LogSettings.START, LogSettings.LAST_CHANGE,
                            "SET net_write_timeout=600", "SET net_write_timeout = 600")
                    .map(SqlRedactor.MYSQL::redact).collect(Collectors.toUnmodifiableSet());

    /** In bytes. The log itself cuts what is longer. */
    private static final long LONGEST_STATEMENT = (1 << 24) - 1;
    /**
     * Looking at a statement takes several times its size in memory. On a
     * small heap one huge statement would stop the agent at its row for good,
     * and hide everything after it, so only as much is read as there is room
     * for.
     */
    private static final long MAX_STATEMENT = Math.min(LONGEST_STATEMENT, Runtime.getRuntime().maxMemory() / 16);

    private final DataSource database;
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

    public MySqlGeneralLogCollector(DataSource database,
                                    SourceBinding binding,
                                    @Value("${agent.resource-name}") String resourceName,
                                    @Value("${agent.batch-size:2000}") int batchSize,
                                    @Value("${agent.checkpoint-file:}") String checkpointFile,
                                    @Value("${agent.startup-lookback:PT0S}") Duration startupLookback) {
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
            if (settled == null) {
                settled = start(jdbc, settings.now());
            }
            pending = collect(jdbc, settings);
        } catch (DataAccessException e) {
            if (!(e.getMostSpecificCause() instanceof SQLException sql)
                    || sql.getSQLState() == null || !sql.getSQLState().startsWith("42")) {
                throw e;
            }
            // The server answered, and the answer is no: a grant, the account or the table is gone.
            if (settled == null) {
                settled = store.load().orElse(new Checkpoint(0, null, settings.now(), null, Map.of()));
            }
            Page page = new Page(settled, settings.startedAt());
            pending = finish(page, settings, new LogState(false, "mysql.general_log is unreadable", null), false);
        }
        return pending;
    }

    private List<AuditEvent> collect(JdbcTemplate jdbc, LogSettings settings) {
        Page page = read(jdbc, settled, settings.startedAt());
        boolean rotated = !page.matches;
        if (rotated) {
            // Replaying retained rows is safe. Guessing a new offset can lose evidence.
            // They can be older than the open logins, so they cannot prove one.
            page = read(jdbc, new Checkpoint(0, null, settled.since(), settled.log(), Map.of()), settings.startedAt());
        }
        LogState state = new LogState(settings.toTable() && !settings.silent(), settings.text(), settings.changedAt());
        return finish(page, settings, state, rotated);
    }

    private Checkpoint start(JdbcTemplate jdbc, Instant now) {
        Checkpoint saved = store.load().orElse(null);
        if (saved != null && saved.log() != null) {
            return saved;
        }
        if (saved == null && startupLookback.isZero()) {
            return new Checkpoint(jdbc.queryForObject(COUNT, Long.class), null, now, null, Map.of());
        }
        Instant since = saved == null ? now.minus(startupLookback) : saved.since();
        // Only on first deployment with lookback or an upgrade from a time
        // cursor. Stream just the times to locate the first row to replay.
        long offset = jdbc.query(TIMES, rows -> {
            long before = 0;
            while (rows.next() && LogSettings.instant(rows.getBigDecimal("written")).isBefore(since)) {
                before++;
            }
            return before;
        });
        return new Checkpoint(offset, null, since, null, Map.of());
    }

    private Page read(JdbcTemplate jdbc, Checkpoint start, Instant serverStart) {
        boolean overlap = start.position() > 0;
        // Verify the anchor in the same read as the next page so rotation
        // between two queries cannot silently skip the new table's first rows.
        return jdbc.query(READ, rows -> {
            Page page = new Page(start, serverStart);
            if (overlap) {
                if (!rows.next()) {
                    page.matches = false;
                    return page;
                }
                page.last = row(rows, serverStart).id();
                if (start.lastRow() != null && !start.lastRow().equals(page.last)) {
                    page.matches = false;
                    return page;
                }
            }
            int watched = 0;
            while (watched < batchSize && rows.next()) {
                LogRow row = row(rows, serverStart);
                if (!row.own()) {
                    watched++;
                }
                page.interpreter.add(row);
                page.count++;
                page.last = row.id();
            }
            page.more = watched == batchSize && rows.next() || page.count >= batchSize + 32;
            return page;
        }, MAX_STATEMENT, overlap ? start.position() - 1 : 0L, batchSize + 32 + (overlap ? 1 : 0));
    }

    private LogRow row(ResultSet rows, Instant serverStart) throws SQLException {
        if (!binding.instance().equals(rows.getString("instance_id"))) {
            throw new IllegalStateException("MySQL identity changed while collecting");
        }
        byte[] bytes = rows.getBytes("argument");
        String text = bytes == null ? "" : new String(bytes, StandardCharsets.UTF_8);
        long thread = rows.getLong("thread_id");
        String id = LogRow.id(rows.getTimestamp("event_time").toInstant(), thread, text.trim());
        id = "mysql-" + Hash.of(16, binding.source(), "|", binding.instance(), "|", id);
        String command = rows.getString("command_type");
        Instant written = LogSettings.instant(rows.getBigDecimal("written"));
        String userHost = rows.getString("user_host");
        boolean own = rows.getBoolean("ours") && isOfReader(userHost, rows.getString("reader"))
                && (serverStart == null || !written.isBefore(serverStart)) && isOwn(command, text);
        return new LogRow(id, written, userHost, thread, own, command, text);
    }

    /**
     * What the session that reads can have logged itself. Its number is not
     * enough to tell: after a restart the server hands out the same ones, and
     * the rows of whoever had it before can still be unread. This session was
     * let in and is still there, so a refusal or an end is never its own.
     */
    private static boolean isOwn(String command, String text) {
        return switch (command) {
            case "Query", "Execute" -> OWN.contains(SqlRedactor.MYSQL.redact(text));
            case "Change user", "Quit" -> false;
            default -> !LogInterpreter.refused(command, text);
        };
    }

    /** @param reader as {@code USER()} gives it, which is the login and the host */
    private static boolean isOfReader(String userHost, String reader) {
        return Account.of(userHost).user().equals(Account.fitting(reader.substring(0, reader.lastIndexOf('@'))));
    }

    private final class Page {
        private final LogInterpreter interpreter;
        private final long start;
        private String last;
        private int count;
        private boolean more;
        private boolean matches = true;

        Page(Checkpoint at, Instant serverStart) {
            interpreter = new LogInterpreter(MySqlGeneralLogCollector.this::newEvent, at.openLogins(), serverStart);
            start = at.position();
            last = at.lastRow();
        }
    }

    private List<AuditEvent> finish(Page page, LogSettings settings, LogState state, boolean rotated) {
        List<AuditEvent> events = page.interpreter.events();
        if (rotated || state.isNewsAfter(settled.log())) {
            String description = (rotated ? "Log replaced or truncated. " : "") + state.settings();
            if (!state.recording() || rotated) {
                log.error("MySQL audit coverage interrupted. {}", description);
            } else {
                log.info("MySQL audit settings changed. {}", description);
            }
            String id = Hash.of(16, binding.source(), "|", binding.instance(), "|",
                    resourceName, "|", settled.since().toString(), "|", description);
            events.add(newEvent().eventId("mysql-state-" + id)
                    .timestamp(settings.now()).type(EventType.PERMISSION_CHANGE)
                    .userId(state.changedAfter(settled.log()) ? Account.fitting(settings.changedBy()) : Account.UNKNOWN)
                    .action(StatementClassifier.AUDIT_CONFIG_CHANGE).query(description).build());
        }
        behind = page.more;
        collected = new Checkpoint(page.start + page.count, page.last,
                behind ? settled.since() : settings.now(), state, page.interpreter.openLogins());
        return List.copyOf(events);
    }

    @Override
    public void commit() {
        if (pending != null) {
            store.save(collected);
            settled = collected;
            pending = null;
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
