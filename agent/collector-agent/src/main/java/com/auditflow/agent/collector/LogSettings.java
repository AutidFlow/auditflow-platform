package com.auditflow.agent.collector;

import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

/**
 * What the server says about its own logging. Every account may ask this.
 *
 * @param now       by the clock of the server, before it was asked for the rest: what changes later shows next time
 * @param toTable   whether it says that it logs to {@code mysql.general_log}
 * @param silent    whether sessions can be left out of the log, which is what {@code sql_log_off} does. A session
 *                  keeps what was set when it connected, so only a restart undoes a change of it
 * @param text      the settings, for people to read
 * @param startedAt when the server started, and with that forgot every earlier change; null when it does not say
 *                  what was changed since
 * @param changedAt when somebody last set one of them on the running server; null when nobody did, or it does not say
 * @param changedBy who that was
 */
record LogSettings(Instant now, boolean toTable, boolean silent, String text, Instant startedAt, Instant changedAt,
                   String changedBy) {

    static final String CLOCK = "SELECT UNIX_TIMESTAMP(NOW(6))";
    static final String SETTINGS = "SELECT @@global.general_log, @@global.log_output, @@global.sql_log_off";
    /** The uptime is the clock minus a fixed time, so this is the same after the clock was corrected. */
    static final String START = """
            SELECT UNIX_TIMESTAMP() - CAST(VARIABLE_VALUE AS SIGNED), EXISTS (
                SELECT 1 FROM performance_schema.variables_info
                WHERE variable_name = 'sql_log_off' AND variable_source = 'DYNAMIC')
            FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Uptime'""";
    static final String LAST_CHANGE = """
            SELECT UNIX_TIMESTAMP(set_time), set_user FROM performance_schema.variables_info
            WHERE variable_name IN ('general_log', 'general_log_file', 'log_output', 'log_raw', 'sql_log_off')
            AND set_time IS NOT NULL ORDER BY set_time DESC LIMIT 1""";

    /** @param silenced whether somebody set {@code sql_log_off}, for new sessions or, on MySQL 9, for one that was there */
    private record History(Instant startedAt, boolean silenced, Instant changedAt, String changedBy) {
    }

    static LogSettings of(JdbcTemplate jdbc) {
        Instant now = clock(jdbc);
        History history = history(jdbc);
        return jdbc.queryForObject(SETTINGS, (row, number) -> {
            boolean on = row.getBoolean(1);
            String output = row.getString(2);
            boolean silent = row.getBoolean(3);
            return new LogSettings(now, on && output.contains("TABLE"), silent || history.silenced,
                    "general_log = " + (on ? "ON" : "OFF") + ", log_output = " + output
                            + (silent ? ", sql_log_off = ON" : "")
                            + (history.silenced ? ", sql_log_off was set since the server started" : "")
                            + (history.startedAt == null ? ", earlier changes are unknown" : ""),
                    history.startedAt, history.changedAt, history.changedBy);
        });
    }

    private static History history(JdbcTemplate jdbc) {
        try {
            History start = jdbc.queryForObject(START,
                    (row, number) -> new History(instant(row.getBigDecimal(1)), row.getBoolean(2), null, null));
            List<History> changes = jdbc.query(LAST_CHANGE, (row, number) -> new History(start.startedAt, start.silenced,
                    instant(row.getBigDecimal(1)), row.getString(2)));
            return changes.isEmpty() ? start : changes.get(0);
        } catch (DataAccessException e) {
            // before MySQL 8 there is no such table
            return new History(null, false, null, null);
        }
    }

    static Instant clock(JdbcTemplate jdbc) {
        return instant(jdbc.queryForObject(CLOCK, BigDecimal.class));
    }

    /** @param seconds as {@code UNIX_TIMESTAMP()} gives them, which does not depend on anybody's time zone */
    static Instant instant(BigDecimal seconds) {
        return Instant.ofEpochSecond(seconds.longValue(), seconds.remainder(BigDecimal.ONE).movePointRight(9).longValue());
    }
}
