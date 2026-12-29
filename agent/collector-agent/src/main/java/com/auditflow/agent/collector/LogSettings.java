package com.auditflow.agent.collector;

import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

/**
 * What the server says about its own logging. Every account may ask this.
 *
 * @param now       by the clock of the server
 * @param toTable   whether it says that it logs to {@code mysql.general_log}
 * @param silent    whether new sessions are left out of the log, which is what {@code sql_log_off} does
 * @param text      the settings, for people to read
 * @param startedAt when the server started; null when it does not say
 * @param changedAt when somebody last set one of them on the running server; null when nobody did, or it does not say
 * @param changedBy who that was
 */
record LogSettings(Instant now, boolean toTable, boolean silent, String text, Instant startedAt, Instant changedAt,
                   String changedBy) {

    static final String SETTINGS = """
            SELECT @@global.general_log, @@global.log_output, @@global.sql_log_off, UNIX_TIMESTAMP(NOW(6))""";
    static final String START = """
            SELECT UNIX_TIMESTAMP() - CAST(VARIABLE_VALUE AS SIGNED) FROM performance_schema.global_status
            WHERE VARIABLE_NAME = 'Uptime'""";
    static final String LAST_CHANGE = """
            SELECT UNIX_TIMESTAMP(set_time), set_user FROM performance_schema.variables_info
            WHERE variable_name IN ('general_log', 'general_log_file', 'log_output', 'log_raw', 'sql_log_off')
            AND set_time IS NOT NULL ORDER BY set_time DESC LIMIT 1""";

    private record Change(Instant at, String by) {
    }

    static LogSettings of(JdbcTemplate jdbc) {
        Change change = lastChange(jdbc);
        Instant startedAt = startedAt(jdbc);
        return jdbc.queryForObject(SETTINGS, (row, number) -> {
            boolean on = row.getBoolean(1);
            String output = row.getString(2);
            boolean silent = row.getBoolean(3);
            return new LogSettings(instant(row.getBigDecimal(4)), on && output.contains("TABLE"), silent,
                    "general_log = " + (on ? "ON" : "OFF") + ", log_output = " + output
                            + (silent ? ", sql_log_off = ON" : ""),
                    startedAt, change.at, change.by);
        });
    }

    private static Instant startedAt(JdbcTemplate jdbc) {
        try {
            return instant(jdbc.queryForObject(START, BigDecimal.class));
        } catch (DataAccessException e) {
            return null;
        }
    }

    private static Change lastChange(JdbcTemplate jdbc) {
        try {
            List<Change> changes = jdbc.query(LAST_CHANGE,
                    (row, number) -> new Change(instant(row.getBigDecimal(1)), row.getString(2)));
            return changes.isEmpty() ? new Change(null, null) : changes.get(0);
        } catch (DataAccessException e) {
            // before MySQL 8 there is no such table
            return new Change(null, null);
        }
    }

    /** @param seconds as {@code UNIX_TIMESTAMP()} gives them, which does not depend on anybody's time zone */
    static Instant instant(BigDecimal seconds) {
        return Instant.ofEpochSecond(seconds.longValue(), seconds.remainder(BigDecimal.ONE).movePointRight(9).longValue());
    }
}
