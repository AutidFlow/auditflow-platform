package com.auditflow.common.schema;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Ends the transaction of another copy that stood still while it sent a statement.
 *
 * <p>PostgreSQL ends a session that sends no next statement, or that takes nothing of an answer. {@link RuntimeGuard}
 * sets both limits. But it waits for the rest of a statement without any limit, and what the transaction has
 * locked stays locked. The other copies have the same login, so they see that and may end it. They look for it on a
 * thread of its own, because other scheduled work can wait for the same locks.
 */
public final class StalledSessions implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(StalledSessions.class);

    private static final String END = """
            SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
             WHERE usename = session_user AND datname = current_database() AND pid <> pg_backend_pid()
               AND state = 'active' AND wait_event = 'ClientRead' AND xact_start IS NOT NULL
               AND state_change < clock_timestamp() - interval '10 seconds'
            """;

    private final JdbcTemplate jdbc;
    private final ScheduledExecutorService thread = Executors.newSingleThreadScheduledExecutor(work -> {
        Thread created = new Thread(work, "stalled-sessions");
        created.setDaemon(true);
        return created;
    });

    /** Looks for them every five seconds until it is closed. */
    public StalledSessions(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
        thread.scheduleWithFixedDelay(this::end, 5, 5, TimeUnit.SECONDS);
    }

    @Override
    public void close() {
        thread.shutdownNow();
    }

    private void end() {
        try {
            int ended = jdbc.queryForObject(END, Integer.class);
            if (ended > 0) {
                log.warn("Ended {} database session(s) that stood still in the middle of a statement", ended);
            }
        } catch (RuntimeException e) {
            log.warn("Sessions that stand still not looked for: {}", e.getClass().getSimpleName());
        }
    }
}
