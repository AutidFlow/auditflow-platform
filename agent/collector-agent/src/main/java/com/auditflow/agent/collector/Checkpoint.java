package com.auditflow.agent.collector;

import java.time.Instant;
import java.util.Map;

/**
 * How far the log has been read, and delivered.
 *
 * <p>The position is a number of rows and not a time. MySQL stores
 * {@code event_time} in the time zone of the session that writes the row, and
 * any session can choose its own: rows that say they are twelve hours old
 * would never be looked at. The order in the table cannot be chosen.
 *
 * @param position how many rows are settled, counted from the start of the table
 * @param lastRow  the id of the last of them, which shows whether it still is the same table; null when not known
 * @param since    by the clock of the database, a time that every row after them was written after
 * @param log      what was last reported about the log itself; null when nothing was
 * @param openLogins by session, the logins before the position whose outcome is still to come
 */
record Checkpoint(long position, String lastRow, Instant since, LogState log, Map<Long, OpenLogin> openLogins) {

    Checkpoint {
        // Files from before there were any do not have this
        openLogins = openLogins == null ? Map.of() : Map.copyOf(openLogins);
    }
}
