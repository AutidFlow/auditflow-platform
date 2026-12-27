package com.auditflow.agent.collector;

import java.time.Instant;

/**
 * One row of {@code mysql.general_log}.
 *
 * @param id       see {@link #id}
 * @param time     when it was written
 * @param userHost who wrote it: see {@link Account}
 * @param threadId the session
 * @param own      whether it is one of the agent's own statements, sent over the connection that reads it now
 * @param command  {@code Query}, {@code Connect} and so on
 * @param text     the statement, or what the server has to say about a login
 * @param cut      whether the statement went on after {@code text}, and what the rest can do
 * @param zoned    whether all of it, as MySQL has it, can set a time zone
 * @param defines  whether one that was cut off can define a routine, trigger or event, if {@code zoned}
 */
record LogRow(String id, Instant time, String userHost, long threadId, boolean own, String command, String text,
              Cut cut, boolean zoned, boolean defines) {

    /** What MySQL says of a statement that is longer than the collector reads. It looks at all that the log has of it. */
    enum Cut {
        /** The collector has all of it. */
        NO,
        /** It does not name {@code sql_log_off}. */
        HARMLESS,
        /** It does. */
        SILENCING,
        /** Not even the log has all of it. */
        UNKNOWN,
        /** One of these two, and it can define a routine, trigger or event. */
        LASTING
    }

    /**
     * The id of the event a row becomes, and how a row is recognised when it
     * is read again. The same row has to have the same id for ever: that is
     * what makes it harmless to send an event twice, and it has to hold
     * across an upgrade too.
     *
     * @param eventTime {@code event_time} as the driver reads it, whether or not that is the right time
     */
    static String id(Instant eventTime, long threadId, String text) {
        return "mysql-" + Hash.of(16, eventTime + "|" + threadId + "|", text);
    }
}
