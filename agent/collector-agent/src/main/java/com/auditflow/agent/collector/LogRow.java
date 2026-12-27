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
 * @param cut      whether the statement went on after {@code text}
 */
record LogRow(String id, Instant time, String userHost, long threadId, boolean own, String command, String text,
              boolean cut) {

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
