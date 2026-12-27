package com.auditflow.agent.collector;

import java.time.Instant;

/**
 * Whether the server writes its log where the agent reads it. Somebody who
 * switches the log off is exactly who you want to hear about, so a change of
 * this is an event of its own.
 *
 * @param recording whether it is certain that what the sessions do ends up in the log
 * @param settings  the settings that decide it, for people to read
 * @param changedAt when somebody last set one of them on the running server, null when nobody did or it is not known.
 *                  This gives away a log that was off and on again between two polls
 * @param startedAt when the server started, null when it is not known. A restart forgets {@code changedAt}.
 *                  The last release did not save this
 * @param traces    of sessions that can have left the log or set a time zone. Null when nobody has looked at the rows
 *                  before the first one that was read
 */
record LogState(boolean recording, String settings, Instant changedAt, Instant startedAt, Traces traces) {

    /** @param before what was reported last, or null when nothing ever was */
    boolean isNewsAfter(LogState before) {
        if (before == null) {
            return !recording;
        }
        if (!before.recording) {
            return recording || !settings.equals(before.settings) || changedAfter(before);
        }
        return !recording || !settings.equals(before.settings) || changedAfter(before);
    }

    /** @param before what the last page ended with */
    boolean continues(LogState before) {
        return before.recording && !changedAfter(before) && startedAt != null && startedAt.equals(before.startedAt);
    }

    boolean changedAfter(LogState before) {
        return changedAt != null && (before == null || !changedAt.equals(before.changedAt));
    }
}
