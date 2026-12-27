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
 * @param silentRun when the server started on which a session can have left the log, {@link Instant#EPOCH} when that is
 *                  not known; null when none did. Only the end of that run is sure to end the session
 * @param lasting   whether a routine, trigger or event can take sessions out of the log. A restart does not remove it.
 *                  Null when nobody has looked at the rows before the first one that was read
 * @param zonedRun  like {@code silentRun}, the run of the server on which a session can have set its time zone
 * @param zonedLasting like {@code lasting}, whether a routine, trigger or event can set the time zone of a session
 */
record LogState(boolean recording, String settings, Instant changedAt, Instant startedAt, Instant silentRun,
                Boolean lasting, Instant zonedRun, Boolean zonedLasting) {

    /**
     * @param known     the run that was saved, or null
     * @param seen      whether it happened again, on this run
     * @param startedAt when the server started that is asked now, null when it does not say
     */
    static Instant run(Instant known, boolean seen, Instant startedAt) {
        if (seen) {
            return startedAt == null ? Instant.EPOCH : startedAt;
        }
        if (known == null || startedAt == null || known.equals(startedAt)) {
            return known;
        }
        return known.equals(Instant.EPOCH) ? startedAt : null;
    }

    /** Whether a session can have a time zone of its own. */
    boolean zoned() {
        return zonedRun != null || Boolean.TRUE.equals(zonedLasting);
    }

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
