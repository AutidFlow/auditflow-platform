package com.auditflow.gateway.reports;

import java.util.Map;

/** Why something is missing, in words for whoever reads a file. */
final class Reasons {

    /**
     * The codes are those of {@code source_coverage} and {@code processing_interruptions}.
     * {@code ReportCoverageTest} compares the words with those of the console and the recovery drills.
     */
    private static final Map<String, String> WORDS = Map.of(
            "CHECKPOINT_LOST", "the collector lost its place",
            "LOG_REPLACED", "the database log was replaced",
            "RECORDING_OFF", "the database restarted, or its log was off or could not be checked",
            "EVENTS_REFUSED", "events were refused",
            "LEDGER_BEHIND", "the collector's confirmation is missing here, for example after a backup was restored",
            "TIMES_UNCERTAIN", "some activity may have been recorded with another time than when it happened, and be listed in another period",
            "RECORDS_EXPIRED", "accepted records expired before they were stored",
            "TOPIC_REPLACED", "the queue of accepted records was replaced, perhaps before all of them were stored",
            "OWNER_UNKNOWN", "a record could not be read, and nobody can tell whose it was");

    private Reasons() {
    }

    static String inWords(String code) {
        return WORDS.getOrDefault(code, code);
    }
}
