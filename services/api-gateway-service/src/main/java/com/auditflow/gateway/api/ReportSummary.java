package com.auditflow.gateway.api;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * What a framework's report contains, as numbers: the events in the window
 * that are evidence for the framework, by its controls, by risk and by
 * type.
 *
 * @param events   an event that is evidence for two controls counts once here
 * @param controls every control of the framework, also those with no evidence, which
 *                 are the ones an auditor will ask about
 * @param coverage whether the period was fully collected; unless it was, no evidence does not mean no activity
 */
public record ReportSummary(String framework, String title, Instant from, Instant to, long events,
                            List<ControlCount> controls, Map<String, Long> byRisk, Map<String, Long> byType,
                            ReportCoverage coverage) {

    /** @param title null for a control that only older events refer to */
    public record ControlCount(String id, String title, long events) {
    }
}
