package com.auditflow.gateway.reports;

import com.auditflow.common.controls.ControlCatalogue.Framework;
import com.auditflow.gateway.api.ReportCoverage;
import com.auditflow.gateway.api.ReportSummary;
import com.auditflow.gateway.reports.EvidenceReports.Line;

import java.io.IOException;
import java.io.Writer;
import java.util.List;
import java.util.regex.Pattern;

/**
 * For a spreadsheet or a script (RFC 4180): a header, one line for the
 * coverage of the period and one line per event, oldest first. So a period
 * without events has one line, which says whether that proves anything.
 *
 * <p>{@code record} is {@code coverage} or {@code event}. Both have the
 * {@code coverage_status}. The columns before it belong to events and the
 * ones after it to the coverage, and are empty in the other line.
 * {@code pending} and {@code lost} are upper bounds, as in {@link ReportCoverage}.
 */
final class CsvLayout implements EvidenceReports.Layout {

    // Match the browser export in frontend/src/util/csv.ts, including JavaScript whitespace.
    private static final Pattern FORMULA = Pattern.compile("[\\t\\r\\n]|[\\s\\p{Z}\uFEFF]*[=+@＝＋－＠-]");

    /** A spreadsheet cuts a cell after 32,767 characters. {@code gap_count} has the number of all gaps. */
    private static final int LISTED_GAPS = 100;

    private final Writer out;
    private String coverage;

    CsvLayout(Writer out) {
        this.out = out;
    }

    @Override
    public void start(String customerId, Framework framework, ReportSummary summary) throws IOException {
        row("record", "occurred_at", "event_id", "type", "action", "user_id", "resource", "ip_address",
                "risk", "anomalous", "controls", "evidence_key", "evidence_sha256", "source_id", "coverage_status",
                "confirmed_through", "gap_count", "gaps", "set_aside", "set_aside_undated", "pending", "lost",
                "conflicts", "conflicts_undated", "expired_before", "interruptions");
        ReportCoverage found = summary.coverage();
        coverage = found.status().name();
        row("coverage", null, null, null, null, null, null, null, null, null, null, null, null, null, coverage,
                text(found.confirmedThrough()), text(found.gapCount()), gaps(found),
                text(found.setAside()), text(found.setAsideUndated()), text(found.pendingCount()), text(found.lostCount()),
                text(found.conflictCount()), text(found.conflictsUndated()), text(found.expiredBefore()), interruptions(found));
    }

    private static String gaps(ReportCoverage found) {
        List<String> gaps = found.sources().stream().flatMap(source -> source.gaps().stream().map(gap ->
                source.sourceId() + " from " + gap.from() + " to " + gap.to() + ": " + Reasons.inWords(gap.reason())))
                .limit(LISTED_GAPS).toList();
        return list(gaps, found.gapCount());
    }

    private static String interruptions(ReportCoverage found) {
        return list(found.interruptions().stream().map(interruption ->
                "any time up to " + interruption.to() + ": " + Reasons.inWords(interruption.reason())).toList(), found.interruptionCount());
    }

    private static String list(List<String> listed, int count) {
        String more = count > listed.size() ? "; and " + (count - listed.size()) + " more" : "";
        return String.join("; ", listed) + more;
    }

    private static String text(Object value) {
        return value == null ? null : value.toString();
    }

    @Override
    public void line(Line line) throws IOException {
        row("event", line.at().toString(), line.eventId(), line.type(), line.action(), line.user(), line.resource(),
                line.ipAddress(), line.risk(), Boolean.toString(line.anomalous()), String.join(" ", line.controls()),
                line.evidenceKey(), line.evidenceSha256(), line.sourceId(), coverage,
                null, null, null, null, null, null, null, null, null, null, null);
    }

    @Override
    public void end(long events) {
        // a download that breaks off fails as a download; a spreadsheet has no room for a last word
    }

    private void row(String... values) throws IOException {
        for (int i = 0; i < values.length; i++) {
            if (i > 0) {
                out.write(',');
            }
            out.write(cell(values[i]));
        }
        out.write("\r\n");
    }

    static String cell(String value) {
        if (value == null) {
            return "";
        }
        // A spreadsheet runs a cell that starts like a formula, and these
        // values were chosen by whoever sent the event.
        String safe = FORMULA.matcher(value).lookingAt() ? "'" + value : value;
        return safe.matches("(?s).*[\",\r\n].*") ? '"' + safe.replace("\"", "\"\"") + '"' : safe;
    }
}
