package com.auditflow.gateway.reports;

import com.auditflow.common.controls.ControlCatalogue.Framework;
import com.auditflow.gateway.api.ReportCoverage;
import com.auditflow.gateway.api.ReportCoverage.Gap;
import com.auditflow.gateway.api.ReportCoverage.Interruption;
import com.auditflow.gateway.api.ReportCoverage.Source;
import com.auditflow.gateway.api.ReportCoverage.Status;
import com.auditflow.gateway.api.ReportSummary;
import com.auditflow.gateway.reports.EvidenceReports.Line;

import java.io.IOException;
import java.io.Writer;
import java.time.temporal.ChronoUnit;

/** For reading and for printing. Ends with a line that says so, so half a report cannot pass for one. */
final class TextLayout implements EvidenceReports.Layout {

    private final Writer out;
    private Status coverage;

    TextLayout(Writer out) {
        this.out = out;
    }

    @Override
    public void start(String customerId, Framework framework, ReportSummary summary) throws IOException {
        out.write("""
                %s Evidence Report
                %s

                Customer: %s
                Period: %s - %s
                Events: %d

                """.formatted(framework.title(), framework.source(), customerId,
                summary.from(), summary.to(), summary.events()));
        for (ReportSummary.ControlCount control : summary.controls()) {
            out.write("%-24s %12d  %s%n".formatted(control.id(), control.events(),
                    control.title() == null ? "(no longer in the catalogue)" : control.title()).replace("\r\n", "\n"));
        }
        coverage(summary.coverage());
        out.write("""

                One line per event, oldest first. The last column is the object in the evidence
                bucket that holds the original, and the SHA-256 of the event's line in it.

                """);
    }

    @Override
    public void line(Line line) throws IOException {
        out.write(line.at().truncatedTo(ChronoUnit.MILLIS).toString());
        column(line.eventId());
        column(line.type());
        column(line.action());
        column(line.user());
        column(line.resource());
        column(line.ipAddress());
        column("risk=" + (line.risk() == null ? "UNKNOWN" : line.risk()) + (line.anomalous() ? " anomalous" : ""));
        column("controls=" + String.join(",", line.controls()));
        column("source=" + (line.sourceId() == null ? "-" : line.sourceId()));
        column(line.evidenceKey() == null ? null : line.evidenceKey() + "#" + line.evidenceSha256());
        out.write('\n');
    }

    @Override
    public void end(long events) throws IOException {
        out.write("\nCoverage: " + coverage);
        out.write("\nEND OF REPORT, " + events + " events\n");
    }

    private void coverage(ReportCoverage found) throws IOException {
        coverage = found.status();
        row("");
        row("Coverage: " + coverage);
        row(switch (coverage) {
            case COMPLETE -> "Every source active in this period covered all of it, and everything accepted is stored.";
            case UNVERIFIED -> "Nothing proves that this period was fully collected and stored. Activity may be missing.";
            case INCOMPLETE -> "For a reason listed below, activity may be missing from this period or be listed in another one.";
        });
        row("Confirmed through: " + (found.confirmedThrough() == null ? "no part of this period" : found.confirmedThrough()));
        row("Accepted events not stored yet: " + atMost(found.pendingCount()));
        row("Accepted events lost before they were stored: " + atMost(found.lostCount()));
        row("Set aside and not stored: " + found.setAside());
        if (found.setAsideUndated() > 0) {
            row("Set aside without a readable time, possibly from this period: " + found.setAsideUndated());
        }
        row("Left out because another event has the same ID: " + found.conflictCount());
        if (found.conflictsUndated() > 0) {
            row("Left out for the same reason at an unknown time, possibly in this period: " + found.conflictsUndated());
        }
        if (found.expiredBefore() != null) {
            row("Past retention: evidence from before " + found.expiredBefore() + " may have been removed");
        }
        for (Interruption interruption : found.interruptions()) {
            row("Any time up to " + interruption.to() + ": " + Reasons.inWords(interruption.reason()));
        }
        cut("", found.interruptionCount() - found.interruptions().size(), "interruptions");
        row("");
        if (found.sources().isEmpty()) {
            row("No source was enrolled in this period");
        }
        for (Source source : found.sources()) {
            row("Source " + source.sourceId() + " (" + source.kind() + "): " + source.status() + ", " + (source.coveredFrom() == null
                    ? "no part of this period is proven"
                    : "covered from " + source.coveredFrom() + " through " + source.coveredThrough()));
            for (Gap gap : source.gaps()) {
                row("  Gap " + gap.from() + " - " + gap.to() + ": " + Reasons.inWords(gap.reason()));
            }
            cut("  ", source.gapCount() - source.gaps().size(), "gaps");
        }
        cut("", found.sourceCount() - found.sources().size(), "sources");
    }

    private static String atMost(long events) {
        return events == 0 ? "0" : "up to " + events;
    }

    private void cut(String indent, int more, String what) throws IOException {
        if (more > 0) {
            row(indent + more + " more " + what + " are not listed");
        }
    }

    private void row(String text) throws IOException {
        out.write(text);
        out.write('\n');
    }

    /** What a source sent cannot start a line of its own, or a column. */
    private void column(String value) throws IOException {
        out.write(" | ");
        out.write(value == null || value.isBlank() ? "-" : value.replaceAll("[\\p{Cntrl}|]", " "));
    }
}
