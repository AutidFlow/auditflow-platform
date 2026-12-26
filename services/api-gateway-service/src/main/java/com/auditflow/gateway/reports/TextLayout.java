package com.auditflow.gateway.reports;

import com.auditflow.common.controls.ControlCatalogue.Framework;
import com.auditflow.gateway.api.ReportSummary;
import com.auditflow.gateway.reports.EvidenceReports.Line;

import java.io.IOException;
import java.io.Writer;
import java.time.temporal.ChronoUnit;

/** For reading and for printing. Ends with a line that says so, so half a report cannot pass for one. */
final class TextLayout implements EvidenceReports.Layout {

    private final Writer out;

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
        out.write("\nEND OF REPORT, " + events + " events\n");
    }

    /** What a source sent cannot start a line of its own, or a column. */
    private void column(String value) throws IOException {
        out.write(" | ");
        out.write(value == null || value.isBlank() ? "-" : value.replaceAll("[\\p{Cntrl}|]", " "));
    }
}
