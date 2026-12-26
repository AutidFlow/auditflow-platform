package com.auditflow.gateway.reports;

import com.auditflow.common.controls.ControlCatalogue.Framework;
import com.auditflow.gateway.api.ReportSummary;
import com.auditflow.gateway.reports.EvidenceReports.Line;

import java.io.IOException;
import java.io.Writer;
import java.util.regex.Pattern;

/** For a spreadsheet or a script: a header row and one row per event (RFC 4180). */
final class CsvLayout implements EvidenceReports.Layout {

    // Match the browser export in frontend/src/util/csv.ts, including JavaScript whitespace.
    private static final Pattern FORMULA = Pattern.compile("[\\t\\r\\n]|[\\s\\p{Z}\uFEFF]*[=+@＝＋－＠-]");

    private final Writer out;
    private String coverage;

    CsvLayout(Writer out) {
        this.out = out;
    }

    @Override
    public void start(String customerId, Framework framework, ReportSummary summary) throws IOException {
        coverage = summary.coverage().status().name();
        row("occurred_at", "event_id", "type", "action", "user_id", "resource", "ip_address",
                "risk", "anomalous", "controls", "evidence_key", "evidence_sha256", "source_id", "coverage_status");
    }

    @Override
    public void line(Line line) throws IOException {
        row(line.at().toString(), line.eventId(), line.type(), line.action(), line.user(), line.resource(),
                line.ipAddress(), line.risk(), Boolean.toString(line.anomalous()), String.join(" ", line.controls()),
                line.evidenceKey(), line.evidenceSha256(), line.sourceId(), coverage);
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
