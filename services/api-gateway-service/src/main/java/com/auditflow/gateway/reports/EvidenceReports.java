package com.auditflow.gateway.reports;

import com.auditflow.common.controls.ControlCatalogue.Control;
import com.auditflow.common.controls.ControlCatalogue.Framework;
import com.auditflow.common.model.ComplianceControl;
import com.auditflow.gateway.api.ReportCoverage;
import com.auditflow.gateway.api.ReportSummary;
import com.auditflow.gateway.api.ReportSummary.ControlCount;
import com.auditflow.gateway.data.AccessLog;
import com.auditflow.gateway.data.EventCounts;
import com.auditflow.gateway.data.EventCounts.Dimension;
import com.auditflow.gateway.data.HeavyWork;
import com.auditflow.gateway.data.HeavyWork.Place;
import com.auditflow.gateway.data.TenantJdbc;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.ResultSetExtractor;
import org.springframework.stereotype.Component;

import java.io.BufferedWriter;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * What a customer hands their auditor: every event in a period that is
 * evidence for one framework, under the numbers per control.
 *
 * <p>A report can be any length. It is written while it is read, a
 * thousand events at a time, so ten events and ten million take the same
 * memory. The numbers and the coverage at the top and the lines below come
 * from one snapshot and agree even while events keep arriving. If they do
 * not, the report breaks off instead of ending. It does so too when it has
 * taken longer than {@code audit.database.report-timeout}, because it holds a
 * connection and a place that others wait for, however slowly it is read.
 *
 * <p>Each line names the object in the evidence bucket that holds the
 * original and the SHA-256 of the event's own line in it. The bucket is
 * write-once, so a report can be checked against something this service
 * could not have altered.
 */
@Component
public class EvidenceReports {

    public enum Format { TEXT, CSV }

    private static final Logger log = LoggerFactory.getLogger(EvidenceReports.class);

    private final TenantJdbc tenant;
    private final HeavyWork heavy;
    private final AccessLog accessLog;
    private final Duration longest;

    public EvidenceReports(TenantJdbc tenant, HeavyWork heavy, AccessLog accessLog,
                           @Value("${audit.database.report-timeout:10m}") Duration longest) {
        if (longest.isNegative() || longest.isZero()) {
            throw new IllegalArgumentException("audit.database.report-timeout must be longer than 0");
        }
        this.tenant = tenant;
        this.heavy = heavy;
        this.accessLog = accessLog;
        this.longest = longest;
    }

    /** The numbers at the top of the report, without the report. */
    public ReportSummary summary(String customerId, Framework framework, Instant from, Instant to) {
        return heavy.lookUp(customerId, place -> tenant.read(customerId, place, jdbc -> summarise(jdbc, customerId, framework, from, to)));
    }

    /**
     * Writes the report to what {@code destination} opens, and leaves that
     * open. Recorded in the customer's access log before anything is read.
     *
     * @throws IOException when the destination does; the report is then cut short, as it
     *                     is after any other exception, and does not have its end
     */
    public void write(String customerId, Framework framework, Instant from, Instant to, Format format,
                      Destination destination) throws IOException {
        try {
            heavy.run(customerId, "a report", longest, place ->
                tenant.read(customerId, place, jdbc -> {
                    accessLog.downloaded(customerId, framework.id(),
                            Map.of("from", from.toString(), "to", to.toString(), "format", format.name()));
                    ReportSummary summary = summarise(jdbc, customerId, framework, from, to);
                    try {
                        Writer writer = new BufferedWriter(new OutputStreamWriter(
                                inTime(place, destination.open(summary.coverage().status())), StandardCharsets.UTF_8), 32 * 1024);
                        Layout layout = format == Format.CSV ? new CsvLayout(writer) : new TextLayout(writer);
                        layout.start(customerId, framework, summary);
                        Map<String, Long> byControl = new HashMap<>();
                        long events = lines(jdbc, customerId, framework, from, to, layout, byControl);
                        summary.controls().forEach(control -> byControl.merge(control.id(), -control.events(), Long::sum));
                        long disagree = byControl.values().stream().filter(difference -> difference != 0).count();
                        if (events != summary.events() || disagree > 0) {
                            log.error("{} report for {} from {} to {}: {} events, but the counts say {}; controls that disagree: {}",
                                    framework.id(), customerId, from, to, events, summary.events(), disagree);
                            throw new IllegalStateException("a report's lines disagree with its totals");
                        }
                        layout.end(events);
                        writer.flush();
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                    return null;
                }));
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    /** The database is not asked while a thousand events are written, and that can take a reader any time it likes. */
    private static OutputStream inTime(Place place, OutputStream out) {
        return new FilterOutputStream(out) {
            @Override
            public void write(byte[] bytes, int offset, int length) throws IOException {
                place.requireTime();
                out.write(bytes, offset, length);
            }
        };
    }

    /** Adds what it writes to {@code byControl}, the way {@code audit_event_dimensions()} counts it. */
    private static long lines(JdbcOperations jdbc, String customerId, Framework framework, Instant from, Instant to,
                              Layout layout, Map<String, Long> byControl) {
        TenantJdbc.inOrderOfTheIndex(jdbc);
        // "SOC2:CC6.1,HIPAA:164.312(d)": a framework is at the start or after a comma
        Long events = jdbc.query(TenantJdbc.cursor("""
                        SELECT occurred_at, event_id, event_type, action, user_id, resource, ip_address,
                               risk_level, anomalous, controls, evidence_key, evidence_sha256, source_id
                        FROM audit_events
                        WHERE customer_id = ? AND occurred_at >= ? AND occurred_at < ?
                          AND (controls LIKE ? OR controls LIKE ?)
                        ORDER BY occurred_at, event_id""",
                        customerId, Timestamp.from(EventCounts.windowBound(from)), Timestamp.from(EventCounts.windowBound(to)),
                        framework.id() + ":%", "%," + framework.id() + ":%"),
                (ResultSetExtractor<Long>) rs -> {
                    long n = 0;
                    String prefix = framework.id() + ":";
                    while (rs.next()) {
                        // unlike the line, the counter takes repeated and malformed references as they are
                        for (String reference : rs.getString("controls").split(",")) {
                            String control = reference.trim();
                            if (control.startsWith(prefix)) {
                                byControl.merge(control.substring(prefix.length()), 1L, Long::sum);
                            }
                        }
                        List<String> controls = ComplianceControl.split(rs.getString("controls")).stream()
                                .filter(control -> control.framework().equals(framework.id()))
                                .map(ComplianceControl::controlId).distinct().toList();
                        try {
                            layout.line(new Line(rs.getTimestamp("occurred_at").toInstant(), rs.getString("event_id"),
                                    rs.getString("event_type"), rs.getString("action"), rs.getString("user_id"),
                                    rs.getString("resource"), rs.getString("ip_address"), rs.getString("risk_level"),
                                    rs.getBoolean("anomalous"), controls,
                                    rs.getString("evidence_key"), rs.getString("evidence_sha256"), rs.getString("source_id")));
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        }
                        n++;
                    }
                    return n;
                });
        return events == null ? 0 : events;
    }

    private static ReportSummary summarise(JdbcOperations jdbc, String customerId, Framework framework,
                                           Instant from, Instant to) {
        EventCounts counts = EventCounts.of(jdbc, customerId, from, to);
        Map<String, Long> byControl = of(framework, counts.by(Dimension.CONTROL));
        Map<String, Long> byRisk = of(framework, counts.by(Dimension.FRAMEWORK_RISK));
        List<ControlCount> controls = new ArrayList<>();
        for (Control control : framework.controls()) {
            Long events = byControl.remove(control.id());
            controls.add(new ControlCount(control.id(), control.title(), events == null ? 0 : events));
        }
        byControl.forEach((id, events) -> controls.add(new ControlCount(id, null, events)));
        return new ReportSummary(framework.id(), framework.title(), from, to,
                byRisk.values().stream().mapToLong(Long::longValue).sum(),
                controls, byRisk, of(framework, counts.by(Dimension.FRAMEWORK_TYPE)),
                Coverage.of(jdbc, customerId, from, to));
    }

    /** From {@code SOC2:HIGH -> 3, HIPAA:HIGH -> 2} to {@code HIGH -> 3}. */
    private static Map<String, Long> of(Framework framework, Map<String, Long> counts) {
        String prefix = framework.id() + ":";
        Map<String, Long> own = new LinkedHashMap<>();
        counts.forEach((name, n) -> {
            if (name.startsWith(prefix)) {
                own.put(name.substring(prefix.length()), n);
            }
        });
        return own;
    }

    record Line(Instant at, String eventId, String type, String action, String user, String resource, String ipAddress,
                String risk, boolean anomalous, List<String> controls, String evidenceKey, String evidenceSha256,
                String sourceId) {
    }

    /** Where a report goes. Its name can depend on what the report is able to claim. */
    public interface Destination {

        OutputStream open(ReportCoverage.Status coverage) throws IOException;
    }

    /** One way of putting a report on paper. */
    interface Layout {

        void start(String customerId, Framework framework, ReportSummary summary) throws IOException;

        void line(Line line) throws IOException;

        void end(long events) throws IOException;
    }
}
