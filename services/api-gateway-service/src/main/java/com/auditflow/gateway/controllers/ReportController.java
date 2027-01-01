package com.auditflow.gateway.controllers;

import com.auditflow.common.controls.ControlCatalogue;
import com.auditflow.common.controls.ControlCatalogue.Framework;
import com.auditflow.gateway.api.ReportCoverage.Status;
import com.auditflow.gateway.api.ReportFramework;
import com.auditflow.gateway.api.ReportSummary;
import com.auditflow.gateway.controllers.GatewayErrors.CutShort;
import com.auditflow.gateway.reports.EvidenceReports;
import com.auditflow.gateway.reports.EvidenceReports.Format;
import com.auditflow.gateway.security.Roles.Permission;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;

/**
 * Evidence for an auditor, per framework.
 *
 * <pre>GET /api/v1/reports/soc2?format=csv&amp;from=2026-08-01T00:00:00Z&amp;to=2026-09-01T00:00:00Z</pre>
 *
 * The window defaults to the last 30 days and has no limit of its own. The
 * length of a report takes no memory, see {@link EvidenceReports}, but a download
 * that is not complete after {@code audit.database.report-timeout} breaks off.
 */
@RestController
@RequestMapping("/api/v1/reports")
public class ReportController {

    static final Duration DEFAULT_WINDOW = Duration.ofDays(30);

    private final ControlCatalogue catalogue = ControlCatalogue.standard();
    private final EvidenceReports reports;
    private final RequestScope scope;

    public ReportController(EvidenceReports reports, RequestScope scope) {
        this.reports = reports;
        this.scope = scope;
    }

    @GetMapping
    public List<ReportFramework> frameworks() {
        return catalogue.frameworks().stream().map(ReportFramework::of).toList();
    }

    /** The report as numbers, for looking before downloading. */
    @GetMapping("/{framework}/summary")
    public ReportSummary summary(HttpServletRequest request,
                                 @PathVariable("framework") String framework,
                                 @RequestParam(name = "from", required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
                                 @RequestParam(name = "to", required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to) {
        Framework wanted = framework(framework);
        TimeWindow window = TimeWindow.resolve(from, to, DEFAULT_WINDOW, null);
        return reports.summary(scope.customerId(request), wanted, window.from(), window.to());
    }

    @GetMapping("/{framework}")
    public void report(HttpServletRequest request, HttpServletResponse response,
                       @PathVariable("framework") String framework,
                       @RequestParam(name = "format", required = false) String format,
                       @RequestParam(name = "from", required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
                       @RequestParam(name = "to", required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to)
            throws IOException {
        String customerId = scope.requireOwn(request, Permission.EXPORT_REPORTS);
        Framework wanted = framework(framework);
        TimeWindow window = TimeWindow.resolve(from, to, DEFAULT_WINDOW, null);
        boolean csv = Format.CSV.name().equals(Params.oneOf("format", format, Format.values()));

        response.setContentType(csv ? "text/csv" : "text/plain");
        response.setCharacterEncoding("UTF-8");
        try {
            reports.write(customerId, wanted, window.from(), window.to(), csv ? Format.CSV : Format.TEXT,
                    coverage -> {
                        // before anyone opens the file
                        String suffix = !csv ? ".txt" : coverage == Status.COMPLETE ? ".csv"
                                : "-" + coverage.name().toLowerCase(Locale.ROOT) + ".csv";
                        response.setHeader(HttpHeaders.CONTENT_DISPOSITION, attachment(wanted, customerId, window.from(), suffix));
                        return response.getOutputStream();
                    });
        } catch (IOException e) {
            throw e; // the client went away
        } catch (RuntimeException e) {
            if (response.isCommitted()) {
                throw new CutShort(e);
            }
            // nothing has left yet, so this can still become an ordinary error
            response.resetBuffer();
            response.setHeader(HttpHeaders.CONTENT_DISPOSITION, null);
            throw e;
        }
    }

    /** What was asked for is not repeated back; what there is, is. */
    private Framework framework(String id) {
        return catalogue.framework(id).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND,
                "no such report framework (have " + catalogue.frameworks().stream().map(Framework::id).toList() + ")"));
    }

    private static String attachment(Framework framework, String customerId, Instant from, String suffix) {
        // a customer id may hold characters that a file name may not, such as a colon
        String name = "%s-%s-%s%s".formatted(framework.id().toLowerCase(Locale.ROOT),
                customerId.replaceAll("[^A-Za-z0-9._-]", "_"), from.toString().substring(0, 10), suffix);
        return ContentDisposition.attachment().filename(name).build().toString();
    }
}
