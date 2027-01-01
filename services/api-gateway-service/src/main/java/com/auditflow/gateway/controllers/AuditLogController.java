package com.auditflow.gateway.controllers;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.enums.RiskLevel;
import com.auditflow.gateway.api.AuditLogDetail;
import com.auditflow.gateway.api.AuditLogRow;
import com.auditflow.gateway.data.AlertHistoryRepository;
import com.auditflow.gateway.data.AuditLogRepository;
import com.auditflow.gateway.data.AuditLogRepository.AuditLogFilter;
import com.auditflow.gateway.data.AuditLogRepository.RecordedEvent;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * A customer's audit events, newest first.
 *
 * <pre>GET /api/v1/audit-logs?type=AUTH_EVENT&amp;riskLevel=HIGH&amp;userId=boris&amp;anomalous=true&amp;q=login&amp;from=...&amp;to=...&amp;limit=50</pre>
 *
 * For the page after this one, repeat the request with {@code olderThan}
 * set to the {@code eventId} of the last row. There are no page numbers:
 * the database would have to walk past every row before the page, and new
 * events would shift rows from one page to the next.
 */
@RestController
@RequestMapping("/api/v1/audit-logs")
public class AuditLogController {

    static final int MAX_QUERY_LENGTH = 100;

    /** A text search cannot use an index, so without a start it only goes back this far. */
    static final Duration SEARCH_DEFAULT_WINDOW = Duration.ofDays(90);

    private final AuditLogRepository repository;
    private final AlertHistoryRepository alerts;
    private final RequestScope scope;

    public AuditLogController(AuditLogRepository repository, AlertHistoryRepository alerts, RequestScope scope) {
        this.repository = repository;
        this.alerts = alerts;
        this.scope = scope;
    }

    @GetMapping
    public List<AuditLogRow> list(HttpServletRequest request,
                                  @RequestParam(name = "type", required = false) String type,
                                  @RequestParam(name = "riskLevel", required = false) String riskLevel,
                                  @RequestParam(name = "userId", required = false) String userId,
                                  @RequestParam(name = "anomalous", required = false) Boolean anomalous,
                                  @RequestParam(name = "q", required = false) String q,
                                  @RequestParam(name = "from", required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
                                  @RequestParam(name = "to", required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to,
                                  @RequestParam(name = "olderThan", required = false) String olderThan,
                                  @RequestParam(name = "limit", required = false) Integer limit) {
        TimeWindow.requireOrder(from, to);
        String needle = Params.text("q", q, MAX_QUERY_LENGTH);
        Instant start = needle != null && from == null
                ? (to != null ? to : Instant.now()).minus(SEARCH_DEFAULT_WINDOW) : from;
        AuditLogFilter filter = new AuditLogFilter(
                Params.oneOf("type", type, EventType.values()),
                Params.oneOf("riskLevel", riskLevel, RiskLevel.values()),
                Params.text("userId", userId, 64), anomalous, needle, start, to);
        int rows = Params.limit(limit);
        return repository.find(scope.customerId(request), filter, Params.text("olderThan", olderThan, 64), rows);
    }

    @GetMapping("/{eventId}")
    public AuditLogDetail get(HttpServletRequest request, @PathVariable("eventId") String eventId) {
        String customerId = scope.customerId(request);
        RecordedEvent event = repository.findOne(customerId, eventId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "no such event"));
        return new AuditLogDetail(event.row(), event.context(), alerts.findForEvent(customerId, eventId).stream()
                .filter(alert -> alert.references(event.context())).toList());
    }
}
