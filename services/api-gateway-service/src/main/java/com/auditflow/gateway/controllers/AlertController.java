package com.auditflow.gateway.controllers;

import com.auditflow.common.rules.AlertRuleRows;
import com.auditflow.gateway.api.AlertDetail;
import com.auditflow.gateway.api.AlertRow;
import com.auditflow.gateway.data.AlertHistoryRepository;
import com.auditflow.gateway.data.AlertHistoryRepository.AlertFilter;
import com.auditflow.gateway.data.AuditLogRepository;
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

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * A customer's alerts, newest first.
 *
 * <pre>GET /api/v1/alerts?ruleId=...&amp;delivery=FAILED&amp;from=...&amp;to=...&amp;limit=50</pre>
 *
 * For the next page, repeat the request with {@code olderThan} set to the
 * {@code alertId} of the last row.
 */
@RestController
@RequestMapping("/api/v1/alerts")
public class AlertController {

    /** What can have become of an alert; the values of {@code alert_history.delivery}. */
    enum Delivery { PENDING, SENT, PARTIAL, FAILED, SUPPRESSED }

    private final AlertHistoryRepository repository;
    private final AuditLogRepository auditLogs;
    private final RequestScope scope;

    public AlertController(AlertHistoryRepository repository, AuditLogRepository auditLogs, RequestScope scope) {
        this.repository = repository;
        this.auditLogs = auditLogs;
        this.scope = scope;
    }

    @GetMapping
    public List<AlertRow> list(HttpServletRequest request,
                               @RequestParam(name = "ruleId", required = false) String ruleId,
                               @RequestParam(name = "delivery", required = false) String delivery,
                               @RequestParam(name = "from", required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
                               @RequestParam(name = "to", required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to,
                               @RequestParam(name = "olderThan", required = false) String olderThan,
                               @RequestParam(name = "limit", required = false) Integer limit) {
        TimeWindow.requireOrder(from, to);
        AlertFilter filter = new AlertFilter(Params.text("ruleId", ruleId, 64),
                Params.oneOf("delivery", delivery, Delivery.values()), from, to);
        int rows = Params.limit(limit);
        return repository.find(scope.customerId(request), filter, Params.text("olderThan", olderThan, 64), rows);
    }

    @GetMapping("/{alertId}")
    public AlertDetail get(HttpServletRequest request, @PathVariable("alertId") String alertId) {
        String customerId = scope.customerId(request);
        AlertRow alert = repository.findOne(customerId, alertId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "no such alert"));
        List<String> configured = AlertRuleRows.splitChannels(alert.ruleChannels());
        List<String> notified = AlertRuleRows.splitChannels(alert.notifiedChannels());
        List<String> undelivered = new ArrayList<>(configured);
        undelivered.removeAll(notified);
        return new AlertDetail(alert,
                alert.event() == null ? null : auditLogs.findOne(customerId, alert.eventId())
                        .map(RecordedEvent::context).filter(alert::references).orElse(null),
                configured, notified, undelivered);
    }
}
