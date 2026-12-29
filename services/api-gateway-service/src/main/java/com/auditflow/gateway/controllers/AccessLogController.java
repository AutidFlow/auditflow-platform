package com.auditflow.gateway.controllers;

import com.auditflow.gateway.api.AccessLogEntry;
import com.auditflow.gateway.data.AccessLog;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

/**
 * Who looked at this customer's data from outside, who took a report, and
 * who changed the rules. Newest first; {@code olderThan} is the
 * {@code entryId} of the last row, for the next page.
 */
@RestController
@RequestMapping("/api/v1/access-log")
public class AccessLogController {

    private final AccessLog accessLog;
    private final RequestScope scope;

    public AccessLogController(AccessLog accessLog, RequestScope scope) {
        this.accessLog = accessLog;
        this.scope = scope;
    }

    @GetMapping
    public List<AccessLogEntry> list(HttpServletRequest request,
                                     @RequestParam(name = "olderThan", required = false) UUID olderThan,
                                     @RequestParam(name = "limit", required = false) Integer limit) {
        int rows = Params.limit(limit);
        return accessLog.find(scope.customerId(request), olderThan, rows);
    }
}
