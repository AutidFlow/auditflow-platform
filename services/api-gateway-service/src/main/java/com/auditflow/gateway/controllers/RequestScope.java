package com.auditflow.gateway.controllers;

import com.auditflow.common.model.Identifiers;
import com.auditflow.common.web.RequestPaths;
import com.auditflow.gateway.data.AccessLog;
import com.auditflow.gateway.security.CurrentCustomer;
import com.auditflow.gateway.security.Roles.Permission;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.util.UriUtils;

import java.nio.charset.StandardCharsets;
import java.util.Enumeration;
import java.util.Optional;
import java.util.Set;

/**
 * Whose data a request is about: the caller's own customer, from the token
 * (or, in local development, from the {@code X-Customer-Id} header).
 *
 * <p>The exception is an operator who asks to see another customer's, with
 * {@value #ACTING_HEADER}. That is read-only, needs a reason in
 * {@value #REASON_HEADER}, and is in the customer's {@link AccessLog}
 * before {@link #customerId} returns: a controller cannot get hold of the
 * customer id without the entry having been written. Anyone else who sends
 * the header is refused rather than ignored, so a mistake in a client
 * cannot quietly show the wrong customer's data.
 */
@Component
public class RequestScope {

    /** Operators only: run this request on the named customer's data. */
    public static final String ACTING_HEADER = "X-Acting-Customer-Id";

    /** What for. Percent-encoded UTF-8, because headers are ASCII. */
    public static final String REASON_HEADER = "X-Acting-Reason";

    static final int MAX_REASON = 200;

    private static final Set<String> READS = Set.of("GET", "HEAD");

    private final CurrentCustomer currentCustomer;
    private final AccessLog accessLog;

    public RequestScope(CurrentCustomer currentCustomer, AccessLog accessLog) {
        this.currentCustomer = currentCustomer;
        this.accessLog = accessLog;
    }

    /** Ordinary reads only. A new mutation must explicitly request a permission. */
    public String customerId(HttpServletRequest request) {
        String own = ownCustomerId();
        if (!READS.contains(request.getMethod())) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "this customer scope is read-only");
        }
        Optional<String> acting = actingAs(request);
        if (acting.isEmpty() && !currentCustomer.hasHomeAccess()) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "an active customer role is required");
        }
        return acting.orElse(own);
    }

    /** Authorize first, then release only the caller's own ID, including for GET/HEAD downloads. */
    public String requireOwn(HttpServletRequest request, Permission permission) {
        String own = ownCustomerId();
        if (requestedView(request).isPresent()) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN,
                    "viewing another customer is read-only and excludes report downloads");
        }
        if (!currentCustomer.permissions().contains(permission)) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "your customer role does not allow this action");
        }
        return own;
    }

    /** The caller's own customer, whoever they are looking at. */
    public String ownCustomerId() {
        return currentCustomer.customerId().orElseThrow(() -> Params.badRequest(
                "no customer for this request (auth disabled? send X-Customer-Id)"));
    }

    /** The other customer an operator is looking at, if any. */
    public Optional<String> actingAs(HttpServletRequest request) {
        Optional<String> view = requestedView(request);
        try {
            view.ifPresent(customerId -> accessLog.viewed(customerId,
                    RequestPaths.decoded(request).replaceFirst("^/api/v1/", ""), reason(request)));
        } catch (DataAccessException unavailable) {
            throw new GatewayErrors.SupportUnavailable(unavailable);
        }
        return view;
    }

    private Optional<String> requestedView(HttpServletRequest request) {
        String header = singleHeader(request, ACTING_HEADER);
        if (header == null || header.isBlank()) {
            return Optional.empty();
        }
        if (!currentCustomer.isOperator()) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "only operators may act as another customer");
        }
        if (!READS.contains(request.getMethod())) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN,
                    "viewing another customer is read-only");
        }
        String customerId = header.trim();
        if (!Identifiers.isValid(customerId)) {
            throw Params.badRequest(ACTING_HEADER + " is not a customer id");
        }
        if (customerId.equals(ownCustomerId())) {
            return Optional.empty();
        }
        return Optional.of(customerId);
    }

    private static String singleHeader(HttpServletRequest request, String name) {
        Enumeration<String> values = request.getHeaders(name);
        if (!values.hasMoreElements()) {
            return null;
        }
        String first = values.nextElement();
        if (values.hasMoreElements()) {
            throw Params.badRequest("send " + name + " only once");
        }
        return first;
    }

    private static String reason(HttpServletRequest request) {
        String header = singleHeader(request, REASON_HEADER);
        String reason;
        try {
            reason = header == null ? "" : UriUtils.decode(header, StandardCharsets.UTF_8)
                    .replaceAll("[\\p{Cc}\\p{Cf}\\p{Z}]", " ").trim();
        } catch (IllegalArgumentException e) {
            throw Params.badRequest(REASON_HEADER + " is not percent-encoded text");
        }
        if (reason.isEmpty() || reason.length() > MAX_REASON || reason.indexOf('\uFFFD') >= 0) {
            throw Params.badRequest("say what you need this customer's data for in " + REASON_HEADER
                    + " (up to " + MAX_REASON + " characters); the customer will see it");
        }
        return reason;
    }
}
