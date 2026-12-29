package com.auditflow.ingestion.security;

import com.auditflow.common.web.ApiError;
import com.auditflow.common.web.RequestPaths;
import com.auditflow.ingestion.intake.Source;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.sql.SQLException;
import java.util.Collections;
import java.util.Optional;
import java.util.Set;

/**
 * Lets a request in when its {@code X-Audit-Token} is one of ours, and tells
 * the controllers which tenant that token belongs to.
 *
 * <p>The health probes are the exception: ECS presents no token, and a 401
 * would mark every correctly secured task unhealthy and replace it forever.
 * They are the only actuator endpoints exposed and never show details, so
 * "UP" is all a caller learns. They are matched whole. A prefix would also
 * exempt {@code /actuator/health/../../api/v1/events}, and whether that
 * reaches the API is then up to two other components agreeing on a path.
 */
public final class IngestTokenFilter extends OncePerRequestFilter {

    /** The {@link Source} of the request. Required by every controller, so one this filter missed fails. */
    public static final String SOURCE_ATTRIBUTE = "auditflow.ingestion.source";

    public static final String TOKEN_HEADER = "X-Audit-Token";

    private static final Set<String> PROBES =
            Set.of("/actuator/health", "/actuator/health/liveness", "/actuator/health/readiness");

    private final SourceAuthority tokens;

    IngestTokenFilter(SourceAuthority tokens) {
        this.tokens = tokens;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return PROBES.contains(RequestPaths.decoded(request));
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain chain) throws ServletException, IOException {
        var credentials = Collections.list(request.getHeaders(TOKEN_HEADER));
        if (!credentials.isEmpty() && !RequestPaths.isApi(RequestPaths.decoded(request))) {
            // Nothing is there for anybody. To look the token up would take a connection that all customers share
            ApiError.of("not_found", "no such path").send(response, HttpServletResponse.SC_NOT_FOUND);
            return;
        }
        Optional<Source> source;
        try {
            source = credentials.size() > 1 ? Optional.empty() : tokens.resolve(request.getHeader(TOKEN_HEADER));
        } catch (SQLException unavailable) {
            ApiError.of("unavailable", "source authorization unavailable").send(response, 503);
            return;
        }
        if (source.isEmpty()) {
            ApiError.of("unauthenticated", "send a valid token in the " + TOKEN_HEADER + " header")
                    .send(response, HttpServletResponse.SC_UNAUTHORIZED);
            return;
        }
        Source verified = source.get();
        if (!matches(request, "X-Audit-Instance", verified.mysqlInstance(), verified.mysqlInstance() != null)
                || !matches(request, "X-Audit-Source", verified.sourceId(), verified.mysqlInstance() != null)
                || !matches(request, "X-Audit-Customer", verified.tenant(), verified.mysqlInstance() != null)) {
            ApiError.of("forbidden", "source binding does not match the credential").send(response, 403);
            return;
        }
        request.setAttribute(SOURCE_ATTRIBUTE, verified);
        chain.doFilter(request, response);
    }

    private static boolean matches(HttpServletRequest request, String name, String expected, boolean required) {
        var headers = Collections.list(request.getHeaders(name));
        return headers.isEmpty() ? !required : headers.size() == 1 && headers.get(0).equals(expected);
    }
}
