package com.auditflow.gateway.security;

import com.auditflow.common.model.Identifiers;
import com.auditflow.common.web.ApiError;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The open chain's stand-in for a Cognito token: {@code X-Customer-Id}
 * names the tenant. {@code X-Roles: analyst,operator} grants an Analyst
 * role and independent operator access. Registered only when {@code audit.auth.enabled=false}, so with
 * auth on these headers are never read - a caller cannot pick a tenant or
 * a role by adding them. A request without the customer header stays
 * anonymous, which the controllers turn into a 400 ("send X-Customer-Id").
 */
public class DevHeaderAuthenticationFilter extends OncePerRequestFilter {

    /** What the open chain puts in the security context. */
    public static final class DevAuthentication extends AbstractAuthenticationToken {

        private final String customerId;

        DevAuthentication(String customerId, Set<String> roles) {
            super(Roles.fromDevRoles(roles));
            this.customerId = customerId;
            setAuthenticated(true);
        }

        @Override
        public Object getCredentials() {
            return "";
        }

        @Override
        public Object getPrincipal() {
            return customerId;
        }

        public String customerId() {
            return customerId;
        }
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String customerId = request.getHeader(CurrentCustomer.DEV_HEADER);
        if (customerId != null && !customerId.isBlank()) {
            if (!Identifiers.isValid(customerId.trim())) {
                ApiError.of("bad_request", CurrentCustomer.DEV_HEADER + " is not a customer id: " + Identifiers.DESCRIPTION)
                        .send(response, HttpServletResponse.SC_BAD_REQUEST);
                return;
            }
            SecurityContextHolder.getContext().setAuthentication(
                    new DevAuthentication(customerId.trim(), devRoles(request)));
        }
        chain.doFilter(request, response);
    }

    private static Set<String> devRoles(HttpServletRequest request) {
        return Collections.list(request.getHeaders(Roles.DEV_ROLES_HEADER)).stream()
                .flatMap(value -> Arrays.stream(value.split(",")))
                .map(role -> role.trim().toUpperCase(Locale.ROOT))
                .collect(Collectors.toSet());
    }
}
