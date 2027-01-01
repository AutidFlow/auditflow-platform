package com.auditflow.gateway.security;

import com.auditflow.gateway.security.DevHeaderAuthenticationFilter.DevAuthentication;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Set;

/**
 * Only for the isolated synthetic snapshot behind its password gate. The gate
 * replaces all caller headers with one view selected by the requested path.
 * Neither a tenant ID nor a free-form role list crosses this boundary.
 */
final class GuestAuthenticationFilter extends OncePerRequestFilter {

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        List<String> views = Collections.list(request.getHeaders("X-Demo-View"));
        if (views.size() == 1) {
            Roles.CustomerRole role = switch (views.get(0)) {
                case "analyst" -> Roles.CustomerRole.ANALYST;
                case "auditor" -> Roles.CustomerRole.AUDITOR;
                default -> null;
            };
            if (role != null) {
                SecurityContextHolder.getContext().setAuthentication(
                        new DevAuthentication("helios-payments", Set.of(role.name())));
            }
        }
        chain.doFilter(request, response);
    }
}
