package com.auditflow.gateway.security;

import com.auditflow.common.web.ApiError;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.dao.DataAccessException;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

/** Authentication proves who signed the token. The primary decides if its grants are still current. */
final class GrantFilter extends OncePerRequestFilter {

    private final IdentityGrants grants;

    GrantFilter(IdentityGrants grants) {
        this.grants = grants;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        if (SecurityContextHolder.getContext().getAuthentication() instanceof JwtAuthenticationToken jwt) {
            try {
                if (!grants.permits(jwt)) {
                    ApiError.of("forbidden", "current access does not permit this session")
                            .send(response, HttpServletResponse.SC_FORBIDDEN);
                    return;
                }
            } catch (DataAccessException unavailable) {
                JsonAuthErrors.unavailable(response);
                return;
            }
        }
        chain.doFilter(request, response);
    }
}
