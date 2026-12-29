package com.auditflow.gateway.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.security.authentication.AuthenticationServiceException;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

/** Never choose between competing credentials, or expose a signing-key fetch failure. */
final class BearerBoundary extends OncePerRequestFilter {

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        var headers = request.getHeaders("Authorization");
        if (headers.hasMoreElements()) {
            headers.nextElement();
            if (headers.hasMoreElements()) {
                JsonAuthErrors.bearerEntryPoint().commence(request, response, new BadCredentialsException("Ambiguous identity"));
                return;
            }
        }
        try {
            chain.doFilter(request, response);
        } catch (AuthenticationServiceException failure) {
            if (response.isCommitted()) {
                throw failure;
            }
            JsonAuthErrors.unavailable(response);
        }
    }
}
