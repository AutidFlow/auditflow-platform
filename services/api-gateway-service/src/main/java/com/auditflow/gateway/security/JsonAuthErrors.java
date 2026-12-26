package com.auditflow.gateway.security;

import com.auditflow.common.web.ApiError;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.security.authentication.AuthenticationServiceException;
import org.springframework.security.web.AuthenticationEntryPoint;
import org.springframework.security.web.access.AccessDeniedHandler;

/**
 * The 401s and 403s of the security filter chain, which answers before any
 * controller runs, in the shape of every other error. The message fits the
 * chain: one asks for a bearer token, the other for the dev headers.
 */
final class JsonAuthErrors {

    private JsonAuthErrors() {
    }

    /** A fixed challenge keeps token, claim and decoder details out of response headers. */
    static AuthenticationEntryPoint bearerEntryPoint() {
        return (request, response, exception) -> {
            if (exception instanceof AuthenticationServiceException) {
                unavailable(response);
                return;
            }
            response.setHeader("WWW-Authenticate", request.getHeader("Authorization") == null
                    ? "Bearer" : "Bearer error=\"invalid_token\"");
            ApiError.of("unauthenticated", "sign in and send a Cognito ID token as 'Authorization: Bearer <token>'")
                    .send(response, HttpServletResponse.SC_UNAUTHORIZED);
        };
    }

    static void unavailable(HttpServletResponse response) throws java.io.IOException {
        ApiError.of("authority_unavailable", "current access could not be verified")
                .send(response, HttpServletResponse.SC_SERVICE_UNAVAILABLE);
    }

    static AuthenticationEntryPoint guestEntryPoint() {
        return (request, response, exception) -> ApiError.of("unauthenticated", "a valid demo view is required")
                .send(response, HttpServletResponse.SC_UNAUTHORIZED);
    }

    /** For the open chain. */
    static AuthenticationEntryPoint devEntryPoint() {
        return (request, response, exception) -> ApiError.of("unauthenticated",
                        "auth is open: send X-Customer-Id (and X-Roles: operator for the operator view)")
                .send(response, HttpServletResponse.SC_UNAUTHORIZED);
    }

    static AccessDeniedHandler accessDeniedHandler() {
        return (request, response, exception) -> ApiError.of("forbidden", "you are not allowed to do that")
                .send(response, HttpServletResponse.SC_FORBIDDEN);
    }
}
