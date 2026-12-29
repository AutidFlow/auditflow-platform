package com.auditflow.gateway.security;

import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.stereotype.Component;

/** Scope is established before entering any customer transaction. No local grant cache. */
@Component
public final class IdentityGrants {

    private final JdbcOperations jdbc;

    public IdentityGrants(JdbcOperations jdbc) {
        this.jdbc = jdbc;
    }

    boolean permits(JwtAuthenticationToken identity) {
        var roles = Roles.names(identity.getAuthorities());
        String role = Roles.customerRole(roles);
        boolean operator = roles.contains(Roles.OPERATOR);
        if (role == null && !operator) {
            return false;
        }
        var token = identity.getToken();
        return Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT public.identity_grant_matches(?, ?, ?, ?, ?, ?, ?)", Boolean.class,
                token.getIssuer().toString(), token.getSubject(),
                token.getClaims().get(CognitoTokenValidator.REVISION),
                token.getClaims().get(CognitoTokenValidator.CUSTOMER_CLAIM),
                role, operator, token.getClaims().get(CognitoTokenValidator.AUTH_TIME)));
    }
}
