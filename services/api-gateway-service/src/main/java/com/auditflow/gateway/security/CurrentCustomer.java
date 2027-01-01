package com.auditflow.gateway.security;

import com.auditflow.gateway.security.DevHeaderAuthenticationFilter.DevAuthentication;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.Set;

/**
 * The one place controllers ask "who is this?". With auth enforced the
 * answer is the verified {@code custom:customer_id} claim and the token's
 * groups; with auth disabled (local dev) it is what
 * {@link DevHeaderAuthenticationFilter} read from the {@code X-Customer-Id}
 * and {@code X-Roles} headers. Those headers are never consulted when auth
 * is on, because the filter that reads them is not in that chain.
 */
@Component
public class CurrentCustomer {

    public static final String DEV_HEADER = "X-Customer-Id";

    /**
     * A person, for the record.
     *
     * @param customerId the customer they belong to
     * @param id         what the identity provider calls them; never changes
     * @param name       what people call them, or null
     */
    public record Actor(String customerId, String id, String name) {
    }

    /** The caller's own customer. */
    public Optional<String> customerId() {
        Authentication auth = authentication();
        if (auth instanceof JwtAuthenticationToken jwt) {
            return Optional.ofNullable(jwt.getToken().getClaimAsString(CognitoTokenValidator.CUSTOMER_CLAIM))
                    .filter(id -> !id.isBlank());
        }
        if (auth instanceof DevAuthentication dev) {
            return Optional.of(dev.customerId());
        }
        return Optional.empty();
    }

    public Optional<String> subject() {
        Authentication auth = authentication();
        if (auth instanceof JwtAuthenticationToken jwt) {
            return Optional.ofNullable(jwt.getToken().getSubject());
        }
        return Optional.empty();
    }

    /** @throws IllegalStateException when nobody is signed in, so that nothing is ever put on record as done by nobody */
    public Actor actor() {
        String customerId = customerId().orElseThrow(() -> new IllegalStateException("nobody is signed in"));
        if (authentication() instanceof JwtAuthenticationToken token) {
            Jwt jwt = token.getToken();
            String email = jwt.getClaimAsString("email");
            return new Actor(customerId, jwt.getSubject(),
                    email != null ? email : jwt.getClaimAsString("cognito:username"));
        }
        return new Actor(customerId, "dev", "local development");
    }

    /** Customer and platform roles of the signed-in identity, empty when anonymous. */
    public Set<String> roles() {
        Authentication auth = authentication();
        if (auth instanceof JwtAuthenticationToken || auth instanceof DevAuthentication) {
            return Roles.names(auth.getAuthorities());
        }
        return Set.of();
    }

    /** Elevated actions are available only in this identity's home customer. */
    public Set<Roles.Permission> permissions() {
        return Roles.permissions(roles());
    }

    public boolean isOperator() {
        return roles().contains(Roles.OPERATOR);
    }

    public boolean hasHomeAccess() {
        return Roles.customerRole(roles()) != null;
    }

    public String grantVersion() {
        return authentication() instanceof JwtAuthenticationToken jwt
                ? jwt.getToken().getClaimAsString(CognitoTokenValidator.REVISION) : null;
    }

    private static Authentication authentication() {
        return SecurityContextHolder.getContext().getAuthentication();
    }
}
