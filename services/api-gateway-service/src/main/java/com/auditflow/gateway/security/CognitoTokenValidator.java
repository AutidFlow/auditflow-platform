package com.auditflow.gateway.security;

import com.auditflow.common.model.Identifiers;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jwt.Jwt;

import java.time.Instant;
import java.util.List;

/**
 * The Cognito-specific checks that Spring's default validator (signature,
 * expiry, issuer) does not cover:
 *
 * <ol>
 *   <li>{@code token_use} must be {@code id}. Cognito puts custom attributes -
 *       including {@code custom:customer_id}, the tenant key everything is
 *       scoped by - only in ID tokens; an access token carries no customer,
 *       so it cannot be authorized for anything here. This matches the
 *       API Gateway JWT authorizer in front of the service, which validates
 *       {@code aud}, a claim only ID tokens carry.</li>
 *   <li>{@code aud} must contain our app client id - a valid token from the
 *       same user pool but a different app is still the wrong token.</li>
 *   <li>{@code custom:customer_id} must be there and look like a customer
 *       id, so no request reaches a controller without a tenant.</li>
 *   <li>So must {@code sub}: it is who the access log says it was.</li>
 * </ol>
 */
public class CognitoTokenValidator implements OAuth2TokenValidator<Jwt> {

    public static final String CUSTOMER_CLAIM = "custom:customer_id";
    static final String TOKEN_USE_CLAIM = "token_use";
    static final String REVISION = "custom:grant_version";
    static final String AUTH_TIME = "auth_time";

    private final String clientId;

    public CognitoTokenValidator(String clientId) {
        this.clientId = clientId;
    }

    @Override
    public OAuth2TokenValidatorResult validate(Jwt token) {
        if (!"id".equals(token.getClaims().get(TOKEN_USE_CLAIM))) {
            return fail("token_use must be 'id' (access tokens carry no customer_id)");
        }
        // Timestamp validation alone does not require an expiry to be present.
        Instant now = Instant.now();
        if (token.getExpiresAt() == null || !token.getExpiresAt().isAfter(now)
                || token.getIssuedAt() == null || token.getIssuedAt().isAfter(now)
                || token.getNotBefore() != null && token.getNotBefore().isAfter(now)) {
            return fail("token is outside its validity period");
        }
        if (!(token.getClaims().get(AUTH_TIME) instanceof Long authenticated)
                || authenticated <= 0 || authenticated > token.getIssuedAt().getEpochSecond()
                || !(token.getClaims().get(REVISION) instanceof String revision)
                || !revision.matches("[1-9][0-9]{0,18}")) {
            return fail("token lacks a verified authentication time or grant version");
        }
        List<String> audience = token.getAudience();
        if (audience == null || !audience.contains(clientId)) {
            return fail("token was not issued to this app client");
        }
        // Do not coerce a number or a one-element list to another tenant's id.
        if (!(token.getClaims().get(CUSTOMER_CLAIM) instanceof String customer) || !Identifiers.isValid(customer)) {
            return fail("token has no usable " + CUSTOMER_CLAIM + " claim");
        }
        if (token.getSubject() == null || token.getSubject().isBlank() || token.getSubject().length() > 255
                || token.getSubject().chars().anyMatch(Character::isISOControl)) {
            return fail("token has no subject");
        }
        return OAuth2TokenValidatorResult.success();
    }

    private static OAuth2TokenValidatorResult fail(String reason) {
        return OAuth2TokenValidatorResult.failure(new OAuth2Error("invalid_token", reason, null));
    }
}
