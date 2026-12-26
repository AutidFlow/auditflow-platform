package com.auditflow.gateway.security;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.net.URI;

/**
 * How the gateway verifies callers.
 *
 * <ul>
 *   <li>{@code enabled=false}: explicit local fixtures or the gated synthetic snapshot only.</li>
 *   <li>{@code enabled=true} (default): every {@code /api/**}
 *       request must carry a Cognito ID token for our app client, signed by
 *       the pool's published keys. Missing issuer/client id fails startup.</li>
 * </ul>
 *
 * @param enabled         enforce JWT verification
 * @param issuerUri       {@code https://cognito-idp.<region>.amazonaws.com/<pool-id>}
 * @param jwkSetUri       where the pool publishes its signing keys; derived from the
 *                        issuer when blank
 * @param clientId        the Cognito app client id the token must be issued to
 * @param hostedUiDomain  the pool's hosted UI ({@code https://<prefix>.auth.<region>.amazoncognito.com});
 *                        published to the console, which needs it for sign-out because
 *                        Cognito's discovery document omits {@code end_session_endpoint}, and
 *                        allowed by the Content-Security-Policy for the token endpoint.
 *                        Required when auth is enforced: without it "Sign out" would only
 *                        clear the browser's copy of the token and leave the hosted UI's
 *                        session cookie alive.
 */
@ConfigurationProperties(prefix = "audit.auth")
public record AuthProperties(@DefaultValue("true") boolean enabled, String issuerUri, String jwkSetUri, String clientId,
                             String hostedUiDomain) {

    public String resolvedJwkSetUri() {
        if (jwkSetUri != null && !jwkSetUri.isBlank()) {
            return jwkSetUri;
        }
        return issuerUri.replaceAll("/$", "") + "/.well-known/jwks.json";
    }

    void requireComplete() {
        requireComplete(false);
    }

    void requireComplete(boolean localSigningFixture) {
        if (issuerUri == null || issuerUri.isBlank()) {
            throw new IllegalStateException(
                    "audit.auth.enabled=true but audit.auth.issuer-uri (COGNITO_ISSUER_URI) is not set");
        }
        if (clientId == null || clientId.isBlank()) {
            throw new IllegalStateException(
                    "audit.auth.enabled=true but audit.auth.client-id (COGNITO_CLIENT_ID) is not set");
        }
        if (hostedUiDomain == null || hostedUiDomain.isBlank()) {
            throw new IllegalStateException(
                    "audit.auth.enabled=true but audit.auth.hosted-ui-domain (COGNITO_HOSTED_UI_DOMAIN) is not set; "
                            + "the console cannot sign users out without it");
        }
        requireEndpoint(issuerUri, false);
        requireEndpoint(hostedUiDomain, false);
        requireEndpoint(resolvedJwkSetUri(), localSigningFixture);
    }

    private static void requireEndpoint(String value, boolean localSigningFixture) {
        URI endpoint = URI.create(value);
        // Only the isolated test profile may use an unsigned transport for its local key server.
        boolean fixture = localSigningFixture && "http".equals(endpoint.getScheme())
                && ("127.0.0.1".equals(endpoint.getHost()) || value.equals("http://loader:7777/jwks"));
        if ((!fixture && !"https".equals(endpoint.getScheme())) || endpoint.getHost() == null
                || endpoint.getUserInfo() != null || endpoint.getQuery() != null || endpoint.getFragment() != null) {
            throw new IllegalStateException("Identity endpoints require HTTPS without credentials, query or fragment");
        }
    }
}
