package com.auditflow.gateway.security;

import java.net.URI;

/**
 * The Content-Security-Policy the gateway sends with every response. The
 * console's Cognito session (ID, access and refresh tokens) lives in the
 * browser's sessionStorage, which any script running on this origin can
 * read, so the policy's job is to make sure only our own bundle runs:
 * nothing is allowed unless it is listed, scripts and styles come from
 * files of this origin and never from the page itself, and nobody frames
 * us. (React and Recharts set styles through the DOM, which is not inline
 * style as a policy means it.) The browser may talk to this origin, to the
 * Cognito issuer (discovery, JWKS) and to the hosted UI (the token
 * endpoint), and to nothing else.
 */
public final class ConsoleCsp {

    private ConsoleCsp() {
    }

    public static String policy(AuthProperties props) {
        StringBuilder connect = new StringBuilder("'self'");
        if (props.enabled()) {
            append(connect, origin(props.issuerUri()));
            append(connect, origin(props.hostedUiDomain()));
        }
        return "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; "
                + "font-src 'self'; connect-src " + connect + "; base-uri 'none'; form-action 'none'; "
                + "frame-ancestors 'none'";
    }

    private static void append(StringBuilder to, String origin) {
        if (origin != null && to.indexOf(origin) < 0) {
            to.append(' ').append(origin);
        }
    }

    /** {@code https://host[:port]} of a URL, or null when it is blank or unparsable. */
    static String origin(String url) {
        if (url == null || url.isBlank()) {
            return null;
        }
        try {
            URI uri = URI.create(url.trim());
            if (uri.getScheme() == null || uri.getHost() == null) {
                return null;
            }
            return uri.getScheme() + "://" + uri.getHost() + (uri.getPort() > 0 ? ":" + uri.getPort() : "");
        } catch (IllegalArgumentException e) {
            return null;
        }
    }
}
