package com.auditflow.common.web;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.server.PathContainer;
import org.springframework.http.server.RequestPath;

/**
 * The path a filter should compare against: decoded, and without the
 * {@code ;parameters}, which is what controllers are matched on. Comparing
 * the URI as typed would let {@code /%61pi/...} past a check for
 * {@code /api/} and still reach the API.
 */
public final class RequestPaths {

    private RequestPaths() {
    }

    public static String decoded(HttpServletRequest request) {
        StringBuilder path = new StringBuilder();
        for (PathContainer.Element element
                : RequestPath.parse(request.getRequestURI(), request.getContextPath()).pathWithinApplication().elements()) {
            path.append(element instanceof PathContainer.PathSegment segment ? segment.valueToMatch() : element.value());
        }
        return path.toString();
    }

    /**
     * Whether a {@link #decoded} path is one of the API. Credentials are looked up only there, and
     * the request limit counts exactly these, so no look-up gets past the limit.
     */
    public static boolean isApi(String decodedPath) {
        return decodedPath.equals("/api") || decodedPath.startsWith("/api/");
    }
}
