package com.auditflow.common.web;

import com.auditflow.common.json.AuditJson;
import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * The one shape of every error this platform answers with, so a client
 * parses one thing: a short machine-readable {@code error} code, a
 * sentence for a person, and for validation failures the offending fields.
 *
 * @param error   e.g. {@code validation}, {@code unauthenticated}, {@code rate_limited}
 * @param message plain-language explanation, safe to show to whoever asked
 * @param fields  field name to problem, for {@code validation} only
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record ApiError(String error, String message, Map<String, String> fields) {

    public static ApiError of(String error, String message) {
        return new ApiError(error, message, null);
    }

    /** For a servlet filter, which answers before Spring MVC gets to. */
    public void send(HttpServletResponse response, int status) throws IOException {
        response.setStatus(status);
        response.setContentType("application/json");
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.getWriter().write(AuditJson.mapper().writeValueAsString(this));
        response.getWriter().flush();
    }
}
