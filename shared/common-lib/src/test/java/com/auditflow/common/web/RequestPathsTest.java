package com.auditflow.common.web;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.mock.web.MockHttpServletRequest;

import static org.assertj.core.api.Assertions.assertThat;

class RequestPathsTest {

    @ParameterizedTest
    @CsvSource({
            "/api/v1/events,            /api/v1/events",
            "/%61pi/v1/events,          /api/v1/events",
            "/api;x=1/v1;y/events,      /api/v1/events",
            "/api/v1/caf%C3%A9,         /api/v1/café",
            "/,                         /"})
    void itIsThePathControllersAreMatchedOn(String uri, String decoded) {
        assertThat(RequestPaths.decoded(new MockHttpServletRequest("GET", uri))).isEqualTo(decoded);
    }

    /** Dots are kept as sent. Nothing is routed there, so nothing may be let through for looking like it. */
    @ParameterizedTest
    @CsvSource({"/actuator/health/..;/..;/api/v1/events, /actuator/health/../../api/v1/events"})
    void nothingIsResolved(String uri, String decoded) {
        assertThat(RequestPaths.decoded(new MockHttpServletRequest("GET", uri))).isEqualTo(decoded);
    }

    @ParameterizedTest
    @CsvSource({"/api, true", "/api/, true", "/%61pi/v1/me, true", "/api;a=b/v1/me, true",
            "/apiary, false", "/, false", "//api/v1/me, false", "/actuator/health, false"})
    void theApiIsWhereCredentialsAreLookedUp(String uri, boolean api) {
        assertThat(RequestPaths.isApi(RequestPaths.decoded(new MockHttpServletRequest("GET", uri)))).isEqualTo(api);
    }

    @ParameterizedTest
    @CsvSource({"/app/api/x, /app, /api/x"})
    void theContextPathIsNotPartOfIt(String uri, String contextPath, String decoded) {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", uri);
        request.setContextPath(contextPath);
        assertThat(RequestPaths.decoded(request)).isEqualTo(decoded);
    }
}
