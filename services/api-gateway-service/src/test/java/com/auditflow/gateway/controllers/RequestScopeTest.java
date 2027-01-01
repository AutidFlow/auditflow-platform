package com.auditflow.gateway.controllers;

import com.auditflow.gateway.data.AccessLog;
import com.auditflow.gateway.security.CurrentCustomer;
import com.auditflow.gateway.security.DevHeaderAuthenticationFilter;
import com.auditflow.gateway.security.Roles;
import com.auditflow.gateway.security.Roles.Permission;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.http.HttpStatus;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Whose data a request gets, with the security context populated by the
 * real filter. The access log here only takes notes; that the entries
 * arrive, and that nothing is shown without one, is {@code AccessLogTest}.
 */
class RequestScopeTest {

    private final List<String> recorded = new ArrayList<>();
    private boolean logIsDown;

    private final RequestScope scope = new RequestScope(new CurrentCustomer(), new AccessLog(null, null, null) {
        @Override
        public void viewed(String customerId, String target, String reason) {
            if (logIsDown) {
                throw new DataAccessResourceFailureException("down");
            }
            recorded.add(customerId + " | " + target + " | " + reason);
        }
    });

    @AfterEach
    void clearContext() {
        SecurityContextHolder.clearContext();
    }

    private static MockHttpServletRequest signedIn(String customerId, String roles, String actingAs) throws Exception {
        return signedIn("GET", customerId, roles, actingAs);
    }

    private static MockHttpServletRequest signedIn(String method, String customerId, String roles, String actingAs) throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest(method, "/api/v1/audit-logs/evt%201");
        if (customerId != null) {
            request.addHeader(CurrentCustomer.DEV_HEADER, customerId);
        }
        if (roles != null) {
            request.addHeader(Roles.DEV_ROLES_HEADER, roles);
        }
        if (actingAs != null) {
            request.addHeader(RequestScope.ACTING_HEADER, actingAs);
            request.addHeader(RequestScope.REASON_HEADER, "ticket%2012");
        }
        new DevHeaderAuthenticationFilter().doFilter(request, new MockHttpServletResponse(), new MockFilterChain());
        return request;
    }

    private void assertRefused(MockHttpServletRequest request, HttpStatus status) {
        assertThatThrownBy(() -> scope.customerId(request)).isInstanceOfSatisfying(ResponseStatusException.class,
                e -> assertThat(e.getStatusCode()).isEqualTo(status));
        assertThat(recorded).isEmpty();
    }

    @Test
    void theCallersOwnCustomerByDefault() throws Exception {
        assertThat(scope.customerId(signedIn("acme", null, null))).isEqualTo("acme");
        assertThat(scope.actingAs(signedIn("acme", null, null))).isEmpty();
        assertThat(scope.customerId(signedIn("other-co", null, "   "))).as("a blank header asks for nothing").isEqualTo("other-co");
        assertThat(recorded).isEmpty();
    }

    @Test
    void anOperatorMayLookAtAnotherCustomerAndItIsRecorded() throws Exception {
        assertThat(scope.customerId(signedIn("platform", "viewer, OPERATOR", "acme"))).isEqualTo("acme");
        assertThat(recorded).containsExactly("acme | audit-logs/evt 1 | ticket 12");
    }

    @Test
    void conflictingHeadersAndInvisibleReasonsAreRefusedBeforeAccess() throws Exception {
        for (String name : List.of(RequestScope.ACTING_HEADER, RequestScope.REASON_HEADER)) {
            MockHttpServletRequest request = signedIn("platform", "operator", "acme");
            request.addHeader(name, "globex");
            assertRefused(request, HttpStatus.BAD_REQUEST);
        }
        for (String invisible : List.of("%C2%A0", "%E2%80%8B", "%FF")) {
            MockHttpServletRequest request = signedIn("platform", "operator", null);
            request.addHeader(RequestScope.ACTING_HEADER, "acme");
            request.addHeader(RequestScope.REASON_HEADER, invisible);
            assertRefused(request, HttpStatus.BAD_REQUEST);
        }
    }

    @Test
    void withoutTheRecordTheCustomerIdIsNotHandedOut() throws Exception {
        logIsDown = true;
        MockHttpServletRequest request = signedIn("platform", "operator", "acme");
        assertThatThrownBy(() -> scope.customerId(request))
                .isInstanceOf(GatewayErrors.SupportUnavailable.class)
                .hasCauseInstanceOf(DataAccessResourceFailureException.class);
        assertThat(recorded).isEmpty();
    }

    @Test
    void namingOnesOwnCustomerIsNotActing() throws Exception {
        MockHttpServletRequest request = signedIn("platform", "operator", "platform");
        assertThat(scope.customerId(request)).isEqualTo("platform");
        assertThat(scope.actingAs(request)).isEmpty();
        assertThat(recorded).isEmpty();
    }

    @Test
    void aPlainUserSendingTheActingHeaderIs403() throws Exception {
        assertRefused(signedIn("other-co", null, "acme"), HttpStatus.FORBIDDEN);
    }

    @Test
    void actingAsIsReadOnly() throws Exception {
        for (String method : new String[]{"POST", "PUT", "DELETE", "PATCH"}) {
            assertRefused(signedIn(method, "platform", "operator", "acme"), HttpStatus.FORBIDDEN);
        }
        assertThat(scope.customerId(signedIn("HEAD", "platform", "operator", "acme"))).isEqualTo("acme");
    }

    @Test
    void aMutationMustAskForPermissionEvenForAnAdminAtHome() throws Exception {
        MockHttpServletRequest request = signedIn("POST", "acme", "admin", null);
        assertRefused(request, HttpStatus.FORBIDDEN);
        assertThat(scope.requireOwn(request, Permission.MANAGE_RULES)).isEqualTo("acme");
    }

    @Test
    void aForbiddenExportDoesNotAttemptToRecordAView() throws Exception {
        logIsDown = true;
        for (String method : List.of("GET", "HEAD")) {
            MockHttpServletRequest request = signedIn(method, "platform", "admin,operator", "acme");
            request.setRequestURI("/api/v1/reports/soc2");
            assertThatThrownBy(() -> scope.requireOwn(request, Permission.EXPORT_REPORTS))
                    .isInstanceOfSatisfying(ResponseStatusException.class,
                            e -> assertThat(e.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN));
        }
        assertThat(recorded).isEmpty();
    }

    @Test
    void theActingIdMustLookLikeACustomerId() throws Exception {
        for (String bad : new String[]{"acme' OR 1=1", "a".repeat(65), "-acme", "acme corp"}) {
            assertRefused(signedIn("platform", "operator", bad), HttpStatus.BAD_REQUEST);
        }
        assertThat(scope.customerId(signedIn("platform", "operator", "acme-corp.eu"))).isEqualTo("acme-corp.eu");
    }

    @Test
    void noCustomerIs400() throws Exception {
        assertRefused(signedIn(null, null, null), HttpStatus.BAD_REQUEST);
    }
}
