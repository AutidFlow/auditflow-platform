package com.auditflow.gateway.controllers;

import com.auditflow.gateway.security.AuthProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;

/**
 * What the console needs to know before anyone signs in, so one built
 * bundle works in every environment: whether auth is on, and if so which
 * Cognito pool and app client to send the browser to. Public and free of
 * secrets - a public client has no secret, and the issuer is in every
 * token anyway.
 */
@RestController
public class ConsoleConfigController {

    /**
     * @param authEnabled    false = the dev sign-in page (customer id + role headers)
     * @param issuerUri      the OIDC authority ({@code https://cognito-idp.<region>.amazonaws.com/<pool>})
     * @param clientId       the public app client the console signs in with
     * @param hostedUiDomain the hosted UI origin, for sign-out
     * @param idleSignOutMinutes how long nobody may touch the console before it signs itself out;
     *                           absent for never
     */
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    public record ConsoleConfig(boolean authEnabled, String issuerUri, String clientId, String hostedUiDomain,
                                Long idleSignOutMinutes) {
    }

    private final AuthProperties props;
    private final Duration idleSignOut;

    public ConsoleConfigController(AuthProperties props, @Value("${audit.console.idle-sign-out:30m}") Duration idleSignOut) {
        this.props = props;
        this.idleSignOut = idleSignOut;
    }

    @GetMapping(value = "/config.json", produces = "application/json")
    public ConsoleConfig config() {
        if (!props.enabled()) {
            return new ConsoleConfig(false, null, null, null, null);
        }
        return new ConsoleConfig(true, props.issuerUri(), props.clientId(), props.hostedUiDomain(),
                idleSignOut.toMinutes() > 0 ? idleSignOut.toMinutes() : null);
    }
}
