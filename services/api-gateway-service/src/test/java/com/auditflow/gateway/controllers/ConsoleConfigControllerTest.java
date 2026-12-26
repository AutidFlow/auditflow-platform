package com.auditflow.gateway.controllers;

import com.auditflow.gateway.security.AuthProperties;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class ConsoleConfigControllerTest {

    @Test
    void openModePublishesOnlyTheFlag() {
        ConsoleConfigController.ConsoleConfig config = new ConsoleConfigController(
                new AuthProperties(false, "https://issuer", "", "client", "https://ui"), Duration.ofMinutes(30)).config();
        assertThat(config.authEnabled()).isFalse();
        assertThat(config.issuerUri()).isNull();
        assertThat(config.clientId()).isNull();
        assertThat(config.idleSignOutMinutes()).isNull();
    }

    @Test
    void enforcedModePublishesWhereToSignIn() {
        AuthProperties enforced = new AuthProperties(true, "https://issuer", "", "client", "https://ui");
        ConsoleConfigController.ConsoleConfig config = new ConsoleConfigController(enforced, Duration.ofMinutes(30)).config();
        assertThat(config.authEnabled()).isTrue();
        assertThat(config.issuerUri()).isEqualTo("https://issuer");
        assertThat(config.clientId()).isEqualTo("client");
        assertThat(config.hostedUiDomain()).isEqualTo("https://ui");
        assertThat(config.idleSignOutMinutes()).isEqualTo(30);
        assertThat(new ConsoleConfigController(enforced, Duration.ZERO).config().idleSignOutMinutes()).as("never").isNull();
    }
}
