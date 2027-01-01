package com.auditflow.alerting.delivery;

import com.auditflow.alerting.recording.Alert;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class AlertMessageTest {

    private static final URI CONSOLE = URI.create("https://console.example");

    static Alert alert(String ruleName, String action, long suppressed) {
        return new Alert("0f8fad5b-d9cb-369f-a165-70867728950e", "acme", ruleName, List.of("slack", "email"), List.of(), 1,
                "AUTH_EVENT", action, "HIGH", Instant.parse("2026-07-01T10:15:30.123Z"), suppressed, false, false);
    }

    static AlertMessage message(String ruleName, String action) {
        return AlertMessage.about(alert(ruleName, action, 0), CONSOLE);
    }

    @Test
    void itSaysWhatHappenedWhenAndWhereToLook() {
        AlertMessage message = AlertMessage.about(alert("Failed login", "LOGIN_FAILURE", 12), CONSOLE);

        assertThat(message.subject()).isEqualTo("[AuditFlow] Failed login (HIGH risk)");
        assertThat(message.details()).containsExactly(
                "Customer: acme",
                "Event: AUTH_EVENT LOGIN_FAILURE",
                "When: 2026-07-01 10:15:30 UTC",
                "Suppressed since the previous notification: 12");
        assertThat(message.link()).isEqualTo("https://console.example/alerts/0f8fad5b-d9cb-369f-a165-70867728950e");
    }

    @Test
    void itLeavesOutWhatThereIsNot() {
        Alert bare = new Alert("id", "acme", "Any", List.of("slack"), List.of(), 1, null, null, null, Instant.EPOCH, 0, false, false);
        AlertMessage message = AlertMessage.about(bare, CONSOLE);

        assertThat(message.subject()).isEqualTo("[AuditFlow] Any");
        assertThat(message.details()).containsExactly("Customer: acme", "When: 1970-01-01 00:00:00 UTC");
        assertThat(message("Any", null).details()).contains("Event: AUTH_EVENT");
    }

    @Test
    void nobodyCanAddALineOfTheirOwn() {
        String lineBreaks = "\r\n \n \u2028 \u2029 \u0085 \u000b \t ";
        AlertMessage message = message("Name" + lineBreaks + "Risk: none", "ACTION" + lineBreaks + "Customer: globex");

        assertThat(message.subject()).isEqualTo("[AuditFlow] Name Risk: none (HIGH risk)");
        assertThat(message.details()).contains("Event: AUTH_EVENT ACTION Customer: globex").hasSize(3);
    }

    @Test
    void nobodyCanHideOrReorderText() {
        // right-to-left override, zero-width space, soft hyphen
        AlertMessage message = message("a\u202Egpj.exe", "LOGIN\u200B_\u00ADFAILURE");

        assertThat(message.subject()).isEqualTo("[AuditFlow] a gpj.exe (HIGH risk)");
        assertThat(message.details()).contains("Event: AUTH_EVENT LOGIN _ FAILURE");
    }
}
