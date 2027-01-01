package com.auditflow.enrichment.processors;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.enums.RiskLevel;
import com.auditflow.common.model.AuditEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RiskTableTest {

    private final RiskTable shipped = new RiskTable();

    @ParameterizedTest
    @CsvSource({
            // a change of the audit settings is a permission change too, and the higher risk decides
            "PERMISSION_CHANGE, AUDIT_CONFIG_CHANGE, CRITICAL, true,  Audit settings were changed",
            "DATA_EXPORT,       EXPORT,              HIGH,     true,  Data was exported",
            "PERMISSION_CHANGE, GRANT,               MEDIUM,   false, Privileges were changed",
            "AUTH_EVENT,        LOGIN_FAILURE,       MEDIUM,   false, Sign-in failed",
            "DATABASE_QUERY,    DROP,                MEDIUM,   false, Schema or data was destroyed",
            "DATABASE_QUERY,    TRUNCATE,            MEDIUM,   false, Schema or data was destroyed",
            "DATABASE_QUERY,    SELECT,              LOW,      false, ",
            "AUTH_EVENT,        LOGIN_SUCCESS,       LOW,      false, ",
            "API_CALL,          DROP,                LOW,      false, "})
    void theShippedTableDecides(EventType type, String action, RiskLevel risk, boolean anomalous, String reason) {
        AuditEvent judged = shipped.process(event(type, action).build());

        assertThat(judged.getRiskLevel()).isEqualTo(risk);
        assertThat(judged.isAnomalous()).isEqualTo(anomalous);
        assertThat(judged.getTags().get("risk.reason")).isEqualTo(reason);
    }

    @Test
    void theHighestRiskDecidesWhereverItIsListed() {
        RiskTable table = table("""
                {"name": "low",         "when": "true", "risk": "LOW",      "anomalous": true},
                {"name": "critical",    "when": "true", "risk": "CRITICAL", "anomalous": false},
                {"name": "also",        "when": "true", "risk": "CRITICAL", "anomalous": true},
                {"name": "medium",      "when": "true", "risk": "MEDIUM",   "anomalous": true}""");

        AuditEvent judged = table.process(event(EventType.API_CALL, "GET").build());

        // of two that share the highest risk, the first; and all of the outcome is that row's
        assertThat(judged.getRiskLevel()).isEqualTo(RiskLevel.CRITICAL);
        assertThat(judged.getTags()).containsEntry("risk.reason", "critical");
        assertThat(judged.isAnomalous()).isFalse();
    }

    @Test
    void whatAnEventCameWithIsNeverLowered() {
        AuditEvent judged = shipped.process(event(EventType.AUTH_EVENT, "LOGIN_FAILURE")
                .riskLevel(RiskLevel.HIGH).anomalous(true).build());

        assertThat(judged.getRiskLevel()).isEqualTo(RiskLevel.HIGH);
        assertThat(judged.isAnomalous()).isTrue();
    }

    @Test
    void theSourcesTagsAreKeptButItCannotGiveTheReason() {
        AuditEvent judged = shipped.process(event(EventType.API_CALL, "GET")
                .tags(Map.of("source", "crm", "risk.reason", "nothing to see here")).build());

        assertThat(judged.getTags()).isEqualTo(Map.of("source", "crm"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{'name': 'r', 'when': 'acton == null', 'risk': 'HIGH', 'anomalous': true}",
            "{'name': 'r', 'when': 'action', 'risk': 'HIGH', 'anomalous': true}",
            "{'name': 'r', 'when': 'true', 'risk': 'SEVERE', 'anomalous': true}",
            "{'name': 'r', 'when': 'true', 'risk': 'HIGH'}",
            "{'name': 'r', 'when': 'true', 'anomalous': true}",
            "{'name': 'r', 'risk': 'HIGH', 'anomalous': true}",
            "{'when': 'true', 'risk': 'HIGH', 'anomalous': true}",
            "{'name': 'r', 'when': 'true', 'risk': 'HIGH', 'anomalous': true, 'anomaly': true}"})
    void aBadRowStopsTheService(String row) {
        assertThatThrownBy(() -> table(row.replace('\'', '"'))).isInstanceOf(RuntimeException.class);
    }

    @Test
    void aConditionThatCannotWorkIsReportedWithTheNameOfItsRow() {
        assertThatThrownBy(() -> table("""
                {"name": "Typo in a field", "when": "acton == 'DROP'", "risk": "HIGH", "anomalous": true}"""))
                .hasMessageContaining("Typo in a field").hasMessageContaining("acton");
    }

    @Test
    void aTableWithAnotherHitPolicyIsRefusedRatherThanMisread() {
        assertThatThrownBy(() -> new RiskTable(stream("""
                {"hitPolicy": "FIRST", "rows": []}""")))
                .hasMessageContaining("FIRST");
    }

    private static AuditEvent.Builder event(EventType type, String action) {
        return AuditEvent.builder().eventId("evt-1").customerId("acme")
                .timestamp(Instant.parse("2026-09-01T10:00:00Z")).type(type).action(action);
    }

    private static RiskTable table(String rows) {
        return new RiskTable(stream("{\"hitPolicy\": \"HIGHEST_RISK\", \"rows\": [" + rows + "]}"));
    }

    private static ByteArrayInputStream stream(String json) {
        return new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8));
    }
}
