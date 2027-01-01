package com.auditflow.enrichment.processors;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.ComplianceControl;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ControlClassifierTest {

    @Test
    void anEventIsEvidenceForTheControlsOfTheCatalogue() {
        assertThat(controlsOf(false)).contains("SOC2:CC6.7", "GDPR:Art-30").doesNotContain("SOC2:CC7.2");
    }

    @Test
    void anAnomalousEventIsEvidenceOfMonitoringAsWell() {
        assertThat(controlsOf(true)).contains("SOC2:CC6.7", "SOC2:CC7.2");
    }

    private static List<String> controlsOf(boolean anomalous) {
        AuditEvent export = AuditEvent.builder().eventId("evt-1").customerId("acme")
                .timestamp(Instant.parse("2026-09-01T10:00:00Z"))
                .type(EventType.DATA_EXPORT).anomalous(anomalous).build();
        return new ControlClassifier().process(export).getControls().stream().map(ComplianceControl::toString).toList();
    }
}
