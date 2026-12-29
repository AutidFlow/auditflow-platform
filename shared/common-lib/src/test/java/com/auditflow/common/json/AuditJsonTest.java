package com.auditflow.common.json;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.enums.RiskLevel;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.ComplianceControl;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class AuditJsonTest {

    private static final Instant WHEN = Instant.parse("2026-09-01T10:15:30.123456Z");

    @Test
    void anEventSurvivesTheRoundTrip() {
        AuditEvent event = AuditEvent.builder()
                .eventId("evt-1").customerId("cust-1").userId("u").sessionId("s").timestamp(WHEN)
                .type(EventType.DATA_EXPORT).resource("customers").action("EXPORT").query("SELECT ?")
                .ipAddress("203.0.113.7").userAgent("curl").location("AMS").riskLevel(RiskLevel.HIGH)
                .anomalous(true).tags(Map.of("k", "v")).rawLog("raw")
                .controls(List.of(new ComplianceControl("GDPR", "Art-30")))
                .build();

        AuditEvent back = read(AuditJson.mapper().writeValueAsString(event));

        assertThat(back).usingRecursiveComparison().isEqualTo(event);
    }

    @Test
    void timestampsAreWrittenAsIso8601() {
        String json = AuditJson.mapper().writeValueAsString(AuditEvent.builder()
                .eventId("e").customerId("c").type(EventType.API_CALL).timestamp(WHEN).build());

        assertThat(json).contains("\"timestamp\":\"2026-09-01T10:15:30.123456Z\"");
    }

    /**
     * What the previous release put on the topic: decimal seconds. Records
     * written before a rolling deploy are read after it.
     */
    @Test
    void theDecimalTimestampsAlreadyOnTheTopicAreStillReadable() {
        AuditEvent event = read("""
                {"eventId":"old","customerId":"c","type":"AUTH_EVENT","timestamp":1788257730.123456000}""");

        assertThat(event.getTimestamp()).isEqualTo(WHEN);
    }

    @Test
    void aFieldFromANewerProducerIsIgnored() {
        AuditEvent event = read("""
                {"eventId":"e","customerId":"c","type":"AUTH_EVENT","timestamp":"2026-09-01T10:15:30Z",
                 "addedNextQuarter":{"nested":true}}""");

        assertThat(event.getEventId()).isEqualTo("e");
    }

    private static AuditEvent read(String json) {
        return AuditJson.mapper().readValue(json, AuditEvent.class);
    }
}
