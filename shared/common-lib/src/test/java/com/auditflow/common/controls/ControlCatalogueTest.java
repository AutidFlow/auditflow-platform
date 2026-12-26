package com.auditflow.common.controls;

import com.auditflow.common.controls.ControlCatalogue.Control;
import com.auditflow.common.controls.ControlCatalogue.Framework;
import com.auditflow.common.enums.EventType;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.ComplianceControl;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ControlCatalogueTest {

    private final ControlCatalogue catalogue = ControlCatalogue.standard();

    private static AuditEvent event(EventType type, boolean anomalous) {
        return AuditEvent.builder().eventId("e").customerId("acme").type(type).anomalous(anomalous)
                .timestamp(Instant.EPOCH).build();
    }

    private String controls(EventType type, boolean anomalous) {
        return ComplianceControl.join(catalogue.evidencedBy(event(type, anomalous)));
    }

    /** The table read out loud. A changed row should be a changed line here, on purpose. */
    @Test
    void whatEachKindOfEventIsEvidenceFor() {
        assertThat(controls(EventType.AUTH_EVENT, false))
                .isEqualTo("SOC2:CC6.1,HIPAA:164.312(d),HIPAA:164.308(a)(5)(ii)(C),GDPR:Art-32,NIST-800-53:IA-2");
        assertThat(controls(EventType.PERMISSION_CHANGE, false))
                .isEqualTo("SOC2:CC6.3,HIPAA:164.308(a)(4),GDPR:Art-32,NIST-800-53:AC-2,NIST-800-53:AC-6");
        assertThat(controls(EventType.DATA_EXPORT, false))
                .isEqualTo("SOC2:CC6.7,HIPAA:164.312(b),GDPR:Art-30,GDPR:Art-32,NIST-800-53:AU-12");
        assertThat(controls(EventType.DATABASE_QUERY, false))
                .isEqualTo("SOC2:CC6.1,HIPAA:164.312(b),GDPR:Art-32,NIST-800-53:AU-12");
    }

    @Test
    void anAnomalyIsAlsoEvidenceOfMonitoring() {
        assertThat(controls(EventType.DATABASE_QUERY, true)).isEqualTo(
                "SOC2:CC6.1,SOC2:CC7.2,HIPAA:164.312(b),HIPAA:164.308(a)(1)(ii)(D),GDPR:Art-32,"
                        + "NIST-800-53:AU-12,NIST-800-53:SI-4");
    }

    /** An event type nobody mapped would be missing from every report without anyone noticing. */
    @ParameterizedTest
    @EnumSource
    void everyKindOfEventIsEvidenceInEveryFramework(EventType type) {
        List<String> frameworks = catalogue.evidencedBy(event(type, false)).stream()
                .map(ComplianceControl::framework).distinct().toList();
        assertThat(frameworks).containsExactlyElementsOf(
                catalogue.frameworks().stream().map(Framework::id).toList());
    }

    @Test
    void aFrameworkIsFoundWhateverTheCase() {
        assertThat(catalogue.framework("soc2")).get().extracting(Framework::title).isEqualTo("SOC 2");
        assertThat(catalogue.framework("pci")).isEmpty();
    }

    @Test
    void aMistakeInTheTableStopsTheServiceNotTheEvent() {
        assertThatThrownBy(() -> catalogueOf(new Control("A,1", "t", null, "anomalous"))).hasMessageContaining("comma");
        assertThatThrownBy(() -> catalogueOf(new Control("A1", "t", null, "oops(("))).hasMessageContaining("X:A1");
        assertThatThrownBy(() -> catalogueOf(new Control("A1", "t", null, null))).hasMessageContaining("match everything");
        Control once = new Control("A1", "t", List.of(EventType.API_CALL), null);
        assertThatThrownBy(() -> catalogueOf(once, once)).hasMessageContaining("listed twice");
    }

    private static ControlCatalogue catalogueOf(Control... controls) {
        return new ControlCatalogue(List.of(new Framework("X", "X", "a test", List.of(controls))));
    }
}
