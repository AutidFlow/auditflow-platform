package com.auditflow.common.model;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ComplianceControlTest {

    @Test
    void referencesRoundTripThroughTheColumn() {
        List<ComplianceControl> controls = List.of(
                new ComplianceControl("SOC2", "CC6.1"), new ComplianceControl("HIPAA", "164.308(a)(5)(ii)(C)"));

        String column = ComplianceControl.join(controls);

        assertThat(column).isEqualTo("SOC2:CC6.1,HIPAA:164.308(a)(5)(ii)(C)");
        assertThat(ComplianceControl.split(column)).isEqualTo(controls);
    }

    @Test
    void noControlsIsNull() {
        assertThat(ComplianceControl.join(List.of())).isNull();
        assertThat(ComplianceControl.join(null)).isNull();
        assertThat(ComplianceControl.split(null)).isEmpty();
        assertThat(ComplianceControl.split("")).isEmpty();
    }

    @Test
    void aMalformedReferenceDoesNotCostTheOthers() {
        assertThat(ComplianceControl.split("garbage,SOC2:CC6.1,:x,GDPR:"))
                .containsExactly(new ComplianceControl("SOC2", "CC6.1"));
    }
}
