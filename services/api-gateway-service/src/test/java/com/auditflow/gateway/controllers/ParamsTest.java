package com.auditflow.gateway.controllers;

import com.auditflow.common.enums.RiskLevel;
import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ParamsTest {

    @Test
    void aLimitHasADefaultAndBounds() {
        assertThat(Params.limit(null)).isEqualTo(100);
        assertThat(Params.limit(1000)).isEqualTo(1000);
        assertThatThrownBy(() -> Params.limit(0)).isInstanceOf(ResponseStatusException.class);
        assertThatThrownBy(() -> Params.limit(1001)).isInstanceOf(ResponseStatusException.class);
    }

    @Test
    void oneOfAcceptsAnyCaseAndNamesTheChoicesButNotTheMistake() {
        assertThat(Params.oneOf("riskLevel", " high ", RiskLevel.values())).isEqualTo("HIGH");
        assertThat(Params.oneOf("riskLevel", " ", RiskLevel.values())).isNull();
        assertThat(Params.oneOf("riskLevel", null, RiskLevel.values())).isNull();
        assertThatThrownBy(() -> Params.oneOf("riskLevel", "<script>", RiskLevel.values()))
                .hasMessageContaining("'riskLevel' must be one of [LOW, MEDIUM, HIGH, CRITICAL]").hasMessageNotContaining("script");
    }

    @Test
    void textIsTrimmedAndBounded() {
        assertThat(Params.text("q", "  login ", 10)).isEqualTo("login");
        assertThat(Params.text("q", "", 10)).isNull();
        assertThatThrownBy(() -> Params.text("q", "x".repeat(11), 10)).hasMessageContaining("longer than 10");
    }
}
