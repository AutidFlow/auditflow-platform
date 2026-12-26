package com.auditflow.gateway.data;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** The pure parts: which days and hours a window touches, and that every risk level is there. */
class StatsRepositoryTest {

    @Test
    void daysAndHoursAreUtcAndTheEndIsExclusive() {
        assertThat(StatsRepository.every(ChronoUnit.DAYS, Instant.parse("2026-09-01T00:00:00Z"), Instant.parse("2026-09-04T00:00:00Z")))
                .containsExactly(Instant.parse("2026-09-01T00:00:00Z"), Instant.parse("2026-09-02T00:00:00Z"), Instant.parse("2026-09-03T00:00:00Z"));
        // a window ending mid-day includes that day
        assertThat(StatsRepository.every(ChronoUnit.DAYS, Instant.parse("2026-09-01T23:00:00Z"), Instant.parse("2026-09-02T01:00:00Z")))
                .containsExactly(Instant.parse("2026-09-01T00:00:00Z"), Instant.parse("2026-09-02T00:00:00Z"));
        assertThat(StatsRepository.every(ChronoUnit.HOURS, Instant.parse("2026-09-01T10:30:00Z"), Instant.parse("2026-09-01T12:00:00Z")))
                .containsExactly(Instant.parse("2026-09-01T10:00:00Z"), Instant.parse("2026-09-01T11:00:00Z"));
    }

    @Test
    void everyRiskLevelIsPresentInOrderAndUnknownsAreKept() {
        assertThat(StatsRepository.withEveryRisk(Map.of("HIGH", 2L, "UNKNOWN", 1L)))
                .containsExactly(Map.entry("LOW", 0L), Map.entry("MEDIUM", 0L), Map.entry("HIGH", 2L),
                        Map.entry("CRITICAL", 0L), Map.entry("UNKNOWN", 1L));
    }
}
