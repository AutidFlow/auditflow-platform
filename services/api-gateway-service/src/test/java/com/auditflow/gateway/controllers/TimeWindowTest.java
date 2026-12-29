package com.auditflow.gateway.controllers;

import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;

import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TimeWindowTest {

    private static final Duration WEEK = Duration.ofDays(7);
    private static final Duration YEAR = Duration.ofDays(366);
    private static final Instant T = Instant.parse("2026-09-08T00:00:00Z");

    @Test
    void defaultsEndToNowAndStartToTheDefaultLengthBefore() {
        TimeWindow window = TimeWindow.resolve(null, null, WEEK, YEAR);
        assertThat(window.to()).isBetween(Instant.now().minusSeconds(5), Instant.now());
        assertThat(window.from()).isEqualTo(window.to().minus(WEEK));
        assertThat(TimeWindow.resolve(null, T, WEEK, YEAR)).isEqualTo(new TimeWindow(T.minus(WEEK), T));
    }

    @Test
    void invertedOrEmptyWindowsAre400() {
        assertThatThrownBy(() -> TimeWindow.resolve(T, T, WEEK, YEAR)).isInstanceOf(ResponseStatusException.class);
        assertThatThrownBy(() -> TimeWindow.resolve(T.plusSeconds(1), T, WEEK, YEAR))
                .isInstanceOf(ResponseStatusException.class).hasMessageContaining("before");
    }

    @Test
    void windowsOverTheCapAre400() {
        assertThat(TimeWindow.resolve(T.minus(YEAR), T, WEEK, YEAR).from()).isEqualTo(T.minus(YEAR));
        assertThatThrownBy(() -> TimeWindow.resolve(T.minus(YEAR).minusSeconds(1), T, WEEK, YEAR))
                .isInstanceOf(ResponseStatusException.class).hasMessageContaining("366 days");
        assertThat(TimeWindow.resolve(T.minus(Duration.ofDays(3000)), T, WEEK, null).to()).as("no cap").isEqualTo(T);
    }
}
