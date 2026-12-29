package com.auditflow.gateway.data;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HeavyWorkTest {

    private final HeavyWork heavy = new HeavyWork(2);

    @Test
    void oneOfAKindPerCustomer() {
        heavy.run("acme", "a report", () -> {
            assertRefused("acme", "a report", "already running");
            assertThat(heavy.<String>run("acme", "a dry run", () -> "another kind")).isEqualTo("another kind");
            assertThat(heavy.<String>run("globex", "a report", () -> "another customer")).isEqualTo("another customer");
            return null;
        });
    }

    @Test
    void aFewForEverybodyTogether() {
        heavy.run("acme", "a report", () -> heavy.run("globex", "a report", () -> {
            assertRefused("initech", "a report", "too many");
            return null;
        }));
        assertThat(heavy.<String>run("initech", "a report", () -> "room again")).isEqualTo("room again");
    }

    @Test
    void workThatFailsOrIsRefusedMakesRoomToo() {
        for (int i = 0; i < 5; i++) {
            assertThatThrownBy(() -> heavy.run("acme", "a report", () -> {
                throw new IllegalStateException("half way");
            })).hasMessage("half way");
        }
        heavy.run("acme", "a report", () -> heavy.run("globex", "a report", () -> {
            for (int i = 0; i < 5; i++) {
                assertRefused("initech", "a report", "too many");
            }
            return null;
        }));
        assertThat(heavy.<String>run("initech", "a report", () -> "room")).isEqualTo("room");
    }

    private void assertRefused(String customer, String what, String why) {
        assertThatThrownBy(() -> heavy.run(customer, what, () -> null))
                .isInstanceOfSatisfying(ResponseStatusException.class,
                        e -> assertThat(e.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS))
                .hasMessageContaining(why);
    }
}
