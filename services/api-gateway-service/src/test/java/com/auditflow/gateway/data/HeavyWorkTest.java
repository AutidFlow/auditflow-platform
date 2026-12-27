package com.auditflow.gateway.data;

import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HeavyWorkTest {

    private final HeavyWork heavy = new HeavyWork(2, 3, 6);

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

    @Test
    void twoLookUpsPerCustomerAndAFewForEverybody() {
        heavy.lookUp("acme", () -> heavy.lookUp("acme", () -> {
            assertRefused(() -> heavy.lookUp("acme", () -> null), "already running");
            return heavy.lookUp("globex", () -> {
                assertRefused(() -> heavy.lookUp("globex", () -> null), "too many");
                assertRefused(() -> heavy.lookUp("initech", () -> null), "too many");
                return null;
            });
        }));
        assertThat(heavy.<String>lookUp("initech", () -> "room again")).isEqualTo("room again");
        assertThat(heavy.<String>lookUp("acme", () -> "room again")).isEqualTo("room again");
    }

    @Test
    void downloadsAndLookUpsDoNotRefuseEachOther() {
        heavy.run("acme", "a report", () -> heavy.run("globex", "a report", () -> heavy.lookUp("acme", () ->
                heavy.lookUp("acme", () -> heavy.lookUp("initech", () -> {
                    assertRefused("initech", "a report", "too many");
                    return null;
                })))));
        heavy.lookUp("acme", () -> heavy.lookUp("acme", () -> heavy.lookUp("globex", () -> {
            assertThat(heavy.<String>run("acme", "a report", () -> "a download")).isEqualTo("a download");
            return null;
        })));
    }

    @Test
    void aPoolThatTheyCouldEmptyIsRefusedAtStartup() {
        assertThatThrownBy(() -> new HeavyWork(4, 4, 8)).hasMessageContaining("must leave a connection");
        assertThatCode(() -> new HeavyWork(4, 4, 9)).doesNotThrowAnyException();
    }

    private void assertRefused(String customer, String what, String why) {
        assertRefused(() -> heavy.run(customer, what, () -> null), why);
    }

    private static void assertRefused(ThrowingCallable work, String why) {
        assertThatThrownBy(work)
                .isInstanceOfSatisfying(ResponseStatusException.class,
                        e -> assertThat(e.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS))
                .hasMessageContaining(why);
    }
}
