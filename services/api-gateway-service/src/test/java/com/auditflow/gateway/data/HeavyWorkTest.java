package com.auditflow.gateway.data;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HeavyWorkTest {

    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final HeavyWork heavy = new HeavyWork(2, 3, 6, meters);

    @Test
    void oneOfAKindPerCustomer() {
        heavy.run("acme", "a report", () -> {
            assertRefused("acme", "a report", "customer");
            assertThat(heavy.<String>run("acme", "a dry run", () -> "another kind")).isEqualTo("another kind");
            assertThat(heavy.<String>run("globex", "a report", () -> "another customer")).isEqualTo("another customer");
            return null;
        });
    }

    @Test
    void aFewForEverybodyTogether() {
        heavy.run("acme", "a report", () -> heavy.run("globex", "a report", () -> {
            assertRefused("initech", "a report", "shared");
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
                assertRefused("initech", "a report", "shared");
            }
            return null;
        }));
        assertThat(heavy.<String>run("initech", "a report", () -> "room")).isEqualTo("room");
    }

    @Test
    void twoLookUpsPerCustomerAndAFewForEverybody() {
        heavy.lookUp("acme", () -> heavy.lookUp("acme", () -> {
            assertRefused(() -> heavy.lookUp("acme", () -> null), "customer");
            return heavy.lookUp("globex", () -> {
                assertRefused(() -> heavy.lookUp("globex", () -> null), "shared");
                assertRefused(() -> heavy.lookUp("initech", () -> null), "shared");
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
                    assertRefused("initech", "a report", "shared");
                    return null;
                })))));
        heavy.lookUp("acme", () -> heavy.lookUp("acme", () -> heavy.lookUp("globex", () -> {
            assertThat(heavy.<String>run("acme", "a report", () -> "a download")).isEqualTo("a download");
            return null;
        })));
    }

    @Test
    void aPoolThatTheyCouldEmptyIsRefusedAtStartup() {
        assertThatThrownBy(() -> new HeavyWork(4, 4, 8, meters)).hasMessageContaining("must leave a connection");
        assertThatCode(() -> new HeavyWork(4, 4, 9, meters)).doesNotThrowAnyException();
    }

    private void assertRefused(String customer, String what, String limit) {
        assertRefused(() -> heavy.run(customer, what, () -> null), limit);
    }

    /** By which limit is for the operator. To the customer it would say what the others are doing. */
    private void assertRefused(ThrowingCallable work, String limit) {
        double before = refused(limit);
        double all = refused("customer") + refused("shared");
        assertThatThrownBy(work)
                .isInstanceOfSatisfying(ResponseStatusException.class, e -> {
                    assertThat(e.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
                    assertThat(e.getReason()).isEqualTo("too many large requests are running; try again in a moment");
                });
        assertThat(refused(limit)).isEqualTo(before + 1);
        assertThat(refused("customer") + refused("shared")).isEqualTo(all + 1);
    }

    private double refused(String limit) {
        return meters.counter("auditflow.gateway.refused", "limit", limit).count();
    }
}
