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
        heavy.run("acme", "a report", p1 -> {
            assertRefused("acme", "a report", "customer");
            assertThat(heavy.<String>run("acme", "a dry run", p2 -> "another kind")).isEqualTo("another kind");
            assertThat(heavy.<String>run("globex", "a report", p3 -> "another customer")).isEqualTo("another customer");
            return null;
        });
    }

    @Test
    void aFewForEverybodyTogether() {
        heavy.run("acme", "a report", p1 -> heavy.run("globex", "a report", p2 -> {
            assertRefused("initech", "a report", "shared");
            return null;
        }));
        assertThat(heavy.<String>run("initech", "a report", p3 -> "room again")).isEqualTo("room again");
    }

    /** The smallest number of which nobody can take all. It is the default. */
    @Test
    void oneCustomerCannotTakeAllOfThree() {
        HeavyWork three = new HeavyWork(3, 4, 10, meters);
        three.run("acme", "a report", p1 -> three.run("acme", "a dry run", p2 -> {
            assertThat(three.<String>run("globex", "a report", p3 -> "another customer")).isEqualTo("another customer");
            return null;
        }));
    }

    @Test
    void workThatFailsOrIsRefusedMakesRoomToo() {
        for (int i = 0; i < 5; i++) {
            assertThatThrownBy(() -> heavy.run("acme", "a report", p1 -> {
                throw new IllegalStateException("half way");
            })).hasMessage("half way");
        }
        heavy.run("acme", "a report", p2 -> heavy.run("globex", "a report", p3 -> {
            for (int i = 0; i < 5; i++) {
                assertRefused("initech", "a report", "shared");
            }
            return null;
        }));
        assertThat(heavy.<String>run("initech", "a report", p4 -> "room")).isEqualTo("room");
    }

    @Test
    void twoLookUpsPerCustomerAndAFewForEverybody() {
        heavy.lookUp("acme", p1 -> heavy.lookUp("acme", p2 -> {
            assertRefused(() -> heavy.lookUp("acme", p3 -> null), "customer");
            return heavy.lookUp("globex", p4 -> {
                assertRefused(() -> heavy.lookUp("globex", p5 -> null), "shared");
                assertRefused(() -> heavy.lookUp("initech", p6 -> null), "shared");
                return null;
            });
        }));
        assertThat(heavy.<String>lookUp("initech", p7 -> "room again")).isEqualTo("room again");
        assertThat(heavy.<String>lookUp("acme", p8 -> "room again")).isEqualTo("room again");
    }

    @Test
    void downloadsAndLookUpsDoNotRefuseEachOther() {
        heavy.run("acme", "a report", p1 -> heavy.run("globex", "a report", p2 -> heavy.lookUp("acme", p3 ->
                heavy.lookUp("acme", p4 -> heavy.lookUp("initech", p5 -> {
                    assertRefused("initech", "a report", "shared");
                    return null;
                })))));
        heavy.lookUp("acme", p6 -> heavy.lookUp("acme", p7 -> heavy.lookUp("globex", p8 -> {
            assertThat(heavy.<String>run("acme", "a report", p9 -> "a download")).isEqualTo("a download");
            return null;
        })));
    }

    @Test
    void aPoolThatTheyCouldEmptyIsRefusedAtStartup() {
        assertThatThrownBy(() -> new HeavyWork(4, 4, 8, meters)).hasMessageContaining("must leave a connection");
        assertThatCode(() -> new HeavyWork(4, 4, 9, meters)).doesNotThrowAnyException();
    }

    private void assertRefused(String customer, String what, String limit) {
        assertRefused(() -> heavy.run(customer, what, place -> null), limit);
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
