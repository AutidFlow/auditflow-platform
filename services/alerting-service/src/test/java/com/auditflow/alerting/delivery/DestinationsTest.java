package com.auditflow.alerting.delivery;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DestinationsTest {

    private static Destinations<String> destinations(String byCustomer) {
        return new Destinations<>("the.setting", byCustomer, text -> {
            if (text.isEmpty() || text.startsWith("bad")) {
                throw new IllegalArgumentException("not a good one");
            }
            return text;
        }, (customer, destination) -> true);
    }

    @Test
    void aCustomerCanOnlyUseItsOwnDestination() {
        Destinations<String> destinations = destinations(" acme = to-acme , globex=to-globex,");

        assertThat(destinations.of("acme")).contains("to-acme");
        assertThat(destinations.of("globex")).contains("to-globex");
        assertThat(destinations.of("initech")).isEmpty();
    }

    @Test
    void emptyMapsHaveNoDestinations() {
        assertThat(destinations("").of("acme")).isEmpty();
    }

    @Test
    void aDestinationMayContainAnEqualsSign() {
        assertThat(destinations("acme=https://x.example/?token=abc==").of("acme"))
                .contains("https://x.example/?token=abc==");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "acme=good,secret-webhook           | the.setting, entry 2: not customer=destination",
            "https://hooks.example/?secret=1    | the.setting, entry 1: not customer=destination",
            "=secret                            | the.setting, entry 1: not customer=destination",
            "acme=good,globex=bad-secret        | the.setting, entry 2 (globex): not a good one",
            "acme=                              | the.setting, entry 1 (acme): not a good one",
            "acme=good,acme=secret              | the.setting, entry 2: customer acme is listed twice",
    })
    void anEntryThatCannotBeUsedStopsTheStartWithoutBeingQuoted(String byCustomer, String message) {
        assertThatThrownBy(() -> destinations(byCustomer))
                .isInstanceOf(IllegalArgumentException.class).hasMessage(message).hasNoCause()
                .message().doesNotContain("secret");
    }

    @Test
    void aConfiguredDestinationStillNeedsApproval() {
        Destinations<String> map = new Destinations<>("the.setting", "a=one,b=two", String::strip,
                (customer, destination) -> customer.equals("b") && destination.equals("two"));
        assertThat(map.of("a")).isEmpty();
        assertThat(map.of("b")).contains("two");
    }
}
