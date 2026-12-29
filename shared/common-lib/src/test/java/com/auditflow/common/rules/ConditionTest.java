package com.auditflow.common.rules;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.auditflow.common.enums.EventType;
import com.auditflow.common.enums.RiskLevel;
import com.auditflow.common.model.AuditEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class ConditionTest {

    private static final AuditEvent EXPORT = AuditEvent.builder()
            .eventId("evt-1").customerId("cust-1").type(EventType.DATA_EXPORT)
            .resource("customers_table").ipAddress("203.0.113.7")
            .riskLevel(RiskLevel.HIGH).anomalous(true).timestamp(Instant.now())
            .build();

    private static boolean matches(String condition) throws InvalidConditionException {
        return Condition.parse(condition).test(EXPORT);
    }

    @Test
    void nothingToCheckMatchesEverything() throws Exception {
        assertThat(matches(null)).isTrue();
        assertThat(matches("   ")).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "anomalous && resource == 'customers_table'",
            "resource.contains('customers')",
            "resource.endsWith('_table')",
            "!ipAddress.startsWith('10.')",
            "type.name() == 'DATA_EXPORT'",
            "resource.length() > 3 && resource.toLowerCase() == 'customers_table'",
            "controls.isEmpty() && controls.size() == 0",
            "!tags.containsKey('team')",
            "{'customers_table', 'orders'}.contains(resource)",
            "controls.![framework].contains('SOC2') == false"})
    void whatRulesNeedWorks(String condition) throws Exception {
        assertThat(matches(condition)).isTrue();
    }

    @Test
    void arrivalTimeProvenanceIsEvidenceOnly() {
        for (String condition : new String[]{"arrivalTimestamp", "!ArrivalTimestamp", "#root.arrivalTimestamp",
                "isArrivalTimestamp", "#root['arrivalTimestamp']", "['arrival' + 'Timestamp']",
                "anomalous && #this.arrivalTimestamp"}) {
            assertThatThrownBy(() -> Condition.parse(condition)).as(condition)
                    .isInstanceOf(InvalidConditionException.class);
        }
    }

    @Test
    void aFalseConditionDoesNotMatch() throws Exception {
        assertThat(matches("resource == 'orders_table'")).isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "T(java.lang.Runtime).getRuntime() != null",
            "new java.lang.ProcessBuilder('id').start() != null",
            "new java.io.File('/etc') != null",
            "@dataSource != null",
            "(anomalous = false) == false",
            "resource.getClass() != null",
            "controls.add(null)",
            "tags.put('k', 'v') == null",
            "tags.clear() == null"})
    void nothingReachesOutsideTheEventOrChangesIt(String condition) {
        assertThatThrownBy(() -> Condition.parse(condition)).isInstanceOf(InvalidConditionException.class);
    }

    /** Small arguments on purpose: a regression should fail this test, not exhaust the heap of whoever runs it. */
    @ParameterizedTest
    @ValueSource(strings = {
            "resource.repeat(3) != null",
            "resource.matches('(a+)+$')",
            "resource matches '(a+)+$'",
            "!(anomalous && (resource matches 'x'))",
            "resource.replaceAll('a', 'b') != null",
            "resource.getBytes().length > 0",
            "resource.toCharArray().length > 0",
            "resource.chars().count() > 0",
            "resource.split(',').length > 0",
            "resource.concat('x') != null"})
    void nothingAllocatesOrBacktracks(String condition) {
        assertThatThrownBy(() -> Condition.parse(condition)).isInstanceOf(InvalidConditionException.class);
    }

    /**
     * 8^23 steps in under 512 characters. The gateway runs this on the
     * request that asks "is it valid?", and before there was a limit on
     * operations that thread never came back.
     */
    @Test
    void listsNestedInListsCannotHoldTheThread() {
        String nested = "1";
        while (("({1,1,1,1,1,1,1,1}.![" + nested + "]) != null").length() <= Condition.MAX_LENGTH) {
            nested = "{1,1,1,1,1,1,1,1}.![" + nested + "]";
        }
        String condition = "(" + nested + ") != null";

        assertTimeoutPreemptively(Duration.ofSeconds(5), () ->
                assertThatThrownBy(() -> Condition.parse(condition))
                        .isInstanceOf(InvalidConditionException.class)
                        .hasMessageContaining("operations"));
    }

    @Test
    void theAuthorIsToldWhatIsWrong() {
        assertThatThrownBy(() -> Condition.parse("action == ")).hasMessageContaining("not a valid expression");
        assertThatThrownBy(() -> Condition.parse("resource ===== oops((")).hasMessageContaining("not a valid expression");
        assertThatThrownBy(() -> Condition.parse("action")).hasMessageContaining("true/false");
        assertThatThrownBy(() -> Condition.parse("resource matches 'x'")).hasMessageContaining("'matches'");
        assertThatThrownBy(() -> Condition.parse("anomalous && rawLog != null")).hasMessageContaining("'rawLog'");
        assertThatThrownBy(() -> Condition.parse("resource == '" + "x".repeat(Condition.MAX_LENGTH) + "'"))
                .hasMessageContaining("longer than");
    }

    @Test
    void theLongestAllowedConditionIsStillFine() throws Exception {
        String head = "resource == '";
        assertThat(matches(head + "x".repeat(Condition.MAX_LENGTH - head.length() - 1) + "'")).isFalse();
    }

    /**
     * Most events have no IP address, so a rule about one meets events
     * without it all day. That is "no match", not something to log.
     */
    @Test
    void anEventWithoutTheFieldDoesNotMatchAndIsNotLogged() throws Exception {
        ListAppender<ILoggingEvent> lines = new ListAppender<>();
        Logger logger = (Logger) LoggerFactory.getLogger(Condition.class);
        lines.start();
        logger.addAppender(lines);
        try {
            AuditEvent bare = AuditEvent.builder().eventId("e").customerId("c").type(EventType.API_CALL)
                    .timestamp(Instant.now()).build();
            assertThat(Condition.parse("!ipAddress.startsWith('10.')").test(bare)).isFalse();
            assertThat(Condition.parse("resource.contains('x')").test(bare)).isFalse();
            assertThat(Condition.parse("tags['team'].isEmpty() || true").test(bare)).isFalse();
        } catch (InvalidConditionException refusedAtParse) {
            // the sample event has no tag called "team" either, so this one is refused up front
            assertThat(refusedAtParse).hasMessageContaining("not a valid expression");
        } finally {
            logger.detachAppender(lines);
        }
        assertThat(lines.list).isEmpty();
    }
}
