package com.auditflow.gateway.data;

import com.auditflow.gateway.DatabaseTest;
import com.auditflow.gateway.api.AlertRow;
import com.auditflow.gateway.api.AuditLogRow;
import com.auditflow.gateway.api.EventContext;
import com.auditflow.gateway.api.OperatorCustomer;
import com.auditflow.gateway.api.PlatformStats;
import com.auditflow.gateway.api.Stats;
import com.auditflow.gateway.data.AlertHistoryRepository.AlertFilter;
import com.auditflow.gateway.data.AuditLogRepository.AuditLogFilter;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

/** What each repository returns, for whom and in which order, against a real Postgres. */
class RepositoriesIntegrationTest extends DatabaseTest {

    private static final Instant NOW = Instant.parse("2026-09-08T12:00:00Z");

    @Autowired
    private AuditLogRepository auditLogs;
    @Autowired
    private AlertHistoryRepository alerts;
    @Autowired
    private CustomerRepository customers;
    @Autowired
    private StatsRepository stats;
    @Autowired
    private OperatorRepository operator;

    private static Instant hoursAgo(long hours) {
        return NOW.minus(Duration.ofHours(hours));
    }

    private List<String> events(String customer, AuditLogFilter filter) {
        return auditLogs.find(customer, filter, null, 100).stream().map(AuditLogRow::eventId).toList();
    }

    private List<String> alerts(String customer, AlertFilter filter) {
        return alerts.find(customer, filter, null, 100).stream().map(AlertRow::alertId).toList();
    }

    @Test
    void customerNamesComeFromTheCustomersTable() {
        insert("customers", "customer_id", "acme", "name", "Acme Corp");
        assertThat(customers.findName("acme")).contains("Acme Corp");
        assertThat(customers.findName("nobody")).isEmpty();
    }

    @Test
    void auditLogsAreScopedFilteredAndNewestFirst() {
        event("e-1", "acme", hoursAgo(1), "event_type", "AUTH_EVENT", "user_id", "boris", "resource", "login",
                "action", "LOGIN_FAILURE", "risk_level", "MEDIUM", "controls", "SOC2:CC6.1");
        event("e-2", "acme", hoursAgo(2), "event_type", "DATA_EXPORT", "user_id", "dana", "resource", "customers_table",
                "action", "EXPORT", "risk_level", "CRITICAL", "anomalous", true);
        event("e-3", "acme", hoursAgo(3), "event_type", "AUTH_EVENT", "user_id", "boris", "resource", "login",
                "action", "LOGIN_SUCCESS", "risk_level", "LOW");
        event("e-other", "other-co", hoursAgo(1), "user_id", "boris", "risk_level", "CRITICAL");

        assertThat(events("acme", AuditLogFilter.NONE)).containsExactly("e-1", "e-2", "e-3");
        assertThat(events("nobody", AuditLogFilter.NONE)).isEmpty();
        assertThat(auditLogs.find("acme", AuditLogFilter.NONE, null, 1)).hasSize(1);

        assertThat(events("acme", new AuditLogFilter("AUTH_EVENT", null, null, null, null, null, null))).containsExactly("e-1", "e-3");
        assertThat(events("acme", new AuditLogFilter(null, "CRITICAL", null, null, null, null, null))).containsExactly("e-2");
        assertThat(events("acme", new AuditLogFilter(null, null, "boris", null, null, null, null))).containsExactly("e-1", "e-3");
        assertThat(events("acme", new AuditLogFilter(null, null, null, true, null, null, null))).containsExactly("e-2");
        // part of the resource or the action, in any case; and "%" is just a character
        assertThat(events("acme", new AuditLogFilter(null, null, null, null, "FAIL", null, null))).containsExactly("e-1");
        assertThat(events("acme", new AuditLogFilter(null, null, null, null, "Custom", null, null))).containsExactly("e-2");
        assertThat(events("acme", new AuditLogFilter(null, null, null, null, "%", null, null))).isEmpty();
        // from is inclusive, to is not
        assertThat(events("acme", AuditLogFilter.window(hoursAgo(2), hoursAgo(1)))).containsExactly("e-2");
    }

    @Test
    void pagingNeitherLosesNorRepeatsEventsOfTheSameInstant() {
        for (int i = 0; i < 10; i++) {
            event("e-" + i, "acme", hoursAgo(i / 5)); // two instants, five events each
        }
        event("e-5", "other-co", hoursAgo(9));

        List<String> seen = new ArrayList<>();
        String last = null;
        for (List<AuditLogRow> page; !(page = auditLogs.find("acme", AuditLogFilter.NONE, last, 3)).isEmpty(); ) {
            page.forEach(row -> seen.add(row.eventId()));
            last = page.get(page.size() - 1).eventId();
        }

        assertThat(seen).containsExactly("e-4", "e-3", "e-2", "e-1", "e-0", "e-9", "e-8", "e-7", "e-6", "e-5");
        assertThat(auditLogs.find("acme", AuditLogFilter.NONE, "purged-meanwhile", 3)).isEmpty();
    }

    @Test
    void oneEventComesWithEverythingRecordedAboutIt() {
        event("e-1", "acme", NOW, "ip_address", "203.0.113.7", "user_agent", "psql", "location", "Lyon", "query", "SELECT ?",
                "tags", Map.of("risk.reason", "export-of-many-rows"), "recorded_at", NOW.plusSeconds(1),
                "evidence_key", "customer_id=acme/day=2026-09-08/x.jsonl", "evidence_sha256", "ab".repeat(32),
                "source_id", "acme-warehouse");
        event("e-old", "acme", NOW, "recorded_at", null); // from before any of this was kept

        assertThat(auditLogs.findOne("acme", "e-1").orElseThrow().context()).isEqualTo(new EventContext("203.0.113.7", "psql",
                "Lyon", "SELECT ?", Map.of("risk.reason", "export-of-many-rows"), NOW.plusSeconds(1),
                "customer_id=acme/day=2026-09-08/x.jsonl", "ab".repeat(32), "acme-warehouse"));
        assertThat(auditLogs.findOne("acme", "e-old").orElseThrow().context())
                .isEqualTo(new EventContext(null, null, null, null, Map.of(), null, null, null, null));
        assertThat(auditLogs.findOne("other-co", "e-1")).isEmpty();
    }

    @Test
    void alertsCarryTheirRuleTheirEventAndWhatBecameOfThem() {
        insert("alert_rules", "rule_id", "r-a", "customer_id", "acme", "name", "Failed login (renamed)", "notification_channels", "slack");
        event("e-1", "acme", hoursAgo(1), "action", "LOGIN_FAILURE", "risk_level", "HIGH",
                "evidence_key", "customer_id=acme/login.jsonl", "evidence_sha256", "a".repeat(64));
        insert("alert_history", "alert_id", "al-1", "customer_id", "acme", "event_id", "e-1", "triggered_at", hoursAgo(1),
                "evidence_key", "customer_id=acme/login.jsonl", "evidence_sha256", "a".repeat(64),
                "rule_id", "r-a", "rule_name", "Failed login", "channels", "slack,email", "notified_channels", "slack",
                "delivery", "PARTIAL", "delivered_at", NOW);
        insert("alert_history", "alert_id", "al-2", "customer_id", "acme", "event_id", "purged", "triggered_at", hoursAgo(48),
                "rule_id", "r-a", "delivery", "SENT");
        insert("alert_history", "alert_id", "al-x", "customer_id", "other-co", "event_id", "e-1", "triggered_at", NOW);

        assertThat(alerts("acme", AlertFilter.NONE)).containsExactly("al-1", "al-2");
        assertThat(alerts("acme", new AlertFilter(null, "PARTIAL", null, null))).containsExactly("al-1");
        assertThat(alerts("acme", new AlertFilter("r-a", null, hoursAgo(72), hoursAgo(24)))).containsExactly("al-2");
        assertThat(alerts("acme", new AlertFilter("r-other", null, null, null))).isEmpty();

        AlertRow full = alerts.findOne("acme", "al-1").orElseThrow();
        assertThat(full.ruleName()).as("as it was called then").isEqualTo("Failed login");
        assertThat(full.ruleChannels()).isEqualTo("slack,email");
        assertThat(full.notifiedChannels()).isEqualTo("slack");
        assertThat(full.delivery()).isEqualTo("PARTIAL");
        assertThat(full.deliveredAt()).isEqualTo(NOW);
        assertThat(full.event().action()).isEqualTo("LOGIN_FAILURE");
        AlertRow old = alerts.findOne("acme", "al-2").orElseThrow();
        assertThat(old.ruleName()).as("not recorded then, so what the rule is called now").isEqualTo("Failed login (renamed)");
        assertThat(old.event()).as("retention has been here").isNull();

        assertThat(alerts.findOne("acme", "al-x")).isEmpty();
        assertThat(alerts.findForEvent("acme", "e-1")).extracting(AlertRow::alertId).containsExactly("al-1");
        // the same event id at two customers is two events
        assertThat(alerts.findOne("other-co", "al-x").orElseThrow().event()).isNull();
    }

    @Test
    void alertPagesDoNotLoseThoseOfTheSameInstant() {
        for (int i = 0; i < 5; i++) {
            insert("alert_history", "alert_id", "al-" + i, "customer_id", "acme", "event_id", "e-" + i, "triggered_at", NOW);
        }

        assertThat(alerts.find("acme", AlertFilter.NONE, null, 2)).extracting(AlertRow::alertId).containsExactly("al-4", "al-3");
        assertThat(alerts.find("acme", AlertFilter.NONE, "al-3", 2)).extracting(AlertRow::alertId).containsExactly("al-2", "al-1");
        assertThat(alerts.find("acme", AlertFilter.NONE, "al-1", 2)).extracting(AlertRow::alertId).containsExactly("al-0");
        assertThat(alerts.find("other-co", AlertFilter.NONE, "al-3", 2)).isEmpty();
    }

    @Test
    void anAlertOutlivesTheRuleThatRaisedIt() {
        insert("alert_rules", "rule_id", "doomed", "customer_id", "acme", "name", "Doomed");
        insert("alert_history", "alert_id", "al-1", "customer_id", "acme", "event_id", "e-1", "rule_id", "doomed", "rule_name", "Doomed");

        jdbc.update("DELETE FROM alert_rules");

        AlertRow alert = alerts.findOne("acme", "al-1").orElseThrow();
        assertThat(alert.ruleId()).isNull();
        assertThat(alert.ruleName()).isEqualTo("Doomed");
    }

    @Test
    void statsCountOneCustomerOverOneWindowWithZeroFilledDays() {
        Instant to = Instant.parse("2026-09-04T00:00:00Z");
        Instant from = to.minus(Duration.ofDays(3));   // Sep 1 (a Tuesday), 2, 3
        event("s-1", "acme", Instant.parse("2026-09-01T10:00:00Z"), "user_id", "boris", "resource", "login",
                "risk_level", "MEDIUM", "controls", "SOC2:AC-2,SOC2:IA-2");
        event("s-2", "acme", Instant.parse("2026-09-01T11:30:00Z"), "user_id", "dana", "resource", "login",
                "risk_level", "CRITICAL", "anomalous", true, "controls", "SOC2:AC-2");
        event("s-3", "acme", Instant.parse("2026-09-03T23:59:59Z"), "event_type", "DATA_EXPORT", "user_id", "boris",
                "resource", "customers_table", "risk_level", "HIGH", "controls", "GDPR:Art-30");
        event("s-before", "acme", Instant.parse("2026-08-30T10:00:00Z"), "user_id", "boris", "risk_level", "LOW");
        event("s-after", "acme", to, "user_id", "boris", "risk_level", "LOW");
        event("s-other", "other-co", Instant.parse("2026-09-02T10:00:00Z"), "user_id", "x", "risk_level", "CRITICAL");
        insert("alert_history", "alert_id", "al-1", "customer_id", "acme", "event_id", "s-2",
                "triggered_at", Instant.parse("2026-09-01T11:30:01Z"), "delivery", "SENT");
        insert("alert_history", "alert_id", "al-2", "customer_id", "acme", "event_id", "s-3",
                "triggered_at", Instant.parse("2026-09-03T23:59:59.5Z"), "delivery", "FAILED");
        insert("alert_history", "alert_id", "al-x", "customer_id", "other-co", "event_id", "s-other",
                "triggered_at", Instant.parse("2026-09-02T10:00:01Z"), "delivery", "FAILED");

        Stats s = stats.stats("acme", from, to);

        assertThat(s.window()).isEqualTo(new Stats.Window(from, to));
        assertThat(s.totals()).isEqualTo(new Stats.Totals(3, 2, 1, 1, 1, 2));
        assertThat(s.previous()).isEqualTo(new Stats.Totals(1, 0, 0, 0, 0, 1));
        assertThat(s.perDay()).extracting(Stats.DayBucket::day)
                .containsExactly(LocalDate.of(2026, 9, 1), LocalDate.of(2026, 9, 2), LocalDate.of(2026, 9, 3));
        assertThat(s.perDay()).extracting(Stats.DayBucket::events).containsExactly(2L, 0L, 1L);
        assertThat(s.perDay()).extracting(Stats.DayBucket::alerts).containsExactly(1L, 0L, 1L);
        assertThat(s.perDay()).extracting(Stats.DayBucket::anomalous).containsExactly(1L, 0L, 0L);
        assertThat(s.perHour()).as("three days, so by the hour as well").hasSize(72);
        assertThat(s.perHour().get(11)).isEqualTo(new Stats.HourBucket(Instant.parse("2026-09-01T11:00:00Z"), 1, 1, 1,
                Map.of("LOW", 0L, "MEDIUM", 0L, "HIGH", 0L, "CRITICAL", 1L)));
        assertThat(s.perHour().stream().mapToLong(Stats.HourBucket::events).sum()).isEqualTo(3);
        assertThat(stats.stats("acme", from, to.plusSeconds(1)).perHour()).as("longer than that").isEmpty();
        assertThat(s.perDay().get(0).byRisk()).containsExactly(entry("LOW", 0L), entry("MEDIUM", 1L), entry("HIGH", 0L), entry("CRITICAL", 1L));
        assertThat(s.byType()).containsExactly(entry("AUTH_EVENT", 2L), entry("DATA_EXPORT", 1L));
        assertThat(s.byRisk()).containsExactly(entry("LOW", 0L), entry("MEDIUM", 1L), entry("HIGH", 1L), entry("CRITICAL", 1L));
        assertThat(s.byControl()).containsExactly(entry("SOC2:AC-2", 2L), entry("GDPR:Art-30", 1L), entry("SOC2:IA-2", 1L));
        assertThat(s.topUsers()).containsExactly(new Stats.NameCount("boris", 2), new Stats.NameCount("dana", 1));
        assertThat(s.topResources()).containsExactly(new Stats.NameCount("login", 2), new Stats.NameCount("customers_table", 1));
        assertThat(s.byHourOfWeek().get(1).subList(9, 13)).as("Tuesday morning").containsExactly(0L, 1L, 1L, 0L);
        assertThat(s.byHourOfWeek().get(3).get(23)).as("Thursday, just before midnight").isEqualTo(1);
    }

    @Test
    void operatorViewsSeeEveryTenantIncludingUnregisteredOnes() {
        insert("customers", "customer_id", "acme", "name", "Acme Corp");
        insert("customers", "customer_id", "quiet", "name", "Quiet Co");
        insert("alert_rules", "rule_id", "r-a", "customer_id", "acme", "name", "A");
        event("o-1", "acme", hoursAgo(2));
        event("o-2", "acme", hoursAgo(3 * 24));
        event("o-3", "acme", hoursAgo(30 * 24));
        event("o-r", "resistance", hoursAgo(1));
        insert("alert_history", "alert_id", "al-1", "customer_id", "acme", "event_id", "o-1", "triggered_at", hoursAgo(2));

        assertThat(operator.customers(NOW)).as("busiest first").containsExactly(
                new OperatorCustomer("acme", "Acme Corp", 1, 2, 1, 1, hoursAgo(2)),
                new OperatorCustomer("resistance", null, 1, 1, 0, 0, hoursAgo(1)),
                new OperatorCustomer("quiet", "Quiet Co", 0, 0, 0, 0, null));

        PlatformStats platform = operator.stats(NOW.minus(Duration.ofDays(7)), NOW);
        assertThat(platform.totals()).isEqualTo(new PlatformStats.Totals(3, 1, 2));
        assertThat(platform.perDay()).as("a window that starts at noon touches eight days").hasSize(8);
        assertThat(platform.perDay().get(7).eventsByCustomer()).isEqualTo(Map.of("acme", 1L, "resistance", 1L));
        assertThat(platform.perDay().stream().mapToLong(PlatformStats.DayBucket::events).sum()).isEqualTo(3);
        assertThat(platform.topCustomers()).containsExactly(new PlatformStats.CustomerCount("acme", "Acme Corp", 2, 1),
                new PlatformStats.CustomerCount("resistance", null, 1, 0));
        assertThat(platform.byCustomer()).containsExactly(entry("acme", "Acme Corp"), entry("resistance", null));
    }
}
