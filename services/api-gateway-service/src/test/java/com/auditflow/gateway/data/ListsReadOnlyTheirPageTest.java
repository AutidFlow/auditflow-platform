package com.auditflow.gateway.data;

import com.auditflow.common.controls.ControlCatalogue;
import com.auditflow.common.controls.ControlCatalogue.Framework;
import com.auditflow.common.enums.RiskLevel;
import com.auditflow.common.model.AlertRule;
import com.auditflow.common.rules.RuleMatcher;
import com.auditflow.gateway.DatabaseTest;
import com.auditflow.gateway.data.AlertHistoryRepository.AlertFilter;
import com.auditflow.gateway.data.AuditLogRepository.AuditLogFilter;
import com.auditflow.gateway.reports.EvidenceReports;
import com.auditflow.gateway.security.CurrentCustomer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

import java.io.IOException;
import java.io.OutputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Lists that no limit holds back read about as many rows as they return.
 * A customer chooses the times of its events, so it can give one instant
 * to as many of them as it likes.
 */
class ListsReadOnlyTheirPageTest extends DatabaseTest {

    private static final Instant AT = Instant.parse("2026-08-01T00:00:00Z");
    private static final int ROWS = 20_000;
    private static final int PAGE = 50;
    /** The page, its cursor and what the joins of an alert add. */
    private static final int ENOUGH = 5 * PAGE;

    /** The gateway's queries on one connection, because only it can publish what it has read. */
    private SingleConnectionDataSource connection;
    private AuditLogRepository events;
    private AlertHistoryRepository alerts;
    private AccessLog accessLog;
    @Autowired
    private TenantJdbc entries;
    private TenantJdbc tenant;
    private HeavyWork heavy;

    @BeforeEach
    void manyRowsOfOneInstant() {
        for (String rule : List.of("rule-0", "rule-1")) {
            insert("alert_rules", "rule_id", rule, "customer_id", "acme", "name", rule);
        }
        // Postgres may read a table of a few rules as a whole for every alert. Whether it does depends on when it last counted the rows.
        jdbc.update("""
                INSERT INTO alert_rules (rule_id, customer_id, name)
                SELECT 'more-' || i, CASE WHEN i % 2 = 0 THEN 'acme' ELSE 'beta' END, 'more-' || i FROM generate_series(1, 5000) i""");
        jdbc.update("""
                INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type, user_id)
                SELECT 'e-' || lpad(i::text, 6, '0'), 'acme', ?::timestamptz, 'AUTH_EVENT', 'user-' || i % 2
                FROM generate_series(1, ?) i""", AT.toString(), ROWS);
        jdbc.update("""
                INSERT INTO alert_history (alert_id, event_id, customer_id, rule_id, triggered_at)
                SELECT 'a-' || lpad(i::text, 6, '0'), 'e-' || lpad(i::text, 6, '0'), 'acme', 'rule-' || i % 2, ?::timestamptz
                FROM generate_series(1, ?) i""", AT.toString(), ROWS);
        jdbc.update("""
                INSERT INTO access_log (entry_id, customer_id, at, last_at, actor, operator, action, target)
                SELECT lpad(i::text, 32, '0')::uuid, 'acme', ?::timestamptz, ?::timestamptz, 'admin', false, 'RULE_CHANGED', 'r'
                FROM generate_series(1, ?) i""", AT.toString(), AT.toString(), ROWS);
        jdbc.execute("ANALYZE alert_rules, audit_events, alert_history, access_log");
        awaitOwnReads();

        String url = jdbc.execute((ConnectionCallback<String>) c -> c.getMetaData().getURL());
        connection = new SingleConnectionDataSource(url + "&prepareThreshold=1", "gateway", "restricted", true);
        JdbcTemplate service = new JdbcTemplate(connection);
        tenant = new TenantJdbc(service, new DataSourceTransactionManager(connection),
                Duration.ofSeconds(10), Duration.ofSeconds(30));
        heavy = new HeavyWork(4, 4, 10, new SimpleMeterRegistry());
        events = new AuditLogRepository(tenant, heavy);
        alerts = new AlertHistoryRepository(tenant, heavy);
        accessLog = new AccessLog(service, tenant, null);
    }

    /** Deleted rows keep their pages, and other tests look at what the planner makes of the size. */
    @AfterEach
    void leaveNoDeadRows() {
        connection.destroy();
        jdbc.execute("TRUNCATE alert_rules, audit_events, audit_event_counts, alert_history, access_log");
    }

    @Test
    void events() {
        Instant before = AT.minusSeconds(60);
        Instant after = AT.plusSeconds(60);
        for (String user : new String[]{null, "user-1"}) {
            for (Instant[] period : new Instant[][]{{null, null}, {before, null}, {null, after}, {before, after}}) {
                AuditLogFilter filter = new AuditLogFilter(null, null, user, null, null, period[0], period[1]);
                for (String cursor : new String[]{null, "e-010000", "e-000100"}) {
                    assertReadsItsPage(filter + " after " + cursor, () -> events.find("acme", filter, cursor, PAGE));
                }
            }
        }
    }

    /** Whoever asks chooses both, so either can be the one that leaves less to read. */
    @Test
    void theNextPageOfAPeriodThatEndsBeforeTheLastOne() {
        event("newer", "acme", AT.plusSeconds(10));
        event("older", "acme", AT.minusSeconds(10));
        AuditLogFilter untilThen = AuditLogFilter.window(null, AT);

        assertThat(reads(() -> assertThat(events.find("acme", untilThen, "newer", PAGE))
                .extracting(row -> row.eventId()).containsExactly("older"))).isLessThanOrEqualTo(ENOUGH);
    }

    @Test
    void alerts() {
        Instant before = AT.minusSeconds(60);
        Instant after = AT.plusSeconds(60);
        for (String rule : new String[]{null, "rule-1"}) {
            for (Instant[] period : new Instant[][]{{null, null}, {before, null}, {null, after}, {before, after}}) {
                AlertFilter filter = new AlertFilter(rule, null, period[0], period[1]);
                for (String cursor : new String[]{null, "a-010000", "a-000100"}) {
                    assertReadsItsPage(filter + " after " + cursor, () -> alerts.find("acme", filter, cursor, PAGE));
                }
            }
        }
    }

    @Test
    void theAccessLog() {
        for (UUID cursor : new UUID[]{null, UUID.fromString("00000000-0000-0000-0000-000000010000")}) {
            assertReadsItsPage("after " + cursor, () -> accessLog.find("acme", cursor, PAGE));
        }
    }

    /**
     * What to look for is no part of an index, so such a list may have to read a whole period. It must not do
     * so if the first rows match already, also while the database does not know yet how many events there are.
     */
    @Test
    void searchesStopWhenTheirPageIsFull() {
        jdbc.update("""
                INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type, risk_level, resource, anomalous, evidence_key, evidence_sha256)
                SELECT 'e-' || i, 'beta', ?::timestamptz + i * interval '1 second', 'AUTH_EVENT', 'LOW', 'orders', true, 'customer_id=beta/1', repeat('a', 64)
                FROM generate_series(1, ?) i""", AT.toString(), ROWS);
        insert("alert_rules", "rule_id", "rule-2", "customer_id", "beta", "name", "rule-2");
        jdbc.update("""
                INSERT INTO alert_history (alert_id, event_id, customer_id, rule_id, triggered_at, delivery, evidence_key, evidence_sha256)
                SELECT 'b-' || i, 'e-' || i, 'beta', 'rule-2', ?::timestamptz + i * interval '1 second', 'FAILED', 'customer_id=beta/1', repeat('a', 64)
                FROM generate_series(1, ?) i""", AT.toString(), ROWS);
        awaitOwnReads();
        Instant to = AT.plusSeconds(ROWS + 1);
        for (AuditLogFilter filter : List.of(new AuditLogFilter(null, null, null, null, "ORDER", AT, to),
                new AuditLogFilter("AUTH_EVENT", null, null, null, null, AT, to),
                new AuditLogFilter(null, "LOW", null, null, null, AT, to),
                new AuditLogFilter(null, null, null, true, null, AT, to))) {
            assertReadsItsPage(filter.toString(), () -> events.find("beta", filter, null, PAGE));
        }
        for (String delivery : new String[]{null, "FAILED"}) {
            AlertFilter filter = new AlertFilter(null, delivery, AT, to);
            assertReadsItsPage(filter.toString(), () -> alerts.find("beta", filter, null, PAGE));
        }
        assertThat(alerts.find("beta", AlertFilter.NONE, null, PAGE)).hasSize(PAGE)
                .allSatisfy(alert -> assertThat(alert.event().eventId()).isEqualTo(alert.eventId()));
    }

    /** They read on only as far as they have to. If they had to sort first, a customer with many events would never get a first line. */
    @Test
    void reportsAndDryRuns() throws Exception {
        jdbc.update("""
                INSERT INTO audit_events (event_id, customer_id, occurred_at, event_type, risk_level, resource, controls)
                SELECT 'e-' || i, 'beta', ?::timestamptz + i * interval '1 second', 'AUTH_EVENT', 'HIGH', repeat('x', 300), 'SOC2:CC6.1'
                FROM generate_series(1, ?) i""", AT.toString(), ROWS);
        Framework soc2 = ControlCatalogue.standard().framework("SOC2").orElseThrow();
        // The entry of a download has a connection of its own
        AccessLog record = new AccessLog(serviceJdbc, entries, new CurrentCustomer() {
            @Override
            public Actor actor() {
                return new Actor("beta", "analyst", null);
            }
        });
        EvidenceReports reports = new EvidenceReports(tenant, heavy, record, Duration.ofMinutes(1));
        RuleDryRun dryRun = new RuleDryRun(tenant, heavy, 100);
        RuleMatcher rule = RuleMatcher.of(AlertRule.builder().ruleId("draft").customerId("beta").name("draft").riskThreshold(RiskLevel.HIGH).build());
        Instant to = AT.plusSeconds(ROWS + 1);
        jdbc.execute("ANALYZE audit_events, audit_event_counts");
        awaitOwnReads();
        for (String plan : List.of("force_custom_plan", "force_generic_plan")) {
            new JdbcTemplate(connection).execute("SET plan_cache_mode = " + plan);
            assertThat(reads(() -> assertThatThrownBy(() -> reports.write("beta", soc2, AT, to, EvidenceReports.Format.CSV, coverage -> new OutputStream() {
                @Override
                public void write(int b) throws IOException {
                    throw new IOException("gone");
                }
            })).hasMessage("gone"))).as("rows read for the first lines of a report, " + plan).isLessThan(3_000);
            assertThat(reads(() -> assertThat(dryRun.run(rule, AT, to).matched()).isEqualTo(100)))
                    .as("rows read for a dry run, " + plan).isLessThan(3_000);
        }
    }

    /** A connection publishes what it has read at the latest when it ends. */
    private void awaitOwnReads() {
        await().until(() -> jdbc.queryForObject("SELECT count(*) = 1 FROM pg_stat_activity WHERE usename = current_user", Boolean.class));
    }

    private void assertReadsItsPage(String list, Supplier<List<?>> page) {
        // A query that is asked often gets a plan that does not know its values
        for (String plan : List.of("force_custom_plan", "force_generic_plan")) {
            new JdbcTemplate(connection).execute("SET plan_cache_mode = " + plan);
            List<Object> found = new ArrayList<>();
            assertThat(reads(() -> {
                found.clear();
                found.addAll(page.get());
            })).as("rows read for " + list + ", " + plan).isLessThanOrEqualTo(ENOUGH);
            assertThat(found).as(list).hasSize(PAGE);
        }
    }

    /** Sessions of other tests publish what they have read at any time. That only adds to it, so the least is closest. */
    private long reads(Runnable request) {
        return LongStream.generate(() -> {
            long before = rowsRead();
            request.run();
            return rowsRead() - before;
        }).limit(3).min().orElseThrow();
    }

    private long rowsRead() {
        new JdbcTemplate(connection).execute("SELECT pg_stat_force_next_flush()");
        return jdbc.queryForObject("SELECT sum(seq_tup_read + idx_tup_fetch) FROM pg_stat_user_tables", Long.class);
    }
}
