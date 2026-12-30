package com.auditflow.gateway.data;

import com.auditflow.gateway.api.AlertRow;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** One customer's alerts, with the event that raised each and what became of it. */
@Repository
public class AlertHistoryRepository {

    /** Optional narrowing of the list. */
    public record AlertFilter(String ruleId, String delivery, Instant from, Instant to) {

        public static final AlertFilter NONE = new AlertFilter(null, null, null, null);

        /** No index finds a customer's alerts by delivery, and the suppressed ones can be as many as the events. */
        boolean indexed() {
            return delivery == null;
        }
    }

    /**
     * The rule's name and channels are the ones it had when it fired.
     * Alerts from before those were recorded fall back to the rule as it is
     * now, if it still exists. A deleted rule has no ID here, because there
     * is nothing to look at any more.
     *
     * <p>The bounds and the order of the event leave only the primary key for a list. If the database
     * does not know a customer yet, it takes an index of all its events for as good, and reads them for each alert.
     */
    private static final String SELECT = """
            SELECT h.alert_id, r.rule_id, coalesce(h.rule_name, r.name) AS rule_name, h.event_id, h.triggered_at,
                   coalesce(h.channels, r.notification_channels) AS rule_channels, h.notified_channels,
                   h.delivery, h.delivered_at, h.evidence_key, h.evidence_sha256,
                   e.user_id, e.session_id, e.occurred_at, e.event_type, e.resource, e.action,
                   e.risk_level, e.anomalous, e.controls
            FROM alert_history h
            LEFT JOIN alert_rules r ON r.customer_id = h.customer_id AND r.rule_id = h.rule_id
            LEFT JOIN LATERAL (SELECT * FROM audit_events
                               WHERE customer_id = h.customer_id AND event_id >= h.event_id AND event_id <= h.event_id
                               ORDER BY event_id LIMIT 1) e
                ON e.evidence_key = h.evidence_key AND e.evidence_sha256 = h.evidence_sha256
            WHERE h.customer_id = ?""";

    private static final RowMapper<AlertRow> ALERT = (rs, i) -> {
        Timestamp deliveredAt = rs.getTimestamp("delivered_at");
        // retention may have purged the event; the alert outlives it
        boolean eventIsThere = rs.getTimestamp("occurred_at") != null;
        return new AlertRow(rs.getString("alert_id"), rs.getString("rule_id"), rs.getString("rule_name"),
                rs.getString("event_id"), rs.getTimestamp("triggered_at").toInstant(),
                rs.getString("rule_channels"), rs.getString("notified_channels"),
                rs.getString("delivery"), deliveredAt == null ? null : deliveredAt.toInstant(),
                rs.getString("evidence_key"), rs.getString("evidence_sha256"),
                eventIsThere ? AuditLogRepository.ROW.mapRow(rs, i) : null);
    };

    private final TenantJdbc tenant;
    private final HeavyWork heavy;

    public AlertHistoryRepository(TenantJdbc tenant, HeavyWork heavy) {
        this.tenant = tenant;
        this.heavy = heavy;
    }

    /** Newest first; {@code olderThan} is the id of the last alert already seen, or null. */
    public List<AlertRow> find(String customerId, AlertFilter filter, String olderThan, int limit) {
        return filter.indexed() ? tenant.read(customerId, jdbc -> list(jdbc, customerId, filter, olderThan, limit))
                : heavy.lookUp(customerId, place -> tenant.read(customerId, place, jdbc -> list(jdbc, customerId, filter, olderThan, limit)));
    }

    private static List<AlertRow> list(JdbcOperations jdbc, String customerId, AlertFilter filter, String olderThan, int limit) {
        Query query = new Query(SELECT, customerId)
                .and("h.rule_id = ?", filter.ruleId())
                .and("h.delivery = ?", filter.delivery())
                .and("h.triggered_at >= ?", filter.from());
        if (olderThan == null) {
            query.and("h.triggered_at < ?", filter.to());
        } else {
            List<Instant> at = jdbc.query("SELECT triggered_at FROM alert_history WHERE customer_id = ? AND alert_id = ?",
                    (rs, i) -> rs.getTimestamp(1).toInstant(), customerId, olderThan);
            if (at.isEmpty()) {
                return List.of();
            }
            query.olderThan("h.triggered_at", at.get(0), "h.alert_id", olderThan, filter.to());
        }
        query.add(" ORDER BY h.triggered_at DESC, h.alert_id DESC LIMIT ?", limit);
        return query.page(jdbc, ALERT);
    }

    public Optional<AlertRow> findOne(String customerId, String alertId) {
        return tenant.read(customerId, jdbc -> new Query(SELECT, customerId)
                .and("h.alert_id = ?", alertId).list(jdbc, ALERT)).stream().findFirst();
    }

    /** The alerts one event raised, newest first. */
    public List<AlertRow> findForEvent(String customerId, String eventId) {
        return tenant.read(customerId, jdbc -> new Query(SELECT, customerId)
                .and("h.event_id = ?", eventId)
                .add(" AND e.event_id IS NOT NULL")
                .add(" ORDER BY h.triggered_at DESC, h.alert_id DESC").list(jdbc, ALERT));
    }
}
