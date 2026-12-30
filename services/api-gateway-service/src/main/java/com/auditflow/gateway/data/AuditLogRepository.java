package com.auditflow.gateway.data;

import com.auditflow.common.json.AuditJson;
import com.auditflow.gateway.api.AuditLogRow;
import com.auditflow.gateway.api.EventContext;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import tools.jackson.core.type.TypeReference;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** One customer's audit events, for reading. */
@Repository
public class AuditLogRepository {

    /**
     * What to list. Every field is optional; {@code q} is a piece of the
     * resource or the action, in any case.
     */
    public record AuditLogFilter(String eventType, String riskLevel, String userId, Boolean anomalous,
                                 String q, Instant from, Instant to) {

        public static final AuditLogFilter NONE = new AuditLogFilter(null, null, null, null, null, null, null);

        public static AuditLogFilter window(Instant from, Instant to) {
            return new AuditLogFilter(null, null, null, null, null, from, to);
        }

        /**
         * Indexes find a person and a period. For the rest every event is read until enough match,
         * also in the one of serious events: they may all be HIGH when CRITICAL is asked for.
         */
        boolean indexed() {
            return eventType == null && riskLevel == null && anomalous == null && q == null;
        }
    }

    public record RecordedEvent(AuditLogRow row, EventContext context) {
    }

    static final String ROW_COLUMNS = """
            event_id, user_id, session_id, occurred_at, event_type, resource, action,
            risk_level, anomalous, controls""";

    static final RowMapper<AuditLogRow> ROW = (rs, i) -> new AuditLogRow(
            rs.getString("event_id"), rs.getString("user_id"), rs.getString("session_id"),
            rs.getTimestamp("occurred_at").toInstant(), rs.getString("event_type"),
            rs.getString("resource"), rs.getString("action"), rs.getString("risk_level"),
            rs.getBoolean("anomalous"), rs.getString("controls"));

    static final String CONTEXT_COLUMNS = """
            ip_address, user_agent, location, query, tags, recorded_at, evidence_key, evidence_sha256, source_id""";

    static final RowMapper<EventContext> CONTEXT = (rs, i) -> {
        Timestamp recordedAt = rs.getTimestamp("recorded_at");
        return new EventContext(rs.getString("ip_address"), rs.getString("user_agent"), rs.getString("location"),
                rs.getString("query"), tags(rs.getString("tags")),
                recordedAt == null ? null : recordedAt.toInstant(),
                rs.getString("evidence_key"), rs.getString("evidence_sha256"), rs.getString("source_id"));
    };

    private static final TypeReference<Map<String, String>> TAGS = new TypeReference<>() {
    };

    private final TenantJdbc tenant;
    private final HeavyWork heavy;

    public AuditLogRepository(TenantJdbc tenant, HeavyWork heavy) {
        this.tenant = tenant;
        this.heavy = heavy;
    }

    /**
     * Newest first.
     *
     * @param olderThan an event id: only what comes after it in the list, for
     *                  the next page. Null starts at the top; an event that is
     *                  not there (any more) has nothing after it.
     */
    public List<AuditLogRow> find(String customerId, AuditLogFilter filter, String olderThan, int limit) {
        return filter.indexed() ? tenant.read(customerId, jdbc -> list(jdbc, customerId, filter, olderThan, limit))
                : heavy.lookUp(customerId, place -> tenant.read(customerId, place, jdbc -> list(jdbc, customerId, filter, olderThan, limit)));
    }

    private static List<AuditLogRow> list(JdbcOperations jdbc, String customerId, AuditLogFilter filter, String olderThan, int limit) {
        Query query = new Query("SELECT " + ROW_COLUMNS + " FROM audit_events WHERE customer_id = ?", customerId)
                .and("event_type = ?", filter.eventType())
                .and("risk_level = ?", filter.riskLevel())
                .and("user_id = ?", filter.userId())
                .and("anomalous = ?", filter.anomalous())
                .and("occurred_at >= ?", filter.from());
        if (filter.q() != null) {
            query.add(" AND (resource ILIKE ? OR action ILIKE ?)", containing(filter.q()), containing(filter.q()));
        }
        if (olderThan == null) {
            query.and("occurred_at < ?", filter.to());
        } else {
            List<Instant> at = jdbc.query("SELECT occurred_at FROM audit_events WHERE customer_id = ? AND event_id = ?",
                    (rs, i) -> rs.getTimestamp(1).toInstant(), customerId, olderThan);
            if (at.isEmpty()) {
                return List.of();
            }
            query.olderThan("occurred_at", at.get(0), "event_id", olderThan, filter.to());
        }
        query.add(" ORDER BY occurred_at DESC, event_id DESC LIMIT ?", limit);
        return filter.indexed() ? query.page(jdbc, ROW) : query.list(jdbc, ROW);
    }

    public Optional<RecordedEvent> findOne(String customerId, String eventId) {
        return tenant.read(customerId, jdbc -> jdbc.query(
                "SELECT " + ROW_COLUMNS + ", " + CONTEXT_COLUMNS
                        + " FROM audit_events WHERE customer_id = ? AND event_id = ?",
                (rs, i) -> new RecordedEvent(ROW.mapRow(rs, i), CONTEXT.mapRow(rs, i)),
                customerId, eventId)).stream().findFirst();
    }

    /** A "%" typed into the search box is a character to find, not a pattern to widen. */
    static String containing(String text) {
        return "%" + text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%";
    }

    static Map<String, String> tags(String json) {
        return json == null ? Map.of() : AuditJson.mapper().readValue(json, TAGS);
    }
}
