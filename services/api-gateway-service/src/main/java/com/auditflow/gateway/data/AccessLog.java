package com.auditflow.gateway.data;

import com.auditflow.common.json.AuditJson;
import com.auditflow.gateway.api.AccessLogEntry;
import com.auditflow.gateway.security.CurrentCustomer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Component;
import tools.jackson.core.type.TypeReference;

import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Each customer's record of who from outside looked at their data, who
 * took a report away, and who changed the rules that watch it. The
 * customer can read it; nobody can edit it through this service.
 *
 * <p>The entry is not a side effect that may or may not happen. A view is
 * recorded before the data is read, and a change in the same transaction
 * as the change, so if the entry cannot be written neither can happen.
 *
 * <p>Who did it is always whoever is signed in. Callers do not say.
 */
@Component
public class AccessLog {

    public enum Action { VIEWED, REPORT_DOWNLOADED, RULE_CREATED, RULE_CHANGED, RULE_DELETED }

    private static final Logger log = LoggerFactory.getLogger(AccessLog.class);

    private static final TypeReference<Map<String, Object>> DETAIL = new TypeReference<>() {
    };

    /** The operator's name stays with us. What a customer needs to know is that it was us, when, and why. */
    static final String OPERATOR = "AuditFlow operator";

    private static final RowMapper<AccessLogEntry> ENTRY = (rs, i) -> {
        boolean operator = rs.getBoolean("operator");
        String name = rs.getString("actor_name");
        String detail = rs.getString("detail");
        return new AccessLogEntry(rs.getString("entry_id"),
                rs.getTimestamp("at").toInstant(), rs.getTimestamp("last_at").toInstant(), rs.getInt("times"),
                operator ? OPERATOR : name == null ? rs.getString("actor") : name, operator,
                rs.getString("action"), rs.getString("target"), rs.getString("reason"),
                detail == null ? null : AuditJson.mapper().readValue(detail, DETAIL));
    };

    private final JdbcTemplate service;
    private final TenantJdbc tenant;
    private final CurrentCustomer caller;

    public AccessLog(JdbcTemplate service, TenantJdbc tenant, CurrentCustomer caller) {
        this.service = service;
        this.tenant = tenant;
        this.caller = caller;
    }

    /**
     * An operator is about to see something of this customer's. The same
     * person opening the same page for the same reason within the hour adds
     * to one entry.
     *
     * <p>Written with the service's own login, because a customer's scope
     * may add entries but not touch the ones there are.
     */
    public void viewed(String customerId, String target, String reason) {
        CurrentCustomer.Actor actor = caller.actor();
        String page = plain(target);
        Instant now = Instant.now();
        UUID entry = UUID.nameUUIDFromBytes(String.join("\0", customerId, actor.id(), page, reason,
                now.truncatedTo(ChronoUnit.HOURS).toString()).getBytes(StandardCharsets.UTF_8));
        service.queryForObject("SELECT record_support_view(?, ?, ?, ?, ?, ?, ?)",
                (rs, row) -> true, entry, customerId, Timestamp.from(now), actor.id(), actor.name(), page, reason);
        // Identifying details stay in the protected ledger. Only its id and action leave for service logs.
        log.info("access entry={} action={}", entry, Action.VIEWED);
    }

    /** A report is about to leave. Stored when this returns, also inside the transaction that reads the report. */
    public void downloaded(String customerId, String report, Map<String, ?> detail) {
        tenant.writeApart(customerId, jdbc -> {
            record(jdbc, customerId, Action.REPORT_DOWNLOADED, report, detail);
            return null;
        });
    }

    /** @param transaction the one that makes the change, from {@link TenantJdbc#write} */
    void record(JdbcOperations transaction, String customerId, Action action, String target, Map<String, ?> detail) {
        CurrentCustomer.Actor actor = caller.actor();
        String what = plain(target);
        Timestamp now = Timestamp.from(Instant.now());
        UUID entry = UUID.randomUUID();
        transaction.update("""
                INSERT INTO access_log (entry_id, customer_id, at, last_at, actor, actor_name, operator, action, target, detail)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb)""",
                entry, customerId, now, now, actor.id(), actor.name(), !customerId.equals(actor.customerId()),
                action.name(), what, AuditJson.mapper().writeValueAsString(detail));
        log.info("access entry={} action={}", entry, action);
    }

    /** Newest first; {@code olderThan} is the id of the last entry already seen, or null. */
    public List<AccessLogEntry> find(String customerId, UUID olderThan, int limit) {
        return tenant.read(customerId, jdbc -> {
            Query query = new Query("SELECT * FROM access_log WHERE customer_id = ?", customerId);
            if (olderThan != null) {
                List<Instant> at = jdbc.query("SELECT at FROM access_log WHERE customer_id = ? AND entry_id = ?",
                        (rs, i) -> rs.getTimestamp(1).toInstant(), customerId, olderThan);
                if (at.isEmpty()) {
                    return List.of();
                }
                query.olderThan("at", at.get(0), "entry_id", olderThan, null);
            }
            return query.add(" ORDER BY at DESC, entry_id DESC LIMIT ?", limit).page(jdbc, ENTRY);
        });
    }

    /** One line, and no longer than the column: part of it may come from a URL. */
    private static String plain(String target) {
        String line = target.replaceAll("\\p{Cntrl}", " ");
        return line.length() > 255 ? line.substring(0, 255) : line;
    }
}
