package com.auditflow.gateway.data;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.enums.RiskLevel;
import com.auditflow.common.model.AlertRule;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.ComplianceControl;
import com.auditflow.common.rules.RuleMatcher;
import com.auditflow.gateway.api.AuditLogRow;
import com.auditflow.gateway.api.EventContext;
import com.auditflow.gateway.api.RuleCheck;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.ResultSetExtractor;
import org.springframework.stereotype.Component;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

/**
 * How often would this rule have fired? Asks the same {@link RuleMatcher}
 * that alerting uses, about events the customer already has.
 *
 * <p>The database picks out the events with the right type and risk; the
 * condition is evaluated here, one event at a time, newest first. After
 * {@code audit.database.dry-run-events} of them it stops and says how far
 * back it got: an answer about the last two days helps more than an error
 * about the last seven.
 */
@Component
public class RuleDryRun {

    private static final int SAMPLE = 5;

    private final TenantJdbc tenant;
    private final HeavyWork heavy;
    private final int maxEvents;

    public RuleDryRun(TenantJdbc tenant, HeavyWork heavy,
                      @Value("${audit.database.dry-run-events:50000}") int maxEvents) {
        if (maxEvents < 1 || maxEvents == Integer.MAX_VALUE) {
            throw new IllegalArgumentException("audit.database.dry-run-events must allow a candidate and a look-ahead");
        }
        this.tenant = tenant;
        this.heavy = heavy;
        this.maxEvents = maxEvents;
    }

    public RuleCheck.DryRun run(RuleMatcher matcher, Instant from, Instant to) {
        AlertRule rule = matcher.rule();
        String customerId = rule.getCustomerId();
        // all types this version knows, rather than none: an event of any other cannot be asked about
        Set<EventType> types = rule.getEventType() == null
                ? EnumSet.allOf(EventType.class) : EnumSet.of(rule.getEventType());
        Query candidates = new Query("SELECT " + AuditLogRepository.ROW_COLUMNS + ", " + AuditLogRepository.CONTEXT_COLUMNS
                + " FROM audit_events WHERE customer_id = ? AND occurred_at >= ? AND occurred_at < ?", customerId, from, to)
                .andOneOf("event_type", names(types.stream()));
        if (rule.getRiskThreshold() != null) {
            candidates.andOneOf("risk_level", names(Arrays.stream(RiskLevel.values())
                    .filter(level -> level.compareTo(rule.getRiskThreshold()) >= 0)));
        }
        candidates.add(" ORDER BY occurred_at DESC, event_id DESC LIMIT ?", maxEvents + 1);

        return heavy.run(customerId, "a dry run", place -> tenant.read(customerId, place, jdbc -> {
            TenantJdbc.inOrderOfTheIndex(jdbc);
            Found found = jdbc.query(candidates.cursor(), (ResultSetExtractor<Found>) rs -> evaluate(matcher, rs));
            Instant reached = found.stoppedAt == null ? from : found.stoppedAt;
            long scanned = EventCounts.of(jdbc, customerId, reached, to).total();
            // A capped scan can end halfway through a timestamp. The rollup
            // includes every event at that instant, even the unvisited tail.
            if (found.cutoffId != null) {
                scanned -= jdbc.queryForObject("""
                        SELECT count(*) FROM audit_events
                        WHERE customer_id = ? AND occurred_at = ? AND event_id < ?""",
                        Long.class, customerId, Timestamp.from(reached), found.cutoffId);
            }
            return new RuleCheck.DryRun(reached, to, found.stoppedAt == null, scanned, found.matched, found.sample);
        }));
    }

    private static final class Found {
        private int matched;
        private final List<AuditLogRow> sample = new ArrayList<>();
        /** Null when every candidate was looked at. */
        private Instant stoppedAt;
        private String cutoffId;
    }

    private Found evaluate(RuleMatcher matcher, ResultSet rs) throws SQLException {
        Found found = new Found();
        AuditLogRow last = null;
        for (int looked = 0; rs.next(); looked++) {
            if (looked == maxEvents) {
                found.stoppedAt = last.occurredAt();
                if (rs.getTimestamp("occurred_at").toInstant().equals(found.stoppedAt)) {
                    found.cutoffId = last.eventId();
                }
                break;
            }
            AuditLogRow row = AuditLogRepository.ROW.mapRow(rs, looked);
            last = row;
            if (matcher.test(event(matcher.rule().getCustomerId(), row, AuditLogRepository.CONTEXT.mapRow(rs, looked)))) {
                found.matched++;
                if (found.sample.size() < SAMPLE) {
                    found.sample.add(row);
                }
            }
        }
        return found;
    }

    private static List<String> names(Stream<? extends Enum<?>> values) {
        return values.map(Enum::name).toList();
    }

    /** With every field a condition may mention, or a rule would match here and not in production. */
    private static AuditEvent event(String customerId, AuditLogRow row, EventContext context) {
        return AuditEvent.builder()
                .eventId(row.eventId()).customerId(customerId).sourceId(context.sourceId())
                .userId(row.userId()).sessionId(row.sessionId()).timestamp(row.occurredAt())
                .type(EventType.valueOf(row.eventType())).resource(row.resource()).action(row.action())
                .riskLevel(row.riskLevel() == null ? null : RiskLevel.valueOf(row.riskLevel()))
                .anomalous(row.anomalous()).controls(ComplianceControl.split(row.controls()))
                .ipAddress(context.ipAddress()).userAgent(context.userAgent()).location(context.location())
                .query(context.query()).tags(context.tags())
                .build();
    }
}
