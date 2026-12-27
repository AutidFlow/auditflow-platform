package com.auditflow.gateway.reports;

import com.auditflow.gateway.api.ReportCoverage;
import com.auditflow.gateway.api.ReportCoverage.Gap;
import com.auditflow.gateway.api.ReportCoverage.Interruption;
import com.auditflow.gateway.api.ReportCoverage.Source;
import com.auditflow.gateway.api.ReportCoverage.Status;
import com.auditflow.gateway.data.EventCounts;
import com.auditflow.gateway.data.TenantJdbc;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.ResultSetExtractor;
import org.springframework.jdbc.core.RowCallbackHandler;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Whether a customer's period was fully collected, stored and kept.
 *
 * <p>Complete has to be proven: at least one source, and every source
 * active in the period covered and stored from its start to its end. What
 * is known to be missing makes the period incomplete. Anything else is
 * unverified, and so is everything the ledger says nothing about.
 */
final class Coverage {

    /** A list this long is cut. Its count, and the status, come from all of it. */
    private static final int LISTED_SOURCES = 50;
    private static final int LISTED_GAPS = 20;
    private static final int LISTED_INTERRUPTIONS = 20;

    private final JdbcOperations jdbc;
    private final String customerId;
    private final Instant from;
    private final Instant to;

    private Coverage(JdbcOperations jdbc, String customerId, Instant from, Instant to) {
        this.jdbc = jdbc;
        this.customerId = customerId;
        this.from = EventCounts.windowBound(from);
        this.to = EventCounts.windowBound(to);
    }

    /** For {@code [from, to)}, on the snapshot of the transaction that {@code jdbc} belongs to. */
    static ReportCoverage of(JdbcOperations jdbc, String customerId, Instant from, Instant to) {
        return new Coverage(jdbc, customerId, from, to).assess();
    }

    private ReportCoverage assess() {
        List<SourceCoverage> sources = sources();
        Status status = sources.isEmpty() ? Status.UNVERIFIED : Status.COMPLETE;
        Instant confirmed = sources.isEmpty() ? null : to;
        for (SourceCoverage source : sources) {
            status = worse(status, source.status());
            confirmed = earlier(confirmed, source.unbroken());
        }
        Interruptions interruptions = interruptions();
        Instant expiredBefore = expiredBefore();
        if (interruptions.count > 0 || expiredBefore != null) {
            // what is missing can be from any time up to then
            status = worse(status, interruptions.lost || expiredBefore != null ? Status.INCOMPLETE : Status.UNVERIFIED);
            confirmed = null;
        }
        SetAside setAside = setAside();
        if (setAside.dated > 0) {
            status = Status.INCOMPLETE;
            confirmed = earlier(confirmed, setAside.earliest);
        }
        if (setAside.undated > 0) {
            status = worse(status, Status.UNVERIFIED);
            confirmed = null;
        }
        if (confirmed != null && !confirmed.isAfter(from)) {
            confirmed = null;
        }
        return new ReportCoverage(status, confirmed, processedThrough(), expiredBefore, setAside.dated, setAside.undated,
                interruptions.listed, interruptions.count,
                sources.stream().limit(LISTED_SOURCES).map(SourceCoverage::toApi).toList(), sources.size());
    }

    private List<SourceCoverage> sources() {
        Map<String, SourceCoverage> sources = new LinkedHashMap<>();
        // A later claim that is not processed yet does not take back an earlier one that is.
        // Read every source: one that was not active can still have lost something dated in the period.
        jdbc.query(TenantJdbc.cursor("""
                SELECT s.source_id, s.kind, s.enrolled_at < ? AND (s.retired_at IS NULL OR s.retired_at > ?) AS active,
                       c.gap_from, c.covered_from, c.opened_because, c.processed
                FROM ingestion_sources s
                LEFT JOIN (
                    SELECT source_id, span, covered_from, opened_because,
                           least(claimed_from, lag(covered_to) OVER (PARTITION BY source_id ORDER BY span)) AS gap_from,
                           CASE WHEN p.through >= confirmed_at THEN covered_to
                                WHEN p.through >= checking_at THEN checking_to
                                ELSE processed_to END AS processed
                    FROM source_coverage LEFT JOIN processing_confirmed p ON true
                    WHERE customer_id = ?) c ON c.source_id = s.source_id
                WHERE s.customer_id = ?
                ORDER BY s.source_id, c.span""",
                Timestamp.from(to), Timestamp.from(from), customerId, customerId), (RowCallbackHandler) row -> {
            String id = row.getString("source_id");
            String kind = row.getString("kind");
            boolean active = row.getBoolean("active");
            sources.computeIfAbsent(id, key -> new SourceCoverage(id, kind, active)).add(row);
        });
        return sources.values().stream().filter(source -> source.active || source.gapCount > 0)
                .sorted(Comparator.comparing(SourceCoverage::status).reversed()).toList();
    }

    /** They name nobody, and hold for every period that begins before they end. */
    private Interruptions interruptions() {
        Interruptions found = new Interruptions();
        jdbc.query("""
                SELECT to_at, reason, count(*) OVER () AS found, bool_or(reason <> 'UNATTRIBUTED_RECORD') OVER () AS lost
                FROM processing_interruptions WHERE to_at >= ?
                ORDER BY reason = 'UNATTRIBUTED_RECORD', to_at DESC LIMIT ?""", (RowCallbackHandler) row -> {
            found.listed.add(new Interruption(instant(row, "to_at"), row.getString("reason")));
            found.count = row.getInt("found");
            found.lost = row.getBoolean("lost");
        }, Timestamp.from(from), LISTED_INTERRUPTIONS);
        return found;
    }

    private static final class Interruptions {
        private final List<Interruption> listed = new ArrayList<>();
        private int count;
        private boolean lost;
    }

    /**
     * This customer's events that a consumer gave up on and that are still
     * not stored. One without a readable time counts by its arrival. If it
     * arrived after the period it may still belong there, because a source
     * that was offline delivers late.
     *
     * <p>A stored event with the same ID resolves it only if it has the same
     * time too. Another one won that ID, and this one is in no report. A
     * retired event has no time left, but it is from before the horizon.
     */
    private SetAside setAside() {
        return jdbc.queryForObject("""
                WITH missing AS (
                    SELECT event_id, coalesce(occurred_at, ?) AS since,
                           coalesce(occurred_at, broker_at) >= ? AND coalesce(occurred_at, broker_at) < ? AS dated
                    FROM set_aside_events s
                    WHERE customer_id = ? AND (occurred_at >= ? AND occurred_at < ?
                                               OR occurred_at IS NULL AND broker_at + interval '5 minutes' >= ?)
                      AND NOT EXISTS (SELECT FROM audit_events e WHERE e.customer_id = s.customer_id AND e.event_id = s.event_id
                                      AND (s.occurred_at IS NULL OR e.occurred_at = s.occurred_at))
                      AND NOT EXISTS (SELECT FROM retired_events e WHERE e.customer_id = s.customer_id AND e.event_id = s.event_id
                                      AND (s.occurred_at IS NULL
                                           OR s.occurred_at < (SELECT purged_before FROM retention_horizon))))
                SELECT count(DISTINCT (event_id, since)) FILTER (WHERE dated AND event_id IS NOT NULL)
                           + count(*) FILTER (WHERE dated AND event_id IS NULL) AS dated,
                       count(DISTINCT event_id) FILTER (WHERE NOT dated)
                           + count(*) FILTER (WHERE NOT dated AND event_id IS NULL) AS undated,
                       min(since) FILTER (WHERE dated) AS earliest
                FROM missing""",
                (row, i) -> new SetAside(row.getLong("dated"), row.getLong("undated"), instant(row, "earliest")),
                Timestamp.from(from), Timestamp.from(from), Timestamp.from(to),
                customerId, Timestamp.from(from), Timestamp.from(to), Timestamp.from(from));
    }

    private record SetAside(long dated, long undated, Instant earliest) {
    }

    private Instant processedThrough() {
        return jdbc.query("SELECT through FROM processing_confirmed",
                (ResultSetExtractor<Instant>) row -> row.next() ? instant(row, "through") : null);
    }

    /** How far retention reaches into the period, or null if it does not. */
    private Instant expiredBefore() {
        return jdbc.query("SELECT purged_before FROM retention_horizon WHERE purged_before > ?",
                (ResultSetExtractor<Instant>) row -> row.next() ? instant(row, "purged_before") : null, Timestamp.from(from));
    }

    private static Status worse(Status one, Status other) {
        return one.compareTo(other) >= 0 ? one : other;
    }

    /** Null is before everything. */
    private static Instant earlier(Instant one, Instant other) {
        return one == null || other == null ? null : one.isBefore(other) ? one : other;
    }

    private static Instant instant(ResultSet row, String column) throws SQLException {
        Timestamp at = row.getTimestamp(column);
        return at == null ? null : at.toInstant();
    }

    /** One source, from its spans in order. */
    private final class SourceCoverage {

        private final String id;
        private final String kind;
        private final boolean active;
        private Instant coveredFrom;
        private Instant coveredThrough;
        /** Where the coverage that includes the start of the period ends. */
        private Instant unbroken;

        /** The earliest; {@link #gapCount} knows the rest. */
        private final List<Gap> gaps = new ArrayList<>();
        private int gapCount;
        private Instant firstGap;

        private SourceCoverage(String id, String kind, boolean active) {
            this.id = id;
            this.kind = kind;
            this.active = active;
        }

        private void add(ResultSet span) throws SQLException {
            Instant starts = instant(span, "covered_from");
            Instant processed = instant(span, "processed");
            if (starts == null) {
                return;
            }
            String reason = span.getString("opened_because");
            if (!reason.equals("FIRST_ENROLLMENT")) {
                gap(new Gap(instant(span, "gap_from"), starts, reason));
            }
            if (processed == null) {
                return;
            }
            Instant first = starts.isBefore(from) ? from : starts;
            Instant last = processed.isAfter(to) ? to : processed;
            if (first.isBefore(last)) {
                coveredFrom = coveredFrom == null ? first : coveredFrom;
                coveredThrough = last;
                if (!starts.isAfter(from)) {
                    unbroken = last;
                }
            }
        }

        /** Both ends belong to a gap, which can be a single moment. */
        private void gap(Gap gap) {
            if (gap.from().isAfter(to) || gap.to().isBefore(from)) {
                return;
            }
            gapCount++;
            if (gaps.size() < LISTED_GAPS) {
                gaps.add(gap);
            }
            // a later span can date its loss before the one that an earlier span reported
            firstGap = firstGap == null ? gap.from() : earlier(firstGap, gap.from());
        }

        private Instant unbroken() {
            return firstGap == null ? unbroken : earlier(unbroken, firstGap);
        }

        private Status status() {
            return gapCount > 0 ? Status.INCOMPLETE : to.equals(unbroken()) ? Status.COMPLETE : Status.UNVERIFIED;
        }

        private Source toApi() {
            return new Source(id, kind, status(), coveredFrom, coveredThrough, List.copyOf(gaps), gapCount);
        }
    }
}
