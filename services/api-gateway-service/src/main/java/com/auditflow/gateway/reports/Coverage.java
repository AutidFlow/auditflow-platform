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
import java.util.List;

/**
 * Whether a customer's period was fully collected, stored and kept.
 *
 * <p>Complete has to be proven: at least one source, and every source
 * active in the period covered from its start to its end, and everything
 * accepted from it stored. A known gap or loss makes the period
 * incomplete, and so does an interruption that could have cost anybody an
 * event. Anything else is unverified, and so is everything the ledger says
 * nothing about.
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
            status = Status.INCOMPLETE;
            confirmed = null;
        }
        Outstanding outstanding = outstanding();
        if (outstanding.pending > 0 || outstanding.lost > 0) {
            status = worse(status, outstanding.lost > 0 ? Status.INCOMPLETE : Status.UNVERIFIED);
            confirmed = earlier(confirmed, outstanding.earliest);
        }
        LeftOut setAside = setAside();
        LeftOut conflicts = conflicts();
        for (LeftOut events : List.of(setAside, conflicts)) {
            if (events.dated > 0) {
                status = Status.INCOMPLETE;
                confirmed = earlier(confirmed, events.earliest);
            }
            if (events.undated > 0) {
                status = worse(status, Status.UNVERIFIED);
                confirmed = null;
            }
        }
        if (confirmed != null && !confirmed.isAfter(from)) {
            confirmed = null;
        }
        return new ReportCoverage(status, confirmed, expiredBefore, outstanding.pending, outstanding.lost,
                setAside.dated, setAside.undated, conflicts.dated, conflicts.undated,
                interruptions.listed, interruptions.count, sources.stream().mapToInt(source -> source.gapCount).sum(),
                sources.stream().limit(LISTED_SOURCES).map(SourceCoverage::toApi).toList(), sources.size());
    }

    private List<SourceCoverage> sources() {
        // A source can deliver what happened before it was enrolled.
        // Look at every source: one that was not active can still have lost something dated in the period.
        List<SourceCoverage> sources = jdbc.query("""
                SELECT source_id, kind,
                       least(enrolled_at, earliest_event_at) < ? AND (retired_at IS NULL OR retired_at > ?) AS active
                FROM ingestion_sources WHERE customer_id = ? ORDER BY source_id""",
                (row, i) -> new SourceCoverage(row.getString("source_id"), row.getString("kind"), row.getBoolean("active")),
                Timestamp.from(to), Timestamp.from(from), customerId);
        sources.forEach(this::addSpans);
        return sources.stream().filter(source -> source.active || source.gapCount > 0)
                .sorted(Comparator.comparing(SourceCoverage::status).reversed()).toList();
    }

    /**
     * A source can have years of spans, so read those of the period only.
     * They are in the order of their ends. The first is the one that ends in
     * the period or later, and the one before it says where its gap starts.
     * The second that ends after the period begins after it too. Of those
     * behind that one, a report needs what is dated back into the period.
     * One source at a time, or Postgres expects too many rows to use the index.
     */
    private void addSpans(SourceCoverage source) {
        jdbc.query(TenantJdbc.cursor("""
                WITH period AS (
                    SELECT (SELECT span FROM source_coverage WHERE customer_id = ? AND source_id = ? AND covered_to >= ?
                            ORDER BY covered_to, span LIMIT 1) - 1 AS first,
                           (SELECT span FROM source_coverage WHERE customer_id = ? AND source_id = ? AND covered_to > ?
                            ORDER BY covered_to, span OFFSET 1 LIMIT 1) AS last)
                SELECT span, covered_from, covered_to, opened_because,
                       least(claimed_from, lag(covered_to) OVER (ORDER BY span)) AS gap_from
                FROM source_coverage
                WHERE customer_id = ? AND source_id = ? AND span >= (SELECT first FROM period)
                  AND span <= (SELECT coalesce(last, 2147483647) FROM period)
                UNION ALL
                SELECT span, covered_from, covered_to, opened_because, claimed_from
                FROM source_coverage
                WHERE customer_id = ? AND source_id = ? AND span > (SELECT last FROM period)
                  AND claimed_from < covered_from AND claimed_from <= ?
                ORDER BY span""",
                customerId, source.id, Timestamp.from(from), customerId, source.id, Timestamp.from(to),
                customerId, source.id, customerId, source.id, Timestamp.from(to)), (RowCallbackHandler) source::add);
    }

    /** They name nobody, and hold for every period that begins before they end. */
    private Interruptions interruptions() {
        Interruptions found = new Interruptions();
        jdbc.query("""
                SELECT to_at, reason, count(*) OVER () AS found
                FROM processing_interruptions WHERE to_at >= ?
                ORDER BY to_at DESC, reason LIMIT ?""", (RowCallbackHandler) row -> {
            found.listed.add(new Interruption(instant(row, "to_at"), row.getString("reason")));
            found.count = row.getInt("found");
        }, Timestamp.from(from), LISTED_INTERRUPTIONS);
        return found;
    }

    private static final class Interruptions {
        private final List<Interruption> listed = new ArrayList<>();
        private int count;
    }

    /** This customer's accepted events that storage does not have. The database refuses any other customer than the transaction's. */
    private Outstanding outstanding() {
        return jdbc.queryForObject("SELECT pending, lost, earliest FROM outstanding_events(?, ?, ?)",
                (row, i) -> new Outstanding(row.getLong("pending"), row.getLong("lost"), instant(row, "earliest")),
                customerId, Timestamp.from(from), Timestamp.from(to));
    }

    private record Outstanding(long pending, long lost, Instant earliest) {
    }

    /** @param undated those that may belong to the period, and nobody can tell */
    private record LeftOut(long dated, long undated, Instant earliest) {

        private static LeftOut of(ResultSet row, int number) throws SQLException {
            return new LeftOut(row.getLong("dated"), row.getLong("undated"), instant(row, "earliest"));
        }
    }

    /**
     * This customer's events that a consumer gave up on and that are still
     * not stored. One without a readable time counts by its arrival. If it
     * arrived after the period it may still belong there, because a source
     * that was offline delivers late.
     *
     * <p>Only the same content resolves it: stored, retired, or left out of
     * the report as a conflict, where it is counted instead. The same ID is
     * not enough, because another event may have won it. Without a digest on
     * both sides, the ID and the time have to do. A retired event has no time
     * left, but it is from before the horizon.
     */
    private LeftOut setAside() {
        return jdbc.queryForObject("""
                WITH missing AS (
                    SELECT event_id, coalesce(source_sha256, occurred_at::text, '') AS version, coalesce(occurred_at, ?) AS since,
                           coalesce(occurred_at, broker_at) >= ? AND coalesce(occurred_at, broker_at) < ? AS dated
                    FROM set_aside_events s
                    WHERE customer_id = ? AND consumer = 'enrichment' AND (occurred_at >= ? AND occurred_at < ?
                                               OR occurred_at IS NULL AND broker_at + interval '5 minutes' >= ?)
                      AND NOT EXISTS (SELECT FROM audit_events e WHERE e.customer_id = s.customer_id AND e.event_id = s.event_id
                                      AND coalesce(e.source_sha256 = s.source_sha256,
                                                   s.occurred_at IS NULL OR e.occurred_at = s.occurred_at))
                      AND NOT EXISTS (SELECT FROM retired_events e WHERE e.customer_id = s.customer_id AND e.event_id = s.event_id
                                      AND coalesce(e.source_sha256 = s.source_sha256, s.occurred_at IS NULL
                                                   OR s.occurred_at < (SELECT purged_before FROM retention_horizon)))
                      AND NOT EXISTS (SELECT FROM event_conflicts e WHERE e.customer_id = s.customer_id AND e.event_id = s.event_id
                                      AND e.source_sha256 = s.source_sha256))
                SELECT count(DISTINCT (event_id, version)) FILTER (WHERE dated AND event_id IS NOT NULL)
                           + count(*) FILTER (WHERE dated AND event_id IS NULL) AS dated,
                       count(DISTINCT (event_id, version)) FILTER (WHERE NOT dated AND event_id IS NOT NULL)
                           + count(*) FILTER (WHERE NOT dated AND event_id IS NULL) AS undated,
                       min(since) FILTER (WHERE dated) AS earliest
                FROM missing""",
                LeftOut::of,
                Timestamp.from(from), Timestamp.from(from), Timestamp.from(to),
                customerId, Timestamp.from(from), Timestamp.from(to), Timestamp.from(from));
    }

    /**
     * Accepted events that lost their ID to another version. A row without a
     * time is from before version 19. Its event happened no later than five
     * minutes after it was recorded, which is how far ahead intake lets a
     * source date one.
     */
    private LeftOut conflicts() {
        return jdbc.queryForObject("""
                SELECT count(at) AS dated, count(*) FILTER (WHERE undated) AS undated, min(at) AS earliest
                FROM (SELECT min(occurred_at) AS at, bool_or(occurred_at IS NULL) AS undated
                      FROM (SELECT event_id, evidence_sha256, occurred_at FROM event_conflicts
                            WHERE customer_id = ? AND occurred_at >= ? AND occurred_at < ?
                            UNION ALL
                            SELECT event_id, evidence_sha256, occurred_at FROM event_conflicts
                            WHERE customer_id = ? AND occurred_at IS NULL AND recorded_at >= ?) conflict
                      GROUP BY event_id, evidence_sha256) version""",
                LeftOut::of, customerId, Timestamp.from(from), Timestamp.from(to),
                customerId, Timestamp.from(from.minusSeconds(300)));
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
            Instant ends = instant(span, "covered_to");
            String reason = span.getString("opened_because");
            if (!reason.equals("FIRST_ENROLLMENT")) {
                gap(new Gap(instant(span, "gap_from"), starts, reason));
            }
            Instant first = starts.isBefore(from) ? from : starts;
            Instant last = ends.isAfter(to) ? to : ends;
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
