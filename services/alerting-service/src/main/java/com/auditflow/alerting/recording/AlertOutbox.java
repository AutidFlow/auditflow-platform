package com.auditflow.alerting.recording;

import com.auditflow.alerting.matching.Match;
import com.auditflow.common.json.EvidenceJson;
import com.auditflow.common.rules.AlertRuleRows;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * The alert_history table: the record of every alert that was raised, and
 * the queue of those somebody still has to be told about.
 *
 * <p>The thread that reads Kafka only {@linkplain #record records}. A
 * sender {@linkplain #claim claims} an alert. Each bounded channel attempt
 * holds a lock on just that alert through approval, send and checkpoint.
 * Claimants skip locked rows even if the lease expires. A dead sender's
 * row becomes due once its connection is gone and its lease has expired.
 * A crash between external acceptance and commit can still cause a duplicate.
 *
 * <p>All times are the database's, so replicas need not agree on the clock.
 */
@Component
public class AlertOutbox {

    /**
     * One consumer at a time decides about a rule. Kafka keys by customer,
     * so two only meet while a partition changes hands, but then both would
     * find no recent alert and both would page. It also holds off a delete
     * of the rule until its alerts are in.
     *
     * <p>A statement of its own, because one that waits for a lock goes on
     * with the table as it was before the wait, without the very row it
     * waited for.
     */
    private static final String LOCK_RULES =
            "SELECT customer_id, rule_id FROM alert_rules WHERE rule_id = ANY (?) ORDER BY rule_id FOR NO KEY UPDATE";

    private record RuleKey(String customerId, String ruleId) {
        static RuleKey of(Match match) {
            return new RuleKey(match.rule().getCustomerId(), match.rule().getRuleId());
        }
    }

    /**
     * After an alert its rule is quiet for the length of the cool-down. A
     * suppressed alert has no next attempt, and next_attempt_at holds the
     * end of that quiet instead. So the latest alert of a rule always knows
     * it, and one look is enough, also when an attack has just added a
     * hundred thousand suppressed ones.
     *
     * <p>The equal bounds on rule_id describe one rule. Keeping it in the
     * sort order lets Postgres use (customer_id, rule_id, triggered_at)
     * even before statistics catch up with a burst. With simple equality
     * it can pick the customer's time index and walk past every alert of a
     * different rule, once for every event in the batch.
     *
     * <p>The second lookup is for a rule that is gone: that took the rule_id
     * off its alerts, and leaves the name to know them by.
     */
    static final String INSERT = """
            WITH candidates AS MATERIALIZED (
                SELECT i.*, alert_evidence_key(customer_id, event_id, evidence_sha256) AS evidence_key
                FROM unnest(?, ?, ?, ?, ?, ?, ?) WITH ORDINALITY
                    AS i (alert_id, customer_id, event_id, rule_id, rule_name, channels, evidence_sha256, position)
                WHERE NOT EXISTS (SELECT 1 FROM alert_history h WHERE h.alert_id = i.alert_id)
            ), incoming AS (
                SELECT i.*, ? * interval '1 millisecond' AS cooldown,
                       row_number() OVER (PARTITION BY customer_id, rule_id, CASE WHEN rule_id IS NULL THEN rule_name END
                                          ORDER BY position) AS nth
                FROM candidates i WHERE evidence_key IS NOT NULL
            ), judged AS (
                SELECT i.*, CASE WHEN latest.quiet_until > statement_timestamp() THEN latest.quiet_until
                                 WHEN nth > 1 AND cooldown > interval '0' THEN statement_timestamp() + cooldown
                            END AS quiet_until
                FROM incoming i
                LEFT JOIN LATERAL (
                    (SELECT CASE h.delivery WHEN 'SUPPRESSED' THEN h.next_attempt_at
                                            ELSE h.triggered_at + i.cooldown END AS quiet_until
                     FROM alert_history h
                     WHERE h.customer_id = i.customer_id AND h.rule_id BETWEEN i.rule_id AND i.rule_id
                     ORDER BY h.rule_id, h.triggered_at DESC LIMIT 1)
                    UNION ALL
                    (SELECT CASE h.delivery WHEN 'SUPPRESSED' THEN h.next_attempt_at
                                            ELSE h.triggered_at + i.cooldown END
                     FROM alert_history h
                     WHERE i.rule_id IS NULL
                       AND h.customer_id = i.customer_id AND h.rule_id IS NULL AND h.rule_name = i.rule_name
                     ORDER BY h.triggered_at DESC LIMIT 1)
                ) latest ON true
            )
            INSERT INTO alert_history (alert_id, customer_id, event_id, rule_id, rule_name, channels,
                                       evidence_key, evidence_sha256, triggered_at, delivery, next_attempt_at)
            SELECT alert_id, customer_id, event_id, rule_id, rule_name, channels,
                   evidence_key, evidence_sha256, statement_timestamp(),
                   CASE WHEN quiet_until IS NULL THEN 'PENDING' ELSE 'SUPPRESSED' END,
                   coalesce(quiet_until, statement_timestamp())
            FROM judged
            ON CONFLICT (alert_id) DO NOTHING
            """;

    /**
     * Fair by construction: each customer has one alert in the draw, its
     * oldest, and the draw is random. A customer with a thousand alerts due
     * gets no more turns than one with a single alert, and no order among
     * customers can be last every time.
     *
     * <p>"Due" is asked twice. Between reading a row and locking it another
     * replica can have claimed it, and Postgres re-checks only the
     * conditions of the query that takes the lock.
     *
     * <p>Suppressed alerts are counted from the last one that anybody was
     * told about, because one that nobody got did not say how many there
     * were either. But a webhook that broke last month must not have every
     * claim count the month, while all the other customers wait.
     */
    static final String CLAIM = """
            WITH oldest AS (
                SELECT DISTINCT ON (customer_id) alert_id
                FROM alert_history
                WHERE delivery = 'PENDING' AND evidence_sha256 IS NOT NULL
                  AND next_attempt_at <= now() AND customer_id <> ALL (?)
                ORDER BY customer_id, next_attempt_at
            ), drawn AS (
                SELECT alert_id
                FROM alert_history
                WHERE alert_id IN (SELECT alert_id FROM oldest)
                  AND delivery = 'PENDING' AND next_attempt_at <= now()
                ORDER BY random()
                LIMIT ?
                FOR UPDATE SKIP LOCKED
            ), claimed AS (
                UPDATE alert_history
                SET attempts = attempts + 1, next_attempt_at = now() + ? * interval '1 millisecond'
                WHERE alert_id IN (SELECT alert_id FROM drawn)
                RETURNING *, triggered_at - ? * interval '1 millisecond' AS counted_from
            )
            SELECT c.alert_id, c.customer_id, c.rule_name, c.channels, c.notified_channels, c.attempts,
                   e.event_type, e.action, e.risk_level, coalesce(e.occurred_at, c.triggered_at) AS occurred_at,
                   (SELECT count(*) FROM alert_history s
                    WHERE s.customer_id = c.customer_id AND s.rule_id = c.rule_id AND s.delivery = 'SUPPRESSED'
                      AND s.triggered_at < c.triggered_at
                      AND s.triggered_at >= (SELECT coalesce(max(t.triggered_at), c.counted_from)
                                             FROM alert_history t
                                             WHERE t.customer_id = c.customer_id AND t.rule_id = c.rule_id
                                               AND t.delivered_at IS NOT NULL
                                               AND t.triggered_at < c.triggered_at
                                               AND t.triggered_at >= c.counted_from)) AS suppressed
            FROM claimed c
            LEFT JOIN audit_events e ON e.customer_id = c.customer_id AND e.event_id = c.event_id
                AND c.evidence_key = alert_evidence_key(e.customer_id, e.event_id, c.evidence_sha256, false)
            """;

    /** How far back to count suppressed alerts, in cool-downs: an hour, by default. */
    private static final int COOLDOWNS_COUNTED = 12;

    /** The attempt number tells our claim from a later one, made because ours had expired. */
    private static final String SETTLE = """
            UPDATE alert_history
            SET delivery = ?, notified_channels = ?,
                delivered_at = CASE WHEN ? AND notified_channels IS DISTINCT FROM ?
                                    THEN clock_timestamp() ELSE delivered_at END,
                next_attempt_at = clock_timestamp() + ? * interval '1 millisecond'
            WHERE alert_id = ? AND customer_id = ? AND delivery = 'PENDING' AND attempts = ?
            """;

    private static final RowMapper<Alert> ALERT = (rs, i) -> new Alert(
            rs.getString("alert_id"), rs.getString("customer_id"), rs.getString("rule_name"),
            AlertRuleRows.splitChannels(rs.getString("channels")),
            AlertRuleRows.splitChannels(rs.getString("notified_channels")),
            rs.getInt("attempts"),
            rs.getString("event_type"), rs.getString("action"), rs.getString("risk_level"),
            rs.getTimestamp("occurred_at").toInstant(), rs.getLong("suppressed"));

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final Duration cooldown;
    private volatile Runnable listener = () -> {
    };

    /** @param cooldown how long after an alert the next ones of the same rule are kept to ourselves; zero for never */
    public AlertOutbox(JdbcTemplate jdbc, PlatformTransactionManager transactions,
                       @Value("${audit.alerting.cooldown}") Duration cooldown) {
        this.jdbc = jdbc;
        this.transaction = new TransactionTemplate(transactions);
        this.cooldown = cooldown;
    }

    /** Has this run after every commit of new alerts, so that they need not wait to be looked for. */
    public void whenRecorded(Runnable listener) {
        this.listener = listener;
    }

    /**
     * Writes one alert per match and returns once they are committed.
     *
     * <p>The same rule and event are the same alert however often they
     * arrive. When the rule already raised one within the cool-down, this
     * one is recorded as SUPPRESSED: the console shows it, nobody is told.
     */
    public void record(Collection<Match> matches) {
        // Keep competing versions until Postgres has identified the committed
        // one. An earlier invalid copy must not hide it or start a cooldown.
        Map<Candidate, Match> alerts = new LinkedHashMap<>();
        matches.forEach(match -> alerts.putIfAbsent(new Candidate(alertId(match), EvidenceJson.digest(match.event())), match));
        if (alerts.isEmpty()) {
            return;
        }
        transaction.executeWithoutResult(status -> {
            // Alerting holds its rules in memory, so for up to one refresh
            // interval it can match a rule the API has already deleted. Its
            // id would violate the foreign key and lose the record of an
            // alert that really did fire; NULL and the name do not.
            // An ID reused in another customer's seed still counts as deleted for the old customer.
            Set<RuleKey> existing = new HashSet<>(jdbc.query(LOCK_RULES,
                    (rs, i) -> new RuleKey(rs.getString("customer_id"), rs.getString("rule_id")),
                    varchars(alerts.values().stream().map(match -> match.rule().getRuleId()).distinct())));
            jdbc.update(INSERT,
                    varchars(alerts.keySet().stream().map(Candidate::alertId)),
                    column(alerts, match -> match.rule().getCustomerId()),
                    column(alerts, match -> match.event().getEventId()),
                    column(alerts, match -> existing.contains(RuleKey.of(match)) ? match.rule().getRuleId() : null),
                    column(alerts, match -> match.rule().getName()),
                    column(alerts, match -> AlertRuleRows.joinChannels(match.rule().getNotificationChannels())),
                    varchars(alerts.keySet().stream().map(Candidate::digest)), cooldown.toMillis());
        });
        listener.run();
    }

    /**
     * Takes up to {@code max} due alerts, at most one per customer, for the
     * length of the lease: until then nobody else is given them.
     *
     * @param except customers to pass over
     */
    public List<Alert> claim(int max, Duration lease, Collection<String> except) {
        return jdbc.query(CLAIM, ALERT, varchars(except.stream()), max, lease.toMillis(),
                cooldown.multipliedBy(COOLDOWNS_COUNTED).toMillis());
    }

    /**
     * Recheck ownership before any external work. A later claim fences a paused
     * worker, and SKIP LOCKED in CLAIM protects this one through a slow send.
     * Each call commits independently before the next channel starts.
     */
    public <T> Optional<T> whileClaimed(Alert alert, Supplier<T> attempt) {
        return transaction.execute(status -> {
            // Applies to the approval lookup on this same connection, including lock waits.
            jdbc.execute("SET LOCAL statement_timeout = '2s'");
            List<String> held = jdbc.queryForList("""
                    SELECT alert_id FROM alert_history
                    WHERE alert_id = ? AND customer_id = ? AND delivery = 'PENDING' AND attempts = ?
                    FOR UPDATE
                    """, String.class, alert.alertId(), alert.customerId(), alert.attempt());
            return held.isEmpty() ? Optional.empty() : Optional.of(attempt.get());
        });
    }

    /**
     * Ends a claim. The alert is SENT once every channel its rule named has
     * taken it, and otherwise due again or given up on.
     *
     * @param notified the channels that took it this time
     * @param retryIn  when to try the others again; null to give up on them
     * @return false when the lease had run out and the alert was claimed again, which leaves it to that claim
     */
    public boolean settle(Alert alert, Collection<String> notified, Duration retryIn) {
        Set<String> told = new LinkedHashSet<>(alert.notified());
        told.addAll(notified);
        String delivery;
        if (!told.isEmpty() && told.containsAll(alert.channels())) {
            delivery = "SENT";
        } else if (retryIn != null) {
            delivery = "PENDING";
        } else {
            delivery = told.isEmpty() ? "FAILED" : "PARTIAL";
        }
        String channels = String.join(",", told);
        return jdbc.update(SETTLE, delivery, channels, !notified.isEmpty(), channels,
                delivery.equals("PENDING") ? retryIn.toMillis() : null, alert.alertId(), alert.customerId(),
                alert.attempt()) == 1;
    }

    /** How many alerts are waiting to be sent, now or later. */
    public long pending() {
        return jdbc.queryForObject("""
                SELECT count(*) FROM alert_history WHERE delivery = 'PENDING' AND evidence_sha256 IS NOT NULL
                """, Long.class);
    }

    /** Customer and event ids cannot contain a line break, so different triples never read the same. */
    private static String alertId(Match match) {
        String name = String.join("\n", match.rule().getCustomerId(), match.rule().getRuleId(), match.event().getEventId());
        return UUID.nameUUIDFromBytes(name.getBytes(StandardCharsets.UTF_8)).toString();
    }

    private record Candidate(String alertId, String digest) {}

    private static SqlArrayValue column(Map<Candidate, Match> alerts, Function<Match, String> value) {
        return varchars(alerts.values().stream().map(value));
    }

    private static SqlArrayValue varchars(Stream<String> values) {
        return new SqlArrayValue("varchar", values.toArray());
    }
}
