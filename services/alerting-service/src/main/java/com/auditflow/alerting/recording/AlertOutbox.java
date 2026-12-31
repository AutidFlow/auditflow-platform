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
import java.util.HashMap;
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
 * sender {@linkplain #claim claims} an alert, and with it the turn of its
 * customer: one row for each customer in alert_turns, for all replicas. Each
 * bounded channel attempt holds a lock on both rows through approval, send and
 * checkpoint. Claimants skip a locked turn even if the lease expires. A dead
 * sender's customer has its turn again once the connection is gone and the lease
 * has expired. A crash between external acceptance and commit can still cause a duplicate.
 *
 * <p>All times are the database's, so replicas need not agree on the clock.
 */
@Component
public class AlertOutbox {

    /**
     * One consumer at a time decides about a rule. Kafka keys by customer,
     * so two only meet while a partition changes hands, but then both would
     * find no recent alert and both would page.
     *
     * <p>A statement of its own, because one that waits for a lock goes on
     * with the table as it was before the wait, without the very row it
     * waited for.
     */
    private static final String LOCK_RULES =
            "SELECT customer_id, rule_id FROM alert_rules WHERE rule_id = ANY (?) ORDER BY rule_id FOR NO KEY UPDATE";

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
     * <p>The second lookup is for a rule that is gone and whose ID is another
     * customer's now. Such an alert has no rule_id, and only the name to know it by.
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
     * oldest, and whoever has waited longest since its last turn is first. A
     * customer with a thousand alerts due gets no more turns than one with a
     * single alert.
     *
     * <p>"waiting" jumps from customer to customer in the index of waiting
     * alerts, with one look for each. To pick the oldest ones from all that
     * wait costs more the more there are. Postgres even did that once for each
     * waiting alert, because its statistics were from before the backlog, and
     * took 150 ms to find the next of 2,000. The index is only for statements that say
     * customer_id <> '', as V22 explains.
     *
     * <p>If another replica had the turn between our reading and locking it,
     * free_at is after our now(). Postgres checks that again on the locked row.
     * Nobody claims or settles without the turn, so the oldest alert still is.
     *
     * <p>Customers whose last attempt was slow come first, but only up to their
     * share. All other places are for the rest. Within that share those that
     * answered late and those that hang take turns, as {@link #hangingNext} says.
     *
     * <p>An earlier attempt that left no reason was cut off, and says so now.
     *
     * <p>Suppressed alerts are counted from the last one that anybody was
     * told about, because one that nobody got did not say how many there
     * were either. But a webhook that broke last month must not have every
     * claim count the month, while all the other customers wait.
     */
    static final String CLAIM = """
            WITH RECURSIVE waiting AS (
                (SELECT customer_id, next_attempt_at FROM alert_history
                 WHERE delivery = 'PENDING' AND evidence_sha256 IS NOT NULL AND customer_id <> ''
                 ORDER BY customer_id, next_attempt_at LIMIT 1)
                UNION ALL
                SELECT following.* FROM waiting w CROSS JOIN LATERAL (
                    SELECT h.customer_id, h.next_attempt_at FROM alert_history h
                    WHERE h.delivery = 'PENDING' AND h.evidence_sha256 IS NOT NULL AND h.customer_id <> ''
                      AND h.customer_id > w.customer_id
                    ORDER BY h.customer_id, h.next_attempt_at LIMIT 1) following
            ), slow AS (
                SELECT t.customer_id FROM waiting w JOIN alert_turns t ON t.customer_id = w.customer_id
                WHERE w.next_attempt_at <= now() AND t.free_at <= now() AND t.slow
                ORDER BY t.hanging = ? DESC, t.free_at LIMIT ? FOR UPDATE OF t SKIP LOCKED
            ), quick AS (
                SELECT t.customer_id FROM waiting w JOIN alert_turns t ON t.customer_id = w.customer_id
                WHERE w.next_attempt_at <= now() AND t.free_at <= now() AND NOT t.slow
                ORDER BY t.free_at LIMIT ? - (SELECT count(*) FROM slow) FOR UPDATE OF t SKIP LOCKED
            ), drawn AS MATERIALIZED (
                SELECT oldest.alert_id, d.customer_id
                FROM (SELECT customer_id FROM slow UNION ALL SELECT customer_id FROM quick) d CROSS JOIN LATERAL (
                    SELECT h.alert_id FROM alert_history h
                    WHERE h.delivery = 'PENDING' AND h.evidence_sha256 IS NOT NULL AND h.customer_id <> ''
                      AND h.customer_id = d.customer_id AND h.next_attempt_at <= now()
                    ORDER BY h.next_attempt_at LIMIT 1) oldest
            ), claimed AS (
                UPDATE alert_history h
                SET attempts = attempts + 1, next_attempt_at = now() + ? * interval '1 millisecond',
                    failures = CASE WHEN attempts > 0 AND failures[attempts] IS NULL
                                    THEN failures || 'interrupted'::text ELSE failures END
                FROM drawn d
                WHERE h.alert_id = d.alert_id AND h.delivery = 'PENDING' AND h.next_attempt_at <= now()
                RETURNING h.*, h.triggered_at - ? * interval '1 millisecond' AS counted_from
            ), taken AS (
                UPDATE alert_turns t SET alert_id = c.alert_id, free_at = c.next_attempt_at
                FROM claimed c WHERE t.customer_id = c.customer_id
                RETURNING t.customer_id, t.slow, t.hanging
            )
            SELECT c.alert_id, c.customer_id, c.rule_name, c.channels, c.notified_channels, c.attempts, turn.slow, turn.hanging,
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
            FROM claimed c JOIN taken turn ON turn.customer_id = c.customer_id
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

    /**
     * The turn first and then the alert, in the order of CLAIM, or the two
     * could wait for each other. If the turn has gone to another alert, this
     * one must not be sent beside it.
     *
     * <p>A sender that lost its machine or stands still must not keep the turn.
     * Between two statements it waits for one channel at most, which has less
     * time than this.
     */
    private static final String HOLD = """
            WITH turn AS MATERIALIZED (
                SELECT customer_id FROM alert_turns WHERE customer_id = ? AND alert_id = ? FOR UPDATE
            )
            SELECT h.alert_id FROM turn JOIN alert_history h ON h.customer_id = turn.customer_id
            WHERE h.alert_id = ? AND h.delivery = 'PENDING' AND h.attempts = ?
            FOR UPDATE OF h
            """;
    private static final String LIMITS =
            "SET LOCAL statement_timeout = '2s'; SET LOCAL idle_in_transaction_session_timeout = '10s'";

    /**
     * What the rest of the customer's alerts have to know about an attempt.
     *
     * @param failure why it did not end the matter, for the record; null if it did
     * @param pause   how long the receiver has asked us to wait
     * @param slow    whether it kept its sender waiting
     * @param hanging whether it did so and no answer came at all
     */
    public record Attempt(String failure, Duration pause, boolean slow, boolean hanging) {
    }

    private static final RowMapper<Alert> ALERT = (rs, i) -> new Alert(
            rs.getString("alert_id"), rs.getString("customer_id"), rs.getString("rule_name"),
            AlertRuleRows.splitChannels(rs.getString("channels")),
            AlertRuleRows.splitChannels(rs.getString("notified_channels")),
            rs.getInt("attempts"),
            rs.getString("event_type"), rs.getString("action"), rs.getString("risk_level"),
            rs.getTimestamp("occurred_at").toInstant(), rs.getLong("suppressed"),
            rs.getBoolean("slow"), rs.getBoolean("hanging"));

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final Duration cooldown;
    /**
     * Which slow customers are first at the next claim: those that hang, or those
     * that answered late. A receiver that works and was late once must not wait
     * until everybody who hangs had a turn. The other way round, late ones that
     * always have alerts must not keep the others from ever being tried again.
     */
    private volatile boolean hangingNext;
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
            // If this copy stands still, the partition's next reader waits for these locks, and so does a change of the rules
            jdbc.execute("SET LOCAL idle_in_transaction_session_timeout = '10s'");
            // Alerting holds its rules in memory, so for up to one refresh
            // interval it can match a rule the API has already deleted. Its
            // alerts keep the ID, unless a seed gave that to another customer.
            // The database refuses such a row, and it would lose the record of
            // an alert that really did fire.
            Map<String, String> owners = new HashMap<>();
            jdbc.query(LOCK_RULES, rs -> {
                owners.put(rs.getString("rule_id"), rs.getString("customer_id"));
            }, varchars(alerts.values().stream().map(match -> match.rule().getRuleId()).distinct()));
            jdbc.update(INSERT,
                    varchars(alerts.keySet().stream().map(Candidate::alertId)),
                    column(alerts, match -> match.rule().getCustomerId()),
                    column(alerts, match -> match.event().getEventId()),
                    column(alerts, match -> match.rule().getCustomerId().equals(
                            owners.getOrDefault(match.rule().getRuleId(), match.rule().getCustomerId())) ? match.rule().getRuleId() : null),
                    column(alerts, match -> match.rule().getName()),
                    column(alerts, match -> AlertRuleRows.joinChannels(match.rule().getNotificationChannels())),
                    varchars(alerts.keySet().stream().map(Candidate::digest)), cooldown.toMillis());
        });
        listener.run();
    }

    /**
     * Takes up to {@code max} due alerts for the length of the lease. Until it
     * ends or the alert is settled, nobody is given another one of the same customer.
     *
     * @param slow how many of them may be of customers whose last attempt was slow
     */
    public List<Alert> claim(int max, int slow, Duration lease) {
        List<Alert> claimed = jdbc.query(CLAIM, ALERT, hangingNext, Math.min(slow, max), max, lease.toMillis(),
                cooldown.multipliedBy(COOLDOWNS_COUNTED).toMillis());
        if (claimed.stream().anyMatch(Alert::slow)) {
            hangingNext = claimed.stream().noneMatch(Alert::hanging);
        }
        return claimed;
    }

    /**
     * Recheck ownership before any external work. A later claim fences a paused
     * worker, and SKIP LOCKED in CLAIM protects this one through a slow send.
     * Each call commits independently before the next channel starts.
     */
    public <T> Optional<T> whileClaimed(Alert alert, Supplier<T> attempt) {
        return transaction.execute(status -> {
            // Applies to the approval lookup on this same connection, including lock waits.
            jdbc.execute(LIMITS);
            List<String> held = jdbc.queryForList(HOLD, String.class,
                    alert.customerId(), alert.alertId(), alert.alertId(), alert.attempt());
            return held.isEmpty() ? Optional.empty() : Optional.of(attempt.get());
        });
    }

    /** Within {@link #whileClaimed}: a channel has taken the alert, and the others get a fresh lease. */
    public void checkpoint(Alert alert, Collection<String> notified, Duration lease) {
        write(alert, notified, lease);
        pause(alert, lease);
    }

    /** Within {@link #whileClaimed}: the receiver asked us to wait. That holds even if we do not get to settle. */
    public void pause(Alert alert, Duration pause) {
        jdbc.update("UPDATE alert_turns SET free_at = greatest(free_at, clock_timestamp() + ? * interval '1 millisecond') "
                + "WHERE customer_id = ?", pause.toMillis(), alert.customerId());
    }

    /**
     * Ends a claim and the turn. The alert is SENT once every channel its rule
     * named has taken it, and otherwise due again or given up on.
     *
     * @param notified the channels that took it this time
     * @param retryIn  when to try the others again; null to give up on them
     * @return false when the lease had run out and another claim was made, which decides now
     */
    public boolean settle(Alert alert, Collection<String> notified, Duration retryIn, Attempt attempt) {
        return whileClaimed(alert, () -> {
            if (attempt.failure() != null) {
                jdbc.update("UPDATE alert_history SET failures[attempts] = ? WHERE alert_id = ? AND customer_id = ?",
                        attempt.failure(), alert.alertId(), alert.customerId());
            }
            write(alert, notified, retryIn);
            return jdbc.update("""
                    UPDATE alert_turns SET alert_id = NULL, slow = ?, hanging = ?,
                        free_at = clock_timestamp() + ? * interval '1 millisecond'
                    WHERE customer_id = ?
                    """, attempt.slow(), attempt.hanging(), attempt.pause().toMillis(), alert.customerId());
        }).isPresent();
    }

    private void write(Alert alert, Collection<String> notified, Duration retryIn) {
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
        jdbc.update(SETTLE, delivery, channels, !notified.isEmpty(), channels,
                delivery.equals("PENDING") ? retryIn.toMillis() : null, alert.alertId(), alert.customerId(),
                alert.attempt());
    }

    /** How many alerts are waiting to be sent, now or later. */
    public long pending() {
        return jdbc.queryForObject("""
                SELECT count(*) FROM alert_history
                WHERE delivery = 'PENDING' AND evidence_sha256 IS NOT NULL AND customer_id <> ''
                """, Long.class);
    }

    /**
     * For how many seconds the oldest alert that waits has been on record. Left out are those with a planned time that is
     * still to come: after a failed attempt, or because the receiver asked us to wait. What is on its way
     * counts, and so does what waits behind it. The turn of a dead sender still names its alert.
     */
    public double oldest() {
        return jdbc.queryForObject("""
                SELECT coalesce(extract(epoch FROM now() - min(h.triggered_at)), 0)
                FROM alert_history h JOIN alert_turns t ON t.customer_id = h.customer_id
                WHERE h.delivery = 'PENDING' AND h.evidence_sha256 IS NOT NULL AND h.customer_id <> ''
                  AND (h.alert_id = t.alert_id OR h.next_attempt_at <= now() AND (t.alert_id IS NOT NULL OR t.free_at <= now()))
                """, Double.class);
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
