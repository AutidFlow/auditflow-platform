package com.auditflow.enrichment.adapters;

import com.auditflow.enrichment.adapters.EnrichedTopicSink.Line;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Each claim commits separately from the send and its acknowledgement.
 *
 * <p>A claim alone lasts ten seconds, so another copy soon goes on when its holder was killed.
 * Whoever sends holds the row and extends the lease to {@link #HOLD} in the same transaction:
 * nobody sees that before the end, and with the holder it is gone.
 */
@Component
class PublicationQueue {

    private static final String CLAIM = "10 seconds";
    /** For sending, and between two attempts at a batch that was not sent. */
    private static final String HOLD = "30 seconds";

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;

    PublicationQueue(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
        this.transaction = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
        // A storage transaction on this thread may still roll back.
        transaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    record Claim(long id, UUID token, String customerId) {
    }

    /** The stored evidence is not what was to be published. Only a repair helps. */
    static final class Refused extends IllegalStateException {
        private final long id;

        private Refused(long id, IllegalStateException reason) {
            super(reason.getMessage(), reason);
            this.id = id;
        }

        long id() {
            return id;
        }
    }

    private record Receipt(String customerId, String[] eventIds, String[] digests, byte[] payload, boolean referencesMatch) {
        /** Validate the whole receipt before handing even its first line to Kafka. */
        List<Line> lines() {
            if (!referencesMatch) {
                throw Line.invalid();
            }
            List<Line> result = new ArrayList<>(eventIds.length);
            int start = 0;
            for (int i = 0; i < payload.length; i++) {
                if (payload[i] == '\n') {
                    int position = result.size();
                    if (position >= eventIds.length) {
                        throw Line.invalid();
                    }
                    result.add(new Line(customerId, eventIds[position], digests[position],
                            Arrays.copyOfRange(payload, start, i)));
                    start = i + 1;
                }
            }
            if (start != payload.length || result.size() != eventIds.length) {
                throw Line.invalid();
            }
            return result;
        }
    }

    Optional<Claim> claim() {
        return claim(Set.of());
    }

    /** The oldest batch that may be published now, except those of some customers. */
    Optional<Claim> claim(Set<String> except) {
        return transaction.execute(status -> jdbc.query("""
                WITH next AS (
                    SELECT q.id FROM event_publications q
                     WHERE q.acknowledged_at IS NULL AND q.ready_at <= now()
                       AND (q.lease_until IS NULL OR q.lease_until <= now())
                       AND q.customer_id <> ALL (?)
                       -- Saves the search below for each batch of a long queue behind one that is held.
                       AND q.customer_id NOT IN (
                           SELECT customer_id FROM event_publications
                            WHERE acknowledged_at IS NULL AND lease_until > now()
                       )
                       -- A locked, leased or backing-off predecessor must still block this customer.
                       AND NOT EXISTS (
                           SELECT FROM event_publications earlier
                            WHERE earlier.customer_id = q.customer_id AND earlier.id < q.id
                              AND earlier.acknowledged_at IS NULL
                       )
                     ORDER BY q.id LIMIT 1 FOR UPDATE OF q SKIP LOCKED
                )
                UPDATE event_publications p
                   SET attempts = attempts + 1, lease_token = gen_random_uuid(),
                       lease_until = clock_timestamp() + interval '%s'
                  FROM next WHERE p.id = next.id
                RETURNING p.id, p.lease_token, p.customer_id
                """.formatted(CLAIM), (row, index) -> new Claim(row.getLong(1), row.getObject(2, UUID.class), row.getString(3)),
                        (Object) except.toArray(String[]::new))
                .stream().findFirst());
    }

    /** A paused worker must still own its lease before it sends. Hold that one row through settlement. */
    boolean publish(Claim claim, EnrichedTopicSink sink) {
        RuntimeException[] failure = new RuntimeException[1];
        boolean settled = transaction.execute(status -> {
            // A competing scan can briefly lock this row while rechecking our committed claim.
            // Skipping it here would strand the winning worker's lease until the next attempt.
            // A connection keeps the plan of a statement that it repeats. One for the check below, made while there
            // were hardly any events, compares each reference with all events of the customer. So plan it every time.
            // Other sessions are ended after less time without a statement, but this one waits for Kafka.
            jdbc.execute("SET LOCAL lock_timeout = '5s'; SET LOCAL plan_cache_mode = 'force_custom_plan';"
                    + " SET LOCAL idle_in_transaction_session_timeout = " + sink.ackTimeout().plusSeconds(5).toMillis());
            var held = jdbc.query("""
                    WITH locked AS MATERIALIZED (
                        SELECT customer_id, event_ids, evidence_keys, evidence_sha256, payload, lease_until
                          FROM event_publications
                         WHERE id = ? AND customer_id = ? AND lease_token = ?
                           AND acknowledged_at IS NULL AND lease_until > clock_timestamp()
                         FOR UPDATE
                    )
                    SELECT p.event_ids, p.evidence_sha256, p.payload,
                           NOT EXISTS (
                               SELECT FROM unnest(p.event_ids, p.evidence_keys, p.evidence_sha256) AS r(id, key, digest)
                               LEFT JOIN audit_events e
                                 ON e.customer_id = p.customer_id AND e.event_id = r.id
                                AND e.evidence_key = r.key AND e.evidence_sha256 = r.digest
                               WHERE e.source_sha256 IS NULL
                                  OR NOT starts_with(r.key, 'customer_id=' || p.customer_id || '/')
                           ) AS references_match
                      FROM locked p
                     -- Lock acquisition can outlast the lease checked by the scan.
                     WHERE p.lease_until > clock_timestamp()
                    """, (row, index) -> new Receipt(claim.customerId(), (String[]) row.getArray(1).getArray(),
                            (String[]) row.getArray(2).getArray(), row.getBytes(3), row.getBoolean(4)),
                    claim.id(), claim.customerId(), claim.token());
            if (held.isEmpty()) {
                return false;
            }
            List<Line> lines;
            try {
                lines = held.get(0).lines();
            } catch (IllegalStateException invalid) {
                failure[0] = new Refused(claim.id(), invalid);
                return extend(claim, true);
            }
            if (!extend(claim, false)) {
                return false;
            }
            try {
                sink.write(lines);
            } catch (RuntimeException notSent) {
                // Commit the longer lease, and give a send that is still under way time to end
                failure[0] = notSent;
                return false;
            }
            return acknowledge(claim);
        });
        if (failure[0] != null) {
            throw failure[0];
        }
        return settled;
    }

    private boolean extend(Claim claim, boolean refused) {
        return jdbc.update("""
                UPDATE event_publications
                   SET lease_until = clock_timestamp() + interval '%s',
                       refused_at = CASE WHEN ? THEN coalesce(refused_at, clock_timestamp()) ELSE refused_at END
                 WHERE id = ? AND customer_id = ? AND lease_token = ?
                   AND acknowledged_at IS NULL AND lease_until > clock_timestamp()
                """.formatted(HOLD), refused, claim.id(), claim.customerId(), claim.token()) == 1;
    }

    private boolean acknowledge(Claim claim) {
        return jdbc.update("""
                UPDATE event_publications
                   SET acknowledged_at = clock_timestamp(), lease_token = NULL, lease_until = NULL
                 WHERE id = ? AND customer_id = ? AND lease_token = ?
                   AND acknowledged_at IS NULL AND lease_until > clock_timestamp()
                """, claim.id(), claim.customerId(), claim.token()) == 1;
    }
}
