package com.auditflow.enrichment.adapters;

import com.auditflow.common.json.AuditJson;
import com.auditflow.common.json.EvidenceJson;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.ComplianceControl;
import com.auditflow.enrichment.adapters.EvidenceBatch.Line;
import com.auditflow.enrichment.processors.RiskTable;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.annotation.Order;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.PreparedStatementSetter;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Writes the queryable copy of each event to Aurora PostgreSQL, with the
 * key and digest of its minimized evidence. This is what the gateway reads.
 *
 * <p>A batch uses one event insert, whatever its size. The table counts its rows
 * for the dashboard in a statement-level trigger, so 500 statements would
 * be 500 rounds of counting.
 *
 * <p>The key is (customer_id, event_id): ids come from the source, and two
 * customers can pick the same one. Within a customer the first version of
 * an id wins and stays. Usually the second is a redelivery and says the
 * same. When it does not, a source reuses its ids or somebody is trying to
 * rewrite history. Keep those references in restricted quarantine. Only
 * the first committed row for each identity creates a publication obligation.
 */
@Component
// Second: a row may only name evidence that is already stored.
@Order(20)
public class AuroraWriterAdapter implements StorageSink {

    /** Events that arrived under an id their customer had already used for a different one. */
    public static final String REUSED_IDS = "auditflow.enrichment.ids.reused";

    private static final Logger log = LoggerFactory.getLogger(AuroraWriterAdapter.class);

    /** A column and what an event puts in it. Values travel as text and Postgres converts them to the type. */
    private record Column(String name, String type, Function<Line, String> value) {

        static Column of(String name, String type, Function<AuditEvent, Object> field) {
            return new Column(name, type, line -> {
                Object value = field.apply(line.event());
                return value == null ? null : value.toString();
            });
        }
    }

    private static final List<Column> FROM_THE_SOURCE = List.of(
            Column.of("event_id", "text", AuditEvent::getEventId),
            Column.of("customer_id", "text", AuditEvent::getCustomerId),
            Column.of("source_id", "text", AuditEvent::getSourceId),
            Column.of("user_id", "text", AuditEvent::getUserId),
            Column.of("session_id", "text", AuditEvent::getSessionId),
            Column.of("occurred_at", "timestamptz", AuditEvent::recordedTimestamp),
            Column.of("event_type", "text", AuditEvent::getType),
            Column.of("resource", "text", AuditEvent::getResource),
            Column.of("action", "text", AuditEvent::getAction),
            Column.of("ip_address", "text", AuditEvent::getIpAddress),
            Column.of("user_agent", "text", AuditEvent::getUserAgent),
            Column.of("location", "text", AuditEvent::getLocation),
            Column.of("query", "text", AuditEvent::getQuery));

    private static final List<Column> ADDED_HERE = List.of(
            Column.of("risk_level", "text", AuditEvent::getRiskLevel),
            Column.of("anomalous", "boolean", AuditEvent::isAnomalous),
            Column.of("controls", "text", event -> ComplianceControl.join(event.getControls())),
            Column.of("tags", "jsonb", event -> AuditJson.mapper().writeValueAsString(event.getTags())),
            new Column("evidence_key", "text", Line::key),
            new Column("evidence_sha256", "text", Line::sha256),
            new Column("source_sha256", "text", line -> sourceDigest(line.event())));

    private static final List<Column> COLUMNS =
            Stream.concat(FROM_THE_SOURCE.stream(), ADDED_HERE.stream()).toList();

    private static final String BATCH = "unnest(" + each(COLUMNS, column -> "?::" + column.type() + "[]") + ")"
            + " WITH ORDINALITY AS sent (" + each(COLUMNS, Column::name) + ")";

    private static final String INSERT = "INSERT INTO audit_events (" + each(COLUMNS, Column::name) + ")"
            + " SELECT " + each(COLUMNS, Column::name) + " FROM " + BATCH
            + " WHERE NOT EXISTS (SELECT FROM retired_events r WHERE r.customer_id = sent.customer_id"
            + " AND r.event_id = sent.event_id)"
            // Consistent lock order across overlapping batches. Preserve the first occurrence within an ID.
            + " ORDER BY customer_id, event_id, ordinality"
            + " ON CONFLICT (customer_id, event_id) DO NOTHING RETURNING customer_id, event_id, evidence_sha256";

    // A fresh READ COMMITTED statement sees a concurrently committed winner
    // that blocked INSERT. Only exact line matches prove a legacy replay.
    private static final String COMPARE = """
            WITH compared AS (
                SELECT sent.customer_id, sent.event_id, sent.source_id, sent.occurred_at,
                       sent.evidence_key, sent.evidence_sha256,
                       stored.evidence_key AS canonical_key, stored.evidence_sha256 AS canonical_sha256,
                       (stored.evidence_sha256 = sent.evidence_sha256
                        OR stored.source_sha256 = sent.source_sha256) IS TRUE AS equivalent
                FROM %s
                JOIN (SELECT customer_id, event_id, evidence_key, evidence_sha256, source_sha256 FROM audit_events
                      UNION ALL
                      SELECT customer_id, event_id, evidence_key, evidence_sha256, source_sha256 FROM retired_events
                     ) stored USING (customer_id, event_id)
                WHERE (stored.evidence_key, stored.evidence_sha256)
                       IS DISTINCT FROM (sent.evidence_key, sent.evidence_sha256)
            ), replays AS (
                INSERT INTO event_replays
                    (customer_id, event_id, source_id, evidence_key, evidence_sha256, canonical_key, canonical_sha256)
                SELECT customer_id, event_id, source_id, evidence_key, evidence_sha256, canonical_key, canonical_sha256
                FROM compared WHERE equivalent ORDER BY customer_id, event_id, evidence_key, evidence_sha256
                ON CONFLICT DO NOTHING
            )
            INSERT INTO event_conflicts (customer_id, event_id, source_id, occurred_at,
                                         evidence_key, evidence_sha256, canonical_key, canonical_sha256)
            SELECT customer_id, event_id, source_id, occurred_at,
                   evidence_key, evidence_sha256, canonical_key, canonical_sha256
            FROM compared WHERE NOT equivalent ORDER BY customer_id, event_id, evidence_key, evidence_sha256
            ON CONFLICT DO NOTHING
            """.formatted(BATCH);

    private record Winner(String customer, String event, String digest) {
    }

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final Counter reusedIds;

    public AuroraWriterAdapter(JdbcTemplate jdbcTemplate, MeterRegistry registry) {
        this.jdbc = jdbcTemplate;
        this.transaction = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
        transaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.reusedIds = Counter.builder(REUSED_IDS)
                .description("Events that arrived under an id their customer had already used for a different one")
                .register(registry);
    }

    @Override
    public void writeEvidence(EvidenceBatch evidence, Runnable position) {
        int conflicts = transaction.execute(status -> {
            int found = record(evidence.lines());
            position.run();
            return found;
        });
        if (conflicts > 0) {
            reusedIds.increment(conflicts);
            log.warn("Quarantined {} conflicting evidence reference(s)", conflicts);
        }
    }

    private int record(List<Line> lines) {
        // Compatible with other writers. A concurrent purge must finish
        // moving identities before INSERT can inspect the retired set.
        jdbc.execute("LOCK TABLE audit_events IN ROW EXCLUSIVE MODE");
        Set<Winner> inserted = new HashSet<>(jdbc.query(INSERT, arrays(lines),
                (row, i) -> new Winner(row.getString(1), row.getString(2), row.getString(3))));
        Map<String, List<Line>> publications = new LinkedHashMap<>();
        List<Line> duplicates = new ArrayList<>();
        for (Line line : lines) {
            String customer = line.event().getCustomerId();
            if (inserted.remove(new Winner(customer, line.event().getEventId(), line.sha256()))) {
                publications.computeIfAbsent(customer, ignored -> new ArrayList<>()).add(line);
            } else {
                duplicates.add(line);
            }
        }
        if (!inserted.isEmpty()) {
            throw new IllegalStateException("No evidence line for a committed event");
        }
        if (!publications.isEmpty()) {
            enqueue(publications);
        }
        return duplicates.isEmpty() ? 0 : jdbc.update(COMPARE, arrays(duplicates));
    }

    private void enqueue(Map<String, List<Line>> publications) {
        jdbc.batchUpdate("""
                INSERT INTO event_publications (customer_id, event_ids, evidence_keys, evidence_sha256, payload)
                VALUES (?, ?, ?, ?, ?)
                """, publications.entrySet(), publications.size(), (statement, entry) -> {
            var connection = statement.getConnection();
            var lines = entry.getValue();
            statement.setString(1, entry.getKey());
            statement.setArray(2, connection.createArrayOf("text", lines.stream().map(l -> l.event().getEventId()).toArray()));
            statement.setArray(3, connection.createArrayOf("text", lines.stream().map(Line::key).toArray()));
            statement.setArray(4, connection.createArrayOf("text", lines.stream().map(Line::sha256).toArray()));
            ByteArrayOutputStream payload = new ByteArrayOutputStream();
            for (Line line : lines) {
                payload.writeBytes(line.bytes());
                payload.write('\n');
            }
            statement.setBytes(5, payload.toByteArray());
        });
    }

    /** Ordered, minimized source fields. Preserve nanoseconds even when the queryable time is rounded. */
    private static String sourceDigest(AuditEvent event) {
        Map<String, String> tags = new TreeMap<>(event.getTags());
        tags.remove(RiskTable.REASON);
        return EvidenceJson.sha256(AuditJson.mapper().writeValueAsBytes(new Object[]{
                event.getCustomerId(), event.getEventId(), event.getSourceId(), event.getUserId(), event.getSessionId(),
                event.isArrivalTimestamp() ? null : event.getTimestamp(), event.getType(), event.getResource(),
                event.getAction(), event.getIpAddress(), event.getUserAgent(), event.getLocation(), event.getQuery(), tags
        }));
    }

    /** One array per column, in the order {@link #BATCH} names them. */
    private static PreparedStatementSetter arrays(List<Line> lines) {
        return statement -> {
            for (int i = 0; i < COLUMNS.size(); i++) {
                String[] values = lines.stream().map(COLUMNS.get(i).value()).toArray(String[]::new);
                statement.setArray(i + 1, statement.getConnection().createArrayOf("text", values));
            }
        };
    }

    private static String each(List<Column> columns, Function<Column, String> sql) {
        return columns.stream().map(sql).collect(Collectors.joining(", "));
    }

    @Override
    public String sinkName() {
        return "aurora";
    }
}
