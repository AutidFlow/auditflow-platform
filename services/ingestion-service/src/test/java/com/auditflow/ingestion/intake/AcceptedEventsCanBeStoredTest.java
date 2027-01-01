package com.auditflow.ingestion.intake;

import com.auditflow.common.json.AuditJson;
import com.auditflow.common.model.AuditEvent;
import org.apache.kafka.clients.producer.MockProducer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.auditflow.ingestion.TestEvents.request;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The promise behind a 202: whatever the intake lets in, the table takes.
 * An event that fails only at the database was acknowledged long before. It
 * holds up its partition for as long as it is retried and ends in the
 * dead-letter topic, and its source never hears of it.
 *
 * <p>So this offers the intake every character there is, in every text
 * field, and stores all that comes out in the real schema.
 */
@Testcontainers(disabledWithoutDocker = true)
class AcceptedEventsCanBeStoredTest {

    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

    private final MockProducer<String, AuditEvent> kafka = EventIntakeTest.producer(true);
    private final EventIntake intake = EventIntakeTest.intake(kafka);

    @BeforeAll
    static void migrate() {
        Flyway.configure().dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                .locations("classpath:db/migration").load().migrate();
    }

    @ParameterizedTest
    @CsvSource({"userId, user_id, 64", "sessionId, session_id, 64", "resource, resource, 512", "action, action, 128",
            "query, query, 4000", "ipAddress, ip_address, 45", "userAgent, user_agent, 512"})
    void whateverAFieldAcceptsItsColumnStores(String field, String column, int longest) throws SQLException {
        String accepted = everyCharacterAcceptedIn(field);
        List<String> values = new ArrayList<>(List.of("\ud83d\ude00".repeat(longest / 2)));
        for (int from = 0; from < accepted.length(); from += longest) {
            values.add(accepted.substring(from, Math.min(from + longest, accepted.length())));
        }
        kafka.clear();
        Instant oldest = Instant.now().minus(400, ChronoUnit.DAYS).plusSeconds(60);
        Instant newest = Instant.now().plus(4, ChronoUnit.MINUTES);

        Receipt receipt = intake.accept(Source.ANYONE, IntStream.range(0, values.size())
                .mapToObj(i -> request(field + "-".repeat(60 - field.length()) + String.format("%04d", i), "c".repeat(64),
                        field, values.get(i), "occurredAt", i % 2 == 0 ? oldest : newest)).toList());

        assertThat(receipt.rejected()).isEmpty();
        List<AuditEvent> events = kafka.history().stream().map(record -> record.value()).toList();
        assertThat(stored(field, column, events)).isEqualTo(events.stream().map(event -> text(event, field)).toList());
    }

    /** From the 65,536 of the Basic Multilingual Plane, where all the troublesome ones are. */
    private String everyCharacterAcceptedIn(String field) {
        List<IngestEventRequest> oneEach = IntStream.rangeClosed(0, 0xFFFF)
                .mapToObj(c -> request("evt-1", "acme", field, String.valueOf((char) c))).toList();
        Set<Integer> refused = intake.accept(Source.ANYONE, oneEach).rejected().stream()
                .map(Receipt.Rejection::index).collect(Collectors.toSet());
        StringBuilder accepted = new StringBuilder();
        IntStream.rangeClosed(0, 0xFFFF).filter(c -> !refused.contains(c)).forEach(c -> accepted.append((char) c));
        return accepted.toString();
    }

    /** Writes them to audit_events and reads the column back, in the same order. */
    private static List<String> stored(String field, String column, List<AuditEvent> events) throws SQLException {
        try (Connection db = DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())) {
            db.setAutoCommit(false);
            try (PreparedStatement insert = db.prepareStatement("INSERT INTO audit_events"
                    + " (event_id, customer_id, occurred_at, event_type, " + column + ") VALUES (?, ?, ?, ?, ?)")) {
                for (AuditEvent event : events) {
                    insert.setString(1, event.getEventId());
                    insert.setString(2, event.getCustomerId());
                    insert.setObject(3, event.getTimestamp().atOffset(ZoneOffset.UTC));
                    insert.setString(4, event.getType().name());
                    insert.setString(5, text(event, field));
                    insert.addBatch();
                }
                insert.executeBatch();
            }
            List<String> values = new ArrayList<>();
            try (PreparedStatement select = db.prepareStatement("SELECT " + column + " FROM audit_events"
                    + " WHERE " + column + " IS NOT NULL AND event_id = ANY(?) ORDER BY event_id")) {
                select.setArray(1, db.createArrayOf("varchar", events.stream().map(AuditEvent::getEventId).toArray()));
                try (ResultSet row = select.executeQuery()) {
                    while (row.next()) {
                        values.add(row.getString(1));
                    }
                }
            }
            db.commit();
            return values;
        }
    }

    private static String text(AuditEvent event, String field) {
        return AuditJson.mapper().valueToTree(event).get(field).stringValue();
    }
}
