package com.auditflow.enrichment.adapters;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.json.AuditJson;
import com.auditflow.common.json.EvidenceJson;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.enrichment.adapters.EvidenceBatch.EvidenceObject;
import com.auditflow.enrichment.adapters.EvidenceBatch.Line;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static java.util.stream.Collectors.toMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EvidenceBatchTest {

    @Test
    void explicitTimestampEvidenceRetainsItsOriginalBytesAndDigestAcrossKafkaReplay() {
        var event = event("1", "acme", "2026-09-01T10:00:00Z").sourceId("database")
                .rawLog("excluded").query("SELECT 'excluded'").tags(Map.of("z", "last", "a", "first")).build();
        String original = """
                {"anomalous":false,"controls":[],"customerId":"acme","eventId":"1","query":"SELECT ?",\
                "riskLevel":"LOW","sourceId":"database","tags":{"a":"first","z":"last"},\
                "timestamp":"2026-09-01T10:00:00Z","type":"DATABASE_QUERY"}""";
        byte[] bytes = original.getBytes(StandardCharsets.UTF_8);
        assertThat(EvidenceJson.line(event)).isEqualTo(bytes);
        assertThat(EvidenceJson.digest(AuditJson.mapper().readValue(bytes, AuditEvent.class))).isEqualTo(sha256(bytes));
        assertThat(EvidenceBatch.of(List.of(event)).objects().get(0).content())
                .isEqualTo((original + "\n").getBytes(StandardCharsets.UTF_8));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', textBlock = """
            SELECT 1 /*! server's private_comment */, 'private_value' | SELECT ? ?
            SELECT id, /*!50000 'x */ private_marker' */ FROM t       | SELECT id, ?
            SELECT id, /*M!100100 "x */ private_marker" */ FROM t     | SELECT id, ?
            SELECT /* a /* b */ 'x */ private_marker' FROM t          | SELECT ?
            SET @$amount$ = '$amount$ private_marker'                 | SET @?
            SELECT 'C:\\' AS path FROM t WHERE name LIKE'private_marker | SELECT ?
            UPDATE profiles SET opted_in=FALSE, eligible=TrUe, email=null WHERE id=17 | UPDATE profiles SET opted_in=?, eligible=?, email=? WHERE id=?
            """)
    void everyVersionLosesCommentAndLiteralDataBeforeEvidenceAndReplay(String query, String safe) {
        var original = event("1", "acme", "2026-09-01T10:00:00Z")
                .query(query).build();
        var replay = AuditJson.mapper().readValue(EvidenceJson.line(original), AuditEvent.class);
        var changed = original.toBuilder().action("EXPORT").build();
        var batch = EvidenceBatch.of(List.of(original, replay, changed));
        assertThat(replay.getQuery()).isEqualTo(safe);
        assertThat(batch.lines()).extracting(line -> line.event().getQuery()).containsOnly(safe);
        assertThat(batch.lines().get(1).sha256()).isEqualTo(batch.lines().get(0).sha256());
        assertThat(batch.lines().get(2).sha256()).isNotEqualTo(batch.lines().get(0).sha256());
        assertThat(new String(batch.objects().get(0).content(), StandardCharsets.UTF_8)).doesNotContain("private_");
    }

    @Test
    void eachCustomerHasOneObjectPerUtcDay() {
        List<EvidenceObject> objects = EvidenceBatch.of(List.of(
                event("1", "acme", "2026-09-01T23:59:59.999Z").build(),
                event("2", "acme", "2026-09-02T00:00:00Z").build(),
                event("3", "globex", "2026-09-01T12:00:00Z").build(),
                event("4", "acme", "2026-09-01T00:00:00Z").build())).objects();

        assertThat(objects).extracting(object -> object.key().replaceAll("[0-9a-f]{64}", "<sha256>"))
                .containsExactlyInAnyOrder(
                        "customer_id=acme/day=2026-09-01/<sha256>.jsonl",
                        "customer_id=acme/day=2026-09-02/<sha256>.jsonl",
                        "customer_id=globex/day=2026-09-01/<sha256>.jsonl");
    }

    @Test
    void anObjectIsNamedAfterItsContent() {
        EvidenceObject object = EvidenceBatch.of(List.of(
                event("1", "acme", "2026-09-01T10:00:00Z").build(),
                event("2", "acme", "2026-09-01T11:00:00Z").build())).objects().get(0);

        assertThat(object.sha256()).isEqualTo(sha256(object.content()));
        assertThat(object.key()).endsWith("/" + object.sha256() + ".jsonl");
    }

    @Test
    void everyEventIsOneLineOfTheObjectItsRowWillName() {
        List<AuditEvent> events = List.of(
                event("1", "acme", "2026-09-01T10:00:00Z").rawLog("two\nlines\r\n").build(),
                event("2", "globex", "2026-09-01T10:00:00Z").build(),
                event("3", "acme", "2026-09-01T10:00:00Z").query("SELECT 'café'").build(),
                event("4", "acme", "2026-09-02T10:00:00Z").build());

        EvidenceBatch evidence = EvidenceBatch.of(events);

        Map<String, List<String>> stored = evidence.objects().stream().collect(toMap(EvidenceObject::key,
                object -> new String(object.content(), StandardCharsets.UTF_8).lines().toList()));
        assertThat(evidence.lines()).extracting(Line::event).containsExactlyElementsOf(events);
        assertThat(evidence.lines()).extracting(line -> line.event().getRawLog()).containsOnlyNulls();
        assertThat(evidence.lines().get(2).event().getQuery()).isEqualTo("SELECT ?");
        assertThat(stored.toString()).doesNotContain("two", "café");
        for (Line line : evidence.lines()) {
            assertThat(stored.get(line.key()))
                    .filteredOn(text -> sha256(text.getBytes(StandardCharsets.UTF_8)).equals(line.sha256()))
                    .singleElement()
                    .extracting(text -> AuditJson.mapper().readValue(text, AuditEvent.class))
                    .usingRecursiveComparison().isEqualTo(line.event());
        }
        assertThat(stored.values().stream().mapToInt(List::size).sum()).isEqualTo(events.size());
    }

    @Test
    void theSameEventsAlwaysMakeTheSameObject() {
        // two maps that say the same, in a different order
        Map<String, String> tags = new LinkedHashMap<>();
        tags.put("source", "mysql");
        tags.put("app", "crm");
        Map<String, String> reversed = new LinkedHashMap<>();
        reversed.put("app", "crm");
        reversed.put("source", "mysql");

        EvidenceBatch once = EvidenceBatch.of(List.of(event("1", "acme", "2026-09-01T10:00:00Z").tags(tags).build()));
        EvidenceBatch again = EvidenceBatch.of(List.of(event("1", "acme", "2026-09-01T10:00:00Z").tags(reversed).build()));

        assertThat(again.objects().get(0).key()).isEqualTo(once.objects().get(0).key());
        assertThat(again.lines().get(0).sha256()).isEqualTo(once.lines().get(0).sha256());
    }

    @ParameterizedTest
    @ValueSource(strings = {"acme/day=2026-09-01/x", "../globex", "", "a\nb"})
    void aCustomerIdCannotLeadIntoAnotherCustomersFolder(String customerId) {
        List<AuditEvent> events = List.of(event("1", customerId, "2026-09-01T10:00:00Z").build());

        assertThatThrownBy(() -> EvidenceBatch.of(events)).isInstanceOf(IllegalArgumentException.class);
    }

    private static AuditEvent.Builder event(String eventId, String customerId, String timestamp) {
        return AuditEvent.builder().eventId(eventId).customerId(customerId)
                .timestamp(Instant.parse(timestamp)).type(EventType.DATABASE_QUERY);
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
