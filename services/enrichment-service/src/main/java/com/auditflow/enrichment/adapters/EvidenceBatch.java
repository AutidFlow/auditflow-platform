package com.auditflow.enrichment.adapters;

import com.auditflow.common.json.EvidenceJson;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.Identifiers;

import java.io.ByteArrayOutputStream;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * What a list of events looks like as evidence: the S3 objects that hold
 * it, byte for byte, and where each event is in them.
 *
 * <p>{@link S3WriterAdapter} writes the objects and
 * {@link AuroraWriterAdapter} stores every event's key and digest. They
 * share this batch so the row names the exact object that was written.
 *
 * <p>There is one object per customer and UTC day, with one event per line,
 * and it is named after its own SHA-256. The name is what makes writing it
 * twice harmless: the same content has the same key, and different content
 * cannot take it. An event that is written again with other neighbours is
 * in both objects. Its row names one of them.
 *
 * <p><b>To verify a row</b>, download the object {@code evidence_key} names
 * and run
 * <pre>{@code
 * sha256sum object.jsonl
 * while IFS= read -r line; do printf '%s' "$line" | sha256sum; done < object.jsonl
 * }</pre>
 * The first digest is the object's file name: nothing in it changed since
 * it was written. One of the others is the row's {@code evidence_sha256},
 * and that line is the event.
 */
record EvidenceBatch(List<EvidenceObject> objects, List<Line> lines) {

    /** @param sha256 of the content, in hex */
    record EvidenceObject(String key, byte[] content, String sha256) {
    }

    /**
     * An event and the line it became.
     *
     * @param key    of the object the line is in
     * @param sha256 of the line without its line break, in hex
     */
    record Line(AuditEvent event, String key, String sha256, byte[] bytes) {
    }

    /** @return the evidence, its lines in the order of the events */
    static EvidenceBatch of(List<AuditEvent> events) {
        // Standalone evidence writers must enforce the same rules as the Kafka pipeline.
        var prepared = events.stream().map(EvidenceJson::prepare).toList();
        Map<String, ByteArrayOutputStream> contents = new LinkedHashMap<>();
        for (var line : prepared) {
            ByteArrayOutputStream content = contents.computeIfAbsent(folder(line.event()), f -> new ByteArrayOutputStream());
            content.writeBytes(line.bytes());
            content.write('\n');
        }

        Map<String, EvidenceObject> objects = new LinkedHashMap<>();
        contents.forEach((folder, content) -> {
            byte[] bytes = content.toByteArray();
            String sha256 = EvidenceJson.sha256(bytes);
            objects.put(folder, new EvidenceObject(folder + sha256 + ".jsonl", bytes, sha256));
        });

        List<Line> lines = new ArrayList<>(events.size());
        for (var line : prepared) {
            lines.add(new Line(line.event(), objects.get(folder(line.event())).key(),
                    EvidenceJson.sha256(line.bytes()), line.bytes()));
        }
        return new EvidenceBatch(List.copyOf(objects.values()), List.copyOf(lines));
    }

    /** In the form Athena and its relatives read as partitions. */
    private static String folder(AuditEvent event) {
        String customerId = event.getCustomerId();
        if (!Identifiers.isValid(customerId)) {
            // Ingestion checked this already. It is checked again because with
            // a slash in it the object lands in another customer's folder, and
            // nobody can delete it from there.
            throw new IllegalArgumentException("a customer id is " + Identifiers.DESCRIPTION);
        }
        return "customer_id=" + customerId
                + "/day=" + LocalDate.ofInstant(event.getTimestamp(), ZoneOffset.UTC) + "/";
    }
}
