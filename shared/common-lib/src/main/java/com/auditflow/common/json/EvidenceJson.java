package com.auditflow.common.json;

import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.EventPrivacy;
import tools.jackson.databind.ObjectWriter;
import tools.jackson.databind.SerializationFeature;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** The immutable evidence format. A line digest excludes its trailing LF. */
public final class EvidenceJson {
    // Tags are a map. Sorted, the digest depends on what they say and not on
    // the order some map implementation happened to return them in.
    private static final ObjectWriter JSON =
            AuditJson.mapper().writer().with(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);

    private EvidenceJson() {
    }

    public record Prepared(AuditEvent event, byte[] bytes) {
    }

    public static Prepared prepare(AuditEvent event) {
        AuditEvent minimized = EventPrivacy.minimize(event);
        return new Prepared(minimized, JSON.writeValueAsBytes(minimized));
    }

    public static byte[] line(AuditEvent event) {
        return prepare(event).bytes();
    }

    public static String digest(AuditEvent event) {
        return sha256(line(event));
    }

    public static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("every Java runtime has SHA-256", e);
        }
    }
}
