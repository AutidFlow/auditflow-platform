package com.auditflow.agent.collector;

import com.auditflow.agent.SourceBinding;
import com.auditflow.common.json.AuditJson;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Optional;

/** Stores a delivered position. A blank checkpoint setting keeps it in memory only. */
final class CheckpointStore {

    private static final Logger log = LoggerFactory.getLogger(CheckpointStore.class);
    private static final JsonMapper MAPPER = AuditJson.mapper();

    private final Path file;

    private record Stored(SourceBinding binding, Checkpoint cursor) {}

    private final SourceBinding binding;

    CheckpointStore(Path file, SourceBinding binding) {
        this.file = file;
        this.binding = binding;
    }

    Optional<Checkpoint> load() {
        if (file == null || Files.notExists(file)) {
            return Optional.empty();
        }
        try {
            JsonNode stored = MAPPER.readTree(Files.readAllBytes(file));
            if (!binding.equals(MAPPER.treeToValue(stored.required("binding"), SourceBinding.class))) {
                throw new IllegalStateException();
            }
            JsonNode root = stored.required("cursor");
            JsonNode position = root.required("position");
            JsonNode state = root.required("log");
            Checkpoint saved = MAPPER.treeToValue(root, Checkpoint.class);
            if (!position.isIntegralNumber() || saved.position() < 0 || saved.since() == null
                    || saved.position() > 0 && (saved.lastRow() == null || saved.lastRow().isBlank())
                    || !state.required("recording").isBoolean() || !state.required("settings").isString()) {
                throw new IllegalArgumentException();
            }
            for (JsonNode login : root.path("openLogins")) {
                if (!login.required("eventId").isString() || !login.required("time").isString()
                        || !login.required("unnamed").isBoolean()) {
                    throw new IllegalArgumentException();
                }
            }
            return Optional.of(saved);
        } catch (Exception e) {
            throw new IllegalStateException("Checkpoint unbound, changed or unreadable. Reconcile before resuming.");
        }
    }

    /**
     * A crash must leave either the old position or the new one. A partial
     * position could skip rows on restart. Never follow a predictable .tmp
     * file in a mounted directory.
     */
    void save(Checkpoint checkpoint) {
        if (file == null) {
            return;
        }
        Path tmp = null;
        try {
            Path parent = Files.createDirectories(file.toAbsolutePath().getParent());
            tmp = Files.createTempFile(parent, ".agent-", ".tmp");
            Files.write(tmp, MAPPER.writeValueAsBytes(new Stored(binding, checkpoint)));
            try {
                Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new IllegalStateException("Cannot persist checkpoint. Check volume and permissions.");
        } finally {
            if (tmp != null) {
                try {
                    Files.deleteIfExists(tmp);
                } catch (IOException e) {
                    log.warn("Could not remove the temporary checkpoint in {}", tmp.getParent());
                }
            }
        }
    }
}
