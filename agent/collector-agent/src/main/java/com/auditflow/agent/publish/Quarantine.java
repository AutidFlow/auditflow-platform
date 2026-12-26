package com.auditflow.agent.publish;

import com.auditflow.common.json.AuditJson;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Permanent refusals can leave the queue only after the redacted events are safe on disk. */
final class Quarantine {

    private static final Logger log = LoggerFactory.getLogger(Quarantine.class);
    private static final long MAX_BYTES = 10L * 1024 * 1024;
    private final Path file;

    Quarantine(String checkpoint) {
        file = Path.of((checkpoint.isBlank() ? "auditflow-agent" : checkpoint) + ".quarantine.jsonl").toAbsolutePath();
    }

    void keep(List<Map<String, Object>> events) throws IOException {
        if (events.isEmpty()) {
            return;
        }
        Files.createDirectories(file.getParent());
        boolean posix = file.getFileSystem().supportedFileAttributeViews().contains("posix");
        var ownerOnly = PosixFilePermissions.fromString("rw-------");
        var options = Set.of(StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND,
                LinkOption.NOFOLLOW_LINKS);
        try (FileChannel out = posix
                ? FileChannel.open(file, options, PosixFilePermissions.asFileAttribute(ownerOnly))
                : FileChannel.open(file, options)) {
            if (posix && !Files.getPosixFilePermissions(file, LinkOption.NOFOLLOW_LINKS).equals(ownerOnly)) {
                throw new IOException("Unsafe quarantine permissions");
            }
            long before = out.size();
            try {
                for (Map<String, Object> event : events) {
                    byte[] json = AuditJson.mapper().writeValueAsBytes(event);
                    if (out.size() + json.length + 1 > MAX_BYTES) {
                        throw new IOException("Quarantine full");
                    }
                    ByteBuffer line = ByteBuffer.allocate(json.length + 1).put(json).put((byte) '\n').flip();
                    while (line.hasRemaining()) {
                        out.write(line);
                    }
                }
                out.force(true);
            } catch (IOException e) {
                out.truncate(before);
                throw e;
            }
        }
        log.error("Ingestion refused {} event(s) permanently. Review the redacted records in {}", events.size(), file);
    }
}
