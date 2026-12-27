package com.auditflow.ingestion.api;

import java.io.IOException;
import java.io.InputStream;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.Arrays;

/** Reads one body within one time for all of it. Tomcat limits only the wait for the next byte. */
final class BodyReader {

    private final InputStream body;
    private final long deadline;

    BodyReader(InputStream body, Duration timeout) {
        this.body = body;
        this.deadline = System.nanoTime() + timeout.toNanos();
    }

    /** As {@link InputStream#readNBytes(int)}. */
    byte[] next(int length) throws IOException {
        byte[] bytes = new byte[length];
        int count = 0;
        for (int read; count < length && (read = body.read(bytes, count, length - count)) >= 0; count += read) {
            if (System.nanoTime() - deadline > 0) {
                throw new SocketTimeoutException("the body took too long");
            }
        }
        return Arrays.copyOf(bytes, count);
    }
}
