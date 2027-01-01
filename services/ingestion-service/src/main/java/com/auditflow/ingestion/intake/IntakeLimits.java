package com.auditflow.ingestion.intake;

import java.util.Map;

/**
 * The limits that protect customers from each other: how many events one of
 * them may send, and how many may wait in a partition that several share.
 */
interface IntakeLimits {

    /** Of a request that got in. Its events take up room until this is closed and Kafka was read once more. */
    interface Claim extends AutoCloseable {
        @Override
        void close();
    }

    /**
     * Takes all events of a request or none. It can wait up to two seconds for room.
     *
     * @param sizes     how many events of which customer
     * @param permits   what the request holds of {@code InFlight} while it waits
     * @param submitted how many events are refused with it
     * @throws RefusedException when there is no room, or when nobody can tell
     */
    Claim admit(Map<String, Long> sizes, int permits, int submitted);

    /** Somebody is about to read how many records wait in each partition. */
    void beginReading() throws Exception;

    /** @param waiting per partition, read after {@link #beginReading()} */
    void read(long[] waiting);
}
