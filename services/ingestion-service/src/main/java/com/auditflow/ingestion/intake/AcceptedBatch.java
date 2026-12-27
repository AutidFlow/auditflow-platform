package com.auditflow.ingestion.intake;

import java.time.Instant;
import java.util.List;

/**
 * Where the events of one request ended up in one partition.
 *
 * @param offsets  one for each event
 * @param earliest when the first of them happened
 * @param latest   when the last of them happened
 */
public record AcceptedBatch(int partition, List<Long> offsets, Instant earliest, Instant latest) {
}
