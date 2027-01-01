package com.auditflow.enrichment.adapters;

/**
 * The sink that holds the canonical rows. The position says which of them it
 * holds, so both are committed together. With a commit for each, a database
 * that goes back to an earlier state in between would be told of events it
 * no longer has.
 */
interface StorageSink extends EvidenceSink {

    /** @param position joins the transaction of the rows. When it fails, there are no rows either. */
    void writeEvidence(EvidenceBatch evidence, Runnable position);

    /** For events that are not from a partition. */
    @Override
    default void writeEvidence(EvidenceBatch evidence) {
        writeEvidence(evidence, () -> { });
    }
}
