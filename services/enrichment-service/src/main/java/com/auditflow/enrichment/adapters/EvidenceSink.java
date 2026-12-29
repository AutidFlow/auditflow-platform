package com.auditflow.enrichment.adapters;

import com.auditflow.common.interfaces.DataSink;
import com.auditflow.common.model.AuditEvent;

import java.util.List;

/** A sink that can use the evidence prepared for this exact batch of events. */
interface EvidenceSink extends DataSink {

    void writeEvidence(EvidenceBatch evidence);

    /** A standalone write prepares its own evidence. */
    @Override
    default void write(List<AuditEvent> events) {
        writeEvidence(EvidenceBatch.of(events));
    }
}
