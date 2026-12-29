package com.auditflow.common.interfaces;

import com.auditflow.common.model.AuditEvent;

import java.util.List;

/**
 * A destination for audit events, decoupled from any specific storage
 * technology, so the backing store can be swapped without touching the
 * pipeline that feeds it.
 *
 * <p>When {@link #write} returns, every event in the list is stored. When
 * it throws, some may be and some not: the caller writes them again, so a
 * sink must make the second time harmless.
 */
public interface DataSink {

    void write(List<AuditEvent> events);

    /** Short and stable: it is a metric tag. */
    String sinkName();
}
