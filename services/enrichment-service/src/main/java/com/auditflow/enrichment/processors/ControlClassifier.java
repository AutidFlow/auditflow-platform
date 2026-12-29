package com.auditflow.enrichment.processors;

import com.auditflow.common.controls.ControlCatalogue;
import com.auditflow.common.interfaces.EventProcessor;
import com.auditflow.common.model.AuditEvent;
import org.springframework.stereotype.Component;

/** Records on each event the controls it is evidence for, as the {@link ControlCatalogue} has them. */
@Component
public class ControlClassifier implements EventProcessor {

    private final ControlCatalogue catalogue = ControlCatalogue.standard();

    @Override
    public AuditEvent process(AuditEvent event) {
        return event.toBuilder().controls(catalogue.evidencedBy(event)).build();
    }

    /** After {@link RiskTable}: some controls are about anomalous events. */
    @Override
    public int order() {
        return 20;
    }
}
