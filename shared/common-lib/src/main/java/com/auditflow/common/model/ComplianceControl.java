package com.auditflow.common.model;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * A control some event is evidence for, by reference: {@code SOC2:CC6.1}.
 * What the control is called and which events count towards it is in
 * {@code ControlCatalogue}, not on every event.
 */
public record ComplianceControl(String framework, String controlId) {

    /** As in the {@code audit_events.controls} column: comma-separated references, null for none. */
    public static String join(List<ComplianceControl> controls) {
        if (controls == null || controls.isEmpty()) {
            return null;
        }
        return controls.stream().map(ComplianceControl::toString).collect(Collectors.joining(","));
    }

    /** The inverse of {@link #join}. A malformed reference is skipped rather than failing the row it is on. */
    public static List<ComplianceControl> split(String joined) {
        List<ComplianceControl> controls = new ArrayList<>();
        if (joined == null) {
            return controls;
        }
        for (String reference : joined.split(",")) {
            int colon = reference.indexOf(':');
            if (colon > 0 && colon < reference.length() - 1) {
                controls.add(new ComplianceControl(
                        reference.substring(0, colon).trim(), reference.substring(colon + 1).trim()));
            }
        }
        return controls;
    }

    @Override
    public String toString() {
        return framework + ":" + controlId;
    }
}
