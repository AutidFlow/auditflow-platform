package com.auditflow.common.controls;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.json.AuditJson;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.ComplianceControl;
import com.auditflow.common.rules.Condition;
import com.auditflow.common.rules.InvalidConditionException;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Which events are evidence for which control of which framework.
 *
 * <p>The knowledge is a decision table, {@code compliance/controls.json}:
 * one row per control, with the event types it covers and, where that is
 * not enough, a {@code when} condition in the same language as alert
 * rules. Correcting a mapping or adding a framework is an edit to that
 * file. Nothing in enrichment, the gateway or the console names a
 * framework or a control.
 *
 * <p>A changed mapping applies to events from then on. What an event was
 * recorded as evidence for is part of the record, so stored events keep
 * the references they have. Those written before this catalogue existed
 * say {@code SOC2:AC-2} and the like: NIST control ids filed under SOC 2.
 *
 * <p>The mapping is a starting point for a conversation with an auditor,
 * not a legal opinion.
 */
public final class ControlCatalogue {

    /** @param source the document the controls come from */
    public record Framework(String id, String title, String source, List<Control> controls) {
    }

    /**
     * @param events the event types that count, or null for all of them
     * @param when   a {@link Condition} the event must also meet, or null
     */
    public record Control(String id, String title, List<EventType> events, String when) {
    }

    private record Row(ComplianceControl control, List<EventType> events, Condition when) {
    }

    private static final ControlCatalogue STANDARD = load("/compliance/controls.json");

    private final List<Framework> frameworks;
    private final List<Row> rows = new ArrayList<>();

    ControlCatalogue(List<Framework> frameworks) {
        this.frameworks = List.copyOf(frameworks);
        Set<ComplianceControl> seen = new HashSet<>();
        for (Framework framework : frameworks) {
            for (Control control : framework.controls()) {
                ComplianceControl reference = new ComplianceControl(framework.id(), control.id());
                if (!ComplianceControl.split(reference.toString()).equals(List.of(reference))) {
                    throw new IllegalArgumentException("a control reference cannot hold a comma, nor a framework id a colon: "
                            + reference);
                }
                if (!seen.add(reference)) {
                    throw new IllegalArgumentException("listed twice: " + reference);
                }
                if (control.events() == null && control.when() == null) {
                    throw new IllegalArgumentException("neither 'events' nor 'when', so it would match everything: "
                            + reference);
                }
                try {
                    rows.add(new Row(reference, control.events(), Condition.parse(control.when())));
                } catch (InvalidConditionException e) {
                    throw new IllegalArgumentException(reference + ": " + e.getMessage(), e);
                }
            }
        }
    }

    /** The catalogue this version of the platform ships with. */
    public static ControlCatalogue standard() {
        return STANDARD;
    }

    public List<Framework> frameworks() {
        return frameworks;
    }

    /** @param id in any case, as it may come from a URL */
    public Optional<Framework> framework(String id) {
        return frameworks.stream().filter(framework -> framework.id().equalsIgnoreCase(id)).findFirst();
    }

    /** The controls this event is evidence for, in catalogue order. */
    public List<ComplianceControl> evidencedBy(AuditEvent event) {
        return rows.stream()
                .filter(row -> row.events() == null || row.events().contains(event.getType()))
                .filter(row -> row.when().test(event))
                .map(Row::control)
                .toList();
    }

    private static ControlCatalogue load(String resource) {
        try (InputStream in = ControlCatalogue.class.getResourceAsStream(resource)) {
            return new ControlCatalogue(List.of(AuditJson.mapper().readValue(in, Framework[].class)));
        } catch (IOException e) {
            throw new IllegalStateException("cannot read " + resource, e);
        }
    }
}
