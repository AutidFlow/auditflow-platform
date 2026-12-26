package com.auditflow.enrichment.processors;

import com.auditflow.common.enums.RiskLevel;
import com.auditflow.common.interfaces.EventProcessor;
import com.auditflow.common.json.AuditJson;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.rules.Condition;
import com.auditflow.common.rules.InvalidConditionException;
import org.springframework.stereotype.Component;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectReader;

import java.io.IOException;
import java.io.InputStream;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * How risky an event is, decided by a table: {@code risk.json}.
 *
 * <p>A row says: when this condition holds, the event is this risky, and
 * anomalous or not. The condition is a {@link Condition}, the language
 * alert rules are written in. Changing what counts as risky is an edit to
 * that file.
 *
 * <p>More than one row can hold for an event. The table's hit policy says
 * which of them decides, and there is one policy: {@code HIGHEST_RISK}, a
 * "priority" table in DMN terms. The row with the highest risk decides, or
 * the first of them if several share it. So the order of the rows hardly
 * matters, and each can be read without the others.
 *
 * <p>The table raises what an event came with and never lowers it. It
 * applies to events from then on: what was stored is part of the record.
 */
@Component
public class RiskTable implements EventProcessor {

    /** The tag that names the row that decided. The console shows it as the reason an event was flagged. */
    public static final String REASON = "risk.reason";

    enum HitPolicy { HIGHEST_RISK }

    record Table(HitPolicy hitPolicy, List<Row> rows) {
    }

    record Row(String name, String when, RiskLevel risk, boolean anomalous) {
    }

    private record Rule(Condition when, Row then) {
    }

    // A missing or misspelt column is a mistake to hear about at startup,
    // not a row that quietly means something else.
    private static final ObjectReader STRICT = AuditJson.mapper().readerFor(Table.class).with(
            DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES,
            DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES,
            DeserializationFeature.FAIL_ON_NULL_CREATOR_PROPERTIES,
            DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES);

    /** Highest risk first, so the first one that holds decides. */
    private final List<Rule> rules;

    public RiskTable() {
        this(RiskTable.class.getResourceAsStream("/risk.json"));
    }

    RiskTable(InputStream json) {
        try (json) {
            Table table = STRICT.readValue(json);
            this.rules = table.rows().stream()
                    .map(row -> new Rule(condition(row), row))
                    // stable: rows that share a risk stay in the order of the file
                    .sorted(Comparator.comparing((Rule rule) -> rule.then().risk()).reversed())
                    .toList();
        } catch (IOException e) {
            throw new IllegalStateException("cannot read the risk table", e);
        }
    }

    private static Condition condition(Row row) {
        try {
            return Condition.parse(row.when());
        } catch (InvalidConditionException e) {
            throw new IllegalArgumentException("risk table, row '" + row.name() + "': " + e.getMessage(), e);
        }
    }

    @Override
    public AuditEvent process(AuditEvent event) {
        Map<String, String> tags = new LinkedHashMap<>(event.getTags());
        // Tags come from the source. This one is not its to set.
        tags.remove(REASON);
        AuditEvent.Builder judged = event.toBuilder().tags(tags);
        for (Rule rule : rules) {
            if (rule.when().test(event)) {
                Row row = rule.then();
                tags.put(REASON, row.name());
                judged.anomalous(event.isAnomalous() || row.anomalous());
                if (row.risk().compareTo(event.getRiskLevel()) > 0) {
                    judged.riskLevel(row.risk());
                }
                break;
            }
        }
        return judged.build();
    }

    @Override
    public int order() {
        return 10;
    }
}
