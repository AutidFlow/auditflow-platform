package com.auditflow.gateway.data;

import com.auditflow.common.model.AlertRule;
import com.auditflow.common.rules.AlertRuleRows;
import com.auditflow.gateway.data.AccessLog.Action;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.stereotype.Repository;
import org.springframework.web.server.ResponseStatusException;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/**
 * One customer's alert rules. Another customer's rule id is simply not
 * found. Every change goes into the customer's {@link AccessLog} with what
 * it was before and after: switching off the rule that would have caught
 * you is the first thing to look for.
 */
@Repository
public class AlertRuleRepository {

    /** Alerting evaluates every rule of a customer for each of their events. */
    public static final int MAX_RULES = 200;

    private static final String SELECT =
            "SELECT " + AlertRuleRows.COLUMNS + " FROM alert_rules WHERE customer_id = ?";

    private final TenantJdbc tenant;
    private final HeavyWork heavy;
    private final AccessLog accessLog;

    public AlertRuleRepository(TenantJdbc tenant, HeavyWork heavy, AccessLog accessLog) {
        this.tenant = tenant;
        this.heavy = heavy;
        this.accessLog = accessLog;
    }

    public List<AlertRule> findAll(String customerId) {
        return tenant.read(customerId, jdbc -> jdbc.query(SELECT + " ORDER BY name, rule_id",
                        AlertRuleRows.MAPPER, customerId)).stream()
                // MAPPER returns null for a row whose stored enum is unknown;
                // one such row must not take out the customer's whole list
                .filter(Objects::nonNull)
                .toList();
    }

    public Optional<AlertRule> find(String customerId, String ruleId) {
        return tenant.read(customerId, jdbc -> jdbc.query(SELECT + " AND rule_id = ?",
                        AlertRuleRows.MAPPER, customerId, ruleId)).stream()
                .filter(Objects::nonNull)
                .findFirst();
    }

    public void create(AlertRule rule) {
        tenant.write(rule.getCustomerId(), jdbc -> {
            // Serialize creates for this customer across gateway replicas. The count
            // must run in a separate statement after the prior transaction commits.
            jdbc.queryForObject("SELECT pg_advisory_xact_lock(hashtextextended('auditflow/rules/' || ?, 0))",
                    (row, index) -> true, rule.getCustomerId());
            Integer rules = jdbc.queryForObject("SELECT count(*) FROM alert_rules WHERE customer_id = ?",
                    Integer.class, rule.getCustomerId());
            if (rules != null && rules >= MAX_RULES) {
                throw new ResponseStatusException(HttpStatus.CONFLICT,
                        "there are " + MAX_RULES + " rules already, which is the most a customer can have; delete one first");
            }
            jdbc.update("INSERT INTO alert_rules (" + AlertRuleRows.COLUMNS + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    AlertRuleRows.insertParams(rule));
            log(jdbc, Action.RULE_CREATED, null, rule);
            return null;
        });
    }

    /** @return false when this customer has no such rule. Never creates one: ids are ours to give out. */
    public boolean replace(AlertRule rule) {
        return change(rule.getCustomerId(), jdbc -> {
            List<AlertRule> found = lock(jdbc, rule.getCustomerId(), rule.getRuleId());
            if (found.isEmpty()) {
                return false;
            }
            jdbc.update("""
                    UPDATE alert_rules SET
                        name = ?, description = ?, event_type = ?, risk_threshold = ?,
                        condition_expression = ?, enabled = ?, notification_channels = ?
                    WHERE rule_id = ? AND customer_id = ?""",
                    rule.getName(), rule.getDescription(),
                    rule.getEventType() != null ? rule.getEventType().name() : null,
                    rule.getRiskThreshold() != null ? rule.getRiskThreshold().name() : null,
                    rule.getConditionExpression(), rule.isEnabled(),
                    AlertRuleRows.joinChannels(rule.getNotificationChannels()),
                    rule.getRuleId(), rule.getCustomerId());
            log(jdbc, Action.RULE_CHANGED, found.get(0), rule);
            return true;
        });
    }

    /** @return false when this customer has no such rule */
    public boolean delete(String customerId, String ruleId) {
        return change(customerId, jdbc -> {
            List<AlertRule> found = lock(jdbc, customerId, ruleId);
            if (found.isEmpty()) {
                return false;
            }
            jdbc.update("DELETE FROM alert_rules WHERE customer_id = ? AND rule_id = ?", customerId, ruleId);
            AlertRule deleted = found.get(0);
            if (deleted == null) {
                accessLog.record(jdbc, customerId, Action.RULE_DELETED, ruleId, Map.of());
            } else {
                log(jdbc, Action.RULE_DELETED, deleted, null);
            }
            return true;
        });
    }

    private boolean change(String customerId, Function<JdbcOperations, Boolean> work) {
        return heavy.changeRule(customerId, () -> tenant.write(customerId, work));
    }

    /** The rule as it is until this transaction ends; an unreadable one is a null in the list. */
    private static List<AlertRule> lock(JdbcOperations jdbc, String customerId, String ruleId) {
        return jdbc.query(SELECT + " AND rule_id = ? FOR UPDATE", AlertRuleRows.MAPPER, customerId, ruleId);
    }

    private void log(JdbcOperations jdbc, Action action, AlertRule before, AlertRule after) {
        AlertRule rule = after != null ? after : before;
        Map<String, List<Object>> difference = difference(before, after);
        if (!difference.isEmpty()) {
            accessLog.record(jdbc, rule.getCustomerId(), action, rule.getName(), difference);
        }
    }

    /** {@code field -> [before, after]}, for the fields that differ; either rule may be null. */
    static Map<String, List<Object>> difference(AlertRule before, AlertRule after) {
        Map<String, Object> was = fields(before);
        Map<String, Object> is = fields(after);
        Set<String> names = new LinkedHashSet<>(was.keySet());
        names.addAll(is.keySet());
        Map<String, List<Object>> difference = new LinkedHashMap<>();
        for (String name : names) {
            if (!Objects.equals(was.get(name), is.get(name))) {
                difference.put(name, Arrays.asList(was.get(name), is.get(name)));
            }
        }
        return difference;
    }

    private static Map<String, Object> fields(AlertRule rule) {
        Map<String, Object> fields = new LinkedHashMap<>();
        if (rule != null) {
            fields.put("name", rule.getName());
            fields.put("enabled", rule.isEnabled());
            fields.put("description", rule.getDescription());
            fields.put("eventType", rule.getEventType() == null ? null : rule.getEventType().name());
            fields.put("riskThreshold", rule.getRiskThreshold() == null ? null : rule.getRiskThreshold().name());
            fields.put("conditionExpression", rule.getConditionExpression());
            fields.put("notificationChannels", rule.getNotificationChannels());
        }
        return fields;
    }
}
