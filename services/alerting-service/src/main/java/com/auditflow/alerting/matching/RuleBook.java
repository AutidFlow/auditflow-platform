package com.auditflow.alerting.matching;

import com.auditflow.common.model.AlertRule;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.rules.AlertRuleRows;
import com.auditflow.common.rules.InvalidConditionException;
import com.auditflow.common.rules.RuleMatcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Every customer's enabled alert rules, in memory and ready to run: which
 * of them does this event trip?
 *
 * <p>The alert_rules table is the source of truth and is read in full on a
 * timer, so a rule created or changed through the gateway's API is live
 * within one interval (30 s by default) - no restart, no redeploy.
 *
 * <p>Failing to read it means two different things. <b>Later</b> on, the
 * last good set stays: a database blip must not silently disarm every rule.
 * The <b>first</b> time it throws, out of the constructor, and the service
 * does not start: with no rules it would match nothing and look perfectly
 * healthy while every alert is missed.
 *
 * <p>One unusable rule costs only itself. It is skipped with a WARN naming
 * it, and every other rule keeps working.
 */
@Component
public class RuleBook {

    private static final Logger log = LoggerFactory.getLogger(RuleBook.class);

    private static final String SELECT_ENABLED =
            "SELECT " + AlertRuleRows.COLUMNS + " FROM alert_rules WHERE enabled";

    private final JdbcTemplate jdbc;
    private volatile Map<String, List<RuleMatcher>> byCustomer;

    /**
     * What each rule turned into, by everything that is stored about it;
     * empty when its condition does not parse. A rule nobody touched is
     * recognised by the next load, which therefore neither parses it again
     * nor complains about it again every 30 seconds.
     */
    private Map<List<Object>, Optional<RuleMatcher>> known = Map.of();

    public RuleBook(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
        try {
            load();
        } catch (RuntimeException e) {
            throw new IllegalStateException("Could not load alert rules; refusing to start with no rules", e);
        }
    }

    /** Every rule of the event's customer that the event trips. */
    public List<Match> matching(AuditEvent event) {
        return byCustomer.getOrDefault(event.getCustomerId(), List.of()).stream()
                .filter(matcher -> matcher.test(event))
                .map(matcher -> new Match(matcher.rule(), event))
                .toList();
    }

    @Scheduled(fixedDelayString = "${audit.alerting.rules-refresh}",
            initialDelayString = "${audit.alerting.rules-refresh}")
    void refresh() {
        try {
            load();
        } catch (RuntimeException e) {
            log.warn("Could not reload alert rules, keeping the previous set: {}", e.getClass().getSimpleName());
        }
    }

    private synchronized void load() {
        Map<List<Object>, Optional<RuleMatcher>> loaded = new LinkedHashMap<>();
        // the mapper returns null for a row it cannot read, and has said so
        jdbc.query(SELECT_ENABLED, AlertRuleRows.MAPPER).stream().filter(Objects::nonNull).forEach(rule -> {
            List<Object> stored = Arrays.asList(AlertRuleRows.insertParams(rule));
            Optional<RuleMatcher> before = known.get(stored);
            loaded.put(stored, before != null ? before : parse(rule));
        });
        byCustomer = loaded.values().stream()
                .flatMap(Optional::stream)
                .collect(Collectors.groupingBy(matcher -> matcher.rule().getCustomerId()));
        known = loaded;
    }

    private static Optional<RuleMatcher> parse(AlertRule rule) {
        try {
            return Optional.of(RuleMatcher.of(rule));
        } catch (InvalidConditionException e) {
            // the API refuses such a condition, so this one was written by
            // hand or accepted by an older version
            log.warn("Alert rule '{}' of customer {} is skipped until its condition is corrected",
                    rule.getRuleId(), rule.getCustomerId());
            return Optional.empty();
        }
    }
}
