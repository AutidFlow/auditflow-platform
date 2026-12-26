package com.auditflow.gateway.controllers;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.enums.RiskLevel;
import com.auditflow.common.model.AlertRule;
import com.auditflow.common.rules.Condition;
import com.auditflow.common.rules.InvalidConditionException;
import com.auditflow.common.rules.RuleMatcher;
import com.auditflow.gateway.api.RuleCheck;
import com.auditflow.gateway.data.AlertRuleRepository;
import com.auditflow.gateway.data.RuleDryRun;
import com.auditflow.gateway.security.Roles.Permission;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Customer admins manage their own alert rules here. A condition is parsed by
 * the class that will run it, so a rule that could never fire is refused
 * now instead of staying silent later. Alerting picks changes up within
 * its refresh interval.
 */
@RestController
@RequestMapping("/api/v1/alert-rules")
public class AlertRuleController {

    /** Channels alerting-service has notifiers for. */
    static final Set<String> KNOWN_CHANNELS = Set.of("slack", "email");

    static final Duration DRY_RUN_DEFAULT_WINDOW = Duration.ofDays(7);

    /** The name ends up in a mail's subject and a Slack message, hence one line. */
    public record AlertRuleRequest(
            @NotBlank @Size(max = 255)
            @Pattern(regexp = "\\P{Cntrl}*", message = "must not contain line breaks or other control characters")
            String name,
            @Size(max = 1000) String description,
            EventType eventType,
            RiskLevel riskThreshold,
            @Size(max = Condition.MAX_LENGTH) String conditionExpression,
            Boolean enabled,
            @Size(max = 10) List<String> notificationChannels) {
    }

    private final AlertRuleRepository repository;
    private final RuleDryRun dryRun;
    private final RequestScope scope;

    public AlertRuleController(AlertRuleRepository repository, RuleDryRun dryRun, RequestScope scope) {
        this.repository = repository;
        this.dryRun = dryRun;
        this.scope = scope;
    }

    @GetMapping
    public List<AlertRule> list(HttpServletRequest request) {
        return repository.findAll(scope.customerId(request));
    }

    @GetMapping("/{ruleId}")
    public AlertRule get(HttpServletRequest request, @PathVariable("ruleId") String ruleId) {
        return repository.find(scope.customerId(request), ruleId).orElseThrow(AlertRuleController::noSuchRule);
    }

    @PostMapping
    public ResponseEntity<AlertRule> create(HttpServletRequest request, @Valid @RequestBody AlertRuleRequest body) {
        AlertRule rule = toRule(scope.requireOwn(request, Permission.MANAGE_RULES), UUID.randomUUID().toString(), body);
        repository.create(rule);
        return ResponseEntity.created(URI.create("/api/v1/alert-rules/" + rule.getRuleId())).body(rule);
    }

    /** Does not create: an id nobody gave out is a typo, not a new rule. */
    @PutMapping("/{ruleId}")
    public AlertRule replace(HttpServletRequest request, @PathVariable("ruleId") String ruleId,
                             @Valid @RequestBody AlertRuleRequest body) {
        AlertRule rule = toRule(scope.requireOwn(request, Permission.MANAGE_RULES), ruleId, body);
        if (!repository.replace(rule)) {
            throw noSuchRule();
        }
        return rule;
    }

    @DeleteMapping("/{ruleId}")
    public ResponseEntity<Void> delete(HttpServletRequest request, @PathVariable("ruleId") String ruleId) {
        if (!repository.delete(scope.requireOwn(request, Permission.MANAGE_RULES), ruleId)) {
            throw noSuchRule();
        }
        return ResponseEntity.noContent().build();
    }

    /**
     * Is this condition acceptable? The editor asks on every pause in
     * typing. The answer is a 200 either way, because half a condition is
     * the expected case and not an error.
     */
    @PostMapping("/validate")
    public RuleCheck.Validation validate(HttpServletRequest request, @Valid @RequestBody RuleCheck.Draft draft) {
        scope.requireOwn(request, Permission.PREVIEW_RULES);
        try {
            Condition.parse(draft.conditionExpression());
            return new RuleCheck.Validation(true, null);
        } catch (InvalidConditionException e) {
            return new RuleCheck.Validation(false, e.getMessage());
        }
    }

    /** How often would this have fired? By default in the last seven days. */
    @PostMapping("/dry-run")
    public RuleCheck.DryRun dryRun(HttpServletRequest request, @Valid @RequestBody RuleCheck.Draft draft,
                                   @RequestParam(name = "from", required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
                                   @RequestParam(name = "to", required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to) {
        String customerId = scope.requireOwn(request, Permission.PREVIEW_RULES);
        TimeWindow window = TimeWindow.resolve(from, to, DRY_RUN_DEFAULT_WINDOW, TimeWindow.MAX_LENGTH);
        AlertRule rule = AlertRule.builder()
                .ruleId("dry-run").customerId(customerId).name("dry-run").enabled(true)
                .eventType(draft.eventType()).riskThreshold(draft.riskThreshold())
                .conditionExpression(draft.conditionExpression())
                .build();
        return dryRun.run(matcher(rule), window.from(), window.to());
    }

    private static AlertRule toRule(String customerId, String ruleId, AlertRuleRequest body) {
        // keeps the caller's order and drops repeats
        Set<String> channels = new LinkedHashSet<>();
        for (String channel : body.notificationChannels() == null ? List.<String>of() : body.notificationChannels()) {
            if (channel == null || !KNOWN_CHANNELS.contains(channel)) {
                throw Params.badRequest("unknown notification channel (known: "
                        + KNOWN_CHANNELS.stream().sorted().toList() + ")");
            }
            channels.add(channel);
        }
        AlertRule rule = AlertRule.builder()
                .ruleId(ruleId)
                .customerId(customerId)
                .name(body.name().trim())
                .description(blankToNull(body.description()))
                .eventType(body.eventType())
                .riskThreshold(body.riskThreshold())
                .conditionExpression(blankToNull(body.conditionExpression()))
                .enabled(body.enabled() == null || body.enabled())
                .notificationChannels(List.copyOf(channels))
                .build();
        matcher(rule);
        return rule;
    }

    private static RuleMatcher matcher(AlertRule rule) {
        try {
            return RuleMatcher.of(rule);
        } catch (InvalidConditionException e) {
            throw Params.badRequest(e.getMessage());
        }
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

    private static ResponseStatusException noSuchRule() {
        return new ResponseStatusException(HttpStatus.NOT_FOUND, "no such rule");
    }
}
