package com.auditflow.common.rules;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.enums.RiskLevel;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.ComplianceControl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.expression.EvaluationContext;
import org.springframework.expression.Expression;
import org.springframework.expression.MethodResolver;
import org.springframework.expression.spel.SpelEvaluationException;
import org.springframework.expression.spel.SpelMessage;
import org.springframework.expression.spel.SpelNode;
import org.springframework.expression.spel.SpelParserConfiguration;
import org.springframework.expression.spel.ast.OperatorMatches;
import org.springframework.expression.spel.ast.PropertyOrFieldReference;
import org.springframework.expression.spel.standard.SpelExpression;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.expression.spel.support.SimpleEvaluationContext;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

/**
 * The condition on an alert rule: a customer-written predicate over an
 * event, e.g. {@code "anomalous && resource == 'customers_table'"} or
 * {@code "!ipAddress.startsWith('10.')"}.
 *
 * <p>Customers write these and we run them, on a thread every customer
 * shares. {@link #parse} is the only way to get one, and it refuses what
 * could hurt:
 *
 * <ul>
 *   <li><b>Reaching out.</b> Spring's {@link SimpleEvaluationContext} has
 *       no types ({@code T(java.lang.Runtime)}), constructors, beans or
 *       assignment. {@link AllowListMethodResolver} then narrows method
 *       calls to a short list of cheap ones.</li>
 *   <li><b>Burning CPU.</b> Length alone does not bound cost: lists nested
 *       inside lists fit 8<sup>23</sup> steps into 494 characters. So one
 *       evaluation may take at most {@value #MAX_OPERATIONS} operations,
 *       and regular expressions ({@code matches}) are not available.</li>
 * </ul>
 *
 * <p>An event that lacks a field the condition looks at does not match.
 * That is not an error: most events have no {@code ipAddress}.
 *
 * <p>Immutable and safe to share between threads.
 */
public final class Condition implements Predicate<AuditEvent> {

    /** Long enough for any predicate over an event. Mirrored by a {@code @Size} on the API. */
    public static final int MAX_LENGTH = 512;

    static final int MAX_OPERATIONS = 1_000;

    private static final Logger log = LoggerFactory.getLogger(Condition.class);
    private static final Duration WARN_EVERY = Duration.ofMinutes(10);
    private static final MethodResolver METHODS = new AllowListMethodResolver();
    private static final SpelExpressionParser PARSER = new SpelExpressionParser(SpelParserConfiguration.builder()
            .maximumExpressionLength(MAX_LENGTH)
            .maximumOperations(MAX_OPERATIONS)
            .build());

    /** Every field populated, so parsing never trips over a null it would not see in production. */
    private static final AuditEvent SAMPLE = AuditEvent.builder()
            .eventId("sample").customerId("sample").sourceId("sample-source")
            .userId("sample-user").sessionId("sample-session")
            .timestamp(Instant.EPOCH).type(EventType.AUTH_EVENT).resource("sample").action("SAMPLE")
            .query("").ipAddress("203.0.113.1").userAgent("sample").location("sample")
            .controls(List.of()).riskLevel(RiskLevel.LOW).anomalous(false).tags(Map.of())
            .build();

    private static final Condition ALWAYS = new Condition(null);

    private final SpelExpression expression;
    private final AtomicLong warnedAt = new AtomicLong();

    private Condition(SpelExpression expression) {
        this.expression = expression;
    }

    /**
     * Parses a condition and runs it once against a sample event, so one
     * that cannot work is refused when the rule is written rather than
     * silently never firing. Null or blank means "always".
     *
     * @throws InvalidConditionException with a message fit to show its author
     */
    public static Condition parse(String text) throws InvalidConditionException {
        if (text == null || text.isBlank()) {
            return ALWAYS;
        }
        if (text.length() > MAX_LENGTH) {
            // said plainly here rather than as the parser's own error
            throw new InvalidConditionException("condition is longer than " + MAX_LENGTH + " characters");
        }
        Object result;
        SpelExpression expression;
        try {
            expression = PARSER.parseRaw(text);
            refuseTheUnavailable(expression.getAST());
            result = expression.getValue(context(SAMPLE));
        } catch (RuntimeException e) {
            throw new InvalidConditionException("condition is not a valid expression over an event: " + e.getMessage());
        }
        if (!(result instanceof Boolean)) {
            throw new InvalidConditionException("condition must evaluate to true/false, got "
                    + (result == null ? "null" : result.getClass().getSimpleName()));
        }
        return new Condition(expression);
    }

    @Override
    public boolean test(AuditEvent event) {
        if (expression == null) {
            return true;
        }
        try {
            return Boolean.TRUE.equals(expression.getValue(context(event), Boolean.class));
        } catch (SpelEvaluationException e) {
            if (!isAboutAMissingField(e)) {
                warn(event, e);
            }
        } catch (RuntimeException e) {
            warn(event, e);
        }
        return false;
    }

    private static boolean isAboutAMissingField(SpelEvaluationException e) {
        return e.getMessageCode() == SpelMessage.METHOD_CALL_ON_NULL_OBJECT_NOT_ALLOWED
                || e.getMessageCode() == SpelMessage.PROPERTY_OR_FIELD_NOT_READABLE_ON_NULL
                || e.getMessageCode() == SpelMessage.CANNOT_INDEX_INTO_NULL_VALUE;
    }

    /** At most one line per condition every ten minutes: a rule sees every event its customer sends. */
    private void warn(AuditEvent event, RuntimeException e) {
        long now = System.nanoTime();
        long last = warnedAt.get();
        if ((last == 0 || now - last > WARN_EVERY.toNanos()) && warnedAt.compareAndSet(last, now)) {
            log.warn("A rule condition of customer {} failed on an event and counts as no match: {}",
                    event.getCustomerId(), e.getMessage());
        }
    }

    private static void refuseTheUnavailable(SpelNode node) throws InvalidConditionException {
        if (node instanceof OperatorMatches) {
            throw new InvalidConditionException(
                    "condition uses 'matches', which is not available; use contains, startsWith or endsWith");
        }
        if (node instanceof PropertyOrFieldReference field && field.getName().equals("rawLog")) {
            throw new InvalidConditionException(
                    "condition uses 'rawLog', which is excluded from the event pipeline");
        }
        if (node instanceof PropertyOrFieldReference field && ("arrivalTimestamp".equalsIgnoreCase(field.getName())
                || "isArrivalTimestamp".equalsIgnoreCase(field.getName()))) {
            throw new InvalidConditionException("condition uses 'arrivalTimestamp', which is reserved for evidence");
        }
        for (int i = 0; i < node.getChildCount(); i++) {
            refuseTheUnavailable(node.getChild(i));
        }
    }

    /**
     * Read-only data binding plus the allow-listed methods. Note the absence
     * of {@code withInstanceMethods()}: it and {@code withMethodResolvers}
     * are alternatives, and calling both would put every public method back.
     */
    private static EvaluationContext context(AuditEvent root) {
        return SimpleEvaluationContext.forReadOnlyDataBinding()
                .withMethodResolvers(METHODS)
                .withRootObject(new Facts(root))
                .build();
    }

    /**
     * Expose only fields available to the historical preview. Even computed
     * property names in a branch skipped during validation see this same view.
     */
    private record Facts(String eventId, String customerId, String sourceId, String userId, String sessionId,
                         Instant timestamp, EventType type, String resource, String action, String query,
                         String ipAddress, String userAgent, String location, List<ComplianceControl> controls,
                         RiskLevel riskLevel, boolean anomalous, Map<String, String> tags) {
        Facts(AuditEvent event) {
            this(event.getEventId(), event.getCustomerId(), event.getSourceId(), event.getUserId(), event.getSessionId(),
                    event.recordedTimestamp(), event.getType(), event.getResource(), event.getAction(), event.getQuery(),
                    event.getIpAddress(), event.getUserAgent(), event.getLocation(), event.getControls(),
                    event.getRiskLevel(), event.isAnomalous(), event.getTags());
        }

        @Override
        public String toString() {
            return "Rule facts";
        }
    }

    @Override
    public String toString() {
        return expression == null ? "(always)" : expression.getExpressionString();
    }
}
