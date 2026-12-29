package com.auditflow.agent;

import com.auditflow.common.model.Identifiers;
import org.springframework.core.env.Environment;

import java.util.UUID;

/** Public identity only. Secrets are never part of a checkpoint, event or failure message. */
public record SourceBinding(String customer, String source, String instance) {

    public SourceBinding {
        if (!Identifiers.isValid(customer) || !Identifiers.isValid(source)) {
            throw new IllegalStateException("Explicit agent.customer-id and agent.source-id are required");
        }
        if (instance != null && !instance.matches("[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}")) {
            throw new IllegalStateException("agent.mysql-instance must be the approved server UUID");
        }
    }

    static SourceBinding configured(Environment env) {
        String[] profiles = env.getActiveProfiles();
        if (profiles.length == 1 && "local".equals(profiles[0])) {
            if (env.containsProperty("agent.mysql-instance") || env.containsProperty("agent.source-id")
                    || env.getProperty("agent.ingestion.token", "").startsWith("af1_")) {
                throw new IllegalStateException("The local profile is reserved for synthetic sources");
            }
            return new SourceBinding(env.getProperty("agent.customer-id"), "synthetic", null);
        }
        if (env.matchesProfiles("local", "guest") || env.getProperty("agent.checkpoint-file", "").isBlank()
                || env.getProperty("agent.mysql-instance", "").isBlank()) {
            throw new IllegalStateException("Dedicated MySQL enrollment and a persistent checkpoint are required");
        }
        return new SourceBinding(env.getProperty("agent.customer-id"), env.getProperty("agent.source-id"),
                env.getProperty("agent.mysql-instance"));
    }

    /** Match the actual server on the same physical session that reads the log. */
    public SourceBinding onServer(String actual) {
        if (actual == null || instance != null && !instance.equals(actual)) {
            throw new IllegalStateException("Source instance changed. Reconcile enrollment before resuming.");
        }
        return new SourceBinding(customer, source, UUID.fromString(actual).toString());
    }
}
