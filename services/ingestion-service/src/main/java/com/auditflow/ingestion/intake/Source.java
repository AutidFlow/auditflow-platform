package com.auditflow.ingestion.intake;

import com.auditflow.common.model.Identifiers;

import java.util.Objects;

/** Who a request comes from, as its token proves: one tenant, and the only one it may write for. */
public record Source(String tenant, String sourceId, String mysqlInstance) {

    /** One static source per synthetic customer, exclusively in local mode. */
    public Source(String tenant) {
        this(tenant, "synthetic", null);
    }

    /**
     * Whoever can reach the port, when ingestion runs without tokens on a
     * developer's machine. It is a value of its own and not "no tenant", so
     * that a request nobody authenticated can never pass for it. No customer
     * can be called this either: it is not a valid id.
     */
    public static final Source ANYONE = new Source("*");

    public Source {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(sourceId, "sourceId");
    }

    /** A valid foreign identity rejects the entire request, regardless of item validation. */
    public void checkOwnership(String customerId, String claimedSource, int events) {
        boolean wrongCustomer = Identifiers.isValid(customerId) && !equals(ANYONE) && !tenant.equals(customerId);
        boolean wrongSource = Identifiers.isValid(claimedSource) && !sourceId.equals(claimedSource);
        if (wrongCustomer || wrongSource) {
            throw new RefusedException(RefusedException.Reason.TENANT_MISMATCH, events, 0,
                    "event ownership does not match the credential");
        }
    }
}
