package com.auditflow.ingestion.security;

import com.auditflow.ingestion.intake.AcceptedBatch;
import com.auditflow.ingestion.intake.AcceptedLedger;
import com.auditflow.ingestion.intake.SharedLimits;
import com.auditflow.ingestion.intake.Source;
import org.jspecify.annotations.Nullable;

import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/** A credential proves either one approved binding or nothing. */
public interface SourceAuthority extends AcceptedLedger.Registry, SharedLimits.Registry, AutoCloseable {

    Optional<Source> resolve(@Nullable String presented) throws SQLException;

    /**
     * How far the source that this credential proves has confirmed its log, or null when it never did.
     * {@code source} only says whose turn it is. The database goes by the credential.
     * Synthetic local sources have no ledger, and every other failure is an exception.
     */
    default @Nullable Instant confirmedThrough(Source source, String credential) throws SQLException {
        throw new SQLException("No coverage ledger");
    }

    /** @return how far coverage reaches now */
    default Instant recordCoverage(Source source, String credential, Instant from, Instant to,
                                   @Nullable String reason) throws SQLException {
        throw new SQLException("No coverage ledger");
    }

    /** Call it once for what Kafka acknowledged. A second entry would count the events twice. */
    @Override
    default void recordAccepted(String credential, String topic, String topicId, AcceptedBatch batch) throws SQLException {
        throw new SQLException("No ledger of accepted events");
    }

    /** Synthetic local sources share no limits. */
    @Override
    default OffsetDateTime time() throws SQLException {
        throw new SQLException("No shared limits");
    }

    @Override
    default SharedLimits.Answer claim(SharedLimits.Request request) throws SQLException {
        throw new SQLException("No shared limits");
    }

    @Override
    default void renewClaims(Set<UUID> finished, Set<UUID> sending) throws SQLException {
        throw new SQLException("No shared limits");
    }

    default void checkAvailable() throws SQLException {
    }

    @Override
    default void close() {
    }
}
