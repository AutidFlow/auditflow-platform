package com.auditflow.ingestion.security;

import com.auditflow.ingestion.intake.Source;
import org.jspecify.annotations.Nullable;

import java.sql.SQLException;
import java.util.Optional;

/** A credential proves either one approved binding or nothing. */
interface SourceAuthority extends AutoCloseable {

    Optional<Source> resolve(@Nullable String presented) throws SQLException;

    default void checkAvailable() throws SQLException {
    }

    @Override
    default void close() {
    }
}
