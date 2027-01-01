package com.auditflow.ingestion.security;

import com.auditflow.common.model.Identifiers;
import com.auditflow.ingestion.intake.Source;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;

/**
 * Synthetic local fixtures only. Real sources are enrolled through EnrollmentRegistry.
 *
 * <p>A token that proved no more than "some source we know" would let any
 * of them write any customer's trail: one source that is broken into, or one
 * customer given a token for their own events, could forge another's. That
 * is the one thing an audit trail may not permit, so the tenant half is not
 * optional.
 *
 * <p>Configured as {@code tenant=token,tenant=token}. A tenant can have
 * several tokens, which is how one is replaced without a gap: add the new
 * one, move the sources over, take the old one out. Only the first {@code =}
 * of an entry separates, so a base64 token keeps its padding.
 *
 * <p>Tokens are kept, and looked up, as SHA-256 digests. How long a lookup
 * takes can only say something about the digest of a guess, and nothing
 * about how close the guess was.
 */
final class TenantTokens implements SourceAuthority {

    private static final Logger log = LoggerFactory.getLogger(TenantTokens.class);

    private static final String SETTING = "audit.ingestion.tokens (AUDIT_INGESTION_TOKENS)";
    private static final int GUESSABLE_BELOW = 32;

    /** Empty means open, which {@link #parse} only allows on request. */
    private final Map<String, Source> sourceByDigest;

    private TenantTokens(Map<String, Source> sourceByDigest) {
        this.sourceByDigest = sourceByDigest;
    }

    /**
     * Fails at startup rather than on somebody's first request. No message
     * repeats any part of an entry that is wrong: with the two halves
     * swapped, what looks like the tenant is the token.
     *
     * @param spec      {@code tenant=token[,tenant=token...]}
     * @param allowOpen whether it is acceptable to have no tokens at all
     * @throws IllegalStateException when it is malformed, or when two tenants would share a token
     */
    static TenantTokens parse(String spec, boolean allowOpen) {
        Map<String, Source> sources = new HashMap<>();
        String[] entries = spec.split(",");
        for (int i = 0; i < entries.length; i++) {
            if (entries[i].isBlank()) {
                continue;
            }
            String[] halves = entries[i].split("=", 2);
            String tenant = halves[0].trim();
            String token = halves.length < 2 ? "" : halves[1].trim();
            if (token.isEmpty() || !Identifiers.isValid(tenant)) {
                throw new IllegalStateException("entry " + (i + 1) + " of " + SETTING
                        + " is not tenant=token, where the tenant is " + Identifiers.DESCRIPTION);
            }
            if (token.length() < GUESSABLE_BELOW) {
                log.warn("The ingestion token of {} has fewer than {} characters and may be guessed. "
                        + "Replace it with a random one, for example from: openssl rand -hex 32", tenant, GUESSABLE_BELOW);
            }
            Source previous = sources.put(HexFormat.of().formatHex(digest(token)), new Source(tenant));
            if (previous != null) {
                throw new IllegalStateException(previous.tenant() + " and " + tenant + " have the same token in "
                        + SETTING + "; a token has to say which tenant it belongs to");
            }
        }
        if (!sources.isEmpty()) {
            log.info("{} ingestion token(s) configured, for {}", sources.size(),
                    sources.values().stream().map(Source::tenant).distinct().sorted().toList());
        } else if (allowOpen) {
            log.warn("{} is empty: ingestion is OPEN and takes events for any customer from anybody. "
                    + "Only for a developer's machine.", SETTING);
        } else {
            throw new IllegalStateException(SETTING + " is empty, so anybody could write any customer's audit trail. "
                    + "Set it to tenant=token[,tenant=token...]. On a developer's machine, "
                    + "audit.ingestion.allow-open=true runs without.");
        }
        return new TenantTokens(Map.copyOf(sources));
    }

    /** @return who the token belongs to, or empty when it is nobody's */
    @Override
    public Optional<Source> resolve(@Nullable String presented) {
        if (sourceByDigest.isEmpty()) {
            return Optional.of(Source.ANYONE);
        }
        return Optional.ofNullable(presented).map(token -> sourceByDigest.get(HexFormat.of().formatHex(digest(token))));
    }

    static byte[] digest(String token) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is part of every Java", e);
        }
    }
}
