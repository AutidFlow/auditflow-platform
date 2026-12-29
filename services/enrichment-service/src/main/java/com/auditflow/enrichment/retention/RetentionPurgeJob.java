package com.auditflow.enrichment.retention;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;

/**
 * Deletes Aurora event metadata past the retention window, in batches. A
 * batch is one short transaction: besides the rows it takes their share out
 * of the dashboard's counters, and it holds locks on both until it commits.
 *
 * <p>Every replica starts this at the same second. A Postgres advisory lock
 * lets one of them work; the others see it is taken and stop. The lock is
 * held for one batch at a time and goes with the transaction, so an
 * instance that dies half way does not leave it behind.
 *
 * <p>Deliberately Aurora-only: the S3 evidence is immutable by design and
 * Kafka's retention is a topic setting declared by the producers.
 */
@Component
public class RetentionPurgeJob {

    private static final Logger log = LoggerFactory.getLogger(RetentionPurgeJob.class);

    /** Any number, as long as nothing else in this database takes the same one. */
    private static final long PURGE_LOCK = 4_000_315L;

    private final JdbcTemplate jdbcTemplate;
    private final TransactionTemplate transaction;
    private final RetentionProperties props;

    public RetentionPurgeJob(JdbcTemplate jdbcTemplate, TransactionTemplate transaction, RetentionProperties props) {
        this.jdbcTemplate = jdbcTemplate;
        this.transaction = transaction;
        this.props = props;
    }

    @Scheduled(cron = "${audit.retention.cron:0 15 3 * * *}")
    public void scheduledPurge() {
        if (!props.enabled()) {
            return;
        }
        purge();
    }

    /** @return rows deleted by this instance */
    public long purge() {
        Instant cutoff = Instant.now().minus(Duration.ofDays(props.days()));
        long total = 0;
        int deleted;
        do {
            deleted = transaction.execute(status -> deleteBatch(cutoff));
            total += deleted;
        } while (deleted == props.batchSize());
        if (total > 0) {
            log.info("Retention purge removed {} audit_events rows older than {} ({} days)", total, cutoff, props.days());
        }
        return total;
    }

    private int deleteBatch(Instant cutoff) {
        if (!jdbcTemplate.queryForObject("SELECT pg_try_advisory_xact_lock(?)", Boolean.class, PURGE_LOCK)) {
            log.info("Another instance is running the retention purge; leaving it to that one");
            return 0;
        }
        return jdbcTemplate.queryForObject("SELECT purge_expired_events(?, ?)",
                Integer.class, Timestamp.from(cutoff), props.batchSize());
    }
}
