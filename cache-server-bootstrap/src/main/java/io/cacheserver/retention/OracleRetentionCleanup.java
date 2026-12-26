package io.cacheserver.retention;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Bounded, repeatable cleanup for expired Oracle state and old published events.
 * Failed outbox events are deliberately retained for operator investigation.
 */
@Component
@ConditionalOnProperty(prefix = "cacheserver.retention", name = "enabled", havingValue = "true")
public class OracleRetentionCleanup {
    private static final Logger log = LoggerFactory.getLogger(OracleRetentionCleanup.class);

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final int batchSize;
    private final int publishedOutboxRetentionDays;

    public OracleRetentionCleanup(JdbcTemplate jdbc, TransactionTemplate transactions, Environment environment) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.batchSize = environment.getProperty("cacheserver.retention.batch-size", Integer.class, 500);
        this.publishedOutboxRetentionDays = environment.getProperty(
                "cacheserver.retention.published-outbox-days", Integer.class, 30);
        if (batchSize < 1 || publishedOutboxRetentionDays < 1) {
            throw new IllegalArgumentException("Retention batch size and retention days must be positive");
        }
    }

    @Scheduled(fixedDelayString = "${cacheserver.retention.cleanup-interval-ms:3600000}")
    public void cleanup() {
        CleanupResult result = transactions.execute(status -> {
            int expiredState = jdbc.update("""
                DELETE FROM CS_STATE_METADATA
                 WHERE ROWID IN (
                    SELECT ROWID FROM CS_STATE_METADATA
                     WHERE STORAGE_TIER = 'ORACLE'
                       AND EXPIRES_AT IS NOT NULL
                       AND EXPIRES_AT < SYSTIMESTAMP
                       AND ROWNUM <= ?
                 )
                """, batchSize);
            int expiredIdempotency = jdbc.update("""
                DELETE FROM CS_IDEMPOTENCY
                 WHERE ROWID IN (
                    SELECT ROWID FROM CS_IDEMPOTENCY
                     WHERE EXPIRES_AT < SYSTIMESTAMP
                       AND ROWNUM <= ?
                 )
                """, batchSize);
            int publishedEvents = jdbc.update("""
                DELETE FROM CS_OUTBOX_EVENT
                 WHERE ROWID IN (
                    SELECT ROWID FROM CS_OUTBOX_EVENT
                     WHERE STATUS = 'PUBLISHED'
                       AND PUBLISHED_AT IS NOT NULL
                       AND PUBLISHED_AT < SYSTIMESTAMP - NUMTODSINTERVAL(?, 'DAY')
                       AND ROWNUM <= ?
                 )
                """, publishedOutboxRetentionDays, batchSize);
            return new CleanupResult(expiredState, expiredIdempotency, publishedEvents);
        });
        if (result != null && (result.expiredState() > 0 || result.expiredIdempotency() > 0 || result.publishedEvents() > 0)) {
            log.info("Oracle retention cleanup removed {} expired state records, {} idempotency records and {} published outbox events",
                    result.expiredState(), result.expiredIdempotency(), result.publishedEvents());
        }
    }

    public record CleanupResult(int expiredState, int expiredIdempotency, int publishedEvents) {
    }
}
