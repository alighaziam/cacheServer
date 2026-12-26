package io.cacheserver.outbox;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * At-least-once Oracle outbox dispatcher. Claiming is an atomic conditional
 * update with a lease; delivery is outside the DB transaction. Consumers must
 * deduplicate by eventId because a process can crash after delivery but before
 * marking the row PUBLISHED.
 */
@Component
@org.springframework.boot.autoconfigure.condition.ConditionalOnExpression("'\${cacheserver.outbox.enabled:false}' == 'true' and '\${cacheserver.outbox.webhook-url:}' != ''")
public class OutboxDispatcher {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final OutboxPublisher publisher;
    private final String owner = UUID.randomUUID().toString();
    private final int maxAttempts;
    private final int leaseSeconds;

    public OutboxDispatcher(JdbcTemplate jdbc, TransactionTemplate transactions,
                            OutboxPublisher publisher,
                            org.springframework.core.env.Environment environment) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.publisher = publisher;
        this.maxAttempts = environment.getProperty("cacheserver.outbox.max-attempts", Integer.class, 12);
        this.leaseSeconds = environment.getProperty("cacheserver.outbox.lease-seconds", Integer.class, 60);
    }

    @Scheduled(fixedDelayString = "${cacheserver.outbox.poll-interval-ms:1000}")
    public void dispatchOne() {
        OutboxDelivery event = claim();
        if (event == null) return;
        try {
            publisher.publish(event);
            jdbc.update("""
                UPDATE CS_OUTBOX_EVENT
                   SET STATUS = 'PUBLISHED', PUBLISHED_AT = SYSTIMESTAMP,
                       LOCKED_UNTIL = NULL, LOCK_OWNER = NULL, LAST_ERROR = NULL
                 WHERE EVENT_ID = ? AND STATUS = 'PROCESSING' AND LOCK_OWNER = ?
                """, event.eventId(), owner);
        } catch (Exception failure) {
            recordFailure(event.eventId(), failure);
        }
    }

    private OutboxDelivery claim() {
        return transactions.execute(status -> {
            List<String> candidates = jdbc.query("""
                SELECT EVENT_ID FROM (
                    SELECT EVENT_ID FROM CS_OUTBOX_EVENT
                     WHERE ATTEMPT_COUNT < ?
                       AND AVAILABLE_AT <= SYSTIMESTAMP
                       AND (STATUS = 'NEW' OR (STATUS = 'PROCESSING' AND LOCKED_UNTIL < SYSTIMESTAMP))
                     ORDER BY AVAILABLE_AT, CREATED_AT
                ) WHERE ROWNUM = 1
                """, (rs, row) -> rs.getString(1), maxAttempts);
            if (candidates.isEmpty()) return null;
            String id = candidates.get(0);
            int claimed = jdbc.update("""
                UPDATE CS_OUTBOX_EVENT
                   SET STATUS = 'PROCESSING', LOCK_OWNER = ?,
                       LOCKED_UNTIL = SYSTIMESTAMP + NUMTODSINTERVAL(?, 'SECOND'),
                       ATTEMPT_COUNT = ATTEMPT_COUNT + 1
                 WHERE EVENT_ID = ? AND ATTEMPT_COUNT < ? AND AVAILABLE_AT <= SYSTIMESTAMP
                   AND (STATUS = 'NEW' OR (STATUS = 'PROCESSING' AND LOCKED_UNTIL < SYSTIMESTAMP))
                """, owner, leaseSeconds, id, maxAttempts);
            if (claimed == 0) return null;
            return jdbc.queryForObject("""
                SELECT EVENT_ID, TENANT_ID, AGGREGATE_TYPE, AGGREGATE_ID, EVENT_TYPE, PAYLOAD
                  FROM CS_OUTBOX_EVENT WHERE EVENT_ID = ? AND LOCK_OWNER = ?
                """, (rs, row) -> new OutboxDelivery(rs.getString("EVENT_ID"), rs.getString("TENANT_ID"),
                    rs.getString("AGGREGATE_TYPE"), rs.getString("AGGREGATE_ID"),
                    rs.getString("EVENT_TYPE"), rs.getString("PAYLOAD")), id, owner);
        });
    }

    private void recordFailure(String eventId, Exception failure) {
        String message = failure.getClass().getSimpleName() + ": " + String.valueOf(failure.getMessage());
        if (message.length() > 1900) message = message.substring(0, 1900);
        // Attempts were incremented at claim time. Exponential backoff is capped at one hour.
        Integer attempts = jdbc.queryForObject(
                "SELECT ATTEMPT_COUNT FROM CS_OUTBOX_EVENT WHERE EVENT_ID = ? AND LOCK_OWNER = ?",
                Integer.class, eventId, owner);
        if (attempts == null) return;
        boolean exhausted = attempts >= maxAttempts;
        long delaySeconds = Math.min(3600L, 1L << Math.min(attempts, 12));
        jdbc.update("""
            UPDATE CS_OUTBOX_EVENT
               SET STATUS = ?, AVAILABLE_AT = SYSTIMESTAMP + NUMTODSINTERVAL(?, 'SECOND'),
                   LOCKED_UNTIL = NULL, LOCK_OWNER = NULL, LAST_ERROR = ?
             WHERE EVENT_ID = ? AND STATUS = 'PROCESSING' AND LOCK_OWNER = ?
            """, exhausted ? "FAILED" : "NEW", exhausted ? 0 : delaySeconds,
                message, eventId, owner);
    }
}
