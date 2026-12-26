package io.cacheserver.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Objects;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.StringUtils;

/**
 * Appends an event in the caller's Oracle transaction boundary. When invoked
 * inside an existing Spring transaction using the same DataSource, the insert
 * participates in that transaction; otherwise this service creates one.
 */
@Service
public class OutboxService {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final ObjectMapper objectMapper;

    public OutboxService(JdbcTemplate jdbc, TransactionTemplate transactions, ObjectMapper objectMapper) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.objectMapper = objectMapper;
    }

    public String append(String tenantId, String aggregateType, String aggregateId,
                         String eventType, Object payload, String deduplicationKey) {
        requireText(tenantId, "tenantId", 100);
        requireText(aggregateType, "aggregateType", 100);
        requireText(aggregateId, "aggregateId", 256);
        requireText(eventType, "eventType", 100);
        if (deduplicationKey != null && deduplicationKey.length() > 200) {
            throw new IllegalArgumentException("deduplicationKey must be at most 200 characters");
        }
        final String json;
        try {
            json = objectMapper.writeValueAsString(Objects.requireNonNull(payload, "payload"));
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Outbox payload cannot be serialized", e);
        }

        return transactions.execute(status -> {
            String eventId = UUID.randomUUID().toString();
            jdbc.update("""
                INSERT INTO CS_OUTBOX_EVENT
                  (EVENT_ID, TENANT_ID, AGGREGATE_TYPE, AGGREGATE_ID, EVENT_TYPE,
                   PAYLOAD, STATUS, CREATED_AT, ATTEMPT_COUNT, AVAILABLE_AT, DEDUPLICATION_KEY)
                VALUES (?, ?, ?, ?, ?, ?, 'NEW', SYSTIMESTAMP, 0, SYSTIMESTAMP, ?)
                """, eventId, tenantId, aggregateType, aggregateId, eventType, json, deduplicationKey);
            return eventId;
        });
    }

    private static void requireText(String value, String name, int maxLength) {
        if (!StringUtils.hasText(value) || value.length() > maxLength) {
            throw new IllegalArgumentException(name + " must be non-blank and at most " + maxLength + " characters");
        }
    }
}
