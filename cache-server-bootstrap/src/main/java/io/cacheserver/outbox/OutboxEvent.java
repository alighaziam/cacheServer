package io.cacheserver.outbox;

import com.fasterxml.jackson.databind.JsonNode;

/** Immutable event accepted by the durable outbox. */
public record OutboxEvent(
        String eventId,
        String tenantId,
        String aggregateType,
        String aggregateId,
        String eventType,
        JsonNode payload,
        String deduplicationKey) {
}
