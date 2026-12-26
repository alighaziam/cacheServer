package io.cacheserver.outbox;

public record OutboxDelivery(
        String eventId,
        String tenantId,
        String aggregateType,
        String aggregateId,
        String eventType,
        String payload) {
}
