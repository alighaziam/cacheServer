package io.cacheserver.outbox;

/** External delivery port. Implementations must throw when the destination did not accept the event. */
@FunctionalInterface
public interface OutboxPublisher {
    void publish(OutboxDelivery delivery);
}
