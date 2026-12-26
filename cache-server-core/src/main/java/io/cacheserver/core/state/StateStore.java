package io.cacheserver.core.state;

import java.util.Optional;
import java.util.concurrent.CompletionStage;

/**
 * Asynchronous persistence port. Implementations must not block a reactive proxy
 * event loop. Durable business-state implementations use Oracle; ephemeral
 * implementations may use Redis according to an explicit state policy.
 */
public interface StateStore {
    CompletionStage<Optional<StateRecord>> find(String tenantId, StateCategory category, String key);
    CompletionStage<StateRecord> create(StateRecord record);
    CompletionStage<StateRecord> update(StateRecord record, long expectedVersion);
    CompletionStage<Boolean> delete(String tenantId, StateCategory category, String key, long expectedVersion);
}
