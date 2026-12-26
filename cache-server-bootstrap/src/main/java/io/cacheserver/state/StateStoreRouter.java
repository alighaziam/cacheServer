package io.cacheserver.state;

import io.cacheserver.core.state.StateCategory;
import io.cacheserver.core.state.StateRecord;
import io.cacheserver.core.state.StateStore;
import io.cacheserver.state.oracle.OracleStateStore;
import io.cacheserver.state.redis.RedisStateStore;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Component;

/** Routes durable categories to Oracle and ephemeral categories to Redis. */
@Primary
@Component
public class StateStoreRouter implements StateStore {
    private final StateStore redis;
    private final StateStore oracle;

    public StateStoreRouter(RedisStateStore redis, OracleStateStore oracle) {
        this.redis = redis;
        this.oracle = oracle;
    }

    @Override public CompletionStage<Optional<StateRecord>> find(String tenantId, StateCategory category, String key) {
        return selectedStore(category).find(tenantId, category, key);
    }
    @Override public CompletionStage<StateRecord> create(StateRecord record) {
        return selectedStore(record.category()).create(record);
    }
    @Override public CompletionStage<StateRecord> update(StateRecord record, long expectedVersion) {
        return selectedStore(record.category()).update(record, expectedVersion);
    }
    @Override public CompletionStage<Boolean> delete(String tenantId, StateCategory category, String key, long expectedVersion) {
        return selectedStore(category).delete(tenantId, category, key, expectedVersion);
    }

    StateStore selectedStore(StateCategory category) {
        return switch (category) {
            case SESSION, REQUEST_CONTEXT, CACHE_ENTRY, DISTRIBUTED_LOCK -> redis;
            case IDEMPOTENCY_RECORD, WORKFLOW, BUSINESS, AUDIT, OUTBOX, TENANT_CONFIGURATION -> oracle;
        };
    }
}
