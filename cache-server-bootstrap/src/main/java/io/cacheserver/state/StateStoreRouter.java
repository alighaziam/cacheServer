package io.cacheserver.state;

import io.cacheserver.core.state.StateCategory;
import io.cacheserver.core.state.StateRecord;
import io.cacheserver.core.state.StateStore;
import io.cacheserver.state.oracle.OracleStateStore;
import io.cacheserver.state.redis.RedisStateStore;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Component;

/** Routes durable categories to Oracle and ephemeral categories to Redis. */
@Primary
@Component
public class StateStoreRouter implements StateStore {
    private final StateStore redis;
    private final StateStore oracle;
    private final StateStoreResilience resilience;

    public StateStoreRouter(RedisStateStore redis, OracleStateStore oracle) {
        this(redis, oracle, StateStoreResilience.disabled());
    }

    @Autowired
    public StateStoreRouter(RedisStateStore redis, OracleStateStore oracle, StateStoreResilience resilience) {
        this.redis = redis;
        this.oracle = oracle;
        this.resilience = resilience;
    }

    @Override public CompletionStage<Optional<StateRecord>> find(String tenantId, StateCategory category, String key) {
        return resilience.executeRead(category, () -> selectedStore(category).find(tenantId, category, key));
    }

    @Override public CompletionStage<StateRecord> create(StateRecord record) {
        return resilience.execute(record.category(), () -> selectedStore(record.category()).create(record));
    }

    @Override public CompletionStage<StateRecord> update(StateRecord record, long expectedVersion) {
        return resilience.execute(record.category(), () -> selectedStore(record.category()).update(record, expectedVersion));
    }

    @Override public CompletionStage<Boolean> delete(String tenantId, StateCategory category, String key, long expectedVersion) {
        return resilience.execute(category, () -> selectedStore(category).delete(tenantId, category, key, expectedVersion));
    }

    StateStore selectedStore(StateCategory category) {
        return switch (category) {
            case SESSION, REQUEST_CONTEXT, CACHE_ENTRY, DISTRIBUTED_LOCK -> redis;
            case IDEMPOTENCY_RECORD, WORKFLOW, BUSINESS, AUDIT, OUTBOX, TENANT_CONFIGURATION -> oracle;
        };
    }
}
