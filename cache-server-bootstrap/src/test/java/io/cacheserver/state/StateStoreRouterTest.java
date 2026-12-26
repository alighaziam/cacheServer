package io.cacheserver.state;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.mock;

import io.cacheserver.core.state.StateCategory;
import io.cacheserver.state.oracle.OracleStateStore;
import io.cacheserver.state.redis.RedisStateStore;
import org.junit.jupiter.api.Test;

class StateStoreRouterTest {
    private final RedisStateStore redis = mock(RedisStateStore.class);
    private final OracleStateStore oracle = mock(OracleStateStore.class);
    private final StateStoreRouter router = new StateStoreRouter(redis, oracle);

    @Test void ephemeralStateUsesRedis() {
        assertSame(redis, router.selectedStore(StateCategory.SESSION));
        assertSame(redis, router.selectedStore(StateCategory.CACHE_ENTRY));
        assertSame(redis, router.selectedStore(StateCategory.DISTRIBUTED_LOCK));
    }

    @Test void durableStateUsesOracle() {
        assertSame(oracle, router.selectedStore(StateCategory.BUSINESS));
        assertSame(oracle, router.selectedStore(StateCategory.IDEMPOTENCY_RECORD));
        assertSame(oracle, router.selectedStore(StateCategory.OUTBOX));
        assertSame(oracle, router.selectedStore(StateCategory.TENANT_CONFIGURATION));
    }
}
