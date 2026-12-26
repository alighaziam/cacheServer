package io.cacheserver.lock;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;

class DistributedLockServiceTest {
    private final DistributedLockService locks =
            new DistributedLockService(mock(ReactiveStringRedisTemplate.class));

    @Test void rejectsMissingTenantAndResource() {
        assertThrows(IllegalArgumentException.class,
                () -> locks.acquire("", "order-1", Duration.ofSeconds(5)));
        assertThrows(IllegalArgumentException.class,
                () -> locks.acquire("tenant-a", " ", Duration.ofSeconds(5)));
    }

    @Test void rejectsNonPositiveLease() {
        assertThrows(IllegalArgumentException.class,
                () -> locks.acquire("tenant-a", "order-1", Duration.ZERO));
    }

    @Test void rejectsMissingOwnershipLease() {
        assertThrows(IllegalArgumentException.class,
                () -> locks.release("tenant-a", "order-1", null));
    }
}
