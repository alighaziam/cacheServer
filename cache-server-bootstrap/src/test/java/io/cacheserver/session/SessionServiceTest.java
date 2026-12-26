package io.cacheserver.session;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import io.cacheserver.core.state.StateCategory;
import io.cacheserver.core.state.StateRecord;
import io.cacheserver.core.state.StateStore;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class SessionServiceTest {
    private final StateStore store = mock(StateStore.class);
    private final SessionService sessions = new SessionService(store, Duration.ofMinutes(30));

    @Test void createsHighEntropySessionWithExpiryAndTenantScope() {
        when(store.create(any())).thenAnswer(invocation ->
                CompletableFuture.completedFuture((StateRecord) invocation.getArgument(0)));
        StateRecord created = sessions.create("tenant-a", Map.of("role", "user")).toCompletableFuture().join();
        assertEquals(StateCategory.SESSION, created.category());
        assertEquals("tenant-a", created.tenantId());
        assertEquals(0, created.version());
        assertEquals(43, created.key().length());
        assertTrue(created.expiresAt().isAfter(Instant.now()));
        verify(store).create(created);
    }

    @Test void rejectsNonPositiveTtl() {
        assertThrows(IllegalArgumentException.class, () -> new SessionService(store, Duration.ZERO));
    }
}
