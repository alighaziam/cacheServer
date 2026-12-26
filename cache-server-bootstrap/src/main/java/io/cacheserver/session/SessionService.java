package io.cacheserver.session;

import io.cacheserver.core.state.StateCategory;
import io.cacheserver.core.state.StateRecord;
import io.cacheserver.core.state.StateStore;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class SessionService {
    private static final SecureRandom RANDOM = new SecureRandom();
    private final StateStore stateStore;
    private final Duration sessionTtl;

    public SessionService(StateStore stateStore,
            @Value("${cacheserver.session.ttl:PT30M}") Duration sessionTtl) {
        if (sessionTtl.isNegative() || sessionTtl.isZero()) {
            throw new IllegalArgumentException("Session TTL must be positive");
        }
        this.stateStore = stateStore;
        this.sessionTtl = sessionTtl;
    }

    public CompletionStage<StateRecord> create(String tenantId, Map<String, String> attributes) {
        String sessionId = newSessionId();
        Instant now = Instant.now();
        StateRecord record = new StateRecord(sessionId, tenantId, StateCategory.SESSION, 0,
                now, now.plus(sessionTtl), attributes);
        return stateStore.create(record);
    }

    public CompletionStage<Optional<StateRecord>> find(String tenantId, String sessionId) {
        return stateStore.find(tenantId, StateCategory.SESSION, sessionId);
    }

    public CompletionStage<Optional<StateRecord>> refresh(String tenantId, String sessionId) {
        return find(tenantId, sessionId).thenCompose(found -> {
            if (found.isEmpty()) return java.util.concurrent.CompletableFuture.completedFuture(Optional.empty());
            StateRecord current = found.get();
            StateRecord refreshed = new StateRecord(current.key(), current.tenantId(), current.category(),
                    current.version() + 1, current.createdAt(), Instant.now().plus(sessionTtl), current.attributes());
            return stateStore.update(refreshed, current.version()).thenApply(Optional::of);
        });
    }

    public CompletionStage<Boolean> invalidate(String tenantId, String sessionId, long expectedVersion) {
        return stateStore.delete(tenantId, StateCategory.SESSION, sessionId, expectedVersion);
    }

    private String newSessionId() {
        byte[] bytes = new byte[32];
        RANDOM.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }
}
