package io.cacheserver.lock;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

/**
 * Redis lease lock with ownership-checked renewal/release and a fencing counter.
 * Critical downstream resources must validate fencing tokens; Redis leases alone
 * do not make a non-transactional business operation safe during failover.
 */
@Service
public class DistributedLockService {
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final DefaultRedisScript<Long> ACQUIRE_SCRIPT = new DefaultRedisScript<>("""
        if redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2]) then
          return redis.call('INCR', KEYS[2])
        end
        return 0
        """, Long.class);
    private static final DefaultRedisScript<Long> RENEW_SCRIPT = new DefaultRedisScript<>("""
        if redis.call('GET', KEYS[1]) == ARGV[1] then
          return redis.call('PEXPIRE', KEYS[1], ARGV[2])
        end
        return 0
        """, Long.class);
    private static final DefaultRedisScript<Long> RELEASE_SCRIPT = new DefaultRedisScript<>("""
        if redis.call('GET', KEYS[1]) == ARGV[1] then
          return redis.call('DEL', KEYS[1])
        end
        return 0
        """, Long.class);

    private final ReactiveStringRedisTemplate redis;

    public DistributedLockService(ReactiveStringRedisTemplate redis) {
        this.redis = redis;
    }

    public CompletionStage<Optional<LockLease>> acquire(String tenantId, String resource, Duration leaseTtl) {
        validate(tenantId, "tenantId");
        validate(resource, "resource");
        long ttlMillis = ttlMillis(leaseTtl);
        String token = newToken();
        List<String> keys = List.of(lockKey(tenantId, resource), fenceKey(tenantId, resource));
        return redis.execute(ACQUIRE_SCRIPT, keys, token, Long.toString(ttlMillis))
                .single()
                .map(fence -> fence > 0
                        ? Optional.of(new LockLease(token, fence, Instant.now().plusMillis(ttlMillis)))
                        : Optional.<LockLease>empty())
                .toFuture();
    }

    public CompletionStage<Boolean> renew(String tenantId, String resource, LockLease lease, Duration leaseTtl) {
        validate(tenantId, "tenantId");
        validate(resource, "resource");
        validateLease(lease);
        long ttlMillis = ttlMillis(leaseTtl);
        return redis.execute(RENEW_SCRIPT, List.of(lockKey(tenantId, resource)),
                        lease.token(), Long.toString(ttlMillis))
                .single()
                .map(result -> result == 1)
                .toFuture();
    }

    public CompletionStage<Boolean> release(String tenantId, String resource, LockLease lease) {
        validate(tenantId, "tenantId");
        validate(resource, "resource");
        validateLease(lease);
        return redis.execute(RELEASE_SCRIPT, List.of(lockKey(tenantId, resource)), lease.token())
                .single()
                .map(result -> result == 1)
                .toFuture();
    }

    private String lockKey(String tenantId, String resource) {
        return "cacheserver:lock:" + encode(tenantId) + ":" + encode(resource);
    }

    private String fenceKey(String tenantId, String resource) {
        return "cacheserver:fence:" + encode(tenantId) + ":" + encode(resource);
    }

    private String encode(String value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private String newToken() {
        byte[] bytes = new byte[32];
        RANDOM.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    private static long ttlMillis(Duration ttl) {
        if (ttl == null || ttl.isNegative() || ttl.isZero()) {
            throw new IllegalArgumentException("Lease TTL must be positive");
        }
        return Math.max(1, ttl.toMillis());
    }

    private static void validate(String value, String name) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(name + " is required");
    }

    private static void validateLease(LockLease lease) {
        if (lease == null || lease.token() == null || lease.token().isBlank()) {
            throw new IllegalArgumentException("A valid lock lease is required");
        }
    }
}
