package io.cacheserver.state.redis;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.cacheserver.core.state.StateCategory;
import io.cacheserver.core.state.StateRecord;
import io.cacheserver.core.state.StateStore;
import io.cacheserver.core.state.StateVersionConflictException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Mono;

@Repository
public class RedisStateStore implements StateStore {
    private static final DefaultRedisScript<Long> UPDATE_SCRIPT = new DefaultRedisScript<>("""
        local current = redis.call('GET', KEYS[1])
        if not current then return -1 end
        local ok, value = pcall(cjson.decode, current)
        if not ok then return -2 end
        local actual = tonumber(value.version)
        if actual ~= tonumber(ARGV[1]) then return actual end
        if tonumber(ARGV[3]) > 0 then
          redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
        else
          redis.call('SET', KEYS[1], ARGV[2])
        end
        return tonumber(ARGV[1]) + 1
        """, Long.class);
    private static final DefaultRedisScript<Long> DELETE_SCRIPT = new DefaultRedisScript<>("""
        local current = redis.call('GET', KEYS[1])
        if not current then return 0 end
        local ok, value = pcall(cjson.decode, current)
        if not ok then return -2 end
        local actual = tonumber(value.version)
        if actual ~= tonumber(ARGV[1]) then return actual end
        redis.call('DEL', KEYS[1])
        return 1
        """, Long.class);

    private final ReactiveStringRedisTemplate redis;
    private final ObjectMapper objectMapper;

    public RedisStateStore(ReactiveStringRedisTemplate redis, ObjectMapper objectMapper) {
        this.redis = redis;
        this.objectMapper = objectMapper;
    }

    @Override
    public CompletionStage<Optional<StateRecord>> find(String tenantId, StateCategory category, String key) {
        return redis.opsForValue().get(redisKey(tenantId, category, key))
                .map(this::deserialize).map(Optional::of).defaultIfEmpty(Optional.empty()).toFuture();
    }

    @Override
    public CompletionStage<StateRecord> create(StateRecord record) {
        if (record.version() != 0) return CompletableFuture.failedFuture(
                new IllegalArgumentException("A new state record must start at version 0"));
        String key = redisKey(record.tenantId(), record.category(), record.key());
        String value = serialize(record);
        Duration ttl = ttl(record.expiresAt());
        Mono<Boolean> saved = ttl == null
                ? redis.opsForValue().setIfAbsent(key, value)
                : redis.opsForValue().setIfAbsent(key, value, ttl);
        return saved.flatMap(created -> Boolean.TRUE.equals(created)
                ? Mono.just(record)
                : Mono.error(new IllegalStateException("State already exists: " + record.key()))).toFuture();
    }

    @Override
    public CompletionStage<StateRecord> update(StateRecord record, long expectedVersion) {
        if (record.version() != expectedVersion + 1) return CompletableFuture.failedFuture(
                new IllegalArgumentException("Updated record version must equal expectedVersion + 1"));
        long ttlMillis = ttlMillis(record.expiresAt());
        return redis.execute(UPDATE_SCRIPT, List.of(redisKey(record.tenantId(), record.category(), record.key())),
                        Long.toString(expectedVersion), serialize(record), Long.toString(ttlMillis))
                .single().flatMap(result -> {
                    if (result != null && result == expectedVersion + 1) return Mono.just(record);
                    if (result != null && result >= 0) return Mono.error(new StateVersionConflictException(expectedVersion, result));
                    if (result != null && result == -1) return Mono.error(new IllegalStateException("State does not exist"));
                    return Mono.error(new IllegalStateException("Stored state payload is invalid"));
                }).toFuture();
    }

    @Override
    public CompletionStage<Boolean> delete(String tenantId, StateCategory category, String key, long expectedVersion) {
        return redis.execute(DELETE_SCRIPT, List.of(redisKey(tenantId, category, key)), Long.toString(expectedVersion))
                .single().flatMap(result -> {
                    if (result == 1) return Mono.just(true);
                    if (result == 0) return Mono.just(false);
                    if (result >= 0) return Mono.error(new StateVersionConflictException(expectedVersion, result));
                    return Mono.error(new IllegalStateException("Stored state payload is invalid"));
                }).toFuture();
    }

    private String redisKey(String tenantId, StateCategory category, String key) {
        if (tenantId == null || tenantId.isBlank()) throw new IllegalArgumentException("tenantId is required");
        return "cacheserver:state:" + encode(tenantId) + ":" + category.name().toLowerCase() + ":" + encode(key);
    }

    private String encode(String value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private String serialize(StateRecord record) {
        try { return objectMapper.writeValueAsString(record); }
        catch (JsonProcessingException e) { throw new IllegalStateException("Cannot serialize state record", e); }
    }

    private StateRecord deserialize(String value) {
        try { return objectMapper.readValue(value, StateRecord.class); }
        catch (JsonProcessingException e) { throw new IllegalStateException("Cannot deserialize state record", e); }
    }

    private Duration ttl(Instant expiresAt) {
        if (expiresAt == null) return null;
        Duration duration = Duration.between(Instant.now(), expiresAt);
        if (duration.isZero() || duration.isNegative()) throw new IllegalArgumentException("State expiry must be in the future");
        return duration;
    }

    private long ttlMillis(Instant expiresAt) {
        Duration duration = ttl(expiresAt);
        return duration == null ? 0 : Math.max(1, duration.toMillis());
    }
}
