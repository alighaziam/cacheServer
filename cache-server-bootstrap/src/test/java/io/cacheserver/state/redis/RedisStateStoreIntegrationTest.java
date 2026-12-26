package io.cacheserver.state.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.cacheserver.core.state.StateCategory;
import io.cacheserver.core.state.StateRecord;
import io.cacheserver.core.state.StateVersionConflictException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers(disabledWithoutDocker = true)
class RedisStateStoreIntegrationTest {
    @Container
    private static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
                    .withExposedPorts(6379)
                    .waitingFor(Wait.forLogMessage(".*Ready to accept connections.*\\n", 1));

    private static LettuceConnectionFactory connectionFactory;
    private static RedisStateStore store;

    @BeforeAll
    static void connectToRedis() {
        RedisStandaloneConfiguration configuration =
                new RedisStandaloneConfiguration(REDIS.getHost(), REDIS.getMappedPort(6379));
        connectionFactory = new LettuceConnectionFactory(configuration);
        connectionFactory.afterPropertiesSet();
        connectionFactory.start();
        ReactiveStringRedisTemplate template = new ReactiveStringRedisTemplate(connectionFactory);
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        store = new RedisStateStore(template, mapper);
    }

    @AfterAll
    static void closeRedisConnection() {
        if (connectionFactory != null) connectionFactory.destroy();
    }

    @Test
    void createsFindsUpdatesAndDeletesVersionedState() {
        String key = "state-" + UUID.randomUUID();
        Instant created = Instant.now();
        StateRecord original = new StateRecord(key, "tenant-redis-it", StateCategory.SESSION,
                0, created, null, Map.of("subject", "user-1"));

        assertEquals(original, store.create(original).toCompletableFuture().join());
        assertEquals(original, store.find("tenant-redis-it", StateCategory.SESSION, key)
                .toCompletableFuture().join().orElseThrow());

        StateRecord updated = new StateRecord(key, "tenant-redis-it", StateCategory.SESSION,
                1, created, null, Map.of("subject", "user-2"));
        assertEquals(updated, store.update(updated, 0).toCompletableFuture().join());

        CompletionException conflict = assertThrows(CompletionException.class, () ->
                store.update(updated, 0).toCompletableFuture().join());
        assertInstanceOf(StateVersionConflictException.class, conflict.getCause());

        assertTrue(store.delete("tenant-redis-it", StateCategory.SESSION, key, 1)
                .toCompletableFuture().join());
        assertFalse(store.find("tenant-redis-it", StateCategory.SESSION, key)
                .toCompletableFuture().join().isPresent());
    }

    @Test
    void rejectsDuplicateCreateAndDoesNotOverwriteExistingState() {
        String key = "duplicate-" + UUID.randomUUID();
        StateRecord record = new StateRecord(key, "tenant-redis-it", StateCategory.CACHE_ENTRY,
                0, Instant.now(), null, Map.of("value", "original"));
        store.create(record).toCompletableFuture().join();

        CompletionException duplicate = assertThrows(CompletionException.class,
                () -> store.create(record).toCompletableFuture().join());
        assertInstanceOf(IllegalStateException.class, duplicate.getCause());
        assertEquals(record, store.find("tenant-redis-it", StateCategory.CACHE_ENTRY, key)
                .toCompletableFuture().join().orElseThrow());
    }

    @Test
    void expiresStateUsingRedisTtl() throws Exception {
        String key = "ttl-" + UUID.randomUUID();
        Instant created = Instant.now();
        StateRecord record = new StateRecord(key, "tenant-redis-it", StateCategory.REQUEST_CONTEXT,
                0, created, created.plusMillis(900), Map.of("trace", "trace-1"));
        store.create(record).toCompletableFuture().join();

        Thread.sleep(1_200);

        assertTrue(store.find("tenant-redis-it", StateCategory.REQUEST_CONTEXT, key)
                .toCompletableFuture().join().isEmpty());
    }
}
