package io.cacheserver.state;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.cacheserver.core.state.StateCategory;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class StateStoreResilienceTest {
    @Test
    void openRedisCircuitRejectsCallsBeforeInvokingTheStore() {
        CircuitBreaker redis = CircuitBreaker.of("redis-test", CircuitBreakerConfig.ofDefaults());
        CircuitBreaker oracle = CircuitBreaker.of("oracle-test", CircuitBreakerConfig.ofDefaults());
        redis.transitionToOpenState();
        StateStoreResilience resilience = new StateStoreResilience(
                redis, Duration.ofSeconds(1), oracle, Duration.ofSeconds(1));
        AtomicInteger invocations = new AtomicInteger();

        CompletionException failure = assertThrows(CompletionException.class, () ->
                resilience.execute(StateCategory.SESSION, () -> {
                    invocations.incrementAndGet();
                    return CompletableFuture.completedFuture("unexpected");
                }).toCompletableFuture().join());

        assertEquals(0, invocations.get());
        org.junit.jupiter.api.Assertions.assertInstanceOf(CallNotPermittedException.class, failure.getCause());
    }

    @Test
    void appliesConfiguredTimeoutToRedisOperations() {
        CircuitBreaker redis = CircuitBreaker.of("redis-timeout-test", CircuitBreakerConfig.ofDefaults());
        CircuitBreaker oracle = CircuitBreaker.of("oracle-timeout-test", CircuitBreakerConfig.ofDefaults());
        StateStoreResilience resilience = new StateStoreResilience(
                redis, Duration.ofMillis(30), oracle, Duration.ofSeconds(1));

        CompletionException failure = assertThrows(CompletionException.class, () ->
                resilience.execute(StateCategory.CACHE_ENTRY, () -> new CompletableFuture<>())
                        .toCompletableFuture().join());

        org.junit.jupiter.api.Assertions.assertInstanceOf(java.util.concurrent.TimeoutException.class,
                failure.getCause());
    }

    @Test
    void durableCategoriesUseOracleCircuitAndTimeout() {
        CircuitBreaker redis = CircuitBreaker.of("redis-durable-test", CircuitBreakerConfig.ofDefaults());
        CircuitBreaker oracle = CircuitBreaker.of("oracle-durable-test", CircuitBreakerConfig.ofDefaults());
        oracle.transitionToOpenState();
        StateStoreResilience resilience = new StateStoreResilience(
                redis, Duration.ofSeconds(1), oracle, Duration.ofSeconds(1));
        AtomicInteger invocations = new AtomicInteger();

        CompletionException failure = assertThrows(CompletionException.class, () ->
                resilience.execute(StateCategory.BUSINESS, () -> {
                    invocations.incrementAndGet();
                    return CompletableFuture.completedFuture("unexpected");
                }).toCompletableFuture().join());

        assertEquals(0, invocations.get());
        org.junit.jupiter.api.Assertions.assertInstanceOf(CallNotPermittedException.class, failure.getCause());
    }
}
