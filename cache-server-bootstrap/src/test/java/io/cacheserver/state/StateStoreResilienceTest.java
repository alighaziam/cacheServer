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
    @Test
    void retriesTransientFailureForReadAndEventuallySucceeds() {
        CircuitBreaker redis = CircuitBreaker.of("redis-read-retry-test", CircuitBreakerConfig.ofDefaults());
        CircuitBreaker oracle = CircuitBreaker.of("oracle-read-retry-test", CircuitBreakerConfig.ofDefaults());
        StateStoreResilience resilience = new StateStoreResilience(redis, Duration.ofSeconds(1),
                oracle, Duration.ofSeconds(1), 2, Duration.ofMillis(1), Duration.ofMillis(2), 0);
        AtomicInteger invocations = new AtomicInteger();

        String result = resilience.executeRead(StateCategory.SESSION, () -> {
            if (invocations.incrementAndGet() == 1)
                return CompletableFuture.failedFuture(new java.util.concurrent.TimeoutException("temporary"));
            return CompletableFuture.completedFuture("loaded");
        }).toCompletableFuture().join();

        assertEquals("loaded", result);
        assertEquals(2, invocations.get());
    }

    @Test
    void doesNotRetryWritesAfterAmbiguousFailure() {
        CircuitBreaker redis = CircuitBreaker.of("redis-write-no-retry-test", CircuitBreakerConfig.ofDefaults());
        CircuitBreaker oracle = CircuitBreaker.of("oracle-write-no-retry-test", CircuitBreakerConfig.ofDefaults());
        StateStoreResilience resilience = new StateStoreResilience(redis, Duration.ofSeconds(1),
                oracle, Duration.ofSeconds(1), 3, Duration.ofMillis(1), Duration.ofMillis(2), 0);
        AtomicInteger invocations = new AtomicInteger();

        CompletionException failure = assertThrows(CompletionException.class, () ->
                resilience.execute(StateCategory.CACHE_ENTRY, () -> {
                    invocations.incrementAndGet();
                    return CompletableFuture.failedFuture(new java.util.concurrent.TimeoutException("unknown outcome"));
                }).toCompletableFuture().join());

        assertEquals(1, invocations.get());
        org.junit.jupiter.api.Assertions.assertInstanceOf(java.util.concurrent.TimeoutException.class, failure.getCause());
    }

    @Test
    void doesNotRetryNonTransientReadFailures() {
        CircuitBreaker redis = CircuitBreaker.of("redis-validation-no-retry-test", CircuitBreakerConfig.ofDefaults());
        CircuitBreaker oracle = CircuitBreaker.of("oracle-validation-no-retry-test", CircuitBreakerConfig.ofDefaults());
        StateStoreResilience resilience = new StateStoreResilience(redis, Duration.ofSeconds(1),
                oracle, Duration.ofSeconds(1), 3, Duration.ofMillis(1), Duration.ofMillis(2), 0);
        AtomicInteger invocations = new AtomicInteger();

        CompletionException failure = assertThrows(CompletionException.class, () ->
                resilience.executeRead(StateCategory.SESSION, () -> {
                    invocations.incrementAndGet();
                    return CompletableFuture.failedFuture(new IllegalArgumentException("invalid key"));
                }).toCompletableFuture().join());

        assertEquals(1, invocations.get());
        org.junit.jupiter.api.Assertions.assertInstanceOf(IllegalArgumentException.class, failure.getCause());
    }

}
