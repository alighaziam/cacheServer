package io.cacheserver.state;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import io.cacheserver.core.state.StateCategory;
import java.time.Duration;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;
import reactor.core.publisher.Mono;

/**
 * Applies isolated timeout and circuit-breaker policies to Redis and Oracle state operations.
 * Expected validation and optimistic-lock conflicts are ignored by the breaker configuration.
 */
public final class StateStoreResilience {
    private final CircuitBreaker redis;
    private final Duration redisTimeout;
    private final CircuitBreaker oracle;
    private final Duration oracleTimeout;
    private final boolean enabled;

    StateStoreResilience(CircuitBreaker redis, Duration redisTimeout,
                         CircuitBreaker oracle, Duration oracleTimeout) {
        this(redis, redisTimeout, oracle, oracleTimeout, true);
    }

    private StateStoreResilience(CircuitBreaker redis, Duration redisTimeout,
                                 CircuitBreaker oracle, Duration oracleTimeout, boolean enabled) {
        this.redis = redis;
        this.redisTimeout = requirePositive(redisTimeout, "redisTimeout");
        this.oracle = oracle;
        this.oracleTimeout = requirePositive(oracleTimeout, "oracleTimeout");
        this.enabled = enabled;
    }

    static StateStoreResilience disabled() {
        return new StateStoreResilience(null, Duration.ofSeconds(2), null, Duration.ofSeconds(5), false);
    }

    public <T> CompletionStage<T> execute(StateCategory category, Supplier<CompletionStage<T>> operation) {
        if (!enabled) return operation.get();
        boolean ephemeral = switch (category) {
            case SESSION, REQUEST_CONTEXT, CACHE_ENTRY, DISTRIBUTED_LOCK -> true;
            case IDEMPOTENCY_RECORD, WORKFLOW, BUSINESS, AUDIT, OUTBOX, TENANT_CONFIGURATION -> false;
        };
        CircuitBreaker breaker = ephemeral ? redis : oracle;
        Duration timeout = ephemeral ? redisTimeout : oracleTimeout;
        return Mono.defer(() -> Mono.fromCompletionStage(operation.get()))
                .timeout(timeout)
                .transformDeferred(CircuitBreakerOperator.of(breaker))
                .toFuture();
    }

    private static Duration requirePositive(Duration value, String name) {
        if (value == null || value.isZero() || value.isNegative())
            throw new IllegalArgumentException(name + " must be positive");
        return value;
    }
}
