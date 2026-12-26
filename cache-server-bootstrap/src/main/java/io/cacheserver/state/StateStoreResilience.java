package io.cacheserver.state;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import io.cacheserver.core.state.StateCategory;
import io.cacheserver.core.state.StateVersionConflictException;
import io.lettuce.core.RedisConnectionException;
import java.io.IOException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.time.Duration;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.data.redis.RedisConnectionFailureException;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

/**
 * Applies isolated timeout and circuit-breaker policies to Redis and Oracle state operations.
 * Only explicitly safe reads use bounded retries; writes are never replayed automatically.
 */
public final class StateStoreResilience {
    private final CircuitBreaker redis;
    private final Duration redisTimeout;
    private final CircuitBreaker oracle;
    private final Duration oracleTimeout;
    private final boolean enabled;
    private final Retry readRetry;

    StateStoreResilience(CircuitBreaker redis, Duration redisTimeout,
                         CircuitBreaker oracle, Duration oracleTimeout) {
        this(redis, redisTimeout, oracle, oracleTimeout, 2, Duration.ofMillis(100),
                Duration.ofSeconds(1), 0.5d);
    }

    StateStoreResilience(CircuitBreaker redis, Duration redisTimeout,
                         CircuitBreaker oracle, Duration oracleTimeout, int retryMaxAttempts,
                         Duration retryInitialBackoff, Duration retryMaxBackoff, double retryJitter) {
        this(redis, redisTimeout, oracle, oracleTimeout, true, retryMaxAttempts,
                retryInitialBackoff, retryMaxBackoff, retryJitter);
    }

    private StateStoreResilience(CircuitBreaker redis, Duration redisTimeout,
                                 CircuitBreaker oracle, Duration oracleTimeout, boolean enabled,
                                 int retryMaxAttempts, Duration retryInitialBackoff,
                                 Duration retryMaxBackoff, double retryJitter) {
        this.redis = redis;
        this.redisTimeout = requirePositive(redisTimeout, "redisTimeout");
        this.oracle = oracle;
        this.oracleTimeout = requirePositive(oracleTimeout, "oracleTimeout");
        this.enabled = enabled;
        if (retryMaxAttempts < 0 || retryJitter < 0 || retryJitter > 1
                || retryInitialBackoff == null || retryInitialBackoff.isNegative() || retryInitialBackoff.isZero()
                || retryMaxBackoff == null || retryMaxBackoff.compareTo(retryInitialBackoff) < 0) {
            throw new IllegalArgumentException("Invalid state-store retry configuration");
        }
        this.readRetry = Retry.backoff(retryMaxAttempts, retryInitialBackoff)
                .maxBackoff(retryMaxBackoff)
                .jitter(retryJitter)
                .filter(StateStoreResilience::isRetryableReadFailure);
    }

    static StateStoreResilience disabled() {
        return new StateStoreResilience(null, Duration.ofSeconds(2), null, Duration.ofSeconds(5),
                false, 0, Duration.ofMillis(100), Duration.ofSeconds(1), 0.5d);
    }

    public <T> CompletionStage<T> execute(StateCategory category, Supplier<CompletionStage<T>> operation) {
        return executeInternal(category, operation, false);
    }

    /** Retry is deliberately restricted to read-only lookups. */
    public <T> CompletionStage<T> executeRead(StateCategory category, Supplier<CompletionStage<T>> operation) {
        return executeInternal(category, operation, true);
    }

    private <T> CompletionStage<T> executeInternal(StateCategory category,
                                                   Supplier<CompletionStage<T>> operation,
                                                   boolean retryRead) {
        if (!enabled) return operation.get();
        boolean ephemeral = switch (category) {
            case SESSION, REQUEST_CONTEXT, CACHE_ENTRY, DISTRIBUTED_LOCK -> true;
            case IDEMPOTENCY_RECORD, WORKFLOW, BUSINESS, AUDIT, OUTBOX, TENANT_CONFIGURATION -> false;
        };
        CircuitBreaker breaker = ephemeral ? redis : oracle;
        Duration timeout = ephemeral ? redisTimeout : oracleTimeout;
        Mono<T> protectedOperation = Mono.defer(() -> Mono.fromCompletionStage(operation.get()))
                .timeout(timeout)
                .transformDeferred(CircuitBreakerOperator.of(breaker));
        if (retryRead) protectedOperation = protectedOperation.retryWhen(readRetry);
        return protectedOperation.toFuture();
    }

    private static boolean isRetryableReadFailure(Throwable failure) {
        Throwable current = failure;
        while (current != null) {
            if (current instanceof CallNotPermittedException
                    || current instanceof IllegalArgumentException
                    || current instanceof StateVersionConflictException
                    || current instanceof CancellationException
                    || current instanceof InterruptedException) {
                return false;
            }
            if (current instanceof TimeoutException
                    || current instanceof IOException
                    || current instanceof SQLTransientException
                    || current instanceof SQLRecoverableException
                    || current instanceof TransientDataAccessException
                    || current instanceof RedisConnectionFailureException
                    || current instanceof RedisConnectionException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static Duration requirePositive(Duration value, String name) {
        if (value == null || value.isZero() || value.isNegative())
            throw new IllegalArgumentException(name + " must be positive");
        return value;
    }
}
