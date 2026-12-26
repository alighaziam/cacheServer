package io.cacheserver.state;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.cacheserver.core.state.StateVersionConflictException;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
class StateStoreResilienceConfiguration {
    @Bean
    StateStoreResilience stateStoreResilience(
            @Value("${cacheserver.state.resilience.retry.max-attempts:2}") int retryMaxAttempts,
            @Value("${cacheserver.state.resilience.retry.initial-backoff:100ms}") Duration retryInitialBackoff,
            @Value("${cacheserver.state.resilience.retry.max-backoff:1s}") Duration retryMaxBackoff,
            @Value("${cacheserver.state.resilience.retry.jitter:0.5}") double retryJitter,
            @Value("${cacheserver.state.resilience.redis.timeout:2s}") Duration redisTimeout,
            @Value("${cacheserver.state.resilience.redis.failure-rate-threshold:50}") float redisFailureRate,
            @Value("${cacheserver.state.resilience.redis.slow-call-rate-threshold:80}") float redisSlowCallRate,
            @Value("${cacheserver.state.resilience.redis.slow-call-duration-threshold:1s}") Duration redisSlowCallDuration,
            @Value("${cacheserver.state.resilience.redis.sliding-window-size:20}") int redisWindow,
            @Value("${cacheserver.state.resilience.redis.minimum-number-of-calls:10}") int redisMinimumCalls,
            @Value("${cacheserver.state.resilience.redis.wait-duration-in-open-state:15s}") Duration redisOpenWait,
            @Value("${cacheserver.state.resilience.redis.permitted-calls-in-half-open-state:3}") int redisHalfOpenCalls,
            @Value("${cacheserver.state.resilience.oracle.timeout:5s}") Duration oracleTimeout,
            @Value("${cacheserver.state.resilience.oracle.failure-rate-threshold:50}") float oracleFailureRate,
            @Value("${cacheserver.state.resilience.oracle.slow-call-rate-threshold:80}") float oracleSlowCallRate,
            @Value("${cacheserver.state.resilience.oracle.slow-call-duration-threshold:3s}") Duration oracleSlowCallDuration,
            @Value("${cacheserver.state.resilience.oracle.sliding-window-size:20}") int oracleWindow,
            @Value("${cacheserver.state.resilience.oracle.minimum-number-of-calls:10}") int oracleMinimumCalls,
            @Value("${cacheserver.state.resilience.oracle.wait-duration-in-open-state:30s}") Duration oracleOpenWait,
            @Value("${cacheserver.state.resilience.oracle.permitted-calls-in-half-open-state:3}") int oracleHalfOpenCalls) {
        CircuitBreakerRegistry registry = CircuitBreakerRegistry.ofDefaults();
        CircuitBreaker redis = registry.circuitBreaker("redis-state-store", policy(
                redisFailureRate, redisSlowCallRate, redisSlowCallDuration, redisWindow,
                redisMinimumCalls, redisOpenWait, redisHalfOpenCalls));
        CircuitBreaker oracle = registry.circuitBreaker("oracle-state-store", policy(
                oracleFailureRate, oracleSlowCallRate, oracleSlowCallDuration, oracleWindow,
                oracleMinimumCalls, oracleOpenWait, oracleHalfOpenCalls));
        return new StateStoreResilience(redis, redisTimeout, oracle, oracleTimeout, retryMaxAttempts,
                retryInitialBackoff, retryMaxBackoff, retryJitter);
    }

    private CircuitBreakerConfig policy(float failureRate, float slowCallRate, Duration slowCallDuration,
                                        int window, int minimumCalls, Duration openWait, int halfOpenCalls) {
        if (failureRate <= 0 || failureRate > 100 || slowCallRate <= 0 || slowCallRate > 100
                || window < 2 || minimumCalls < 1 || minimumCalls > window || halfOpenCalls < 1
                || slowCallDuration.isNegative() || slowCallDuration.isZero()
                || openWait.isNegative() || openWait.isZero()) {
            throw new IllegalArgumentException("Invalid state-store circuit breaker configuration");
        }
        return CircuitBreakerConfig.custom()
                .failureRateThreshold(failureRate)
                .slowCallRateThreshold(slowCallRate)
                .slowCallDurationThreshold(slowCallDuration)
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(window)
                .minimumNumberOfCalls(minimumCalls)
                .waitDurationInOpenState(openWait)
                .permittedNumberOfCallsInHalfOpenState(halfOpenCalls)
                .recordExceptions(Exception.class)
                .ignoreExceptions(IllegalArgumentException.class, StateVersionConflictException.class)
                .build();
    }
}
