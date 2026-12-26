package io.cacheserver.lock;

import java.time.Instant;

/** Opaque ownership token and fencing value returned to the lock holder. */
public record LockLease(String token, long fencingToken, Instant expiresAt) {}
