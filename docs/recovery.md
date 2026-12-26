# Recovery and retention

## Source-of-truth rules

- Oracle is authoritative for durable workflow, business, tenant configuration, idempotency metadata and outbox events.
- Redis contains disposable or lease-bounded state. A Redis restart must not be treated as proof that a durable business operation did not happen.
- Do not silently route a failed Oracle write to Redis. Fail the durable operation and let the caller retry using its idempotency key.
- Do not attempt to reconstruct arbitrary JVM memory, Hibernate sessions, open database transactions, ThreadLocal values or local files at the proxy.

## Recovery behavior

| Data | After Redis loss | Recovery strategy |
|---|---|---|
| Cache entries | Cache miss | Rebuild lazily from the authoritative backend/Oracle-backed service |
| Request context | Lost | Recreate for the next request; never rely on it as durable workflow state |
| Session | Lost unless an external durable session adapter is configured | Require re-authentication; do not pretend a missing session is valid |
| Distributed lock | Lease may be lost | Re-acquire; enforce fencing/version checks at the protected durable resource |
| Idempotency | Oracle state remains authoritative | Re-read the tenant-scoped Oracle record before accepting a retry |
| Workflow/business state | Oracle remains authoritative | Resume from durable state and optimistic version |
| Outbox | Oracle remains authoritative | Dispatcher reclaims expired PROCESSING leases and retries due events |

## Outbox operational semantics

Delivery is at-least-once. A process can publish an event and crash before marking it PUBLISHED, so a later worker may publish it again. Receivers must persistently deduplicate by X-Event-ID. The HTTP receiver should return a success status only after it has accepted the event durably.

A worker claim has a finite lease. Set OUTBOX_LEASE_SECONDS longer than the receiver's maximum request duration. Failed deliveries use exponential backoff and eventually move to FAILED; those rows are intentionally not auto-deleted and require an operator replay/inspection policy.

## Retention

The optional Oracle retention job is disabled by default. Enable it with RETENTION_ENABLED=true. It deletes expired rows from CS_STATE_METADATA in bounded batches (the foreign key cascades to CS_STATE_VALUE) and removes only old PUBLISHED outbox events. It does not delete FAILED, NEW or PROCESSING events, and it does not purge audit events.

Configure:
- RETENTION_CLEANUP_INTERVAL_MS (default 1 hour)
- RETENTION_BATCH_SIZE (default 500 rows per table and run)
- RETENTION_PUBLISHED_OUTBOX_DAYS (default 30 days)

Review legal, audit and business retention requirements before enabling automated deletion. Expiration timestamps must be set intentionally by the owning service.
