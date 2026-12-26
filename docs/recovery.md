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

The optional Oracle retention job is disabled by default. Enable it with RETENTION_ENABLED=true. It deletes expired rows from CS_STATE_METADATA in bounded batches (the foreign key cascades to CS_STATE_VALUE), expired CS_IDEMPOTENCY reservations, and only old PUBLISHED outbox events. It does not delete FAILED, NEW or PROCESSING outbox events, and it does not purge audit events.

Configure:
- RETENTION_CLEANUP_INTERVAL_MS (default 1 hour)
- RETENTION_BATCH_SIZE (default 500 rows per table and run)
- RETENTION_PUBLISHED_OUTBOX_DAYS (default 30 days)

## Idempotency response replay

CS_IDEMPOTENCY is the durable source of truth, scoped by tenant and key. The unique key arbitrates concurrent first requests. The request hash must match on every retry. After successful processing, call the response-aware complete overload to persist the HTTP status, response reference and response payload. Use replay to retrieve the stored response only for a matching request hash and a COMPLETED reservation. Do not put credentials, payment-card data, secrets or other prohibited sensitive values in a replay payload. Expired reservations are eligible for bounded retention cleanup.

Review legal, audit and business retention requirements before enabling automated deletion. Expiration timestamps must be set intentionally by the owning service.


## Atomic idempotent business execution

For operations that need a durable business write and an event, use
`IdempotencyService.executeOnce(tenantId, key, requestHash, operation)`
rather than calling `reserve`, performing work, and later calling the asynchronous
`complete` method.

The method commits the initial `IN_PROGRESS` reservation first. It then executes
the supplied business callback and the `COMPLETED` response update inside one
Oracle transaction. The callback may call `OutboxService.append`; that insert
joins the same transaction only when both services use the same DataSource and
Spring transaction manager with REQUIRED propagation. Configure one transaction
manager for these JDBC operations and do not use REQUIRES_NEW for the outbox
append. If the callback throws, business writes, outbox inserts and the response
completion all roll back together.

When `executeOnce` returns `replayed=true`, its `value` is null by design;
return the persisted `responseCode`, `responseReference` and
`responsePayload` from the reservation. A request that encounters an
`IN_PROGRESS` or `FAILED` reservation is not executed again and should be
reported as a conflict/retryable condition according to the API contract.

**Recovery limitation:** a process crash after the reservation commits but
before the business transaction completes can leave an `IN_PROGRESS` row.
Automatic lease-based reclamation is not implemented yet. Do not delete or
reset these rows blindly: first verify that the original operation cannot still
be running, then apply an audited operator recovery procedure. A future
migration should add a reservation lease and safe stale-claim protocol.
