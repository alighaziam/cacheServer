# State storage contracts

## Tier routing

| Category | Store | Reason |
|---|---|---|
| SESSION | Redis | Shared, short-lived session with TTL |
| REQUEST_CONTEXT | Redis | Cross-request context only when required |
| CACHE_ENTRY | Redis | Rebuildable high-throughput cache |
| DISTRIBUTED_LOCK | Redis | Bounded coordination; not the source of business correctness |
| IDEMPOTENCY_RECORD | Oracle | Durable deduplication record |
| WORKFLOW / BUSINESS | Oracle | Durable business truth |
| AUDIT / OUTBOX | Oracle | Durable audit and transactional publication |
| TENANT_CONFIGURATION | Oracle | Durable tenant configuration |

## Session lifecycle

SessionService creates cryptographically random opaque identifiers, scopes each record to a tenant, and assigns a configurable TTL (cacheserver.session.ttl, default PT30M). Refresh increments the state version, so simultaneous refresh/update attempts cannot silently overwrite one another. Session attributes must not contain raw credentials or secrets.

## Idempotency lifecycle

IdempotencyService reserves a tenant-scoped key with a request hash and configurable retention (cacheserver.idempotency.retention, default P7D). Reusing a key with a different request hash is rejected. Completion/failure transitions use optimistic versioning. The durable reservation must be created before invoking a non-idempotent backend operation; callers must retain and replay the response reference according to their API contract.

## Operational notes

- Keep Redis persistence/replication and eviction policy aligned with the session availability requirement.
- Oracle is authoritative for idempotency and business records.
- Expiry cleanup for Oracle records must be performed by a retention job; database EXPIRES_AT alone does not delete rows.
- Never store access tokens, passwords, payment credentials, or full sensitive request/response bodies in generic state attributes.
