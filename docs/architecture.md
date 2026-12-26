# Architecture

## Runtime shape
Start as a modular monolith with a reactive reverse-proxy edge. Scale horizontally behind a load balancer. Keep domain contracts independent of Spring and infrastructure libraries.

- Gateway edge: route allow-list, header policy, request correlation, timeouts and backpressure.
- Core: state categories and storage ports; no framework dependency.
- Redis: short-lived/high-throughput state such as sessions, cache entries, rate-limit counters and bounded coordination data.
- Oracle: durable metadata, idempotency records, audit trail, outbox and business/workflow state.
- Application adapters: explicit contracts for state that cannot be inferred at the network boundary.

## State classification
| State | Preferred location | Notes |
|---|---|---|
| Session | Redis | TTL; shared across proxy instances |
| Request context | Request scope; Redis only if it must survive requests | Propagate correlation and tenant identifiers |
| Cache entry | Redis | Define invalidation and staleness policy |
| Idempotency | Redis for fast lookup + Oracle for durable guarantee | Unique key and request hash |
| Distributed lock | Redis for bounded coordination | Lease and fencing token; never sole business correctness mechanism |
| Workflow/business | Oracle | Durable state machine and optimistic concurrency |
| Audit/outbox | Oracle | Transactional outbox for reliable publication |
| Tenant configuration | Oracle | Cache with explicit invalidation/versioning |

## Non-transparent boundaries
A reverse proxy cannot safely discover arbitrary JVM heap objects, ThreadLocal values, open Hibernate persistence contexts, database transactions, local files or application-specific workflow state. Do not serialize these generically. The backend must expose an adapter or state contract. Database transactions remain owned by the database/application transaction manager.

## Consistency rules
1. Oracle is the source of truth for durable business state.
2. Redis is disposable and rebuildable where possible.
3. Use optimistic version checks for concurrent state updates.
4. Insert an outbox event in the same Oracle transaction as the business write; dispatch only after commit.
5. Delivery is at-least-once, not exactly-once. Consumers must deduplicate by event ID. Expired processing leases are reclaimed; failures use bounded exponential backoff and eventually move to FAILED.
6. Reconcile disposable Redis state from Oracle after recovery; never assume Redis survived an outage.
7. Define outage behavior per state category; never silently downgrade durable writes to Redis.
8. Scope every key and query by tenant; derive tenant identity from validated authentication claims, not an untrusted header alone.
