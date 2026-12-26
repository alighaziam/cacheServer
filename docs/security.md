# Security baseline

## Gateway authentication

- The gateway fails closed by default: when SECURITY_ENABLED is false or absent, only actuator health/info are public and all application routes are denied.
- Enable OIDC with SECURITY_ENABLED=true and OIDC_ISSUER_URI set to the trusted issuer URL. JWT signature, issuer, expiry and standard token validation are delegated to Spring Security's reactive resource-server support.
- The configured issuer must be trusted and reachable at startup for metadata/JWK discovery.
- Configure TENANT_CLAIM (default tenant_id) to identify the tenant claim in the validated JWT.
- The tenant filter removes any client-supplied X-Tenant-ID header and replaces it only with the validated claim. Missing, blank or oversized tenant claims are rejected.
- Backend services must still enforce tenant scoping in their own authorization and persistence logic; a forwarded header is context, not an authorization substitute.

## Additional controls

- Never construct proxy destinations from arbitrary client input; configure an explicit route allow-list.
- Redact authorization, cookie, session and sensitive payload values from logs and traces.
- Use TLS between client, proxy, backend and data services in production.
- Store secrets in a secret manager or deployment secret, not source control or committed YAML.
- Apply request-size, connection, timeout and rate limits at the edge.
- Protect actuator endpoints; expose only health/readiness publicly.
- Use Oracle least-privilege schema credentials and encrypted backups.
