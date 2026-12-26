# Security baseline

- Never construct proxy destinations from arbitrary client input; configure an explicit route allow-list.
- Validate issuer, audience, signature, expiry and scopes for bearer tokens before trusting identity claims.
- Resolve tenant identity from validated authentication claims and enforce it in every persistence operation.
- Redact authorization, cookie, session and sensitive payload values from logs and traces.
- Use TLS between client, proxy, backend and data services in production.
- Store secrets in a secret manager or deployment secret, not source control or committed YAML.
- Apply request-size, connection, timeout and rate limits at the edge.
- Protect actuator endpoints; expose only health/readiness publicly.
- Use Oracle least-privilege schema credentials and encrypted backups.
