# ADR-031: Keep the demo frontend separate from the Go backend

**Status:** Accepted  
**Date:** 2026-12-11

## Context

The first demo dashboard was embedded in `aggregator/` with Go's `embed.FS`. This tied the browser application lifecycle and assets to the API binary, made frontend ownership unclear, and contradicted the project requirement to keep backend and frontend work separate.

## Decision

Keep all browser files and its local HTTP server under `frontend/`. The frontend uses Node built-ins and has no framework or package installation dependency. It serves HTML/CSS/JavaScript on port 5173 and proxies an explicit set of `/api/*` routes to the Go backend on port 3000. The backend serves APIs only and no longer embeds or serves static UI assets.

Browser requests remain same-origin to the frontend server. The proxy forwards the authorization header, query string, body and supported method. The receiver and backend remain responsible for authentication and authorization. The frontend proxy is not an authentication layer.

## Alternatives considered

- **Continue embedding assets in the aggregator:** simple deployment, but couples UI and API release and violates the desired repository layout.
- **Enable backend CORS for a separately hosted frontend:** direct API calls would require broader cross-origin policy and environment-specific origins.
- **Use a frontend development framework and dependency chain:** adds build tooling and packages for a static dashboard that currently needs no compile step.
- **Use a same-origin frontend proxy:** selected because it provides independent deployable folders while avoiding CORS and keeping the UI dependency-free.

## Consequences and trade-offs

- Frontend and backend now start and stop independently.
- Browser code stays outside the backend binary and Go package graph.
- The Node proxy adds one local HTTP hop. It has explicit routes and method rules; adding a backend API requires a deliberate proxy allowlist change.
- The frontend server is a local demo server, not a production reverse proxy. Production deployment should use a hardened static host/gateway or serve built assets independently with a reviewed routing policy.
- Every tenant-facing aggregator HTTP operation has a corresponding dashboard action. Financial invoice issuance, reconciliation and device provisioning are not implemented as backend product workflows. Kafka DLQ preview/redrive exists as a privileged CLI workflow with signed provenance checks and an audit file; it remains outside the tenant UI because it needs a separate operator identity and audit model. gRPC aggregation and `POST /aggregate` remain internal service interfaces.

## Security considerations

- No wildcard proxy target comes from browser input. The backend target is startup configuration.
- Only configured paths and methods are proxied; cookies are not forwarded. Authorization is forwarded to the backend for its existing auth checks.
- Static path resolution is constrained to `frontend/`; CSP, `nosniff`, frame and referrer headers are set.
- API calls remain same-origin; the backend does not enable CORS.
- Bind the demo frontend to loopback by default. Do not expose the local shared-secret setup to an untrusted network.

## Verification

- Node's built-in test runner covers HTML/CSP delivery, API allowlisting and body/query/auth forwarding, method rejection and traversal attempts.
- Aggregator regression tests assert that `/` and `/assets/*` are no longer served by the backend.
- The full browser-to-Kafka-to-PostGIS assessment flow was verified before separating the static client; the final split must be smoke-tested again on both ports.

## Reconsider when

Use a production frontend build/hosting strategy when client routing, asset compilation, a real session broker, TLS termination and deployment environments are defined.
